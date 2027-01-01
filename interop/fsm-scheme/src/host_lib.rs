use crate::codec::{
    datum_to_context_map, datum_to_i64, datum_to_json, datum_to_symbol_or_string,
    exact_prob_to_datum, json_to_kebab_datum, kebab_json_to_snake,
};
use crate::dsl::SchemeFsmLoader;
use crate::spi::{SchemeActionHandler, SchemeConditionEvaluator, SchemeDistributionEvaluator};
use parking_lot::RwLock;
use parrot_fsm_actor::{
    DynFsmEngine, FsmEngineRegistry, FsmWireTransport, RemoteFsmClient, TypedEngineAdapter,
};
use parrot_fsm_core::prelude::*;
use parrot_scheme::{
    Datum, EngineSecurityPolicy, Limits, NativeFunction, NativeLibrary, Number, VmTemplate,
    build_shared_template,
};
use parrot_scheme_rust::{
    Error as VmError, ErrorKind, HostOutcome, HostReference, HostType, PendingToken, Vm,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

/// Unforgeable opaque capability handle for a `parrot-fsm` engine inside Scheme.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FsmEngineHandle {
    pub id: u64,
    pub scope_id: u64,
}

/// Process-wide unforgeable `HostType` token for opaque Scheme FSM engine handles.
pub fn fsm_engine_host_type() -> &'static HostType<FsmEngineHandle> {
    static TYPE: OnceLock<HostType<FsmEngineHandle>> = OnceLock::new();
    TYPE.get_or_init(|| HostType::new("parrot.fsm.engine").expect("valid host type name"))
}

static NEXT_SCOPE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct Handlers {
    actions: HashMap<String, Arc<dyn ActionHandler<ContextMap>>>,
    conditions: HashMap<String, Arc<dyn ConditionEvaluator<ContextMap>>>,
    distributions: HashMap<String, Arc<dyn DistributionEvaluator<ContextMap>>>,
    revision: Option<u64>,
    dirty: bool,
    clock: Option<Arc<dyn Clock>>,
}

/// Scoped handle table & configuration backing `(import (parrot fsm))`.
#[derive(Clone)]
pub struct FsmHostContext {
    scope_id: u64,
    registry: FsmEngineRegistry,
    handles: Arc<RwLock<HashMap<u64, Arc<dyn DynFsmEngine>>>>,
    next_handle: Arc<AtomicU64>,
    handlers: Arc<RwLock<Handlers>>,
    allowed_file_root: Arc<RwLock<Option<PathBuf>>>,
    remote_transport: Arc<RwLock<Option<Arc<dyn FsmWireTransport>>>>,
}

impl Default for FsmHostContext {
    fn default() -> Self {
        Self::new(FsmEngineRegistry::new())
    }
}

impl FsmHostContext {
    pub fn new(registry: FsmEngineRegistry) -> Self {
        Self {
            scope_id: NEXT_SCOPE_ID.fetch_add(1, Ordering::Relaxed),
            registry,
            handles: Arc::new(RwLock::new(HashMap::new())),
            next_handle: Arc::new(AtomicU64::new(0)),
            handlers: Arc::new(RwLock::new(Handlers::default())),
            allowed_file_root: Arc::new(RwLock::new(None)),
            remote_transport: Arc::new(RwLock::new(None)),
        }
    }

    pub fn registry(&self) -> &FsmEngineRegistry {
        &self.registry
    }

    /// Configure the whitelisted root directory for `(fsm-load-file path)`.
    /// Any path escaping this directory (e.g. via `..` or symlinks) is strictly rejected.
    pub fn set_allowed_file_root(&self, root: impl Into<PathBuf>) {
        *self.allowed_file_root.write() = Some(root.into());
    }

    /// Configure the Wire 1.0 transport used by `(fsm-remote-ref parrot-uri [machine-id])`.
    pub fn set_remote_transport(&self, transport: Arc<dyn FsmWireTransport>) {
        *self.remote_transport.write() = Some(transport);
    }

    /// Revoke all handles allocated inside this scope.
    pub fn revoke_all_handles(&self) {
        self.handles.write().clear();
    }

    /// Pin a complete deployment revision. Registering another callback
    /// invalidates the binding for subsequent definitions until republished.
    /// Existing engines retain their handlers and their original clock.
    pub fn bind_handler_revision(
        &self,
        revision: u64,
        clock: Option<Arc<dyn Clock>>,
    ) -> Result<(), FsmError> {
        let mut handlers = self.handlers.write();
        if revision == 0 || handlers.revision.is_some_and(|old| old >= revision) {
            return Err(FsmError::InvalidArgument(
                "handler revision must increase".into(),
            ));
        }
        handlers.revision = Some(revision);
        handlers.clock = clock;
        handlers.dirty = false;
        Ok(())
    }

    pub fn register_action_handler(
        &self,
        name: impl Into<String>,
        handler: Arc<dyn ActionHandler<ContextMap>>,
    ) {
        let mut handlers = self.handlers.write();
        handlers.dirty = true;
        handlers.actions.insert(name.into(), handler);
    }

    pub fn register_scheme_action(&self, name: impl Into<String>, proc_source: impl Into<String>) {
        self.register_action_handler(name, Arc::new(SchemeActionHandler::new(proc_source)));
    }

    pub fn register_condition_evaluator(
        &self,
        name: impl Into<String>,
        eval: Arc<dyn ConditionEvaluator<ContextMap>>,
    ) {
        let mut handlers = self.handlers.write();
        handlers.dirty = true;
        handlers.conditions.insert(name.into(), eval);
    }

    pub fn register_scheme_condition(
        &self,
        name: impl Into<String>,
        proc_source: impl Into<String>,
    ) {
        self.register_condition_evaluator(
            name,
            Arc::new(SchemeConditionEvaluator::new(proc_source)),
        );
    }

    pub fn register_distribution_evaluator(
        &self,
        name: impl Into<String>,
        eval: Arc<dyn DistributionEvaluator<ContextMap>>,
    ) {
        let mut handlers = self.handlers.write();
        handlers.dirty = true;
        handlers.distributions.insert(name.into(), eval);
    }

    pub fn register_scheme_distribution(
        &self,
        name: impl Into<String>,
        proc_source: impl Into<String>,
    ) {
        self.register_distribution_evaluator(
            name,
            Arc::new(SchemeDistributionEvaluator::new(proc_source)),
        );
    }

    fn alloc_handle(&self, engine: Arc<dyn DynFsmEngine>) -> Result<HostReference, VmError> {
        let id = self.next_handle.fetch_add(1, Ordering::Relaxed) + 1;
        self.handles.write().insert(id, engine);
        let handle = FsmEngineHandle {
            id,
            scope_id: self.scope_id,
        };
        fsm_engine_host_type().wrap(handle)
    }

    fn resolve_ref(&self, href: &HostReference) -> Result<Arc<dyn DynFsmEngine>, VmError> {
        let h = *fsm_engine_host_type().unwrap(href).map_err(|_| {
            VmError::new(
                ErrorKind::Type,
                "expected opaque parrot.fsm.engine capability handle",
            )
        })?;
        if h.scope_id != self.scope_id {
            return Err(VmError::new(
                ErrorKind::Restriction,
                "foreign-scope FSM engine capability handle rejected",
            ));
        }
        self.handles.read().get(&h.id).cloned().ok_or_else(|| {
            VmError::new(
                ErrorKind::Host,
                "revoked or unknown FSM engine capability handle",
            )
        })
    }

    fn is_valid_ref(&self, href: &HostReference) -> bool {
        self.resolve_ref(href).is_ok()
    }

    fn compile_definition(
        &self,
        def: StateMachineDefinition<String>,
    ) -> Result<HostReference, VmError> {
        let (actions, conditions, distributions, revision, clock) = {
            let handlers = self.handlers.read();
            if handlers.revision.is_some() && handlers.dirty {
                return Err(VmError::new(
                    ErrorKind::Restriction,
                    "unpublished FSM handler changes",
                ));
            }
            (
                handlers.actions.clone(),
                handlers.conditions.clone(),
                handlers.distributions.clone(),
                handlers.revision,
                handlers.clock.clone(),
            )
        };
        let engine = StateMachineEngine::new(
            def,
            actions,
            conditions,
            distributions,
            None,
            None,
            clock,
            None,
            ExecutionOptions::default(),
        )
        .and_then(|engine| match revision {
            Some(revision) => engine.with_handler_revision(revision),
            None => Ok(engine),
        })
        .map_err(|e| VmError::new(ErrorKind::Assertion, e.to_string()))?;
        let dyn_eng: Arc<dyn DynFsmEngine> = Arc::new(TypedEngineAdapter::new(Arc::new(engine)));
        self.registry.register_dyn(dyn_eng.clone());
        self.alloc_handle(dyn_eng)
    }

    fn load_file_sandboxed(&self, rel_path: &str) -> Result<HostReference, VmError> {
        let root = self.allowed_file_root.read().clone().ok_or_else(|| {
            VmError::new(
                ErrorKind::Restriction,
                "fsm-load-file disabled: no allowed_file_root configured",
            )
        })?;
        let canon_root = std::fs::canonicalize(&root).map_err(|e| {
            VmError::new(ErrorKind::Io, format!("invalid allowed_file_root: {}", e))
        })?;
        let req_path = Path::new(rel_path);
        if req_path.is_absolute() {
            return Err(VmError::new(
                ErrorKind::Restriction,
                "fsm-load-file forbids absolute paths",
            ));
        }
        let candidate = canon_root.join(req_path);
        let canon_target = std::fs::canonicalize(&candidate).map_err(|e| {
            VmError::new(
                ErrorKind::Io,
                format!("fsm-load-file cannot open '{}': {}", rel_path, e),
            )
        })?;
        if !canon_target.starts_with(&canon_root) {
            return Err(VmError::new(
                ErrorKind::Restriction,
                format!("fsm-load-file path traversal denied: '{}'", rel_path),
            ));
        }
        let source = std::fs::read_to_string(&canon_target)
            .map_err(|e| VmError::new(ErrorKind::Io, format!("read failed: {}", e)))?;
        let ext = canon_target
            .extension()
            .and_then(|s| s.to_str())
            .unwrap_or("");
        let def = if ext == "ss" || ext == "scm" {
            SchemeFsmLoader::load_l1_scheme(&source)
        } else {
            SchemeFsmLoader::load_l0_sexp(&source)
        }
        .map_err(|e| VmError::new(ErrorKind::Assertion, e.to_string()))?;
        self.compile_definition(def)
    }

    fn create_remote_handle(
        &self,
        uri: &str,
        machine_id: Option<&str>,
    ) -> Result<HostReference, VmError> {
        if !uri.starts_with("parrot://") {
            return Err(VmError::new(
                ErrorKind::Type,
                "fsm-remote-ref requires a parrot:// URI",
            ));
        }
        let transport = self.remote_transport.read().clone().ok_or_else(|| {
            VmError::new(
                ErrorKind::Restriction,
                "fsm-remote-ref requires remote_transport configured on FsmHostContext",
            )
        })?;
        let (endpoint_uri, resolved_machine) = match machine_id {
            Some(m) => (uri.to_owned(), m.to_owned()),
            None => {
                let Some((base, frag)) = uri.split_once('#') else {
                    return Err(VmError::new(
                        ErrorKind::Type,
                        "fsm-remote-ref requires either '#machine-id' fragment or explicit machine-id argument",
                    ));
                };
                (base.to_owned(), frag.to_owned())
            }
        };
        let client: Arc<dyn DynFsmEngine> = Arc::new(RemoteFsmClient::new(
            endpoint_uri,
            resolved_machine,
            true, // Wire 1.0 +datum native S-Expr negotiation
            transport,
        ));
        self.alloc_handle(client)
    }
}

/// Async FSM command submitted when `(parrot fsm)` is driven via `PendingToken` suspension.
pub enum PendingFsmWork {
    Op {
        token: PendingToken,
        task: Box<dyn FnOnce() -> Result<Datum, String> + Send + 'static>,
    },
}

/// Build the full `(parrot fsm (1))` R6RS native library (synchronous mode, usable inside any VM
/// or `SchemeActor` via `HostOptions::with_native_library`).
pub fn build_parrot_fsm_library(
    host_ctx: FsmHostContext,
) -> parrot_scheme_rust::Result<NativeLibrary> {
    build_library_inner(host_ctx, None)
}

/// Build the full `(parrot fsm (1))` R6RS native library with true `PendingToken` async suspension
/// for all instance/event/inference/simulation calls (TECH_DESIGN_11 §8.2.3).
pub fn build_parrot_fsm_async_library(
    host_ctx: FsmHostContext,
    tx: mpsc::UnboundedSender<PendingFsmWork>,
) -> parrot_scheme_rust::Result<NativeLibrary> {
    build_library_inner(host_ctx, Some(WorkSender::External(tx)))
}

#[derive(Clone)]
pub(super) enum WorkSender {
    External(mpsc::UnboundedSender<PendingFsmWork>),
    Driver(mpsc::Sender<PendingFsmWork>),
}

fn dispatch_op(
    ctx: &mut parrot_scheme_rust::NativeContext<'_>,
    async_tx: &Option<WorkSender>,
    work: impl FnOnce() -> Result<Datum, String> + Send + 'static,
) -> parrot_scheme_rust::Result<HostOutcome> {
    if let Some(tx) = async_tx {
        let token = ctx.pending(std::time::Duration::from_secs(30), || Ok(()), || Ok(()))?;
        let pending = PendingFsmWork::Op {
            token: token.clone(),
            task: Box::new(work),
        };
        match tx {
            WorkSender::External(tx) => tx
                .send(pending)
                .map_err(|_| VmError::new(ErrorKind::Host, "async FSM driver closed"))?,
            WorkSender::Driver(tx) => tx.try_send(pending).map_err(|_| {
                VmError::new(ErrorKind::Resource, "async FSM driver busy or closed")
            })?,
        }
        Ok(HostOutcome::Pending(token))
    } else {
        let datum =
            crate::execution::callback(work).map_err(|e| VmError::new(ErrorKind::Host, e))?;
        let root = ctx.import(&datum)?;
        Ok(HostOutcome::Done(vec![root]))
    }
}

pub(super) fn build_library_inner(
    host_ctx: FsmHostContext,
    async_tx: Option<WorkSender>,
) -> parrot_scheme_rust::Result<NativeLibrary> {
    let mut fns = BTreeMap::<String, NativeFunction>::new();

    // 1. (fsm-define def-datum) -> opaque HostReference
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-define".into(),
            NativeFunction::new(1, 1, move |ctx, args| {
                let datum = ctx.export(&args[0])?;
                let def = SchemeFsmLoader::parse_datum(&datum)
                    .map_err(|e| VmError::new(ErrorKind::Host, e.to_string()))?;
                let href = h.compile_definition(def)?;
                Ok(vec![ctx.import_reference(href)?])
            })?,
        );
    }

    // 2. (fsm-load-file rel-path) -> opaque HostReference (sandboxed under allowed_file_root)
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-load-file".into(),
            NativeFunction::new(1, 1, move |ctx, args| {
                let path = datum_to_symbol_or_string(&ctx.export(&args[0])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let href = crate::execution::callback(|| h.load_file_sandboxed(&path))?;
                Ok(vec![ctx.import_reference(href)?])
            })?,
        );
    }

    // 3. (fsm-lookup-engine machine-id) -> opaque HostReference or #f
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-lookup-engine".into(),
            NativeFunction::new(1, 1, move |ctx, args| {
                let id = datum_to_symbol_or_string(&ctx.export(&args[0])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                match h.registry.get(&id) {
                    Some(eng) => {
                        let href = h.alloc_handle(eng)?;
                        Ok(vec![ctx.import_reference(href)?])
                    }
                    None => Ok(vec![ctx.import(&Datum::Boolean(false))?]),
                }
            })?,
        );
    }

    // 4. (fsm-remote-ref parrot-uri [machine-id]) -> opaque HostReference over Wire 1.0 +datum
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-remote-ref".into(),
            NativeFunction::new(1, 2, move |ctx, args| {
                let uri = datum_to_symbol_or_string(&ctx.export(&args[0])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let mid = if args.len() >= 2 {
                    Some(
                        datum_to_symbol_or_string(&ctx.export(&args[1])?)
                            .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?,
                    )
                } else {
                    None
                };
                let href = h.create_remote_handle(&uri, mid.as_deref())?;
                Ok(vec![ctx.import_reference(href)?])
            })?,
        );
    }

    // 5-7. Scheme-side SPI registration before `fsm-define` / `fsm-load-file`
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-register-action!".into(),
            NativeFunction::new(2, 2, move |ctx, args| {
                let name = datum_to_symbol_or_string(&ctx.export(&args[0])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let src = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                h.register_scheme_action(name, src);
                Ok(vec![ctx.import(&Datum::Boolean(true))?])
            })?,
        );
    }
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-register-condition!".into(),
            NativeFunction::new(2, 2, move |ctx, args| {
                let name = datum_to_symbol_or_string(&ctx.export(&args[0])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let src = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                h.register_scheme_condition(name, src);
                Ok(vec![ctx.import(&Datum::Boolean(true))?])
            })?,
        );
    }
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-register-distribution!".into(),
            NativeFunction::new(2, 2, move |ctx, args| {
                let name = datum_to_symbol_or_string(&ctx.export(&args[0])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let src = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                h.register_scheme_distribution(name, src);
                Ok(vec![ctx.import(&Datum::Boolean(true))?])
            })?,
        );
    }

    // 8. (fsm-engine? obj) -> #t if live unforgeable FSM HostReference in current scope
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-engine?".into(),
            NativeFunction::new(1, 1, move |ctx, args| {
                let ok = ctx
                    .export_reference(&args[0])
                    .map(|href| h.is_valid_ref(&href))
                    .unwrap_or(false);
                Ok(vec![ctx.import(&Datum::Boolean(ok))?])
            })?,
        );
    }

    // 9. (fsm-deterministic? engine) -> boolean
    {
        let h = host_ctx.clone();
        fns.insert(
            "fsm-deterministic?".into(),
            NativeFunction::new(1, 1, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                Ok(vec![
                    ctx.import(&Datum::Boolean(eng.is_purely_deterministic()))?,
                ])
            })?,
        );
    }

    // 10. (fsm-create engine instance-id [ctx-alist])
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-create".into(),
            NativeFunction::asynchronous(2, 3, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let map = if args.len() >= 3 {
                    datum_to_context_map(&ctx.export(&args[2])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    ContextMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let snap = eng
                        .create_json(&inst_id, None, map)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&snap))
                })
            })?,
        );
    }

    // 11. (fsm-create-from engine instance-id initial-state [ctx-alist])
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-create-from".into(),
            NativeFunction::asynchronous(3, 4, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let state = datum_to_symbol_or_string(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let map = if args.len() >= 4 {
                    datum_to_context_map(&ctx.export(&args[3])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    ContextMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let snap = eng
                        .create_json(&inst_id, Some(&state), map)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&snap))
                })
            })?,
        );
    }

    // 12. (fsm-instance engine instance-id) -> snapshot alist or #f
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-instance".into(),
            NativeFunction::asynchronous(2, 2, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                dispatch_op(ctx, &tx, move || {
                    match eng.get_json(&inst_id).map_err(|e| e.to_string())? {
                        Some(v) => Ok(json_to_kebab_datum(&v)),
                        None => Ok(Datum::Boolean(false)),
                    }
                })
            })?,
        );
    }

    // 13. (fsm-fire engine instance-id event [input-alist])
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-fire".into(),
            NativeFunction::asynchronous(3, 4, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let event = datum_to_symbol_or_string(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let input = if args.len() >= 4 {
                    datum_to_context_map(&ctx.export(&args[3])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    InputMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let res = eng
                        .fire_json(&inst_id, None, &event, input, None, None, None, None)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&res))
                })
            })?,
        );
    }

    // 14. (fsm-fire-id engine instance-id event-id event [input-alist])
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-fire-id".into(),
            NativeFunction::asynchronous(4, 5, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let event_id = datum_to_symbol_or_string(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let event = datum_to_symbol_or_string(&ctx.export(&args[3])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let input = if args.len() >= 5 {
                    datum_to_context_map(&ctx.export(&args[4])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    InputMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let res = eng
                        .fire_json(
                            &inst_id,
                            Some(&event_id),
                            &event,
                            input,
                            None,
                            None,
                            None,
                            None,
                        )
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&res))
                })
            })?,
        );
    }

    // 15. (fsm-fire-seeded engine instance-id event seed [input-alist])
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-fire-seeded".into(),
            NativeFunction::asynchronous(4, 5, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let event = datum_to_symbol_or_string(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let seed = u64::try_from(
                    datum_to_i64(&ctx.export(&args[3])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?,
                )
                .map_err(|_| VmError::new(ErrorKind::Type, "negative FSM seed"))?;
                let input = if args.len() >= 5 {
                    datum_to_context_map(&ctx.export(&args[4])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    InputMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let res = eng
                        .fire_json(
                            &inst_id,
                            None,
                            &event,
                            input,
                            Some("seeded"),
                            Some(seed),
                            None,
                            None,
                        )
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&res))
                })
            })?,
        );
    }

    // 16. (fsm-evaluate engine instance-id [input-alist])
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-evaluate".into(),
            NativeFunction::asynchronous(2, 3, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let input = if args.len() >= 3 {
                    datum_to_context_map(&ctx.export(&args[2])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    InputMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let res = eng
                        .evaluate_json(&inst_id, None, input)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&res))
                })
            })?,
        );
    }

    // 17. (fsm-handle-timeout engine instance-id expected-version expected-state)
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-handle-timeout".into(),
            NativeFunction::asynchronous(4, 4, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let ver = u64::try_from(
                    datum_to_i64(&ctx.export(&args[2])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?,
                )
                .map_err(|_| VmError::new(ErrorKind::Type, "negative FSM version"))?;
                let st = datum_to_symbol_or_string(&ctx.export(&args[3])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                dispatch_op(ctx, &tx, move || {
                    let res = eng
                        .handle_timeout_json(&inst_id, ver, &st)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&res))
                })
            })?,
        );
    }

    // 18-20. (fsm-pause ...), (fsm-restore ...), (fsm-reopen ...)
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-pause".into(),
            NativeFunction::asynchronous(2, 2, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                dispatch_op(ctx, &tx, move || {
                    let res = eng.pause_json(&inst_id).map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&res))
                })
            })?,
        );
    }
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-restore".into(),
            NativeFunction::asynchronous(2, 2, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                dispatch_op(ctx, &tx, move || {
                    match eng.restore_json(&inst_id).map_err(|e| e.to_string())? {
                        Some(v) => Ok(json_to_kebab_datum(&v)),
                        None => Ok(Datum::Boolean(false)),
                    }
                })
            })?,
        );
    }
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-reopen".into(),
            NativeFunction::asynchronous(4, 4, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let inst_id = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let target = datum_to_symbol_or_string(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let reason = datum_to_symbol_or_string(&ctx.export(&args[3])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                dispatch_op(ctx, &tx, move || {
                    let res = eng
                        .reopen_json(&inst_id, &target, &reason)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&res))
                })
            })?,
        );
    }

    // 21. (fsm-distribution engine state event [ctx-alist] [input-alist]) -> exact R6RS rationals!
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-distribution".into(),
            NativeFunction::asynchronous(3, 5, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let state = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let event = datum_to_symbol_or_string(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let c_map = if args.len() >= 4 {
                    datum_to_context_map(&ctx.export(&args[3])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    ContextMap::new()
                };
                let i_map = if args.len() >= 5 {
                    datum_to_context_map(&ctx.export(&args[4])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    InputMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let val = eng
                        .step_distribution_json(
                            &state,
                            &event,
                            c_map,
                            i_map,
                            ExactInferenceBudget::default(),
                        )
                        .map_err(|e| e.to_string())?;
                    Ok(exact_step_dist_json_to_datum(&val))
                })
            })?,
        );
    }

    // 22. (fsm-evolve-belief engine initial-state events-list [ctx-alist]) -> exact R6RS rationals!
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-evolve-belief".into(),
            NativeFunction::asynchronous(3, 4, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let state = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let ev_list = parse_event_steps_datum(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let c_map = if args.len() >= 4 {
                    datum_to_context_map(&ctx.export(&args[3])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    ContextMap::new()
                };
                dispatch_op(ctx, &tx, move || {
                    let val = eng
                        .evolve_belief_json(&state, ev_list, c_map, ExactInferenceBudget::default())
                        .map_err(|e| e.to_string())?;
                    Ok(exact_belief_json_to_datum(&val))
                })
            })?,
        );
    }

    // 23. (fsm-simulate engine initial-state events-list [ctx-alist] [opts-alist])
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-simulate".into(),
            NativeFunction::asynchronous(3, 5, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let state = datum_to_symbol_or_string(&ctx.export(&args[1])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let steps = parse_event_steps_datum(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let c_map = if args.len() >= 4 {
                    datum_to_context_map(&ctx.export(&args[3])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?
                } else {
                    ContextMap::new()
                };
                let mut cfg = SimulationConfig::default();
                let mut plan = SimulationPlan::Sequence {
                    steps: steps.clone(),
                };
                if args.len() >= 5 {
                    let opts_val = datum_to_json(&ctx.export(&args[4])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                    if let Some(t) = opts_val.get("trials") {
                        cfg.trials = t
                            .as_u64()
                            .and_then(|n| usize::try_from(n).ok())
                            .filter(|n| (1..=100_000).contains(n))
                            .ok_or_else(|| {
                                VmError::new(ErrorKind::Type, "trials outside 1..=100000")
                            })?;
                    }
                    if let Some(s) = opts_val.get("seed") {
                        cfg.seed = s
                            .as_u64()
                            .ok_or_else(|| VmError::new(ErrorKind::Type, "invalid FSM seed"))?;
                    }
                    if opts_val.get("action-mode").and_then(Value::as_str)
                        == Some("pure-context-actions")
                    {
                        cfg.action_mode = SimActionMode::PureContextActions;
                    }
                    if opts_val.get("mode").and_then(Value::as_str) == Some("repeat-until-terminal")
                        && let Some(ev) = steps.first().cloned()
                    {
                        let max_steps = match opts_val.get("max-steps") {
                            None => 100,
                            Some(value) => value
                                .as_u64()
                                .and_then(|n| usize::try_from(n).ok())
                                .filter(|n| *n > 0)
                                .ok_or_else(|| {
                                    VmError::new(ErrorKind::Type, "invalid FSM max-steps")
                                })?,
                        };
                        plan = SimulationPlan::RepeatUntilTerminal {
                            event: ev,
                            max_steps,
                        };
                    }
                }
                dispatch_op(ctx, &tx, move || {
                    let val = eng
                        .simulate_json(&state, plan, c_map, cfg)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&val))
                })
            })?,
        );
    }

    // 24. (fsm-replay engine snapshot-alist event input-alist decision-alist) -> bit-exact replay
    {
        let h = host_ctx.clone();
        let tx = async_tx.clone();
        fns.insert(
            "fsm-replay".into(),
            NativeFunction::asynchronous(5, 5, move |ctx, args| {
                let eng = resolve_arg_engine(&h, ctx, &args[0])?;
                let mut snap_val = kebab_json_to_snake(
                    datum_to_json(&ctx.export(&args[1])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?,
                );
                // In R6RS Scheme, an empty map `{}` and empty list `[]` both normalize to `'()`.
                // Coerce empty array `context: []` back to empty object `{}` for `InstanceSnapshot`.
                if let Some(obj) = snap_val.as_object_mut()
                    && matches!(obj.get("context"), Some(Value::Array(a)) if a.is_empty())
                {
                    obj.insert("context".into(), Value::Object(serde_json::Map::new()));
                }
                let event = datum_to_symbol_or_string(&ctx.export(&args[2])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let input = datum_to_context_map(&ctx.export(&args[3])?)
                    .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?;
                let dec_val = kebab_json_to_snake(
                    datum_to_json(&ctx.export(&args[4])?)
                        .map_err(|e| VmError::new(ErrorKind::Type, e.to_string()))?,
                );
                let decision: DecisionRecord = serde_json::from_value(dec_val).map_err(|e| {
                    VmError::new(ErrorKind::Type, format!("invalid decision record: {}", e))
                })?;
                dispatch_op(ctx, &tx, move || {
                    let val = eng
                        .replay_step_json(snap_val, &event, input, decision)
                        .map_err(|e| e.to_string())?;
                    Ok(json_to_kebab_datum(&val))
                })
            })?,
        );
    }

    NativeLibrary::new("parrot fsm", vec![1], fns)
}

/// Pure-Scheme host runner preloaded with `(rnrs)`, `(parrot actor)`, `(parrot component)`,
/// and `(parrot fsm)` using zero-bootstrap `SharedTemplate`, supporting both synchronous eval
/// and genuine `PendingToken` async suspension/resumption.
pub struct SchemeFsmHost {
    host_ctx: FsmHostContext,
    template: Arc<VmTemplate>,
    pub(super) limits: Limits,
    pub(super) async_slots: Arc<tokio::sync::Semaphore>,
}

impl SchemeFsmHost {
    pub fn new(host_ctx: FsmHostContext) -> Result<Self, FsmError> {
        Self::with_async_capacity(host_ctx, 32)
    }

    pub fn with_async_capacity(
        host_ctx: FsmHostContext,
        capacity: usize,
    ) -> Result<Self, FsmError> {
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&capacity) {
            return Err(FsmError::InvalidArgument(
                "invalid async FSM capacity".into(),
            ));
        }
        let mut security = EngineSecurityPolicy::trusted_host();
        security.allow_filesystem = false;
        let fsm_lib = build_parrot_fsm_library(host_ctx.clone())
            .map_err(|e| FsmError::Internal(format!("build (parrot fsm) lib: {:?}", e)))?;
        let template = build_shared_template(security, &[fsm_lib])
            .map_err(|e| FsmError::Internal(format!("build shared template: {}", e)))?;
        Ok(Self {
            host_ctx,
            template,
            async_slots: Arc::new(tokio::sync::Semaphore::new(capacity)),
            limits: Limits {
                instructions: 1_000_000,
                heap_bytes: 32 << 20,
                heap_objects: 100_000,
                ..Default::default()
            },
        })
    }

    pub fn host_context(&self) -> &FsmHostContext {
        &self.host_ctx
    }

    /// Synchronously evaluate a Scheme host program and export its final value.
    pub fn eval_program(&self, source: &str) -> Result<Datum, FsmError> {
        let mut vm = Vm::from_template(&self.template, self.limits.clone())
            .map_err(|e| FsmError::Internal(format!("VM from template: {:?}", e)))?;
        let res = vm
            .eval(source)
            .map_err(|e| FsmError::InvalidArgument(format!("Scheme program failed: {:?}", e)))?;
        let Some(last) = res.objects.last() else {
            return Ok(Datum::Boolean(true));
        };
        vm.export_value(last)
            .map_err(|e| FsmError::Internal(format!("export program value: {:?}", e)))
    }

    /// Evaluate with a 30-second total deadline. Use eval_program_until for
    /// typed admission and uncertain-outcome errors.
    pub async fn eval_program_async(&self, source: &str) -> Result<Datum, FsmError> {
        self.eval_program_until(
            source,
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        )
        .await
        .map_err(|error| match error {
            crate::SchemeAsyncError::Evaluation(err) => err,
            other => FsmError::Internal(other.to_string()),
        })
    }
}

fn resolve_arg_engine(
    host_ctx: &FsmHostContext,
    ctx: &parrot_scheme_rust::NativeContext<'_>,
    arg: &parrot_scheme_rust::Root,
) -> Result<Arc<dyn DynFsmEngine>, VmError> {
    let href = ctx.export_reference(arg).map_err(|_| {
        VmError::new(
            ErrorKind::Type,
            "expected opaque parrot.fsm.engine handle (string spoofing rejected)",
        )
    })?;
    host_ctx.resolve_ref(&href)
}

fn parse_event_steps_datum(datum: &Datum) -> Result<Vec<EventStep>, FsmError> {
    let Datum::List(items, None) = datum else {
        return Err(FsmError::InvalidArgument(
            "expected list of events for belief/simulation".into(),
        ));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            Datum::String(s) | Datum::Symbol(s) => out.push(EventStep::new(s.clone())),
            Datum::List(sub, None) if !sub.is_empty() => {
                let ev = datum_to_symbol_or_string(&sub[0])?;
                let input = if sub.len() >= 2 {
                    datum_to_context_map(&sub[1])?
                } else {
                    InputMap::new()
                };
                out.push(EventStep::new(ev).with_input(input));
            }
            other => {
                return Err(FsmError::InvalidArgument(format!(
                    "invalid event step datum: {:?}",
                    other
                )));
            }
        }
    }
    Ok(out)
}

/// Convert `StepDistribution` JSON into Scheme alist where every state probability is a true
/// R6RS exact rational (`1/6`, `1/3`, `1/2`) whenever `exact == true`.
fn exact_step_dist_json_to_datum(val: &Value) -> Datum {
    let exact = val.get("exact").and_then(Value::as_bool).unwrap_or(false);
    let evaluated = val
        .get("joint_states_evaluated")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let probs_alist = probs_obj_to_exact_alist(val.get("probabilities"));
    Datum::List(
        vec![
            Datum::List(
                vec![Datum::Symbol("exact".into())],
                Some(Box::new(Datum::Boolean(exact))),
            ),
            Datum::List(
                vec![Datum::Symbol("joint-states-evaluated".into())],
                Some(Box::new(Datum::Number(Number::integer(evaluated)))),
            ),
            Datum::List(
                vec![Datum::Symbol("probabilities".into())],
                Some(Box::new(probs_alist)),
            ),
        ],
        None,
    )
}

fn exact_belief_json_to_datum(val: &Value) -> Datum {
    let exact = val.get("exact").and_then(Value::as_bool).unwrap_or(false);
    let dist_alist = probs_obj_to_exact_alist(val.get("distribution"));
    Datum::List(
        vec![
            Datum::List(
                vec![Datum::Symbol("exact".into())],
                Some(Box::new(Datum::Boolean(exact))),
            ),
            Datum::List(
                vec![Datum::Symbol("distribution".into())],
                Some(Box::new(dist_alist)),
            ),
        ],
        None,
    )
}

fn probs_obj_to_exact_alist(probs: Option<&Value>) -> Datum {
    let mut pairs = Vec::new();
    if let Some(obj) = probs.and_then(Value::as_object) {
        for (state, ep_val) in obj {
            let ep: ExactProb = serde_json::from_value(ep_val.clone()).unwrap_or(ExactProb::ZERO);
            pairs.push(Datum::List(
                vec![Datum::Symbol(state.clone())],
                Some(Box::new(exact_prob_to_datum(ep))),
            ));
        }
    }
    Datum::List(pairs, None)
}
