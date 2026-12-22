use crate::{
    ActorCapabilityMask, CapabilityRegistry, Context, Datum, Error, Mode, Result,
    actor_lib::{
        ActiveSliceContext, ActorCommand, SliceGuard, build_parrot_actor_library,
        build_parrot_component_library,
    },
    resident::is_recoverable_error,
    value::{self, ProtocolProfile},
};
use parrot_scheme_rust::{
    CompiledCache, CompiledCacheStats, EngineSecurityPolicy, Error as VmError, ErrorKind, Limits,
    NativeLibrary, RunState, Vm, VmTemplate, VmTemplateConfig,
};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

pub type SharedTemplate = Arc<VmTemplate>;

/// VM startup mode for Parrot Scheme execution:
/// - `Shared` (default in Parrot): zero-bootstrap `Vm::from_template` + `CompiledCache`.
/// - `Isolated` (opt-in / embedded parity): independent `Vm::new` heap & bootstrap per VM.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VmExecutionMode {
    #[default]
    Shared,
    Isolated,
}

/// Host runtime options controlling VM sharing mode, security profile, compilation cache,
/// error recovery semantics, and extra native libraries.
#[derive(Clone)]
pub struct HostOptions {
    pub mode: VmExecutionMode,
    pub security: EngineSecurityPolicy,
    pub cache_capacity: usize,
    pub max_concurrent_outbound: usize,
    pub capabilities: ActorCapabilityMask,
    pub recoverable_errors: bool,
    pub extra_native_libraries: Vec<NativeLibrary>,
    pub protocol_profile: ProtocolProfile,
    pub limits: Limits,
}

impl Default for HostOptions {
    fn default() -> Self {
        let mut security = EngineSecurityPolicy::trusted_host();
        security.allow_filesystem = false;
        Self {
            mode: VmExecutionMode::Shared,
            security,
            cache_capacity: 256,
            max_concurrent_outbound: 16,
            capabilities: ActorCapabilityMask::DEFAULT_BRIDGE,
            recoverable_errors: false,
            extra_native_libraries: Vec::new(),
            protocol_profile: ProtocolProfile::PortableV1,
            limits: Limits {
                instructions: 500_000,
                heap_bytes: 32 << 20,
                heap_objects: 90_000,
                source_bytes: 64 << 10,
                output_bytes: 4096,
                number_bits: 256,
                ..Default::default()
            },
        }
    }
}

impl HostOptions {
    pub fn isolated() -> Self {
        Self {
            mode: VmExecutionMode::Isolated,
            ..Self::default()
        }
    }

    pub fn with_mode(mut self, mode: VmExecutionMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_security(mut self, policy: EngineSecurityPolicy) -> Self {
        self.security = policy;
        self
    }

    pub fn with_recoverable_errors(mut self, enabled: bool) -> Self {
        self.recoverable_errors = enabled;
        self
    }

    pub fn with_capabilities(mut self, capabilities: ActorCapabilityMask) -> Self {
        self.capabilities = capabilities;
        self
    }

    pub fn with_native_library(mut self, lib: NativeLibrary) -> Self {
        self.extra_native_libraries.push(lib);
        self
    }

    pub fn with_protocol_profile(mut self, profile: ProtocolProfile) -> Self {
        self.protocol_profile = profile;
        self
    }
}

pub(crate) struct HostRuntime {
    pub(crate) options: HostOptions,
    pub(crate) template: Option<SharedTemplate>,
    pub(crate) cache: CompiledCache,
}

impl HostRuntime {
    pub(crate) fn new(options: HostOptions) -> Result<Arc<Self>> {
        let template = match options.mode {
            VmExecutionMode::Shared => {
                if options.extra_native_libraries.is_empty()
                    && options.security.policy_digest()
                        == HostOptions::default().security.policy_digest()
                {
                    Some(default_shared_template()?)
                } else {
                    Some(build_shared_template(
                        options.security.clone(),
                        &options.extra_native_libraries,
                    )?)
                }
            }
            VmExecutionMode::Isolated => None,
        };
        let cache = CompiledCache::new(options.cache_capacity);
        Ok(Arc::new(Self {
            options,
            template,
            cache,
        }))
    }

    pub(crate) fn cache_stats(&self) -> CompiledCacheStats {
        self.cache.stats()
    }
}

static DEFAULT_TEMPLATE: OnceLock<SharedTemplate> = OnceLock::new();

/// Process-wide immutable `VmTemplate` preloaded with `(rnrs)`, `(parrot actor (1))`,
/// and `(parrot component (1))`, filesystem disabled. Built once and shared zero-copy.
pub fn default_shared_template() -> Result<SharedTemplate> {
    if let Some(tpl) = DEFAULT_TEMPLATE.get() {
        return Ok(tpl.clone());
    }
    let default_opts = HostOptions::default();
    let tpl = build_shared_template(default_opts.security, &[])?;
    let _ = DEFAULT_TEMPLATE.set(tpl.clone());
    Ok(DEFAULT_TEMPLATE.get().cloned().unwrap_or(tpl))
}

/// Build a custom immutable `VmTemplate` with Parrot's `(parrot actor)` & `(parrot component)`
/// plus any caller-provided domain `NativeLibrary` modules.
pub fn build_shared_template(
    policy: EngineSecurityPolicy,
    extra_native_libraries: &[NativeLibrary],
) -> Result<SharedTemplate> {
    let mut cfg = VmTemplateConfig::with_policy(policy);
    cfg.native_libraries.push(build_parrot_actor_library()?);
    cfg.native_libraries
        .push(build_parrot_component_library()?);
    for lib in extra_native_libraries {
        cfg.native_libraries.push(lib.clone());
    }
    Ok(Arc::new(VmTemplate::try_new(cfg)?))
}

struct Session {
    vm: Vm,
    counters: crate::metrics::Counters,
    closed: bool,
}

impl Drop for Session {
    fn drop(&mut self) {
        if !self.closed && self.vm.close_interaction().is_err() {
            self.counters.lock().cleanup_failures += 1;
        }
    }
}

impl Context {
    /// Run trusted source with an owned input. Requires a Tokio runtime with time enabled.
    /// Dropping this future closes the VM, but cannot roll back a dispatched write.
    pub async fn run(&self, name: &str, source: &str, input: Datum) -> Result<Datum> {
        self.evaluate(name, source, input, &[]).await
    }

    pub(crate) async fn evaluate(
        &self,
        name: &str,
        source: &str,
        input: Datum,
        extra_libraries: &[(&str, &str)],
    ) -> Result<Datum> {
        let libs: Vec<(String, String)> = extra_libraries
            .iter()
            .map(|(n, s)| ((*n).to_string(), (*s).to_string()))
            .collect();
        self.traced("bridge.evaluate", |ctx| async move {
            let refs: Vec<(&str, &str)> = libs
                .iter()
                .map(|(n, s)| (n.as_str(), s.as_str()))
                .collect();
            ctx.evaluate_inner(name, source, input, &refs).await
        })
        .await
    }

    async fn evaluate_inner(
        &self,
        name: &str,
        source: &str,
        input: Datum,
        extra_libraries: &[(&str, &str)],
    ) -> Result<Datum> {
        self.remaining()?;
        value::check_with_profile(&input, self.runtime.options.protocol_profile)?;
        self.charge()?;
        let _vm = self.enter(true)?;
        let mut active = self.clone();
        active.in_call = true;
        let counters = &self.generation.counters;
        let _timer = counters.begin(true);

        let rt = &self.runtime;
        let opts = &rt.options;

        let mut session = if let Some(template) = &rt.template {
            let compiled = rt
                .cache
                .get_or_compile_with_libraries(template, name, source, extra_libraries)?;
            let mut vm = Vm::from_template(template, opts.limits.clone())?;
            vm.start_compiled(&compiled)?;
            Session {
                counters: counters.clone(),
                vm,
                closed: false,
            }
        } else {
            let mut vm = Vm::new(opts.limits.clone())?;
            if !opts.security.allow_filesystem {
                vm.set_filesystem(None)?;
            }
            vm.add_native_library(build_parrot_actor_library()?)?;
            vm.add_native_library(build_parrot_component_library()?)?;
            for lib in &opts.extra_native_libraries {
                vm.add_native_library(lib.clone())?;
            }
            vm.apply_security_policy(opts.security.clone())?;
            for &(lib_name, lib_src) in extra_libraries {
                vm.add_library_source_named(lib_name, lib_src)?;
            }
            vm.start_named(name, source)?;
            Session {
                counters: counters.clone(),
                vm,
                closed: false,
            }
        };

        let vm = &mut session.vm;
        let (tx, mut rx) = mpsc::channel(opts.max_concurrent_outbound.max(1));
        let trace_id = self.trace.as_ref().map(|t| format!("{t:?}"));
        let mut slice_ctx = Some(ActiveSliceContext {
            self_path: format!("/bridge/{name}"),
            input,
            sender: None,
            reply_to: None,
            trace_id,
            capabilities: opts.capabilities,
            deadline: self.deadline,
            explicit_reply: None,
            registry: CapabilityRegistry::default(),
            pending_tx: tx,
            counters: Some(counters.clone()),
        });

        let result = loop {
            self.remaining()?;
            let step = {
                let _guard = SliceGuard::enter(&mut slice_ctx);
                vm.run_slice(512)
            };
            match step? {
                RunState::Yielded => tokio::task::yield_now().await,
                RunState::Waiting { remaining } => {
                    let mut pending = rx.try_recv().map_err(|_| Error::InvalidValue)?;
                    if let Some(slot) = pending.slot.as_mut() {
                        slot.dequeue();
                    }
                    let budget = remaining.min(self.remaining()?);
                    let (mode, key, body) = match pending.command {
                        ActorCommand::ComponentCall { key, body } => (Mode::Call, key, body),
                        ActorCommand::Ask { target, body, .. } => (Mode::Ask, target, body),
                        ActorCommand::Tell { target, body } => (Mode::Tell, target, body),
                        _ => {
                            return Err(Error::Denied);
                        }
                    };
                    let dispatch_res = tokio::select! {
                        biased;
                        _ = self.closed.cancelled() => return Err(Error::OutcomeUnknown),
                        result = tokio::time::timeout(budget, active.dispatch(mode, key, body)) => {
                            match result {
                                Ok(inner) => inner,
                                Err(_) => return Err(Error::OutcomeUnknown),
                            }
                        }
                    };
                    match dispatch_res {
                        Ok(reply) => {
                            let accepted =
                                self.remaining().is_ok() && pending.token.succeed(vec![reply])?;
                            if let Some(slot) = pending.slot {
                                slot.deliver(accepted)?;
                            }
                        }
                        Err(err) => {
                            if opts.recoverable_errors && is_recoverable_error(&err) {
                                let vm_err = VmError::new(ErrorKind::Host, err.to_string());
                                let accepted =
                                    self.remaining().is_ok() && pending.token.fail(vm_err);
                                if let Some(slot) = pending.slot {
                                    slot.deliver(accepted)?;
                                }
                            } else {
                                return Err(err);
                            }
                        }
                    }
                }
                RunState::Complete(result) => {
                    self.remaining()?;
                    if result.exit_status.is_some() || result.objects.len() != 1 {
                        return Err(Error::InvalidValue);
                    }
                    let answer = vm.export_value(&result.objects[0])?;
                    value::check_with_profile(&answer, opts.protocol_profile)?;
                    break answer;
                }
            }
        };
        let closed = vm.close_interaction();
        session.closed = true;
        closed.inspect_err(|_| counters.lock().cleanup_failures += 1)?;
        Ok(result)
    }
}
