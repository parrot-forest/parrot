//! Optional in-process Scheme host. Only register trusted code.
//! Every invocation gets a fresh VM and a closed set of capabilities.
mod actor_lib;
mod authority;
mod capability;
mod chain;
mod codec;
mod component;
mod controls;
pub use controls::ActorControls;
mod config_dsl;
mod datum_bridge;
mod eval_service;
mod failure;
mod launcher;
mod metrics;
mod program_cache;
pub use program_cache::{ProgramCache, ProgramCacheUsage};
mod resident;
pub use actor_lib::{
    ActorCapabilityMask, ActorCommand, ActorHostBackend, LocalActorBackend,
    build_parrot_actor_library, build_parrot_component_library,
};
pub use authority::Grant;
pub use capability::{
    CapabilityHandle, CapabilityPayload, CapabilityRegistry, HandleKind, actor_host_type,
    timer_host_type,
};
pub use codec::{FromDatum, HasSchema, ToDatum};
pub use component::{SchemeComponentHost, SchemeComponentSpec};
pub use config_dsl::{CanonicalValue, ConfigLevel, ConfigLoader, LoadedConfig, datum_to_canonical};
pub use datum_bridge::{
    DATUM_SUFFIX, DEFAULT_DATUM_TYPE_KEY, MAX_DATUM_DEPTH, MAX_DATUM_WIRE_BYTES, SchemeRawDeliver,
    alist_get, alist_pair, datum_i64, datum_to_envelope, datum_to_sexpr, envelope_to_datum,
    parse_portable_sexpr, render_portable_sexpr, sexpr_to_datum, validate_portable_sexpr1,
};
pub use eval_service::{EvalRequest, EvalResponse, EvalServiceConfig, ParrotEvalService};
pub use failure::Failure;
pub use launcher::{LauncherConfig, SchemeActorLauncher};
pub use library::{
    AdmittedLibrarySet, AdmittedModule, LibraryMemberSpec, ReadyLibrarySet, ReadyModule,
};
pub use metrics::Metrics;
use parrot_api::trace::TraceContext;
pub use parrot_scheme_derive::SchemeValue;
pub use resident::{
    Command, DatumRequest, ParrotSchemeActor, ParrotSystemBackend, Reply as ActorReply,
    SchemeActor, SchemeActorConfig, Status,
};
pub use runtime::{
    HostOptions, SharedTemplate, VmExecutionMode, build_shared_template, default_shared_template,
};
use tokio_util::sync::CancellationToken;
pub use value::ProtocolProfile;
mod contract;
mod drain;
pub use drain::Usage;
mod entry;
mod library;
mod runtime;
pub use contract::{Access, Binding, Contract, Schema};
pub use entry::{Entry, Ownership};
mod value;

use parrot_api::{
    typed::{ParrotMsgVariant, ParrotTypedDispatch},
    typed_channel::TypedActorRef,
};
pub use parrot_scheme_rust::{
    CompiledCacheStats, Datum, EngineSecurityPolicy, Limits, NativeFunction, NativeLibrary, Number,
    SecurityMode, VmMode, VmTemplate, VmTemplateConfig,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::watch;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    InvalidKey,
    Integrity,
    InvalidModule,
    Duplicate,
    Denied,
    /// This host has no implementation of the requested capability.
    Unsupported,
    InvalidValue,
    Limit,
    Cycle,
    Busy,
    Revoked,
    Deadline,
    /// Work has already been dispatched. Do not automatically retry writes.
    OutcomeUnknown,
    Actor(parrot_api::errors::ActorError),
    Request(parrot_api::address::RequestFailure),
    Cleanup {
        primary: Option<Box<Error>>,
        cleanup: Box<Error>,
    },
    Scheme(parrot_scheme_rust::Error),
    Component(String),
}

impl From<parrot_scheme_rust::Error> for Error {
    fn from(e: parrot_scheme_rust::Error) -> Self {
        Self::Scheme(e)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Call,
    Ask,
    Tell,
}

type Reply = Pin<Box<dyn Future<Output = Result<Datum>> + Send>>;
enum Handler {
    Async(Arc<dyn Fn(Context, Datum) -> Reply + Send + Sync>),
    Blocking(Arc<dyn Fn(Datum) -> Result<Datum> + Send + Sync>),
}

struct Operation {
    contract: Contract,
    instance: Arc<()>,
    permits: Arc<tokio::sync::Semaphore>,
    mode: Mode,
    handler: Handler,
    downstream: BTreeSet<String>,
}

/// Keys are namespaced and versioned, e.g. "units.to-f/v1".
#[derive(Default)]
pub struct Registry(BTreeMap<String, Operation>);

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    fn bind(&mut self, binding: Binding<'_>, mode: Mode, handler: Handler) -> Result<()> {
        let Binding { key, contract } = binding;
        contract.validate()?;
        if mode == Mode::Tell
            && (contract.access == Access::Read
                || !matches!(contract.output, Schema::Portable | Schema::Bool))
        {
            return Err(Error::InvalidValue);
        }
        let (name, version) = key.split_once("/v").ok_or(Error::InvalidKey)?;
        if key.len() > 128
            || !name.contains('.')
            || name.split('.').any(|part| {
                part.is_empty()
                    || !part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            })
            || version.starts_with('0')
            || !version.bytes().all(|b| b.is_ascii_digit())
            || version.parse::<u32>().is_err()
        {
            return Err(Error::InvalidKey);
        }
        if self.0.contains_key(key) {
            return Err(Error::Duplicate);
        }
        self.0.insert(
            key.to_owned(),
            Operation {
                mode,
                instance: Arc::new(()),
                permits: Arc::new(tokio::sync::Semaphore::new(contract.max_concurrent)),
                contract,
                handler,
                downstream: BTreeSet::new(),
            },
        );
        Ok(())
    }

    /// Short nonblocking functions only. Use an isolated pool for blocking code.
    pub fn function<'a>(
        &mut self,
        key: impl Into<Binding<'a>>,
        f: impl Fn(Datum) -> Result<Datum> + Send + Sync + 'static,
    ) -> Result<()> {
        self.service(key, move |_, value| std::future::ready(f(value)))
    }

    /// Execute a synchronous callback on the Tokio blocking pool. Its quota
    /// and host drain lease survive cancellation until the worker really exits.
    pub fn blocking_function<'a>(
        &mut self,
        key: impl Into<Binding<'a>>,
        f: impl Fn(Datum) -> Result<Datum> + Send + Sync + 'static,
    ) -> Result<()> {
        self.bind(key.into(), Mode::Call, Handler::Blocking(Arc::new(f)))
    }

    /// Register a leaf service. Its context has no outgoing capabilities.
    pub fn service<'a, F, Fut>(&mut self, key: impl Into<Binding<'a>>, f: F) -> Result<()>
    where
        F: Fn(Context, Datum) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Datum>> + Send + 'static,
    {
        self.service_with(key, &[], f)
    }

    /// Dependencies must already exist. Each call receives the intersection
    /// of these keys and its caller's grant. Registration is atomic on failure.
    pub fn service_with<'a, F, Fut>(
        &mut self,
        key: impl Into<Binding<'a>>,
        grants: &[&str],
        f: F,
    ) -> Result<()>
    where
        F: Fn(Context, Datum) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Datum>> + Send + 'static,
    {
        let binding = key.into();
        let key = binding.key;
        if grants.iter().any(|k| {
            self.0.get(*k).is_none_or(|op| {
                binding.contract.access == Access::Read && op.contract.access == Access::Write
            })
        }) {
            return Err(Error::Denied);
        }
        let downstream = grants.iter().map(|name| name.to_string()).collect();
        self.bind(
            binding,
            Mode::Call,
            Handler::Async(Arc::new(move |ctx, value| Box::pin(f(ctx, value)))),
        )?;
        self.0.get_mut(key).expect("just registered").downstream = downstream;
        Ok(())
    }

    /// Register trusted Scheme source under a versioned key. Source is
    /// immutable for this generation and never taken from message data.
    pub fn scheme<'a>(
        &mut self,
        key: impl Into<Binding<'a>>,
        grants: &[&str],
        source: &str,
    ) -> Result<()> {
        if source.len() > 64 << 10 {
            return Err(Error::Limit);
        }
        let key = key.into();
        let name = Arc::<str>::from(key.key);
        let source = Arc::<str>::from(source);
        self.service_with(key, grants, move |ctx, input| {
            let name = name.clone();
            let source = source.clone();
            async move { ctx.run(&name, &source, input).await }
        })
    }

    pub fn ask<'a, A, M>(
        &mut self,
        key: impl Into<Binding<'a>>,
        target: TypedActorRef<A, M>,
        decode: fn(Datum) -> Result<M>,
        encode: fn(M::Result) -> Result<Datum>,
    ) -> Result<()>
    where
        A: ParrotTypedDispatch,
        M: ParrotMsgVariant<A>,
    {
        self.bind(
            key.into(),
            Mode::Ask,
            Handler::Async(Arc::new(move |ctx, value| {
                let target = target.clone();
                Box::pin(async move {
                    let msg = decode(value)?;
                    ctx.remaining()?;
                    let policy = parrot_api::address::WaitPolicy::Until(ctx.deadline.into());
                    let reply = target
                        .ask_diagnosed(msg, policy)
                        .await
                        .map_err(Error::Request)?;
                    encode(reply)
                })
            })),
        )
    }

    /// Returns Scheme #t on admission, not on completion.
    pub fn tell<'a, A, M>(
        &mut self,
        key: impl Into<Binding<'a>>,
        target: TypedActorRef<A, M>,
        decode: fn(Datum) -> Result<M>,
    ) -> Result<()>
    where
        A: ParrotTypedDispatch,
        M: ParrotMsgVariant<A>,
    {
        self.bind(
            key.into(),
            Mode::Tell,
            Handler::Async(Arc::new(move |ctx, value| {
                let target = target.clone();
                Box::pin(async move {
                    let msg = decode(value)?;
                    ctx.remaining()?;
                    target.tell(msg).await.map_err(Error::Actor)?;
                    Ok(Datum::Boolean(true))
                })
            })),
        )
    }

    /// Bind an existing dynamic view without granting access to the actor reference.
    /// The caller's absolute deadline covers admission, execution and reply.
    pub fn dynamic_ask<'a, M: parrot_api::Message>(
        &mut self,
        key: impl Into<Binding<'a>>,
        target: Arc<dyn parrot_api::address::ActorRef>,
        decode: fn(Datum) -> Result<M>,
        encode: fn(M::Result) -> Result<Datum>,
    ) -> Result<()> {
        use parrot_api::address::{ActorRefExt, WaitPolicy};
        self.bind(
            key.into(),
            Mode::Ask,
            Handler::Async(Arc::new(move |ctx, value| {
                let target = target.clone();
                Box::pin(async move {
                    let msg = decode(value)?;
                    ctx.remaining()?;
                    let policy = WaitPolicy::Until(ctx.deadline.into());
                    let reply = target
                        .ask_diagnosed(msg, policy)
                        .await
                        .map_err(Error::Request)?;
                    encode(reply)
                })
            })),
        )
    }

    /// Bind a dynamic mailbox while keeping its configured admission policy.
    /// The reference and its physical eviction counter remain host-side.
    pub fn dynamic_tell<'a, M: parrot_api::Message>(
        &mut self,
        key: impl Into<Binding<'a>>,
        target: Arc<dyn parrot_api::address::ActorRef>,
        decode: fn(Datum) -> Result<M>,
    ) -> Result<()> {
        use parrot_api::address::ActorRefExt;
        self.bind(
            key.into(),
            Mode::Tell,
            Handler::Async(Arc::new(move |ctx, value| {
                let target = target.clone();
                Box::pin(async move {
                    let msg = decode(value)?;
                    ctx.remaining()?;
                    target.tell(msg).await.map_err(Error::Actor)?;
                    Ok(Datum::Boolean(true))
                })
            })),
        )
    }

    /// Bind a generic byte-payload heterogeneous actor (Dylib / Wasm / Remote / Erlang / Python)
    /// without coupling Scheme to the target's language or runtime ABI.
    pub fn bytes_actor<'a, F, Fut>(&mut self, key: impl Into<Binding<'a>>, handler: F) -> Result<()>
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>>> + Send + 'static,
    {
        let mut binding = key.into();
        if binding.contract.input == Schema::Portable {
            binding.contract.input = Schema::Bytes;
        }
        if binding.contract.output == Schema::Portable {
            binding.contract.output = Schema::Bytes;
        }
        self.bind(
            binding,
            Mode::Ask,
            Handler::Async(Arc::new(move |ctx, value| {
                let Datum::Bytevector(bytes) = value else {
                    return Box::pin(std::future::ready(Err(Error::InvalidValue)));
                };
                let fut = handler(bytes);
                Box::pin(async move {
                    ctx.remaining()?;
                    let reply = fut.await?;
                    Ok(Datum::Bytevector(reply))
                })
            })),
        )
    }

    /// A host owns a generation. Shutdown invalidates all contexts issued by it.
    pub fn build(self) -> Host {
        self.for_tenant("default").expect("valid default tenant")
    }

    /// Build a host with explicit `HostOptions` (Shared/Isolated mode, L0–L3 policy,
    /// error recovery, capability mask, extra native libraries).
    pub fn build_with_options(self, options: HostOptions) -> Result<Host> {
        self.for_tenant_with_options("default", options)
    }

    pub fn for_tenant(self, tenant: &str) -> Result<Host> {
        self.for_tenant_with_options(tenant, HostOptions::default())
    }

    pub fn for_tenant_with_options(self, tenant: &str, options: HostOptions) -> Result<Host> {
        self.for_tenant_with_cache_budget(tenant, options, program_cache::DEFAULT_CACHE_BYTES)
    }

    /// Bound the sum of cached source and library bytes for this tenant generation.
    pub fn for_tenant_with_cache_budget(
        self,
        tenant: &str,
        options: HostOptions,
        max_source_bytes: usize,
    ) -> Result<Host> {
        if tenant.is_empty() || tenant.len() > 128 || tenant.chars().any(char::is_control) {
            return Err(Error::InvalidKey);
        }
        let runtime = runtime::HostRuntime::new(options, max_source_bytes)?;
        Ok(Host {
            generation: Arc::new(authority::Generation {
                tenant: tenant.into(),
                counters: Default::default(),
            }),
            ops: Arc::new(self.0),
            runtime,
            closed: CancellationToken::new(),
            usage: watch::channel(Usage::default()).0,
        })
    }
}

pub struct Host {
    usage: watch::Sender<Usage>,
    generation: Arc<authority::Generation>,
    ops: Arc<BTreeMap<String, Operation>>,
    runtime: Arc<runtime::HostRuntime>,
    closed: CancellationToken,
}

impl Host {
    /// Only the trusted host can inspect all bindings.
    pub fn describe(&self, key: &str) -> Option<(Mode, &Contract)> {
        self.ops.get(key).map(|op| (op.mode, &op.contract))
    }

    /// Inspect compilation cache hit/miss/eviction statistics for this host.
    pub fn compiled_cache_stats(&self) -> CompiledCacheStats {
        self.compiled_cache_usage().stats
    }

    pub fn compiled_cache_usage(&self) -> ProgramCacheUsage {
        self.runtime.cache.usage()
    }

    /// Active VM execution mode (`Shared` or `Isolated`).
    pub fn vm_mode(&self) -> VmExecutionMode {
        self.runtime.options.mode
    }

    pub fn scope(&self, keys: &[&str], deadline: Instant) -> Result<Context> {
        let aliases: Vec<_> = keys.iter().map(|&key| (key, key)).collect();
        self.authorize(&self.issue(&self.generation.tenant, &aliases, deadline)?)
    }

    pub fn close(&self) {
        self.seal();
        self.closed.cancel();
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Clone)]
pub struct Context {
    usage: watch::Sender<Usage>,
    trace: Option<TraceContext>,
    in_call: bool,
    quota: Option<Arc<std::sync::atomic::AtomicUsize>>,
    ops: Arc<BTreeMap<String, Operation>>,
    runtime: Arc<runtime::HostRuntime>,
    closed: CancellationToken,
    generation: Arc<authority::Generation>,
    allowed: BTreeMap<String, String>,
    path: Vec<String>,
    deadline: Instant,
}

impl Context {
    pub fn remaining(&self) -> Result<Duration> {
        if self.closed.is_cancelled() {
            return Err(Error::Revoked);
        }
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or(Error::Deadline)
    }

    /// Subsets only. No authority can be acquired by guessing a target name.
    pub fn restrict(&self, keys: &[&str]) -> Result<Self> {
        self.remaining()?;
        let mut ctx = self.clone();
        if keys.iter().any(|key| !self.allowed.contains_key(*key)) {
            return Err(Error::Denied);
        }
        ctx.allowed
            .retain(|alias, _| keys.contains(&alias.as_str()));
        Ok(ctx)
    }

    /// Invoke a registered Rust or Scheme operation under the same deadline
    /// and cancellation semantics used by the Scheme entry point.
    pub async fn invoke(&self, key: &str, value: Datum) -> Result<Datum> {
        let budget = self.remaining()?;
        tokio::select! {
            biased;
            _ = self.closed.cancelled() => Err(Error::OutcomeUnknown),
            result = tokio::time::timeout(budget, self.dispatch(Mode::Call, key.to_owned(), value)) =>
                result.map_err(|_| Error::OutcomeUnknown)?,
        }
    }

    async fn dispatch(&self, mode: Mode, key: String, value: Datum) -> Result<Datum> {
        self.traced("bridge.dispatch", |ctx| async move {
            ctx.dispatch_inner(mode, key, value).await
        })
        .await
    }

    async fn dispatch_inner(&self, mode: Mode, key: String, value: Datum) -> Result<Datum> {
        let counters = &self.generation.counters;
        let (call, key, op, permit) = (|| {
            let call = self.enter(false)?;
            let key = match self.allowed.get(&key) {
                Some(canonical) => canonical.clone(),
                None if self.path.contains(&key) => return Err(Error::Cycle),
                None => return Err(Error::Denied),
            };
            self.check_cycle(&key)?;
            let op = self
                .ops
                .get(&key)
                .filter(|op| op.mode == mode)
                .ok_or(Error::Denied)?;

            op.contract.check(
                &op.contract.input,
                &value,
                self.runtime.options.protocol_profile,
            )?;
            let permit = op
                .permits
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Busy)?;
            self.remaining()?;
            self.charge()?;
            Ok((call, key, op, permit))
        })()
        .inspect_err(|e| counters.rejected(e))?;
        counters.lock().admitted += 1;
        let _timer = counters.begin(false);
        let mut child = self.clone();
        child
            .allowed
            .retain(|_, target| op.downstream.contains(target));
        child.in_call = true;
        child.closed = self.closed.child_token();
        let _lifetime = child.closed.clone().drop_guard();
        child.path.push(key);
        let result = match &op.handler {
            Handler::Blocking(callback) => {
                let callback = callback.clone();
                let trace = TraceContext::current();
                tokio::task::spawn_blocking(move || {
                    let _guard = (call, permit);
                    child.remaining()?;
                    parrot_api::trace::in_scope(trace, || callback(value))
                })
                .await
                .map_err(|_| Error::OutcomeUnknown)??
            }
            Handler::Async(callback) => callback(child, value).await?,
        };
        if self.remaining().is_err() {
            return Err(Error::OutcomeUnknown);
        }
        op.contract.check(
            &op.contract.output,
            &result,
            self.runtime.options.protocol_profile,
        )?;
        Ok(result)
    }
}
