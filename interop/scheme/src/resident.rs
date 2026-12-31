use crate::{
    ActorCapabilityMask, ActorCommand, ActorHostBackend, CapabilityRegistry, Datum, Error, Failure,
    LocalActorBackend, Result,
    actor_lib::{ActiveSliceContext, SliceGuard},
    runtime::{SharedTemplate, VmExecutionMode, default_shared_template},
};
use parrot_scheme_rust::{Error as VmError, ErrorKind, Limits, RunState, Vm};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

/// Configuration for a resident stateful `SchemeActor` (merged from `adapters/parrot` +
/// `parrot-scheme-jvm` `SchemeActorRuntime` lifecycle model).
#[derive(Clone)]
pub struct SchemeActorConfig {
    pub path: String,
    pub mode: VmExecutionMode,
    pub template: Option<SharedTemplate>,
    pub limits: Limits,
    pub slice: u64,
    pub capabilities: ActorCapabilityMask,
    pub max_concurrent_outbound: usize,
    /// Per-invocation deadline, including startup, VM slices and host calls.
    /// Expiry after execution begins retires the partially executed VM.
    pub default_timeout: Duration,
    /// When true, recoverable downstream failures are routed back via `PendingToken::fail`
    /// so Scheme `(guard ...)` can catch and handle them.
    pub recoverable_errors: bool,
}

impl Default for SchemeActorConfig {
    fn default() -> Self {
        Self {
            path: "/user/scheme-actor".to_string(),
            mode: VmExecutionMode::Shared,
            template: None,
            limits: Limits {
                instructions: 500_000,
                heap_bytes: 32 << 20,
                heap_objects: 90_000,
                source_bytes: 64 << 10,
                output_bytes: 4096,
                number_bits: 256,
                ..Default::default()
            },
            slice: 512,
            capabilities: ActorCapabilityMask::FULL,
            max_concurrent_outbound: 16,
            default_timeout: Duration::from_secs(10),
            recoverable_errors: true,
        }
    }
}

/// Lifecycle & execution status of a resident `SchemeActor` (preserving `adapters/parrot` contract).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Idle,
    Ready,
    Waiting,
    Succeeded,
    Cancelled,
    Failed,
    Busy,
    Stale,
    Stopped,
}

/// Control & message commands accepted by a resident `SchemeActor`.
#[derive(Clone, Debug)]
pub enum Command {
    Execute {
        generation: u64,
        name: String,
        source: String,
    },
    Deliver {
        generation: u64,
        message: Datum,
        sender: Option<String>,
        reply_to: Option<String>,
        trace_id: Option<String>,
    },
    Cancel {
        generation: u64,
    },
    Stop {
        generation: u64,
    },
}

impl parrot_api::Message for Command {
    type Result = Reply;
}

/// Reply returned by a resident `SchemeActor` carrying safe values and `Failure` snapshot.
#[derive(Clone, Debug)]
pub struct Reply {
    pub generation: u64,
    pub status: Status,
    pub datum: Option<Datum>,
    pub values: Vec<String>,
    pub output: String,
    pub error_output: String,
    pub error: Option<Failure>,
}

impl Reply {
    fn state(generation: u64, status: Status) -> Self {
        Self {
            generation,
            status,
            datum: None,
            values: Vec::new(),
            output: String::new(),
            error_output: String::new(),
            error: None,
        }
    }

    fn failure(generation: u64, error: VmError) -> Self {
        let status = if error.kind == ErrorKind::Cancelled && error.suppressed.is_empty() {
            Status::Cancelled
        } else {
            Status::Failed
        };
        Self {
            error: Some(error.into()),
            ..Self::state(generation, status)
        }
    }
}

/// Resident, Share-Nothing stateful Scheme Actor owning one exclusive VM.
///
/// Supports:
/// - Default `Shared` mode (`Vm::from_template` zero-bootstrap startup, ~5–15 KB/actor idle)
///   and `Isolated` mode (`Vm::new` for strict full-heap isolation).
/// - Standard lifecycle hooks: `(actor-started!)`, `(handle-message msg)`, `(actor-stopped!)`,
///   and single-shot `(actor-reply val)`.
/// - Full 23 `(parrot actor)` primitives with automatic non-blocking `run_slice` + `PendingToken` driving.
pub struct SchemeActor {
    config: SchemeActorConfig,
    backend: Arc<dyn ActorHostBackend>,
    vm: Option<Vm>,
    registry: CapabilityRegistry,
    generation: u64,
    has_started_hook: bool,
    has_handle_message: bool,
    has_stopped_hook: bool,
    stopped: bool,
}

// The registry is lent to the VM for the duration of one invocation.
// If its future is dropped at a yield or host await, neither the partial
// interaction nor a fresh, empty registry may handle the next message.
struct ResidentInvocation<'a> {
    slot: &'a mut Option<Vm>,
    context: Option<ActiveSliceContext>,
}

impl Drop for ResidentInvocation<'_> {
    fn drop(&mut self) {
        if let Some(mut context) = self.context.take() {
            if let Some(mut vm) = self.slot.take() {
                vm.cancel();
            }
            context.registry.retire_all();
        }
    }
}

impl SchemeActor {
    /// Spawn a resident Scheme Actor initialized with `script` (which may define
    /// `(actor-started!)`, `(handle-message msg)`, and `(actor-stopped!)`).
    pub async fn start(
        config: SchemeActorConfig,
        backend: Arc<dyn ActorHostBackend>,
        script_name: &str,
        script_source: &str,
    ) -> Result<Self> {
        let mut actor = Self::new_uninitialized(config, backend)?;
        let reply = actor
            .run_script_internal(
                script_name,
                script_source,
                Datum::Boolean(false),
                None,
                None,
                None,
            )
            .await;
        if reply.status != Status::Succeeded {
            return Err(Error::Component(
                reply
                    .error
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| format!("actor script init failed: {:?}", reply.status)),
            ));
        }
        // Probe optional lifecycle hooks without modifying actor state.
        actor.has_started_hook = actor.is_procedure_bound("actor-started!");
        actor.has_handle_message = actor.is_procedure_bound("handle-message");
        actor.has_stopped_hook = actor.is_procedure_bound("actor-stopped!");

        if actor.has_started_hook {
            let started = actor
                .run_script_internal(
                    "actor-started!",
                    "(actor-started!)",
                    Datum::Boolean(false),
                    None,
                    None,
                    None,
                )
                .await;
            if started.status != Status::Succeeded {
                return Err(Error::Component(
                    started
                        .error
                        .map(|e| e.to_string())
                        .unwrap_or_else(|| "actor-started! failed".to_string()),
                ));
            }
        }
        Ok(actor)
    }

    /// Create an empty resident Scheme Actor (ready for `Command::Execute` or `eval`).
    pub fn new_uninitialized(
        config: SchemeActorConfig,
        backend: Arc<dyn ActorHostBackend>,
    ) -> Result<Self> {
        let mut vm = match config.mode {
            VmExecutionMode::Shared => {
                let tpl = match &config.template {
                    Some(t) => t.clone(),
                    None => default_shared_template()?,
                };
                Vm::from_template(&tpl, config.limits.clone())?
            }
            VmExecutionMode::Isolated => {
                let mut vm = Vm::new(config.limits.clone())?;
                vm.set_filesystem(None)?;
                vm.add_native_library(crate::actor_lib::build_parrot_actor_library()?)?;
                vm.add_native_library(crate::actor_lib::build_parrot_component_library()?)?;
                vm
            }
        };
        vm.enable_interaction()?;
        Ok(Self {
            config,
            backend,
            vm: Some(vm),
            registry: CapabilityRegistry::default(),
            generation: 0,
            has_started_hook: false,
            has_handle_message: false,
            has_stopped_hook: false,
            stopped: false,
        })
    }

    /// Convenience constructor using the default in-process `LocalActorBackend`.
    pub async fn start_local(
        config: SchemeActorConfig,
        script_name: &str,
        script_source: &str,
    ) -> Result<(Self, Arc<LocalActorBackend>)> {
        let backend = LocalActorBackend::new();
        let actor = Self::start(config, backend.clone(), script_name, script_source).await?;
        Ok((actor, backend))
    }

    pub fn path(&self) -> &str {
        &self.config.path
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped || self.vm.is_none()
    }

    /// Last accepted command generation, including deliveries by other owners.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    fn is_procedure_bound(&mut self, name: &str) -> bool {
        let Some(vm) = self.vm.as_ref() else {
            return false;
        };
        vm.is_global_procedure(name)
    }

    /// Deliver a structured `Datum` message to `(handle-message msg)` and return the reply.
    pub async fn deliver(&mut self, message: Datum) -> Result<Datum> {
        let reply = self.deliver_with_context(message, None, None, None).await;
        if reply.status == Status::Succeeded {
            Ok(reply.datum.unwrap_or(Datum::Boolean(true)))
        } else {
            Err(Error::Component(
                reply
                    .error
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| format!("deliver failed: {:?}", reply.status)),
            ))
        }
    }

    pub async fn deliver_with_context(
        &mut self,
        message: Datum,
        sender: Option<String>,
        reply_to: Option<String>,
        trace_id: Option<String>,
    ) -> Reply {
        if self.is_stopped() {
            return Reply::state(self.generation, Status::Stopped);
        }
        if !self.has_handle_message {
            return Reply::failure(
                self.generation,
                VmError::new(ErrorKind::State, "handle-message procedure is not defined"),
            );
        }
        self.run_script_internal(
            "handle-message",
            "(handle-message (current-message))",
            message,
            sender,
            reply_to,
            trace_id,
        )
        .await
    }

    /// Execute a `Command` (matching and extending `adapters/parrot`'s command protocol).
    pub async fn handle_command(&mut self, command: Command) -> Reply {
        match command {
            Command::Execute {
                generation,
                name,
                source,
            } => {
                if self.is_stopped() {
                    return Reply::state(self.generation, Status::Stopped);
                }
                if generation <= self.generation {
                    return Reply::state(self.generation, Status::Stale);
                }
                self.generation = generation;
                let reply = self
                    .run_script_internal(&name, &source, Datum::Boolean(false), None, None, None)
                    .await;
                self.has_handle_message = self.is_procedure_bound("handle-message");
                self.has_stopped_hook = self.is_procedure_bound("actor-stopped!");
                reply
            }
            Command::Deliver {
                generation,
                message,
                sender,
                reply_to,
                trace_id,
            } => {
                if self.is_stopped() {
                    return Reply::state(self.generation, Status::Stopped);
                }
                if generation <= self.generation {
                    return Reply::state(self.generation, Status::Stale);
                }
                self.generation = generation;
                self.deliver_with_context(message, sender, reply_to, trace_id)
                    .await
            }
            Command::Cancel { generation } => {
                if generation != self.generation {
                    return Reply::state(self.generation, Status::Stale);
                }
                if let Some(vm) = self.vm.as_mut() {
                    vm.cancel();
                }
                Reply::state(self.generation, Status::Cancelled)
            }
            Command::Stop { generation } => {
                if generation < self.generation {
                    return Reply::state(self.generation, Status::Stale);
                }
                self.generation = generation;
                self.stop().await
            }
        }
    }

    /// Gracefully stop the actor: invokes `(actor-stopped!)` if defined, retires all handles
    /// in `CapabilityRegistry`, and closes the VM.
    pub async fn stop(&mut self) -> Reply {
        if self.is_stopped() {
            return Reply::state(self.generation, Status::Stopped);
        }
        if self.has_stopped_hook {
            let _ = self
                .run_script_internal(
                    "actor-stopped!",
                    "(actor-stopped!)",
                    Datum::Boolean(false),
                    None,
                    None,
                    None,
                )
                .await;
        }
        self.registry.retire_all();
        self.stopped = true;
        if let Some(mut vm) = self.vm.take()
            && let Err(err) = vm.close_interaction()
        {
            return Reply::failure(self.generation, err);
        }
        Reply::state(self.generation, Status::Stopped)
    }

    async fn run_script_internal(
        &mut self,
        name: &str,
        source: &str,
        input: Datum,
        sender: Option<String>,
        reply_to: Option<String>,
        trace_id: Option<String>,
    ) -> Reply {
        let Some(vm) = self.vm.as_mut() else {
            return Reply::state(self.generation, Status::Stopped);
        };
        if vm.is_running() {
            return Reply::state(self.generation, Status::Busy);
        }
        let Some(deadline) = Instant::now().checked_add(self.config.default_timeout) else {
            return Reply::failure(
                self.generation,
                VmError::new(ErrorKind::Range, "resident deadline overflow"),
            );
        };
        let expired = || {
            Reply::failure(
                self.generation,
                VmError::new(
                    ErrorKind::HostTimeout,
                    "resident invocation deadline expired",
                ),
            )
        };
        if Instant::now() >= deadline {
            return expired();
        }
        if let Err(err) = vm.start_named(name, source) {
            return Reply::failure(self.generation, err);
        }

        let (tx, mut rx) = mpsc::channel(self.config.max_concurrent_outbound.max(1));
        let registry = std::mem::take(&mut self.registry);
        let mut invocation = ResidentInvocation {
            slot: &mut self.vm,
            context: Some(ActiveSliceContext {
                self_path: self.config.path.clone(),
                input,
                sender,
                reply_to,
                trace_id,
                capabilities: self.config.capabilities,
                deadline,
                explicit_reply: None,
                registry,
                pending_tx: tx,
                counters: None,
            }),
        };
        let Some(vm) = invocation.slot.as_mut() else {
            return Reply::state(self.generation, Status::Stopped);
        };
        let slice_ctx = &mut invocation.context;

        let mut resuming = false;
        let result = loop {
            // Return through ResidentInvocation::drop on expiry, even if
            // this slice completed after mutating the interaction state.
            if Instant::now() >= deadline {
                return expired();
            }
            let step = {
                let _guard = SliceGuard::enter(slice_ctx);
                vm.run_slice(self.config.slice)
            };
            if Instant::now() >= deadline {
                return expired();
            }
            match step {
                Ok(RunState::Yielded) => {
                    resuming = false;
                    tokio::task::yield_now().await;
                }
                Ok(RunState::Waiting { remaining }) => {
                    let Ok(mut pending) = rx.try_recv() else {
                        // A one-step slice can finish VM maintenance while
                        // the already resolved token still occupies host_wait.
                        if resuming {
                            tokio::task::yield_now().await;
                            continue;
                        }
                        break Reply::failure(
                            self.generation,
                            VmError::new(ErrorKind::State, "missing pending command"),
                        );
                    };
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return expired();
                    }
                    let budget = remaining.min(left).min(pending.token.remaining());
                    if let ActorCommand::Ask { timeout, .. }
                    | ActorCommand::ParrotAsk { timeout, .. } = &mut pending.command
                    {
                        *timeout = budget.min(*timeout);
                    }
                    // A zero-duration Tokio timeout can still poll a ready
                    // future once. Never dispatch an expired child command.
                    let outcome = if budget.is_zero() {
                        None
                    } else {
                        tokio::time::timeout(
                            budget,
                            self.backend
                                .handle_command(&self.config.path, pending.command),
                        )
                        .await
                        .ok()
                    };
                    if Instant::now() >= deadline {
                        return expired();
                    }
                    resuming = true;
                    match outcome {
                        Some(Ok(val)) => {
                            if let Err(err) = pending.token.succeed(vec![val]) {
                                break Reply::failure(self.generation, err);
                            }
                        }
                        Some(Err(err)) => {
                            if self.config.recoverable_errors && is_recoverable_error(&err) {
                                let kind = match &err {
                                    Error::Actor(
                                        parrot_api::errors::ActorError::Timeout
                                        | parrot_api::errors::ActorError::TimeoutDetail(_),
                                    )
                                    | Error::Deadline => ErrorKind::HostTimeout,
                                    _ => ErrorKind::Host,
                                };
                                let vm_err = VmError::new(kind, err.to_string());
                                // If the token already expired concurrently with the remote
                                // deadline, `fail` returns `false` and the next `run_slice`
                                // will raise the VM's recorded `HostTimeout` into `(guard ...)`.
                                let _ = pending.token.fail(vm_err);
                            } else {
                                break Reply::failure(
                                    self.generation,
                                    VmError::new(ErrorKind::Host, err.to_string()),
                                );
                            }
                        }
                        None => {
                            if self.config.recoverable_errors {
                                let _ = pending
                                    .token
                                    .fail(VmError::new(ErrorKind::HostTimeout, "timeout"));
                            } else {
                                break Reply::failure(
                                    self.generation,
                                    VmError::new(ErrorKind::HostTimeout, "timeout"),
                                );
                            }
                        }
                    }
                }
                Ok(RunState::Complete(eval)) => {
                    let exported = if let Some(explicit) =
                        slice_ctx.as_mut().and_then(|c| c.explicit_reply.take())
                    {
                        Some(explicit)
                    } else if let Some(first) = eval.objects.first() {
                        vm.export_value(first).ok()
                    } else {
                        None
                    };
                    if Instant::now() >= deadline {
                        return expired();
                    }
                    break Reply {
                        generation: self.generation,
                        status: Status::Succeeded,
                        datum: exported,
                        values: eval.values,
                        output: eval.output,
                        error_output: eval.error_output,
                        error: None,
                    };
                }
                Err(err) => break Reply::failure(self.generation, err),
            }
        };

        if !vm.is_running()
            && let Some(ctx) = slice_ctx.take()
        {
            self.registry = ctx.registry;
        }
        result
    }
}

pub(crate) fn is_recoverable_error(err: &Error) -> bool {
    matches!(
        err,
        Error::Denied
            | Error::Unsupported
            | Error::Busy
            | Error::InvalidKey
            | Error::InvalidValue
            | Error::Actor(_)
            | Error::Request(_)
            | Error::Component(_)
    )
}

/// Typed request message accepted directly by a `ParrotSchemeActor` hosted inside a real
/// Parrot `ThreadActorSystem` or `ActixActorSystem`.
#[derive(Clone, Debug)]
pub struct DatumRequest {
    pub message: Datum,
    pub sender: Option<String>,
    pub reply_to: Option<String>,
    pub trace_id: Option<String>,
}

impl DatumRequest {
    pub fn new(message: Datum) -> Self {
        Self {
            message,
            sender: None,
            reply_to: None,
            trace_id: None,
        }
    }

    pub fn with_sender(mut self, sender: impl Into<String>) -> Self {
        self.sender = Some(sender.into());
        self
    }

    pub fn with_trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }
}

impl parrot_api::Message for DatumRequest {
    type Result = Result<Datum>;
}

/// First-class Parrot Actor wrapper around a resident stateful `SchemeActor`.
///
/// Spawn directly on real Parrot Thread or Actix systems via `system.spawn_typed(...)`
/// (supports both `DatumRequest` and `Command` messages).
pub struct ParrotSchemeActor {
    inner: tokio::sync::Mutex<SchemeActor>,
}

impl ParrotSchemeActor {
    pub fn new(actor: SchemeActor) -> Self {
        Self {
            inner: tokio::sync::Mutex::new(actor),
        }
    }

    pub async fn start(
        config: SchemeActorConfig,
        backend: Arc<dyn ActorHostBackend>,
        script_name: &str,
        script_source: &str,
    ) -> Result<Self> {
        let actor = SchemeActor::start(config, backend, script_name, script_source).await?;
        Ok(Self::new(actor))
    }
}

#[derive(Debug)]
pub enum SchemeActorMsg {
    Datum(DatumRequest),
    Cmd(Command),
}

#[derive(Debug)]
pub enum SchemeActorReply {
    Datum(Result<Datum>),
    Cmd(Box<Reply>),
}

impl parrot_api::typed::ParrotTypedDispatch for ParrotSchemeActor {
    type Msg = SchemeActorMsg;
    type Reply = SchemeActorReply;

    fn dispatch<'a>(
        &'a mut self,
        msg: Self::Msg,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = std::result::Result<Self::Reply, parrot_api::errors::ActorError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            match msg {
                SchemeActorMsg::Datum(req) => {
                    let mut guard = self.inner.lock().await;
                    let reply = guard
                        .deliver_with_context(req.message, req.sender, req.reply_to, req.trace_id)
                        .await;
                    let res: Result<Datum> = if reply.status == Status::Succeeded {
                        Ok(reply.datum.unwrap_or(Datum::Boolean(true)))
                    } else {
                        Err(Error::Component(
                            reply
                                .error
                                .map(|e| e.to_string())
                                .unwrap_or_else(|| format!("deliver failed: {:?}", reply.status)),
                        ))
                    };
                    Ok(SchemeActorReply::Datum(res))
                }
                SchemeActorMsg::Cmd(cmd) => {
                    let mut guard = self.inner.lock().await;
                    let reply = guard.handle_command(cmd).await;
                    Ok(SchemeActorReply::Cmd(Box::new(reply)))
                }
            }
        })
    }
}

impl parrot_api::typed::ParrotMsgVariant<ParrotSchemeActor> for DatumRequest {
    fn inject(msg: Self) -> SchemeActorMsg {
        SchemeActorMsg::Datum(msg)
    }
    fn extract(
        reply: SchemeActorReply,
    ) -> std::result::Result<Result<Datum>, parrot_api::errors::ActorError> {
        match reply {
            SchemeActorReply::Datum(r) => Ok(r),
            _ => Err(parrot_api::errors::ActorError::MessageHandlingError(
                "unexpected SchemeActorReply variant for DatumRequest".into(),
            )),
        }
    }
}

impl parrot_api::typed::ParrotMsgVariant<ParrotSchemeActor> for Command {
    fn inject(msg: Self) -> SchemeActorMsg {
        SchemeActorMsg::Cmd(msg)
    }
    fn extract(
        reply: SchemeActorReply,
    ) -> std::result::Result<Reply, parrot_api::errors::ActorError> {
        match reply {
            SchemeActorReply::Cmd(r) => Ok(*r),
            _ => Err(parrot_api::errors::ActorError::MessageHandlingError(
                "unexpected SchemeActorReply variant for Command".into(),
            )),
        }
    }
}

/// Async bridge backend connecting resident `SchemeActor`s to real Parrot `TypedActorRef`
/// Rust actors as well as local/remote handlers.
type AsyncDatumHandler = Arc<
    dyn Fn(
            Datum,
            Duration,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Datum>> + Send>>
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct ParrotSystemBackend {
    local: LocalActorBackend,
    control: std::sync::RwLock<Option<Arc<dyn ActorHostBackend>>>,
    async_actors: std::sync::Mutex<std::collections::BTreeMap<String, AsyncDatumHandler>>,
    remote: std::sync::Mutex<Option<Arc<parrot_remote::RemoteActorSystem>>>,
}

impl ParrotSystemBackend {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Explicit authority for lifecycle and scheduling commands. Use a
    /// dedicated backend per trust domain. The bound host must authorize the
    /// calling actor and target before performing an operation. Revocation
    /// affects subsequent dispatches, not operations already accepted.
    pub fn set_control_host(&self, host: Option<Arc<dyn ActorHostBackend>>) {
        let old = std::mem::replace(
            &mut *self.control.write().unwrap_or_else(|e| e.into_inner()),
            host,
        );
        drop(old);
    }

    /// Construct a backend connected to a real Parrot Wire 1.0 [`parrot_remote::RemoteActorSystem`].
    ///
    /// Outbound `(parrot-lookup ...)`, `(parrot-ask ...)`, `(parrot-tell ...)`, and
    /// `(parrot-deliver ...)` calls (as well as `parrot://` URIs passed to `actor-ask`/`actor-tell`)
    /// are routed directly over Parrot Wire 1.0 (`+datum` S-Expr 1.0 or `SchemeRawDeliver`).
    pub fn with_remote(remote: Arc<parrot_remote::RemoteActorSystem>) -> Arc<Self> {
        let backend = Self::new();
        backend.attach_remote(remote);
        backend
    }

    /// Attach or replace the underlying [`parrot_remote::RemoteActorSystem`] for real
    /// cross-node `parrot://` Wire 1.0 transport.
    pub fn attach_remote(&self, remote: Arc<parrot_remote::RemoteActorSystem>) {
        *self.remote.lock().unwrap() = Some(remote);
    }

    /// Return the currently attached [`parrot_remote::RemoteActorSystem`], if any.
    pub fn remote(&self) -> Option<Arc<parrot_remote::RemoteActorSystem>> {
        self.remote.lock().unwrap().clone()
    }

    /// Bind a real Parrot `TypedActorRef<A, M>` (running on Thread or Actix) to an actor path
    /// so Scheme actors can `actor-ask` / `actor-tell` it directly!
    pub fn bind_typed_actor<A, M>(
        &self,
        path: impl Into<String>,
        target: parrot_api::typed_channel::TypedActorRef<A, M>,
    ) where
        A: parrot_api::typed::ParrotTypedDispatch,
        M: parrot_api::typed::ParrotMsgVariant<A> + crate::FromDatum,
        M::Result: crate::ToDatum,
    {
        use crate::ToDatum;
        let path = path.into();
        let handler: AsyncDatumHandler = Arc::new(move |datum, timeout| {
            let target = target.clone();
            Box::pin(async move {
                let msg = M::from_datum(&datum)?;
                let policy = parrot_api::address::WaitPolicy::Within(timeout);
                let reply = target
                    .ask_diagnosed(msg, policy)
                    .await
                    .map_err(Error::Request)?;
                reply.to_datum()
            })
        });
        self.async_actors.lock().unwrap().insert(path, handler);
    }

    pub fn register_local_actor(
        &self,
        path: impl Into<String>,
        handler: impl Fn(Datum) -> Result<Datum> + Send + Sync + 'static,
    ) {
        self.local.register_actor(path, handler);
    }

    pub fn register_remote_handler(
        &self,
        uri: impl Into<String>,
        handler: impl Fn(Datum) -> Result<Datum> + Send + Sync + 'static,
    ) {
        self.local.register_remote(uri, handler);
    }

    async fn remote_lookup(
        remote: &Arc<parrot_remote::RemoteActorSystem>,
        uri: &str,
    ) -> Result<Datum> {
        use parrot_api::address::ActorRef;
        if !uri.starts_with("parrot://") {
            return Err(Error::InvalidKey);
        }
        match remote.remote_ref(uri) {
            Ok(reference) => {
                if reference.is_alive().await {
                    Ok(Datum::String(uri.to_string()))
                } else {
                    Ok(Datum::Boolean(false))
                }
            }
            Err(parrot_remote::RemoteError::UnknownNode(_)) => Ok(Datum::Boolean(false)),
            Err(_) => Err(Error::InvalidKey),
        }
    }

    async fn remote_ask(
        remote: &Arc<parrot_remote::RemoteActorSystem>,
        uri: &str,
        body: &Datum,
        timeout: Duration,
    ) -> Result<Datum> {
        use parrot_api::address::ActorRef;
        if !uri.starts_with("parrot://") {
            return Err(Error::InvalidKey);
        }
        let reference = remote
            .remote_ref(uri)
            .map_err(|err| Error::Component(format!("remote_ref({uri}): {err}")))?;
        let envelope = crate::datum_bridge::datum_to_envelope(
            crate::datum_bridge::DEFAULT_DATUM_TYPE_KEY,
            body,
        )?;
        let reply = reference
            .send_with_timeout(Box::new(envelope), Some(timeout))
            .await
            .map_err(Error::Actor)?;
        if let Some(env) = reply.downcast_ref::<parrot_remote::codec_registry::DatumEnvelope>() {
            crate::datum_bridge::envelope_to_datum(env)
        } else if reply.is::<()>() {
            Ok(Datum::Boolean(true))
        } else {
            Err(Error::InvalidValue)
        }
    }

    async fn remote_tell(
        remote: &Arc<parrot_remote::RemoteActorSystem>,
        uri: &str,
        body: &Datum,
    ) -> Result<Datum> {
        use parrot_api::address::ActorRef;
        if !uri.starts_with("parrot://") {
            return Err(Error::InvalidKey);
        }
        let reference = remote
            .remote_ref(uri)
            .map_err(|err| Error::Component(format!("remote_ref({uri}): {err}")))?;
        let envelope = crate::datum_bridge::datum_to_envelope(
            crate::datum_bridge::DEFAULT_DATUM_TYPE_KEY,
            body,
        )?;
        reference
            .deliver(Box::new(envelope))
            .await
            .map_err(Error::Actor)?;
        Ok(Datum::Boolean(true))
    }

    async fn remote_deliver(
        remote: &Arc<parrot_remote::RemoteActorSystem>,
        uri: &str,
        payload: &[u8],
        content_type: &str,
    ) -> Result<Datum> {
        use parrot_api::address::ActorRef;
        if !uri.starts_with("parrot://") {
            return Err(Error::InvalidKey);
        }
        let reference = remote
            .remote_ref(uri)
            .map_err(|err| Error::Component(format!("remote_ref({uri}): {err}")))?;
        let is_sexpr = content_type.ends_with(crate::DATUM_SUFFIX)
            || content_type.eq_ignore_ascii_case("application/parrot-sexpr")
            || content_type.eq_ignore_ascii_case("application/sexpr");
        if is_sexpr {
            let value = parrot_remote::sexpr::parse_with_limits(
                payload,
                crate::MAX_DATUM_DEPTH,
                crate::MAX_DATUM_WIRE_BYTES,
            )
            .map_err(|_| Error::InvalidValue)?;
            let type_key = if content_type.ends_with(crate::DATUM_SUFFIX) {
                if content_type.starts_with("bin:") || content_type.starts_with("pb:") {
                    content_type.to_string()
                } else {
                    format!("bin:{content_type}")
                }
            } else {
                crate::datum_bridge::DEFAULT_DATUM_TYPE_KEY.to_string()
            };
            let envelope = parrot_remote::codec_registry::DatumEnvelope { type_key, value };
            reference
                .deliver(Box::new(envelope))
                .await
                .map_err(Error::Actor)?;
        } else {
            let raw = crate::datum_bridge::SchemeRawDeliver {
                content_type: content_type.to_string(),
                payload: payload.to_vec(),
            };
            reference
                .deliver(Box::new(raw))
                .await
                .map_err(Error::Actor)?;
        }
        Ok(Datum::Boolean(true))
    }
}

impl ActorHostBackend for ParrotSystemBackend {
    fn handle_command(
        &self,
        actor_path: &str,
        command: crate::ActorCommand,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Datum>> + Send + '_>> {
        let actor_path = actor_path.to_string();
        Box::pin(async move {
            let remote = self.remote();
            let managed_path = match &command {
                ActorCommand::Lookup { path } => Some(path),
                ActorCommand::Ask { target, .. } | ActorCommand::Tell { target, .. } => {
                    Some(target)
                }
                _ => None,
            };
            if let Some(path) = managed_path.filter(|path| !path.starts_with("parrot://")) {
                let control = self
                    .control
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if let Some(host) = control.filter(|host| host.owns_local_path(path)) {
                    return host.handle_command(&actor_path, command).await;
                }
            }
            match &command {
                crate::ActorCommand::Spawn { .. }
                | crate::ActorCommand::Stop { .. }
                | crate::ActorCommand::Watch { .. }
                | crate::ActorCommand::ScheduleOnce { .. }
                | crate::ActorCommand::SchedulePeriodic { .. }
                | crate::ActorCommand::ScheduleCancel { .. } => {
                    let host = self
                        .control
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone()
                        .ok_or(Error::Unsupported)?;
                    return host.handle_command(&actor_path, command).await;
                }
                crate::ActorCommand::Ask {
                    target,
                    body,
                    timeout,
                } => {
                    let handler = { self.async_actors.lock().unwrap().get(target).cloned() };
                    if let Some(h) = handler {
                        return h(body.clone(), *timeout).await;
                    }
                    if target.starts_with("parrot://")
                        && let Some(ref sys) = remote
                    {
                        return Self::remote_ask(sys, target, body, *timeout).await;
                    }
                }
                crate::ActorCommand::Tell { target, body } => {
                    let handler = { self.async_actors.lock().unwrap().get(target).cloned() };
                    if let Some(h) = handler {
                        let _ = h(body.clone(), Duration::from_secs(5)).await?;
                        return Ok(Datum::Boolean(true));
                    }
                    if target.starts_with("parrot://")
                        && let Some(ref sys) = remote
                    {
                        return Self::remote_tell(sys, target, body).await;
                    }
                }
                crate::ActorCommand::Lookup { path } => {
                    let exists = { self.async_actors.lock().unwrap().contains_key(path) };
                    if exists {
                        return Ok(Datum::String(path.clone()));
                    }
                    if path.starts_with("parrot://")
                        && let Some(ref sys) = remote
                    {
                        return Self::remote_lookup(sys, path).await;
                    }
                }
                crate::ActorCommand::ParrotLookup { uri } => {
                    if let Some(ref sys) = remote {
                        return Self::remote_lookup(sys, uri).await;
                    }
                }
                crate::ActorCommand::ParrotAsk { uri, body, timeout } => {
                    if let Some(ref sys) = remote {
                        return Self::remote_ask(sys, uri, body, *timeout).await;
                    }
                }
                crate::ActorCommand::ParrotTell { uri, body } => {
                    if let Some(ref sys) = remote {
                        return Self::remote_tell(sys, uri, body).await;
                    }
                }
                crate::ActorCommand::ParrotDeliver {
                    uri,
                    payload,
                    content_type,
                } => {
                    if let Some(ref sys) = remote {
                        return Self::remote_deliver(sys, uri, payload, content_type).await;
                    }
                }
                _ => {}
            }
            self.local.handle_command(&actor_path, command).await
        })
    }
}
