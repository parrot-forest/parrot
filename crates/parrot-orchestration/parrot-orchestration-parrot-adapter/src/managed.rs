//! Explicit process-local ownership of Parrot ThreadActorSystem instances.
//! Only the embedding host provisions systems and resolves mailbox addresses.
use super::*;
use parrot::thread::{ThreadActorSystem, ThreadActorSystemConfig};
use parrot_orchestration_core::ExecutionProfile;
use std::sync::{Mutex, OnceLock};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ActorRuntimeError {
    #[error("invalid actor runtime configuration")]
    Invalid,
    #[error("actor runtime already registered")]
    Duplicate,
    #[error("unknown actor runtime or mailbox")]
    Missing,
    #[error("actor binding outside runtime scope")]
    Denied,
    #[error("actor runtime is closing or unavailable")]
    Unavailable,
    #[error("actor runtime shutdown failed")]
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorRuntimePhase {
    Open,
    Draining,
    Closed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActorRuntimeHealth {
    pub phase: ActorRuntimePhase,
    pub in_flight: u32,
    pub limit: u32,
}

#[derive(Default, Clone)]
pub struct ActorRuntimeRegistry {
    entries: Arc<Mutex<BTreeMap<String, Arc<ActorRuntimeHandle>>>>,
}

type Result<T, E = ActorRuntimeError> = std::result::Result<T, E>;
type Completion = watch::Receiver<Option<Result<()>>>;

pub struct ActorRuntimeHandle {
    id: String,
    system: Arc<ThreadActorSystem>,
    owner: Option<(String, String)>,
    health: watch::Sender<ActorRuntimeHealth>,
    stopping: CancellationHandle,
    completion: OnceLock<Completion>,
}

fn valid(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 256 && !s.chars().any(char::is_control)
}

impl ActorRuntimeRegistry {
    /// Borrow a host-owned system. Closing the registration never stops it.
    pub fn register_shared(
        &self,
        id: &str,
        system: Arc<ThreadActorSystem>,
        limit: u32,
    ) -> Result<Arc<ActorRuntimeHandle>> {
        self.register(id, limit, None, || Ok(system))
    }

    /// Create an isolated mailbox registry and supervision tree on the host's
    /// Tokio runtime. Only this tenant and application may bind to the system.
    pub fn dedicated(
        &self,
        id: &str,
        tenant: &str,
        application: &str,
        config: ThreadActorSystemConfig,
        limit: u32,
    ) -> Result<Arc<ActorRuntimeHandle>> {
        if !valid(tenant) || !valid(application) {
            return Err(ActorRuntimeError::Invalid);
        }
        self.register(id, limit, Some((tenant.into(), application.into())), || {
            ThreadActorSystem::try_shared(config).map_err(|_| ActorRuntimeError::Invalid)
        })
    }

    fn register(
        &self,
        id: &str,
        limit: u32,
        owner: Option<(String, String)>,
        create: impl FnOnce() -> Result<Arc<ThreadActorSystem>>,
    ) -> Result<Arc<ActorRuntimeHandle>> {
        if !valid(id) || limit == 0 {
            return Err(ActorRuntimeError::Invalid);
        }
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| ActorRuntimeError::Unavailable)?;
        if entries.contains_key(id) {
            return Err(ActorRuntimeError::Duplicate);
        }
        let system = create()?;
        if system.is_shutting_down() {
            return Err(ActorRuntimeError::Unavailable);
        }
        if entries
            .values()
            .any(|entry| Arc::ptr_eq(&entry.system, &system))
        {
            return Err(ActorRuntimeError::Duplicate);
        }
        let handle = Arc::new(ActorRuntimeHandle {
            id: id.into(),
            system,
            owner,
            health: watch::channel(ActorRuntimeHealth {
                phase: ActorRuntimePhase::Open,
                in_flight: 0,
                limit,
            })
            .0,
            stopping: CancellationHandle::new(),
            completion: OnceLock::new(),
        });
        entries.insert(id.into(), handle.clone());
        Ok(handle)
    }

    pub fn resolve(&self, id: &str) -> Result<Arc<ActorRuntimeHandle>> {
        self.entries
            .lock()
            .map_err(|_| ActorRuntimeError::Unavailable)?
            .get(id)
            .cloned()
            .ok_or(ActorRuntimeError::Missing)
    }

    pub fn health(&self, id: &str) -> Result<ActorRuntimeHealth> {
        Ok(self.resolve(id)?.health())
    }

    /// Only remove this exact generation. Previously bound nodes remain closed.
    pub async fn shutdown(&self, id: &str, grace: Duration) -> Result<()> {
        let handle = self.resolve(id)?;
        handle.close(grace).await?;
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| ActorRuntimeError::Unavailable)?;
        if entries
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, &handle))
        {
            entries.remove(id);
        }
        Ok(())
    }
}

impl ActorRuntimeHandle {
    pub fn runtime_id(&self) -> &str {
        &self.id
    }

    /// Trusted Rust provisioning only. Do not expose the system to graph authors.
    pub fn system(&self) -> &Arc<ThreadActorSystem> {
        &self.system
    }

    pub fn profile(&self) -> ExecutionProfile {
        let runtime_id = self.id.clone();
        if self.owner.is_some() {
            ExecutionProfile::DedicatedActorRuntime { runtime_id }
        } else {
            ExecutionProfile::ParrotActor { runtime_id }
        }
    }

    pub fn health(&self) -> ActorRuntimeHealth {
        let mut state = *self.health.borrow();
        if state.phase == ActorRuntimePhase::Open && self.system.is_shutting_down() {
            state.phase = ActorRuntimePhase::Failed;
        }
        state
    }

    /// Resolve a local mailbox or an exact parrot:// path via the remote gateway.
    /// Remote bindings require the remote feature and a canonical RemoteActorRef.
    /// Tells await handler acknowledgement unless a host receipt provider overrides it.
    /// The caller owns the allowlist. Script data must not supply these strings.
    pub fn bind(
        self: &Arc<Self>,
        tenant: &str,
        application: &str,
        kind: &str,
        path: &str,
    ) -> Result<ManagedActorNode> {
        if ![tenant, application, kind, path].into_iter().all(valid) {
            return Err(ActorRuntimeError::Invalid);
        }
        if self
            .owner
            .as_ref()
            .is_some_and(|(t, a)| t != tenant || a != application)
        {
            return Err(ActorRuntimeError::Denied);
        }
        if self.health().phase != ActorRuntimePhase::Open {
            return Err(ActorRuntimeError::Unavailable);
        }
        #[cfg(not(feature = "remote"))]
        if path.starts_with("parrot://") {
            return Err(ActorRuntimeError::Denied);
        }
        let actor = self
            .system
            .resolve_actor(path)
            .ok_or(ActorRuntimeError::Missing)?;
        if actor.path() != path {
            return Err(ActorRuntimeError::Denied);
        }
        let adapter = ActorNodeAdapter::new(actor);
        #[cfg(feature = "remote")]
        let adapter = if path.starts_with("parrot://") {
            let remote = adapter
                .actor
                .as_any()
                .downcast_ref::<parrot_remote::RemoteActorRef>()
                .filter(|r| r.path() == path)
                .ok_or(ActorRuntimeError::Denied)?
                .clone();
            adapter.with_remote_receipt(remote)
        } else {
            adapter
        };
        Ok(ManagedActorNode {
            handle: self.clone(),
            tenant: tenant.into(),
            application: application.into(),
            kind: kind.into(),
            adapter,
        })
    }

    fn admit(&self) -> Result<Admission<'_>, NodeError> {
        let mut error = NodeError::NonRetryable("actor runtime unavailable".into());
        let admitted = self.health.send_if_modified(|state| {
            if state.phase != ActorRuntimePhase::Open || self.system.is_shutting_down() {
                return false;
            }
            if state.in_flight >= state.limit {
                error = NodeError::Failed("actor runtime concurrency limit".into());
                return false;
            }
            state.in_flight += 1;
            true
        });
        if admitted {
            Ok(Admission(self))
        } else {
            Err(error)
        }
    }

    /// First caller fixes the drain period. Dropping a waiter does not abort
    /// the shutdown. Expiry makes interrupted operations uncertain.
    pub async fn close(self: &Arc<Self>, grace: Duration) -> Result<()> {
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| ActorRuntimeError::Unavailable)?;
        let mut done = self
            .completion
            .get_or_init(|| {
                self.health
                    .send_modify(|h| h.phase = ActorRuntimePhase::Draining);
                let mut state = self.health.subscribe();
                let (tx, rx) = watch::channel(None);
                let handle = self.clone();
                runtime.spawn(async move {
                    if tokio::time::timeout(grace, state.wait_for(|s| s.in_flight == 0))
                        .await
                        .is_err()
                    {
                        handle.stopping.cancel();
                    }
                    let result = if handle.owner.is_some() {
                        handle
                            .system
                            .shutdown_internal()
                            .await
                            .map_err(|_| ActorRuntimeError::Shutdown)
                    } else {
                        Ok(())
                    };
                    handle.health.send_modify(|h| {
                        h.phase = if result.is_ok() {
                            ActorRuntimePhase::Closed
                        } else {
                            ActorRuntimePhase::Failed
                        }
                    });
                    tx.send_replace(Some(result));
                });
                rx
            })
            .clone();
        let result = done
            .wait_for(Option::is_some)
            .await
            .map_err(|_| ActorRuntimeError::Shutdown)?;
        (*result).ok_or(ActorRuntimeError::Shutdown)?
    }
}

struct Admission<'a>(&'a ActorRuntimeHandle);
impl Drop for Admission<'_> {
    fn drop(&mut self) {
        self.0.health.send_modify(|h| h.in_flight -= 1);
    }
}

/// Node bound to one provisioned runtime generation and application scope.
pub struct ManagedActorNode {
    handle: Arc<ActorRuntimeHandle>,
    tenant: String,
    application: String,
    kind: String,
    adapter: ActorNodeAdapter,
}

impl ManagedActorNode {
    #[cfg(feature = "remote")]
    pub fn with_stream_window(mut self, window: ActorStreamWindow) -> Self {
        self.adapter = self.adapter.with_stream_window(window);
        self
    }

    /// Validate each incremental value before handing it to the consumer.
    pub fn with_stream_value_limits(
        mut self,
        limits: parrot_orchestration_core::ValueLimits,
    ) -> Self {
        self.adapter = self.adapter.with_stream_value_limits(limits);
        self
    }

    /// Require relative wire budgets on each remote stream pull.
    #[cfg(feature = "remote")]
    pub fn require_stream_hop_budget(mut self) -> Self {
        self.adapter = self.adapter.require_stream_hop_budget();
        self
    }

    pub fn with_confirmed_cancellation(mut self, policy: ActorAttemptPolicy) -> Self {
        self.adapter = self.adapter.with_confirmed_cancellation(policy);
        self
    }
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.adapter = self.adapter.with_timeout(timeout);
        self
    }
    pub fn with_tell(mut self) -> Self {
        self.adapter = self.adapter.with_tell();
        self
    }
    pub fn with_stream(mut self) -> Self {
        self.adapter = self.adapter.with_stream();
        self
    }
    pub fn with_stream_sink(mut self, sink: Arc<dyn StreamSink>) -> Self {
        self.adapter = self.adapter.with_stream_sink(sink);
        self
    }
    pub fn with_incremental_stream(
        mut self,
        factory: impl Fn(&ActorStreamId) -> Arc<dyn StreamSink> + Send + Sync + 'static,
    ) -> Self {
        self.adapter = self.adapter.with_incremental_stream(factory);
        self
    }
    pub fn with_delivery_receipt(mut self, provider: Arc<dyn DeliveryReceiptProvider>) -> Self {
        self.adapter = self.adapter.with_delivery_receipt(provider);
        self
    }
    pub fn with_durable_tell(
        mut self,
        journal: ActorTellJournal,
    ) -> Result<Self, parrot_orchestration_runtime::DurableError> {
        self.adapter = self.adapter.with_durable_tell(journal)?;
        Ok(self)
    }
    pub fn with_durable_stream(
        mut self,
        journal: ActorStreamJournal,
        consumer: &str,
        factory: impl Fn(&ActorStreamId) -> Arc<dyn StreamSink> + Send + Sync + 'static,
    ) -> Result<Self, parrot_orchestration_runtime::DurableError> {
        self.adapter = self
            .adapter
            .with_durable_stream(journal, consumer, factory)?;
        Ok(self)
    }

    fn authorized(&self, node: &NodeSpec, ctx: &NodeContext) -> bool {
        // ctx.runtime_id identifies the orchestration host, which may use
        // several different actor systems in one graph.
        node.execution == self.handle.profile()
            && node.kind == self.kind
            && ctx.tenant_id == self.tenant
            && ctx.application_id == self.application
            && ctx.node_id == node.id
    }

    async fn reconcile<T>(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        query: impl std::future::Future<Output = Result<T, RuntimeError>> + Send,
    ) -> Result<T, RuntimeError> {
        if !self.authorized(node, ctx) {
            return Err(RuntimeError::InvalidInput("actor binding mismatch".into()));
        }
        let _admission = self.handle.admit().map_err(|error| match error {
            NodeError::Failed(_) => RuntimeError::Backpressure {
                node: node.id.clone(),
            },
            _ => RuntimeError::InvalidInput("actor runtime unavailable".into()),
        })?;
        tokio::select! {
            biased;
            _ = self.handle.stopping.cancelled() => Err(RuntimeError::Unknown {
                node: node.id.clone(),
                operation_id: format!("{}:{}", ctx.run_id, ctx.step_id),
                reason: "actor runtime drain expired".into(),
            }),
            result = query => result,
        }
    }
}

#[async_trait]
impl NodeExecutor for ManagedActorNode {
    fn reservation(&self, n: &NodeSpec, c: &NodeContext) -> ResourceCost {
        self.adapter.reservation(n, c)
    }
    fn interrupted_operation_id(&self, n: &NodeSpec, c: &NodeContext) -> Option<String> {
        self.adapter.interrupted_operation_id(n, c)
    }

    async fn execute(&self, n: &NodeSpec, c: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(n, c, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        n: &NodeSpec,
        c: NodeContext,
        cancel: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        if !self.authorized(n, &c) {
            return Err(NodeError::NonRetryable("actor binding mismatch".into()));
        }
        if cancel.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        let _admission = self.handle.admit()?;
        let operation_id = format!("{}:{}", c.run_id, c.step_id);
        tokio::select! {
            biased;
            _ = self.handle.stopping.cancelled() => Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "actor runtime drain expired".into(),
            }),
            result = self.adapter.execute_with_cancel(n, c, cancel) => result,
        }
    }

    async fn resolution_proof(
        &self,
        n: &NodeSpec,
        c: &NodeContext,
        id: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        self.reconcile(n, c, self.adapter.resolution_proof(n, c, id))
            .await
    }
    async fn recover_attempt(
        &self,
        n: &NodeSpec,
        c: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        self.reconcile(n, c, self.adapter.recover_attempt(n, c))
            .await
    }
}
