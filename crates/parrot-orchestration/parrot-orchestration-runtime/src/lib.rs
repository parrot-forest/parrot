//! Runtime for orchestration graphs that can run without a Parrot Actor System.

#[cfg(test)]
extern crate tokio_orchestration as tokio;

use async_trait::async_trait;
use futures::future::join_all;
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, EventKind, FlowDefinition, FlowError, Metadata, NodeContext,
    NodeFailure, NodeOutcome, NodeSpec, OrchestrationEvent, OrchestrationValue, RunState,
    StatePatch, TraceContext, TransitionCondition, ValueLimits, WaitHandle,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio_orchestration::sync::{broadcast, watch, RwLock};

#[derive(Debug, Error)]
pub enum NodeError {
    #[error("node executor failed: {0}")]
    Failed(String),
    #[error("node executor rejected the request: {0}")]
    NonRetryable(String),
    #[error("node execution cancelled")]
    Cancelled,
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error(transparent)]
    Flow(#[from] FlowError),
    #[error("flow has no entry node")]
    NoEntry,
    #[error("missing executor for node {0}")]
    MissingExecutor(String),
    #[error("input validation failed: {0}")]
    InvalidInput(String),
    #[error("output validation failed for node {node}: {reason}")]
    InvalidOutput { node: String, reason: String },
    #[error("run cancelled: {0}")]
    Cancelled(String),
    #[error("run wall-time budget exceeded")]
    WallTimeExceeded,
    #[error("run step budget exceeded")]
    StepBudgetExceeded,
    #[error("node {node} timed out")]
    NodeTimeout { node: String },
    #[error("node {node} failed: {message}")]
    NodeFailed { node: String, message: String },
    #[error("node {node} requires denied capability {capability}")]
    CapabilityDenied { node: String, capability: String },
    #[error("node {node} is waiting for {wait:?}")]
    Waiting { node: String, wait: WaitHandle },
    #[error("node {node} suspended: {reason}")]
    Suspended { node: String, reason: String },
    #[error("node {node} has unknown outcome for operation {operation_id}: {reason}")]
    Unknown {
        node: String,
        operation_id: String,
        reason: String,
    },
}

#[async_trait]
pub trait NodeExecutor: Send + Sync {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError>;

    /// Executes a node with the run cancellation boundary available to the
    /// application adapter. Existing executors keep the original contract by
    /// inheriting this default implementation.
    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        _cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute(node, context).await
    }
}

/// Per-run metadata supplied by an embedding host such as Scheme or an HTTP
/// gateway. Empty fields keep the runtime's deterministic defaults.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunContextOverrides {
    pub tenant_id: String,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    #[serde(default)]
    pub metadata: Metadata,
}

/// Lightweight configurable node for pure in-memory decisions and transforms.
/// It has no Actor or network dependency and shares the same context and
/// outcome contract as Actor-backed nodes.
pub struct MemoryNode {
    handler: Arc<dyn Fn(NodeContext) -> Result<OrchestrationValue, String> + Send + Sync>,
}

impl MemoryNode {
    pub fn new<F>(handler: F) -> Self
    where
        F: Fn(NodeContext) -> Result<OrchestrationValue, String> + Send + Sync + 'static,
    {
        Self {
            handler: Arc::new(handler),
        }
    }
}

#[async_trait]
impl NodeExecutor for MemoryNode {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        (self.handler)(context)
            .map(|output| NodeOutcome::Completed {
                output,
                state_patch: None,
            })
            .map_err(NodeError::Failed)
    }
}

/// A runtime-independent durable checkpoint. Stores may persist this value in
/// a database, file, actor, or a company service without pulling that backend
/// into the orchestration core.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunCheckpoint {
    pub run_id: String,
    pub flow_id: String,
    pub flow_version: u64,
    pub state: RunState,
    pub output: Option<OrchestrationValue>,
    pub steps: u32,
    pub completed: bool,
    #[serde(default)]
    pub input: Option<OrchestrationValue>,
    #[serde(default)]
    pub pending: BTreeMap<String, Vec<OrchestrationValue>>,
    #[serde(default)]
    pub completed_nodes: BTreeSet<String>,
    #[serde(default)]
    pub terminal: Vec<(String, OrchestrationValue)>,
    #[serde(default)]
    pub events: Vec<OrchestrationEvent>,
    #[serde(default)]
    pub active_nodes: Vec<ActiveNode>,
    #[serde(default)]
    pub status: CheckpointStatus,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ActiveNode {
    pub node: NodeSpec,
    pub context: NodeContext,
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CheckpointStatus {
    #[default]
    InProgress,
    InFlight {
        node_ids: Vec<String>,
    },
    Waiting {
        node_id: String,
        wait: WaitHandle,
    },
    Unknown {
        node_id: String,
        operation_id: String,
        reason: String,
    },
    Completed,
}

#[async_trait]
pub trait CheckpointStore: Send + Sync {
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError>;
    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError>;
    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        let current = self.load(run_id).await?;
        if current
            .as_ref()
            .map(|value| value.state.version)
            .unwrap_or(0)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        self.save(checkpoint).await
    }
}

/// Generic compare-and-set view over a durable value store.
///
/// `CheckpointStore` is the orchestration-specific implementation. This
/// separate contract lets another durable backend expose the same optimistic
/// concurrency boundary without depending on the runtime's concrete store
/// type. The blanket implementation keeps existing checkpoint stores
/// source-compatible.
#[async_trait]
pub trait CasStore<V>: Send + Sync
where
    V: Clone + Send + Sync + 'static,
{
    async fn load_cas(&self, key: &str) -> Result<Option<V>, DurableError>;
    async fn compare_and_set_cas(
        &self,
        key: &str,
        expected_version: u64,
        value: V,
    ) -> Result<(), DurableError>;
}

#[async_trait]
impl<T> CasStore<RunCheckpoint> for T
where
    T: CheckpointStore + ?Sized,
{
    async fn load_cas(&self, key: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.load(key).await
    }

    async fn compare_and_set_cas(
        &self,
        key: &str,
        expected_version: u64,
        value: RunCheckpoint,
    ) -> Result<(), DurableError> {
        self.compare_and_set(key, expected_version, value).await
    }
}

#[derive(Clone, Default)]
pub struct MemoryCheckpointStore {
    entries: Arc<RwLock<HashMap<String, RunCheckpoint>>>,
}

#[async_trait]
impl CheckpointStore for MemoryCheckpointStore {
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        Ok(self.entries.read().await.get(run_id).cloned())
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        self.entries
            .write()
            .await
            .insert(checkpoint.run_id.clone(), checkpoint);
        Ok(())
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        let mut entries = self.entries.write().await;
        if entries
            .get(run_id)
            .map(|value| value.state.version)
            .unwrap_or(0)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        entries.insert(checkpoint.run_id.clone(), checkpoint);
        Ok(())
    }
}

#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError>;
    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError>;
    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        Ok(self.get(key).await?.is_none())
    }
    async fn release(&self, _key: &str) -> Result<(), DurableError> {
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct MemoryIdempotencyStore {
    entries: Arc<RwLock<HashMap<String, RunResult>>>,
    claims: Arc<RwLock<std::collections::BTreeSet<String>>>,
}

#[async_trait]
impl IdempotencyStore for MemoryIdempotencyStore {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        Ok(self.entries.read().await.get(key).cloned())
    }

    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError> {
        self.entries
            .write()
            .await
            .entry(key.clone())
            .or_insert(result);
        self.claims.write().await.remove(&key);
        Ok(())
    }

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        if self.entries.read().await.contains_key(key) {
            return Ok(false);
        }
        Ok(self.claims.write().await.insert(key.to_owned()))
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        self.claims.write().await.remove(key);
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum DurableError {
    #[error("durable store error: {0}")]
    Store(String),
    #[error("checkpoint compare-and-set conflict")]
    Conflict,
}

#[async_trait]
pub trait EventStore: Send + Sync {
    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError>;
    async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError>;
}

#[derive(Clone, Default)]
pub struct MemoryEventStore {
    events: Arc<RwLock<HashMap<String, Vec<OrchestrationEvent>>>>,
}

#[async_trait]
impl EventStore for MemoryEventStore {
    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
        let mut events = self.events.write().await;
        let run_events = events.entry(event.run_id.clone()).or_default();
        if !run_events
            .iter()
            .any(|existing| existing.event_id == event.event_id)
        {
            run_events.push(event);
        }
        Ok(())
    }
    async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        Ok(self
            .events
            .read()
            .await
            .get(run_id)
            .cloned()
            .unwrap_or_default())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Lease {
    pub key: String,
    pub owner: String,
    pub expires_unix_ms: u64,
}

#[async_trait]
pub trait LeaseStore: Send + Sync {
    async fn acquire(
        &self,
        key: String,
        owner: String,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError>;
    async fn release(&self, key: &str, owner: &str) -> Result<(), DurableError>;
}

#[derive(Clone, Default)]
pub struct MemoryLeaseStore {
    leases: Arc<RwLock<HashMap<String, Lease>>>,
}

#[async_trait]
impl LeaseStore for MemoryLeaseStore {
    async fn acquire(
        &self,
        key: String,
        owner: String,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        let mut leases = self.leases.write().await;
        if let Some(existing) = leases.get(&key) {
            if existing.expires_unix_ms > now_unix_ms && existing.owner != owner {
                return Err(DurableError::Conflict);
            }
        }
        let lease = Lease {
            key: key.clone(),
            owner,
            expires_unix_ms: now_unix_ms.saturating_add(ttl_ms),
        };
        leases.insert(key, lease.clone());
        Ok(lease)
    }
    async fn release(&self, key: &str, owner: &str) -> Result<(), DurableError> {
        let mut leases = self.leases.write().await;
        if leases.get(key).is_some_and(|lease| lease.owner == owner) {
            leases.remove(key);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TimerRecord {
    pub timer_id: String,
    pub run_id: String,
    pub due_unix_ms: u64,
}

#[async_trait]
pub trait TimerStore: Send + Sync {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError>;
    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError>;
}

#[derive(Clone, Default)]
pub struct MemoryTimerStore {
    timers: Arc<RwLock<Vec<TimerRecord>>>,
}

#[async_trait]
impl TimerStore for MemoryTimerStore {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        let mut timers = self.timers.write().await;
        if timers
            .iter()
            .any(|existing| existing.timer_id == timer.timer_id)
        {
            return Err(DurableError::Conflict);
        }
        timers.push(timer);
        Ok(())
    }
    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError> {
        let mut timers = self.timers.write().await;
        let (due, remaining): (Vec<_>, Vec<_>) = timers
            .drain(..)
            .partition(|timer| timer.due_unix_ms <= now_unix_ms);
        *timers = remaining;
        Ok(due)
    }
}

/// A process-local registry that makes the shared-versus-dedicated choice
/// explicit. A registered runtime is shared by id. `dedicated` creates a new
/// runtime with an independent registry and runtime id.
#[derive(Clone, Default)]
pub struct RuntimeRegistry {
    runtimes: Arc<RwLock<HashMap<String, Arc<InlineRuntime>>>>,
}

impl RuntimeRegistry {
    pub async fn register_shared(
        &self,
        id: impl Into<String>,
        runtime: InlineRuntime,
    ) -> Result<(), RuntimeError> {
        let id = id.into();
        let mut runtimes = self.runtimes.write().await;
        if runtimes.contains_key(&id) {
            return Err(RuntimeError::NodeFailed {
                node: id,
                message: "runtime id already registered".into(),
            });
        }
        runtimes.insert(id, Arc::new(runtime));
        Ok(())
    }

    pub async fn get(&self, id: &str) -> Option<Arc<InlineRuntime>> {
        self.runtimes.read().await.get(id).cloned()
    }

    pub async fn remove(&self, id: &str) -> Option<Arc<InlineRuntime>> {
        self.runtimes.write().await.remove(id)
    }

    pub fn dedicated(
        &self,
        application_id: impl Into<String>,
        runtime_id: impl Into<String>,
        flow: FlowDefinition,
        registry: NodeRegistry,
    ) -> Result<InlineRuntime, RuntimeError> {
        InlineRuntime::new(application_id, runtime_id, flow, registry)
    }
}

#[derive(Clone)]
pub struct DurableRuntime<S, I> {
    runtime: InlineRuntime,
    checkpoints: Arc<S>,
    idempotency: Arc<I>,
    event_store: Option<Arc<dyn EventStore>>,
}

impl<S, I> DurableRuntime<S, I>
where
    S: CheckpointStore + 'static,
    I: IdempotencyStore + 'static,
{
    pub fn new(runtime: InlineRuntime, checkpoints: Arc<S>, idempotency: Arc<I>) -> Self {
        Self {
            runtime,
            checkpoints,
            idempotency,
            event_store: None,
        }
    }

    pub fn with_event_store(mut self, event_store: Arc<dyn EventStore>) -> Self {
        self.runtime = self.runtime.clone().with_event_store(event_store.clone());
        self.event_store = Some(event_store);
        self
    }

    pub async fn run(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        input: OrchestrationValue,
    ) -> Result<RunResult, RuntimeError> {
        let key = idempotency_key.into();
        let run_id = run_id.into();
        if let Some(result) =
            self.idempotency
                .get(&key)
                .await
                .map_err(|e| RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: e.to_string(),
                })?
        {
            return Ok(result);
        }
        if !self
            .idempotency
            .claim(&key)
            .await
            .map_err(|e| RuntimeError::NodeFailed {
                node: run_id.clone(),
                message: e.to_string(),
            })?
        {
            if let Some(result) =
                self.idempotency
                    .get(&key)
                    .await
                    .map_err(|e| RuntimeError::NodeFailed {
                        node: run_id.clone(),
                        message: e.to_string(),
                    })?
            {
                return Ok(result);
            }
            return Err(RuntimeError::NodeFailed {
                node: run_id,
                message: "idempotency key is already in flight".into(),
            });
        }
        let checkpoint = match self.checkpoints.load(&run_id).await {
            Ok(checkpoint) => checkpoint,
            Err(error) => {
                let _ = self.idempotency.release(&key).await;
                return Err(RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: error.to_string(),
                });
            }
        };
        let result = match checkpoint {
            Some(checkpoint) if checkpoint.completed => {
                checkpoint_result(checkpoint).ok_or_else(|| RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "completed checkpoint has no output".into(),
                })
            }
            Some(checkpoint) => match checkpoint.status.clone() {
                CheckpointStatus::Waiting { node_id, wait } => Err(RuntimeError::Waiting {
                    node: node_id,
                    wait,
                }),
                CheckpointStatus::Unknown {
                    node_id,
                    operation_id,
                    reason,
                } => Err(RuntimeError::Unknown {
                    node: node_id,
                    operation_id,
                    reason,
                }),
                CheckpointStatus::InFlight { node_ids } => Err(RuntimeError::Unknown {
                    node: node_ids.first().cloned().unwrap_or_else(|| run_id.clone()),
                    operation_id: format!("{run_id}:in-flight"),
                    reason: "execution was interrupted before a durable result was recorded".into(),
                }),
                CheckpointStatus::InProgress => {
                    self.runtime
                        .resume_from_checkpoint(
                            checkpoint,
                            &CancellationHandle::new(),
                            false,
                            self.checkpoints.clone(),
                        )
                        .await
                }
                CheckpointStatus::Completed => {
                    checkpoint_result(checkpoint).ok_or_else(|| RuntimeError::NodeFailed {
                        node: run_id.clone(),
                        message: "completed checkpoint has no output".into(),
                    })
                }
            },
            None => {
                self.runtime
                    .run_with_checkpoint_store(
                        run_id.clone(),
                        input,
                        &CancellationHandle::new(),
                        false,
                        self.checkpoints.clone(),
                    )
                    .await
            }
        };
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                let _ = self.idempotency.release(&key).await;
                return Err(error);
            }
        };
        if let Some(store) = &self.event_store {
            for event in &result.events {
                if let Err(error) = store.append(event.clone()).await {
                    let _ = self.idempotency.release(&key).await;
                    return Err(RuntimeError::NodeFailed {
                        node: run_id.clone(),
                        message: error.to_string(),
                    });
                }
            }
        }
        if let Err(error) = self.idempotency.put(key.clone(), result.clone()).await {
            let _ = self.idempotency.release(&key).await;
            return Err(RuntimeError::NodeFailed {
                node: run_id,
                message: error.to_string(),
            });
        }
        Ok(result)
    }

    pub async fn checkpoint(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.checkpoints.load(run_id).await
    }

    /// Accepts an externally reconciled result for a waiting or unknown node.
    /// The caller must provide the operation identifier recorded in the
    /// checkpoint. This is the only path that advances an unknown operation.
    pub async fn resolve(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        operation_id: impl Into<String>,
        output: OrchestrationValue,
    ) -> Result<RunResult, RuntimeError> {
        let idempotency_key = idempotency_key.into();
        let run_id = run_id.into();
        if let Some(result) = self
            .idempotency
            .get(&idempotency_key)
            .await
            .map_err(|error| RuntimeError::NodeFailed {
                node: run_id.clone(),
                message: error.to_string(),
            })?
        {
            return Ok(result);
        }
        if !self
            .idempotency
            .claim(&idempotency_key)
            .await
            .map_err(|error| RuntimeError::NodeFailed {
                node: run_id.clone(),
                message: error.to_string(),
            })?
        {
            return self
                .idempotency
                .get(&idempotency_key)
                .await
                .map_err(|error| RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: error.to_string(),
                })?
                .ok_or_else(|| RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "resolution key is already in flight".into(),
                });
        }
        let checkpoint =
            self.checkpoints
                .load(&run_id)
                .await
                .map_err(|error| RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: error.to_string(),
                });
        let checkpoint = match checkpoint {
            Ok(Some(checkpoint)) => checkpoint,
            Ok(None) => {
                let _ = self.idempotency.release(&idempotency_key).await;
                return Err(RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "no checkpoint exists for resolution".into(),
                });
            }
            Err(error) => {
                let _ = self.idempotency.release(&idempotency_key).await;
                return Err(error);
            }
        };
        let expected = match &checkpoint.status {
            CheckpointStatus::Unknown { operation_id, .. } => operation_id.clone(),
            CheckpointStatus::InFlight { .. } => format!("{run_id}:in-flight"),
            CheckpointStatus::Waiting { wait, .. } => wait.key.clone(),
            _ => {
                let _ = self.idempotency.release(&idempotency_key).await;
                return Err(RuntimeError::NodeFailed {
                    node: run_id,
                    message: "checkpoint is not waiting for a resolution".into(),
                });
            }
        };
        if expected != operation_id.into() {
            let _ = self.idempotency.release(&idempotency_key).await;
            return Err(RuntimeError::NodeFailed {
                node: checkpoint.run_id,
                message: "resolution operation id does not match checkpoint".into(),
            });
        }
        let result = match self
            .runtime
            .resume_from_checkpoint_with_resolution(
                checkpoint,
                output,
                &CancellationHandle::new(),
                false,
                self.checkpoints.clone(),
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                let _ = self.idempotency.release(&idempotency_key).await;
                return Err(error);
            }
        };
        if let Some(store) = &self.event_store {
            for event in &result.events {
                if let Err(error) = store.append(event.clone()).await {
                    let _ = self.idempotency.release(&idempotency_key).await;
                    return Err(RuntimeError::NodeFailed {
                        node: result.run_id.clone(),
                        message: error.to_string(),
                    });
                }
            }
        }
        if let Err(error) = self
            .idempotency
            .put(idempotency_key.clone(), result.clone())
            .await
        {
            let _ = self.idempotency.release(&idempotency_key).await;
            return Err(RuntimeError::NodeFailed {
                node: result.run_id.clone(),
                message: error.to_string(),
            });
        }
        Ok(result)
    }
}

fn checkpoint_result(checkpoint: RunCheckpoint) -> Option<RunResult> {
    Some(RunResult {
        run_id: checkpoint.run_id,
        output: checkpoint.output?,
        state: checkpoint.state,
        steps: checkpoint.steps,
        events: checkpoint.events,
    })
}

#[allow(clippy::too_many_arguments)]
fn make_checkpoint(
    run_id: &str,
    flow: &FlowDefinition,
    input: &OrchestrationValue,
    state: &RunState,
    pending: &BTreeMap<String, Vec<OrchestrationValue>>,
    completed_nodes: &BTreeSet<String>,
    terminal: &[(String, OrchestrationValue)],
    events: &[OrchestrationEvent],
    steps: u32,
    active_nodes: Vec<ActiveNode>,
    status: CheckpointStatus,
    output: Option<OrchestrationValue>,
) -> RunCheckpoint {
    RunCheckpoint {
        run_id: run_id.to_owned(),
        flow_id: flow.id.clone(),
        flow_version: flow.version,
        state: state.clone(),
        output,
        steps,
        completed: matches!(status, CheckpointStatus::Completed),
        input: Some(input.clone()),
        pending: pending.clone(),
        completed_nodes: completed_nodes.clone(),
        terminal: terminal.to_vec(),
        events: events.to_vec(),
        active_nodes,
        status,
    }
}

async fn persist_checkpoint(
    store: &Arc<dyn CheckpointStore>,
    checkpoint: RunCheckpoint,
) -> Result<(), RuntimeError> {
    store
        .save(checkpoint)
        .await
        .map_err(|error| RuntimeError::NodeFailed {
            node: "durable-checkpoint".into(),
            message: error.to_string(),
        })
}

#[derive(Clone, Default)]
pub struct NodeRegistry {
    executors: Arc<HashMap<String, Arc<dyn NodeExecutor>>>,
}

/// Extension point for peer applications. Applications own their node kinds
/// and configuration while the runtime owns scheduling and lifecycle.
pub trait OrchestrationApplication: Send + Sync {
    fn application_id(&self) -> &str;
    fn register_nodes(&self, registry: &mut NodeRegistry) -> Result<(), RuntimeError>;
}

impl NodeRegistry {
    pub fn register(
        &mut self,
        kind: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Result<(), RuntimeError> {
        let kind = kind.into();
        let executors = Arc::make_mut(&mut self.executors);
        if executors.insert(kind.clone(), executor).is_some() {
            return Err(RuntimeError::NodeFailed {
                node: kind,
                message: "duplicate node kind registration".into(),
            });
        }
        Ok(())
    }

    pub fn with_executor(
        mut self,
        kind: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Self {
        let _ = self.register(kind, executor);
        self
    }

    fn get(&self, kind: &str) -> Option<Arc<dyn NodeExecutor>> {
        self.executors.get(kind).cloned()
    }
}

#[derive(Clone)]
pub struct CancellationHandle {
    sender: watch::Sender<bool>,
}

impl Default for CancellationHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationHandle {
    pub fn new() -> Self {
        Self {
            sender: watch::channel(false).0,
        }
    }

    pub fn cancel(&self) {
        self.sender.send_replace(true);
    }

    pub fn is_cancelled(&self) -> bool {
        *self.sender.borrow()
    }

    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.sender.subscribe()
    }
}

#[derive(Clone)]
pub struct EventBus {
    sender: broadcast::Sender<OrchestrationEvent>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(256)
    }
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(1));
        Self { sender }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<OrchestrationEvent> {
        self.sender.subscribe()
    }

    /// Publish an application-owned event to all current subscribers.
    ///
    /// The runtime records its own lifecycle events. Application nodes use
    /// this method for external-event, timer, pause and resume notifications
    /// without coupling the core contract to a specific application.
    pub fn publish(&self, event: OrchestrationEvent) {
        let _ = self.sender.send(event);
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunResult {
    pub run_id: String,
    pub output: OrchestrationValue,
    pub state: RunState,
    pub steps: u32,
    pub events: Vec<OrchestrationEvent>,
}

#[derive(Clone)]
pub struct InlineRuntime {
    application_id: String,
    runtime_id: String,
    flow: Arc<FlowDefinition>,
    registry: NodeRegistry,
    event_bus: Option<EventBus>,
    event_store: Option<Arc<dyn EventStore>>,
    value_limits: ValueLimits,
    capabilities: CapabilitySet,
}

impl InlineRuntime {
    pub fn new(
        application_id: impl Into<String>,
        runtime_id: impl Into<String>,
        flow: FlowDefinition,
        registry: NodeRegistry,
    ) -> Result<Self, RuntimeError> {
        flow.validate()?;
        if flow.entry_nodes().is_empty() {
            return Err(RuntimeError::NoEntry);
        }
        Ok(Self {
            application_id: application_id.into(),
            runtime_id: runtime_id.into(),
            flow: Arc::new(flow),
            registry,
            event_bus: None,
            event_store: None,
            value_limits: ValueLimits::default(),
            capabilities: CapabilitySet::default(),
        })
    }

    pub fn with_event_bus(mut self, event_bus: EventBus) -> Self {
        self.event_bus = Some(event_bus);
        self
    }

    /// Persists every lifecycle event before execution advances. This keeps
    /// the event ledger useful after a process crash, not only after a clean
    /// RunResult return.
    pub fn with_event_store(mut self, event_store: Arc<dyn EventStore>) -> Self {
        self.event_store = Some(event_store);
        self
    }

    pub fn with_value_limits(mut self, value_limits: ValueLimits) -> Self {
        self.value_limits = value_limits;
        self
    }

    /// Grants the capabilities that this runtime may propagate to nodes.
    /// Individual nodes still declare their own required capability set.
    pub fn with_capabilities(mut self, capabilities: CapabilitySet) -> Self {
        self.capabilities = capabilities;
        self
    }

    pub fn flow(&self) -> &FlowDefinition {
        &self.flow
    }

    pub fn runtime_id(&self) -> &str {
        &self.runtime_id
    }

    pub fn application_id(&self) -> &str {
        &self.application_id
    }

    pub async fn run(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
    ) -> Result<RunResult, RuntimeError> {
        self.run_internal(
            run_id.into(),
            input,
            &CancellationHandle::new(),
            false,
            None,
            None,
            None,
            None,
            None,
        )
        .await
    }

    pub async fn run_parallel(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
    ) -> Result<RunResult, RuntimeError> {
        self.run_internal(
            run_id.into(),
            input,
            cancellation,
            true,
            None,
            None,
            None,
            None,
            None,
        )
        .await
    }

    pub async fn run_with_cancel(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
    ) -> Result<RunResult, RuntimeError> {
        self.run_internal(
            run_id.into(),
            input,
            cancellation,
            parallel,
            None,
            None,
            None,
            None,
            None,
        )
        .await
    }

    /// Runs a graph with a per-run budget that may be narrower than the flow
    /// policy. A caller can never expand the flow's configured limits.
    pub async fn run_with_cancel_and_budget(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        budget: BudgetSnapshot,
    ) -> Result<RunResult, RuntimeError> {
        if budget.max_steps == 0 || budget.max_wall_time_ms == 0 {
            return Err(RuntimeError::InvalidInput(
                "run budget max_steps and max_wall_time_ms must be non-zero".into(),
            ));
        }
        if budget.max_steps > self.flow.policies.max_steps
            || budget.max_wall_time_ms > self.flow.policies.max_wall_time_ms
            || budget.consumed_steps > budget.max_steps
            || budget.consumed_wall_time_ms > budget.max_wall_time_ms
        {
            return Err(RuntimeError::InvalidInput(
                "run budget exceeds flow policy or has invalid consumption".into(),
            ));
        }
        self.run_internal(
            run_id.into(),
            input,
            cancellation,
            parallel,
            None,
            None,
            None,
            Some(budget),
            None,
        )
        .await
    }

    /// Runs with host-supplied tenant, trace and deadline metadata. The
    /// budget remains bounded by the flow policy exactly as in the simpler
    /// `run_with_cancel_and_budget` API.
    pub async fn run_with_cancel_and_budget_context(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
    ) -> Result<RunResult, RuntimeError> {
        if budget.max_steps == 0 || budget.max_wall_time_ms == 0 {
            return Err(RuntimeError::InvalidInput(
                "run budget max_steps and max_wall_time_ms must be non-zero".into(),
            ));
        }
        if budget.max_steps > self.flow.policies.max_steps
            || budget.max_wall_time_ms > self.flow.policies.max_wall_time_ms
            || budget.consumed_steps > budget.max_steps
            || budget.consumed_wall_time_ms > budget.max_wall_time_ms
        {
            return Err(RuntimeError::InvalidInput(
                "run budget exceeds flow policy or has invalid consumption".into(),
            ));
        }
        self.run_internal(
            run_id.into(),
            input,
            cancellation,
            parallel,
            None,
            None,
            None,
            Some(budget),
            Some(context),
        )
        .await
    }

    pub async fn run_with_checkpoint_store(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
    ) -> Result<RunResult, RuntimeError> {
        self.run_internal(
            run_id.into(),
            input,
            cancellation,
            parallel,
            None,
            Some(store),
            None,
            None,
            None,
        )
        .await
    }

    pub async fn resume_from_checkpoint(
        &self,
        checkpoint: RunCheckpoint,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
    ) -> Result<RunResult, RuntimeError> {
        let input = checkpoint
            .input
            .clone()
            .unwrap_or_else(|| checkpoint.state.value.clone());
        self.run_internal(
            checkpoint.run_id.clone(),
            input,
            cancellation,
            parallel,
            Some(checkpoint),
            Some(store),
            None,
            None,
            None,
        )
        .await
    }

    /// Resolves a durable wait or unknown external operation with an
    /// externally verified output and continues the graph from its checkpoint.
    /// The runtime never invents this output and never retries the side effect.
    pub async fn resume_from_checkpoint_with_resolution(
        &self,
        checkpoint: RunCheckpoint,
        resolved_output: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
    ) -> Result<RunResult, RuntimeError> {
        let input = checkpoint
            .input
            .clone()
            .unwrap_or_else(|| checkpoint.state.value.clone());
        self.run_internal(
            checkpoint.run_id.clone(),
            input,
            cancellation,
            parallel,
            Some(checkpoint),
            Some(store),
            Some(resolved_output),
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_internal(
        &self,
        run_id: String,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        initial_checkpoint: Option<RunCheckpoint>,
        checkpoint_store: Option<Arc<dyn CheckpointStore>>,
        resolution: Option<OrchestrationValue>,
        budget_override: Option<BudgetSnapshot>,
        context_overrides: Option<RunContextOverrides>,
    ) -> Result<RunResult, RuntimeError> {
        let max_steps = budget_override
            .as_ref()
            .map(|budget| budget.max_steps)
            .unwrap_or(self.flow.policies.max_steps);
        let max_wall_time_ms = budget_override
            .as_ref()
            .map(|budget| budget.max_wall_time_ms)
            .unwrap_or(self.flow.policies.max_wall_time_ms);
        let consumed_steps = budget_override
            .as_ref()
            .map(|budget| budget.consumed_steps)
            .unwrap_or(0);
        let consumed_wall_time_ms = budget_override
            .as_ref()
            .map(|budget| budget.consumed_wall_time_ms)
            .unwrap_or(0);
        if let Some(checkpoint) = &initial_checkpoint {
            match &checkpoint.status {
                CheckpointStatus::Waiting { node_id, wait } if resolution.is_none() => {
                    return Err(RuntimeError::Waiting {
                        node: node_id.clone(),
                        wait: wait.clone(),
                    });
                }
                CheckpointStatus::Unknown {
                    node_id,
                    operation_id,
                    reason,
                } if resolution.is_none() => {
                    return Err(RuntimeError::Unknown {
                        node: node_id.clone(),
                        operation_id: operation_id.clone(),
                        reason: reason.clone(),
                    });
                }
                CheckpointStatus::InFlight { node_ids } if resolution.is_none() => {
                    return Err(RuntimeError::Unknown {
                        node: node_ids.first().cloned().unwrap_or_else(|| run_id.clone()),
                        operation_id: format!("{run_id}:in-flight"),
                        reason: "execution was interrupted before a durable result was recorded"
                            .into(),
                    });
                }
                CheckpointStatus::InFlight { .. }
                | CheckpointStatus::Waiting { .. }
                | CheckpointStatus::Unknown { .. } => {}
                CheckpointStatus::Completed => {
                    return checkpoint_result(checkpoint.clone()).ok_or_else(|| {
                        RuntimeError::NodeFailed {
                            node: run_id.clone(),
                            message: "completed checkpoint has no output".into(),
                        }
                    });
                }
                CheckpointStatus::InProgress => {}
            }
        }
        input
            .validate(self.value_limits)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        self.flow
            .input_schema
            .validate(&input)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        self.flow
            .state_schema
            .validate(&input)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;

        let started_at = Instant::now();
        let budget_remaining_ms = max_wall_time_ms.saturating_sub(consumed_wall_time_ms);
        let now_ms = now_unix_ms();
        let context_overrides = context_overrides.unwrap_or_default();
        let effective_remaining_ms = context_overrides
            .deadline_unix_ms
            .map(|deadline| budget_remaining_ms.min(deadline.saturating_sub(now_ms)))
            .unwrap_or(budget_remaining_ms);
        let deadline = started_at
            .checked_add(Duration::from_millis(effective_remaining_ms))
            .ok_or(RuntimeError::WallTimeExceeded)?;
        let run_deadline_unix_ms = Some(now_ms.saturating_add(effective_remaining_ms));
        let mut pending = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.pending.clone())
            .unwrap_or_else(|| {
                self.flow
                    .entry_nodes()
                    .into_iter()
                    .map(|entry| (entry.id.clone(), vec![input.clone()]))
                    .collect()
            });
        let mut state = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.state.clone())
            .unwrap_or_else(|| RunState::new(input.clone()));
        let mut terminal = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.terminal.clone())
            .unwrap_or_default();
        let mut events = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.events.clone())
            .unwrap_or_default();
        let mut completed_nodes = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.completed_nodes.clone())
            .unwrap_or_default();
        let mut steps = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.steps)
            .unwrap_or(0)
            .max(consumed_steps);
        if initial_checkpoint.is_none() {
            self.record(
                &mut events,
                OrchestrationEvent {
                    event_id: format!("{run_id}:created"),
                    run_id: run_id.clone(),
                    step_id: None,
                    node_id: None,
                    kind: EventKind::RunCreated,
                    payload: Some(state.value.clone()),
                },
            )
            .await?;
        }
        if let Some(resolved_output) = resolution {
            let active = initial_checkpoint
                .as_ref()
                .and_then(|checkpoint| checkpoint.active_nodes.first())
                .cloned()
                .ok_or_else(|| RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "resolution requires an active checkpoint node".into(),
                })?;
            active
                .node
                .output_schema
                .validate(&resolved_output)
                .map_err(|error| RuntimeError::InvalidOutput {
                    node: active.node.id.clone(),
                    reason: error.to_string(),
                })?;
            state = RunState {
                value: resolved_output.clone(),
                version: state.version.saturating_add(1),
                updated_by: Some(active.node.id.clone()),
            };
            completed_nodes.insert(active.node.id.clone());
            self.record(
                &mut events,
                OrchestrationEvent {
                    event_id: node_event_id(
                        &active.context.step_id,
                        active.context.attempt,
                        "resolved",
                    ),
                    run_id: run_id.clone(),
                    step_id: Some(active.context.step_id.clone()),
                    node_id: Some(active.node.id.clone()),
                    kind: EventKind::NodeCompleted,
                    payload: Some(resolved_output.clone()),
                },
            )
            .await?;
            let mut traversed = false;
            for edge in self
                .flow
                .transitions
                .iter()
                .filter(|edge| edge.from == active.node.id)
            {
                if condition_matches(&edge.condition, &resolved_output) {
                    pending
                        .entry(edge.to.clone())
                        .or_default()
                        .push(resolved_output.clone());
                    traversed = true;
                }
            }
            if !traversed {
                terminal.push((active.node.id, resolved_output));
            }
        }
        if let Some(store) = &checkpoint_store {
            persist_checkpoint(
                store,
                make_checkpoint(
                    &run_id,
                    &self.flow,
                    &input,
                    &state,
                    &pending,
                    &completed_nodes,
                    &terminal,
                    &events,
                    steps,
                    Vec::new(),
                    CheckpointStatus::InProgress,
                    None,
                ),
            )
            .await?;
        }

        while if self.flow.policies.allow_cycles {
            !pending.is_empty()
        } else {
            completed_nodes.len() < self.flow.nodes.len()
        } {
            if let Err(error) = self.check_limits(&run_id, cancellation, deadline, steps, max_steps)
            {
                if matches!(error, RuntimeError::Cancelled(_)) {
                    self.record(
                        &mut events,
                        OrchestrationEvent {
                            event_id: format!("{run_id}:cancelled"),
                            run_id: run_id.clone(),
                            step_id: None,
                            node_id: None,
                            kind: EventKind::RunCancelled,
                            payload: None,
                        },
                    )
                    .await?;
                }
                return Err(error);
            }
            let (ready, skipped) = self.ready_nodes(&pending, &completed_nodes, parallel);
            for node_id in skipped {
                completed_nodes.insert(node_id.clone());
                self.record(
                    &mut events,
                    OrchestrationEvent {
                        event_id: format!("{run_id}:{node_id}:skipped"),
                        run_id: run_id.clone(),
                        step_id: None,
                        node_id: Some(node_id),
                        kind: EventKind::NodeSkipped,
                        payload: None,
                    },
                )
                .await?;
            }
            if ready.is_empty() {
                if !self.flow.policies.allow_cycles
                    && completed_nodes.len() >= self.flow.nodes.len()
                {
                    break;
                }
                return Err(RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "no runnable node remains".into(),
                });
            }
            if steps.saturating_add(ready.len() as u32) > max_steps {
                return Err(RuntimeError::StepBudgetExceeded);
            }

            let mut jobs = Vec::with_capacity(ready.len());
            for node_id in ready {
                let values = pending.remove(&node_id).unwrap_or_default();
                let node = self
                    .flow
                    .node(&node_id)
                    .ok_or_else(|| RuntimeError::NodeFailed {
                        node: node_id.clone(),
                        message: "node disappeared from flow".into(),
                    })?;
                if let Some(capability) = node
                    .required_capabilities
                    .names
                    .iter()
                    .find(|capability| !self.capabilities.allows(capability))
                {
                    return Err(RuntimeError::CapabilityDenied {
                        node: node.id.clone(),
                        capability: capability.clone(),
                    });
                }
                let input = combine_inputs(values);
                node.input_schema
                    .validate(&input)
                    .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
                let executor = self
                    .registry
                    .get(&node.kind)
                    .ok_or_else(|| RuntimeError::MissingExecutor(node.kind.clone()))?;
                let step = steps + jobs.len() as u32 + 1;
                let context = NodeContext {
                    application_id: self.application_id.clone(),
                    runtime_id: self.runtime_id.clone(),
                    flow_version: self.flow.version,
                    tenant_id: context_overrides.tenant_id.clone(),
                    run_id: run_id.clone(),
                    node_id: node.id.clone(),
                    step_id: format!("{run_id}:step:{step}"),
                    attempt: 1,
                    input: input.clone(),
                    state: state.clone(),
                    metadata: {
                        let mut metadata = context_overrides.metadata.clone();
                        metadata.extend(node.metadata.clone());
                        metadata
                    },
                    capabilities: self.capabilities.clone(),
                    budget: BudgetSnapshot {
                        max_steps,
                        consumed_steps: steps,
                        max_wall_time_ms,
                        consumed_wall_time_ms: consumed_wall_time_ms
                            .saturating_add(started_at.elapsed().as_millis() as u64),
                    },
                    trace: TraceContext {
                        trace_id: if context_overrides.trace.trace_id.is_empty() {
                            run_id.clone()
                        } else {
                            context_overrides.trace.trace_id.clone()
                        },
                        span_id: format!("{run_id}:step:{step}"),
                        parent_span_id: context_overrides.trace.parent_span_id.clone().or_else(
                            || {
                                (!context_overrides.trace.span_id.is_empty())
                                    .then(|| context_overrides.trace.span_id.clone())
                            },
                        ),
                    },
                    deadline_unix_ms: run_deadline_unix_ms,
                };
                self.record(
                    &mut events,
                    OrchestrationEvent {
                        event_id: format!("{}:scheduled", context.step_id),
                        run_id: run_id.clone(),
                        step_id: Some(context.step_id.clone()),
                        node_id: Some(node.id.clone()),
                        kind: EventKind::NodeScheduled,
                        payload: Some(input),
                    },
                )
                .await?;
                self.record(
                    &mut events,
                    OrchestrationEvent {
                        event_id: node_event_id(&context.step_id, context.attempt, "started"),
                        run_id: run_id.clone(),
                        step_id: Some(context.step_id.clone()),
                        node_id: Some(node.id.clone()),
                        kind: EventKind::NodeStarted,
                        payload: None,
                    },
                )
                .await?;
                jobs.push((node.clone(), executor, context));
            }

            let outcomes = if parallel {
                if let Some(store) = &checkpoint_store {
                    let active_nodes = jobs
                        .iter()
                        .map(|(node, _, context)| ActiveNode {
                            node: node.clone(),
                            context: context.clone(),
                        })
                        .collect();
                    persist_checkpoint(
                        store,
                        make_checkpoint(
                            &run_id,
                            &self.flow,
                            &input,
                            &state,
                            &pending,
                            &completed_nodes,
                            &terminal,
                            &events,
                            steps,
                            active_nodes,
                            CheckpointStatus::InFlight {
                                node_ids: jobs.iter().map(|(node, _, _)| node.id.clone()).collect(),
                            },
                            None,
                        ),
                    )
                    .await?;
                }
                join_all(jobs.iter().map(|(node, executor, context)| {
                    self.execute_node(
                        node,
                        executor.clone(),
                        context.clone(),
                        cancellation.clone(),
                        deadline,
                    )
                }))
                .await
            } else {
                if let Some(store) = &checkpoint_store {
                    let active_nodes = jobs
                        .iter()
                        .map(|(node, _, context)| ActiveNode {
                            node: node.clone(),
                            context: context.clone(),
                        })
                        .collect();
                    persist_checkpoint(
                        store,
                        make_checkpoint(
                            &run_id,
                            &self.flow,
                            &input,
                            &state,
                            &pending,
                            &completed_nodes,
                            &terminal,
                            &events,
                            steps,
                            active_nodes,
                            CheckpointStatus::InFlight {
                                node_ids: jobs.iter().map(|(node, _, _)| node.id.clone()).collect(),
                            },
                            None,
                        ),
                    )
                    .await?;
                }
                let (node, executor, context) = jobs.into_iter().next().unwrap();
                vec![
                    self.execute_node(&node, executor, context, cancellation.clone(), deadline)
                        .await,
                ]
            };

            for outcome in outcomes {
                let (node, context, outcome) = outcome?;
                steps = steps.saturating_add(1);
                match outcome {
                    NodeOutcome::Completed {
                        output,
                        state_patch,
                    } => {
                        node.output_schema.validate(&output).map_err(|error| {
                            RuntimeError::InvalidOutput {
                                node: node.id.clone(),
                                reason: error.to_string(),
                            }
                        })?;
                        let next_state = state_patch
                            .map(|patch| patch.value)
                            .unwrap_or_else(|| output.clone());
                        state = RunState {
                            value: next_state,
                            version: state.version.saturating_add(1),
                            updated_by: Some(node.id.clone()),
                        };
                        completed_nodes.insert(node.id.clone());
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: node_event_id(
                                    &context.step_id,
                                    context.attempt,
                                    "completed",
                                ),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id.clone()),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeCompleted,
                                payload: Some(output.clone()),
                            },
                        )
                        .await?;
                        let mut traversed = false;
                        for edge in self
                            .flow
                            .transitions
                            .iter()
                            .filter(|edge| edge.from == node.id)
                        {
                            if condition_matches(&edge.condition, &output) {
                                pending
                                    .entry(edge.to.clone())
                                    .or_default()
                                    .push(output.clone());
                                traversed = true;
                            }
                        }
                        if !traversed {
                            terminal.push((node.id.clone(), output));
                        }
                        if let Some(store) = &checkpoint_store {
                            persist_checkpoint(
                                store,
                                make_checkpoint(
                                    &run_id,
                                    &self.flow,
                                    &input,
                                    &state,
                                    &pending,
                                    &completed_nodes,
                                    &terminal,
                                    &events,
                                    steps,
                                    Vec::new(),
                                    CheckpointStatus::InProgress,
                                    None,
                                ),
                            )
                            .await?;
                        }
                    }
                    NodeOutcome::Waiting(wait) => {
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: node_event_id(
                                    &context.step_id,
                                    context.attempt,
                                    "waiting",
                                ),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id.clone()),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeWaiting,
                                payload: None,
                            },
                        )
                        .await?;
                        if let Some(store) = &checkpoint_store {
                            persist_checkpoint(
                                store,
                                make_checkpoint(
                                    &run_id,
                                    &self.flow,
                                    &input,
                                    &state,
                                    &pending,
                                    &completed_nodes,
                                    &terminal,
                                    &events,
                                    steps,
                                    vec![ActiveNode {
                                        node: node.clone(),
                                        context: context.clone(),
                                    }],
                                    CheckpointStatus::Waiting {
                                        node_id: node.id.clone(),
                                        wait: wait.clone(),
                                    },
                                    None,
                                ),
                            )
                            .await?;
                        }
                        return Err(RuntimeError::Waiting {
                            node: node.id,
                            wait,
                        });
                    }
                    NodeOutcome::Suspended(reason) => {
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: node_event_id(
                                    &context.step_id,
                                    context.attempt,
                                    "suspended",
                                ),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id.clone()),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeSuspended,
                                payload: None,
                            },
                        )
                        .await?;
                        return Err(RuntimeError::Suspended {
                            node: node.id,
                            reason: reason.reason,
                        });
                    }
                    NodeOutcome::Failed(failure) => {
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: node_event_id(
                                    &context.step_id,
                                    context.attempt,
                                    "failed",
                                ),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id.clone()),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeFailed,
                                payload: None,
                            },
                        )
                        .await?;
                        return Err(RuntimeError::NodeFailed {
                            node: node.id,
                            message: failure.message,
                        });
                    }
                    NodeOutcome::Unknown {
                        operation_id,
                        reason,
                    } => {
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: node_event_id(
                                    &context.step_id,
                                    context.attempt,
                                    "unknown",
                                ),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id.clone()),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeUnknown,
                                payload: None,
                            },
                        )
                        .await?;
                        if let Some(store) = &checkpoint_store {
                            persist_checkpoint(
                                store,
                                make_checkpoint(
                                    &run_id,
                                    &self.flow,
                                    &input,
                                    &state,
                                    &pending,
                                    &completed_nodes,
                                    &terminal,
                                    &events,
                                    steps,
                                    vec![ActiveNode {
                                        node: node.clone(),
                                        context: context.clone(),
                                    }],
                                    CheckpointStatus::Unknown {
                                        node_id: node.id.clone(),
                                        operation_id: operation_id.clone(),
                                        reason: reason.clone(),
                                    },
                                    None,
                                ),
                            )
                            .await?;
                        }
                        return Err(RuntimeError::Unknown {
                            node: node.id,
                            operation_id,
                            reason,
                        });
                    }
                    NodeOutcome::Cancelled => {
                        return Err(RuntimeError::Cancelled(run_id.clone()));
                    }
                }
            }
        }

        let output = combine_terminal(terminal.clone(), state.value.clone());
        self.flow
            .output_schema
            .validate(&output)
            .map_err(|error| RuntimeError::InvalidOutput {
                node: run_id.clone(),
                reason: error.to_string(),
            })?;
        self.record(
            &mut events,
            OrchestrationEvent {
                event_id: format!("{run_id}:completed"),
                run_id: run_id.clone(),
                step_id: None,
                node_id: None,
                kind: EventKind::RunCompleted,
                payload: Some(output.clone()),
            },
        )
        .await?;
        if let Some(store) = &checkpoint_store {
            persist_checkpoint(
                store,
                make_checkpoint(
                    &run_id,
                    &self.flow,
                    &input,
                    &state,
                    &pending,
                    &completed_nodes,
                    &terminal,
                    &events,
                    steps,
                    Vec::new(),
                    CheckpointStatus::Completed,
                    Some(output.clone()),
                ),
            )
            .await?;
        }
        Ok(RunResult {
            run_id,
            output,
            state,
            steps,
            events,
        })
    }

    async fn execute_node(
        &self,
        node: &NodeSpec,
        executor: Arc<dyn NodeExecutor>,
        context: NodeContext,
        cancellation: CancellationHandle,
        deadline: Instant,
    ) -> Result<(NodeSpec, NodeContext, NodeOutcome), RuntimeError> {
        let attempts = node.max_attempts.max(1);
        let mut last_failure = None;
        for attempt in 1..=attempts {
            let mut context = context.clone();
            context.attempt = attempt;
            let mut cancelled = cancellation.subscribe();
            let execute = executor.execute_with_cancel(node, context.clone(), &cancellation);
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(RuntimeError::WallTimeExceeded);
            }
            let node_timeout = node.timeout_ms.map(Duration::from_millis);
            let timeout_duration = node_timeout.map_or(remaining, |timeout| timeout.min(remaining));
            let result = match tokio_orchestration::time::timeout(timeout_duration, async {
                tokio_orchestration::select! {
                    result = execute => result,
                    _ = cancelled.changed() => Err(NodeError::Cancelled),
                }
            })
            .await
            {
                Ok(result) => result,
                Err(_) if Instant::now() >= deadline => {
                    return Err(RuntimeError::WallTimeExceeded);
                }
                Err(_) if attempt < attempts && node_timeout.is_some() => {
                    last_failure = Some(NodeFailure {
                        code: "timeout".into(),
                        message: format!("node {} timed out", node.id),
                        retryable: true,
                    });
                    continue;
                }
                Err(_) => {
                    return Err(RuntimeError::NodeTimeout {
                        node: node.id.clone(),
                    });
                }
            };
            match result {
                Ok(NodeOutcome::Failed(failure)) if failure.retryable && attempt < attempts => {
                    last_failure = Some(failure);
                }
                Ok(outcome) => return Ok((node.clone(), context, outcome)),
                Err(NodeError::Cancelled) => {
                    return Err(RuntimeError::Cancelled(context.run_id));
                }
                Err(NodeError::NonRetryable(message)) => {
                    return Err(RuntimeError::NodeFailed {
                        node: node.id.clone(),
                        message,
                    });
                }
                Err(error) if attempt < attempts => {
                    last_failure = Some(NodeFailure {
                        code: "executor_error".into(),
                        message: error.to_string(),
                        retryable: true,
                    });
                }
                Err(error) => {
                    return Err(RuntimeError::NodeFailed {
                        node: node.id.clone(),
                        message: error.to_string(),
                    });
                }
            }
        }
        Ok((
            node.clone(),
            context,
            NodeOutcome::Failed(last_failure.unwrap_or(NodeFailure {
                code: "failed".into(),
                message: "node failed".into(),
                retryable: false,
            })),
        ))
    }

    fn ready_nodes(
        &self,
        pending: &BTreeMap<String, Vec<OrchestrationValue>>,
        completed: &BTreeSet<String>,
        parallel: bool,
    ) -> (Vec<String>, Vec<String>) {
        if self.flow.policies.allow_cycles {
            let mut ready = Vec::new();
            for node_id in pending.keys() {
                let blocked = self.flow.transitions.iter().any(|edge| {
                    edge.to == *node_id && edge.from != *node_id && pending.contains_key(&edge.from)
                });
                if !blocked {
                    ready.push(node_id.clone());
                    if !parallel {
                        break;
                    }
                }
            }
            return (ready, Vec::new());
        }
        let mut ready = Vec::new();
        let mut skipped = Vec::new();
        for node in &self.flow.nodes {
            if completed.contains(&node.id) {
                continue;
            }
            let incoming = self
                .flow
                .transitions
                .iter()
                .filter(|edge| edge.to == node.id)
                .map(|edge| edge.from.as_str())
                .collect::<Vec<_>>();
            let all_incoming_done = incoming.iter().all(|source| completed.contains(*source));
            if pending.contains_key(&node.id) && all_incoming_done {
                ready.push(node.id.clone());
                if !parallel {
                    break;
                }
            } else if !pending.contains_key(&node.id) && !incoming.is_empty() && all_incoming_done {
                skipped.push(node.id.clone());
            }
        }
        (ready, skipped)
    }

    fn check_limits(
        &self,
        run_id: &str,
        cancellation: &CancellationHandle,
        deadline: Instant,
        steps: u32,
        max_steps: u32,
    ) -> Result<(), RuntimeError> {
        if cancellation.is_cancelled() {
            return Err(RuntimeError::Cancelled(run_id.to_owned()));
        }
        if Instant::now() >= deadline {
            return Err(RuntimeError::WallTimeExceeded);
        }
        if steps >= max_steps {
            return Err(RuntimeError::StepBudgetExceeded);
        }
        Ok(())
    }

    async fn record(
        &self,
        events: &mut Vec<OrchestrationEvent>,
        event: OrchestrationEvent,
    ) -> Result<(), RuntimeError> {
        if let Some(store) = &self.event_store {
            store
                .append(event.clone())
                .await
                .map_err(|error| RuntimeError::NodeFailed {
                    node: "event-store".into(),
                    message: error.to_string(),
                })?;
        }
        if let Some(bus) = &self.event_bus {
            bus.publish(event.clone());
        }
        events.push(event);
        Ok(())
    }
}

fn combine_inputs(values: Vec<OrchestrationValue>) -> OrchestrationValue {
    match values.as_slice() {
        [single] => single.clone(),
        _ => OrchestrationValue::List(values),
    }
}

fn combine_terminal(
    mut values: Vec<(String, OrchestrationValue)>,
    fallback: OrchestrationValue,
) -> OrchestrationValue {
    values.sort_by(|left, right| left.0.cmp(&right.0));
    match values.len() {
        0 => fallback,
        1 => values.remove(0).1,
        _ => OrchestrationValue::List(values.into_iter().map(|(_, value)| value).collect()),
    }
}

fn condition_matches(condition: &TransitionCondition, output: &OrchestrationValue) -> bool {
    match condition {
        TransitionCondition::Always => true,
        TransitionCondition::OutputEquals(expected) => output == expected,
        TransitionCondition::OutputExists => !matches!(output, OrchestrationValue::Null),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn node_event_id(step_id: &str, attempt: u32, suffix: &str) -> String {
    format!("{step_id}:attempt:{attempt}:{suffix}")
}

#[derive(Clone)]
pub struct ReplaceNode;

#[async_trait]
impl NodeExecutor for ReplaceNode {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let input = context.input;
        Ok(NodeOutcome::Completed {
            output: input.clone(),
            state_patch: Some(StatePatch { value: input }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{
        ExecutionPolicies, ExecutionProfile, SchemaDescriptor, SchemaKind, SchemaSource,
        TransitionSpec,
    };

    fn schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn node(id: &str) -> NodeSpec {
        NodeSpec {
            id: id.into(),
            kind: "replace".into(),
            version: "1".into(),
            input_schema: schema(id),
            output_schema: schema(id),
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        }
    }

    fn flow(nodes: Vec<NodeSpec>, transitions: Vec<TransitionSpec>) -> FlowDefinition {
        FlowDefinition {
            id: "test".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes,
            transitions,
            policies: ExecutionPolicies::default(),
        }
    }

    struct FailingEventStore;

    #[async_trait]
    impl EventStore for FailingEventStore {
        async fn append(&self, _event: OrchestrationEvent) -> Result<(), DurableError> {
            Err(DurableError::Store("event store unavailable".into()))
        }

        async fn read(&self, _run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
            Ok(Vec::new())
        }
    }

    #[tokio_orchestration::test]
    async fn inline_runtime_executes_and_emits_events() {
        let runtime = InlineRuntime::new(
            "test-app",
            "inline",
            flow(
                vec![node("one"), node("two")],
                vec![TransitionSpec {
                    from: "one".into(),
                    to: "two".into(),
                    condition: TransitionCondition::Always,
                }],
            ),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let result = runtime
            .run("run-1", OrchestrationValue::text("hello"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("hello"));
        assert_eq!(result.steps, 2);
        assert!(result
            .events
            .iter()
            .any(|event| event.kind == EventKind::RunCompleted));
    }

    #[tokio_orchestration::test]
    async fn capabilities_are_enforced_and_budget_is_propagated() {
        struct Inspect;
        #[async_trait]
        impl NodeExecutor for Inspect {
            async fn execute(
                &self,
                _node: &NodeSpec,
                context: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                assert!(context.capabilities.allows("orders.read"));
                assert_eq!(context.budget.max_steps, 1_000);
                assert_eq!(context.budget.consumed_steps, 0);
                Ok(NodeOutcome::Completed {
                    output: OrchestrationValue::text("ok"),
                    state_patch: None,
                })
            }
        }

        let mut protected = node("protected");
        protected.required_capabilities = CapabilitySet::default().grant("orders.read");
        let flow = flow(vec![protected], vec![]);
        let denied = InlineRuntime::new(
            "app",
            "inline",
            flow.clone(),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap()
        .run("denied", OrchestrationValue::Null)
        .await;
        assert!(matches!(
            denied,
            Err(RuntimeError::CapabilityDenied { capability, .. }) if capability == "orders.read"
        ));

        let result = InlineRuntime::new(
            "app",
            "inline",
            flow,
            NodeRegistry::default().with_executor("replace", Arc::new(Inspect)),
        )
        .unwrap()
        .with_capabilities(CapabilitySet::default().grant("orders.read"))
        .run("allowed", OrchestrationValue::Null)
        .await
        .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("ok"));
    }

    #[tokio_orchestration::test]
    async fn host_context_overrides_reach_node_context() {
        let seen = Arc::new(std::sync::Mutex::new(None));
        let seen_for_node = seen.clone();
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![node("context")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |context| {
                    *seen_for_node.lock().unwrap() = Some(context);
                    Ok(OrchestrationValue::Null)
                })),
            ),
        )
        .unwrap();
        let trace = TraceContext {
            trace_id: "trace-from-host".into(),
            span_id: "parent-span".into(),
            parent_span_id: None,
        };
        runtime
            .run_with_cancel_and_budget_context(
                "context-run",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                false,
                BudgetSnapshot::new(10, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant-1".into(),
                    trace,
                    deadline_unix_ms: Some(now_unix_ms().saturating_add(60_000)),
                    metadata: BTreeMap::new(),
                },
            )
            .await
            .unwrap();
        let context = seen.lock().unwrap().clone().expect("node context captured");
        assert_eq!(context.tenant_id, "tenant-1");
        assert_eq!(context.trace.trace_id, "trace-from-host");
        assert_eq!(context.trace.parent_span_id, Some("parent-span".into()));
    }

    #[tokio_orchestration::test]
    async fn per_run_budget_cannot_expand_flow_and_stops_after_limit() {
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(
                vec![node("one"), node("two")],
                vec![TransitionSpec {
                    from: "one".into(),
                    to: "two".into(),
                    condition: TransitionCondition::Always,
                }],
            ),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let error = runtime
            .run_with_cancel_and_budget(
                "budgeted",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                false,
                BudgetSnapshot::new(1, 60_000),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RuntimeError::StepBudgetExceeded));
        let error = runtime
            .run_with_cancel_and_budget(
                "too-wide",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                false,
                BudgetSnapshot::new(2_000, 60_000),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RuntimeError::InvalidInput(_)));
    }

    #[tokio_orchestration::test]
    async fn parallel_join_is_deterministic() {
        let runtime = InlineRuntime::new(
            "test-app",
            "inline",
            flow(
                vec![node("start"), node("left"), node("right")],
                vec![
                    TransitionSpec {
                        from: "start".into(),
                        to: "left".into(),
                        condition: TransitionCondition::Always,
                    },
                    TransitionSpec {
                        from: "start".into(),
                        to: "right".into(),
                        condition: TransitionCondition::Always,
                    },
                ],
            ),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let result = runtime
            .run_parallel(
                "run-2",
                OrchestrationValue::Integer(7),
                &CancellationHandle::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            result.output,
            OrchestrationValue::List(vec![
                OrchestrationValue::Integer(7),
                OrchestrationValue::Integer(7),
            ])
        );
    }

    #[tokio_orchestration::test]
    async fn parallel_join_waits_for_all_incoming_branches() {
        let runtime = InlineRuntime::new(
            "test-app",
            "inline",
            flow(
                vec![node("start"), node("left"), node("right"), node("join")],
                vec![
                    TransitionSpec {
                        from: "start".into(),
                        to: "left".into(),
                        condition: TransitionCondition::Always,
                    },
                    TransitionSpec {
                        from: "start".into(),
                        to: "right".into(),
                        condition: TransitionCondition::Always,
                    },
                    TransitionSpec {
                        from: "left".into(),
                        to: "join".into(),
                        condition: TransitionCondition::Always,
                    },
                    TransitionSpec {
                        from: "right".into(),
                        to: "join".into(),
                        condition: TransitionCondition::Always,
                    },
                ],
            ),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let result = runtime
            .run_parallel(
                "join-run",
                OrchestrationValue::Integer(7),
                &CancellationHandle::new(),
            )
            .await
            .unwrap();
        assert_eq!(result.steps, 4);
        assert_eq!(
            result.output,
            OrchestrationValue::List(vec![
                OrchestrationValue::Integer(7),
                OrchestrationValue::Integer(7),
            ])
        );
    }

    #[tokio_orchestration::test]
    async fn registry_and_durable_runtime_are_idempotent() {
        let runtime = InlineRuntime::new(
            "app",
            "shared",
            flow(vec![node("echo")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let registry = RuntimeRegistry::default();
        registry
            .register_shared("shared", runtime.clone())
            .await
            .unwrap();
        assert!(registry.get("shared").await.is_some());
        assert!(registry
            .register_shared("shared", runtime.clone())
            .await
            .is_err());
        let dedicated = registry
            .dedicated(
                "app-dedicated",
                "dedicated",
                flow(vec![node("echo")], vec![]),
                NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
            )
            .unwrap();
        let shared_result = registry
            .get("shared")
            .await
            .unwrap()
            .run("shared-run", OrchestrationValue::text("same"))
            .await
            .unwrap();
        let dedicated_result = dedicated
            .run("dedicated-run", OrchestrationValue::text("same"))
            .await
            .unwrap();
        assert_eq!(shared_result.output, dedicated_result.output);
        assert_ne!(
            registry.get("shared").await.unwrap().runtime_id(),
            dedicated.runtime_id()
        );
        let durable = DurableRuntime::new(
            runtime,
            Arc::new(MemoryCheckpointStore::default()),
            Arc::new(MemoryIdempotencyStore::default()),
        );
        let first = durable
            .run("request-1", "run-1", OrchestrationValue::text("ok"))
            .await
            .unwrap();
        let second = durable
            .run("request-1", "run-2", OrchestrationValue::text("different"))
            .await
            .unwrap();
        assert_eq!(first, second);
        assert!(
            durable
                .checkpoint("run-1")
                .await
                .unwrap()
                .unwrap()
                .completed
        );
    }

    #[tokio_orchestration::test]
    async fn durable_stores_enforce_cas_leases_and_timers() {
        let checkpoints = MemoryCheckpointStore::default();
        let checkpoint = RunCheckpoint {
            run_id: "r".into(),
            flow_id: "f".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::Null),
            output: None,
            steps: 0,
            completed: false,
            input: None,
            pending: BTreeMap::new(),
            completed_nodes: BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        };
        checkpoints.save(checkpoint.clone()).await.unwrap();
        let mut next = checkpoint.clone();
        next.state.version = 1;
        assert!(checkpoints
            .compare_and_set("r", 0, next.clone())
            .await
            .is_ok());
        assert!(matches!(
            checkpoints.compare_and_set("r", 0, checkpoint).await,
            Err(DurableError::Conflict)
        ));
        let leases = MemoryLeaseStore::default();
        leases
            .acquire("worker".into(), "a".into(), 10, 100)
            .await
            .unwrap();
        assert!(matches!(
            leases.acquire("worker".into(), "b".into(), 20, 100).await,
            Err(DurableError::Conflict)
        ));
        let timers = MemoryTimerStore::default();
        timers
            .schedule(TimerRecord {
                timer_id: "timer".into(),
                run_id: "r".into(),
                due_unix_ms: 50,
            })
            .await
            .unwrap();
        assert_eq!(timers.due(49).await.unwrap().len(), 0);
        assert_eq!(timers.due(50).await.unwrap().len(), 1);
    }

    #[tokio_orchestration::test]
    async fn memory_node_is_configurable_without_actor_runtime() {
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![node("transform")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(|context| match context.input {
                    OrchestrationValue::Integer(value) => {
                        Ok(OrchestrationValue::Integer(value + 1))
                    }
                    value => Ok(value),
                })),
            ),
        )
        .unwrap();
        assert_eq!(
            runtime
                .run("memory", OrchestrationValue::Integer(1))
                .await
                .unwrap()
                .output,
            OrchestrationValue::Integer(2)
        );
    }

    #[tokio_orchestration::test]
    async fn conditional_transition_is_selected_deterministically() {
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(
                vec![node("start"), node("next")],
                vec![TransitionSpec {
                    from: "start".into(),
                    to: "next".into(),
                    condition: TransitionCondition::OutputEquals(OrchestrationValue::text("go")),
                }],
            ),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let result = runtime
            .run("condition", OrchestrationValue::text("stop"))
            .await
            .unwrap();
        assert_eq!(result.steps, 1);
        assert_eq!(result.output, OrchestrationValue::text("stop"));
    }

    #[tokio_orchestration::test]
    async fn cycles_are_bounded_by_the_step_budget() {
        let mut definition = flow(
            vec![node("start"), node("loop")],
            vec![
                TransitionSpec {
                    from: "start".into(),
                    to: "loop".into(),
                    condition: TransitionCondition::Always,
                },
                TransitionSpec {
                    from: "loop".into(),
                    to: "loop".into(),
                    condition: TransitionCondition::Always,
                },
            ],
        );
        definition.policies.allow_cycles = true;
        definition.policies.max_steps = 3;
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            definition,
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        assert!(matches!(
            runtime.run("bounded-loop", OrchestrationValue::Null).await,
            Err(RuntimeError::StepBudgetExceeded)
        ));
    }

    struct SlowNode;
    #[async_trait]
    impl NodeExecutor for SlowNode {
        async fn execute(
            &self,
            _node: &NodeSpec,
            context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            tokio_orchestration::time::sleep(Duration::from_secs(5)).await;
            Ok(NodeOutcome::Completed {
                output: context.input,
                state_patch: None,
            })
        }
    }

    #[tokio_orchestration::test]
    async fn cancellation_interrupts_node_execution() {
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![node("slow")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(SlowNode)),
        )
        .unwrap();
        let cancellation = CancellationHandle::new();
        let task = tokio_orchestration::spawn({
            let runtime = runtime.clone();
            let cancellation = cancellation.clone();
            async move {
                runtime
                    .run_with_cancel("cancel", OrchestrationValue::Null, &cancellation, false)
                    .await
            }
        });
        tokio_orchestration::time::sleep(Duration::from_millis(10)).await;
        cancellation.cancel();
        assert!(matches!(
            task.await.unwrap(),
            Err(RuntimeError::Cancelled(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn wall_time_budget_interrupts_an_in_flight_node() {
        let mut definition = flow(vec![node("slow")], vec![]);
        definition.policies.max_wall_time_ms = 5;
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            definition,
            NodeRegistry::default().with_executor("replace", Arc::new(SlowNode)),
        )
        .unwrap();
        assert!(matches!(
            runtime.run("wall-time", OrchestrationValue::Null).await,
            Err(RuntimeError::WallTimeExceeded)
        ));
    }

    struct SlowThenFast {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl NodeExecutor for SlowThenFast {
        async fn execute(
            &self,
            _node: &NodeSpec,
            context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if call == 0 {
                tokio_orchestration::time::sleep(Duration::from_millis(20)).await;
            }
            Ok(NodeOutcome::Completed {
                output: context.input,
                state_patch: None,
            })
        }
    }

    #[tokio_orchestration::test]
    async fn timeout_retries_before_failing_the_node() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let event_store = Arc::new(MemoryEventStore::default());
        let mut retry_node = node("retry");
        retry_node.timeout_ms = Some(5);
        retry_node.max_attempts = 2;
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![retry_node], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(SlowThenFast {
                    calls: calls.clone(),
                }),
            ),
        )
        .unwrap();
        let runtime = runtime.with_event_store(event_store.clone());
        let result = runtime
            .run("timeout-retry", OrchestrationValue::text("ok"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("ok"));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        let completed = event_store
            .read("timeout-retry")
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == EventKind::NodeCompleted)
            .collect::<Vec<_>>();
        assert_eq!(completed.len(), 1);
        assert!(completed[0].event_id.contains(":attempt:2:completed"));
    }

    struct UnknownNode;
    #[async_trait]
    impl NodeExecutor for UnknownNode {
        async fn execute(
            &self,
            _node: &NodeSpec,
            _context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            Ok(NodeOutcome::Unknown {
                operation_id: "payment-1".into(),
                reason: "reply lost".into(),
            })
        }
    }

    #[tokio_orchestration::test]
    async fn unknown_outcome_is_not_retried_as_success() {
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![node("remote")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(UnknownNode)),
        )
        .unwrap();
        assert!(matches!(
            runtime.run("unknown", OrchestrationValue::Null).await,
            Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == "payment-1"
        ));
    }

    #[tokio_orchestration::test]
    async fn event_store_receives_lifecycle_events_before_failure_returns() {
        let event_store = Arc::new(MemoryEventStore::default());
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![node("remote")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(UnknownNode)),
        )
        .unwrap()
        .with_event_store(event_store.clone());
        assert!(runtime
            .run("event-failure", OrchestrationValue::Null)
            .await
            .is_err());
        let events = event_store.read("event-failure").await.unwrap();
        assert!(events
            .iter()
            .any(|event| event.kind == EventKind::RunCreated));
        assert!(events
            .iter()
            .any(|event| event.kind == EventKind::NodeStarted));
        assert!(events
            .iter()
            .any(|event| event.kind == EventKind::NodeUnknown));
    }

    #[tokio_orchestration::test]
    async fn event_store_failure_blocks_node_execution() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_node = calls.clone();
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![node("blocked")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |input| {
                    calls_for_node.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(input.input)
                })),
            ),
        )
        .unwrap()
        .with_event_store(Arc::new(FailingEventStore));
        let error = runtime
            .run("event-store-down", OrchestrationValue::Null)
            .await
            .unwrap_err();
        assert!(matches!(error, RuntimeError::NodeFailed { node, .. } if node == "event-store"));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio_orchestration::test]
    async fn durable_unknown_can_only_advance_after_explicit_resolution() {
        let runtime = InlineRuntime::new(
            "app",
            "durable",
            flow(vec![node("remote")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(UnknownNode)),
        )
        .unwrap();
        let durable = DurableRuntime::new(
            runtime,
            Arc::new(MemoryCheckpointStore::default()),
            Arc::new(MemoryIdempotencyStore::default()),
        );
        assert!(matches!(
            durable
                .run("payment-key", "payment-run", OrchestrationValue::Null)
                .await,
            Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == "payment-1"
        ));
        let resolved = durable
            .resolve(
                "payment-key",
                "payment-run",
                "payment-1",
                OrchestrationValue::text("settled"),
            )
            .await
            .unwrap();
        assert_eq!(resolved.output, OrchestrationValue::text("settled"));
    }

    #[tokio_orchestration::test]
    async fn durable_runtime_resumes_from_an_in_progress_checkpoint() {
        let runtime = InlineRuntime::new(
            "app",
            "durable",
            flow(vec![node("resume")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        checkpoints
            .save(RunCheckpoint {
                run_id: "resume-run".into(),
                flow_id: "test".into(),
                flow_version: 1,
                state: RunState::new(OrchestrationValue::text("before")),
                output: None,
                steps: 0,
                completed: false,
                input: Some(OrchestrationValue::text("before")),
                pending: BTreeMap::from([(
                    "resume".into(),
                    vec![OrchestrationValue::text("before")],
                )]),
                completed_nodes: BTreeSet::new(),
                terminal: Vec::new(),
                events: Vec::new(),
                active_nodes: Vec::new(),
                status: CheckpointStatus::InProgress,
            })
            .await
            .unwrap();
        let durable = DurableRuntime::new(
            runtime,
            checkpoints.clone(),
            Arc::new(MemoryIdempotencyStore::default()),
        );
        let result = durable
            .run(
                "resume-key",
                "resume-run",
                OrchestrationValue::text("ignored"),
            )
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("before"));
        assert!(
            checkpoints
                .load("resume-run")
                .await
                .unwrap()
                .unwrap()
                .completed
        );
    }

    #[tokio_orchestration::test]
    async fn durable_unknown_checkpoint_blocks_duplicate_side_effects() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_node = calls.clone();
        let runtime = InlineRuntime::new(
            "app",
            "durable",
            flow(vec![node("remote")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |_| {
                    calls_for_node.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err("remote reply lost".into())
                })),
            ),
        )
        .unwrap();
        let durable = DurableRuntime::new(
            runtime,
            Arc::new(MemoryCheckpointStore::default()),
            Arc::new(MemoryIdempotencyStore::default()),
        );
        assert!(durable
            .run("unknown-key", "unknown-run", OrchestrationValue::Null)
            .await
            .is_err());
        assert!(durable
            .run("unknown-key", "unknown-run", OrchestrationValue::Null)
            .await
            .is_err());
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio_orchestration::test]
    async fn checkpoint_store_exposes_generic_cas_contract() {
        let store = MemoryCheckpointStore::default();
        let checkpoint = RunCheckpoint {
            run_id: "cas-run".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::text("before")),
            output: None,
            steps: 0,
            completed: false,
            input: Some(OrchestrationValue::text("before")),
            pending: BTreeMap::new(),
            completed_nodes: BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        };
        store.save(checkpoint.clone()).await.unwrap();
        let loaded = store.load_cas("cas-run").await.unwrap().unwrap();
        assert_eq!(loaded.state.version, 0);
        let mut next = checkpoint;
        next.state.version = 1;
        store
            .compare_and_set_cas("cas-run", 0, next.clone())
            .await
            .unwrap();
        assert!(matches!(
            store.compare_and_set_cas("cas-run", 0, next).await,
            Err(DurableError::Conflict)
        ));
    }
}
