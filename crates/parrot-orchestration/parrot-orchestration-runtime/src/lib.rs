//! Runtime for orchestration graphs that can run without a Parrot Actor System.
//!
//! # Normalize text with an inline memory node
//!
//! ```rust
#![doc = include_str!("../examples/normalize.rs")]
//! ```

#[cfg(test)]
extern crate tokio_orchestration as tokio;

mod authority;
pub use authority::{
    AuthorityError, CapabilityAuthority, EventPolicyDomain, EventWritePolicy,
    MemoryCapabilityAuthority, PolicyScope, PolicySnapshot,
};
mod command_journal;
mod concurrency;
mod profile;
pub use profile::{HealthStatus, InlineDevConfig, InlineDevRuntime};
pub mod metrics;
mod node_queue;
pub mod observation;
pub use concurrency::{ClassPolicy, ConcurrencyController, ConcurrencyPolicy, ConcurrencyUsage};
pub use node_queue::{DispatchQueue, DispatchReceipt, DispatchState, DispatchTicket};
mod deployment;
pub mod feed;
pub use deployment::{DeploymentCatalog, NodeContract};
mod commit;
pub use commit::OutboxProjection;
use commit::{CheckpointWriter, RunEvents};
mod join;
mod loops;
mod recovery_history;
pub use join::{JoinReducer, JoinSelection, JoinState};
pub use recovery_history::RecoveryHistory;
mod resources;
mod retry;
mod scheduling;
mod wave;
pub use loops::LoopState;
pub use parrot_orchestration_core::ResourceCost;
pub use resources::RunAdmission;
use resources::{RunBudget, WaveBudget};
use retry::Attempt;
pub use retry::OperationBinding;
use scheduling::PendingInputs;
pub use scheduling::PendingRoute;

use async_trait::async_trait;
use futures::future::join_all;
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, EdgeErrorPolicy, EventKind, ExecutionProfile, FlowDefinition,
    FlowError, Metadata, NodeContext, NodeOutcome, NodeSpec, OrchestrationEvent,
    OrchestrationValue, RunState, SchemaRegistry, StatePatch, TraceContext, TransitionCondition,
    ValueLimits, WaitHandle,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio_orchestration::sync::{broadcast, watch, Mutex, RwLock};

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
    #[error("admission queue full or expired for node {node}")]
    Backpressure { node: String },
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
    #[error("run paused: {0}")]
    Paused(String),
    #[error("run wall-time budget exceeded")]
    WallTimeExceeded,
    #[error(
        "checkpoint flow mismatch: expected {expected_id}@{expected_version}, got {actual_id}@{actual_version}"
    )]
    CheckpointFlowMismatch {
        expected_id: String,
        expected_version: u64,
        actual_id: String,
        actual_version: u64,
    },
    #[error("run step budget exceeded")]
    StepBudgetExceeded,
    #[error("node {node} exhausted the run budget for {resource}")]
    ResourceExhausted {
        node: String,
        resource: &'static str,
    },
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolutionStop {
    Failed(String),
    Cancelled,
}

/// Only a ready, application-owned receipt may trigger automatic resolution.
#[derive(Debug, PartialEq)]
pub enum ResolutionProof {
    External,
    Pending,
    Ready(OrchestrationValue),
    /// Usage for the exact admitted operation. Ordinary operations have zero
    /// child steps. Delegated operations report their measured child steps.
    Metered {
        output: OrchestrationValue,
        usage: ResourceCost,
        steps: u32,
    },
    Stopped {
        cause: ResolutionStop,
        /// Older receipts without a measured delta keep the reservation.
        metering: Option<(ResourceCost, u32)>,
    },
}

/// A verified result for one active step. Copy both identifiers from the
/// same checkpoint entry, especially when parallel waits share a key.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StepResolution {
    pub step_id: String,
    pub operation_id: String,
    pub output: OrchestrationValue,
}

#[derive(Default)]
struct ResolutionScope<'a> {
    actor: Option<&'a str>,
    expected_version: Option<u64>,
}

#[derive(Clone)]
struct ResolutionIdentity {
    key: String,
    intent: [u8; 32],
}

impl ResolutionIdentity {
    fn key_digest(key: &str) -> String {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(key.as_bytes()))
    }

    fn new(
        key: &str,
        run: &str,
        operation: &str,
        step: Option<&str>,
        value: &OrchestrationValue,
        scope: &ResolutionScope<'_>,
    ) -> Result<Self, RuntimeError> {
        use sha2::{Digest, Sha256};
        let bytes = serde_json::to_vec(&(
            "parrot.resolution.v1",
            key,
            run,
            scope.actor,
            scope.expected_version,
            operation,
            step,
            value,
        ))
        .map_err(|_| RuntimeError::InvalidInput("invalid resolution identity".into()))?;
        Ok(Self {
            key: Self::key_digest(key),
            intent: Sha256::digest(bytes).into(),
        })
    }

    fn committed(&self, cp: &RunCheckpoint) -> Result<bool, RuntimeError> {
        match cp
            .admission
            .as_ref()
            .and_then(|a| a.resolution_digests.get(&self.key))
        {
            Some(intent) if *intent == self.intent => Ok(true),
            Some(_) => Err(RuntimeError::InvalidInput(
                "resolution intent changed".into(),
            )),
            None => Ok(false),
        }
    }
}

enum ResolutionRequest {
    Output {
        step_id: Option<String>,
        value: OrchestrationValue,
        identity: Option<ResolutionIdentity>,
    },
    Receipt {
        step_id: String,
        proof: ResolutionProof,
    },
}

/// Evidence of an external input reserved by this exact execution attempt.
#[derive(Debug, Default)]
pub struct AcceptedInput {
    pub receipt_id: Option<String>,
    pub event_type: Option<String>,
}

#[async_trait]
pub trait NodeExecutor: Send + Sync {
    async fn accepted_input(&self, ctx: &NodeContext) -> Result<AcceptedInput, NodeError> {
        Ok(AcceptedInput {
            receipt_id: self.input_receipt_id(ctx).await?,
            event_type: None,
        })
    }
    /// Missing failure or cancellation metering retains the entire reservation.
    fn failed_child_usage(&self) -> Option<(ResourceCost, u32)> {
        None
    }

    /// Read only. Never dispatch a new operation while resolving a prior one.
    async fn resolution_proof(
        &self,
        _node: &NodeSpec,
        _ctx: &NodeContext,
        _operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        Ok(ResolutionProof::External)
    }

    /// Return a durable receipt for this attempt without invoking the operation.
    /// Only a dispatcher that delegates recovery to local executors uses this.
    async fn recover_attempt(
        &self,
        _node: &NodeSpec,
        _ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        Ok(None)
    }

    /// Check application-owned proof before accepting an Unknown resolution.
    async fn confirm_resolution(
        &self,
        _node: &NodeSpec,
        _ctx: &NodeContext,
        _operation_id: &str,
        _output: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    /// Finalize an application-owned stop after rechecking its exact receipt.
    async fn confirm_stop(
        &self,
        _node: &NodeSpec,
        _ctx: &NodeContext,
        _operation_id: &str,
        _proof: &ResolutionProof,
    ) -> Result<(), RuntimeError> {
        Ok(())
    }

    /// Return a deployment-local executor when application code validates
    /// values internally. A shared registry must never be mutated in place.
    fn bind_schemas(
        &self,
        _schemas: Arc<SchemaRegistry>,
    ) -> Result<Option<Arc<dyn NodeExecutor>>, RuntimeError> {
        Ok(None)
    }

    /// A child owns its usage receipt for one dispatch attempt. Unspecified
    /// dimensions share the parent's available balance with ready siblings.
    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        None
    }

    /// Actual steps, including descendants, for this successful child attempt.
    /// Without a receipt the full delegated step allowance remains charged.
    fn child_steps(&self) -> Option<u32> {
        None
    }

    /// Pure admission calculation. Deployment metadata may raise these limits.
    fn reservation(&self, _node: &NodeSpec, _context: &NodeContext) -> ResourceCost {
        ResourceCost::default()
    }

    /// Only a successful attempt can return unused capacity. Failed, interrupted
    /// and unresolved attempts keep the full charge until reconciled.
    fn usage(
        &self,
        _node: &NodeSpec,
        _context: &NodeContext,
        _output: &OrchestrationValue,
        reserved: ResourceCost,
    ) -> ResourceCost {
        reserved
    }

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

    /// Stable identity for an operation that may already have been admitted
    /// when the dispatcher future is interrupted. Opting in makes an outer
    /// timeout or cancellation a checkpointable Unknown instead of a retry.
    fn interrupted_operation_id(&self, _node: &NodeSpec, _context: &NodeContext) -> Option<String> {
        None
    }

    /// Non-secret identity of a reserved external input. The checkpoint
    /// records its acceptance together with the matching completed step.
    async fn input_receipt_id(&self, _ctx: &NodeContext) -> Result<Option<String>, NodeError> {
        Ok(None)
    }

    /// Runs after a completed node outcome has been durably recorded. Adapters
    /// use this hook for acknowledgements whose visibility must follow the
    /// checkpoint commit, such as an external workflow-event claim.
    async fn on_commit(
        &self,
        _node: &NodeSpec,
        _context: &NodeContext,
        _output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        Ok(())
    }

    /// Runs when a completed node could not be durably recorded. Adapters can
    /// return an external reservation to its source while the claim is still
    /// owned by this process. Durable stores also recover abandoned claims by
    /// expiry when the process itself is gone.
    async fn on_abort(
        &self,
        _node: &NodeSpec,
        _context: &NodeContext,
        _output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        Ok(())
    }
}

/// Dispatch boundary for node execution profiles. Applications can provide a
/// dispatcher that resolves shared or dedicated Actor runtimes, worker pools,
/// or admission controls while the graph runtime keeps one execution contract.
#[async_trait]
pub trait ExecutionDispatcher: Send + Sync {
    /// Remote dispatchers retain exclusive authority over their receipts.
    fn local_receipts(&self) -> bool {
        false
    }

    /// Read an already committed result without issuing work. None means
    /// there is no authoritative receipt for this exact dispatch attempt.
    async fn recover(
        &self,
        _checkpoint: &RunCheckpoint,
        _active: &ActiveNode,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        Ok(None)
    }

    async fn dispatch(
        &self,
        profile: &ExecutionProfile,
        executor: Arc<dyn NodeExecutor>,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError>;
}

#[derive(Default)]
pub struct DefaultExecutionDispatcher;

#[async_trait]
impl ExecutionDispatcher for DefaultExecutionDispatcher {
    fn local_receipts(&self) -> bool {
        true
    }

    async fn dispatch(
        &self,
        profile: &ExecutionProfile,
        executor: Arc<dyn NodeExecutor>,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        match profile {
            ExecutionProfile::Inline => {
                executor
                    .execute_with_cancel(node, context, cancellation)
                    .await
            }
            ExecutionProfile::TokioTask { pool } => {
                if pool.trim().is_empty() {
                    return Err(NodeError::NonRetryable(
                        "TokioTask execution profile requires a pool name".into(),
                    ));
                }
                let node = node.clone();
                let context = context.clone();
                let cancellation = cancellation.clone();
                let operation = executor.interrupted_operation_id(&node, &context);
                // A dropped JoinHandle detaches the task. A dropped JoinSet
                // aborts its children when the caller times out or disappears.
                let mut tasks = tokio_orchestration::task::JoinSet::new();
                tasks.spawn(observation::capture(async move {
                    executor
                        .execute_with_cancel(&node, context, &cancellation)
                        .await
                }));
                match tasks.join_next().await {
                    Some(Ok(outcome)) => outcome,
                    _ => match operation {
                        Some(operation_id) => Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason: "execution task ended without a confirmed result".into(),
                        }),
                        None => Err(NodeError::NonRetryable("execution task join failed".into())),
                    },
                }
            }
            ExecutionProfile::ParrotActor { runtime_id }
            | ExecutionProfile::DedicatedActorRuntime { runtime_id } => {
                if runtime_id.trim().is_empty() {
                    return Err(NodeError::NonRetryable(
                        "Actor execution profile requires a runtime id".into(),
                    ));
                }
                executor
                    .execute_with_cancel(node, context, cancellation)
                    .await
            }
        }
    }
}

/// Per-run metadata supplied by an embedding host such as Scheme or an HTTP
/// gateway. Empty fields keep the runtime's deterministic defaults.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunContextOverrides {
    pub tenant_id: String,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    /// Optional per-run capability narrowing. `None` preserves the runtime's
    /// full admitted set for direct API callers. Control-plane requests set
    /// this explicitly so a request cannot gain capabilities at node time.
    #[serde(default)]
    pub capabilities: Option<CapabilitySet>,
    /// Optional worker fencing token propagated to every checkpoint write.
    /// Zero keeps the in-memory/local compatibility mode.
    #[serde(default)]
    pub fencing_token: u64,
    #[serde(default)]
    pub initial_state: Option<OrchestrationValue>,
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
    /// Absent only for legacy checkpoints and non-execution store records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<RunAdmission>,
    pub run_id: String,
    pub flow_id: String,
    pub flow_version: u64,
    pub state: RunState,
    /// Monotonic durable revision independent from the business state version.
    /// Older checkpoints deserialize as revision zero.
    #[serde(default)]
    pub checkpoint_version: u64,
    /// Fencing token issued by the worker lease. A stale worker cannot commit
    /// a checkpoint with a lower token.
    #[serde(default)]
    pub fencing_token: u64,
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
    #[serde(default)]
    pub outcome: ActiveNodeOutcome,
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ActiveNodeOutcome {
    #[default]
    InFlight,
    RetryScheduled {
        code: String,
        scheduled_unix_ms: u64,
        due_unix_ms: u64,
    },
    Waiting {
        wait: WaitHandle,
    },
    Unknown {
        operation_id: String,
        reason: String,
    },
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
    Paused,
    Completed,
    Failed {
        node_id: String,
        error: StructuredError,
    },
    Cancelled,
}

impl CheckpointStatus {
    fn failure(run: &str, error: &RuntimeError) -> Self {
        let (node, code) = match error {
            RuntimeError::Backpressure { node } => (node.as_str(), "backpressure"),
            RuntimeError::Cancelled(_) => return Self::Cancelled,
            RuntimeError::ResourceExhausted { node, resource } => (node.as_str(), *resource),
            RuntimeError::InvalidOutput { node, .. } => (node.as_str(), "invalid_output"),
            RuntimeError::NodeFailed { node, .. } => (node.as_str(), "node_failed"),
            RuntimeError::NodeTimeout { node } => (node.as_str(), "node_timeout"),
            RuntimeError::StepBudgetExceeded => (run, "step_budget"),
            RuntimeError::WallTimeExceeded => (run, "wall_time"),
            _ => (run, "run_failed"),
        };
        Self::Failed {
            node_id: node.to_owned(),
            error: StructuredError {
                code: code.into(),
                message: match error {
                    RuntimeError::NodeFailed { message, .. } => message.clone(),
                    RuntimeError::InvalidOutput { reason, .. } => reason.clone(),
                    _ => error.to_string(),
                },
                retryable: false,
            },
        }
    }

    fn terminal_error(&self, run: &str) -> Option<RuntimeError> {
        match self {
            Self::Cancelled => Some(RuntimeError::Cancelled(run.to_owned())),
            Self::Failed { node_id, error } => Some(match error.code.as_str() {
                "backpressure" => RuntimeError::Backpressure {
                    node: node_id.clone(),
                },
                "step_budget" => RuntimeError::StepBudgetExceeded,
                "invalid_output" => RuntimeError::InvalidOutput {
                    node: node_id.clone(),
                    reason: error.message.clone(),
                },
                "wall_time" => RuntimeError::WallTimeExceeded,
                "node_timeout" => RuntimeError::NodeTimeout {
                    node: node_id.clone(),
                },
                "bytes" | "external_calls" | "cost_micros" | "loop_iterations" | "loop_reentry"
                | "concurrency" => RuntimeError::ResourceExhausted {
                    node: node_id.clone(),
                    resource: match error.code.as_str() {
                        "bytes" => "bytes",
                        "external_calls" => "external_calls",
                        "concurrency" => "concurrency",
                        "loop_iterations" => "loop_iterations",
                        "loop_reentry" => "loop_reentry",
                        _ => "cost_micros",
                    },
                },
                _ => RuntimeError::NodeFailed {
                    node: node_id.clone(),
                    message: error.message.clone(),
                },
            }),
            _ => None,
        }
    }
}

impl RunCheckpoint {
    // Legacy checkpoints have no deployment digest. The persisted active
    // contexts still identify the application and runtime that own them.
    fn matches_run_scope(&self, app: &str, runtime: &str, tenant: &str, run: &str) -> bool {
        self.run_id == run
            && self
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id.is_empty() || a.context.tenant_id == tenant)
            && self.active_nodes.iter().all(|active| {
                let ctx = &active.context;
                ctx.application_id == app
                    && ctx.runtime_id == runtime
                    && ctx.tenant_id == tenant
                    && ctx.run_id == run
            })
    }

    // Older checkpoints stored only the leading wait or unknown in status.
    // Never infer an outcome for any of its parallel siblings.
    fn inherited_outcome(&self, active: &ActiveNode) -> Option<ActiveNodeOutcome> {
        if !matches!(active.outcome, ActiveNodeOutcome::InFlight) {
            return None;
        }
        match &self.status {
            CheckpointStatus::Waiting { node_id, wait } if *node_id == active.node.id => {
                Some(ActiveNodeOutcome::Waiting { wait: wait.clone() })
            }
            CheckpointStatus::Unknown {
                node_id,
                operation_id,
                reason,
            } if *node_id == active.node.id => Some(ActiveNodeOutcome::Unknown {
                operation_id: operation_id.clone(),
                reason: reason.clone(),
            }),
            _ => None,
        }
    }

    fn resolution_index(&self, operation: &str, step: Option<&str>) -> Result<usize, RuntimeError> {
        let mut matches = self.active_nodes.iter().enumerate().filter(|(_, active)| {
            if step.is_some_and(|id| active.context.step_id != id) {
                return false;
            }
            match self
                .inherited_outcome(active)
                .as_ref()
                .unwrap_or(&active.outcome)
            {
                ActiveNodeOutcome::Waiting { wait } => wait.key == operation,
                ActiveNodeOutcome::Unknown { operation_id, .. } => operation_id == operation,
                ActiveNodeOutcome::InFlight | ActiveNodeOutcome::RetryScheduled { .. } => false,
            }
        });
        let (index, _) = matches.next().ok_or_else(|| RuntimeError::NodeFailed {
            node: self.run_id.clone(),
            message: "resolution operation id does not match active checkpoint node".into(),
        })?;
        if matches.next().is_some() {
            return Err(RuntimeError::InvalidInput(
                "ambiguous active resolution, supply a unique step_id and operation_id".into(),
            ));
        }
        Ok(index)
    }

    /// Accept a loaded snapshot or an already incremented candidate. A CAS
    /// always writes precisely the successor of the observed version.
    pub fn for_cas(mut self, run_id: &str, expected: u64) -> Result<Self, DurableError> {
        let next = expected.checked_add(1).ok_or(DurableError::Conflict)?;
        if self.run_id != run_id
            || (self.checkpoint_version != expected && self.checkpoint_version != next)
        {
            return Err(DurableError::Conflict);
        }
        self.checkpoint_version = next;
        Ok(self)
    }
}

#[async_trait]
pub trait CheckpointStore: Send + Sync {
    /// Return dispatch metadata for the exact admitted checkpoint. Backends
    /// must reject stale versions and scope mismatches. Unbound stores return
    /// no hints. These values never confer permission to write or claim work.
    async fn inspect_dispatch(
        &self,
        _scope: &DurableNamespace,
        _revision: u64,
        _fence: u64,
    ) -> Result<DispatchInspection, DurableError> {
        Ok(DispatchInspection::default())
    }
    /// Absolute length of a verified historical prefix represented by the
    /// recovery evidence in this checkpoint. Only for scoped atomic writers.
    fn verified_history_len(&self, _cp: &RunCheckpoint) -> Result<Option<usize>, DurableError> {
        Ok(None)
    }
    /// True only for a committed cancellation of this exact waiting attempt.
    /// A run-level signal alone is insufficient, especially for unknown effects.
    async fn wait_cancelled(&self, _active: &ActiveNode) -> Result<bool, DurableError> {
        Ok(false)
    }
    /// Participating stores persist the dispatch tickets with the checkpoint.
    fn dispatch_queue(&self) -> Option<&dyn DispatchQueue> {
        None
    }
    /// A store exposing this capability owns both the event stream and the outbox.
    fn atomic_store(&self) -> Option<&dyn RuntimeAtomicStore> {
        None
    }
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError>;
    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError>;

    /// Binds a run to its admission tenant.  Durable control planes must keep
    /// this binding beside the checkpoint so a restarted process can enforce
    /// tenant isolation before it accepts Resume, Resolve or event commands.
    /// The default keeps older checkpoint stores source-compatible.  Stores
    /// that already encode tenant identity in their namespace may override
    /// both this method and `run_tenant`.
    async fn bind_run_tenant(&self, _run_id: &str, _tenant_id: &str) -> Result<(), DurableError> {
        Ok(())
    }

    /// Returns the tenant bound to a run, when the store can recover it after
    /// a control-plane restart.  `None` means the backend has no tenant
    /// binding facility and the caller must apply its own admission policy.
    async fn run_tenant(&self, _run_id: &str) -> Result<Option<String>, DurableError> {
        Ok(None)
    }
    /// Compare the version and commit the next revision in one atomic operation.
    /// Separate load and save calls cannot arbitrate competing writers.
    async fn compare_and_set(
        &self,
        _run_id: &str,
        _expected_version: u64,
        _checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        Err(DurableError::Store(
            "atomic checkpoint CAS is not implemented".into(),
        ))
    }

    /// Check both the persisted fence and version under the write lock.
    /// Even token zero must not overwrite a newer nonzero fence.
    async fn compare_and_set_fenced(
        &self,
        _run_id: &str,
        _expected_version: u64,
        _fencing_token: u64,
        _checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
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
    tenants: Arc<RwLock<HashMap<String, String>>>,
    worker_queue: Option<MemoryWorkerQueue>,
}

impl MemoryCheckpointStore {
    /// Show outstanding work on this queue in control-plane inspections.
    pub fn with_worker_queue(mut self, queue: MemoryWorkerQueue) -> Self {
        self.worker_queue = Some(queue);
        self
    }
}

#[async_trait]
impl CheckpointStore for MemoryCheckpointStore {
    async fn inspect_dispatch(
        &self,
        scope: &DurableNamespace,
        revision: u64,
        fence: u64,
    ) -> Result<DispatchInspection, DurableError> {
        let Some(queue) = &self.worker_queue else {
            return Ok(DispatchInspection::default());
        };
        let tenants = self.tenants.read().await;
        let entries = self.entries.read().await;
        queue
            .inspect_bound(scope, revision, fence, &entries, &tenants)
            .await
    }

    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        Ok(self.entries.read().await.get(run_id).cloned())
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        let mut entries = self.entries.write().await;
        if entries
            .get(&checkpoint.run_id)
            .is_some_and(|current| current.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        entries.insert(checkpoint.run_id.clone(), checkpoint);
        Ok(())
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        if run_id.trim().is_empty() || tenant_id.trim().is_empty() {
            return Err(DurableError::Store(
                "run and tenant ids must be non-empty".into(),
            ));
        }
        let mut tenants = self.tenants.write().await;
        if tenants
            .get(run_id)
            .is_some_and(|existing| existing != tenant_id)
        {
            return Err(DurableError::Conflict);
        }
        tenants.insert(run_id.to_owned(), tenant_id.to_owned());
        Ok(())
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        Ok(self.tenants.read().await.get(run_id).cloned())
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
            .map(|value| value.checkpoint_version)
            .unwrap_or(0)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        if entries
            .get(run_id)
            .is_some_and(|current| current.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        entries.insert(
            run_id.to_owned(),
            checkpoint.for_cas(run_id, expected_version)?,
        );
        Ok(())
    }

    async fn compare_and_set_fenced(
        &self,
        run_id: &str,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        if checkpoint.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        if checkpoint.fencing_token != fencing_token {
            return Err(DurableError::Fenced);
        }
        // Keep fencing validation and the version CAS under one write lock.
        // The trait default performs these as separate operations, which lets
        // a stale worker pass the fencing check before a newer owner commits.
        let mut entries = self.entries.write().await;
        let current = entries.get(run_id);
        if current.is_some_and(|value| value.fencing_token > fencing_token) {
            return Err(DurableError::Fenced);
        }
        if current.map(|value| value.checkpoint_version).unwrap_or(0) != expected_version {
            return Err(DurableError::Conflict);
        }
        entries.insert(
            run_id.to_owned(),
            checkpoint.for_cas(run_id, expected_version)?,
        );
        Ok(())
    }
}

#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError>;
    /// Legacy key-only commit. Built-in stores reject a token-owned claim
    /// with `Fenced` and a different committed result with `Conflict`.
    /// Use `put_lease` for operations that can outlive their original claim.
    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError>;

    /// Lease operations require atomic ownership checks. A missing result
    /// alone cannot distinguish a free key from another worker's claim.
    async fn claim_lease(&self, _key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        Err(DurableError::Fenced)
    }

    async fn put_lease(
        &self,
        _lease: &IdempotencyLease,
        _result: RunResult,
    ) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }

    async fn renew_lease(
        &self,
        _lease: &IdempotencyLease,
        _ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        Err(DurableError::Fenced)
    }

    async fn release_lease(&self, _lease: &IdempotencyLease) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }

    async fn claim(&self, _key: &str) -> Result<bool, DurableError> {
        Err(DurableError::Fenced)
    }
    async fn release(&self, _key: &str) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }
}

/// Fencing identity returned by `IdempotencyStore::claim_lease`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IdempotencyLease {
    pub key: String,
    pub token: String,
    pub expires_unix_ms: u64,
}

impl IdempotencyLease {
    // A synchronous checkpoint read may outlast the grant without yielding.
    async fn admit<I: IdempotencyStore + ?Sized>(
        &self,
        renewal: Option<&LeaseState>,
        store: &I,
    ) -> Result<(), DurableError> {
        match renewal {
            Some(state) => state.admit(store).await,
            None if self.expires_unix_ms > now_unix_ms() => Ok(()),
            None => Err(DurableError::Fenced),
        }
    }

    // A fixed grant never gains time while a store or executor is pending.
    // Check wall time too: a stalled poll can finish after the timer was polled.
    async fn within_grant<T>(&self, work: impl std::future::Future<Output = T>) -> Option<T> {
        let remaining = self.expires_unix_ms.saturating_sub(now_unix_ms());
        if remaining == 0 {
            return None;
        }
        tokio_orchestration::pin!(work);
        tokio_orchestration::select! {
            biased;
            _ = tokio_orchestration::time::sleep(Duration::from_millis(remaining)) => None,
            result = std::future::poll_fn(|cx| {
                if now_unix_ms() >= self.expires_unix_ms {
                    return std::task::Poll::Ready(None);
                }
                work.as_mut().poll(cx).map(|value| (now_unix_ms() < self.expires_unix_ms).then_some(value))
            }) => result,
        }
    }

    async fn acquire<I: IdempotencyStore + ?Sized>(
        store: &I,
        key: &str,
    ) -> Result<Option<Self>, DurableError> {
        let lease = store.claim_lease(key).await?;
        if lease.as_ref().is_some_and(|l| {
            l.key != key || l.token.trim().is_empty() || l.expires_unix_ms <= now_unix_ms()
        }) {
            // Never release a malformed grant: it may name another owner's key.
            return Err(DurableError::Fenced);
        }
        Ok(lease)
    }

    #[cfg(test)]
    fn legacy(key: &str) -> Self {
        Self {
            key: key.to_owned(),
            token: String::new(),
            expires_unix_ms: u64::MAX,
        }
    }
}

/// In-process results and claims. An expired claim stays fenced until the
/// same key is reclaimed. Size the store for distinct unfinished keys as
/// well as completed results, or use a durable backend for long-lived runs.
#[derive(Clone)]
pub struct MemoryIdempotencyStore {
    entries: Arc<RwLock<HashMap<String, RunResult>>>,
    claims: Arc<RwLock<BTreeMap<String, IdempotencyLease>>>,
    lease_ttl_ms: u64,
    max_keys: Option<usize>,
}

impl Default for MemoryIdempotencyStore {
    fn default() -> Self {
        Self {
            entries: Arc::new(RwLock::new(HashMap::new())),
            claims: Arc::new(RwLock::new(BTreeMap::new())),
            lease_ttl_ms: 60_000,
            max_keys: None,
        }
    }
}

impl MemoryIdempotencyStore {
    /// Limit the total distinct keys shared by this store and its clones.
    /// Live claims, expired claims and committed results each use one slot.
    /// At capacity, new keys return a store error. Existing keys can still
    /// be recovered and committed. Zero disables new admissions.
    pub fn bounded(max_keys: usize) -> Self {
        Self {
            max_keys: Some(max_keys),
            ..Self::default()
        }
    }

    fn admit_new_key(&self, results: usize, claims: usize) -> Result<(), DurableError> {
        if self
            .max_keys
            .is_some_and(|limit| results.saturating_add(claims) >= limit)
        {
            return Err(DurableError::Store(
                "in-memory idempotency key limit reached".into(),
            ));
        }
        Ok(())
    }

    async fn claim_idempotency(
        &self,
        key: &str,
        legacy: bool,
    ) -> Result<Option<IdempotencyLease>, DurableError> {
        // Match put_lease's lock order. A claim queued behind a commit must
        // observe its result before allocating another fencing token.
        let mut claims = self.claims.write().await;
        let entries = self.entries.read().await;
        if entries.contains_key(key) {
            return Ok(None);
        }
        let now = now_unix_ms();
        // Absence permits direct legacy writes. Never erase another key's
        // expired fence as a side effect of claiming this one.
        match claims.get(key) {
            Some(lease) if lease.expires_unix_ms > now => return Ok(None),
            Some(_) => {}
            None => self.admit_new_key(entries.len(), claims.len())?,
        }
        static NEXT_TOKEN: AtomicU64 = AtomicU64::new(0);
        let prefix = if legacy { "legacy:" } else { "" };
        let lease = IdempotencyLease {
            key: key.to_owned(),
            token: format!(
                "{prefix}memory-{}-{}-{}",
                std::process::id(),
                now,
                NEXT_TOKEN.fetch_add(1, Ordering::Relaxed)
            ),
            expires_unix_ms: now.saturating_add(self.lease_ttl_ms),
        };
        claims.insert(key.to_owned(), lease.clone());
        Ok(Some(lease))
    }

    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms.max(2);
        self
    }
}

#[async_trait]
impl IdempotencyStore for MemoryIdempotencyStore {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        Ok(self.entries.read().await.get(key).cloned())
    }

    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError> {
        let mut claims = self.claims.write().await;
        let mut entries = self.entries.write().await;
        if let Some(claim) = claims.get(&key) {
            if !claim.token.starts_with("legacy:") || claim.expires_unix_ms <= now_unix_ms() {
                return Err(DurableError::Fenced);
            }
        }
        if let Some(previous) = entries.get(&key) {
            if previous != &result {
                return Err(DurableError::Conflict);
            }
        } else {
            if !claims.contains_key(&key) {
                self.admit_new_key(entries.len(), claims.len())?;
            }
            entries.insert(key.clone(), result);
        }
        claims.remove(&key);
        Ok(())
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        self.claim_idempotency(key, false).await
    }

    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), DurableError> {
        let mut claims = self.claims.write().await;
        // Waiting for the result map can exhaust the remaining lease.
        let mut entries = self.entries.write().await;
        let current = claims.get(&lease.key).ok_or(DurableError::Fenced)?;
        if current.token != lease.token || current.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        if let Some(existing) = entries.get(&lease.key) {
            if existing != &result {
                return Err(DurableError::Conflict);
            }
        } else {
            entries.insert(lease.key.clone(), result);
        }
        claims.remove(&lease.key);
        Ok(())
    }

    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        let mut claims = self.claims.write().await;
        let current = claims.get_mut(&lease.key).ok_or(DurableError::Fenced)?;
        if current.token != lease.token || current.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        current.expires_unix_ms = now_unix_ms().saturating_add(ttl_ms.max(1));
        Ok(current.clone())
    }

    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        let mut claims = self.claims.write().await;
        let Some(current) = claims.get(&lease.key) else {
            return Ok(());
        };
        if current.token != lease.token || current.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        claims.remove(&lease.key);
        Ok(())
    }

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        Ok(self.claim_idempotency(key, true).await?.is_some())
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        let mut claims = self.claims.write().await;
        if claims
            .get(key)
            .is_some_and(|claim| !claim.token.starts_with("legacy:"))
        {
            return Err(DurableError::Fenced);
        }
        claims.remove(key);
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum DurableError {
    #[error("durable store error: {0}")]
    Store(String),
    #[error("checkpoint compare-and-set conflict")]
    Conflict,
    #[error("stale fencing token")]
    Fenced,
    #[error("durable outcome is unknown for operation {operation_id}: {reason}")]
    Unknown {
        operation_id: String,
        reason: String,
    },
}

/// Stable storage namespace shared by all durable records. Backends may map
/// this to a SQL composite key or a filesystem directory, but must not fall
/// back to a bare run id when a namespace is supplied.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DurableNamespace {
    pub application_id: String,
    pub runtime_id: String,
    pub tenant_id: String,
    pub run_id: String,
}

impl DurableNamespace {
    pub fn new(
        application_id: impl Into<String>,
        runtime_id: impl Into<String>,
        tenant_id: impl Into<String>,
        run_id: impl Into<String>,
    ) -> Self {
        Self {
            application_id: application_id.into(),
            runtime_id: runtime_id.into(),
            tenant_id: tenant_id.into(),
            run_id: run_id.into(),
        }
    }

    /// Check a concrete run against a tenant-wide or fixed-run binding.
    /// Only the binding may omit its run ID.
    pub fn check_run_scope(&self, scope: &Self) -> Result<(), DurableError> {
        if self.application_id != scope.application_id
            || self.runtime_id != scope.runtime_id
            || self.tenant_id != scope.tenant_id
        {
            return Err(DurableError::Conflict);
        }
        feed::check_scope(self, &scope.run_id)
    }

    /// Validate the owner of a persisted checkpoint, including legacy active
    /// contexts and history, before handing it to a store or a recovering run.
    pub fn check_checkpoint_scope(
        &self,
        run: &str,
        checkpoint: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        feed::check_scope(self, run)?;
        if !checkpoint.matches_run_scope(
            &self.application_id,
            &self.runtime_id,
            &self.tenant_id,
            run,
        ) || checkpoint.events.iter().any(|event| event.run_id != run)
        {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    /// Preserve unambiguous v1 keys that fit the file store's hex component.
    /// A v2 key has no slash, so it cannot name any v1 four-field tuple.
    pub fn key(&self) -> String {
        use sha2::{Digest, Sha256};
        let fields = [
            self.application_id.as_str(),
            self.runtime_id.as_str(),
            self.tenant_id.as_str(),
            self.run_id.as_str(),
        ];
        if fields.iter().all(|s| !s.contains('/'))
            && fields.iter().map(|s| s.len()).sum::<usize>() <= 124
        {
            return fields.join("/");
        }
        let mut digest = Sha256::new();
        digest.update(b"parrot.durable.namespace.v2");
        for field in fields {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field.as_bytes());
        }
        format!("ns2:{:x}", digest.finalize())
    }
}

/// Opt-in for stores that atomically test the stream length and append a batch.
/// Implementors must override `append_batch_if`: the default read-then-write
/// implementation cannot arbitrate concurrent writers. Identical event replays
/// may succeed, but a stale batch with any new event must fail with Conflict.
#[async_trait]
pub trait AtomicEventStore: EventStore {
    /// A protected service may use this store only with a matching authority.
    fn event_policy_domain(&self) -> Option<EventPolicyDomain<'_>> {
        None
    }

    /// Confirm a complete, bounded history and the live grant at the same
    /// serialization point. A stale snapshot must not authorize a callback.
    /// This check neither appends an event nor grants an execution lease.
    async fn verify_history_authorized(
        &self,
        _run_id: &str,
        _expected: &[OrchestrationEvent],
        _policy: &EventWritePolicy<'_>,
    ) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }

    /// Serialize this CAS with policy publication, including revocation.
    /// Unsupported stores must not emulate this with a separate lookup.
    async fn append_batch_if_authorized(
        &self,
        _run_id: &str,
        _expected_sequence: u64,
        _events: Vec<OrchestrationEvent>,
        _policy: &EventWritePolicy<'_>,
    ) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }
}

impl AtomicEventStore for MemoryEventStore {}
impl AtomicEventStore for MemoryAtomicDurableStore {}

/// Absolute cursor of a sealed log. The binding identifies the retention
/// policy, including every protected consumer, across process restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EventRetention {
    pub first: usize,
    pub binding: [u8; 32],
}

impl EventRetention {
    /// Compare the immutable checkpoint and the exact prefix under the store
    /// lock. An embedded history or an empty suffix is never eligible.
    pub fn trim(
        self,
        current: Option<Self>,
        checkpoint: &RunCheckpoint,
        total: usize,
        events: &mut Vec<OrchestrationEvent>,
        prefix: &[OrchestrationEvent],
    ) -> Result<Self, DurableError> {
        if !checkpoint.completed
            || checkpoint.status != CheckpointStatus::Completed
            || !checkpoint.events.is_empty()
            || current.map_or(self.first != 0, |saved| saved != self)
            || events.len().checked_add(self.first) != Some(total)
            || prefix.is_empty()
            || prefix.len() > 256
            || prefix.len() >= events.len()
            || !events.starts_with(prefix)
            || prefix.iter().any(|event| event.run_id != checkpoint.run_id)
        {
            return Err(DurableError::Conflict);
        }
        events.drain(..prefix.len());
        Ok(Self {
            first: self.first + prefix.len(),
            ..self
        })
    }

    pub fn page(
        self,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
        events: &[OrchestrationEvent],
    ) -> Result<EventPage, DurableError> {
        if cursor.is_some_and(|cursor| cursor.run_id != run_id) {
            return Err(DurableError::Conflict);
        }
        let start = cursor
            .map_or(0, |c| c.offset)
            .checked_sub(self.first)
            .ok_or(DurableError::Conflict)?
            .min(events.len());
        let end = start.saturating_add(limit).min(events.len());
        let offset = self.first.checked_add(end).ok_or(DurableError::Conflict)?;
        Ok(EventPage {
            events: events[start..end].to_vec(),
            next: (end < events.len()).then(|| EventCursor {
                run_id: run_id.into(),
                offset,
            }),
        })
    }
}

#[async_trait]
pub trait EventStore: Send + Sync {
    async fn retention(&self, _run_id: &str) -> Result<Option<EventRetention>, DurableError> {
        Ok(None)
    }
    /// Optional maintenance for dedicated, immutable event logs only.
    /// Implementations must compare and advance the floor atomically.
    async fn trim_completed_prefix(
        &self,
        _checkpoint: &RunCheckpoint,
        _expected: EventRetention,
        _total: usize,
        _prefix: &[OrchestrationEvent],
    ) -> Result<(), DurableError> {
        Err(DurableError::Store(
            "event retention is not supported".into(),
        ))
    }
    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError>;
    async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError>;

    async fn append_batch(&self, events: Vec<OrchestrationEvent>) -> Result<(), DurableError> {
        for event in events {
            self.append(event).await?;
        }
        Ok(())
    }

    /// Compare and append at a single serialization point. A read followed by
    /// independent appends permits concurrent writers to claim the same sequence.
    async fn append_batch_if(
        &self,
        _run_id: &str,
        _expected_sequence: u64,
        _events: Vec<OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        Err(DurableError::Store(
            "atomic event append is not supported".into(),
        ))
    }

    async fn read_from(
        &self,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
    ) -> Result<EventPage, DurableError> {
        if cursor.is_some_and(|cursor| cursor.run_id != run_id) {
            return Err(DurableError::Conflict);
        }
        let events = self.read(run_id).await?;
        let offset = cursor
            .map(|cursor| cursor.offset)
            .unwrap_or(0)
            .min(events.len());
        // A zero-sized page is a valid non-consuming query. Preserve the
        // cursor position so callers can retry with a positive page size.
        let end = offset.saturating_add(limit).min(events.len());
        Ok(EventPage {
            events: events[offset..end].to_vec(),
            next: (end < events.len()).then(|| EventCursor {
                run_id: run_id.to_owned(),
                offset: end,
            }),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EventCursor {
    pub run_id: String,
    pub offset: usize,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct EventPage {
    pub events: Vec<OrchestrationEvent>,
    pub next: Option<EventCursor>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct OutboxRecord {
    pub outbox_id: String,
    pub tenant_id: String,
    pub operation_id: String,
    pub payload: OrchestrationValue,
    pub attempts: u32,
    pub delivered: bool,
}

impl OutboxRecord {
    /// Validate the entire selection before the first irreversible delivery.
    pub fn validate_pending(
        records: &[Self],
        tenant: &str,
        limit: usize,
    ) -> Result<(), DurableError> {
        if tenant.trim().is_empty() || records.len() > limit {
            return Err(DurableError::Conflict);
        }
        let mut seen = std::collections::HashSet::with_capacity(records.len());
        for record in records {
            if record.tenant_id != tenant
                || record.delivered
                || record.outbox_id.trim().is_empty()
                || record.operation_id.trim().is_empty()
                || !seen.insert(&record.outbox_id)
            {
                return Err(DurableError::Conflict);
            }
        }
        Ok(())
    }

    /// Delivery state may advance independently of the original enqueue.
    pub fn same_effect(&self, other: &Self) -> bool {
        self.outbox_id == other.outbox_id
            && self.tenant_id == other.tenant_id
            && self.operation_id == other.operation_id
            && self.payload == other.payload
    }
}

fn increment_outbox_attempts(record: &mut OutboxRecord) -> Result<(), DurableError> {
    record.attempts = record
        .attempts
        .checked_add(1)
        .ok_or(DurableError::Conflict)?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConsistencyLevel {
    Memory,
    LocalAtomic,
    DurableSingleWriter,
    DurableMultiWriter,
}

/// A single atomic commit boundary for checkpoint, event and effect intent.
/// Database/company-service implementations should map this request to one
/// transaction. The in-memory implementation below is useful for deterministic
/// tests and makes the CAS/fencing invariants executable without a database.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DurableCommitRequest {
    pub checkpoint: RunCheckpoint,
    pub expected_checkpoint_version: u64,
    pub expected_event_sequence: u64,
    pub events: Vec<OrchestrationEvent>,
    pub effects: Vec<OutboxRecord>,
    pub fencing_token: u64,
}

impl DurableCommitRequest {
    /// Validate the request after checking the persisted fence and version.
    /// A zero checkpoint fence is the legacy placeholder for the outer token.
    pub fn prepare(mut self) -> Result<Self, DurableError> {
        if self.checkpoint.fencing_token != 0 && self.checkpoint.fencing_token != self.fencing_token
        {
            return Err(DurableError::Fenced);
        }
        let run_id = self.checkpoint.run_id.clone();
        if run_id.trim().is_empty()
            || self
                .events
                .iter()
                .chain(&self.checkpoint.events)
                .any(|event| event.run_id != run_id)
        {
            return Err(DurableError::Conflict);
        }
        self.checkpoint = self
            .checkpoint
            .for_cas(&run_id, self.expected_checkpoint_version)?;
        self.checkpoint.fencing_token = self.fencing_token;
        let mut identities = BTreeMap::new();
        for effect in &self.effects {
            if let Some(previous) = identities.insert(&effect.outbox_id, effect) {
                if previous != effect {
                    return Err(DurableError::Conflict);
                }
            }
        }
        Ok(self)
    }
}

#[async_trait]
pub trait AtomicDurableStore: Send + Sync {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError>;

    /// Check a half-open UTC millisecond window under the write lock, immediately
    /// before publication. Backends without this capability reject timed writes.
    async fn commit_with_validity(
        &self,
        request: DurableCommitRequest,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        if validity.is_some() {
            return Err(DurableError::Fenced);
        }
        self.commit(request).await
    }
}

/// A transaction backend with a readable event log for recovery.
pub trait RuntimeAtomicStore: AtomicDurableStore + EventStore {}
impl<T: AtomicDurableStore + EventStore> RuntimeAtomicStore for T {}

#[derive(Default, Clone)]
pub struct MemoryAtomicDurableStore {
    state: Arc<RwLock<MemoryAtomicState>>,
    namespace: Option<DurableNamespace>,
    worker_queue: Option<MemoryWorkerQueue>,
}

#[derive(Default)]
struct MemoryAtomicState {
    retention: HashMap<String, EventRetention>,
    feeds: HashMap<String, feed::LocalFeed>,
    checkpoints: HashMap<String, RunCheckpoint>,
    tenants: HashMap<String, String>,
    events: HashMap<String, Vec<OrchestrationEvent>>,
    effects: BTreeMap<String, OutboxRecord>,
}

#[async_trait]
impl AtomicDurableStore for MemoryAtomicDurableStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        self.commit_with_validity(request, None).await
    }

    async fn commit_with_validity(
        &self,
        request: DurableCommitRequest,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        let run_id = request.checkpoint.run_id.clone();
        if state.retention.contains_key(&run_id) {
            return Err(DurableError::Fenced);
        }
        let current = state.checkpoints.get(&run_id);
        if current
            .map(|checkpoint| checkpoint.fencing_token > request.fencing_token)
            .unwrap_or(false)
        {
            return Err(DurableError::Fenced);
        }
        if current
            .map(|checkpoint| checkpoint.checkpoint_version)
            .unwrap_or(0)
            != request.expected_checkpoint_version
        {
            return Err(DurableError::Conflict);
        }
        let request = request.prepare()?;
        let existing_events = state.events.get(&run_id).map(Vec::len).unwrap_or(0) as u64;
        let mut new_events = Vec::new();
        let mut seen_events = BTreeMap::new();
        for event in &request.events {
            if event.run_id != run_id {
                return Err(DurableError::Conflict);
            }
            if let Some(existing) = state
                .events
                .get(&run_id)
                .and_then(|events| events.iter().find(|value| value.event_id == event.event_id))
            {
                if existing != event {
                    return Err(DurableError::Conflict);
                }
                continue;
            }
            if let Some(existing) = seen_events.get(&event.event_id) {
                if existing != event {
                    return Err(DurableError::Conflict);
                }
            } else {
                seen_events.insert(event.event_id.clone(), event.clone());
                new_events.push(event.clone());
            }
        }
        if existing_events != request.expected_event_sequence && !new_events.is_empty() {
            return Err(DurableError::Conflict);
        }
        for effect in &request.effects {
            if let Some(existing) = state.effects.get(&effect.outbox_id) {
                if !existing.same_effect(effect) {
                    return Err(DurableError::Conflict);
                }
            }
        }
        if validity.is_some_and(|window| !window.contains(&now_unix_ms())) {
            return Err(DurableError::Fenced);
        }
        if let Some(ns) = &self.namespace {
            state.feeds.entry(run_id.clone()).or_default().publish(
                ns,
                &run_id,
                Some(&request.checkpoint),
                &new_events,
            )?;
        }
        state.checkpoints.insert(run_id.clone(), request.checkpoint);
        state.events.entry(run_id).or_default().extend(new_events);
        for effect in request.effects {
            state
                .effects
                .entry(effect.outbox_id.clone())
                .or_insert(effect);
        }
        Ok(())
    }
}

impl MemoryAtomicDurableStore {
    pub fn with_worker_queue(mut self, queue: MemoryWorkerQueue) -> Self {
        self.worker_queue = Some(queue);
        self
    }

    pub async fn checkpoint(&self, run_id: &str) -> Option<RunCheckpoint> {
        self.state.read().await.checkpoints.get(run_id).cloned()
    }

    pub async fn events(&self, run_id: &str) -> Vec<OrchestrationEvent> {
        self.state
            .read()
            .await
            .events
            .get(run_id)
            .cloned()
            .unwrap_or_default()
    }

    pub async fn pending_effects(&self) -> Vec<OutboxRecord> {
        self.state
            .read()
            .await
            .effects
            .values()
            .filter(|effect| !effect.delivered)
            .cloned()
            .collect()
    }
}

#[async_trait]
impl CheckpointStore for MemoryAtomicDurableStore {
    async fn inspect_dispatch(
        &self,
        scope: &DurableNamespace,
        revision: u64,
        fence: u64,
    ) -> Result<DispatchInspection, DurableError> {
        let Some(queue) = &self.worker_queue else {
            return Ok(DispatchInspection::default());
        };
        if let Some(ns) = &self.namespace {
            ns.check_run_scope(scope)?;
        }
        let state = self.state.read().await;
        queue
            .inspect_bound(scope, revision, fence, &state.checkpoints, &state.tenants)
            .await
    }

    fn atomic_store(&self) -> Option<&dyn RuntimeAtomicStore> {
        Some(self)
    }
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        Ok(self.checkpoint(run_id).await)
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        if state.retention.contains_key(&checkpoint.run_id) {
            return Err(DurableError::Fenced);
        }
        if state
            .checkpoints
            .get(&checkpoint.run_id)
            .is_some_and(|current| current.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        state
            .checkpoints
            .insert(checkpoint.run_id.clone(), checkpoint);
        Ok(())
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        if run_id.trim().is_empty() || tenant_id.trim().is_empty() {
            return Err(DurableError::Store(
                "run and tenant ids must be non-empty".into(),
            ));
        }
        let mut state = self.state.write().await;
        if state
            .tenants
            .get(run_id)
            .is_some_and(|existing| existing != tenant_id)
        {
            return Err(DurableError::Conflict);
        }
        state
            .tenants
            .insert(run_id.to_owned(), tenant_id.to_owned());
        Ok(())
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        Ok(self.state.read().await.tenants.get(run_id).cloned())
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        if state.retention.contains_key(run_id) {
            return Err(DurableError::Fenced);
        }
        if state
            .checkpoints
            .get(run_id)
            .map_or(0, |current| current.checkpoint_version)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        if state
            .checkpoints
            .get(run_id)
            .is_some_and(|current| current.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        state.checkpoints.insert(
            run_id.to_owned(),
            checkpoint.for_cas(run_id, expected_version)?,
        );
        Ok(())
    }

    async fn compare_and_set_fenced(
        &self,
        run_id: &str,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        if checkpoint.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        if checkpoint.fencing_token != fencing_token {
            return Err(DurableError::Fenced);
        }
        let mut state = self.state.write().await;
        if state.retention.contains_key(run_id) {
            return Err(DurableError::Fenced);
        }
        let current = state.checkpoints.get(run_id);
        if current.is_some_and(|value| value.fencing_token > fencing_token) {
            return Err(DurableError::Fenced);
        }
        if current.map(|value| value.checkpoint_version).unwrap_or(0) != expected_version {
            return Err(DurableError::Conflict);
        }
        state.checkpoints.insert(
            run_id.to_owned(),
            checkpoint.for_cas(run_id, expected_version)?,
        );
        Ok(())
    }
}

#[async_trait]
impl EventStore for MemoryAtomicDurableStore {
    async fn retention(&self, run_id: &str) -> Result<Option<EventRetention>, DurableError> {
        Ok(self.state.read().await.retention.get(run_id).copied())
    }

    async fn trim_completed_prefix(
        &self,
        checkpoint: &RunCheckpoint,
        expected: EventRetention,
        total: usize,
        prefix: &[OrchestrationEvent],
    ) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        let key = &checkpoint.run_id;
        if state.checkpoints.get(key) != Some(checkpoint) {
            return Err(DurableError::Conflict);
        }
        let current = state.retention.get(key).copied();
        let events = state.events.get_mut(key).ok_or(DurableError::Conflict)?;
        let next = expected.trim(current, checkpoint, total, events, prefix)?;
        state.retention.insert(key.clone(), next);
        Ok(())
    }

    async fn read_from(
        &self,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
    ) -> Result<EventPage, DurableError> {
        let state = self.state.read().await;
        let floor = state
            .retention
            .get(run_id)
            .copied()
            .unwrap_or(EventRetention {
                first: 0,
                binding: [0; 32],
            });
        floor.page(
            run_id,
            cursor,
            limit,
            state.events.get(run_id).map_or(&[], Vec::as_slice),
        )
    }
    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
        self.append_unique(&event.run_id, None, std::slice::from_ref(&event))
            .await
    }

    async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        Ok(self.events(run_id).await)
    }

    async fn append_batch_if(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        self.append_unique(run_id, Some(expected_sequence), &events)
            .await
    }
}

impl MemoryAtomicDurableStore {
    async fn append_unique(
        &self,
        run_id: &str,
        expected: Option<u64>,
        events: &[OrchestrationEvent],
    ) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        if state.retention.contains_key(run_id) {
            return Err(DurableError::Fenced);
        }
        let current = state
            .events
            .get(run_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        validate_event_batch(run_id, current, events)?;
        let mut added = Vec::new();
        for event in events {
            if !current.iter().any(|e| e.event_id == event.event_id) {
                append_event_checked(&mut added, event.clone())?;
            }
        }
        if expected.is_some_and(|n| n != current.len() as u64) && !added.is_empty() {
            return Err(DurableError::Conflict);
        }
        if let Some(ns) = &self.namespace {
            state
                .feeds
                .entry(run_id.into())
                .or_default()
                .publish(ns, run_id, None, &added)?;
        }
        state.events.entry(run_id.into()).or_default().extend(added);
        Ok(())
    }
}

#[async_trait]
impl OutboxStore for MemoryAtomicDurableStore {
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        if let Some(existing) = state.effects.get(&record.outbox_id) {
            if !existing.same_effect(&record) {
                return Err(DurableError::Conflict);
            }
            return Ok(());
        }
        state.effects.insert(record.outbox_id.clone(), record);
        Ok(())
    }

    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        Ok(self
            .state
            .read()
            .await
            .effects
            .values()
            .filter(|record| record.tenant_id == tenant_id && !record.delivered)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        let record = state
            .effects
            .get_mut(outbox_id)
            .ok_or(DurableError::Conflict)?;
        record.delivered = true;
        Ok(())
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let mut state = self.state.write().await;
        let record = state
            .effects
            .get_mut(outbox_id)
            .ok_or(DurableError::Conflict)?;
        if !record.delivered {
            increment_outbox_attempts(record)?;
        }
        Ok(())
    }
}

#[async_trait]
pub trait OutboxStore: Send + Sync {
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError>;
    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError>;
    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError>;

    /// Service-facing acknowledgements must check the stored tenant in the
    /// same critical section as the update. An id alone is not sufficient.
    async fn ack_for_tenant(&self, _tenant: &str, _outbox_id: &str) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }

    /// Atomically verify tenant ownership before updating the retry count.
    async fn nack_for_tenant(&self, _tenant: &str, _outbox_id: &str) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }

    /// Records a failed delivery attempt while keeping the effect pending.
    /// Durable implementations must update this under the same record lock as
    /// `ack` so a restart cannot lose retry accounting.
    async fn nack(&self, _outbox_id: &str) -> Result<(), DurableError> {
        Err(DurableError::Store(
            "outbox retry accounting is not supported".into(),
        ))
    }
}

#[async_trait]
pub trait OutboxPublisher: Send + Sync {
    async fn publish(&self, record: &OutboxRecord) -> Result<(), DurableError>;
}

/// Bounded, restart-safe publisher loop. It never deletes a pending record on
/// delivery failure and therefore preserves at-least-once semantics. The
/// operation id is the consumer's idempotency key.
pub struct OutboxDrainer<S, P> {
    store: Arc<S>,
    publisher: Arc<P>,
}

impl<S, P> OutboxDrainer<S, P>
where
    S: OutboxStore + 'static,
    P: OutboxPublisher + 'static,
{
    pub fn new(store: Arc<S>, publisher: Arc<P>) -> Self {
        Self { store, publisher }
    }

    pub async fn drain_once(&self, tenant_id: &str, limit: usize) -> Result<usize, DurableError> {
        let records = self.store.pending(tenant_id, limit).await?;
        OutboxRecord::validate_pending(&records, tenant_id, limit)?;
        let mut delivered = 0;
        for record in records {
            if let Err(error) = self.publisher.publish(&record).await {
                let accounting = self.store.nack(&record.outbox_id).await;
                // A failed counter update cannot establish non-delivery.
                if !matches!(error, DurableError::Unknown { .. }) {
                    accounting?;
                }
                return Err(error);
            }
            if let Err(error) = self.store.ack(&record.outbox_id).await {
                return Err(DurableError::Unknown {
                    operation_id: record.operation_id,
                    reason: format!(
                        "published outbox record but acknowledgement was not confirmed: {error}"
                    ),
                });
            }
            delivered += 1;
        }
        Ok(delivered)
    }
}

#[derive(Clone, Default)]
pub struct MemoryOutboxStore {
    records: Arc<RwLock<BTreeMap<String, OutboxRecord>>>,
}

#[async_trait]
impl OutboxStore for MemoryOutboxStore {
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        let mut records = self.records.write().await;
        if let Some(existing) = records.get(&record.outbox_id) {
            if !existing.same_effect(&record) {
                return Err(DurableError::Conflict);
            }
            return Ok(());
        }
        records.insert(record.outbox_id.clone(), record);
        Ok(())
    }

    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError> {
        Ok(self
            .records
            .read()
            .await
            .values()
            .filter(|record| record.tenant_id == tenant_id && !record.delivered)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let mut records = self.records.write().await;
        let record = records.get_mut(outbox_id).ok_or(DurableError::Conflict)?;
        record.delivered = true;
        Ok(())
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let mut records = self.records.write().await;
        let record = records.get_mut(outbox_id).ok_or(DurableError::Conflict)?;
        if !record.delivered {
            increment_outbox_attempts(record)?;
        }
        Ok(())
    }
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
        append_event_checked(run_events, event)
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

    async fn append_batch_if(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        let mut all = self.events.write().await;
        let current = all.entry(run_id.to_owned()).or_default();
        validate_event_batch(run_id, current, &events)?;
        let replay = events.iter().all(|event| {
            current
                .iter()
                .find(|existing| existing.event_id == event.event_id)
                .is_some_and(|existing| existing == event)
        });
        if current.len() as u64 != expected_sequence && !replay {
            return Err(DurableError::Conflict);
        }
        for event in events {
            if !current
                .iter()
                .any(|existing| existing.event_id == event.event_id)
            {
                current.push(event);
            }
        }
        Ok(())
    }
}

fn validate_event_batch(
    run_id: &str,
    current: &[OrchestrationEvent],
    batch: &[OrchestrationEvent],
) -> Result<(), DurableError> {
    let mut seen = HashMap::new();
    for event in batch {
        if batch.len() > 1
            && seen
                .insert(&event.event_id, event)
                .is_some_and(|previous| previous != event)
        {
            return Err(DurableError::Conflict);
        }
        if event.run_id != run_id {
            return Err(DurableError::Store(
                "event run id does not match batch".into(),
            ));
        }
        if let Some(existing) = current
            .iter()
            .find(|existing| existing.event_id == event.event_id)
        {
            if existing != event {
                return Err(DurableError::Conflict);
            }
        }
    }
    Ok(())
}

fn append_event_checked(
    current: &mut Vec<OrchestrationEvent>,
    event: OrchestrationEvent,
) -> Result<(), DurableError> {
    if let Some(existing) = current
        .iter()
        .find(|existing| existing.event_id == event.event_id)
    {
        return if existing == &event {
            Ok(())
        } else {
            Err(DurableError::Conflict)
        };
    }
    current.push(event);
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Lease {
    pub key: String,
    pub owner: String,
    pub expires_unix_ms: u64,
    #[serde(default)]
    pub fencing_token: u64,
}

impl Lease {
    fn expiry(key: &str, owner: &str, ttl_ms: u64, now: u64) -> Result<u64, DurableError> {
        if key.trim().is_empty() || owner.trim().is_empty() || ttl_ms == 0 {
            return Err(DurableError::Conflict);
        }
        now.checked_add(ttl_ms).ok_or(DurableError::Conflict)
    }

    /// Issue under the storage lock, preserving the last released generation.
    pub fn issue(
        key: String,
        owner: String,
        ttl_ms: u64,
        previous: Option<&Self>,
    ) -> Result<Self, DurableError> {
        let now = now_unix_ms();
        let expires_unix_ms = Self::expiry(&key, &owner, ttl_ms, now)?;
        let last = match previous {
            Some(row) if row.key != key || row.fencing_token == 0 => {
                return Err(DurableError::Fenced)
            }
            Some(row) if row.expires_unix_ms > now => return Err(DurableError::Conflict),
            Some(row) => row.fencing_token,
            None => 0,
        };
        Ok(Self {
            key,
            owner,
            expires_unix_ms,
            fencing_token: last.checked_add(1).ok_or(DurableError::Fenced)?,
        })
    }

    /// Apply to the currently stored generation while holding its write lock.
    pub fn extend(
        &mut self,
        key: &str,
        owner: &str,
        token: u64,
        ttl_ms: u64,
    ) -> Result<(), DurableError> {
        let now = now_unix_ms();
        self.require_current(key, owner, token, now)?;
        self.expires_unix_ms = Self::expiry(key, owner, ttl_ms, now)?;
        Ok(())
    }

    /// Mark the generation inactive without deleting its fencing history.
    pub fn retire(&mut self, grant: &Self) -> Result<(), DurableError> {
        self.require_current(&grant.key, &grant.owner, grant.fencing_token, now_unix_ms())?;
        self.expires_unix_ms = 0;
        Ok(())
    }

    fn require_current(
        &self,
        key: &str,
        owner: &str,
        token: u64,
        now: u64,
    ) -> Result<(), DurableError> {
        if self.key != key
            || self.owner != owner
            || token == 0
            || self.fencing_token != token
            || self.expires_unix_ms <= now
        {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }
}

#[async_trait]
pub trait LeaseStore: Send + Sync {
    /// Enroll a run in mandatory checkpoint and atomic commit fencing.
    /// An ordinary work lease does not establish this guarantee.
    async fn acquire_run_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        let _ = (run_id, owner, ttl_ms);
        Err(DurableError::Store(
            "run lease fencing is not supported".into(),
        ))
    }

    /// Release only this generation, preserving its fencing history.
    async fn release_fenced(&self, lease: &Lease) -> Result<(), DurableError> {
        let _ = lease;
        Err(DurableError::Store(
            "fenced release is not supported".into(),
        ))
    }

    /// Built-in stores sample their own clock under lock. The supplied time
    /// is retained for compatibility and does not confer authority.
    async fn acquire(
        &self,
        key: String,
        owner: String,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError>;
    /// Renews an active lease without changing its fencing token. Expired or
    /// superseded owners must be rejected so a stale worker cannot extend its
    /// authority after another worker has taken over.
    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        let _ = (key, owner, fencing_token, now_unix_ms, ttl_ms);
        Err(DurableError::Store("lease renewal is not supported".into()))
    }
    /// An owner name alone cannot identify a generation. Use release_fenced.
    async fn release(&self, _key: &str, _owner: &str) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }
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
        _now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        let mut leases = self.leases.write().await;
        let lease = Lease::issue(key.clone(), owner, ttl_ms, leases.get(&key))?;
        leases.insert(key, lease.clone());
        Ok(lease)
    }

    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        _now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        let mut leases = self.leases.write().await;
        let lease = leases.get_mut(key).ok_or(DurableError::Fenced)?;
        lease.extend(key, owner, fencing_token, ttl_ms)?;
        Ok(lease.clone())
    }

    async fn release_fenced(&self, grant: &Lease) -> Result<(), DurableError> {
        let mut leases = self.leases.write().await;
        leases
            .get_mut(&grant.key)
            .ok_or(DurableError::Fenced)?
            .retire(grant)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TimerRecord {
    pub timer_id: String,
    pub run_id: String,
    pub due_unix_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TimerClaim {
    pub timer: TimerRecord,
    pub claim_id: String,
    pub owner: String,
    pub expires_unix_ms: u64,
    #[serde(default)]
    pub fencing_token: u64,
}

impl TimerClaim {
    /// The scheduling cutoff is independent of the store's lease clock.
    pub fn expiration(owner: &str, ttl_ms: u64, store_now_ms: u64) -> Result<u64, DurableError> {
        if owner.trim().is_empty() || ttl_ms == 0 {
            return Err(DurableError::Conflict);
        }
        store_now_ms
            .checked_add(ttl_ms)
            .ok_or(DurableError::Conflict)
    }
}

#[async_trait]
pub trait TimerStore: Send + Sync {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError>;
    /// Legacy destructive read. New schedulers must use claim_due followed by
    /// ack or nack so a worker crash cannot lose a timer.
    #[deprecated(note = "use claim_due followed by ack or nack")]
    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError>;
    /// The supplied time selects due timers. The store clock governs leases.
    /// Never derive a claim from destructive reads: a crash before acknowledgement
    /// must leave the timer recoverable by another worker.
    async fn claim_due(
        &self,
        _cutoff: u64,
        _owner: String,
        _ttl_ms: u64,
    ) -> Result<Vec<TimerClaim>, DurableError> {
        Err(DurableError::Store("timer claims are not supported".into()))
    }
    async fn ack(&self, _claim: &TimerClaim) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }
    async fn nack(&self, _claim: &TimerClaim, _retry_at_unix_ms: u64) -> Result<(), DurableError> {
        Err(DurableError::Fenced)
    }
}

#[derive(Clone, Default)]
pub struct MemoryTimerStore {
    timers: Arc<RwLock<MemoryTimerState>>,
}

#[derive(Default)]
struct MemoryTimerState {
    timers: BTreeMap<String, TimerRecord>,
    claims: BTreeMap<String, TimerClaim>,
}

#[async_trait]
impl TimerStore for MemoryTimerStore {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        let mut timers = self.timers.write().await;
        if timers.timers.contains_key(&timer.timer_id) {
            return Err(DurableError::Conflict);
        }
        timers.timers.insert(timer.timer_id.clone(), timer);
        Ok(())
    }
    async fn due(&self, cutoff: u64) -> Result<Vec<TimerRecord>, DurableError> {
        let mut timers = self.timers.write().await;
        let now = now_unix_ms();
        timers.claims.retain(|_, claim| claim.expires_unix_ms > now);
        let due_ids = timers
            .timers
            .values()
            .filter(|timer| {
                timer.due_unix_ms <= cutoff && !timers.claims.contains_key(&timer.timer_id)
            })
            .map(|timer| timer.timer_id.clone())
            .collect::<Vec<_>>();
        let due = due_ids
            .into_iter()
            .filter_map(|id| timers.timers.remove(&id))
            .collect();
        Ok(due)
    }

    async fn claim_due(
        &self,
        cutoff: u64,
        owner: String,
        ttl_ms: u64,
    ) -> Result<Vec<TimerClaim>, DurableError> {
        let mut state = self.timers.write().await;
        let now = now_unix_ms();
        let expires_unix_ms = TimerClaim::expiration(&owner, ttl_ms, now)?;
        state.claims.retain(|_, claim| claim.expires_unix_ms > now);
        let due = state
            .timers
            .values()
            .filter(|timer| timer.due_unix_ms <= cutoff)
            .filter(|timer| !state.claims.contains_key(&timer.timer_id))
            .cloned()
            .collect::<Vec<_>>();
        let mut claims = Vec::with_capacity(due.len());
        for timer in due {
            let claim = TimerClaim {
                claim_id: format!("{}-{now}-{}", timer.timer_id, unique_timer_nonce()),
                timer: timer.clone(),
                owner: owner.clone(),
                expires_unix_ms,
                fencing_token: unique_timer_nonce() as u64,
            };
            state.claims.insert(timer.timer_id, claim.clone());
            claims.push(claim);
        }
        Ok(claims)
    }

    async fn ack(&self, claim: &TimerClaim) -> Result<(), DurableError> {
        let mut state = self.timers.write().await;
        let current = state
            .claims
            .get(&claim.timer.timer_id)
            .ok_or(DurableError::Conflict)?;
        if current.claim_id != claim.claim_id || current.owner != claim.owner {
            return Err(DurableError::Conflict);
        }
        if current != claim || current.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        state.claims.remove(&claim.timer.timer_id);
        state.timers.remove(&claim.timer.timer_id);
        if let Some(m) = metrics::Metrics::current() {
            m.timer_delivered(Duration::from_millis(
                now_unix_ms().saturating_sub(claim.timer.due_unix_ms),
            ));
        }
        Ok(())
    }

    async fn nack(&self, claim: &TimerClaim, retry_at_unix_ms: u64) -> Result<(), DurableError> {
        let mut state = self.timers.write().await;
        let current = state
            .claims
            .get(&claim.timer.timer_id)
            .ok_or(DurableError::Conflict)?;
        if current.claim_id != claim.claim_id || current.owner != claim.owner {
            return Err(DurableError::Conflict);
        }
        if current != claim || current.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        let timer = state
            .timers
            .get_mut(&claim.timer.timer_id)
            .ok_or(DurableError::Conflict)?;
        timer.due_unix_ms = retry_at_unix_ms;
        state.claims.remove(&claim.timer.timer_id);
        Ok(())
    }
}

fn unique_timer_nonce() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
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
pub struct DurableRuntime<S, I: ?Sized> {
    runtime: InlineRuntime,
    tenant: Option<String>,
    checkpoints: Arc<S>,
    idempotency: Arc<I>,
    idempotency_lease_ttl_ms: Option<u64>,
}

// Dropping a Tokio JoinHandle detaches its task. Tie renewal to the caller
// instead, so cancellation cannot keep a claim alive indefinitely.
struct LeaseRenewal {
    task: tokio_orchestration::task::JoinHandle<()>,
    state: Arc<LeaseState>,
}

// Serialize explicit confirmations with heartbeats. A store may shorten a
// grant on any response, so each request must use the last confirmed expiry.
struct LeaseState {
    current: Mutex<IdempotencyLease>,
    ttl_ms: u64,
    changed: tokio_orchestration::sync::Notify,
}

impl LeaseState {
    async fn confirm<I: IdempotencyStore + ?Sized>(
        &self,
        store: &I,
    ) -> Result<IdempotencyLease, DurableError> {
        let mut lease = self.current.lock().await;
        let remaining = lease.expires_unix_ms.saturating_sub(now_unix_ms());
        if remaining == 0 {
            return Err(DurableError::Fenced);
        }
        let result = tokio_orchestration::time::timeout(
            Duration::from_millis(remaining.min(self.ttl_ms)),
            store.renew_lease(&lease, self.ttl_ms),
        )
        .await;
        let now = now_unix_ms();
        match result {
            Ok(Ok(next))
                if next.key == lease.key
                    && next.token == lease.token
                    && next.expires_unix_ms > now
                    && lease.expires_unix_ms > now =>
            {
                *lease = next.clone();
                Ok(next)
            }
            other => {
                lease.expires_unix_ms = 0;
                Err(match other {
                    Ok(Err(error)) => error,
                    _ => DurableError::Fenced,
                })
            }
        }
    }

    async fn admit<I: IdempotencyStore + ?Sized>(&self, store: &I) -> Result<(), DurableError> {
        self.confirm(store).await?;
        self.changed.notify_one();
        Ok(())
    }
}

impl LeaseRenewal {
    fn start<I: IdempotencyStore + ?Sized + 'static>(
        store: Arc<I>,
        lease: IdempotencyLease,
        ttl_ms: u64,
    ) -> Self {
        let state = Arc::new(LeaseState {
            current: Mutex::new(lease),
            ttl_ms,
            changed: Default::default(),
        });
        let worker = state.clone();
        let task = tokio_orchestration::spawn(async move {
            loop {
                // Stores can grant a shorter lifetime than the requested TTL.
                let remaining = worker
                    .current
                    .lock()
                    .await
                    .expires_unix_ms
                    .saturating_sub(now_unix_ms());
                if remaining == 0 {
                    break;
                }
                let delay = (remaining.min(ttl_ms) / 2).max(1);
                tokio_orchestration::select! {
                    _ = worker.changed.notified() => continue,
                    _ = tokio_orchestration::time::sleep(Duration::from_millis(delay)) => {}
                }
                if worker.confirm(store.as_ref()).await.is_err() {
                    break;
                }
            }
        });
        Self { task, state }
    }

    // An unsolicited heartbeat exit (including a panic) ends ownership.
    // Drop the execution future without publishing a terminal cancellation.
    async fn protect<T>(
        guard: Option<&mut Self>,
        lease: &IdempotencyLease,
        cancellation: &CancellationHandle,
        run_id: &str,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, RuntimeError> {
        let result = match guard {
            Some(guard) => tokio_orchestration::select! {
                biased;
                _ = &mut guard.task => None,
                output = work => Some(output),
            },
            None => lease.within_grant(work).await,
        };
        result.ok_or_else(|| {
            cancellation.cancel();
            RuntimeError::Unknown {
                node: run_id.to_owned(),
                operation_id: format!("{run_id}:in-flight"),
                reason: "idempotency lease lost during execution".into(),
            }
        })
    }

    async fn release<I: IdempotencyStore + ?Sized>(
        guard: Option<Self>,
        store: &I,
        lease: &IdempotencyLease,
    ) {
        if let Some(guard) = guard {
            guard.cancel();
            let current = guard.state.current.lock().await;
            let remaining = current.expires_unix_ms.saturating_sub(now_unix_ms());
            if remaining > 0 {
                let _ = tokio_orchestration::time::timeout(
                    Duration::from_millis(remaining.min(guard.state.ttl_ms)),
                    store.release_lease(&current),
                )
                .await;
            }
        } else {
            let _ = lease.within_grant(store.release_lease(lease)).await;
        }
    }

    // The checkpoint has already committed. On an ambiguous write, leave
    // ownership to expire and let an exact retry reconcile the receipt.
    async fn publish<I: IdempotencyStore + ?Sized>(
        mut guard: Option<Self>,
        store: &I,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), RuntimeError> {
        let run = result.run_id.clone();
        let unknown = |reason: String| RuntimeError::Unknown {
            node: run.clone(),
            operation_id: format!("{run}:in-flight"),
            reason,
        };
        let write = if let Some(active) = guard.as_mut() {
            // Let an outstanding heartbeat finish before switching to the
            // last confirmation. Only our own shutdown counts as success.
            let current = active.state.current.lock().await;
            active.cancel();
            if !matches!((&mut active.task).await, Err(error) if error.is_cancelled()) {
                return Err(unknown("lease lost before receipt commit".into()));
            }
            drop(current);
            let current = active
                .state
                .confirm(store)
                .await
                .map_err(|error| unknown(error.to_string()))?;
            let remaining = current.expires_unix_ms.saturating_sub(now_unix_ms());
            if remaining == 0 {
                return Err(unknown("lease expired before receipt commit".into()));
            }
            tokio_orchestration::time::timeout(
                Duration::from_millis(remaining.min(active.state.ttl_ms)),
                store.put_lease(&current, result),
            )
            .await
            .map_err(|_| unknown("receipt commit timed out".into()))?
        } else {
            lease
                .within_grant(store.put_lease(lease, result))
                .await
                .ok_or_else(|| unknown("lease expired before receipt confirmation".into()))?
        };
        match write {
            Ok(()) => Ok(()),
            Err(DurableError::Unknown {
                operation_id,
                reason,
            }) => Err(RuntimeError::Unknown {
                node: run,
                operation_id,
                reason,
            }),
            Err(error) => {
                Self::release(guard, store, lease).await;
                Err(RuntimeError::NodeFailed {
                    node: run,
                    message: error.to_string(),
                })
            }
        }
    }

    fn cancel(&self) {
        self.task.abort();
    }
}

impl Drop for LeaseRenewal {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl<S, I> DurableRuntime<S, I>
where
    S: CheckpointStore + 'static,
    I: IdempotencyStore + ?Sized + 'static,
{
    pub fn new(runtime: InlineRuntime, checkpoints: Arc<S>, idempotency: Arc<I>) -> Self {
        Self {
            runtime,
            tenant: None,
            checkpoints,
            idempotency,
            idempotency_lease_ttl_ms: None,
        }
    }

    /// Pin an authenticated tenant. Supply stores scoped to this same tenant.
    pub fn with_tenant(mut self, tenant: &str) -> Result<Self, RuntimeError> {
        if tenant.trim().is_empty()
            || tenant.len() > 1024
            || tenant.chars().any(char::is_control)
            || self.tenant.as_deref().is_some_and(|old| old != tenant)
        {
            return Err(RuntimeError::InvalidInput("invalid durable tenant".into()));
        }
        self.tenant = Some(tenant.into());
        Ok(self)
    }

    fn check_tenant(&self, cp: &RunCheckpoint) -> Result<(), RuntimeError> {
        if let Some(tenant) = &self.tenant {
            if cp.admission.as_ref().map(|a| &a.context.tenant_id) != Some(tenant) {
                return Err(RuntimeError::InvalidInput("durable tenant mismatch".into()));
            }
        }
        Ok(())
    }

    /// Without renewal, the original grant bounds execution and publication.
    /// Expiry during execution returns Unknown and leaves the checkpoint for recovery.
    /// Enables automatic renewal for long-running idempotent work. Renewal is
    /// attempted at half the remaining lease lifetime, capped at half the
    /// configured TTL. Ownership is checked again before committing a result.
    pub fn with_idempotency_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.idempotency_lease_ttl_ms = Some(ttl_ms.max(2));
        self
    }

    async fn check_checkpoint_identity(
        &self,
        run: &str,
        cp: &RunCheckpoint,
    ) -> Result<(), RuntimeError> {
        self.check_tenant(cp)?;
        if cp.run_id != run {
            return Err(RuntimeError::NodeFailed {
                node: run.into(),
                message: "checkpoint belongs to a different run".into(),
            });
        }
        self.runtime.check_live_checkpoint(cp).await?;
        self.runtime.validate_checkpoint(cp)
    }

    // A resolution key may hold a progress snapshot. Only the matching
    // checkpoint can establish that this run has a terminal result.
    async fn replay_cached(
        &self,
        key: &str,
        run: &str,
        resolution: Option<&ResolutionIdentity>,
    ) -> Result<Option<RunResult>, RuntimeError> {
        let fail = |message: String| RuntimeError::NodeFailed {
            node: run.into(),
            message,
        };
        let Some(cached) = self
            .idempotency
            .get(key)
            .await
            .map_err(|e| fail(e.to_string()))?
        else {
            return Ok(None);
        };
        if resolution.is_some() && cached.run_id != run {
            return Err(RuntimeError::InvalidInput(
                "resolution key belongs to another run".into(),
            ));
        }
        let cp = self
            .checkpoints
            .load(&cached.run_id)
            .await
            .map_err(|e| fail(e.to_string()))?
            .ok_or_else(|| {
                fail("idempotency result has no checkpoint to establish its flow".into())
            })?;
        self.check_checkpoint_identity(&cached.run_id, &cp).await?;
        if let Some(identity) = resolution {
            if !identity.committed(&cp)? {
                return Err(RuntimeError::InvalidInput(
                    "unverified resolution key".into(),
                ));
            }
        } else {
            Self::check_start_key(&cp, key)?;
        }
        if cp.completed {
            return checkpoint_result(cp)
                .map(Some)
                .ok_or_else(|| fail("completed checkpoint has no output".into()));
        }
        if cached.run_id != run {
            return Err(fail("idempotency key belongs to another active run".into()));
        }
        Err(checkpoint_blocked_error(&cp)
            .unwrap_or_else(|| fail("idempotency key has an active non-terminal result".into())))
    }

    fn check_start_key(cp: &RunCheckpoint, key: &str) -> Result<(), RuntimeError> {
        if cp.admission.as_ref().is_some_and(|a| {
            !a.resolution_digests.is_empty()
                && a.resolution_digests
                    .contains_key(&ResolutionIdentity::key_digest(key))
        }) {
            return Err(RuntimeError::InvalidInput(
                "key already used for resolution".into(),
            ));
        }
        Ok(())
    }

    fn start_idempotency_lease_renewal(&self, lease: &IdempotencyLease) -> Option<LeaseRenewal> {
        Some(LeaseRenewal::start(
            self.idempotency.clone(),
            lease.clone(),
            self.idempotency_lease_ttl_ms?,
        ))
    }

    pub fn with_event_store(mut self, event_store: Arc<dyn EventStore>) -> Self {
        self.runtime = self.runtime.clone().with_event_store(event_store.clone());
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
        if let Some(result) = self.replay_cached(&key, &run_id, None).await? {
            return Ok(result);
        }
        let Some(lease) = IdempotencyLease::acquire(self.idempotency.as_ref(), &key)
            .await
            .map_err(|e| RuntimeError::NodeFailed {
                node: run_id.clone(),
                message: e.to_string(),
            })?
        else {
            return self
                .replay_cached(&key, &run_id, None)
                .await?
                .ok_or_else(|| RuntimeError::NodeFailed {
                    node: run_id,
                    message: "idempotency key is already in flight".into(),
                });
        };
        let mut renewal_stop = self.start_idempotency_lease_renewal(&lease);
        let state = renewal_stop.as_ref().map(|guard| guard.state.clone());
        let cancellation = CancellationHandle::new();
        let execution = async {
            let fail = |error: DurableError| RuntimeError::NodeFailed {
                node: run_id.clone(),
                message: error.to_string(),
            };
            let checkpoint = self.checkpoints.load(&run_id).await.map_err(fail)?;
            if let Some(cp) = &checkpoint {
                self.check_checkpoint_identity(&run_id, cp).await?;
                Self::check_start_key(cp, &key)?;
            }
            lease
                .admit(state.as_deref(), self.idempotency.as_ref())
                .await
                .map_err(fail)?;
            match checkpoint {
                Some(checkpoint) if checkpoint.completed => checkpoint_result(checkpoint)
                    .ok_or_else(|| RuntimeError::NodeFailed {
                        node: run_id.clone(),
                        message: "completed checkpoint has no output".into(),
                    }),
                Some(checkpoint) => match checkpoint.status.clone() {
                    status @ (CheckpointStatus::Failed { .. } | CheckpointStatus::Cancelled) => {
                        Err(status.terminal_error(&run_id).expect("terminal failure"))
                    }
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
                    CheckpointStatus::Paused => Err(RuntimeError::Paused(run_id.clone())),
                    CheckpointStatus::InFlight { .. } | CheckpointStatus::InProgress => {
                        self.runtime
                            .resume_from_checkpoint(
                                checkpoint,
                                &cancellation,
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
                None => self
                    .runtime
                    .run_internal(
                        run_id.clone(),
                        input,
                        &cancellation,
                        false,
                        None,
                        Some(self.checkpoints.clone()),
                        None,
                        None,
                        self.tenant.as_ref().map(|tenant| RunContextOverrides {
                            tenant_id: tenant.clone(),
                            ..Default::default()
                        }),
                        None,
                    )
                    .await
                    .map(|(result, _)| result),
            }
        };
        let result = LeaseRenewal::protect(
            renewal_stop.as_mut(),
            &lease,
            &cancellation,
            &run_id,
            execution,
        )
        .await?;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                LeaseRenewal::release(renewal_stop, self.idempotency.as_ref(), &lease).await;
                return Err(error);
            }
        };
        LeaseRenewal::publish(
            renewal_stop,
            self.idempotency.as_ref(),
            &lease,
            result.clone(),
        )
        .await?;
        Ok(result)
    }

    pub async fn checkpoint(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        let result = self.checkpoints.load(run_id).await?;
        if let Some(cp) = &result {
            self.check_tenant(cp).map_err(|_| DurableError::Conflict)?;
            self.runtime
                .check_live_checkpoint(cp)
                .await
                .map_err(|e| DurableError::Store(e.to_string()))?;
        }
        Ok(result)
    }

    /// Accepts an externally reconciled result for a waiting or unknown node.
    /// Supply the recorded operation and a key distinct from any start key.
    /// Retries must retain the same run, operation and output. A committed
    /// retry returns the current state of that run. A legacy cache entry
    /// without a matching checkpoint intent requires manual reconciliation.
    pub async fn resolve(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        operation_id: impl Into<String>,
        output: OrchestrationValue,
    ) -> Result<RunResult, RuntimeError> {
        self.resolve_inner(
            idempotency_key.into(),
            run_id.into(),
            operation_id.into(),
            None,
            output,
            ResolutionScope::default(),
        )
        .await
    }

    /// Resolve one step, retaining the same idempotency protocol as `resolve`.
    /// Use a different idempotency key for each distinct resolution command.
    pub async fn resolve_step(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        resolution: StepResolution,
    ) -> Result<RunResult, RuntimeError> {
        self.resolve_inner(
            idempotency_key.into(),
            run_id.into(),
            resolution.operation_id,
            Some(resolution.step_id),
            resolution.output,
            ResolutionScope::default(),
        )
        .await
    }

    async fn resolve_inner(
        &self,
        idempotency_key: String,
        run_id: String,
        operation_id: String,
        step_id: Option<String>,
        output: OrchestrationValue,
        scope: ResolutionScope<'_>,
    ) -> Result<RunResult, RuntimeError> {
        let identity = ResolutionIdentity::new(
            &idempotency_key,
            &run_id,
            &operation_id,
            step_id.as_deref(),
            &output,
            &scope,
        )?;
        if let Some(result) = self
            .replay_cached(&idempotency_key, &run_id, Some(&identity))
            .await?
        {
            return Ok(result);
        }
        let Some(lease) = IdempotencyLease::acquire(self.idempotency.as_ref(), &idempotency_key)
            .await
            .map_err(|error| RuntimeError::NodeFailed {
                node: run_id.clone(),
                message: error.to_string(),
            })?
        else {
            return self
                .replay_cached(&idempotency_key, &run_id, Some(&identity))
                .await?
                .ok_or_else(|| RuntimeError::NodeFailed {
                    node: run_id,
                    message: "resolution key is already in flight".into(),
                });
        };
        let mut renewal_stop = self.start_idempotency_lease_renewal(&lease);
        let state = renewal_stop.as_ref().map(|guard| guard.state.clone());
        let cancellation = CancellationHandle::new();
        let fail = |error: DurableError| RuntimeError::NodeFailed {
            node: run_id.clone(),
            message: error.to_string(),
        };
        // Keep every fallible read and admission check inside this scope so
        // that errors cannot leave an abandoned lease behind.
        let outcome = async {
            let load = || async {
                let cp = self
                    .checkpoints
                    .load(&run_id)
                    .await
                    .map_err(&fail)?
                    .ok_or_else(|| RuntimeError::NodeFailed {
                        node: run_id.clone(),
                        message: "no checkpoint exists for resolution".into(),
                    })?;
                self.check_checkpoint_identity(&run_id, &cp).await?;
                Ok::<_, RuntimeError>(cp)
            };
            let checkpoint = load().await?;
            // A previous CAS may have committed just before the cache write failed.
            // Only an exact committed retry can bypass the original revision check.
            let saved = if identity.committed(&checkpoint)? {
                checkpoint
            } else {
                if scope
                    .expected_version
                    .is_some_and(|v| v != checkpoint.checkpoint_version)
                {
                    return Err(RuntimeError::InvalidInput(
                        "stale resolution checkpoint".into(),
                    ));
                }
                checkpoint.resolution_index(&operation_id, step_id.as_deref())?;
                lease
                    .admit(state.as_deref(), self.idempotency.as_ref())
                    .await
                    .map_err(&fail)?;
                match self
                    .runtime
                    .resume_resolution(
                        checkpoint,
                        operation_id,
                        ResolutionRequest::Output {
                            step_id,
                            value: output,
                            identity: Some(identity.clone()),
                        },
                        &cancellation,
                        false,
                        self.checkpoints.clone(),
                        None,
                    )
                    .await
                {
                    Ok(result) => return Ok((result, None)),
                    Err(error @ (RuntimeError::Waiting { .. } | RuntimeError::Unknown { .. })) => {
                        let progress = load().await?;
                        if !identity.committed(&progress)? {
                            return Err(error);
                        }
                        progress
                    }
                    Err(error) => return Err(error),
                }
            };
            match checkpoint_blocked_error(&saved) {
                None if saved.completed && saved.output.is_some() => {
                    Ok((checkpoint_progress_result(saved), None))
                }
                Some(blocked @ (RuntimeError::Waiting { .. } | RuntimeError::Unknown { .. })) => {
                    Ok((checkpoint_progress_result(saved), Some(blocked)))
                }
                Some(error) => Err(error),
                None => Err(RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "resolution committed but run still active".into(),
                }),
            }
        };
        let outcome = LeaseRenewal::protect(
            renewal_stop.as_mut(),
            &lease,
            &cancellation,
            &run_id,
            outcome,
        )
        .await?;
        match outcome {
            Ok((result, blocked)) => {
                LeaseRenewal::publish(
                    renewal_stop,
                    self.idempotency.as_ref(),
                    &lease,
                    result.clone(),
                )
                .await?;
                blocked.map_or(Ok(result), Err)
            }
            Err(error) => {
                LeaseRenewal::release(renewal_stop, self.idempotency.as_ref(), &lease).await;
                Err(error)
            }
        }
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

fn checkpoint_progress_result(checkpoint: RunCheckpoint) -> RunResult {
    RunResult {
        run_id: checkpoint.run_id,
        output: checkpoint
            .output
            .unwrap_or_else(|| checkpoint.state.value.clone()),
        state: checkpoint.state,
        steps: checkpoint.steps,
        events: checkpoint.events,
    }
}

fn checkpoint_blocked_error(checkpoint: &RunCheckpoint) -> Option<RuntimeError> {
    match &checkpoint.status {
        CheckpointStatus::Failed { .. } | CheckpointStatus::Cancelled => {
            checkpoint.status.terminal_error(&checkpoint.run_id)
        }
        CheckpointStatus::Waiting { node_id, wait } => Some(RuntimeError::Waiting {
            node: node_id.clone(),
            wait: wait.clone(),
        }),
        CheckpointStatus::Unknown {
            node_id,
            operation_id,
            reason,
        } => Some(RuntimeError::Unknown {
            node: node_id.clone(),
            operation_id: operation_id.clone(),
            reason: reason.clone(),
        }),
        CheckpointStatus::InFlight { node_ids } => Some(RuntimeError::Unknown {
            node: node_ids
                .first()
                .cloned()
                .unwrap_or_else(|| checkpoint.run_id.clone()),
            operation_id: format!("{}:in-flight", checkpoint.run_id),
            reason: "execution was interrupted before a durable result was recorded".into(),
        }),
        CheckpointStatus::Paused => Some(RuntimeError::Paused(checkpoint.run_id.clone())),
        CheckpointStatus::InProgress | CheckpointStatus::Completed => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn make_checkpoint(
    admission: &RunBudget,
    run_id: &str,
    flow: &FlowDefinition,
    input: &OrchestrationValue,
    state: &RunState,
    pending: &PendingInputs,
    completed_nodes: &BTreeSet<String>,
    terminal: &[(String, OrchestrationValue)],
    events: &[OrchestrationEvent],
    steps: u32,
    fencing_token: u64,
    active_nodes: Vec<ActiveNode>,
    status: CheckpointStatus,
    output: Option<OrchestrationValue>,
) -> RunCheckpoint {
    let mut snapshot = admission.checkpoint(steps);
    snapshot.pending_routes.clone_from(&pending.routes);
    snapshot.loops.clone_from(&pending.loops.state);
    snapshot.joins.clone_from(&pending.joins);
    snapshot
        .child_reservations
        .retain(|step, _| active_nodes.iter().any(|a| &a.context.step_id == step));
    snapshot
        .operations
        .retain(|step, _| active_nodes.iter().any(|a| &a.context.step_id == step));
    RunCheckpoint {
        admission: Some(snapshot),
        run_id: run_id.to_owned(),
        flow_id: flow.id.clone(),
        flow_version: flow.version,
        state: state.clone(),
        checkpoint_version: 0,
        fencing_token,
        output,
        steps,
        completed: matches!(status, CheckpointStatus::Completed),
        input: Some(input.clone()),
        pending: pending.values.clone(),
        completed_nodes: completed_nodes.clone(),
        terminal: terminal.to_vec(),
        events: events.to_vec(),
        active_nodes,
        status,
    }
}

async fn persist_checkpoint(
    store: &Arc<CheckpointWriter>,
    mut checkpoint: RunCheckpoint,
    revision: &mut u64,
) -> Result<(), RuntimeError> {
    let expected = *revision;
    checkpoint.checkpoint_version = expected.saturating_add(1);
    store.persist(checkpoint, expected).await?;
    *revision = expected.saturating_add(1);
    Ok(())
}

#[derive(Clone, Default)]
pub struct NodeRegistry {
    reducers: Arc<BTreeMap<String, join::Binding>>,
    catalog: Option<Arc<DeploymentCatalog>>,
    executors: Arc<HashMap<String, Arc<dyn NodeExecutor>>>,
    commands: Option<Arc<dyn ApplicationCommandHandler>>,
}

/// Extension point for peer applications. Applications own their node kinds
/// and configuration while the runtime owns scheduling and lifecycle.
pub trait OrchestrationApplication: Send + Sync {
    fn application_id(&self) -> &str;
    fn register_nodes(&self, registry: &mut NodeRegistry) -> Result<(), RuntimeError>;
}

impl NodeRegistry {
    /// Bind application-specific input handling alongside the node executors
    /// that own the corresponding stores.
    pub fn with_application_commands(
        mut self,
        handler: Arc<dyn ApplicationCommandHandler>,
    ) -> Self {
        self.commands = Some(handler);
        self
    }

    pub fn register(
        &mut self,
        kind: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Result<(), RuntimeError> {
        let kind = kind.into();
        if self.catalog.is_some() {
            return Err(RuntimeError::InvalidInput(
                "use the deployment catalog to register versions".into(),
            ));
        }
        if self.executors.contains_key(&kind) {
            return Err(RuntimeError::NodeFailed {
                node: kind,
                message: "duplicate node kind registration".into(),
            });
        }
        Arc::make_mut(&mut self.executors).insert(kind, executor);
        Ok(())
    }

    /// Install or replace a binding when assembling a registry, for example
    /// to replace an inline timer with a durable one. Use `register` to reject duplicates.
    /// Unversioned bindings never override a deployment catalog.
    pub fn with_executor(
        mut self,
        kind: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Self {
        Arc::make_mut(&mut self.executors).insert(kind.into(), executor);
        self
    }

    fn get(&self, kind: &str) -> Option<Arc<dyn NodeExecutor>> {
        self.executors.get(kind).cloned()
    }
}

#[derive(Clone)]
pub struct CancellationHandle {
    sender: watch::Sender<bool>,
    pause_sender: watch::Sender<bool>,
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
            pause_sender: watch::channel(false).0,
        }
    }

    pub fn cancel(&self) {
        self.sender.send_replace(true);
        self.pause_sender.send_replace(false);
    }

    pub fn is_cancelled(&self) -> bool {
        *self.sender.borrow()
    }

    /// Requests a cooperative pause at the next runtime scheduling boundary.
    /// The current node is allowed to finish so an in-flight side effect is
    /// never silently converted into a resumable checkpoint.
    pub fn pause(&self) {
        if !self.is_cancelled() {
            self.pause_sender.send_replace(true);
        }
    }

    pub fn resume(&self) {
        self.pause_sender.send_replace(false);
    }

    pub fn is_paused(&self) -> bool {
        *self.pause_sender.borrow()
    }

    /// Observe local pause requests without sharing the handle used by a
    /// leased run with other runs owned by the same caller.
    pub fn subscribe_pause(&self) -> watch::Receiver<bool> {
        self.pause_sender.subscribe()
    }

    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.sender.subscribe()
    }

    /// Wait until cancellation is true without missing a cancellation that
    /// happened before the receiver was created.
    pub async fn cancelled(&self) {
        let mut receiver = self.sender.subscribe();
        let _ = receiver.wait_for(|cancelled| *cancelled).await;
    }

    /// Wait until a pause request is cleared. A caller should also select on
    /// `cancelled()` so a cancelled paused run does not remain suspended.
    pub async fn resumed(&self) {
        let mut receiver = self.pause_sender.subscribe();
        let _ = receiver.wait_for(|paused| !*paused).await;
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

/// Public control-plane identifiers.  They are aliases on purpose so HTTP,
/// Actor, Scheme and Rust frontends can share one wire shape without pulling
/// a transport crate into the runtime.
pub type TenantId = String;
pub type RuntimeId = String;
pub type RunId = String;
pub type IdempotencyKey = String;
pub type OperationId = String;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RunStatus {
    #[default]
    Accepted,
    Running,
    Waiting,
    Unknown,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunRequest {
    pub request_id: String,
    pub tenant_id: TenantId,
    pub application_id: String,
    pub runtime_id: RuntimeId,
    pub flow_id: String,
    pub flow_version: u64,
    pub run_id: Option<RunId>,
    pub input: OrchestrationValue,
    pub metadata: Metadata,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    pub budget: BudgetSnapshot,
    pub capabilities: CapabilitySet,
    pub priority: i32,
    pub idempotency_key: Option<IdempotencyKey>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunAccepted {
    pub run_id: RunId,
    pub status: RunStatus,
    pub checkpoint_version: u64,
    pub event_sequence: u64,
    pub deduplicated: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExternalEvent {
    pub event_id: String,
    pub tenant_id: TenantId,
    pub event_type: String,
    pub correlation_key: String,
    pub payload: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum HumanTaskDecision {
    Approve { output: OrchestrationValue },
    Reject { output: OrchestrationValue },
    Cancel,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RunCommand {
    Start(RunRequest),
    Cancel {
        run_id: RunId,
        reason: String,
    },
    Pause {
        run_id: RunId,
        reason: String,
    },
    Resume {
        run_id: RunId,
    },
    Resolve {
        run_id: RunId,
        operation_id: OperationId,
        output: OrchestrationValue,
        idempotency_key: IdempotencyKey,
    },
    AcceptExternalEvent {
        run_id: RunId,
        event: ExternalEvent,
    },
    CompleteHumanTask {
        task_id: String,
        decision: HumanTaskDecision,
    },
    CompleteHumanTaskAtVersion {
        run_id: RunId,
        task_id: String,
        expected_version: u64,
        decision: HumanTaskDecision,
    },
    /// Resolve a specific step at the inspected checkpoint revision. The
    /// command envelope supplies the replay identity.
    ResolveStep {
        run_id: RunId,
        expected_version: u64,
        resolution: StepResolution,
    },
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CommandEnvelope {
    pub command_id: String,
    pub tenant_id: TenantId,
    pub actor_id: String,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    pub command: RunCommand,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CommandResult {
    pub command_id: String,
    pub run_id: RunId,
    /// An accepted control signal says nothing about completion. Query
    /// [`OrchestrationControlPlane::inspect`] for the committed run state.
    pub status: RunStatus,
    pub checkpoint_version: u64,
    pub event_sequence: u64,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StructuredError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ActiveNodeInspection {
    pub node_id: String,
    pub step_id: String,
    pub outcome: ActiveNodeOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LeaseSnapshot {
    pub owner: String,
    pub fencing_token: u64,
    pub expires_unix_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DispatchInspection {
    /// One-based position of the first eligible item within this tenant.
    pub queue_position: Option<u64>,
    /// Live run-level lease at read time, possibly newer than the checkpoint.
    pub lease: Option<LeaseSnapshot>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunInspection {
    pub checkpoint: RunCheckpoint,
    pub active_nodes: Vec<ActiveNodeInspection>,
    pub recent_events: Vec<OrchestrationEvent>,
    pub queue_position: Option<u64>,
    pub lease: Option<LeaseSnapshot>,
    pub last_error: Option<StructuredError>,
}

#[derive(Debug, Error)]
pub enum ControlPlaneError {
    #[error("control-plane outcome unknown for command {0}")]
    OutcomeUnknown(String),
    #[error("control-plane command rejected: {0}")]
    Rejected(String),
    #[error("control-plane command timed out")]
    DeadlineExceeded,
    #[error("control-plane run not found: {0}")]
    RunNotFound(String),
    #[error("control-plane idempotency conflict: {0}")]
    IdempotencyConflict(String),
    #[error("control-plane durable error: {0}")]
    Durable(String),
}

/// Application-owned inbox and task admission. Only return success once the
/// corresponding store accepts the command. Acceptance does not resume a run.
#[async_trait]
pub trait ApplicationCommandHandler: Send + Sync {
    async fn task_run_id(&self, tenant: &str, task_id: &str) -> Result<RunId, ControlPlaneError>;

    async fn accept(
        &self,
        command: &CommandEnvelope,
        checkpoint: &RunCheckpoint,
        runtime: &InlineRuntime,
    ) -> Result<(), ControlPlaneError>;

    /// Verify a caller-supplied resolution against the application's records.
    /// A reservation is owned by this attempt only, never by a competing CAS.
    async fn prepare_resolution(
        &self,
        active: &ActiveNode,
        output: &OrchestrationValue,
    ) -> Result<Option<Box<dyn ResolutionReceipt>>, RuntimeError>;
}

#[async_trait]
pub trait ResolutionReceipt: Send {
    fn input_event_type(&self) -> Option<&str> {
        None
    }

    fn input_receipt_id(&self) -> Option<String> {
        None
    }

    /// Called only after the resolved checkpoint was committed. Unconfirmed
    /// claims remain recoverable by their store's expiry protocol.
    async fn acknowledge(self: Box<Self>) -> Result<(), RuntimeError>;
}

/// Transport-neutral command and inspection boundary.  Implementations must
/// use durable state as the source of truth for inspection and command
/// deduplication.
#[async_trait]
pub trait OrchestrationControlPlane: Send + Sync {
    async fn submit(&self, command: CommandEnvelope) -> Result<CommandResult, ControlPlaneError>;
    async fn inspect(
        &self,
        tenant_id: &str,
        run_id: &str,
    ) -> Result<RunInspection, ControlPlaneError>;
    async fn events(
        &self,
        tenant_id: &str,
        run_id: &str,
        after_sequence: u64,
        limit: usize,
    ) -> Result<Vec<OrchestrationEvent>, ControlPlaneError>;
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkerDescriptor {
    pub worker_id: String,
    pub runtime_ids: BTreeSet<String>,
    pub node_kinds: BTreeSet<String>,
    pub resource_classes: BTreeSet<String>,
    pub max_concurrency: u32,
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorkItem {
    pub work_id: String,
    pub tenant_id: TenantId,
    pub run_id: RunId,
    pub checkpoint_version: u64,
    pub node: NodeSpec,
    pub context: NodeContext,
    pub fencing_token: u64,
    pub lease_expires_unix_ms: u64,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorkResult {
    pub work_id: String,
    pub run_id: RunId,
    pub expected_checkpoint_version: u64,
    pub fencing_token: u64,
    pub outcome: NodeOutcome,
    pub events: Vec<OrchestrationEvent>,
    pub usage: BudgetDelta,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BudgetDelta {
    pub steps: u32,
    pub wall_time_ms: u64,
}

#[derive(Debug, Error)]
pub enum WorkerError {
    #[error("worker transaction outcome unknown, reconcile before retry: {0}")]
    OutcomeUnknown(String),
    #[error("worker queue rejected request: {0}")]
    Rejected(String),
    #[error("worker item is not owned by this lease")]
    StaleWorker,
    #[error("worker queue store failed: {0}")]
    Store(String),
}

#[async_trait]
pub trait WorkerQueue: Send + Sync {
    async fn poll(
        &self,
        descriptor: &WorkerDescriptor,
        limit: usize,
    ) -> Result<Vec<WorkItem>, WorkerError>;
    async fn ack(&self, work_id: &str, fencing_token: u64) -> Result<(), WorkerError>;
    async fn nack(
        &self,
        work_id: &str,
        fencing_token: u64,
        reason: String,
    ) -> Result<(), WorkerError>;

    /// Extends an active worker lease and returns the updated work item.
    /// Implementations must reject expired or superseded fencing tokens.
    async fn renew(
        &self,
        work_id: &str,
        fencing_token: u64,
        ttl_ms: u64,
    ) -> Result<WorkItem, WorkerError> {
        let _ = (work_id, fencing_token, ttl_ms);
        Err(WorkerError::Rejected(
            "worker queue does not support lease renewal".into(),
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RetentionPolicy {
    pub event_days: u32,
    pub checkpoint_days: u32,
    pub outbox_days: u32,
    pub unknown_days: u32,
    pub audit_days: u32,
    pub archive_uri: Option<String>,
}

struct QueuedWork {
    item: WorkItem,
    claimed_by: Option<String>,
}

impl QueuedWork {
    fn available(&self, now: u64) -> bool {
        self.item
            .context
            .deadline_unix_ms
            .is_none_or(|until| until > now)
            && (self.claimed_by.is_none() || self.item.lease_expires_unix_ms <= now)
    }

    fn expiry(&self, now: u64, ttl_ms: u64) -> u64 {
        now.saturating_add(ttl_ms.max(1))
            .min(self.item.context.deadline_unix_ms.unwrap_or(u64::MAX))
    }
}

#[derive(Default)]
struct MemoryWorkState {
    items: Vec<QueuedWork>,
    last_fence: u64,
}

impl MemoryWorkState {
    fn owned(&self, id: &str, token: u64, now: u64) -> Result<usize, WorkerError> {
        self.items
            .iter()
            .position(|entry| {
                entry.item.work_id == id
                    && entry.claimed_by.is_some()
                    && entry.item.fencing_token == token
                    && entry.item.lease_expires_unix_ms > now
            })
            .ok_or(WorkerError::StaleWorker)
    }
}

/// In-process work queue. The work entry is also the lease record. Operations
/// never suspend between validating a fence and changing the corresponding item.
#[derive(Clone)]
pub struct MemoryWorkerQueue {
    queue: Arc<Mutex<MemoryWorkState>>,
    lease_ttl_ms: u64,
}

impl Default for MemoryWorkerQueue {
    fn default() -> Self {
        Self {
            queue: Arc::default(),
            lease_ttl_ms: 30_000,
        }
    }
}

impl MemoryWorkerQueue {
    /// Configures the default lease duration used by `poll`.
    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms.max(1);
        self
    }

    async fn inspect_bound(
        &self,
        scope: &DurableNamespace,
        revision: u64,
        fence: u64,
        entries: &HashMap<String, RunCheckpoint>,
        tenants: &HashMap<String, String>,
    ) -> Result<DispatchInspection, DurableError> {
        feed::check_scope(scope, &scope.run_id)?;
        if tenants.get(&scope.run_id) != Some(&scope.tenant_id)
            || !entries.get(&scope.run_id).is_some_and(|cp| {
                cp.checkpoint_version == revision
                    && cp.fencing_token == fence
                    && cp.matches_run_scope(
                        &scope.application_id,
                        &scope.runtime_id,
                        &scope.tenant_id,
                        &scope.run_id,
                    )
            })
        {
            return Err(DurableError::Conflict);
        }
        let queue = self.queue.lock().await;
        let now = now_unix_ms();
        let position = queue
            .items
            .iter()
            .filter(|entry| entry.available(now))
            .map(|entry| &entry.item)
            .filter(|item| {
                let ctx = &item.context;
                ctx.application_id == scope.application_id
                    && ctx.runtime_id == scope.runtime_id
                    && item.tenant_id == scope.tenant_id
                    && ctx.tenant_id == scope.tenant_id
                    && ctx.run_id == item.run_id
                    && tenants.get(&item.run_id) == Some(&scope.tenant_id)
                    && entries.get(&item.run_id).is_some_and(|cp| {
                        cp.checkpoint_version == item.checkpoint_version
                            && !cp.completed
                            && cp.flow_version == ctx.flow_version
                            && matches!(&cp.status, CheckpointStatus::InFlight { node_ids } if node_ids.contains(&item.node.id))
                            && cp.active_nodes.iter().any(|n| {
                                matches!(n.outcome, ActiveNodeOutcome::InFlight)
                                    && n.node == item.node
                                    && n.context == *ctx
                            })
                    })
            })
            .position(|item| item.run_id == scope.run_id);
        Ok(DispatchInspection {
            queue_position: position.map(|n| n as u64 + 1),
            lease: None,
        })
    }

    /// Both gauges use the same queue snapshot and clock sample as polling.
    pub async fn sample_metrics(&self, meter: &metrics::Metrics) {
        let queue = self.queue.lock().await;
        let now = now_unix_ms();
        let active = queue
            .items
            .iter()
            .filter(|entry| entry.item.lease_expires_unix_ms > now)
            .filter_map(|entry| entry.claimed_by.as_ref())
            .collect::<BTreeSet<_>>();
        let depth = queue
            .items
            .iter()
            .filter(|entry| entry.available(now))
            .count();
        meter.set_queue(depth as u64, active.len() as u64);
    }

    /// Expired work cannot be admitted. A deadline is the last possible
    /// lease boundary, including after a nack or worker takeover.
    pub async fn enqueue(&self, item: WorkItem) -> Result<(), WorkerError> {
        let mut queue = self.queue.lock().await;
        if item
            .context
            .deadline_unix_ms
            .is_some_and(|until| until <= now_unix_ms())
        {
            return Err(WorkerError::Rejected("work deadline elapsed".into()));
        }
        if queue
            .items
            .iter()
            .any(|entry| entry.item.work_id == item.work_id)
        {
            return Err(WorkerError::Rejected("work id already exists".into()));
        }
        queue.items.push(QueuedWork {
            item,
            claimed_by: None,
        });
        Ok(())
    }
}

#[async_trait]
impl WorkerQueue for MemoryWorkerQueue {
    async fn poll(
        &self,
        descriptor: &WorkerDescriptor,
        limit: usize,
    ) -> Result<Vec<WorkItem>, WorkerError> {
        if descriptor.worker_id.trim().is_empty() || descriptor.max_concurrency == 0 {
            return Err(WorkerError::Rejected(
                "worker id and max_concurrency are required".into(),
            ));
        }
        let mut queue = self.queue.lock().await;
        let now = now_unix_ms();
        let mut lost = 0;
        let mut active = 0;
        queue.items.retain_mut(|entry| {
            if entry.claimed_by.is_some() && entry.item.lease_expires_unix_ms <= now {
                entry.claimed_by = None;
                lost += 1;
            }
            if entry.claimed_by.as_ref() == Some(&descriptor.worker_id) {
                active += 1;
            }
            entry
                .item
                .context
                .deadline_unix_ms
                .is_none_or(|until| until > now)
        });
        if lost > 0 {
            if let Some(m) = metrics::Metrics::current() {
                m.lease_lost(lost);
            }
        }
        let capacity = (descriptor.max_concurrency as usize)
            .saturating_sub(active)
            .min(limit);
        let selected = queue
            .items
            .iter()
            .enumerate()
            .filter(|(_, entry)| {
                entry.available(now)
                    && (descriptor.runtime_ids.is_empty()
                        || descriptor
                            .runtime_ids
                            .contains(&entry.item.context.runtime_id))
                    && (descriptor.node_kinds.is_empty()
                        || descriptor.node_kinds.contains(&entry.item.node.kind))
            })
            .take(capacity)
            .map(|(idx, _)| idx)
            .collect::<Vec<_>>();
        // Refuse an exhausted token range before claiming any part of a batch.
        let first = queue.last_fence;
        queue.last_fence = first
            .checked_add(selected.len() as u64)
            .ok_or_else(|| WorkerError::Store("worker fencing tokens exhausted".into()))?;
        let mut result = Vec::with_capacity(selected.len());
        for (offset, idx) in selected.into_iter().enumerate() {
            let entry = &mut queue.items[idx];
            entry.claimed_by = Some(descriptor.worker_id.clone());
            entry.item.fencing_token = first + offset as u64 + 1;
            entry.item.lease_expires_unix_ms = entry.expiry(now, self.lease_ttl_ms);
            result.push(entry.item.clone());
        }
        Ok(result)
    }

    async fn ack(&self, work_id: &str, fencing_token: u64) -> Result<(), WorkerError> {
        let mut queue = self.queue.lock().await;
        let idx = queue.owned(work_id, fencing_token, now_unix_ms())?;
        queue.items.remove(idx);
        Ok(())
    }

    async fn nack(
        &self,
        work_id: &str,
        fencing_token: u64,
        _reason: String,
    ) -> Result<(), WorkerError> {
        let mut queue = self.queue.lock().await;
        let idx = queue.owned(work_id, fencing_token, now_unix_ms())?;
        queue.items[idx].claimed_by = None;
        Ok(())
    }

    async fn renew(
        &self,
        work_id: &str,
        fencing_token: u64,
        ttl_ms: u64,
    ) -> Result<WorkItem, WorkerError> {
        let mut queue = self.queue.lock().await;
        let now = now_unix_ms();
        let idx = queue.owned(work_id, fencing_token, now)?;
        let entry = &mut queue.items[idx];
        entry.item.lease_expires_unix_ms = entry
            .item
            .lease_expires_unix_ms
            .max(entry.expiry(now, ttl_ms));
        Ok(entry.item.clone())
    }
}

/// Deterministic in-process control plane used by examples, conformance tests
/// and embedded deployments. It follows the same command ledger, idempotency,
/// cancellation and checkpoint semantics as a service-backed control plane.
/// A production deployment should replace the stores with a DurableMultiWriter
/// implementation while retaining this trait boundary.
#[derive(Clone)]
struct CheckpointStoreAdapter(Arc<dyn CheckpointStore>);

#[async_trait]
impl CheckpointStore for CheckpointStoreAdapter {
    async fn inspect_dispatch(
        &self,
        scope: &DurableNamespace,
        revision: u64,
        fence: u64,
    ) -> Result<DispatchInspection, DurableError> {
        self.0.inspect_dispatch(scope, revision, fence).await
    }

    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.0.load(run_id).await
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        self.0.save(checkpoint).await
    }

    async fn compare_and_set(
        &self,
        run: &str,
        expected: u64,
        cp: RunCheckpoint,
    ) -> Result<(), DurableError> {
        self.0.compare_and_set(run, expected, cp).await
    }

    async fn compare_and_set_fenced(
        &self,
        run: &str,
        expected: u64,
        fence: u64,
        cp: RunCheckpoint,
    ) -> Result<(), DurableError> {
        self.0
            .compare_and_set_fenced(run, expected, fence, cp)
            .await
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        self.0.bind_run_tenant(run_id, tenant_id).await
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        self.0.run_tenant(run_id).await
    }
}

struct CommandRecord {
    tenant_id: TenantId,
    actor_id: String,
    command: RunCommand,
    result: CommandResult,
}

type CommandSlot = Arc<Mutex<Option<CommandRecord>>>;

struct RunBinding {
    tenant_id: TenantId,
    admission: Arc<Mutex<()>>,
}

#[derive(Clone)]
pub struct MemoryControlPlane {
    runtime: Arc<InlineRuntime>,
    checkpoints: Arc<dyn CheckpointStore>,
    idempotency: Arc<dyn IdempotencyStore>,
    local_idempotency: Option<MemoryIdempotencyStore>,
    idempotency_lease_ttl_ms: u64,
    commands: Arc<Mutex<HashMap<String, CommandSlot>>>,
    journal: Option<Arc<command_journal::CommandJournal>>,
    cancellations: Arc<Mutex<HashMap<RunId, CancellationHandle>>>,
    tenants: Arc<Mutex<HashMap<RunId, RunBinding>>>,
}

impl MemoryControlPlane {
    async fn admitted_checkpoint(
        &self,
        tenant_id: &str,
        run_id: &str,
    ) -> Result<RunCheckpoint, ControlPlaneError> {
        self.ensure_run_tenant(tenant_id, run_id).await?;
        self.check_live_tenant(tenant_id).await?;
        let cp = self
            .checkpoints
            .load(run_id)
            .await
            .map_err(|e| ControlPlaneError::Durable(e.to_string()))?
            .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.into()))?;
        if !cp.matches_run_scope(
            self.runtime.application_id(),
            self.runtime.runtime_id(),
            tenant_id,
            run_id,
        ) {
            return Err(ControlPlaneError::RunNotFound(run_id.into()));
        }
        self.runtime
            .validate_checkpoint(&cp)
            .map_err(|e| ControlPlaneError::Rejected(e.to_string()))?;
        self.check_live_tenant(tenant_id).await?;
        Ok(cp)
    }

    /// Read after the count already observed. On atomic backends the event log
    /// can advance independently of the last workflow checkpoint.
    pub async fn event_page(
        &self,
        tenant_id: &str,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
    ) -> Result<EventPage, ControlPlaneError> {
        let cp = self.admitted_checkpoint(tenant_id, run_id).await?;
        if cursor.is_some_and(|c| c.run_id != run_id) {
            return Err(ControlPlaneError::Rejected(
                "cursor belongs to another run".into(),
            ));
        }
        let offset = cursor.map_or(0, |c| c.offset);
        if let Some(store) = self.checkpoints.atomic_store() {
            if i64::try_from(offset).map_or(true, |v| v == i64::MAX) {
                return Ok(EventPage {
                    events: vec![],
                    next: None,
                });
            }
            let limit = limit.min(usize::try_from(i64::MAX).unwrap_or(usize::MAX) - 1);
            let page = store
                .read_from(run_id, cursor, limit)
                .await
                .map_err(|e| ControlPlaneError::Durable(e.to_string()))?;
            let end = offset
                .checked_add(page.events.len())
                .ok_or_else(|| ControlPlaneError::Durable("invalid event offset".into()))?;
            let expected = cp.events.len().saturating_sub(offset).min(limit);
            if page.events.len() > limit
                || page.events.len() < expected
                || page.events.iter().any(|e| e.run_id != run_id)
                || page
                    .next
                    .as_ref()
                    .is_some_and(|c| c.run_id != run_id || c.offset != end)
                || (expected > 0 && page.events[..expected] != cp.events[offset..offset + expected])
                || (end < cp.events.len() && page.next.is_none())
            {
                return Err(ControlPlaneError::Durable(
                    "event log and checkpoint disagree".into(),
                ));
            }
            self.check_live_tenant(tenant_id).await?;
            Ok(page)
        } else {
            let end = offset.saturating_add(limit).min(cp.events.len());
            Ok(EventPage {
                next: (end < cp.events.len()).then(|| EventCursor {
                    run_id: run_id.into(),
                    offset: end,
                }),
                events: cp.events.into_iter().skip(offset).take(limit).collect(),
            })
        }
    }

    pub fn new(runtime: InlineRuntime) -> Self {
        let local = MemoryIdempotencyStore::default();
        Self {
            runtime: Arc::new(runtime),
            checkpoints: Arc::new(MemoryCheckpointStore::default()),
            idempotency: Arc::new(local.clone()),
            local_idempotency: Some(local),
            idempotency_lease_ttl_ms: 60_000,
            commands: Arc::new(Mutex::new(HashMap::new())),
            journal: None,
            cancellations: Arc::new(Mutex::new(HashMap::new())),
            tenants: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Reuses a durable checkpoint backend while keeping the lightweight
    /// in-process control-plane implementation.  The backend's tenant
    /// binding is consulted whenever this control plane is reconstructed.
    pub fn with_checkpoint_store(mut self, checkpoints: Arc<dyn CheckpointStore>) -> Self {
        self.checkpoints = checkpoints;
        self
    }

    /// Share completed results and fenced claims across host restarts. The
    /// store's initial claim TTL must cover the first renewal interval.
    pub fn with_idempotency_store(mut self, store: Arc<dyn IdempotencyStore>) -> Self {
        self.local_idempotency = None;
        self.idempotency = store;
        self
    }

    pub fn runtime(&self) -> &Arc<InlineRuntime> {
        &self.runtime
    }

    /// Configures the lease TTL used while an admitted Start command runs.
    /// The control plane renews the lease at half this interval, so a long
    /// workflow cannot be admitted a second time merely because it exceeded
    /// the default in-memory TTL.
    pub fn with_idempotency_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.idempotency_lease_ttl_ms = ttl_ms.max(2);
        if let Some(local) = &self.local_idempotency {
            self.idempotency = Arc::new(
                local
                    .clone()
                    .with_lease_ttl_ms(self.idempotency_lease_ttl_ms),
            );
        }
        self
    }

    async fn remember_binding(
        &self,
        tenant_id: &str,
        run_id: &str,
    ) -> Result<Arc<Mutex<()>>, ControlPlaneError> {
        let mut tenants = self.tenants.lock().await;
        let binding = tenants
            .entry(run_id.to_owned())
            .or_insert_with(|| RunBinding {
                tenant_id: tenant_id.to_owned(),
                admission: Arc::default(),
            });
        if binding.tenant_id != tenant_id {
            return Err(ControlPlaneError::RunNotFound(run_id.to_owned()));
        }
        Ok(binding.admission.clone())
    }

    async fn ensure_run_tenant(
        &self,
        tenant_id: &str,
        run_id: &str,
    ) -> Result<Arc<Mutex<()>>, ControlPlaneError> {
        if let Some(binding) = self.tenants.lock().await.get(run_id) {
            if binding.tenant_id != tenant_id {
                return Err(ControlPlaneError::RunNotFound(run_id.to_owned()));
            }
            return Ok(binding.admission.clone());
        }
        if self
            .checkpoints
            .run_tenant(run_id)
            .await
            .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
            .as_deref()
            == Some(tenant_id)
        {
            self.remember_binding(tenant_id, run_id).await
        } else {
            Err(ControlPlaneError::RunNotFound(run_id.to_owned()))
        }
    }

    async fn run_start(
        &self,
        request: RunRequest,
        actor: &str,
    ) -> Result<CommandResult, ControlPlaneError> {
        use sha2::{Digest, Sha256};
        self.runtime
            .admit_input(&request.input)
            .map_err(|e| ControlPlaneError::Rejected(e.to_string()))?;
        if request.application_id != self.runtime.application_id()
            || request.runtime_id != self.runtime.runtime_id()
            || request.flow_id != self.runtime.flow().id
            || request.flow_version != self.runtime.flow().version
        {
            return Err(ControlPlaneError::Rejected(
                "run request does not match the admitted runtime/flow version".into(),
            ));
        }
        self.runtime
            .capabilities()
            .admit_tenant(&request.tenant_id, Some(&request.capabilities))
            .map_err(|e| ControlPlaneError::Rejected(e.to_string()))?;
        if request.budget.max_steps == 0 || request.budget.max_wall_time_ms == 0 {
            return Err(ControlPlaneError::Rejected(
                "run request budget must have non-zero limits".into(),
            ));
        }
        if let Some(deadline) = request.deadline_unix_ms {
            if deadline <= now_unix_ms() {
                return Err(ControlPlaneError::DeadlineExceeded);
            }
        }
        let run_id = request
            .run_id
            .clone()
            .unwrap_or_else(|| request.request_id.clone());
        let key = request
            .idempotency_key
            .clone()
            .unwrap_or_else(|| request.request_id.clone());
        let key = scoped_idempotency_key(&request.tenant_id, &key);
        // Retries may carry a fresh transport id, trace and deadline. Replaying a
        // completion never extends the original deadline or re-enters execution.
        let identity: [u8; 32] = Sha256::digest(
            serde_json::to_vec(&(
                "parrot.start.v1",
                actor,
                &key,
                &run_id,
                &request.application_id,
                &request.runtime_id,
                &request.flow_id,
                request.flow_version,
                &request.input,
                &request.metadata,
                &request.budget,
                &request.capabilities,
                request.priority,
            ))
            .map_err(|_| ControlPlaneError::Rejected("invalid start intent".into()))?,
        )
        .into();
        let completion = |cp: &RunCheckpoint| -> Result<CommandResult, ControlPlaneError> {
            if !cp.completed
                || cp.status != CheckpointStatus::Completed
                || cp.run_id != run_id
                || cp.flow_id != request.flow_id
                || cp.flow_version != request.flow_version
                || cp.input.as_ref() != Some(&request.input)
                || cp.output.is_none()
                || !cp.active_nodes.is_empty()
                || !cp.admission.as_ref().is_some_and(|a| {
                    a.start_digest == Some(identity) && a.context.tenant_id == request.tenant_id
                })
                || self.runtime.validate_checkpoint(cp).is_err()
            {
                return Err(ControlPlaneError::IdempotencyConflict(key.clone()));
            }
            Ok(CommandResult {
                command_id: request.request_id.clone(),
                run_id: run_id.clone(),
                status: RunStatus::Completed,
                checkpoint_version: cp.checkpoint_version,
                event_sequence: cp.events.len() as u64,
            })
        };
        if let Some(existing) = self
            .idempotency
            .get(&key)
            .await
            .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
        {
            if existing.run_id != run_id {
                return Err(ControlPlaneError::IdempotencyConflict(key));
            }
            let checkpoint = self
                .checkpoints
                .load(&run_id)
                .await
                .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
                .ok_or_else(|| ControlPlaneError::IdempotencyConflict(key.clone()))?;
            if Some(&existing.output) != checkpoint.output.as_ref()
                || existing.state != checkpoint.state
                || existing.steps != checkpoint.steps
                || existing.events != checkpoint.events
            {
                return Err(ControlPlaneError::IdempotencyConflict(key));
            }
            return completion(&checkpoint);
        }
        let Some(lease) = IdempotencyLease::acquire(self.idempotency.as_ref(), &key)
            .await
            .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
        else {
            return Err(ControlPlaneError::Rejected(
                "idempotency key is already in flight".into(),
            ));
        };
        let mut renewal_stop = LeaseRenewal::start(
            self.idempotency.clone(),
            lease.clone(),
            self.idempotency_lease_ttl_ms,
        );
        let state = renewal_stop.state.clone();
        let cancellation = CancellationHandle::new();
        let admit = async {
            self.checkpoints
                .bind_run_tenant(&run_id, &request.tenant_id)
                .await
                .map_err(|error| match error {
                    DurableError::Conflict => ControlPlaneError::Rejected(
                        "run id is already owned by another tenant".into(),
                    ),
                    other => ControlPlaneError::Durable(other.to_string()),
                })?;
            // Serialize snapshot inspection and active-handle registration with Resume.
            let binding = self.remember_binding(&request.tenant_id, &run_id).await?;
            let _admission = binding.lock().await;
            if self.cancellations.lock().await.contains_key(&run_id) {
                return Err(ControlPlaneError::IdempotencyConflict(key.clone()));
            }
            if let Some(cp) = self
                .checkpoints
                .load(&run_id)
                .await
                .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
            {
                let reply = completion(&cp)?;
                let result = RunResult {
                    run_id: run_id.clone(),
                    output: cp.output.expect("completion checked output"),
                    state: cp.state,
                    steps: cp.steps,
                    events: cp.events,
                };
                return Ok(Some((reply, result)));
            }
            state
                .admit(self.idempotency.as_ref())
                .await
                .map_err(|error| ControlPlaneError::Durable(error.to_string()))?;
            self.cancellations
                .lock()
                .await
                .insert(run_id.clone(), cancellation.clone());
            Ok(None)
        };
        match LeaseRenewal::protect(
            Some(&mut renewal_stop),
            &lease,
            &cancellation,
            &run_id,
            admit,
        )
        .await
        .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
        {
            Ok(Some((reply, result))) => {
                LeaseRenewal::publish(
                    Some(renewal_stop),
                    self.idempotency.as_ref(),
                    &lease,
                    result,
                )
                .await
                .map_err(|error| ControlPlaneError::Durable(error.to_string()))?;
                return Ok(reply);
            }
            Err(error) => {
                LeaseRenewal::release(Some(renewal_stop), self.idempotency.as_ref(), &lease).await;
                return Err(error);
            }
            Ok(None) => {}
        }
        let mut runtime = self.runtime.as_ref().clone();
        runtime.start_digest = Some(identity);
        let checkpoints = self.checkpoints.clone();
        let idempotency = self.idempotency.clone();
        let cancellations = self.cancellations.clone();
        let run_id_for_task = run_id.clone();
        let request_id_for_task = request.request_id.clone();
        let context = RunContextOverrides {
            tenant_id: request.tenant_id,
            trace: request.trace,
            deadline_unix_ms: request.deadline_unix_ms,
            capabilities: Some(request.capabilities.clone()),
            fencing_token: 0,
            initial_state: None,
            metadata: request.metadata,
        };
        tokio_orchestration::spawn(async move {
            let work = runtime.run_with_cancel_and_budget_context_and_checkpoint(
                run_id_for_task.clone(),
                request.input,
                &cancellation,
                true,
                request.budget,
                context,
                checkpoints,
            );
            let result = LeaseRenewal::protect(
                Some(&mut renewal_stop),
                &lease,
                &cancellation,
                &run_id_for_task,
                work,
            )
            .await;
            match result {
                Ok(Ok(result)) => {
                    let _ = LeaseRenewal::publish(
                        Some(renewal_stop),
                        idempotency.as_ref(),
                        &lease,
                        result,
                    )
                    .await;
                }
                Ok(Err(_)) => {
                    LeaseRenewal::release(Some(renewal_stop), idempotency.as_ref(), &lease).await;
                }
                Err(_) => {}
            }
            cancellations.lock().await.remove(&run_id_for_task);
        });
        Ok(CommandResult {
            command_id: request_id_for_task,
            run_id,
            status: RunStatus::Accepted,
            checkpoint_version: 0,
            event_sequence: 0,
        })
    }

    async fn accept_application_command(
        &self,
        envelope: &CommandEnvelope,
    ) -> Result<CommandResult, ControlPlaneError> {
        let handler = || {
            self.runtime.registry.commands.as_ref().ok_or_else(|| {
                ControlPlaneError::Rejected("application command handler is not registered".into())
            })
        };
        let run_id = match &envelope.command {
            RunCommand::AcceptExternalEvent { run_id, event } => {
                if event.tenant_id != envelope.tenant_id {
                    return Err(ControlPlaneError::Rejected(
                        "external event tenant does not match command tenant".into(),
                    ));
                }
                run_id.clone()
            }
            RunCommand::CompleteHumanTask { task_id, .. } => {
                handler()?.task_run_id(&envelope.tenant_id, task_id).await?
            }
            RunCommand::CompleteHumanTaskAtVersion { run_id, .. } => run_id.clone(),
            _ => {
                return Err(ControlPlaneError::Rejected(
                    "unsupported application command".into(),
                ))
            }
        };
        let handler = handler()?;
        if envelope.actor_id.trim().is_empty() || run_id.trim().is_empty() {
            return Err(ControlPlaneError::Rejected(
                "actor and run are required".into(),
            ));
        }
        let binding = self.ensure_run_tenant(&envelope.tenant_id, &run_id).await?;
        let _guard = binding.lock().await;
        let cp = self
            .checkpoints
            .load(&run_id)
            .await
            .map_err(|e| ControlPlaneError::Durable(e.to_string()))?
            .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.clone()))?;
        if cp.run_id != run_id
            || cp.completed
            || !matches!(
                cp.status,
                CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
            )
        {
            return Err(ControlPlaneError::Rejected(
                "run is not awaiting input".into(),
            ));
        }
        self.runtime
            .validate_checkpoint(&cp)
            .map_err(|e| ControlPlaneError::Rejected(e.to_string()))?;
        if envelope
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= now_unix_ms())
        {
            return Err(ControlPlaneError::DeadlineExceeded);
        }
        handler.accept(envelope, &cp, &self.runtime).await?;
        Ok(CommandResult {
            command_id: envelope.command_id.clone(),
            run_id,
            status: if matches!(cp.status, CheckpointStatus::Unknown { .. }) {
                RunStatus::Unknown
            } else {
                RunStatus::Waiting
            },
            checkpoint_version: cp.checkpoint_version,
            event_sequence: cp.events.len() as u64,
        })
    }

    async fn execute_command(
        &self,
        envelope: CommandEnvelope,
    ) -> Result<CommandResult, ControlPlaneError> {
        if !matches!(&envelope.command, RunCommand::Cancel { .. }) {
            self.check_live_tenant(&envelope.tenant_id).await?;
        }
        if let Some(deadline) = envelope.deadline_unix_ms {
            if deadline <= now_unix_ms() {
                return Err(ControlPlaneError::DeadlineExceeded);
            }
        }
        let result = match envelope.command {
            RunCommand::Start(mut request) => {
                request.request_id = envelope.command_id.clone();
                request.tenant_id = envelope.tenant_id.clone();
                // The command envelope is the parent admission boundary. A
                // child request may narrow its own deadline, but it must not
                // outlive the transport command. The envelope trace is also
                // the authoritative ingress trace for the admitted run.
                request.deadline_unix_ms =
                    match (request.deadline_unix_ms, envelope.deadline_unix_ms) {
                        (Some(request_deadline), Some(command_deadline)) => {
                            Some(request_deadline.min(command_deadline))
                        }
                        (deadline, None) | (None, deadline) => deadline,
                    };
                request.trace = envelope.trace.clone();
                self.run_start(request, &envelope.actor_id).await?
            }
            RunCommand::Cancel { run_id, .. } => {
                self.ensure_run_tenant(&envelope.tenant_id, &run_id).await?;
                let handle = self
                    .cancellations
                    .lock()
                    .await
                    .get(&run_id)
                    .cloned()
                    .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.clone()))?;
                handle.cancel();
                CommandResult {
                    command_id: envelope.command_id.clone(),
                    run_id,
                    status: RunStatus::Accepted,
                    checkpoint_version: 0,
                    event_sequence: 0,
                }
            }
            RunCommand::Pause { run_id, .. } => {
                self.ensure_run_tenant(&envelope.tenant_id, &run_id).await?;
                let handle = self
                    .cancellations
                    .lock()
                    .await
                    .get(&run_id)
                    .cloned()
                    .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.clone()))?;
                handle.pause();
                CommandResult {
                    command_id: envelope.command_id.clone(),
                    run_id,
                    status: RunStatus::Accepted,
                    checkpoint_version: 0,
                    event_sequence: 0,
                }
            }
            RunCommand::Resume { run_id } => {
                let admission = self.ensure_run_tenant(&envelope.tenant_id, &run_id).await?;
                let _admission = admission.lock().await;
                if let Some(handle) = self.cancellations.lock().await.get(&run_id).cloned() {
                    if !handle.is_paused() || handle.is_cancelled() {
                        return Err(ControlPlaneError::Rejected("run is not paused".into()));
                    }
                    handle.resume();
                    return Ok(CommandResult {
                        command_id: envelope.command_id.clone(),
                        run_id,
                        status: RunStatus::Accepted,
                        checkpoint_version: 0,
                        event_sequence: 0,
                    });
                }
                let checkpoint = self
                    .checkpoints
                    .load(&run_id)
                    .await
                    .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
                    .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.clone()))?;
                if checkpoint.status != CheckpointStatus::Paused
                    || checkpoint.completed
                    || checkpoint.run_id != run_id
                    || checkpoint.flow_id != self.runtime.flow().id
                    || checkpoint.flow_version != self.runtime.flow().version
                {
                    return Err(ControlPlaneError::Rejected(
                        "resume requires a paused checkpoint for the admitted flow version".into(),
                    ));
                }
                let cancellation = CancellationHandle::new();
                self.cancellations
                    .lock()
                    .await
                    .insert(run_id.clone(), cancellation.clone());
                let runtime = self.runtime.clone();
                let checkpoints = self.checkpoints.clone();
                let cancellations = self.cancellations.clone();
                let task_run_id = run_id.clone();
                let tenant_id = envelope.tenant_id.clone();
                tokio_orchestration::spawn(async move {
                    let _ = runtime
                        .resume_from_checkpoint_with_context(
                            checkpoint,
                            &cancellation,
                            true,
                            checkpoints,
                            Some(RunContextOverrides {
                                tenant_id,
                                ..RunContextOverrides::default()
                            }),
                        )
                        .await;
                    cancellations.lock().await.remove(&task_run_id);
                });
                CommandResult {
                    command_id: envelope.command_id.clone(),
                    run_id,
                    status: RunStatus::Accepted,
                    checkpoint_version: 0,
                    event_sequence: 0,
                }
            }
            command @ (RunCommand::Resolve { .. } | RunCommand::ResolveStep { .. }) => {
                let (run_id, operation_id, step_id, output, expected_version, scoped_key) =
                    match command {
                        RunCommand::Resolve {
                            run_id,
                            operation_id,
                            output,
                            idempotency_key,
                        } => (
                            run_id,
                            operation_id,
                            None,
                            output,
                            None,
                            scoped_idempotency_key(&envelope.tenant_id, &idempotency_key),
                        ),
                        RunCommand::ResolveStep {
                            run_id,
                            expected_version,
                            resolution,
                        } => {
                            use sha2::{Digest, Sha256};
                            if expected_version == 0
                                || resolution.step_id.trim().is_empty()
                                || resolution.operation_id.trim().is_empty()
                                || envelope.actor_id.trim().is_empty()
                            {
                                return Err(ControlPlaneError::Rejected(
                                    "invalid step resolution".into(),
                                ));
                            }
                            // Keep this key disjoint from user-selected legacy keys.
                            let identity = serde_json::to_vec(&(
                                self.runtime.application_id(),
                                self.runtime.runtime_id(),
                                &envelope.tenant_id,
                                &envelope.actor_id,
                                &envelope.command_id,
                                &run_id,
                                expected_version,
                                &resolution,
                            ))
                            .map_err(|_| {
                                ControlPlaneError::Rejected("invalid resolution payload".into())
                            })?;
                            let key = format!("step-resolution-v1-{:x}", Sha256::digest(identity));
                            (
                                run_id,
                                resolution.operation_id,
                                Some(resolution.step_id),
                                resolution.output,
                                Some(expected_version),
                                key,
                            )
                        }
                        _ => unreachable!(),
                    };
                self.ensure_run_tenant(&envelope.tenant_id, &run_id).await?;
                let durable = DurableRuntime::new(
                    self.runtime.as_ref().clone(),
                    Arc::new(CheckpointStoreAdapter(self.checkpoints.clone())),
                    self.idempotency.clone(),
                )
                .with_idempotency_lease_ttl_ms(self.idempotency_lease_ttl_ms);
                let durable = if expected_version.is_some() {
                    durable
                        .with_tenant(&envelope.tenant_id)
                        .map_err(|e| ControlPlaneError::Rejected(e.to_string()))?
                } else {
                    durable
                };
                let outcome = durable
                    .resolve_inner(
                        scoped_key,
                        run_id.clone(),
                        operation_id,
                        step_id,
                        output,
                        ResolutionScope {
                            actor: Some(&envelope.actor_id),
                            expected_version,
                        },
                    )
                    .await;
                let (status, event_sequence) = match outcome {
                    Ok(result) => (RunStatus::Completed, result.events.len() as u64),
                    Err(RuntimeError::Waiting { .. }) => {
                        let checkpoint = self
                            .checkpoints
                            .load(&run_id)
                            .await
                            .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
                            .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.clone()))?;
                        (RunStatus::Waiting, checkpoint.events.len() as u64)
                    }
                    Err(RuntimeError::Unknown { .. }) => {
                        let checkpoint = self
                            .checkpoints
                            .load(&run_id)
                            .await
                            .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
                            .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.clone()))?;
                        (RunStatus::Unknown, checkpoint.events.len() as u64)
                    }
                    Err(error) => return Err(ControlPlaneError::Rejected(error.to_string())),
                };
                let checkpoint = self
                    .checkpoints
                    .load(&run_id)
                    .await
                    .map_err(|error| ControlPlaneError::Durable(error.to_string()))?
                    .ok_or_else(|| ControlPlaneError::RunNotFound(run_id.clone()))?;
                CommandResult {
                    command_id: envelope.command_id.clone(),
                    run_id,
                    status,
                    checkpoint_version: checkpoint.checkpoint_version,
                    event_sequence,
                }
            }
            RunCommand::AcceptExternalEvent { .. }
            | RunCommand::CompleteHumanTask { .. }
            | RunCommand::CompleteHumanTaskAtVersion { .. } => {
                self.accept_application_command(&envelope).await?
            }
        };
        let mut result = result;
        result.command_id = envelope.command_id;
        Ok(result)
    }
}

#[async_trait]
impl OrchestrationControlPlane for MemoryControlPlane {
    async fn submit(&self, envelope: CommandEnvelope) -> Result<CommandResult, ControlPlaneError> {
        if envelope.command_id.trim().is_empty() || envelope.tenant_id.trim().is_empty() {
            return Err(ControlPlaneError::Rejected(
                "command_id and tenant_id are required".into(),
            ));
        }
        if envelope
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= now_unix_ms())
        {
            return Err(ControlPlaneError::DeadlineExceeded);
        }
        if !matches!(&envelope.command, RunCommand::Cancel { .. }) {
            self.check_live_tenant(&envelope.tenant_id).await?;
        }
        if let Some(journal) = &self.journal {
            return journal.submit(self, envelope).await;
        }
        // Serialize retries of this command only. A resolution may run user
        // code, so never hold the entire ledger across its execution.
        let slot = self
            .commands
            .lock()
            .await
            .entry(envelope.command_id.clone())
            .or_default()
            .clone();
        let mut record = slot.lock().await;
        if let Some(previous) = record.as_ref() {
            if !matches!(&envelope.command, RunCommand::Cancel { .. }) {
                self.check_live_tenant(&envelope.tenant_id).await?;
            }
            if previous.tenant_id != envelope.tenant_id {
                return Err(ControlPlaneError::Rejected(
                    "command id is already owned by another tenant".into(),
                ));
            }
            if previous.actor_id != envelope.actor_id {
                return Err(ControlPlaneError::Rejected(
                    "command id is already owned by another actor".into(),
                ));
            }
            if previous.command != envelope.command {
                return Err(ControlPlaneError::IdempotencyConflict(envelope.command_id));
            }
            return Ok(previous.result.clone());
        }
        match self.execute_command(envelope.clone()).await {
            Ok(result) => {
                *record = Some(CommandRecord {
                    tenant_id: envelope.tenant_id,
                    actor_id: envelope.actor_id,
                    command: envelope.command,
                    result: result.clone(),
                });
                Ok(result)
            }
            Err(error) => {
                let mut commands = self.commands.lock().await;
                // Only the map and this call own the slot when no retry is waiting.
                if Arc::strong_count(&slot) == 2 {
                    commands.remove(&envelope.command_id);
                }
                Err(error)
            }
        }
    }

    async fn inspect(
        &self,
        tenant_id: &str,
        run_id: &str,
    ) -> Result<RunInspection, ControlPlaneError> {
        let checkpoint = self.admitted_checkpoint(tenant_id, run_id).await?;
        let scope = DurableNamespace::new(
            self.runtime.application_id(),
            self.runtime.runtime_id(),
            tenant_id,
            run_id,
        );
        let dispatch = self
            .checkpoints
            .inspect_dispatch(
                &scope,
                checkpoint.checkpoint_version,
                checkpoint.fencing_token,
            )
            .await
            .map_err(|e| ControlPlaneError::Durable(e.to_string()))?;
        if dispatch.queue_position == Some(0)
            || dispatch.lease.as_ref().is_some_and(|l| {
                l.owner.trim().is_empty()
                    || l.fencing_token == 0
                    || l.fencing_token < checkpoint.fencing_token
                    || l.expires_unix_ms == 0
            })
        {
            return Err(ControlPlaneError::Durable(
                "invalid dispatch snapshot".into(),
            ));
        }
        self.check_live_tenant(tenant_id).await?;
        let active_nodes = checkpoint
            .active_nodes
            .iter()
            .map(|active| ActiveNodeInspection {
                node_id: active.node.id.clone(),
                step_id: active.context.step_id.clone(),
                outcome: active.outcome.clone(),
            })
            .collect();
        Ok(RunInspection {
            recent_events: checkpoint.events.clone(),
            last_error: match &checkpoint.status {
                CheckpointStatus::Failed { error, .. } => Some(error.clone()),
                _ => None,
            },
            checkpoint,
            active_nodes,
            queue_position: dispatch.queue_position,
            lease: dispatch.lease,
        })
    }

    async fn events(
        &self,
        tenant_id: &str,
        run_id: &str,
        after_sequence: u64,
        limit: usize,
    ) -> Result<Vec<OrchestrationEvent>, ControlPlaneError> {
        let cursor = EventCursor {
            run_id: run_id.into(),
            offset: usize::try_from(after_sequence).unwrap_or(usize::MAX),
        };
        Ok(self
            .event_page(tenant_id, run_id, Some(&cursor), limit)
            .await?
            .events)
    }
}

type NodeExecution = (NodeSpec, NodeContext, NodeOutcome, Arc<dyn NodeExecutor>);

#[derive(Clone)]
pub struct InlineRuntime {
    omitted_schedules: BTreeMap<String, u32>,
    concurrency: Option<ConcurrencyController>,
    joins: join::JoinPlan,
    deployment_digest: Option<[u8; 32]>,
    outbox_projection: Option<Arc<dyn OutboxProjection>>,
    authority: Option<Arc<dyn CapabilityAuthority>>,
    start_digest: Option<[u8; 32]>,
    application_id: String,
    runtime_id: String,
    flow: Arc<FlowDefinition>,
    registry: NodeRegistry,
    schemas: Arc<SchemaRegistry>,
    event_bus: Option<EventBus>,
    event_store: Option<Arc<dyn EventStore>>,
    value_limits: ValueLimits,
    capabilities: CapabilitySet,
    dispatcher: Arc<dyn ExecutionDispatcher>,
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
        let application_id = application_id.into();
        let runtime_id = runtime_id.into();
        let deployment_digest = registry.deployment_digest(&application_id, &runtime_id, &flow)?;
        Ok(Self {
            joins: join::JoinPlan::new(&flow, &registry)?,
            omitted_schedules: BTreeMap::new(),
            concurrency: None,
            deployment_digest,
            start_digest: None,
            authority: None,
            outbox_projection: None,
            application_id,
            runtime_id,
            flow: Arc::new(flow),
            registry,
            schemas: Arc::default(),
            event_bus: None,
            event_store: None,
            value_limits: ValueLimits::default(),
            capabilities: CapabilitySet::default(),
            dispatcher: Arc::new(DefaultExecutionDispatcher),
        })
    }

    /// The same registry must validate execution and out-of-band receipts.
    pub fn schema_registry(&self) -> Arc<SchemaRegistry> {
        self.schemas.clone()
    }

    pub fn with_schema_registry(
        mut self,
        schemas: Arc<SchemaRegistry>,
    ) -> Result<Self, RuntimeError> {
        self.schemas = schemas;
        // The host can still attach its concurrency controller after this builder.
        self.validate_schema_bindings(false)?;
        self.deployment_digest = self.resource_digest(&self.flow, self.concurrency.as_ref())?;
        if let Some(catalog) = &mut self.registry.catalog {
            Arc::make_mut(catalog).bind_schemas(self.schemas.clone())?;
        }
        for executor in Arc::make_mut(&mut self.registry.executors).values_mut() {
            if let Some(bound) = executor.bind_schemas(self.schemas.clone())? {
                *executor = bound;
            }
        }
        Ok(self)
    }

    /// Add a host-approved executor to this deployment template. Existing
    /// runtimes retain their bindings. Duplicate kinds and frozen catalogs
    /// are rejected under the same rules as NodeRegistry::register.
    pub fn with_additional_executor(
        mut self,
        kind: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Result<Self, RuntimeError> {
        self.registry.register(kind, executor)?;
        Ok(self)
    }

    /// Deploy another graph with the same executor bindings and runtime policy.
    /// The caller is responsible for authorizing the submitted node definitions.
    pub fn deploy_flow(&self, flow: FlowDefinition) -> Result<Self, RuntimeError> {
        flow.validate()?;
        if flow.entry_nodes().is_empty() {
            return Err(RuntimeError::NoEntry);
        }
        if flow.policies.max_steps > self.flow.policies.max_steps
            || flow.policies.max_wall_time_ms > self.flow.policies.max_wall_time_ms
            || (flow.policies.allow_cycles && !self.flow.policies.allow_cycles)
        {
            return Err(RuntimeError::InvalidInput(
                "deployment exceeds runtime policy".into(),
            ));
        }
        for node in &flow.nodes {
            self.registry.executor_for(node)?;
            if let Some(name) = node
                .required_capabilities
                .names
                .iter()
                .find(|name| !self.capabilities.allows(name))
            {
                return Err(RuntimeError::CapabilityDenied {
                    node: node.id.clone(),
                    capability: name.clone(),
                });
            }
        }
        let runtime = Self {
            joins: join::JoinPlan::new(&flow, &self.registry)?,
            deployment_digest: self.resource_digest(&flow, self.concurrency.as_ref())?,
            flow: Arc::new(flow),
            ..self.clone()
        };
        runtime.admit_schemas()?;
        Ok(runtime)
    }

    fn admit_schemas(&self) -> Result<(), RuntimeError> {
        self.validate_schema_bindings(true)
    }

    fn validate_schema_bindings(&self, require_controller: bool) -> Result<(), RuntimeError> {
        let flow = &self.flow;
        for edge in &flow.transitions {
            match edge.condition.predicate() {
                TransitionCondition::EventAccepted { event_type }
                    if event_type.len() > self.value_limits.max_encoded_bytes =>
                {
                    return Err(RuntimeError::InvalidInput(
                        "event type exceeds value limits".into(),
                    ));
                }
                TransitionCondition::StateEquals { value, .. }
                | TransitionCondition::OutputEquals(value) => {
                    value
                        .validate(self.value_limits)
                        .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
                }
                _ => {}
            }
            if let TransitionCondition::StateEquals { path, .. }
            | TransitionCondition::StateExists { path } = edge.condition.predicate()
            {
                if path.len() > self.value_limits.max_encoded_bytes
                    || path.bytes().filter(|b| *b == b'/').count() > self.value_limits.max_depth
                {
                    return Err(RuntimeError::InvalidInput(
                        "state pointer exceeds value limits".into(),
                    ));
                }
            }
        }
        for node in &flow.nodes {
            self.admit_config(node)?;
            if let Some(controller) = &self.concurrency {
                controller.validate(node)?;
            } else if node.resource_request()?.is_some() && require_controller {
                return Err(RuntimeError::InvalidInput(
                    "declared resources require a concurrency controller".into(),
                ));
            }
            resources::for_node(node, ResourceCost::default())?;
        }
        for schema in [&flow.input_schema, &flow.state_schema, &flow.output_schema]
            .into_iter()
            .chain(
                flow.nodes
                    .iter()
                    .flat_map(|n| [&n.input_schema, &n.output_schema]),
            )
        {
            self.schemas
                .admit(schema)
                .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        }
        Ok(())
    }

    fn admit_input(&self, input: &OrchestrationValue) -> Result<(), RuntimeError> {
        self.admit_schemas()?;
        input
            .validate(self.value_limits)
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        self.schemas
            .validate(&self.flow.input_schema, input)
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))
    }

    /// Check against the deployment, never a validator or policy in stored data.
    pub fn validate_checkpoint(&self, cp: &RunCheckpoint) -> Result<(), RuntimeError> {
        self.check_deployment(cp)?;
        if let Some((saved, tenant)) = cp.admission.as_ref().and_then(|a| {
            a.context
                .capabilities
                .as_ref()
                .map(|s| (s, &a.context.tenant_id))
        }) {
            if !saved.is_narrower_than(&self.capabilities.for_tenant(tenant)) {
                return Err(RuntimeError::InvalidInput(
                    "checkpoint policy changed or revoked".into(),
                ));
            }
        } else if self.capabilities.policy.is_some() {
            return Err(RuntimeError::InvalidInput(
                "checkpoint lacks scoped admission".into(),
            ));
        }
        let flow = &self.flow;
        if matches!(
            cp.status,
            CheckpointStatus::Failed { .. } | CheckpointStatus::Cancelled
        ) && (cp.completed || cp.output.is_some() || !cp.active_nodes.is_empty())
        {
            return Err(RuntimeError::InvalidInput(
                "inconsistent terminal failure checkpoint".into(),
            ));
        }
        if let Some(admission) = &cp.admission {
            admission.validate(cp, flow)?;
        }
        if cp.flow_id != flow.id || cp.flow_version != flow.version {
            return Err(RuntimeError::CheckpointFlowMismatch {
                expected_id: flow.id.clone(),
                expected_version: flow.version,
                actual_id: cp.flow_id.clone(),
                actual_version: cp.flow_version,
            });
        }
        self.admit_schemas()?;
        let check = |schema: &parrot_orchestration_core::SchemaDescriptor,
                     value: &OrchestrationValue| {
            value
                .validate(self.value_limits)
                .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
            self.schemas
                .validate(schema, value)
                .map_err(|e| RuntimeError::InvalidInput(e.to_string()))
        };
        if let Some(input) = &cp.input {
            check(&flow.input_schema, input)?;
        }
        check(&flow.state_schema, &cp.state.value)?;
        if cp
            .completed_nodes
            .iter()
            .chain(cp.pending.keys())
            .any(|id| flow.node(id).is_none())
        {
            return Err(RuntimeError::InvalidInput(
                "checkpoint refers to an undeployed node".into(),
            ));
        }
        PendingInputs::validate(cp, flow, &self.omitted_schedules)?;
        self.joins.validate(cp, flow)?;
        // A partial Join can still receive inputs. Validate each stored value
        // now and the combined input only once its predecessors have finished.
        for (id, values) in &cp.pending {
            if self.retry_due(id, &cp.events)?.is_some() && values.len() != 1 {
                return Err(RuntimeError::InvalidInput(
                    "retry requires one input".into(),
                ));
            }
            for value in values {
                value
                    .validate(self.value_limits)
                    .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
            }
            if !flow.policies.allow_cycles
                && !self.joins.contains(id)
                && flow
                    .transitions
                    .iter()
                    .filter(|edge| edge.to == *id)
                    .all(|edge| cp.completed_nodes.contains(&edge.from))
            {
                let node = flow
                    .node(id)
                    .ok_or_else(|| RuntimeError::InvalidInput("unknown pending node".into()))?;
                check(&node.input_schema, &combine_inputs(values.clone()))?;
            }
        }
        for active in &cp.active_nodes {
            self.recheck_node(&active.node, &active.context)?;
            if flow.node(&active.node.id) != Some(&active.node)
                || active.context.run_id != cp.run_id
            {
                return Err(RuntimeError::InvalidInput(
                    "checkpoint active node differs from deployment".into(),
                ));
            }
            check(&active.node.input_schema, &active.context.input)?;
            check(&flow.state_schema, &active.context.state.value)?;
            let saved = cp
                .admission
                .as_ref()
                .and_then(|a| a.operations.get(&active.context.step_id));
            if active.node.failure_policy()? == Some(EdgeErrorPolicy::MarkUnknown)
                && saved.is_none()
            {
                return Err(RuntimeError::InvalidInput(
                    "missing failure operation".into(),
                ));
            }
            // Both receipt discovery and manual resolution must verify the
            // identity before invoking any application-owned proof callback.
            if let ActiveNodeOutcome::Unknown { operation_id, .. } = cp
                .inherited_outcome(active)
                .as_ref()
                .unwrap_or(&active.outcome)
            {
                let executor = self.registry.executor_for(&active.node)?;
                if let Some(binding) = retry::bind(
                    &active.node,
                    &active.context,
                    executor.as_ref(),
                    saved,
                    true,
                )? {
                    if binding.operation_id != *operation_id {
                        return Err(binding.mismatch(&active.node));
                    }
                }
            }
        }
        for (id, value) in &cp.terminal {
            let node = flow
                .node(id)
                .ok_or_else(|| RuntimeError::InvalidInput("unknown terminal node".into()))?;
            check(&node.output_schema, value)?;
        }
        if let Some(output) = &cp.output {
            check(&flow.output_schema, output)?;
        }
        Ok(())
    }

    /// Preflight an externally supplied output before committing it to an
    /// application store. Resolution rechecks this against its own snapshot.
    pub fn validate_resolution_output(
        &self,
        node: &NodeSpec,
        output: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        let invalid = |reason| RuntimeError::InvalidOutput {
            node: node.id.clone(),
            reason,
        };
        output
            .validate(self.value_limits)
            .map_err(|e| invalid(e.to_string()))?;
        self.schemas
            .validate(&node.output_schema, output)
            .and_then(|_| self.schemas.validate(&self.flow.state_schema, output))
            .map_err(|e| invalid(e.to_string()))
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

    pub fn with_concurrency(
        mut self,
        controller: ConcurrencyController,
    ) -> Result<Self, RuntimeError> {
        for node in &self.flow.nodes {
            controller.validate(node)?;
        }
        self.deployment_digest = self.resource_digest(&self.flow, Some(&controller))?;
        self.concurrency = Some(controller);
        Ok(self)
    }

    /// The immutable policy used by this graph, for shared admission at a durable boundary.
    pub fn concurrency_policy(&self) -> Option<&ConcurrencyPolicy> {
        self.concurrency.as_ref().map(ConcurrencyController::policy)
    }

    /// Remote dispatchers own the durable worker queue and its result ledger.
    pub fn uses_local_receipts(&self) -> bool {
        self.dispatcher.local_receipts()
    }

    /// Validate a delayed start without dispatching work. Freeze the caller's
    /// effective capabilities so another worker cannot widen them on dequeue.
    pub async fn prepare_queued_start(
        &self,
        input: &OrchestrationValue,
        context: &mut RunContextOverrides,
    ) -> Result<[u8; 32], RuntimeError> {
        self.validate_production(&context.tenant_id).await?;
        self.admit_input(input)?;
        let state = context.initial_state.as_ref().unwrap_or(input);
        for value in context.metadata.values().chain(std::iter::once(state)) {
            value
                .validate(self.value_limits)
                .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        }
        self.schemas
            .validate(&self.flow.state_schema, state)
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        let caps = self
            .capabilities
            .admit_tenant(&context.tenant_id, context.capabilities.as_ref())
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        self.check_live(&context.tenant_id, &caps, "admission")
            .await?;
        context.capabilities = Some(caps);
        self.deployment_digest
            .ok_or_else(|| RuntimeError::InvalidInput("missing deployment".into()))
    }

    pub fn with_dispatcher(mut self, dispatcher: Arc<dyn ExecutionDispatcher>) -> Self {
        self.dispatcher = dispatcher;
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

    /// Returns the capabilities admitted for this runtime instance.
    pub fn capabilities(&self) -> &CapabilitySet {
        &self.capabilities
    }

    fn recheck_node(&self, node: &NodeSpec, ctx: &NodeContext) -> Result<(), RuntimeError> {
        let denied = || RuntimeError::CapabilityDenied {
            node: node.id.clone(),
            capability: "scope changed or expired".into(),
        };
        if !ctx
            .capabilities
            .is_narrower_than(&self.capabilities.for_tenant(&ctx.tenant_id))
            || ctx
                .capabilities
                .for_node(node, &ctx.tenant_id, now_unix_ms())
                .map_err(|_| denied())?
                != ctx.capabilities
        {
            return Err(denied());
        }
        Ok(())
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
            None,
        )
        .await
        .map(|(result, _)| result)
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
            None,
        )
        .await
        .map(|(result, _)| result)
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
            None,
        )
        .await
        .map(|(result, _)| result)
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
            None,
        )
        .await
        .map(|(result, _)| result)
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
        self.run_metered(run_id, input, cancellation, parallel, budget, context)
            .await
            .map(|(result, _)| result)
    }

    /// Returns this invocation's additional usage, excluding the opening balance.
    pub async fn run_metered(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
    ) -> Result<(RunResult, ResourceCost), RuntimeError> {
        self.run_metered_with_failure(
            run_id,
            input,
            cancellation,
            parallel,
            budget,
            context,
            &mut None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_metered_with_failure(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
        failed_usage: &mut Option<(ResourceCost, u32)>,
    ) -> Result<(RunResult, ResourceCost), RuntimeError> {
        *failed_usage = None;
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
            Some(failed_usage),
        )
        .await
    }

    /// Context-aware run admission with a checkpoint store. This is the
    /// service/control-plane entry point because it preserves tenant, trace,
    /// deadline and metadata while making the first state transition durable.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_with_cancel_and_budget_context_and_checkpoint(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
        store: Arc<dyn CheckpointStore>,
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
        // Bound caller stack usage when a durable run is nested in an RPC worker.
        Box::pin(self.run_internal(
            run_id.into(),
            input,
            cancellation,
            parallel,
            None,
            Some(store),
            None,
            Some(budget),
            Some(context),
            None,
        ))
        .await
        .map(|(result, _)| result)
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
            None,
        )
        .await
        .map(|(result, _)| result)
    }

    /// Inspect a leased checkpoint for one confirmed application receipt.
    /// Normal resolution admission rechecks the proof before committing.
    pub async fn ready_resolution(
        &self,
        cp: &RunCheckpoint,
    ) -> Result<Option<(String, OrchestrationValue)>, RuntimeError> {
        let Some(ready) = self.ready_step_resolution(cp).await? else {
            return Ok(None);
        };
        cp.resolution_index(&ready.operation_id, None)?;
        Ok(Some((ready.operation_id, ready.output)))
    }

    /// Inspect one ready result without losing the identity of its active step.
    pub async fn ready_step_resolution(
        &self,
        cp: &RunCheckpoint,
    ) -> Result<Option<StepResolution>, RuntimeError> {
        Ok(match self.ready_receipt(cp, false, None).await? {
            Some((
                operation_id,
                step_id,
                ResolutionProof::Ready(output) | ResolutionProof::Metered { output, .. },
            )) => Some(StepResolution {
                operation_id,
                step_id,
                output,
            }),
            _ => None,
        })
    }

    /// Also discover stopped child runs without fabricating a successful output.
    pub async fn has_ready_receipt(&self, cp: &RunCheckpoint) -> Result<bool, RuntimeError> {
        Ok(self.ready_receipt(cp, true, None).await?.is_some())
    }

    /// Include cancellation evidence held by the same store as the checkpoint.
    pub async fn has_ready_receipt_in(
        &self,
        cp: &RunCheckpoint,
        store: &dyn CheckpointStore,
    ) -> Result<bool, RuntimeError> {
        Ok(self.ready_receipt(cp, true, Some(store)).await?.is_some())
    }

    async fn active_proof(
        &self,
        active: &ActiveNode,
        operation: &str,
        store: Option<&dyn CheckpointStore>,
    ) -> Result<ResolutionProof, RuntimeError> {
        let executor = self.registry.executor_for(&active.node)?;
        if let (ActiveNodeOutcome::Waiting { .. }, Some(store)) = (&active.outcome, store) {
            if store
                .wait_cancelled(active)
                .await
                .map_err(|e| RuntimeError::NodeFailed {
                    node: active.node.id.clone(),
                    message: e.to_string(),
                })?
            {
                return Ok(ResolutionProof::Stopped {
                    cause: ResolutionStop::Cancelled,
                    metering: None,
                });
            }
        }
        executor
            .resolution_proof(&active.node, &active.context, operation)
            .await
    }

    async fn ready_receipt(
        &self,
        cp: &RunCheckpoint,
        include_stops: bool,
        store: Option<&dyn CheckpointStore>,
    ) -> Result<Option<(String, String, ResolutionProof)>, RuntimeError> {
        self.validate_checkpoint(cp)?;
        if cp.flow_id != self.flow.id || cp.flow_version != self.flow.version || cp.completed {
            return Err(RuntimeError::InvalidInput(
                "resolution flow mismatch".into(),
            ));
        }
        for active in &cp.active_nodes {
            let inherited = cp.inherited_outcome(active).map(|outcome| ActiveNode {
                outcome,
                ..active.clone()
            });
            let active = inherited.as_ref().unwrap_or(active);
            let operation = match &active.outcome {
                ActiveNodeOutcome::Waiting { wait } => &wait.key,
                ActiveNodeOutcome::Unknown { operation_id, .. } => operation_id,
                _ => continue,
            };
            let ctx = &active.context;
            if ctx.run_id != cp.run_id
                || ctx.node_id != active.node.id
                || ctx.application_id != self.application_id
                || ctx.runtime_id != self.runtime_id
                || ctx.flow_version != cp.flow_version
                || !self.flow.nodes.contains(&active.node)
                || cp
                    .admission
                    .as_ref()
                    .is_none_or(|a| a.context.tenant_id != ctx.tenant_id)
            {
                return Err(RuntimeError::InvalidInput(
                    "resolution context mismatch".into(),
                ));
            }
            let proof = self.active_proof(active, operation, store).await?;
            match proof {
                ResolutionProof::Pending | ResolutionProof::External => continue,
                ResolutionProof::Stopped { .. } if !include_stops => continue,
                _ => {
                    cp.resolution_index(operation, Some(&ctx.step_id))?;
                    return Ok(Some((operation.clone(), ctx.step_id.clone(), proof)));
                }
            }
        }
        Ok(None)
    }

    /// Apply one application receipt, including failures and cancellations.
    /// The admission path rechecks the exact proof before changing state.
    pub async fn resume_ready_checkpoint(
        &self,
        checkpoint: RunCheckpoint,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
        context_override: Option<RunContextOverrides>,
    ) -> Result<Option<RunResult>, RuntimeError> {
        let Some((id, step_id, proof)) = self
            .ready_receipt(&checkpoint, true, Some(store.as_ref()))
            .await?
        else {
            return Ok(None);
        };
        let input = checkpoint
            .input
            .clone()
            .unwrap_or_else(|| checkpoint.state.value.clone());
        let context = merge_checkpoint_context(&checkpoint, context_override);
        // Keep the scheduler out of nested receipt recovery futures.
        Box::pin(self.run_internal(
            checkpoint.run_id.clone(),
            input,
            cancellation,
            parallel,
            Some(checkpoint),
            Some(store),
            Some((id, ResolutionRequest::Receipt { step_id, proof })),
            None,
            Some(context),
            None,
        ))
        .await
        .map(|(result, _)| Some(result))
    }

    pub async fn resume_from_checkpoint(
        &self,
        checkpoint: RunCheckpoint,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
    ) -> Result<RunResult, RuntimeError> {
        self.resume_from_checkpoint_with_context(checkpoint, cancellation, parallel, store, None)
            .await
    }

    /// Resumes a checkpoint while restoring host metadata that is not part of
    /// the historical checkpoint payload. Control planes use this overload to
    /// re-attach the admitted tenant after a process restart.
    pub async fn resume_from_checkpoint_with_context(
        &self,
        checkpoint: RunCheckpoint,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
        context_override: Option<RunContextOverrides>,
    ) -> Result<RunResult, RuntimeError> {
        let input = checkpoint
            .input
            .clone()
            .unwrap_or_else(|| checkpoint.state.value.clone());
        let context = merge_checkpoint_context(&checkpoint, context_override);
        self.run_internal(
            checkpoint.run_id.clone(),
            input,
            cancellation,
            parallel,
            Some(checkpoint),
            Some(store),
            None,
            None,
            Some(context),
            None,
        )
        .await
        .map(|(result, _)| result)
    }

    /// Resolves a durable wait or unknown external operation with an
    /// externally verified output and continues the graph from its checkpoint.
    /// The runtime never invents this output and never retries the side effect.
    pub async fn resume_from_checkpoint_with_resolution(
        &self,
        checkpoint: RunCheckpoint,
        operation_id: impl Into<String>,
        resolved_output: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
    ) -> Result<RunResult, RuntimeError> {
        self.resume_from_checkpoint_with_resolution_and_context(
            checkpoint,
            operation_id,
            resolved_output,
            cancellation,
            parallel,
            store,
            None,
        )
        .await
    }

    /// Resolution counterpart to `resume_from_checkpoint_with_context`.
    #[allow(clippy::too_many_arguments)]
    pub async fn resume_from_checkpoint_with_resolution_and_context(
        &self,
        checkpoint: RunCheckpoint,
        operation_id: impl Into<String>,
        resolved_output: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
        context_override: Option<RunContextOverrides>,
    ) -> Result<RunResult, RuntimeError> {
        self.resume_resolution(
            checkpoint,
            operation_id.into(),
            ResolutionRequest::Output {
                step_id: None,
                value: resolved_output,
                identity: None,
            },
            cancellation,
            parallel,
            store,
            context_override,
        )
        .await
    }

    /// Resume exactly one step when an operation or wait key is shared.
    pub async fn resume_from_checkpoint_with_step_resolution(
        &self,
        checkpoint: RunCheckpoint,
        resolution: StepResolution,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
        context_override: Option<RunContextOverrides>,
    ) -> Result<RunResult, RuntimeError> {
        self.resume_resolution(
            checkpoint,
            resolution.operation_id,
            ResolutionRequest::Output {
                step_id: Some(resolution.step_id),
                value: resolution.output,
                identity: None,
            },
            cancellation,
            parallel,
            store,
            context_override,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn resume_resolution(
        &self,
        checkpoint: RunCheckpoint,
        operation_id: String,
        request: ResolutionRequest,
        cancellation: &CancellationHandle,
        parallel: bool,
        store: Arc<dyn CheckpointStore>,
        context_override: Option<RunContextOverrides>,
    ) -> Result<RunResult, RuntimeError> {
        let input = checkpoint
            .input
            .clone()
            .unwrap_or_else(|| checkpoint.state.value.clone());
        let context = merge_checkpoint_context(&checkpoint, context_override);
        self.run_internal(
            checkpoint.run_id.clone(),
            input,
            cancellation,
            parallel,
            Some(checkpoint),
            Some(store),
            Some((operation_id, request)),
            None,
            Some(context),
            None,
        )
        .await
        .map(|(result, _)| result)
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
        resolution: Option<(String, ResolutionRequest)>,
        budget_override: Option<BudgetSnapshot>,
        context_overrides: Option<RunContextOverrides>,
        failed_usage: Option<&mut Option<(ResourceCost, u32)>>,
    ) -> Result<(RunResult, ResourceCost), RuntimeError> {
        observation::observe(
            "orchestration.run",
            // Keep the large graph state machine out of nested observer
            // futures, including on debug builds with default worker stacks.
            Box::pin(self.run_inner(
                run_id,
                input,
                cancellation,
                parallel,
                initial_checkpoint,
                checkpoint_store,
                resolution,
                budget_override,
                context_overrides,
                failed_usage,
            )),
            observation::Outcome::runtime,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_inner(
        &self,
        run_id: String,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
        mut initial_checkpoint: Option<RunCheckpoint>,
        checkpoint_store: Option<Arc<dyn CheckpointStore>>,
        resolution: Option<(String, ResolutionRequest)>,
        budget_override: Option<BudgetSnapshot>,
        context_overrides: Option<RunContextOverrides>,
        failed_usage: Option<&mut Option<(ResourceCost, u32)>>,
    ) -> Result<(RunResult, ResourceCost), RuntimeError> {
        let atomic = checkpoint_store
            .as_ref()
            .is_some_and(|store| store.atomic_store().is_some());
        self.require_checkpoint_for_writes(checkpoint_store.is_some())?;
        if self.outbox_projection.is_some() && !atomic {
            return Err(RuntimeError::InvalidInput(
                "outbox projection requires an atomic checkpoint store".into(),
            ));
        }
        if let (Some(cp), Some(stream)) = (&checkpoint_store, &self.event_store) {
            if atomic && !std::ptr::addr_eq(Arc::as_ptr(cp), Arc::as_ptr(stream)) {
                return Err(RuntimeError::InvalidInput(
                    "separate event store conflicts with atomic checkpoint store".into(),
                ));
            }
        }
        let budget_override = initial_checkpoint
            .as_ref()
            .and_then(|cp| cp.admission.as_ref().map(|a| a.budget.clone()))
            .or(budget_override);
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
        let resources = budget_override.unwrap_or_else(|| BudgetSnapshot {
            max_concurrency: if parallel { max_steps } else { 1 },
            ..BudgetSnapshot::new(max_steps, max_wall_time_ms)
        });
        if resources.active_concurrency >= resources.max_concurrency
            || resources.consumed_bytes > resources.max_bytes
            || resources.consumed_external_calls > resources.max_external_calls
            || resources.consumed_cost_micros > resources.max_cost_micros
        {
            return Err(RuntimeError::InvalidInput(
                "resource budget is overspent or has no available concurrency".into(),
            ));
        }
        let available = resources.max_concurrency - resources.active_concurrency;
        if let Some(checkpoint) = &initial_checkpoint {
            self.check_live_checkpoint(checkpoint).await?;
            self.validate_checkpoint(checkpoint)?;
            match &checkpoint.status {
                CheckpointStatus::Failed { .. } | CheckpointStatus::Cancelled => {
                    return Err(checkpoint
                        .status
                        .terminal_error(&run_id)
                        .expect("terminal failure"));
                }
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
                CheckpointStatus::Paused if resolution.is_none() && cancellation.is_paused() => {
                    return Err(RuntimeError::Paused(run_id.clone()));
                }
                CheckpointStatus::InFlight { .. }
                | CheckpointStatus::Waiting { .. }
                | CheckpointStatus::Unknown { .. } => {}
                CheckpointStatus::Paused => {}
                CheckpointStatus::Completed => {
                    return checkpoint_result(checkpoint.clone())
                        .map(|r| (r, ResourceCost::default()))
                        .ok_or_else(|| RuntimeError::NodeFailed {
                            node: run_id.clone(),
                            message: "completed checkpoint has no output".into(),
                        });
                }
                CheckpointStatus::InProgress => {}
            }
        }
        self.admit_input(&input)?;

        let started_at = Instant::now();
        let budget_remaining_ms = max_wall_time_ms.saturating_sub(consumed_wall_time_ms);
        let now_ms = now_unix_ms();
        let context_overrides = context_overrides.unwrap_or_default();
        if let Some(saved) = initial_checkpoint
            .as_ref()
            .and_then(|cp| cp.admission.as_ref())
        {
            saved.validate_override(&context_overrides)?;
        }
        let run_capabilities = self
            .capabilities
            .admit_tenant(
                &context_overrides.tenant_id,
                context_overrides.capabilities.as_ref(),
            )
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        self.check_live(&context_overrides.tenant_id, &run_capabilities, "admission")
            .await?;
        if let Some(store) = &checkpoint_store {
            if !context_overrides.tenant_id.trim().is_empty() {
                store
                    .bind_run_tenant(&run_id, &context_overrides.tenant_id)
                    .await
                    .map_err(|error| RuntimeError::NodeFailed {
                        node: "durable-tenant-binding".into(),
                        message: error.to_string(),
                    })?;
            }
        }
        let mut recovered = None;
        if let Some(cp) = initial_checkpoint.as_ref().filter(|cp| {
            resolution.is_none() && matches!(cp.status, CheckpointStatus::InFlight { .. })
        }) {
            recovered = Some(
                self.recover_batch(cp, &run_capabilities, checkpoint_store.as_deref())
                    .await?,
            );
        }
        let fencing_token = if context_overrides.fencing_token != 0 {
            context_overrides.fencing_token
        } else {
            initial_checkpoint
                .as_ref()
                .map(|checkpoint| checkpoint.fencing_token)
                .unwrap_or(0)
        };
        let effective_remaining_ms = context_overrides
            .deadline_unix_ms
            .map(|deadline| budget_remaining_ms.min(deadline.saturating_sub(now_ms)))
            .unwrap_or(budget_remaining_ms);
        let deadline = started_at
            .checked_add(Duration::from_millis(effective_remaining_ms))
            .ok_or(RuntimeError::WallTimeExceeded)?;
        let run_deadline_unix_ms = Some(now_ms.saturating_add(effective_remaining_ms));
        let mut admission = RunBudget::new(
            resources.clone(),
            started_at,
            RunContextOverrides {
                deadline_unix_ms: run_deadline_unix_ms,
                capabilities: Some(run_capabilities.clone()),
                initial_state: None,
                fencing_token: 0,
                ..context_overrides.clone()
            },
        );
        admission.deployment_digest = self.deployment_digest;
        admission.start_digest = initial_checkpoint
            .as_ref()
            .and_then(|cp| cp.admission.as_ref()?.start_digest)
            .or(self.start_digest);
        if let Some(saved) = initial_checkpoint
            .as_ref()
            .and_then(|cp| cp.admission.as_ref())
        {
            admission.operations.clone_from(&saved.operations);
            admission
                .resolution_digests
                .clone_from(&saved.resolution_digests);
            admission
                .child_reservations
                .clone_from(&saved.child_reservations);
        }
        let mut pending = PendingInputs::new(
            &self.flow,
            &input,
            initial_checkpoint.as_ref(),
            &self.joins,
            &self.omitted_schedules,
        )?;
        let mut state = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.state.clone())
            .unwrap_or_else(|| {
                RunState::new(
                    context_overrides
                        .initial_state
                        .clone()
                        .unwrap_or_else(|| input.clone()),
                )
            });
        self.schemas
            .validate(&self.flow.state_schema, &state.value)
            .map_err(|error| RuntimeError::InvalidInput(format!("initial state: {error}")))?;
        let mut terminal = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.terminal.clone())
            .unwrap_or_default();
        let mut events = RunEvents {
            atomic,
            values: initial_checkpoint
                .as_ref()
                .map(|checkpoint| checkpoint.events.clone())
                .unwrap_or_default(),
        };
        let checkpoint_store = match checkpoint_store {
            Some(s) => Some(Arc::new(
                CheckpointWriter::new(self, s, initial_checkpoint.as_ref()).await?,
            )),
            None => None,
        };
        let mut completed_nodes = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.completed_nodes.clone())
            .unwrap_or_default();
        let mut active_nodes = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.active_nodes.clone())
            .unwrap_or_default();
        if let Some(cp) = &initial_checkpoint {
            for active in &mut active_nodes {
                if let Some(outcome) = cp.inherited_outcome(active) {
                    active.outcome = outcome;
                }
            }
        }
        let mut checkpoint_revision = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.checkpoint_version)
            .unwrap_or(0);
        let mut steps = initial_checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.steps)
            .unwrap_or(0)
            .max(consumed_steps);
        let resuming_from_paused = initial_checkpoint.as_ref().is_some_and(|checkpoint| {
            matches!(checkpoint.status, CheckpointStatus::Paused)
                && !cancellation.is_paused()
                && !cancellation.is_cancelled()
        });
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
        if resuming_from_paused {
            self.record(
                &mut events,
                OrchestrationEvent {
                    event_id: format!("{run_id}:resumed:{}", checkpoint_revision.saturating_add(1)),
                    run_id: run_id.clone(),
                    step_id: None,
                    node_id: None,
                    kind: EventKind::RunResumed,
                    payload: None,
                },
            )
            .await?;
        }
        let has_resolution = resolution.is_some();
        let mut receipt = None;
        let mut deferred = initial_checkpoint
            .as_ref()
            .and_then(|cp| cp.admission.as_ref()?.deferred_failure.clone());
        if let Some((operation_id, request)) = resolution {
            let step = match &request {
                ResolutionRequest::Output { step_id, .. } => step_id.as_deref(),
                ResolutionRequest::Receipt { step_id, .. } => Some(step_id.as_str()),
            };
            let active_index = initial_checkpoint
                .as_ref()
                .ok_or_else(|| RuntimeError::InvalidInput("resolution needs a checkpoint".into()))?
                .resolution_index(&operation_id, step)?;
            let active = active_nodes.remove(active_index);
            let executor = self.registry.executor_for(&active.node)?;
            let mismatch = || RuntimeError::NodeFailed {
                node: active.node.id.clone(),
                message: "missing or mismatched application receipt".into(),
            };
            let proof = self
                .active_proof(
                    &active,
                    &operation_id,
                    checkpoint_store
                        .as_ref()
                        .map(|writer| writer.store.as_ref()),
                )
                .await?;
            let proof = match request {
                ResolutionRequest::Receipt {
                    proof: expected, ..
                } if expected == proof => proof,
                ResolutionRequest::Output {
                    value, identity, ..
                } => {
                    if let Some(identity) = identity {
                        admission
                            .resolution_digests
                            .insert(identity.key, identity.intent);
                    }
                    match proof {
                        ResolutionProof::External => ResolutionProof::Ready(value),
                        ResolutionProof::Ready(ref output)
                        | ResolutionProof::Metered { ref output, .. }
                            if output == &value =>
                        {
                            proof
                        }
                        _ => return Err(mismatch()),
                    }
                }
                _ => return Err(mismatch()),
            };
            if let ResolutionProof::Stopped {
                ref cause,
                metering,
            } = proof
            {
                if let Some((usage, actual)) = metering {
                    if *cause == ResolutionStop::Cancelled
                        && actual == 0
                        && usage == ResourceCost::default()
                    {
                        admission.release_unstarted(&active.context, &mut steps)?;
                    } else {
                        admission.settle_receipt(&active.context, &mut steps, usage, actual)?;
                    }
                }
                if matches!(active.outcome, ActiveNodeOutcome::Unknown { .. }) {
                    executor
                        .confirm_stop(&active.node, &active.context, &operation_id, &proof)
                        .await?;
                }
                let (error, kind) = match cause.clone() {
                    ResolutionStop::Failed(message) => (
                        RuntimeError::NodeFailed {
                            node: active.node.id.clone(),
                            message,
                        },
                        EventKind::NodeFailed,
                    ),
                    ResolutionStop::Cancelled => (
                        RuntimeError::Cancelled(run_id.clone()),
                        EventKind::RunCancelled,
                    ),
                };
                if kind == EventKind::NodeFailed || (deferred.is_none() && active_nodes.is_empty())
                {
                    self.record(
                        &mut events,
                        OrchestrationEvent {
                            event_id: if kind == EventKind::NodeFailed {
                                node_event_id(
                                    &active.context.step_id,
                                    active.context.attempt,
                                    "failed",
                                )
                            } else {
                                format!("{run_id}:cancelled")
                            },
                            run_id: run_id.clone(),
                            step_id: Some(active.context.step_id.clone()),
                            node_id: Some(active.node.id.clone()),
                            kind,
                            payload: None,
                        },
                    )
                    .await?;
                }
                let routed = match &error {
                    RuntimeError::NodeFailed { message, .. } => {
                        self.route_failure(
                            &active.context,
                            "node_failed",
                            message,
                            &mut pending,
                            &mut completed_nodes,
                            &mut events,
                        )
                        .await?
                    }
                    _ => false,
                };
                if !routed {
                    deferred.get_or_insert_with(|| CheckpointStatus::failure(&run_id, &error));
                }
            } else {
                let resolved_output = match proof {
                    ResolutionProof::Ready(output) => output,
                    ResolutionProof::Metered {
                        output,
                        usage,
                        steps: actual,
                    } => {
                        admission.settle_receipt(&active.context, &mut steps, usage, actual)?;
                        output
                    }
                    _ => return Err(mismatch()),
                };
                self.validate_resolution_output(&active.node, &resolved_output)?;
                if matches!(active.outcome, ActiveNodeOutcome::Unknown { .. }) {
                    executor
                        .confirm_resolution(
                            &active.node,
                            &active.context,
                            &operation_id,
                            &resolved_output,
                        )
                        .await?;
                }
                if let Some(handler) = &self.registry.commands {
                    receipt = handler
                        .prepare_resolution(&active, &resolved_output)
                        .await?;
                    if let Some(id) = receipt.as_ref().and_then(|r| r.input_receipt_id()) {
                        self.record_input(&mut events, &active.context, id).await?;
                    }
                }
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
                let event = receipt.as_ref().and_then(|r| r.input_event_type());
                if !self.queue_success(
                    &active.node.id,
                    &resolved_output,
                    &state,
                    event,
                    &mut pending,
                ) {
                    terminal.push((active.node.id, resolved_output));
                }
            }
        }
        if has_resolution {
            self.joins.seal(&mut pending)?;
        }
        if has_resolution && !active_nodes.is_empty() {
            admission.deferred_failure = deferred;
            for active in &mut active_nodes {
                active
                    .context
                    .capabilities
                    .names
                    .retain(|name| run_capabilities.allows(name));
                active.context.deadline_unix_ms =
                    active.context.deadline_unix_ms.min(run_deadline_unix_ms);
            }
            let (status, error) = active_nodes
                .iter()
                .find_map(|active| match &active.outcome {
                    ActiveNodeOutcome::Waiting { wait } => Some((
                        CheckpointStatus::Waiting {
                            node_id: active.node.id.clone(),
                            wait: wait.clone(),
                        },
                        RuntimeError::Waiting {
                            node: active.node.id.clone(),
                            wait: wait.clone(),
                        },
                    )),
                    ActiveNodeOutcome::Unknown {
                        operation_id,
                        reason,
                    } => Some((
                        CheckpointStatus::Unknown {
                            node_id: active.node.id.clone(),
                            operation_id: operation_id.clone(),
                            reason: reason.clone(),
                        },
                        RuntimeError::Unknown {
                            node: active.node.id.clone(),
                            operation_id: operation_id.clone(),
                            reason: reason.clone(),
                        },
                    )),
                    ActiveNodeOutcome::InFlight | ActiveNodeOutcome::RetryScheduled { .. } => None,
                })
                .ok_or_else(|| RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "active checkpoint has no resolvable outcome".into(),
                })?;
            if let Some(store) = &checkpoint_store {
                persist_checkpoint(
                    store,
                    make_checkpoint(
                        &admission,
                        &run_id,
                        &self.flow,
                        &input,
                        &state,
                        &pending,
                        &completed_nodes,
                        &terminal,
                        &events,
                        steps,
                        fencing_token,
                        active_nodes,
                        status,
                        None,
                    ),
                    &mut checkpoint_revision,
                )
                .await?;
                if let Some(receipt) = receipt {
                    receipt.acknowledge().await?;
                }
            }
            return Err(error);
        }
        // Older checkpoints may already contain an early cancellation event.
        if matches!(deferred, Some(CheckpointStatus::Cancelled))
            && !events.iter().any(|e| e.kind == EventKind::RunCancelled)
        {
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
        // Preserve the in-flight snapshot until the full batch is reduced.
        if let Some(store) = checkpoint_store.as_ref().filter(|_| recovered.is_none()) {
            persist_checkpoint(
                store,
                make_checkpoint(
                    &admission,
                    &run_id,
                    &self.flow,
                    &input,
                    &state,
                    &pending,
                    &completed_nodes,
                    &terminal,
                    &events,
                    steps,
                    fencing_token,
                    Vec::new(),
                    deferred.clone().unwrap_or(CheckpointStatus::InProgress),
                    None,
                ),
                &mut checkpoint_revision,
            )
            .await?;
            if let Some(receipt) = receipt {
                receipt.acknowledge().await?;
            }
        }
        if let Some(error) = deferred.and_then(|status| status.terminal_error(&run_id)) {
            return Err(error);
        }

        while recovered.is_some()
            || if self.flow.policies.allow_cycles {
                !pending.values.is_empty()
            } else {
                completed_nodes.len() < self.flow.nodes.len()
            }
        {
            let recovering = recovered.is_some();
            if !recovering {
                admission.operations.clear();
                admission.child_reservations.clear();
            }
            let mut outcomes = if let Some(mut batch) = recovered.take() {
                if !batch.queued.is_empty() || !batch.settled.is_empty() {
                    let mut budget = WaveBudget {
                        steps,
                        parent_slots: batch.outcomes.len() as u32,
                        ledger: admission,
                        revision: checkpoint_revision,
                        durable: checkpoint_store.clone().zip(initial_checkpoint.clone()),
                        dirty: false,
                        staged_steps: Vec::new(),
                    };
                    if let Some((_, cp)) = &mut budget.durable {
                        cp.fencing_token = fencing_token;
                    }
                    self.resume_queued(
                        &mut batch,
                        &mut budget,
                        cancellation,
                        deadline,
                        &mut events,
                    )
                    .await?;
                    if let Some((_, cp)) = budget.durable.take() {
                        initial_checkpoint = Some(cp);
                    }
                    checkpoint_revision = budget.revision;
                    steps = budget.steps;
                    admission = budget.ledger;
                }
                let mut outcomes = batch.outcomes;
                // Legacy active records may predate per-node deadlines. Bind
                // them to the effective admission before persisting a wait.
                for (_, ctx, _, _) in outcomes.iter_mut().flatten() {
                    ctx.deadline_unix_ms = match (ctx.deadline_unix_ms, run_deadline_unix_ms) {
                        (Some(old), Some(current)) => Some(old.min(current)),
                        (old, current) => old.or(current),
                    };
                }
                let mut retry = Vec::new();
                let mut causes = Vec::new();
                let mut indices = Vec::new();
                for (node, ctx, outcome, executor) in outcomes.iter().flatten() {
                    if matches!(outcome, NodeOutcome::Failed(_))
                        && node.failure_policy()? == Some(EdgeErrorPolicy::MarkUnknown)
                    {
                        continue;
                    }
                    if (!admission.child_reservations.contains_key(&ctx.step_id)
                        && admission
                            .operations
                            .get(&ctx.step_id)
                            .and_then(OperationBinding::reserved_usage)
                            .is_none())
                        || !matches!(
                            outcome,
                            NodeOutcome::Completed { .. }
                                | NodeOutcome::Failed(_)
                                | NodeOutcome::Cancelled
                        )
                    {
                        continue;
                    }
                    let Some(id) = executor.interrupted_operation_id(node, ctx) else {
                        continue;
                    };
                    let proof = executor.resolution_proof(node, ctx, &id).await?;
                    match (outcome, proof) {
                        (
                            NodeOutcome::Completed { output, .. },
                            ResolutionProof::Metered {
                                output: saved,
                                usage,
                                steps: actual,
                            },
                        ) if output == &saved => {
                            admission.settle_receipt(ctx, &mut steps, usage, actual)?
                        }
                        (
                            NodeOutcome::Failed(failure),
                            ResolutionProof::Stopped {
                                cause: ResolutionStop::Failed(saved),
                                metering: Some((usage, actual)),
                            },
                        ) if failure.message == saved => {
                            admission.settle_receipt(ctx, &mut steps, usage, actual)?
                        }
                        (
                            NodeOutcome::Cancelled,
                            ResolutionProof::Stopped {
                                cause: ResolutionStop::Cancelled,
                                metering: Some((usage, actual)),
                            },
                        ) => {
                            if actual == 0 && usage == ResourceCost::default() {
                                admission.release_unstarted(ctx, &mut steps)?;
                            } else {
                                admission.settle_receipt(ctx, &mut steps, usage, actual)?;
                            }
                        }
                        (
                            _,
                            ResolutionProof::Metered { .. }
                            | ResolutionProof::Stopped {
                                metering: Some(_), ..
                            },
                        ) => {
                            return Err(RuntimeError::InvalidInput(
                                "operation recovery receipt mismatch".into(),
                            ))
                        }
                        // No authoritative meter. Retain the reservation.
                        _ => {}
                    }
                }
                for (i, entry) in outcomes.iter().enumerate() {
                    if let Ok((node, ctx, NodeOutcome::Failed(failure), executor)) = entry {
                        if failure.retryable
                            && node.retry_policy()?.permits(
                                ctx.attempt,
                                node.max_attempts,
                                &failure.code,
                            )
                        {
                            indices.push(i);
                            causes.push(failure.code.clone());
                            retry.push((node.clone(), executor.clone(), ctx.clone()));
                        }
                    }
                }
                if !retry.is_empty() {
                    let mut budget = WaveBudget {
                        steps,
                        parent_slots: outcomes.len() as u32,
                        ledger: admission,
                        revision: checkpoint_revision,
                        durable: checkpoint_store.clone().zip(initial_checkpoint.clone()),
                        dirty: false,
                        staged_steps: Vec::new(),
                    };
                    if let Some((_, cp)) = &mut budget.durable {
                        cp.fencing_token = fencing_token;
                    }
                    let results = self
                        .execute_batch(
                            &retry,
                            cancellation,
                            deadline,
                            &mut budget,
                            &mut events,
                            wave::BatchStart::Recovery(&causes),
                        )
                        .await?;
                    for (index, result) in indices.into_iter().zip(results) {
                        outcomes[index] = result;
                    }
                    checkpoint_revision = budget.revision;
                    steps = budget.steps;
                    admission = budget.ledger;
                }
                outcomes
            } else {
                if cancellation.is_paused() {
                    self.record(
                        &mut events,
                        OrchestrationEvent {
                            event_id: format!(
                                "{run_id}:paused:{}",
                                checkpoint_revision.saturating_add(1)
                            ),
                            run_id: run_id.clone(),
                            step_id: None,
                            node_id: None,
                            kind: EventKind::RunPaused,
                            payload: None,
                        },
                    )
                    .await?;
                    if let Some(store) = &checkpoint_store {
                        persist_checkpoint(
                            store,
                            make_checkpoint(
                                &admission,
                                &run_id,
                                &self.flow,
                                &input,
                                &state,
                                &pending,
                                &completed_nodes,
                                &terminal,
                                &events,
                                steps,
                                fencing_token,
                                Vec::new(),
                                CheckpointStatus::Paused,
                                None,
                            ),
                            &mut checkpoint_revision,
                        )
                        .await?;
                    }
                    tokio_orchestration::select! {
                        _ = cancellation.resumed() => {},
                        _ = cancellation.cancelled() => {},
                    }
                    if cancellation.is_cancelled() {
                        continue;
                    }
                    self.record(
                        &mut events,
                        OrchestrationEvent {
                            event_id: format!(
                                "{run_id}:resumed:{}",
                                checkpoint_revision.saturating_add(1)
                            ),
                            run_id: run_id.clone(),
                            step_id: None,
                            node_id: None,
                            kind: EventKind::RunResumed,
                            payload: None,
                        },
                    )
                    .await?;
                    if let Some(store) = &checkpoint_store {
                        persist_checkpoint(
                            store,
                            make_checkpoint(
                                &admission,
                                &run_id,
                                &self.flow,
                                &input,
                                &state,
                                &pending,
                                &completed_nodes,
                                &terminal,
                                &events,
                                steps,
                                fencing_token,
                                Vec::new(),
                                CheckpointStatus::InProgress,
                                None,
                            ),
                            &mut checkpoint_revision,
                        )
                        .await?;
                    }
                }
                let (mut ready, skipped) = self.ready_nodes(
                    &pending,
                    &completed_nodes,
                    parallel || pending.routes.is_some(),
                );
                pending.order(&mut ready);
                let now = now_unix_ms();
                let mut earliest = None;
                let mut runnable = Vec::new();
                for id in ready {
                    match self.retry_due(&id, &events.values)? {
                        Some(due) if due > now => {
                            earliest = Some(earliest.map_or(due, |old: u64| old.min(due)));
                        }
                        _ => runnable.push(id),
                    }
                }
                ready = runnable;
                if !parallel {
                    ready.truncate(1);
                }
                if let Some(due) = earliest.filter(|_| {
                    ready.is_empty()
                        && skipped.is_empty()
                        && !cancellation.is_cancelled()
                        && Instant::now() < deadline
                }) {
                    let mut pause = cancellation.subscribe_pause();
                    if *pause.borrow_and_update() {
                        continue;
                    }
                    let wait = std::time::Duration::from_millis(due - now)
                        .min(deadline.saturating_duration_since(Instant::now()));
                    tokio_orchestration::select! {
                        _=tokio_orchestration::time::sleep(wait)=>{},
                        _=cancellation.cancelled()=>{},
                        _=pause.changed()=>{},
                    }
                    continue;
                }
                let prior_loops = pending.loops.state.clone();
                let prior_joins = pending.joins.clone();
                let mut budget = WaveBudget {
                    steps,
                    parent_slots: ready.len() as u32,
                    ledger: admission.clone(),
                    revision: checkpoint_revision,
                    durable: None,
                    dirty: false,
                    staged_steps: Vec::with_capacity(ready.len()),
                };
                let planned = (|| -> Result<_, RuntimeError> {
                    self.check_limits(
                        &run_id,
                        cancellation,
                        deadline,
                        max_steps.saturating_sub(steps),
                        ready.len(),
                    )?;
                    pending.loops.reserve(&ready, pending.routes.as_ref())?;
                    self.joins.check_thresholds(
                        &self.flow,
                        &pending,
                        &completed_nodes,
                        &events.values,
                    )?;
                    let mut join_inputs = self.prepare_joins(&mut pending, &ready)?;
                    let mut jobs = Vec::with_capacity(ready.len());
                    for node_id in &ready {
                        let node =
                            self.flow
                                .node(node_id)
                                .ok_or_else(|| RuntimeError::NodeFailed {
                                    node: node_id.clone(),
                                    message: "node disappeared from flow".into(),
                                })?;
                        let effective = run_capabilities
                            .for_node(node, &context_overrides.tenant_id, now_unix_ms())
                            .map_err(
                                |parrot_orchestration_core::CapabilityError::Denied(capability)| {
                                    RuntimeError::CapabilityDenied {
                                        node: node.id.clone(),
                                        capability,
                                    }
                                },
                            )?;
                        let input = join_inputs.remove(node_id).unwrap_or_else(|| {
                            combine_inputs(pending.values.get(node_id).cloned().unwrap_or_default())
                        });
                        self.schemas
                            .validate(&node.input_schema, &input)
                            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
                        let executor = self.registry.executor_for(node)?;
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
                            capabilities: effective,
                            budget: BudgetSnapshot {
                                max_steps,
                                consumed_steps: steps,
                                max_wall_time_ms,
                                consumed_wall_time_ms: consumed_wall_time_ms
                                    .saturating_add(started_at.elapsed().as_millis() as u64),
                                ..resources.clone()
                            },
                            trace: TraceContext {
                                trace_id: if context_overrides.trace.trace_id.is_empty() {
                                    run_id.clone()
                                } else {
                                    context_overrides.trace.trace_id.clone()
                                },
                                span_id: format!("{run_id}:step:{step}"),
                                parent_span_id: context_overrides
                                    .trace
                                    .parent_span_id
                                    .clone()
                                    .or_else(|| {
                                        (!context_overrides.trace.span_id.is_empty())
                                            .then(|| context_overrides.trace.span_id.clone())
                                    }),
                            },
                            deadline_unix_ms: run_deadline_unix_ms,
                        };
                        jobs.push((node.clone(), executor, context));
                    }

                    let width = if parallel { available as usize } else { 1 };
                    if parallel {
                        for batch in jobs.chunks_mut(width) {
                            let active = resources.active_concurrency + batch.len() as u32;
                            for (_, _, context) in batch {
                                context.budget.active_concurrency = active;
                            }
                        }
                    }

                    self.stage_operations(&jobs, &mut budget.ledger)?;
                    let mut prepared = budget.allocate_initial(&jobs)?;
                    let width = if let Some(controller) = &self.concurrency {
                        let tickets = controller
                            .enqueue(jobs.iter().map(|(node, _, ctx)| (node, ctx)), available)?;
                        for (allocation, ticket) in prepared.iter_mut().zip(tickets) {
                            allocation.ticket = Some(ticket);
                        }
                        jobs.len().max(1)
                    } else {
                        width
                    };
                    Ok((jobs, prepared, width))
                })();
                let (jobs, mut prepared, width) = match planned {
                    Ok(plan) => plan,
                    Err(error) => {
                        pending.loops.state = prior_loops;
                        pending.joins = prior_joins;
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
                        if let Some(store) = &checkpoint_store {
                            persist_checkpoint(
                                store,
                                make_checkpoint(
                                    &admission,
                                    &run_id,
                                    &self.flow,
                                    &input,
                                    &state,
                                    &pending,
                                    &completed_nodes,
                                    &terminal,
                                    &events,
                                    steps,
                                    fencing_token,
                                    Vec::new(),
                                    CheckpointStatus::failure(&run_id, &error),
                                    None,
                                ),
                                &mut checkpoint_revision,
                            )
                            .await?;
                        }
                        return Err(error);
                    }
                };
                let advanced = !skipped.is_empty();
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
                    if advanced {
                        continue;
                    }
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

                for id in &ready {
                    pending.remove(id);
                }
                for (node, _, context) in &jobs {
                    self.record(
                        &mut events,
                        OrchestrationEvent {
                            event_id: format!("{}:scheduled", context.step_id),
                            run_id: run_id.clone(),
                            step_id: Some(context.step_id.clone()),
                            node_id: Some(node.id.clone()),
                            kind: EventKind::NodeScheduled,
                            payload: Some(context.input.clone()),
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
                }

                if let Some(store) = &checkpoint_store {
                    let active_nodes = jobs
                        .iter()
                        .zip(&prepared)
                        .map(|((node, _, _), allocation)| ActiveNode {
                            node: node.clone(),
                            context: allocation.context.clone(),
                            outcome: ActiveNodeOutcome::InFlight,
                        })
                        .collect();
                    let mut checkpoint = make_checkpoint(
                        &budget.ledger,
                        &run_id,
                        &self.flow,
                        &input,
                        &state,
                        &pending,
                        &completed_nodes,
                        &terminal,
                        &events,
                        budget.steps,
                        fencing_token,
                        active_nodes,
                        CheckpointStatus::InFlight { node_ids: ready },
                        None,
                    );
                    self.initial_tickets(&mut checkpoint, store, &prepared);
                    budget.durable = Some((store.clone(), checkpoint));
                    budget.dirty = true;
                }
                budget.flush().await?;
                let mut outcomes = Vec::with_capacity(jobs.len());
                for (batch, reservations) in jobs.chunks(width).zip(prepared.chunks_mut(width)) {
                    outcomes.extend(
                        self.execute_batch(
                            batch,
                            cancellation,
                            deadline,
                            &mut budget,
                            &mut events,
                            wave::BatchStart::Initial(reservations),
                        )
                        .await?,
                    );
                }
                checkpoint_revision = budget.revision;
                steps = budget.steps;
                admission = budget.ledger;
                outcomes
            };
            // Classify before sorting so a sibling failure cannot discard an
            // unresolved write. A subsequent authoritative stop is final.
            for (node, ctx, outcome, _) in outcomes.iter_mut().flatten() {
                if node.failure_policy()? == Some(EdgeErrorPolicy::MarkUnknown)
                    && matches!(
                        outcome,
                        NodeOutcome::Failed(_) | NodeOutcome::Unknown { .. }
                    )
                {
                    let binding = admission.operations.get(&ctx.step_id).ok_or_else(|| {
                        RuntimeError::InvalidInput("missing failure operation".into())
                    })?;
                    if matches!(outcome, NodeOutcome::Failed(_)) {
                        *outcome = NodeOutcome::Unknown {
                            operation_id: binding.operation_id.clone(),
                            reason: "failure requires operation reconciliation".into(),
                        };
                    } else if matches!(outcome, NodeOutcome::Unknown { operation_id, .. } if *operation_id != binding.operation_id)
                    {
                        *outcome = NodeOutcome::Unknown {
                            operation_id: binding.operation_id.clone(),
                            reason: "reported operation differs from admitted operation".into(),
                        };
                    }
                }
            }
            outcomes.sort_by_key(|outcome| match outcome {
                Ok((_, _, NodeOutcome::Completed { .. }, _)) => 0,
                Ok((_, _, NodeOutcome::Waiting(_), _))
                | Ok((_, _, NodeOutcome::Unknown { .. }, _)) => 1,
                _ => 2,
            });
            let mut blocked_nodes = Vec::new();
            let mut blocked_status = None;
            let mut blocked_error = None;
            let mut stopped = None;
            let mut acknowledgements = Vec::new();
            let mut rejected = Vec::new();
            for outcome in outcomes {
                let (node, context, outcome, executor) = match outcome {
                    Ok(value) => value,
                    Err(error) => {
                        if blocked_status.is_some() && matches!(error, RuntimeError::Cancelled(_)) {
                            stopped = Some(error);
                            break;
                        }
                        let (kind, node_id, event_id) = match &error {
                            RuntimeError::Cancelled(_) => {
                                (EventKind::RunCancelled, None, format!("{run_id}:cancelled"))
                            }
                            RuntimeError::NodeFailed { node, .. }
                            | RuntimeError::ResourceExhausted { node, .. }
                            | RuntimeError::NodeTimeout { node } => (
                                EventKind::NodeFailed,
                                Some(node.clone()),
                                format!("{run_id}:{}:failed", node),
                            ),
                            _ => (EventKind::NodeFailed, None, format!("{run_id}:failed")),
                        };
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id,
                                run_id: run_id.clone(),
                                step_id: None,
                                node_id,
                                kind,
                                payload: Some(OrchestrationValue::text(error.to_string())),
                            },
                        )
                        .await?;
                        stopped = Some(error);
                        break;
                    }
                };
                steps = steps.saturating_add(1);
                match outcome {
                    NodeOutcome::Completed {
                        output,
                        state_patch,
                    } => {
                        let next_state = state_patch
                            .map(|patch| patch.value)
                            .unwrap_or_else(|| output.clone());
                        let validation = self
                            .schemas
                            .validate(&node.output_schema, &output)
                            .map_err(|e| e.to_string())
                            .and_then(|()| {
                                self.schemas
                                    .validate(&self.flow.state_schema, &next_state)
                                    .map_err(|e| format!("state patch: {e}"))
                            });
                        if let Err(reason) = validation {
                            // Other dispatched nodes can still own unresolved effects.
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
                            stopped.get_or_insert_with(|| RuntimeError::InvalidOutput {
                                node: node.id.clone(),
                                reason,
                            });
                            rejected.push((executor, node, context, output));
                            continue;
                        }
                        state = RunState {
                            value: next_state,
                            version: state.version.saturating_add(1),
                            updated_by: Some(node.id.clone()),
                        };
                        completed_nodes.insert(node.id.clone());
                        let accepted = executor.accepted_input(&context).await.map_err(|e| {
                            RuntimeError::NodeFailed {
                                node: node.id.clone(),
                                message: e.to_string(),
                            }
                        })?;
                        if let Some(id) = accepted.receipt_id {
                            self.record_input(&mut events, &context, id).await?;
                        }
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
                        if !self.queue_success(
                            &node.id,
                            &output,
                            &state,
                            accepted.event_type.as_deref(),
                            &mut pending,
                        ) {
                            terminal.push((node.id.clone(), output.clone()));
                        }
                        acknowledgements.push((executor, node, context, output));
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
                        let status = CheckpointStatus::Waiting {
                            node_id: node.id.clone(),
                            wait: wait.clone(),
                        };
                        blocked_nodes.push(ActiveNode {
                            node: node.clone(),
                            context: context.clone(),
                            outcome: ActiveNodeOutcome::Waiting { wait: wait.clone() },
                        });
                        if blocked_status.is_none() {
                            blocked_status = Some(status);
                            blocked_error = Some(RuntimeError::Waiting {
                                node: node.id,
                                wait,
                            });
                        }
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
                        if self
                            .route_failure(
                                &context,
                                &failure.code,
                                &failure.message,
                                &mut pending,
                                &mut completed_nodes,
                                &mut events,
                            )
                            .await?
                        {
                            continue;
                        }
                        stopped = Some(RuntimeError::NodeFailed {
                            node: node.id,
                            message: failure.message,
                        });
                        break;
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
                        let status = CheckpointStatus::Unknown {
                            node_id: node.id.clone(),
                            operation_id: operation_id.clone(),
                            reason: reason.clone(),
                        };
                        blocked_nodes.push(ActiveNode {
                            node: node.clone(),
                            context: context.clone(),
                            outcome: ActiveNodeOutcome::Unknown {
                                operation_id: operation_id.clone(),
                                reason: reason.clone(),
                            },
                        });
                        if blocked_status.is_none() {
                            blocked_status = Some(status);
                            blocked_error = Some(RuntimeError::Unknown {
                                node: node.id,
                                operation_id,
                                reason,
                            });
                        }
                    }
                    NodeOutcome::Cancelled if blocked_status.is_some() => {
                        stopped = Some(RuntimeError::Cancelled(run_id.clone()));
                        break;
                    }
                    NodeOutcome::Cancelled => {
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: format!("{run_id}:cancelled"),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id),
                                node_id: Some(node.id),
                                kind: EventKind::RunCancelled,
                                payload: None,
                            },
                        )
                        .await?;
                        stopped = Some(RuntimeError::Cancelled(run_id.clone()));
                        break;
                    }
                }
            }
            self.joins.seal(&mut pending)?;
            // Commit the entire ready set before acknowledging any of its effects.
            // A crash between sibling commits must not erase unresolved operations.
            let failure = stopped
                .as_ref()
                .map(|error| CheckpointStatus::failure(&run_id, error));
            let status = if let Some(status) = blocked_status {
                admission.deferred_failure = failure;
                status
            } else {
                failure.unwrap_or(CheckpointStatus::InProgress)
            };
            if let Some(store) = &checkpoint_store {
                let cp = make_checkpoint(
                    &admission,
                    &run_id,
                    &self.flow,
                    &input,
                    &state,
                    &pending,
                    &completed_nodes,
                    &terminal,
                    &events,
                    steps,
                    fencing_token,
                    blocked_nodes,
                    status,
                    None,
                );
                if let Err(error) = persist_checkpoint(store, cp, &mut checkpoint_revision).await {
                    if recovering || matches!(error, RuntimeError::Unknown { .. }) {
                        // A competing controller may already own the receipt.
                        return Err(error);
                    }
                    for (executor, node, context, output) in
                        acknowledgements.into_iter().chain(rejected)
                    {
                        let _ = executor.on_abort(&node, &context, &output).await;
                    }
                    return Err(error);
                }
            }
            for (executor, node, context, output) in rejected {
                let _ = executor.on_abort(&node, &context, &output).await;
            }
            let mut hook_failure = None;
            for (executor, node, context, output) in acknowledgements {
                if let Err(error) = executor.on_commit(&node, &context, &output).await {
                    hook_failure.get_or_insert_with(|| RuntimeError::NodeFailed {
                        node: node.id,
                        message: format!("post-commit hook failed: {error}"),
                    });
                }
            }
            if let Some(error) = blocked_error.or(stopped).or(hook_failure) {
                if let Some(slot) = failed_usage {
                    if matches!(error, RuntimeError::NodeFailed { .. }) && steps > consumed_steps {
                        *slot = Some((
                            usage_delta(&admission.budget, &resources),
                            steps - consumed_steps,
                        ));
                    }
                }
                return Err(error);
            }
        }

        let output = combine_terminal(terminal.clone(), state.value.clone());
        let validation = self
            .schemas
            .validate(&self.flow.output_schema, &output)
            .map_err(|error| RuntimeError::InvalidOutput {
                node: run_id.clone(),
                reason: error.to_string(),
            });
        let (kind, suffix, status, accepted) = match &validation {
            Ok(()) => (
                EventKind::RunCompleted,
                "completed",
                CheckpointStatus::Completed,
                Some(output.clone()),
            ),
            Err(error) => (
                EventKind::NodeFailed,
                "invalid-output",
                CheckpointStatus::failure(&run_id, error),
                None,
            ),
        };
        self.record(
            &mut events,
            OrchestrationEvent {
                event_id: format!("{run_id}:{suffix}"),
                run_id: run_id.clone(),
                step_id: None,
                node_id: None,
                kind,
                payload: accepted.clone(),
            },
        )
        .await?;
        if let Some(store) = &checkpoint_store {
            persist_checkpoint(
                store,
                make_checkpoint(
                    &admission,
                    &run_id,
                    &self.flow,
                    &input,
                    &state,
                    &pending,
                    &completed_nodes,
                    &terminal,
                    &events,
                    steps,
                    fencing_token,
                    Vec::new(),
                    status,
                    accepted,
                ),
                &mut checkpoint_revision,
            )
            .await?;
        }
        validation?;
        let usage = usage_delta(&admission.budget, &resources);
        Ok((
            RunResult {
                run_id,
                output,
                state,
                steps,
                events: events.values,
            },
            usage,
        ))
    }

    async fn recover_batch(
        &self,
        cp: &RunCheckpoint,
        capabilities: &CapabilitySet,
        store: Option<&dyn CheckpointStore>,
    ) -> Result<node_queue::Recovered, RuntimeError> {
        let CheckpointStatus::InFlight { node_ids } = &cp.status else {
            unreachable!()
        };
        let unknown = || RuntimeError::Unknown {
            node: node_ids
                .first()
                .cloned()
                .unwrap_or_else(|| cp.run_id.clone()),
            operation_id: format!("{}:in-flight", cp.run_id),
            reason: "execution was interrupted before a durable result was recorded".into(),
        };
        if cp.completed
            || cp.output.is_some()
            || node_ids.is_empty()
            || node_ids.len() != cp.active_nodes.len()
            || node_ids.iter().collect::<BTreeSet<_>>().len() != node_ids.len()
        {
            return Err(unknown());
        }
        let mut outcomes = Vec::with_capacity(node_ids.len());
        let mut queued = vec![];
        let mut settled = vec![];
        let mut steps = BTreeSet::new();
        for (id, active) in node_ids.iter().zip(&cp.active_nodes) {
            let ctx = &active.context;
            if !matches!(
                active.outcome,
                ActiveNodeOutcome::InFlight | ActiveNodeOutcome::RetryScheduled { .. }
            ) || id != &active.node.id
                || ctx.attempt == 0
                || ctx.attempt > active.node.max_attempts
                || id != &ctx.node_id
                || ctx.application_id != self.application_id
                || ctx.runtime_id != self.runtime_id
                || ctx.flow_version != self.flow.version
                || !steps.insert(&ctx.step_id)
                || !active
                    .node
                    .required_capabilities
                    .names
                    .is_subset(&capabilities.names)
                || !ctx.capabilities.is_narrower_than(capabilities)
            {
                return Err(unknown());
            }
            let executor = self.registry.executor_for(&active.node)?;
            let saved = cp
                .admission
                .as_ref()
                .and_then(|a| a.operations.get(&ctx.step_id));
            retry::bind(&active.node, ctx, executor.as_ref(), saved, true)?;
            // Once the original intent is verified, identify the specific
            // missing receipt even when earlier siblings already completed.
            let missing_receipt = || node_queue::uncertain(ctx, saved);
            let state = if let Some(ticket) = cp
                .admission
                .as_ref()
                .and_then(|a| a.dispatch_queue.get(&ctx.step_id))
            {
                if ticket.attempt != ctx.attempt
                    || ticket.position as usize != outcomes.len()
                    || !self.uses_local_receipts()
                {
                    return Err(missing_receipt());
                }
                let queue = store
                    .and_then(|s| s.dispatch_queue())
                    .ok_or_else(missing_receipt)?;
                Some((
                    ticket,
                    queue
                        .state(ctx, ticket)
                        .await
                        .map_err(|_| missing_receipt())?,
                ))
            } else {
                None
            };
            let outcome = if let Some(failure) = retry::scheduled_failure(cp, active)? {
                failure
            } else if let Some((ticket, DispatchState::Queued)) = &state {
                if ticket.settled {
                    return Err(missing_receipt());
                }
                queued.push((outcomes.len(), (*ticket).clone()));
                NodeOutcome::Unknown {
                    operation_id: ctx.step_id.clone(),
                    reason: "awaiting dispatch".into(),
                }
            } else if let Some((ticket, DispatchState::Finished(receipt))) = state {
                let outcome = receipt.outcome.clone();
                settled.push((outcomes.len(), ticket.clone(), receipt));
                outcome
            } else {
                match self.dispatcher.recover(cp, active).await? {
                    Some(receipt) => receipt,
                    None if self.dispatcher.local_receipts() => executor
                        .recover_attempt(&active.node, ctx)
                        .await?
                        .ok_or_else(missing_receipt)?,
                    None => return Err(missing_receipt()),
                }
            };
            outcomes.push(Ok((active.node.clone(), ctx.clone(), outcome, executor)));
        }
        if store
            .ok_or_else(unknown)?
            .load(&cp.run_id)
            .await
            .map_err(|_| unknown())?
            .as_ref()
            != Some(cp)
        {
            return Err(unknown());
        }
        Ok(node_queue::Recovered {
            outcomes,
            queued,
            settled,
        })
    }

    // Construct and pin here so neither dispatch path in run_inner needs
    // space for the batch future while polling a nested agent or workflow.
    fn execute_batch<'a>(
        &'a self,
        jobs: &'a [(NodeSpec, Arc<dyn NodeExecutor>, NodeContext)],
        cancellation: &'a CancellationHandle,
        deadline: Instant,
        budget: &'a mut WaveBudget,
        events: &'a mut RunEvents,
        start: wave::BatchStart<'a>,
    ) -> impl std::future::Future<
        Output = Result<Vec<Result<NodeExecution, RuntimeError>>, RuntimeError>,
    > + 'a {
        Box::pin(self.execute_batch_inner(jobs, cancellation, deadline, budget, events, start))
    }

    async fn execute_batch_inner(
        &self,
        jobs: &[(NodeSpec, Arc<dyn NodeExecutor>, NodeContext)],
        cancellation: &CancellationHandle,
        deadline: Instant,
        budget: &mut WaveBudget,
        events: &mut RunEvents,
        mut start: wave::BatchStart<'_>,
    ) -> Result<Vec<Result<NodeExecution, RuntimeError>>, RuntimeError> {
        // Reserve before dispatch. A sibling's reservation or retry must never
        // advance the fencing revision under a still-running worker.
        let mut pending = Vec::new();
        let mut outcomes = Vec::with_capacity(jobs.len());
        let now = Instant::now();
        let recovered_codes = match &start {
            wave::BatchStart::Recovery(codes) => *codes,
            wave::BatchStart::Initial(_) => &[],
        };
        for (i, (node, _, ctx)) in jobs.iter().enumerate() {
            if let Some(code) = recovered_codes.get(i) {
                match self
                    .schedule_retry(ctx, node, code, deadline, budget, events)
                    .await?
                {
                    Some(wake) => pending.push((i, ctx.attempt + 1, wake)),
                    None => outcomes.push((i, Err(RuntimeError::WallTimeExceeded))),
                }
            } else {
                pending.push((i, ctx.attempt, now));
            }
        }
        while !pending.is_empty() {
            let wake = pending
                .iter()
                .map(|(_, _, at)| *at)
                .min()
                .expect("pending retry");
            if wake > Instant::now() {
                tokio_orchestration::select! {
                    biased;
                    _=cancellation.cancelled()=>{},
                    _=tokio_orchestration::time::sleep(wake.saturating_duration_since(Instant::now()))=>{},
                }
            }
            let now = Instant::now();
            let mut round = Vec::with_capacity(pending.len());
            let ready: Vec<_> = std::mem::take(&mut pending)
                .into_iter()
                .map(|(index, attempt, at)| {
                    let child = if attempt > 1
                        && at <= now
                        && !cancellation.is_cancelled()
                        && now < deadline
                    {
                        jobs[index].1.child_attempt()
                    } else {
                        None
                    };
                    (index, attempt, at, child)
                })
                .collect();
            let mut children_left = ready
                .iter()
                .filter(|(_, _, _, child)| child.is_some())
                .count() as u32;
            for (index, attempt, at, child) in ready {
                let shares = if child.is_some() {
                    let n = children_left;
                    children_left -= 1;
                    n
                } else {
                    0
                };
                let (node, base, original) = &jobs[index];
                if cancellation.is_cancelled() {
                    outcomes.push((index, Err(RuntimeError::Cancelled(original.run_id.clone()))));
                    continue;
                }
                if now >= deadline
                    || (attempt > 1
                        && node.timeout_ms.is_some_and(|ms| {
                            Duration::from_millis(ms) > deadline.saturating_duration_since(now)
                        }))
                {
                    outcomes.push((index, Err(RuntimeError::WallTimeExceeded)));
                    continue;
                }
                if at > now {
                    pending.push((index, attempt, at));
                    continue;
                }
                if let (true, wave::BatchStart::Initial(prepared)) =
                    (attempt == original.attempt, &start)
                {
                    let initial = &prepared[index];
                    self.recheck_node(node, &initial.context)?;
                    if let Some(saved) = budget.ledger.operations.get(&original.step_id) {
                        retry::bind(
                            node,
                            &initial.context,
                            initial.executor.as_ref(),
                            Some(saved),
                            false,
                        )?;
                    }
                    round.push((
                        index,
                        initial.executor.clone(),
                        initial.context.clone(),
                        (initial.cost, initial.steps),
                    ));
                    continue;
                }
                let mut context = original.clone();
                context.attempt = attempt;
                if let Err(error) = self.recheck_node(node, &context) {
                    outcomes.push((index, Err(error)));
                    continue;
                }
                let executor = child.unwrap_or_else(|| base.clone());
                let binding = match retry::bind(
                    node,
                    &context,
                    executor.as_ref(),
                    budget.ledger.operations.get(&context.step_id),
                    attempt > 1,
                ) {
                    Ok(value) => value,
                    Err(error @ RuntimeError::Unknown { .. }) => return Err(error),
                    Err(error) => {
                        outcomes.push((index, Err(error)));
                        continue;
                    }
                };
                let reservation = resources::for_node(node, executor.reservation(node, &context))
                    .and_then(|mut cost| {
                        if shares > 0 {
                            let b = &budget.ledger.budget;
                            if !node.metadata.contains_key("parrot.budget.bytes") {
                                cost.bytes = cost.bytes.max(
                                    (b.max_bytes - b.consumed_bytes).div_ceil(u64::from(shares)),
                                );
                            }
                            if !node.metadata.contains_key("parrot.budget.external_calls") {
                                cost.external_calls = cost.external_calls.max(
                                    (b.max_external_calls - b.consumed_external_calls)
                                        .div_ceil(shares),
                                );
                            }
                            if !node.metadata.contains_key("parrot.budget.cost_micros") {
                                cost.cost_micros = cost.cost_micros.max(
                                    (b.max_cost_micros - b.consumed_cost_micros)
                                        .div_ceil(u64::from(shares)),
                                );
                            }
                        }
                        let held = if shares > 0 {
                            let available =
                                budget.ledger.budget.max_steps.saturating_sub(
                                    budget.steps.saturating_add(budget.parent_slots),
                                );
                            let count = resources::child_limit(node)?
                                .unwrap_or_else(|| available.div_ceil(shares));
                            if count == 0 {
                                return Err(RuntimeError::StepBudgetExceeded);
                            }
                            count
                        } else {
                            0
                        };
                        let child_steps = budget.reserve(&mut context, cost, held, binding)?;
                        Ok((cost, child_steps))
                    });
                match reservation {
                    Ok(cost) => round.push((index, executor, context, cost)),
                    Err(error) => outcomes.push((index, Err(error))),
                }
            }
            let mut starts = Vec::new();
            for (_, _, ctx, _) in &round {
                if ctx.attempt > 1
                    && !matches!(&start,wave::BatchStart::Initial(items) if items.iter().any(|a|a.context.step_id==ctx.step_id && a.context.attempt==ctx.attempt))
                {
                    let event = OrchestrationEvent {
                        event_id: node_event_id(&ctx.step_id, ctx.attempt, "started"),
                        run_id: ctx.run_id.clone(),
                        step_id: Some(ctx.step_id.clone()),
                        node_id: Some(ctx.node_id.clone()),
                        kind: EventKind::NodeStarted,
                        payload: None,
                    };
                    if let Some((_, cp)) = &mut budget.durable {
                        cp.events.push(event.clone());
                        budget.dirty = true;
                    }
                    starts.push(event);
                }
            }
            if let (Some((store, cp)), Some(controller)) = (&mut budget.durable, &self.concurrency)
            {
                if store.store.dispatch_queue().is_some() && self.uses_local_receipts() {
                    if let Some(a) = cp.admission.as_mut() {
                        for (i, _, ctx, (cost, steps)) in &round {
                            if ctx.attempt > 1
                                && a.dispatch_queue
                                    .get(&ctx.step_id)
                                    .is_none_or(|t| t.attempt != ctx.attempt)
                            {
                                let req = controller.validate(&jobs[*i].0)?;
                                let timeout =
                                    controller.policy().class_limits[&req.class].queue_timeout_ms;
                                let pos = cp
                                    .active_nodes
                                    .iter()
                                    .position(|item| item.context.step_id == ctx.step_id)
                                    .ok_or_else(|| {
                                        node_queue::uncertain(ctx, a.operations.get(&ctx.step_id))
                                    })?;
                                a.dispatch_queue.insert(
                                    ctx.step_id.clone(),
                                    DispatchTicket {
                                        settled: false,
                                        position: pos as u32,
                                        attempt: ctx.attempt,
                                        expires_unix_ms: now_unix_ms().saturating_add(timeout),
                                        reserved: *cost,
                                        child_steps: *steps,
                                    },
                                );
                            }
                        }
                    }
                }
            }
            budget.flush().await?;
            for event in starts {
                self.record(events, event).await?;
            }
            let limits = &budget.ledger.budget;
            let available = limits.max_concurrency - limits.active_concurrency;
            let ledger = &*budget;
            let results = join_all(round.iter().map(|(idx, executor, context, _)| {
                let node = &jobs[*idx].0;
                let ticket = match (&mut start, context.attempt, &self.concurrency) {
                    (wave::BatchStart::Initial(prepared), attempt, _)
                        if attempt == prepared[*idx].context.attempt =>
                    {
                        Ok(prepared[*idx].ticket.take())
                    }
                    (_, _, Some(controller)) => controller
                        .enqueue([(node, context)], available)
                        .map(|mut tickets| tickets.pop()),
                    _ => Ok(None),
                };
                async move {
                    let mut held = match ticket {
                        Ok(ticket) => ticket,
                        Err(err) => return Ok((Err(err), false, None)),
                    };
                    if let Some(t) = &mut held {
                        if let Err(err) = t.wait(context, cancellation, deadline).await {
                            return Ok((Err(err), false, None));
                        }
                    }
                    let bound = node_queue::BoundDispatch::new(ledger, context)?;
                    if let Some(bound) = &bound {
                        if !bound.begin(context).await? {
                            return Ok((
                                Err(RuntimeError::Backpressure {
                                    node: node.id.clone(),
                                }),
                                false,
                                None,
                            ));
                        }
                    }
                    let result = observation::observe(
                        "orchestration.node",
                        self.dispatch_attempt(node, executor, context, cancellation, deadline),
                        observation::Outcome::attempt,
                    )
                    .await;
                    let meter = match (bound, &result) {
                        (Some(bound), Ok(value)) => Some(
                            bound
                                .finish(context, node, executor.as_ref(), value)
                                .await?,
                        ),
                        _ => None,
                    };
                    drop(held);
                    Ok::<_, RuntimeError>((result, true, meter))
                }
            }))
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
            for ((index, executor, context, (reserved, child_steps)), (result, admitted, meter)) in
                round.into_iter().zip(results)
            {
                let node = &jobs[index].0;
                if !admitted {
                    budget.release_queued(&context, reserved, child_steps)?;
                }
                let outcome = match result {
                    Ok(Attempt::Continue(code)) => {
                        match self
                            .schedule_retry(&context, node, &code, deadline, budget, events)
                            .await?
                        {
                            Some(wake) => pending.push((index, context.attempt + 1, wake)),
                            None => outcomes.push((index, Err(RuntimeError::WallTimeExceeded))),
                        }
                        continue;
                    }
                    Err(error @ RuntimeError::NodeFailed { .. }) => {
                        // The executor returned an error after dispatch. Preflight
                        // rejections never enter this round.
                        budget.steps = budget.steps.saturating_add(1);
                        Err(error)
                    }
                    Err(error) => Err(error),
                    Ok(Attempt::Break(value)) => {
                        let settled = if let NodeOutcome::Completed { output, .. } = &value {
                            let (used, actual) = meter.unwrap_or_else(|| {
                                (
                                    executor.usage(node, &context, output, reserved),
                                    executor.child_steps(),
                                )
                            });
                            budget.ledger.child_reservations.remove(&context.step_id);
                            budget.settle(&node.id, reserved, used, child_steps, actual)
                        } else if matches!(&value, NodeOutcome::Failed(_))
                            && node.failure_policy()? == Some(EdgeErrorPolicy::MarkUnknown)
                        {
                            // Preserve the reservation until the operation is reconciled.
                            Ok(())
                        } else if let (
                            NodeOutcome::Failed(_) | NodeOutcome::Cancelled,
                            Some((used, actual)),
                        ) = (
                            &value,
                            match meter {
                                Some((cost, steps)) => steps.map(|s| (cost, s)),
                                None => executor.failed_child_usage(),
                            },
                        ) {
                            budget.ledger.child_reservations.remove(&context.step_id);
                            budget.settle(&node.id, reserved, used, child_steps, Some(actual))
                        } else {
                            Ok(())
                        };
                        if settled.is_ok()
                            && (matches!(value, NodeOutcome::Completed { .. })
                                || matches!(value, NodeOutcome::Failed(_) | NodeOutcome::Cancelled)
                                    && child_steps > 0
                                    && !budget
                                        .ledger
                                        .child_reservations
                                        .contains_key(&context.step_id))
                        {
                            budget.mark_settled(&context);
                        }
                        settled.map(|()| (node.clone(), context, value, executor))
                    }
                };
                outcomes.push((index, outcome));
            }
        }
        outcomes.sort_by_key(|(index, _)| *index);
        Ok(outcomes.into_iter().map(|(_, v)| v).collect())
    }

    /// Retry decisions are scheduled only after all dispatched siblings settle.
    async fn dispatch_attempt(
        &self,
        node: &NodeSpec,
        executor: &Arc<dyn NodeExecutor>,
        context: &NodeContext,
        cancellation: &CancellationHandle,
        deadline: Instant,
    ) -> Result<Attempt, RuntimeError> {
        if cancellation.is_cancelled() {
            return Err(RuntimeError::Cancelled(context.run_id.clone()));
        }
        let policy = node.retry_policy()?;
        tokio_orchestration::select! {
            biased;
            _=cancellation.cancelled()=>return Err(RuntimeError::Cancelled(context.run_id.clone())),
            result=tokio_orchestration::time::timeout(deadline.saturating_duration_since(Instant::now()), self.check_live(&context.tenant_id,&context.capabilities,&node.id))=>{
                result.map_err(|_|RuntimeError::WallTimeExceeded)??;
            }
        }
        self.recheck_node(node, context)?;
        let retry = |code: &str| policy.permits(context.attempt, node.max_attempts, code);
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(RuntimeError::WallTimeExceeded);
        }
        let limit = node
            .timeout_ms
            .map(Duration::from_millis)
            .map_or(remaining, |t| t.min(remaining));
        let execute = self.dispatcher.dispatch(
            &node.execution,
            executor.clone(),
            node,
            context.clone(),
            cancellation,
        );
        let result = tokio_orchestration::time::timeout(limit, async {
            tokio_orchestration::select! {
                value=execute=>Some(value),
                _=cancellation.cancelled()=>None,
            }
        })
        .await;
        let interrupted = !matches!(result, Ok(Some(_)))
            || (cancellation.is_cancelled()
                && matches!(result, Ok(Some(Err(NodeError::Cancelled)))));
        if interrupted {
            if let Some(operation_id) = executor.interrupted_operation_id(node, context) {
                let reason = if result.is_err() {
                    "dispatcher timed out before operation completion was confirmed"
                } else {
                    "dispatcher cancelled before operation completion was confirmed"
                };
                return Ok(Attempt::Break(NodeOutcome::Unknown {
                    operation_id,
                    reason: reason.into(),
                }));
            }
        }
        match result {
            Ok(Some(Ok(NodeOutcome::Failed(f)))) if f.retryable && retry(&f.code) => {
                Ok(Attempt::Continue(f.code))
            }
            Ok(Some(Ok(value))) => Ok(Attempt::Break(value)),
            Ok(None) | Ok(Some(Err(NodeError::Cancelled))) => {
                Err(RuntimeError::Cancelled(context.run_id.clone()))
            }
            Ok(Some(Err(NodeError::Failed(_)))) if retry("executor_failed") => {
                Ok(Attempt::Continue("executor_failed".into()))
            }
            Ok(Some(Err(NodeError::NonRetryable(message)))) => Err(RuntimeError::NodeFailed {
                node: node.id.clone(),
                message,
            }),
            Ok(Some(Err(error))) => Err(RuntimeError::NodeFailed {
                node: node.id.clone(),
                message: error.to_string(),
            }),
            Err(_) if Instant::now() >= deadline => Err(RuntimeError::WallTimeExceeded),
            Err(_) if retry("timeout") && node.timeout_ms.is_some() => {
                Ok(Attempt::Continue("timeout".into()))
            }
            Err(_) => Err(RuntimeError::NodeTimeout {
                node: node.id.clone(),
            }),
        }
    }

    fn queue_success(
        &self,
        source: &str,
        output: &OrchestrationValue,
        state: &RunState,
        event: Option<&str>,
        pending: &mut PendingInputs,
    ) -> bool {
        let mut traversed = false;
        for edge in self.flow.transitions.iter().filter(|e| e.from == source) {
            if edge.condition.matches_success(output, &state.value, event) {
                pending.push(edge, output.clone());
                traversed = true;
            }
        }
        traversed
    }

    // This path is reserved for confirmed application failures. Admission,
    // transport and cancellation errors must not start a fallback action.
    async fn route_failure(
        &self,
        ctx: &NodeContext,
        code: &str,
        message: &str,
        pending: &mut PendingInputs,
        completed: &mut BTreeSet<String>,
        events: &mut RunEvents,
    ) -> Result<bool, RuntimeError> {
        let source = self
            .flow
            .node(&ctx.node_id)
            .ok_or_else(|| RuntimeError::InvalidInput("missing failure source".into()))?;
        match source.failure_policy()? {
            Some(EdgeErrorPolicy::Ignore) => {
                completed.insert(ctx.node_id.clone());
                return Ok(true);
            }
            Some(EdgeErrorPolicy::StopRun | EdgeErrorPolicy::MarkUnknown) => return Ok(false),
            _ => {}
        }
        let Some(edge) = self
            .flow
            .transitions
            .iter()
            .find(|edge| edge.from == ctx.node_id && edge.condition.is_failure())
        else {
            if self.joins.accepts_failure(&self.flow, &ctx.node_id) {
                completed.insert(ctx.node_id.clone());
                return Ok(true);
            }
            return Ok(false);
        };
        let input = if let TransitionCondition::RetryOnFailure {
            attempt,
            backoff_ms,
        } = *edge.condition.predicate()
        {
            let at = now_unix_ms();
            let Some(due) = at.checked_add(backoff_ms).filter(|due| {
                *due <= i64::MAX as u64 && ctx.deadline_unix_ms.is_none_or(|d| *due < d)
            }) else {
                return Ok(false);
            };
            self.record(
                events,
                OrchestrationEvent {
                    run_id: ctx.run_id.clone(),
                    step_id: Some(ctx.step_id.clone()),
                    node_id: Some(ctx.node_id.clone()),
                    event_id: node_event_id(&ctx.step_id, ctx.attempt, "retry-edge"),
                    kind: EventKind::NodeRetryScheduled,
                    payload: Some(OrchestrationValue::Map(BTreeMap::from([
                        ("target".into(), OrchestrationValue::text(edge.to.clone())),
                        (
                            "attempt".into(),
                            OrchestrationValue::Integer(attempt.into()),
                        ),
                        (
                            "scheduled_unix_ms".into(),
                            OrchestrationValue::Integer(at as i64),
                        ),
                        (
                            "due_unix_ms".into(),
                            OrchestrationValue::Integer(due as i64),
                        ),
                    ]))),
                },
            )
            .await?;
            ctx.input.clone()
        } else {
            OrchestrationValue::Map(BTreeMap::from([
                (
                    "node_id".into(),
                    OrchestrationValue::text(ctx.node_id.clone()),
                ),
                (
                    "step_id".into(),
                    OrchestrationValue::text(ctx.step_id.clone()),
                ),
                ("code".into(), OrchestrationValue::text(code)),
                ("message".into(), OrchestrationValue::text(message)),
            ]))
        };
        if input.validate(self.value_limits).is_err() {
            return Ok(false);
        }
        completed.insert(ctx.node_id.clone());
        pending.push(edge, input);
        Ok(true)
    }

    fn retry_due(
        &self,
        target: &str,
        events: &[OrchestrationEvent],
    ) -> Result<Option<u64>, RuntimeError> {
        use OrchestrationValue as V;
        let Some(edge) = self.flow.transitions.iter().find(|e| {
            e.to == target
                && matches!(
                    e.condition.predicate(),
                    TransitionCondition::RetryOnFailure { .. }
                )
        }) else {
            return Ok(None);
        };
        let invalid =
            || RuntimeError::InvalidInput("missing or inconsistent retry edge schedule".into());
        let TransitionCondition::RetryOnFailure {
            attempt,
            backoff_ms,
        } = *edge.condition.predicate()
        else {
            return Err(invalid());
        };
        let mut schedules = events.iter().filter_map(|e| {
            let V::Map(data) = e.payload.as_ref()? else {
                return None;
            };
            (e.kind == EventKind::NodeRetryScheduled
                && e.node_id.as_ref() == Some(&edge.from)
                && matches!(data.get("target"),Some(V::Text(id)) if id==target))
            .then_some((e, data))
        });
        let (schedule, data) = schedules.next().ok_or_else(invalid)?;
        if schedule.step_id.is_none()
            || !events
                .iter()
                .take_while(|e| e.event_id != schedule.event_id)
                .any(|e| {
                    e.node_id == schedule.node_id
                        && e.step_id == schedule.step_id
                        && e.run_id == schedule.run_id
                        && e.kind == EventKind::NodeFailed
                })
        {
            return Err(invalid());
        }
        let number = |key: &str| match data.get(key) {
            Some(V::Integer(v)) => u64::try_from(*v).map_err(|_| invalid()),
            _ => Err(invalid()),
        };
        let due = number("due_unix_ms")?;
        if schedules.next().is_some()
            || number("attempt")? != u64::from(attempt)
            || number("scheduled_unix_ms")?.checked_add(backoff_ms) != Some(due)
        {
            return Err(invalid());
        }
        Ok(Some(due))
    }

    fn ready_nodes(
        &self,
        inputs: &PendingInputs,
        completed: &BTreeSet<String>,
        parallel: bool,
    ) -> (Vec<String>, Vec<String>) {
        let pending = &inputs.values;
        if self.flow.policies.allow_cycles {
            let mut ready = Vec::new();
            for node_id in pending.keys() {
                let blocked = self.flow.transitions.iter().any(|edge| {
                    edge.to == *node_id
                        && edge.from != *node_id
                        && pending.contains_key(&edge.from)
                        && !inputs.loops.internal(node_id, &edge.from)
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
            if pending
                .get(&node.id)
                .is_some_and(|values| self.joins.ready(&node.id, values.len(), all_incoming_done))
            {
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
        remaining: u32,
        ready: usize,
    ) -> Result<(), RuntimeError> {
        if cancellation.is_cancelled() {
            return Err(RuntimeError::Cancelled(run_id.to_owned()));
        }
        if Instant::now() >= deadline {
            return Err(RuntimeError::WallTimeExceeded);
        }
        if remaining == 0 || ready > remaining as usize {
            return Err(RuntimeError::StepBudgetExceeded);
        }
        Ok(())
    }

    async fn record_input(
        &self,
        events: &mut RunEvents,
        ctx: &NodeContext,
        id: String,
    ) -> Result<(), RuntimeError> {
        if id.is_empty() || events.iter().any(|e| e.event_id == id) {
            return Err(RuntimeError::InvalidInput(
                "invalid or reused input receipt".into(),
            ));
        }
        self.record(
            events,
            OrchestrationEvent {
                event_id: id,
                run_id: ctx.run_id.clone(),
                step_id: Some(ctx.step_id.clone()),
                node_id: Some(ctx.node_id.clone()),
                kind: EventKind::ExternalEventAccepted,
                payload: None,
            },
        )
        .await
    }

    async fn record(
        &self,
        events: &mut RunEvents,
        event: OrchestrationEvent,
    ) -> Result<(), RuntimeError> {
        if events.atomic {
            events.values.push(event);
            return Ok(());
        }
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
        events.values.push(event);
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

fn usage_delta(end: &BudgetSnapshot, opening: &BudgetSnapshot) -> ResourceCost {
    ResourceCost {
        bytes: end.consumed_bytes.saturating_sub(opening.consumed_bytes),
        external_calls: end
            .consumed_external_calls
            .saturating_sub(opening.consumed_external_calls),
        cost_micros: end
            .consumed_cost_micros
            .saturating_sub(opening.consumed_cost_micros),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn scoped_idempotency_key(tenant_id: &str, key: &str) -> String {
    format!("{}:{tenant_id}:{key}", tenant_id.len())
}

fn context_from_checkpoint(checkpoint: &RunCheckpoint) -> RunContextOverrides {
    if let Some(admission) = &checkpoint.admission {
        return RunContextOverrides {
            fencing_token: checkpoint.fencing_token,
            ..admission.context.clone()
        };
    }
    let active_context = checkpoint
        .active_nodes
        .first()
        .map(|active| &active.context);
    RunContextOverrides {
        tenant_id: active_context
            .map(|context| context.tenant_id.clone())
            .unwrap_or_default(),
        trace: active_context
            .map(|context| context.trace.clone())
            .unwrap_or_default(),
        deadline_unix_ms: active_context.and_then(|context| context.deadline_unix_ms),
        capabilities: active_context.map(|context| context.capabilities.clone()),
        fencing_token: checkpoint.fencing_token,
        initial_state: None,
        metadata: active_context
            .map(|context| context.metadata.clone())
            .unwrap_or_default(),
    }
}

fn merge_checkpoint_context(
    checkpoint: &RunCheckpoint,
    override_context: Option<RunContextOverrides>,
) -> RunContextOverrides {
    let mut context = context_from_checkpoint(checkpoint);
    if let Some(override_context) = override_context {
        if !override_context.tenant_id.trim().is_empty() {
            context.tenant_id = override_context.tenant_id;
        }
        if override_context.trace != TraceContext::default() {
            context.trace = override_context.trace;
        }
        if override_context.deadline_unix_ms.is_some() {
            context.deadline_unix_ms = override_context.deadline_unix_ms;
        }
        if override_context.capabilities.is_some() {
            context.capabilities = override_context.capabilities;
        }
        if override_context.fencing_token != 0 {
            context.fencing_token = override_context.fencing_token;
        }
        if override_context.initial_state.is_some() {
            context.initial_state = override_context.initial_state;
        }
        if !override_context.metadata.is_empty() {
            context.metadata = override_context.metadata;
        }
    }
    context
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

    mod capability_tests;
    mod commit_tests;
    mod concurrency_tests;
    mod deployment_tests;
    mod lease_tests;
    mod resolution_tests;
    mod retry_tests;
    mod wave_tests;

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

    struct FailingOutboxPublisher;

    #[async_trait]
    impl OutboxPublisher for FailingOutboxPublisher {
        async fn publish(&self, _record: &OutboxRecord) -> Result<(), DurableError> {
            Err(DurableError::Store("publisher unavailable".into()))
        }
    }

    #[test]
    fn rejected_registration_keeps_the_admitted_executor() {
        let original: Arc<dyn NodeExecutor> = Arc::new(ReplaceNode);
        let mut registry = NodeRegistry::default().with_executor("work", original.clone());
        assert!(registry.register("work", Arc::new(ReplaceNode)).is_err());
        assert!(Arc::ptr_eq(&registry.get("work").unwrap(), &original));
        let replacement: Arc<dyn NodeExecutor> = Arc::new(ReplaceNode);
        let built = registry.clone().with_executor("work", replacement.clone());
        assert!(Arc::ptr_eq(&built.get("work").unwrap(), &replacement));
        assert!(Arc::ptr_eq(&registry.get("work").unwrap(), &original));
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
    async fn atomic_durable_store_commits_checkpoint_events_and_effects_together() {
        let store = MemoryAtomicDurableStore::default();
        let event = OrchestrationEvent {
            event_id: "event-1".into(),
            run_id: "run".into(),
            step_id: Some("step".into()),
            node_id: Some("node".into()),
            kind: EventKind::NodeCompleted,
            payload: None,
        };
        let checkpoint = RunCheckpoint {
            admission: None,
            run_id: "run".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::text("state")),
            checkpoint_version: 0,
            fencing_token: 7,
            output: None,
            steps: 1,
            completed: false,
            input: Some(OrchestrationValue::text("input")),
            pending: BTreeMap::new(),
            completed_nodes: BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        };
        store
            .commit(DurableCommitRequest {
                checkpoint,
                expected_checkpoint_version: 0,
                expected_event_sequence: 0,
                events: vec![event.clone(), event],
                effects: vec![OutboxRecord {
                    outbox_id: "effect-1".into(),
                    tenant_id: "tenant".into(),
                    operation_id: "operation-1".into(),
                    payload: OrchestrationValue::text("effect"),
                    attempts: 0,
                    delivered: false,
                }],
                fencing_token: 7,
            })
            .await
            .unwrap();
        assert_eq!(store.events("run").await.len(), 1);
        assert_eq!(store.pending_effects().await.len(), 1);
        assert_eq!(store.checkpoint("run").await.unwrap().checkpoint_version, 1);
        assert!(matches!(
            store
                .commit(DurableCommitRequest {
                    checkpoint: RunCheckpoint {
                        admission: None,
                        run_id: "run".into(),
                        flow_id: "flow".into(),
                        flow_version: 1,
                        state: RunState::new(OrchestrationValue::Null),
                        checkpoint_version: 0,
                        fencing_token: 6,
                        output: None,
                        steps: 1,
                        completed: false,
                        input: None,
                        pending: BTreeMap::new(),
                        completed_nodes: BTreeSet::new(),
                        terminal: Vec::new(),
                        events: Vec::new(),
                        active_nodes: Vec::new(),
                        status: CheckpointStatus::InProgress,
                    },
                    expected_checkpoint_version: 1,
                    expected_event_sequence: 1,
                    events: Vec::new(),
                    effects: Vec::new(),
                    fencing_token: 6,
                })
                .await,
            Err(DurableError::Fenced)
        ));
        let mut mismatched = store.checkpoint("run").await.unwrap();
        mismatched.fencing_token = 6;
        mismatched.checkpoint_version = 2;
        assert!(matches!(
            store.compare_and_set_fenced("run", 1, 7, mismatched).await,
            Err(DurableError::Fenced)
        ));
    }

    #[tokio_orchestration::test]
    async fn outbox_drainer_records_failed_delivery_attempt_without_ack() {
        let store = Arc::new(MemoryOutboxStore::default());
        store
            .enqueue(OutboxRecord {
                outbox_id: "outbox-retry".into(),
                tenant_id: "tenant".into(),
                operation_id: "operation".into(),
                payload: OrchestrationValue::text("payload"),
                attempts: 0,
                delivered: false,
            })
            .await
            .unwrap();
        let drainer = OutboxDrainer::new(store.clone(), Arc::new(FailingOutboxPublisher));
        assert!(matches!(
            drainer.drain_once("tenant", 10).await,
            Err(DurableError::Store(message)) if message == "publisher unavailable"
        ));
        let pending = store.pending("tenant", 10).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].attempts, 1);
        assert!(!pending[0].delivered);
    }

    #[tokio_orchestration::test]
    async fn outbox_attempt_counter_overflow_is_rejected() {
        let record = OutboxRecord {
            outbox_id: "overflow-effect".into(),
            tenant_id: "tenant".into(),
            operation_id: "operation".into(),
            payload: OrchestrationValue::Null,
            attempts: u32::MAX,
            delivered: false,
        };
        let memory = MemoryOutboxStore::default();
        memory.enqueue(record.clone()).await.unwrap();
        assert!(matches!(
            memory.nack("overflow-effect").await,
            Err(DurableError::Conflict)
        ));
        assert_eq!(
            memory.pending("tenant", 1).await.unwrap()[0].attempts,
            u32::MAX
        );

        let atomic = MemoryAtomicDurableStore::default();
        atomic.enqueue(record).await.unwrap();
        assert!(matches!(
            atomic.nack("overflow-effect").await,
            Err(DurableError::Conflict)
        ));
        assert_eq!(
            atomic.pending("tenant", 1).await.unwrap()[0].attempts,
            u32::MAX
        );
    }

    #[tokio_orchestration::test]
    async fn zero_limits_are_non_consuming_for_event_outbox_and_worker_queries() {
        let events = MemoryEventStore::default();
        for event_id in ["event-1", "event-2"] {
            events
                .append(OrchestrationEvent {
                    event_id: event_id.into(),
                    run_id: "limit-run".into(),
                    step_id: None,
                    node_id: None,
                    kind: EventKind::RunCreated,
                    payload: None,
                })
                .await
                .unwrap();
        }
        let page = events.read_from("limit-run", None, 0).await.unwrap();
        assert!(matches!(
            events.read_from("other-run", page.next.as_ref(), 1).await,
            Err(DurableError::Conflict)
        ));
        assert!(page.events.is_empty());
        assert_eq!(
            page.next,
            Some(EventCursor {
                run_id: "limit-run".into(),
                offset: 0
            })
        );

        let outbox = MemoryOutboxStore::default();
        outbox
            .enqueue(OutboxRecord {
                outbox_id: "limit-effect".into(),
                tenant_id: "limit-tenant".into(),
                operation_id: "limit-operation".into(),
                payload: OrchestrationValue::Null,
                attempts: 0,
                delivered: false,
            })
            .await
            .unwrap();
        assert!(outbox.pending("limit-tenant", 0).await.unwrap().is_empty());

        let queue = MemoryWorkerQueue::default();
        queue
            .enqueue(WorkItem {
                work_id: "limit-work".into(),
                tenant_id: "limit-tenant".into(),
                run_id: "limit-run".into(),
                checkpoint_version: 0,
                node: node("limit-node"),
                context: NodeContext {
                    application_id: "app".into(),
                    runtime_id: "runtime".into(),
                    flow_version: 1,
                    tenant_id: "limit-tenant".into(),
                    run_id: "limit-run".into(),
                    node_id: "limit-node".into(),
                    step_id: "limit-step".into(),
                    attempt: 1,
                    input: OrchestrationValue::Null,
                    state: RunState::new(OrchestrationValue::Null),
                    metadata: BTreeMap::new(),
                    capabilities: CapabilitySet::default(),
                    budget: BudgetSnapshot::new(10, 1_000),
                    trace: TraceContext::default(),
                    deadline_unix_ms: None,
                },
                fencing_token: 0,
                lease_expires_unix_ms: 0,
            })
            .await
            .unwrap();
        let descriptor = WorkerDescriptor {
            worker_id: "limit-worker".into(),
            runtime_ids: BTreeSet::from(["runtime".into()]),
            node_kinds: BTreeSet::from(["replace".into()]),
            resource_classes: BTreeSet::new(),
            max_concurrency: 1,
            version: "test".into(),
        };
        assert!(queue.poll(&descriptor, 0).await.unwrap().is_empty());
        assert_eq!(queue.poll(&descriptor, 1).await.unwrap().len(), 1);
    }

    #[tokio_orchestration::test]
    async fn event_batch_retry_is_idempotent_but_conflicting_replay_is_rejected() {
        let store = MemoryEventStore::default();
        let event = OrchestrationEvent {
            event_id: "batch-event-1".into(),
            run_id: "batch-run".into(),
            step_id: Some("step-1".into()),
            node_id: Some("node-1".into()),
            kind: EventKind::NodeCompleted,
            payload: Some(OrchestrationValue::text("ok")),
        };
        store
            .append_batch_if("batch-run", 0, vec![event.clone()])
            .await
            .unwrap();
        store
            .append_batch_if("batch-run", 0, vec![event.clone()])
            .await
            .unwrap();
        assert_eq!(store.read("batch-run").await.unwrap().len(), 1);
        let mut conflicting = event;
        conflicting.payload = Some(OrchestrationValue::text("different"));
        assert!(matches!(
            store.append(conflicting.clone()).await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            store
                .append_batch_if("batch-run", 0, vec![conflicting])
                .await,
            Err(DurableError::Conflict)
        ));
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
    async fn child_step_reservations_cover_parallel_siblings_and_unknown() {
        for invalid in [
            OrchestrationValue::Integer(0),
            OrchestrationValue::Integer(-1),
            OrchestrationValue::Integer(i64::from(u32::MAX) + 1),
            OrchestrationValue::text("1"),
        ] {
            let mut spec = node("child");
            spec.metadata
                .insert("parrot.budget.child_steps".into(), invalid);
            assert!(matches!(
                InlineRuntime::new(
                    "app",
                    "runtime",
                    flow(vec![spec], vec![]),
                    NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode))
                )
                .unwrap()
                .run("invalid-limit", OrchestrationValue::Null)
                .await,
                Err(RuntimeError::InvalidInput(_))
            ));
        }
        #[derive(Clone)]
        struct Child(Arc<AtomicU64>, Option<u32>, bool);
        #[async_trait]
        impl NodeExecutor for Child {
            fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
                Some(Arc::new(self.clone()))
            }
            fn child_steps(&self) -> Option<u32> {
                self.1
            }
            async fn execute(
                &self,
                _: &NodeSpec,
                ctx: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                assert_eq!(ctx.budget.steps_remaining(), 2);
                assert_eq!(
                    ctx.budget.max_external_calls - ctx.budget.consumed_external_calls,
                    2
                );
                assert_eq!(
                    ctx.budget.max_cost_micros - ctx.budget.consumed_cost_micros,
                    10
                );
                assert_eq!(ctx.budget.max_bytes - ctx.budget.consumed_bytes, 16);
                if self.2 {
                    return Ok(NodeOutcome::Unknown {
                        operation_id: ctx.node_id,
                        reason: "reconcile".into(),
                    });
                }
                Ok(NodeOutcome::Completed {
                    output: ctx.input,
                    state_patch: None,
                })
            }
        }
        for (limit, usage, unknown, expected, calls) in [
            (6, Some(1), false, 4, 2),
            (6, None, false, 6, 2),
            (6, Some(1), true, 6, 2),
            (2, Some(1), false, 0, 0),
            (6, Some(3), false, 4, 2),
            (6, Some(0), false, 4, 2),
        ] {
            let store = Arc::new(MemoryCheckpointStore::default());
            let count = Arc::new(AtomicU64::new(0));
            let mut nodes = vec![node("left"), node("right")];
            for n in nodes.iter_mut().filter(|_| usage != Some(1)) {
                n.metadata.insert(
                    "parrot.budget.child_steps".into(),
                    OrchestrationValue::Integer(2),
                );
            }
            let runtime = InlineRuntime::new(
                "app",
                "runtime",
                flow(nodes, vec![]),
                NodeRegistry::default()
                    .with_executor("replace", Arc::new(Child(count.clone(), usage, unknown))),
            )
            .unwrap();
            let cancel = CancellationHandle::new();
            let result = runtime
                .run_with_cancel_and_budget_context_and_checkpoint(
                    "children",
                    OrchestrationValue::Null,
                    &cancel,
                    true,
                    BudgetSnapshot {
                        max_concurrency: 2,
                        max_external_calls: 4,
                        max_cost_micros: 20,
                        max_bytes: 32,
                        ..BudgetSnapshot::new(limit, 5000)
                    },
                    RunContextOverrides::default(),
                    store.clone(),
                )
                .await;
            let cp = store.load("children").await.unwrap().unwrap();
            assert_eq!(cp.steps, expected, "{result:?}");
            assert_eq!(
                cp.admission.as_ref().unwrap().budget.consumed_steps,
                expected
            );
            assert_eq!(count.load(Ordering::SeqCst), calls);
            if unknown {
                assert!(matches!(result, Err(RuntimeError::Unknown { .. })));
                let replay = runtime
                    .resume_from_checkpoint(cp, &cancel, true, store.clone())
                    .await;
                assert!(matches!(replay, Err(RuntimeError::Unknown { .. })));
                assert_eq!(count.load(Ordering::SeqCst), calls);
                assert_eq!(
                    store.load("children").await.unwrap().unwrap().steps,
                    expected
                );
            } else if limit == 2 {
                assert!(matches!(result, Err(RuntimeError::StepBudgetExceeded)));
            } else if matches!(usage, Some(0 | 3)) {
                assert!(matches!(result, Err(RuntimeError::InvalidOutput { .. })));
            } else {
                assert_eq!(result.unwrap().steps, expected);
            }
        }
    }

    fn billed_node(id: &str) -> NodeSpec {
        let mut spec = node(id);
        spec.metadata.insert(
            "parrot.budget.external_calls".into(),
            OrchestrationValue::Integer(1),
        );
        spec
    }

    fn last_call() -> BudgetSnapshot {
        BudgetSnapshot {
            max_external_calls: 4,
            consumed_external_calls: 3,
            max_concurrency: 2,
            ..BudgetSnapshot::new(10, 5000)
        }
    }

    #[tokio_orchestration::test]
    async fn run_quota_reservation_precedes_effect_and_settles_only_valid_usage() {
        struct Metered(Arc<MemoryCheckpointStore>, u32);
        #[async_trait]
        impl NodeExecutor for Metered {
            async fn execute(
                &self,
                _: &NodeSpec,
                ctx: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                let cp = self.0.load(&ctx.run_id).await.unwrap().unwrap();
                assert_eq!(cp.admission.unwrap().budget.consumed_external_calls, 4);
                assert_eq!(cp.active_nodes[0].context, ctx);
                Ok(NodeOutcome::Completed {
                    output: ctx.input,
                    state_patch: None,
                })
            }
            fn usage(
                &self,
                _: &NodeSpec,
                _: &NodeContext,
                _: &OrchestrationValue,
                _: ResourceCost,
            ) -> ResourceCost {
                ResourceCost {
                    external_calls: self.1,
                    ..Default::default()
                }
            }
        }
        for used in [0, 1, 2] {
            let store = Arc::new(MemoryCheckpointStore::default());
            let runtime = InlineRuntime::new(
                "app",
                "runtime",
                flow(vec![billed_node("pay")], vec![]),
                NodeRegistry::default()
                    .with_executor("replace", Arc::new(Metered(store.clone(), used))),
            )
            .unwrap();
            let result = runtime
                .run_with_cancel_and_budget_context_and_checkpoint(
                    "order",
                    OrchestrationValue::Null,
                    &CancellationHandle::new(),
                    false,
                    last_call(),
                    RunContextOverrides::default(),
                    store.clone(),
                )
                .await;
            let cp = store.load("order").await.unwrap().unwrap();
            assert_eq!(
                cp.admission.unwrap().budget.consumed_external_calls,
                3 + used.min(1)
            );
            if used > 1 {
                assert!(matches!(result, Err(RuntimeError::InvalidOutput { .. })));
                assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
            } else {
                result.unwrap();
                assert_eq!(cp.status, CheckpointStatus::Completed);
            }
        }
    }

    #[tokio_orchestration::test]
    async fn run_quota_rejects_bad_metadata_and_cas_conflict_before_dispatch() {
        use std::sync::atomic::AtomicBool;
        #[derive(Default)]
        struct Conflict(MemoryCheckpointStore, AtomicBool);
        #[async_trait]
        impl CheckpointStore for Conflict {
            async fn load(&self, run: &str) -> Result<Option<RunCheckpoint>, DurableError> {
                self.0.load(run).await
            }
            async fn save(&self, cp: RunCheckpoint) -> Result<(), DurableError> {
                self.0.save(cp).await
            }
            async fn compare_and_set_fenced(
                &self,
                run: &str,
                expected: u64,
                token: u64,
                cp: RunCheckpoint,
            ) -> Result<(), DurableError> {
                if cp
                    .admission
                    .as_ref()
                    .unwrap()
                    .budget
                    .consumed_external_calls
                    > 0
                {
                    self.1.store(true, Ordering::SeqCst);
                    return Err(DurableError::Conflict);
                }
                self.0
                    .compare_and_set_fenced(run, expected, token, cp)
                    .await
            }
        }
        let store = Arc::new(Conflict::default());
        for amount in [
            OrchestrationValue::Null,
            OrchestrationValue::Integer(-1),
            OrchestrationValue::Integer(i64::from(u32::MAX) + 1),
            OrchestrationValue::Integer(1),
        ] {
            let valid = amount == OrchestrationValue::Integer(1);
            let mut spec = node("pay");
            spec.metadata
                .insert("parrot.budget.external_calls".into(), amount);
            let runtime = InlineRuntime::new(
                "app",
                "runtime",
                flow(vec![spec], vec![]),
                NodeRegistry::default().with_executor(
                    "replace",
                    Arc::new(MemoryNode::new(|_| panic!("unfunded effect"))),
                ),
            )
            .unwrap();
            let m = metrics::Metrics::default();
            let result = m
                .scope(runtime.run_with_checkpoint_store(
                    "order",
                    OrchestrationValue::Null,
                    &CancellationHandle::new(),
                    false,
                    store.clone(),
                ))
                .await;
            assert!(result.is_err());
            assert_eq!(store.1.load(Ordering::SeqCst), valid);
            assert!(m.prometheus().contains(&format!(
                "orchestration_checkpoint_conflict_total {}\n",
                u8::from(valid)
            )));
            assert!(m
                .prometheus()
                .contains("orchestration_runs_failed_total 1\n"));
            if !valid {
                assert!(matches!(result, Err(RuntimeError::InvalidInput(_))));
                assert!(store.load("order").await.unwrap().is_none());
            }
        }
    }

    #[tokio_orchestration::test]
    async fn run_quota_rejects_both_branches_if_only_one_call_remains() {
        let calls = Arc::new(AtomicU64::new(0));
        let seen = calls.clone();
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![billed_node("a"), billed_node("b")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |_| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Ok(OrchestrationValue::Null)
                })),
            ),
        )
        .unwrap();
        let result = runtime
            .run_with_cancel_and_budget(
                "parallel",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                true,
                last_call(),
            )
            .await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(matches!(
            result,
            Err(RuntimeError::ResourceExhausted {
                resource: "external_calls",
                ..
            })
        ));
    }

    #[tokio_orchestration::test]
    async fn run_quota_retry_cannot_spend_the_same_call_twice() {
        let calls = Arc::new(AtomicU64::new(0));
        let seen = calls.clone();
        let mut spec = billed_node("retry");
        spec.max_attempts = 3;
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![spec], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |_| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Err("retry".into())
                })),
            ),
        )
        .unwrap();
        let result = runtime
            .run_with_cancel_and_budget(
                "retry",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                false,
                last_call(),
            )
            .await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(result.is_err());
    }

    #[tokio_orchestration::test]
    async fn run_quota_survives_pause_without_an_active_node() {
        let seen = Arc::new(Mutex::new(None));
        let output = seen.clone();
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("next")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |ctx| {
                    *output.try_lock().unwrap() = Some(ctx.budget);
                    Ok(OrchestrationValue::Null)
                })),
            ),
        )
        .unwrap();
        let cancel = CancellationHandle::new();
        cancel.pause();
        let store = Arc::new(MemoryCheckpointStore::default());
        let task = {
            let runtime = runtime.clone();
            let store = store.clone();
            tokio_orchestration::spawn(async move {
                runtime
                    .run_with_cancel_and_budget_context_and_checkpoint(
                        "paused",
                        OrchestrationValue::Null,
                        &cancel,
                        false,
                        last_call(),
                        RunContextOverrides::default(),
                        store,
                    )
                    .await
            })
        };
        let cp = tokio_orchestration::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(cp) = store.load("paused").await.unwrap() {
                    if cp.status == CheckpointStatus::Paused {
                        break cp;
                    }
                }
                tokio_orchestration::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        runtime
            .resume_from_checkpoint(cp, &CancellationHandle::new(), false, store)
            .await
            .unwrap();
        let budget = seen.lock().await.take().unwrap();
        assert_eq!(
            (budget.max_external_calls, budget.consumed_external_calls),
            (4, 3)
        );
    }

    #[tokio_orchestration::test]
    async fn node_inherits_resource_limits_and_consumption_from_parent() {
        let budget = BudgetSnapshot {
            max_concurrency: 4,
            active_concurrency: 2,
            max_bytes: 2048,
            consumed_bytes: 2000,
            max_external_calls: 3,
            consumed_external_calls: 2,
            max_cost_micros: 1000,
            consumed_cost_micros: 998,
            ..BudgetSnapshot::new(10, 5000)
        };
        let expected = budget.clone();
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("child")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |ctx| {
                    assert_eq!(ctx.budget.max_bytes, expected.max_bytes);
                    assert_eq!(ctx.budget.consumed_bytes, expected.consumed_bytes);
                    assert_eq!(ctx.budget.max_external_calls, expected.max_external_calls);
                    assert_eq!(
                        ctx.budget.consumed_external_calls,
                        expected.consumed_external_calls
                    );
                    assert_eq!(ctx.budget.max_cost_micros, expected.max_cost_micros);
                    assert_eq!(
                        ctx.budget.consumed_cost_micros,
                        expected.consumed_cost_micros
                    );
                    assert_eq!(ctx.budget.max_concurrency, expected.max_concurrency);
                    assert_eq!(ctx.budget.active_concurrency, expected.active_concurrency);
                    Ok(OrchestrationValue::Null)
                })),
            ),
        )
        .unwrap();
        let run = |budget| async {
            runtime
                .run_with_cancel_and_budget(
                    "resource",
                    OrchestrationValue::Null,
                    &CancellationHandle::new(),
                    false,
                    budget,
                )
                .await
        };
        run(budget.clone()).await.unwrap();
        for invalid in [
            BudgetSnapshot {
                consumed_cost_micros: 1001,
                ..budget.clone()
            },
            BudgetSnapshot {
                consumed_bytes: 2049,
                ..budget.clone()
            },
            BudgetSnapshot {
                consumed_external_calls: 4,
                ..budget.clone()
            },
            BudgetSnapshot {
                active_concurrency: 5,
                ..budget
            },
        ] {
            assert!(matches!(
                run(invalid).await,
                Err(RuntimeError::InvalidInput(_))
            ));
        }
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
                    capabilities: None,
                    fencing_token: 0,
                    initial_state: None,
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
    async fn direct_context_capabilities_cannot_exceed_runtime_admission() {
        let runtime = InlineRuntime::new(
            "test-app",
            "inline",
            flow(vec![node("one")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap()
        .with_capabilities(CapabilitySet::default().grant("orders.read"));
        let result = runtime
            .run_with_cancel_and_budget_context(
                "capability-context-run",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                false,
                BudgetSnapshot::new(10, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant".into(),
                    trace: TraceContext::default(),
                    deadline_unix_ms: None,
                    capabilities: Some(CapabilitySet::default().grant("orders.write")),
                    fencing_token: 0,
                    initial_state: None,
                    metadata: BTreeMap::new(),
                },
            )
            .await;
        assert!(matches!(
            result,
            Err(RuntimeError::InvalidInput(message))
                if message.contains("orders.write")
        ));
    }

    #[tokio_orchestration::test]
    async fn checkpoint_resume_rehydrates_active_context_scope() {
        let checkpoint = RunCheckpoint {
            admission: None,
            run_id: "resume-context-run".into(),
            flow_id: "test".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::Null),
            checkpoint_version: 4,
            fencing_token: 9,
            output: None,
            steps: 1,
            completed: false,
            input: Some(OrchestrationValue::Null),
            pending: BTreeMap::new(),
            completed_nodes: BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: vec![ActiveNode {
                node: node("active"),
                context: NodeContext {
                    application_id: "app".into(),
                    runtime_id: "runtime".into(),
                    flow_version: 1,
                    tenant_id: "tenant-a".into(),
                    run_id: "resume-context-run".into(),
                    node_id: "active".into(),
                    step_id: "step-1".into(),
                    attempt: 1,
                    input: OrchestrationValue::Null,
                    state: RunState::new(OrchestrationValue::Null),
                    metadata: BTreeMap::from([("source".into(), OrchestrationValue::text("host"))]),
                    capabilities: CapabilitySet::default().grant("orders.read"),
                    budget: BudgetSnapshot::new(10, 1_000),
                    trace: TraceContext {
                        trace_id: "trace".into(),
                        span_id: "span".into(),
                        parent_span_id: None,
                    },
                    deadline_unix_ms: Some(123_456),
                },
                outcome: ActiveNodeOutcome::InFlight,
            }],
            status: CheckpointStatus::InFlight {
                node_ids: vec!["active".into()],
            },
        };
        let context = context_from_checkpoint(&checkpoint);
        assert_eq!(context.tenant_id, "tenant-a");
        assert_eq!(context.trace.trace_id, "trace");
        assert_eq!(context.deadline_unix_ms, Some(123_456));
        assert_eq!(context.fencing_token, 9);
        assert_eq!(
            context.metadata.get("source"),
            Some(&OrchestrationValue::text("host"))
        );
        assert!(context
            .capabilities
            .as_ref()
            .is_some_and(|capabilities| capabilities.allows("orders.read")));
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
    async fn parallel_ready_batch_respects_remaining_parent_capacity() {
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = observed.clone();
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            flow(vec![node("a"), node("b"), node("c")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |ctx| {
                    captured.lock().unwrap().push(ctx.budget.active_concurrency);
                    Ok(OrchestrationValue::text(ctx.node_id))
                })),
            ),
        )
        .unwrap();
        let result = runtime
            .run_with_cancel_and_budget(
                "limited",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                true,
                BudgetSnapshot {
                    max_concurrency: 3,
                    active_concurrency: 1,
                    ..BudgetSnapshot::new(10, 5000)
                },
            )
            .await
            .unwrap();
        assert_eq!(result.steps, 3);
        assert_eq!(*observed.lock().unwrap(), [3, 3, 2]);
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

    struct WaitOnLeftNode;

    struct WaitOnBothNode;

    #[async_trait]
    impl NodeExecutor for WaitOnLeftNode {
        async fn execute(
            &self,
            node: &NodeSpec,
            context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            if node.id == "left" {
                Ok(NodeOutcome::Waiting(WaitHandle {
                    key: "left-wait".into(),
                    reason: "external approval".into(),
                }))
            } else {
                Ok(NodeOutcome::Completed {
                    output: context.input,
                    state_patch: None,
                })
            }
        }
    }

    #[async_trait]
    impl NodeExecutor for WaitOnBothNode {
        async fn execute(
            &self,
            node: &NodeSpec,
            _context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            Ok(NodeOutcome::Waiting(WaitHandle {
                key: format!("{}-wait", node.id),
                reason: "external resolution".into(),
            }))
        }
    }

    #[tokio_orchestration::test]
    async fn parallel_wait_checkpoint_keeps_completed_siblings() {
        let mut left = node("left");
        left.kind = "wait-or-complete".into();
        let mut right = node("right");
        right.kind = "wait-or-complete".into();
        let runtime = InlineRuntime::new(
            "test-app",
            "durable",
            flow(
                vec![node("start"), left, right],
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
            NodeRegistry::default()
                .with_executor("replace", Arc::new(ReplaceNode))
                .with_executor("wait-or-complete", Arc::new(WaitOnLeftNode)),
        )
        .unwrap();
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        let error = runtime
            .run_with_checkpoint_store(
                "parallel-wait",
                OrchestrationValue::text("input"),
                &CancellationHandle::new(),
                true,
                checkpoints.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RuntimeError::Waiting { node, .. } if node == "left"));
        let checkpoint = checkpoints
            .load("parallel-wait")
            .await
            .unwrap()
            .expect("waiting checkpoint");
        assert_eq!(checkpoint.active_nodes.len(), 1);
        assert_eq!(checkpoint.active_nodes[0].node.id, "left");
        assert!(checkpoint
            .terminal
            .iter()
            .any(|(node, output)| node == "right" && output == &OrchestrationValue::text("input")));
    }

    #[tokio_orchestration::test]
    async fn sibling_unknown_is_durable_before_first_acknowledgement() {
        struct CheckCommit(Arc<MemoryCheckpointStore>, AtomicU64);
        #[async_trait]
        impl NodeExecutor for CheckCommit {
            async fn execute(
                &self,
                _: &NodeSpec,
                ctx: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                Ok(NodeOutcome::Completed {
                    output: ctx.input,
                    state_patch: None,
                })
            }
            async fn on_commit(
                &self,
                _: &NodeSpec,
                ctx: &NodeContext,
                _: &OrchestrationValue,
            ) -> Result<(), NodeError> {
                let cp = self.0.load(&ctx.run_id).await.unwrap().unwrap();
                assert!(
                    matches!(cp.status, CheckpointStatus::Unknown { operation_id, .. } if operation_id == "payment-1")
                );
                assert_eq!(cp.active_nodes.len(), 1);
                assert!(cp.completed_nodes.contains("receipt"));
                self.1.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
        let store = Arc::new(MemoryCheckpointStore::default());
        let receipt = Arc::new(CheckCommit(store.clone(), AtomicU64::new(0)));
        let mut payment = node("payment");
        payment.kind = "payment".into();
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("receipt"), payment], vec![]),
            NodeRegistry::default()
                .with_executor("replace", receipt.clone())
                .with_executor("payment", Arc::new(UnknownNode)),
        )
        .unwrap();
        let result = runtime
            .run_with_checkpoint_store(
                "order",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                true,
                store,
            )
            .await;
        assert!(matches!(result, Err(RuntimeError::Unknown { .. })));
        assert_eq!(receipt.1.load(Ordering::SeqCst), 1);
    }

    #[tokio_orchestration::test]
    async fn durable_failure_invalid_sibling_preserves_payment_until_resolution() {
        struct InvalidSibling(bool, AtomicU64);
        #[async_trait]
        impl NodeExecutor for InvalidSibling {
            async fn execute(
                &self,
                _: &NodeSpec,
                _: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                Ok(NodeOutcome::Completed {
                    output: OrchestrationValue::text("ok"),
                    state_patch: self.0.then_some(StatePatch {
                        value: OrchestrationValue::Null,
                    }),
                })
            }

            async fn on_abort(
                &self,
                _: &NodeSpec,
                _: &NodeContext,
                _: &OrchestrationValue,
            ) -> Result<(), NodeError> {
                self.1.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }

            async fn on_commit(
                &self,
                _: &NodeSpec,
                _: &NodeContext,
                _: &OrchestrationValue,
            ) -> Result<(), NodeError> {
                panic!("invalid result acknowledged")
            }
        }
        for bad_patch in [false, true] {
            let rejected = Arc::new(InvalidSibling(bad_patch, AtomicU64::new(0)));
            let mut payment = node("payment");
            payment.kind = "payment".into();
            let mut definition = flow(vec![node("bad"), payment], vec![]);
            if bad_patch {
                definition.state_schema.kind = SchemaKind::Text;
            } else {
                definition.nodes[0].output_schema.kind = SchemaKind::Integer;
            }
            let runtime = InlineRuntime::new(
                "app",
                "local",
                definition,
                NodeRegistry::default()
                    .with_executor("replace", rejected.clone())
                    .with_executor("payment", Arc::new(UnknownNode)),
            )
            .unwrap();
            let store = Arc::new(MemoryCheckpointStore::default());
            let cancel = CancellationHandle::new();
            let result = runtime
                .run_with_checkpoint_store(
                    "mixed",
                    OrchestrationValue::text("initial"),
                    &cancel,
                    true,
                    store.clone(),
                )
                .await;
            assert!(
                matches!(&result, Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == "payment-1"),
                "{result:?}"
            );
            let cp = store.load("mixed").await.unwrap().unwrap();
            assert_eq!(cp.active_nodes.len(), 1);
            assert_eq!(cp.state.value, OrchestrationValue::text("initial"));
            assert!(!cp.completed_nodes.contains("bad"));
            let resolved = runtime
                .resume_from_checkpoint_with_resolution(
                    cp,
                    "payment-1",
                    OrchestrationValue::text("paid"),
                    &cancel,
                    true,
                    store.clone(),
                )
                .await;
            let terminal = store.load("mixed").await.unwrap().unwrap();
            assert!(matches!(terminal.status, CheckpointStatus::Failed { .. }));
            let replay = runtime
                .resume_from_checkpoint(terminal.clone(), &cancel, true, store.clone())
                .await;
            assert!(
                matches!(&resolved, Err(RuntimeError::InvalidOutput { node, .. }) if node == "bad"),
                "{resolved:?}"
            );
            assert_eq!(
                replay.unwrap_err().to_string(),
                resolved.unwrap_err().to_string()
            );
            assert_eq!(store.load("mixed").await.unwrap(), Some(terminal));
            assert_eq!(rejected.1.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio_orchestration::test]
    async fn durable_failure_batch_over_budget_is_terminal_before_dispatch() {
        let mut definition = flow(vec![node("a"), node("b")], vec![]);
        definition.policies.max_steps = 1;
        let runtime = InlineRuntime::new(
            "app",
            "local",
            definition,
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let cancel = CancellationHandle::new();
        let result = runtime
            .run_with_checkpoint_store(
                "over",
                OrchestrationValue::Null,
                &cancel,
                true,
                store.clone(),
            )
            .await;
        assert!(matches!(result, Err(RuntimeError::StepBudgetExceeded)));
        let cp = store.load("over").await.unwrap().unwrap();
        assert_eq!(cp.steps, 0);
        assert!(!cp.events.iter().any(|e| e.kind == EventKind::NodeStarted));
        assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
        let replay = runtime
            .resume_from_checkpoint(cp.clone(), &cancel, true, store.clone())
            .await;
        assert!(matches!(replay, Err(RuntimeError::StepBudgetExceeded)));
        assert_eq!(store.load("over").await.unwrap(), Some(cp));
    }

    #[tokio_orchestration::test]
    async fn durable_failure_invalid_final_output_preserves_committed_node() {
        let mut definition = flow(vec![node("a")], vec![]);
        definition.output_schema.kind = SchemaKind::Text;
        let runtime = InlineRuntime::new(
            "app",
            "local",
            definition,
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let cancel = CancellationHandle::new();
        let result = runtime
            .run_with_checkpoint_store(
                "final",
                OrchestrationValue::Null,
                &cancel,
                true,
                store.clone(),
            )
            .await;
        assert!(matches!(result, Err(RuntimeError::InvalidOutput { .. })));
        let cp = store.load("final").await.unwrap().unwrap();
        assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
        assert!(cp.completed_nodes.contains("a"));
        assert!(cp.output.is_none());
        let replay = runtime
            .resume_from_checkpoint(cp.clone(), &cancel, true, store.clone())
            .await;
        assert_eq!(
            replay.unwrap_err().to_string(),
            result.unwrap_err().to_string()
        );
        assert_eq!(store.load("final").await.unwrap(), Some(cp));
    }

    #[tokio_orchestration::test]
    async fn child_stop_rechecks_proof_and_defers_to_pending_payment() {
        struct Child(std::sync::atomic::AtomicBool);
        #[async_trait]
        impl NodeExecutor for Child {
            async fn execute(
                &self,
                node: &NodeSpec,
                ctx: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                WaitOnBothNode.execute(node, ctx).await
            }
            async fn resolution_proof(
                &self,
                _: &NodeSpec,
                _: &NodeContext,
                operation: &str,
            ) -> Result<ResolutionProof, RuntimeError> {
                assert_eq!(operation, "child-wait");
                Ok(ResolutionProof::Stopped {
                    cause: if self.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        ResolutionStop::Cancelled
                    } else {
                        ResolutionStop::Failed("declined".into())
                    },
                    metering: None,
                })
            }
        }
        let mut payment = node("payment");
        payment.kind = "payment".into();
        let runtime = InlineRuntime::new(
            "app",
            "local",
            flow(vec![node("child"), payment], vec![]),
            NodeRegistry::default()
                .with_executor("replace", Arc::new(Child(true.into())))
                .with_executor("payment", Arc::new(UnknownNode)),
        )
        .unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let cancel = CancellationHandle::new();
        let run = "pending-payment";
        let first = runtime
            .run_with_checkpoint_store(run, OrchestrationValue::Null, &cancel, true, store.clone())
            .await;
        assert!(matches!(first, Err(RuntimeError::Waiting { .. })));
        let cp = store.load(run).await.unwrap().unwrap();
        let changed = runtime
            .resume_ready_checkpoint(cp.clone(), &cancel, true, store.clone(), None)
            .await;
        assert!(matches!(changed, Err(RuntimeError::NodeFailed { .. })));
        assert_eq!(store.load(run).await.unwrap(), Some(cp.clone()));
        let blocked = runtime
            .resume_ready_checkpoint(cp, &cancel, true, store.clone(), None)
            .await;
        assert!(
            matches!(blocked,Err(RuntimeError::Unknown {operation_id, ..}) if operation_id=="payment-1")
        );
        let cp = store.load(run).await.unwrap().unwrap();
        assert_eq!(cp.active_nodes.len(), 1);
        assert_eq!(cp.active_nodes[0].node.id, "payment");
        assert!(runtime
            .resume_ready_checkpoint(cp.clone(), &cancel, true, store.clone(), None)
            .await
            .unwrap()
            .is_none());
        let result = runtime
            .resume_from_checkpoint_with_resolution(
                cp,
                "payment-1",
                OrchestrationValue::Null,
                &cancel,
                true,
                store.clone(),
            )
            .await;
        assert!(
            matches!(result,Err(RuntimeError::NodeFailed {node, message}) if node=="child" && message=="declined")
        );
        let cp = store.load(run).await.unwrap().unwrap();
        assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
        assert_eq!(
            cp.events
                .iter()
                .filter(|e| e.kind == EventKind::NodeFailed)
                .count(),
            1
        );
        assert!(!cp.events.iter().any(|e| e.kind == EventKind::RunCancelled));
    }

    #[tokio_orchestration::test]
    async fn parallel_reconciliation_preserves_failure_and_cancellation() {
        struct Stop(bool);
        #[async_trait]
        impl NodeExecutor for Stop {
            async fn execute(
                &self,
                _: &NodeSpec,
                _: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                if self.0 {
                    Ok(NodeOutcome::Cancelled)
                } else {
                    Err(NodeError::NonRetryable("declined".into()))
                }
            }
        }
        for cancelled in [false, true] {
            let mut payment = node("payment");
            payment.kind = "payment".into();
            let mut approval = node("approval");
            approval.kind = "approval".into();
            let runtime = InlineRuntime::new(
                "app",
                "local",
                flow(vec![node("check"), payment, approval], vec![]),
                NodeRegistry::default()
                    .with_executor("replace", Arc::new(Stop(cancelled)))
                    .with_executor("payment", Arc::new(UnknownNode))
                    .with_executor("approval", Arc::new(WaitOnBothNode)),
            )
            .unwrap();
            let store = Arc::new(MemoryCheckpointStore::default());
            let cancel = CancellationHandle::new();
            let result = runtime
                .run_with_checkpoint_store(
                    "mixed",
                    OrchestrationValue::Null,
                    &cancel,
                    true,
                    store.clone(),
                )
                .await;
            assert!(matches!(result, Err(RuntimeError::Unknown { .. })));
            let snapshot = store.load("mixed").await.unwrap().unwrap();
            assert_eq!(snapshot.active_nodes.len(), 2);
            assert!(!snapshot
                .events
                .iter()
                .any(|e| e.kind == EventKind::RunCancelled));
            let result = runtime
                .resume_from_checkpoint_with_resolution(
                    snapshot,
                    "approval-wait",
                    OrchestrationValue::Null,
                    &cancel,
                    true,
                    store.clone(),
                )
                .await;
            assert!(matches!(result, Err(RuntimeError::Unknown { .. })));
            let snapshot = store.load("mixed").await.unwrap().unwrap();
            let result = runtime
                .resume_from_checkpoint_with_resolution(
                    snapshot,
                    "payment-1",
                    OrchestrationValue::Null,
                    &cancel,
                    true,
                    store.clone(),
                )
                .await;
            let check = |result: Result<RunResult, RuntimeError>| {
                if cancelled {
                    assert!(
                        matches!(result, Err(RuntimeError::Cancelled(_))),
                        "{result:?}"
                    );
                } else {
                    assert!(
                        matches!(&result, Err(RuntimeError::NodeFailed { node, message })
                        if node == "check" && message == "declined"),
                        "{result:?}"
                    );
                }
            };
            check(result);
            let snapshot = store.load("mixed").await.unwrap().unwrap();
            assert!(snapshot.active_nodes.is_empty());
            assert_eq!(
                snapshot
                    .events
                    .iter()
                    .filter(|e| e.kind == EventKind::RunCancelled)
                    .count(),
                usize::from(cancelled)
            );
            assert!(!snapshot
                .events
                .iter()
                .any(|event| event.kind == EventKind::RunCompleted));
            check(
                runtime
                    .resume_from_checkpoint(snapshot.clone(), &cancel, true, store.clone())
                    .await,
            );
            assert_eq!(store.load("mixed").await.unwrap(), Some(snapshot));
        }
    }

    #[tokio_orchestration::test]
    async fn durable_resolution_selects_the_requested_active_wait() {
        let runtime = InlineRuntime::new(
            "test-app",
            "durable",
            flow(vec![node("left"), node("right")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(WaitOnBothNode)),
        )
        .unwrap();
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        let idempotency = Arc::new(MemoryIdempotencyStore::default());
        let first = runtime
            .run_with_checkpoint_store(
                "multi-wait",
                OrchestrationValue::text("input"),
                &CancellationHandle::new(),
                true,
                checkpoints.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(first, RuntimeError::Waiting { .. }));
        let checkpoint = checkpoints.load("multi-wait").await.unwrap().unwrap();
        assert_eq!(checkpoint.active_nodes.len(), 2);

        let durable = DurableRuntime::new(runtime, checkpoints.clone(), idempotency);
        let second = durable
            .resolve(
                "resolve-right",
                "multi-wait",
                "right-wait",
                OrchestrationValue::text("right"),
            )
            .await
            .unwrap_err();
        assert!(matches!(second, RuntimeError::Waiting { node, .. } if node == "left"));
        let checkpoint = checkpoints.load("multi-wait").await.unwrap().unwrap();
        assert_eq!(checkpoint.active_nodes.len(), 1);
        assert_eq!(checkpoint.active_nodes[0].node.id, "left");

        // Retrying the same resolution command is idempotent even though the
        // run remains blocked on its other active wait. It must report the
        // remaining wait instead of re-validating the already resolved node.
        let retry = durable
            .resolve(
                "resolve-right",
                "multi-wait",
                "right-wait",
                OrchestrationValue::text("right"),
            )
            .await
            .unwrap_err();
        assert!(matches!(retry, RuntimeError::Waiting { node, .. } if node == "left"));
    }

    #[tokio_orchestration::test]
    async fn input_and_state_schema_are_validated_at_separate_boundaries() {
        let text_schema = SchemaDescriptor {
            id: "text".into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Text,
        };
        let integer_schema = SchemaDescriptor {
            id: "integer".into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Integer,
        };
        let mut typed_node = node("typed");
        typed_node.input_schema = text_schema.clone();
        typed_node.output_schema = integer_schema.clone();
        let mut definition = flow(vec![typed_node], vec![]);
        definition.input_schema = text_schema;
        definition.state_schema = integer_schema.clone();
        definition.output_schema = integer_schema;
        let runtime = InlineRuntime::new(
            "test-app",
            "inline",
            definition,
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(|_| Ok(OrchestrationValue::Integer(1)))),
            ),
        )
        .unwrap();
        let result = runtime
            .run_with_cancel_and_budget_context(
                "typed-run",
                OrchestrationValue::text("input"),
                &CancellationHandle::new(),
                false,
                BudgetSnapshot::new(10, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant".into(),
                    trace: TraceContext::default(),
                    deadline_unix_ms: None,
                    capabilities: None,
                    fencing_token: 0,
                    initial_state: Some(OrchestrationValue::Integer(0)),
                    metadata: BTreeMap::new(),
                },
            )
            .await
            .unwrap();
        assert_eq!(result.state.value, OrchestrationValue::Integer(1));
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
    async fn durable_completed_checkpoints_require_matching_flow_on_all_replay_paths() {
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        let keys = Arc::new(MemoryIdempotencyStore::default());
        let make = |id: &str, version| {
            let mut definition = flow(vec![node("echo")], vec![]);
            definition.id = id.into();
            definition.version = version;
            DurableRuntime::new(
                InlineRuntime::new(
                    "app",
                    "shared",
                    definition,
                    NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
                )
                .unwrap(),
                checkpoints.clone(),
                keys.clone(),
            )
        };
        let original = make("invoice", 1);
        let first = original
            .run("key", "completed", OrchestrationValue::text("private"))
            .await
            .unwrap();
        for wrong in [make("orders", 1), make("invoice", 2)] {
            for replay in [
                wrong
                    .run("key", "completed", OrchestrationValue::Null)
                    .await,
                wrong
                    .run("new-key", "completed", OrchestrationValue::Null)
                    .await,
                wrong
                    .resolve("key", "completed", "op", OrchestrationValue::Null)
                    .await,
            ] {
                assert!(
                    matches!(replay, Err(RuntimeError::CheckpointFlowMismatch { .. })),
                    "{replay:?}"
                );
            }
        }
        assert_eq!(
            first,
            original
                .run("new-key", "completed", OrchestrationValue::Null)
                .await
                .unwrap()
        );
        checkpoints.entries.write().await.clear();
        assert!(matches!(
            original.run("key", "completed", OrchestrationValue::Null).await,
            Err(RuntimeError::NodeFailed { message, .. }) if message.contains("no checkpoint")
        ));
    }

    #[tokio_orchestration::test]
    async fn durable_renewal_respects_short_initial_claim() {
        let store = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(300));
        let durable = DurableRuntime::new(
            InlineRuntime::new(
                "app",
                "shared",
                flow(vec![node("echo")], vec![]),
                NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
            )
            .unwrap(),
            Arc::new(MemoryCheckpointStore::default()),
            store.clone(),
        )
        .with_idempotency_lease_ttl_ms(5_000);
        let initial = store.claim_lease("short").await.unwrap().unwrap();
        let _guard = durable.start_idempotency_lease_renewal(&initial);
        tokio_orchestration::time::sleep(Duration::from_millis(420)).await;
        assert!(store.claim_lease("short").await.unwrap().is_none());
        let current = store.claims.read().await["short"].clone();
        assert_eq!(current.token, initial.token);
        assert!(current.expires_unix_ms > initial.expires_unix_ms);
    }

    #[tokio_orchestration::test]
    async fn durable_renewal_covers_slow_checkpoint_read() {
        let store = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(300));
        let cp = Arc::new(MemoryCheckpointStore::default());
        let durable = DurableRuntime::new(
            InlineRuntime::new(
                "app",
                "shared",
                flow(vec![node("echo")], vec![]),
                NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
            )
            .unwrap(),
            cp.clone(),
            store.clone(),
        )
        .with_idempotency_lease_ttl_ms(300);
        let guard = cp.entries.write().await;
        let mut run = Box::pin(durable.run("busy", "run", OrchestrationValue::text("ok")));
        assert!(futures::poll!(&mut run).is_pending());
        let token = store.claims.read().await["busy"].token.clone();
        tokio_orchestration::time::sleep(Duration::from_millis(480)).await;
        assert!(store.claim_lease("busy").await.unwrap().is_none());
        assert_eq!(store.claims.read().await["busy"].token, token);
        drop(guard);
        assert_eq!(run.await.unwrap().output, OrchestrationValue::text("ok"));
    }

    #[tokio_orchestration::test]
    async fn durable_renewal_rechecks_ownership_after_checkpoint_read() {
        let store = Arc::new(MemoryIdempotencyStore::default());
        let cp = Arc::new(MemoryCheckpointStore::default());
        let durable = DurableRuntime::new(
            InlineRuntime::new(
                "app",
                "shared",
                flow(vec![node("echo")], vec![]),
                NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
            )
            .unwrap(),
            cp.clone(),
            store.clone(),
        )
        .with_idempotency_lease_ttl_ms(60_000);
        let guard = cp.entries.write().await;
        let mut run = Box::pin(durable.run("handoff", "run", OrchestrationValue::text("ok")));
        assert!(futures::poll!(&mut run).is_pending());
        store
            .claims
            .write()
            .await
            .get_mut("handoff")
            .unwrap()
            .expires_unix_ms = 0;
        let next = store.claim_lease("handoff").await.unwrap().unwrap();
        drop(guard);
        assert!(matches!(run.await, Err(RuntimeError::NodeFailed { .. })));
        assert!(cp.load("run").await.unwrap().is_none());
        assert_eq!(store.claims.read().await["handoff"], next);
    }

    #[tokio_orchestration::test]
    async fn durable_renewal_loss_wins_over_simultaneously_ready_work() {
        let mut expired = IdempotencyLease::legacy("expired");
        expired.expires_unix_ms = 0;
        let mut guard = LeaseRenewal::start(
            Arc::new(MemoryIdempotencyStore::default()),
            expired.clone(),
            100,
        );
        while !guard.task.is_finished() {
            tokio_orchestration::task::yield_now().await;
        }
        let cancel = CancellationHandle::new();
        let result = LeaseRenewal::protect(Some(&mut guard), &expired, &cancel, "run", async {
            panic!("must not poll new work after losing ownership");
        })
        .await;
        assert!(matches!(result, Err(RuntimeError::Unknown { .. })));
        assert!(cancel.is_cancelled());
    }

    #[tokio_orchestration::test]
    async fn durable_renewal_loss_interrupts_active_node() {
        lease_loss_during_execution(true, false).await;
    }

    #[tokio_orchestration::test]
    async fn durable_renewal_loss_bounds_blocked_store() {
        lease_loss_during_execution(true, true).await;
    }

    #[tokio_orchestration::test]
    async fn fixed_lease_bounds_in_flight_work_and_recovers_without_redispatch() {
        lease_loss_during_execution(false, false).await;
    }

    async fn lease_loss_during_execution(renew: bool, block_renewal: bool) {
        #[derive(Default)]
        struct Pending {
            calls: std::sync::atomic::AtomicUsize,
            confirmed: std::sync::atomic::AtomicBool,
        }
        #[async_trait]
        impl NodeExecutor for Pending {
            fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
                Some("operation-1".into())
            }
            async fn recover_attempt(
                &self,
                _: &NodeSpec,
                _: &NodeContext,
            ) -> Result<Option<NodeOutcome>, RuntimeError> {
                Ok(self
                    .confirmed
                    .load(Ordering::SeqCst)
                    .then(|| NodeOutcome::Completed {
                        output: OrchestrationValue::text("confirmed"),
                        state_patch: None,
                    }))
            }
            async fn execute(
                &self,
                _: &NodeSpec,
                _: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                assert_eq!(self.calls.fetch_add(1, Ordering::SeqCst), 0);
                std::future::pending().await
            }
        }
        let store = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(250));
        let operation = Arc::new(Pending::default());
        let cp = Arc::new(MemoryCheckpointStore::default());
        let durable = DurableRuntime::new(
            InlineRuntime::new(
                "app",
                "shared",
                flow(vec![node("charge")], vec![]),
                NodeRegistry::default().with_executor("replace", operation.clone()),
            )
            .unwrap(),
            cp.clone(),
            store.clone(),
        );
        let durable = if renew {
            durable.with_idempotency_lease_ttl_ms(250)
        } else {
            durable
        };
        let mut run = Box::pin(durable.run("busy", "run", OrchestrationValue::Null));
        assert!(futures::poll!(&mut run).is_pending());
        let before = cp.load("run").await.unwrap().unwrap();
        assert!(matches!(before.status, CheckpointStatus::InFlight { .. }));
        let mut blocked = None;
        let mut successor = None;
        if block_renewal {
            blocked = Some(store.claims.write().await);
        } else if renew {
            store
                .claims
                .write()
                .await
                .get_mut("busy")
                .unwrap()
                .expires_unix_ms = 0;
            successor = store.claim_lease("busy").await.unwrap();
            assert!(successor.is_some());
        }
        let result = tokio_orchestration::time::timeout(Duration::from_secs(2), run).await;
        drop(blocked);
        assert!(
            matches!(result, Ok(Err(RuntimeError::Unknown { .. }))),
            "{result:?}"
        );
        assert_eq!(cp.load("run").await.unwrap().unwrap(), before);
        assert!(store.get("busy").await.unwrap().is_none());
        if let Some(next) = successor {
            assert_eq!(store.claims.read().await["busy"], next);
            store.release_lease(&next).await.unwrap();
        }
        let resume = || durable.run("busy", "run", OrchestrationValue::Null);
        assert!(matches!(resume().await, Err(RuntimeError::Unknown { .. })));
        assert_eq!(cp.load("run").await.unwrap().unwrap(), before);
        operation.confirmed.store(true, Ordering::SeqCst);
        assert_eq!(
            resume().await.unwrap().output,
            OrchestrationValue::text("confirmed")
        );
        assert_eq!(operation.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio_orchestration::test]
    async fn durable_dropped_renewal_releases_key_at_expiry() {
        let store = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(100));
        let durable = DurableRuntime::new(
            InlineRuntime::new(
                "app",
                "shared",
                flow(vec![node("echo")], vec![]),
                NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
            )
            .unwrap(),
            Arc::new(MemoryCheckpointStore::default()),
            store.clone(),
        )
        .with_idempotency_lease_ttl_ms(100);
        let lease = store.claim_lease("renew").await.unwrap().unwrap();
        drop(durable.start_idempotency_lease_renewal(&lease));
        tokio_orchestration::time::sleep(Duration::from_millis(230)).await;
        assert!(store.claim_lease("renew").await.unwrap().is_some());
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
            admission: None,
            run_id: "r".into(),
            flow_id: "f".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::Null),
            checkpoint_version: 0,
            fencing_token: 0,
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
        next.checkpoint_version = 1;
        assert!(checkpoints
            .compare_and_set("r", 0, next.clone())
            .await
            .is_ok());
        assert!(matches!(
            checkpoints.compare_and_set("r", 0, checkpoint).await,
            Err(DurableError::Conflict)
        ));
        let leases = MemoryLeaseStore::default();
        let before = now_unix_ms();
        let lease = leases
            .acquire("worker".into(), "a".into(), 10, 30_000)
            .await
            .unwrap();
        let renewed = leases
            .renew("worker", "a", lease.fencing_token, 20, 60_000)
            .await
            .unwrap();
        assert_eq!(renewed.fencing_token, lease.fencing_token);
        assert!((before + 60_000..=now_unix_ms() + 60_000).contains(&renewed.expires_unix_ms));
        assert!(matches!(
            leases
                .renew("worker", "stale", lease.fencing_token, 30, 200)
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            leases.acquire("worker".into(), "b".into(), 20, 100).await,
            Err(DurableError::Conflict)
        ));
        leases
            .leases
            .write()
            .await
            .get_mut("worker")
            .unwrap()
            .expires_unix_ms = now_unix_ms();
        assert!(matches!(
            leases
                .renew("worker", "a", lease.fencing_token, 0, 200)
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            leases.release_fenced(&renewed).await,
            Err(DurableError::Fenced)
        ));
        let timers = MemoryTimerStore::default();
        let timer_now = now_unix_ms();
        timers
            .schedule(TimerRecord {
                timer_id: "timer".into(),
                run_id: "r".into(),
                due_unix_ms: timer_now,
            })
            .await
            .unwrap();
        assert_eq!(
            timers
                .claim_due(timer_now.saturating_sub(1), "worker".into(), 60_000)
                .await
                .unwrap()
                .len(),
            0
        );
        let claims = timers
            .claim_due(timer_now, "worker".into(), 60_000)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        timers.ack(&claims[0]).await.unwrap();
        assert!(timers
            .claim_due(timer_now, "worker".into(), 60_000)
            .await
            .unwrap()
            .is_empty());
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
    async fn task_owner_drop_aborts_pending_execution_before_late_write() {
        #[derive(Default)]
        struct Blocked {
            started: tokio_orchestration::sync::Notify,
            release: tokio_orchestration::sync::Notify,
            wrote: std::sync::atomic::AtomicBool,
        }
        #[async_trait]
        impl NodeExecutor for Blocked {
            async fn execute(
                &self,
                _: &NodeSpec,
                _: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                self.started.notify_one();
                self.release.notified().await;
                self.wrote.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(NodeOutcome::Cancelled)
            }
        }
        let mut spec = node("payment");
        spec.execution = ExecutionProfile::TokioTask {
            pool: "payments".into(),
        };
        let job = Arc::new(Blocked::default());
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![spec], vec![]),
            NodeRegistry::default().with_executor("replace", job.clone()),
        )
        .unwrap();
        {
            let run = runtime.run("payment", OrchestrationValue::Null);
            tokio_orchestration::pin!(run);
            tokio_orchestration::select! {
                _=job.started.notified()=>{},
                result=&mut run=>panic!("exited early: {result:?}"),
                _=tokio_orchestration::time::sleep(Duration::from_secs(2))=>panic!("not started"),
            }
        }
        job.release.notify_one();
        tokio_orchestration::time::timeout(Duration::from_secs(1), async {
            while Arc::strong_count(&job) > 2 {
                tokio_orchestration::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!job.wrote.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio_orchestration::test]
    async fn task_owner_panic_after_admission_is_unknown_without_retry() {
        #[derive(Default)]
        struct Payment(std::sync::atomic::AtomicUsize);
        #[async_trait]
        impl NodeExecutor for Payment {
            fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
                Some("charge-1".into())
            }
            async fn execute(
                &self,
                _: &NodeSpec,
                _: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                panic!("simulated interruption after write")
            }
        }
        let mut spec = node("payment");
        spec.execution = ExecutionProfile::TokioTask {
            pool: "payments".into(),
        };
        spec.max_attempts = 3;
        let job = Arc::new(Payment::default());
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![spec], vec![]),
            NodeRegistry::default().with_executor("replace", job.clone()),
        )
        .unwrap();
        let result = runtime.run("payment", OrchestrationValue::Null).await;
        assert_eq!(job.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(
            matches!(result,Err(RuntimeError::Unknown{operation_id,..}) if operation_id=="charge-1")
        );
    }

    #[tokio_orchestration::test]
    async fn execution_profile_dispatcher_runs_tokio_task_and_rejects_invalid_actor_profile() {
        let mut task_node = node("task");
        task_node.execution = ExecutionProfile::TokioTask {
            pool: "default".into(),
        };
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![task_node], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let result = runtime
            .run("profile-task", OrchestrationValue::text("ok"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("ok"));

        let mut invalid = node("invalid");
        invalid.execution = ExecutionProfile::ParrotActor {
            runtime_id: String::new(),
        };
        let admission = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![invalid], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        );
        assert!(matches!(
            admission,
            Err(RuntimeError::Flow(
                FlowError::InvalidExecutionProfile { .. }
            ))
        ));
    }

    #[tokio_orchestration::test]
    async fn edge_limits_are_checked_before_dispatch() {
        for condition in [
            TransitionCondition::StateExists {
                path: "/a/b".into(),
            },
            TransitionCondition::StateEquals {
                path: "".into(),
                value: OrchestrationValue::Number(f64::NAN),
            },
            TransitionCondition::OutputEquals(OrchestrationValue::Number(f64::INFINITY)),
            TransitionCondition::EventAccepted {
                event_type: "e".repeat(257),
            },
        ] {
            let runtime = InlineRuntime::new(
                "app",
                "inline",
                flow(
                    vec![node("a"), node("b")],
                    vec![TransitionSpec {
                        from: "a".into(),
                        to: "b".into(),
                        condition,
                    }],
                ),
                NodeRegistry::default(),
            )
            .unwrap()
            .with_value_limits(ValueLimits {
                max_depth: 1,
                max_encoded_bytes: 256,
                ..Default::default()
            });
            assert!(matches!(
                runtime.run("limits", OrchestrationValue::Null).await,
                Err(RuntimeError::InvalidInput(_))
            ));
        }
    }

    #[tokio_orchestration::test]
    async fn priority_routes_confirmed_failure_then_retries_original_input() {
        use OrchestrationValue as V;
        struct Reject;
        #[async_trait]
        impl NodeExecutor for Reject {
            async fn execute(
                &self,
                _: &NodeSpec,
                ctx: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                assert_eq!(ctx.input, V::text("original"));
                Ok(NodeOutcome::Failed(
                    parrot_orchestration_core::NodeFailure {
                        code: "declined".into(),
                        message: "declined".into(),
                        retryable: false,
                    },
                ))
            }
        }
        let mut start = node("start");
        start.kind = "reject".into();
        let mut next = node("retry");
        next.kind = "reject".into();
        let edge = |from: &str, to: &str, condition| {
            TransitionSpec {
                from: from.into(),
                to: to.into(),
                condition,
            }
            .with_priority(0)
        };
        let definition = flow(
            vec![node("other"), start, next, node("handle")],
            vec![
                edge(
                    "start",
                    "retry",
                    TransitionCondition::RetryOnFailure {
                        attempt: 2,
                        backoff_ms: 0,
                    },
                ),
                edge("retry", "handle", TransitionCondition::OnFailure),
            ],
        );
        let registry = NodeRegistry::default()
            .with_executor("reject", Arc::new(Reject))
            .with_executor(
                "replace",
                Arc::new(MemoryNode::new(|ctx| {
                    if ctx.node_id == "handle" {
                        assert_eq!(ctx.input.at_pointer("/node_id"), Some(&V::text("retry")));
                        assert_eq!(ctx.input.at_pointer("/code"), Some(&V::text("declined")));
                    }
                    Ok(ctx.input)
                })),
            );
        let rt = InlineRuntime::new("app", "inline", definition, registry).unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let result = rt
            .run_with_checkpoint_store(
                "fail",
                V::text("original"),
                &CancellationHandle::new(),
                false,
                store.clone(),
            )
            .await
            .unwrap();
        let scheduled = result
            .events
            .iter()
            .filter(|e| e.kind == EventKind::NodeScheduled)
            .map(|e| e.node_id.as_deref().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(scheduled, ["other", "start", "retry", "handle"]);
        assert_eq!(
            result
                .events
                .iter()
                .filter(|e| e.kind == EventKind::NodeRetryScheduled)
                .count(),
            1
        );
        rt.validate_checkpoint(&store.load("fail").await.unwrap().unwrap())
            .unwrap();
    }

    #[tokio_orchestration::test]
    async fn priority_orders_dispatch_and_join_by_selected_edges() {
        use OrchestrationValue as V;
        let edge = |a: &str, b: &str| TransitionSpec {
            from: a.into(),
            to: b.into(),
            condition: TransitionCondition::Always,
        };
        let definition = flow(
            vec![node("root"), node("a"), node("b"), node("z"), node("join")],
            vec![
                edge("root", "a"),
                edge("root", "b").with_priority(u32::MAX),
                edge("root", "z").with_priority(0),
                edge("a", "join").with_priority(4),
                edge("b", "join").with_priority(1),
                edge("z", "join").with_priority(4),
            ],
        );
        for parallel in [false, true] {
            let registry = NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(|ctx| {
                    Ok(if ctx.node_id == "join" {
                        ctx.input
                    } else {
                        V::text(ctx.node_id)
                    })
                })),
            );
            let rt = InlineRuntime::new("app", "inline", definition.clone(), registry).unwrap();
            let result = rt
                .run_with_cancel_and_budget_context_and_checkpoint(
                    "order",
                    V::Null,
                    &CancellationHandle::new(),
                    parallel,
                    BudgetSnapshot {
                        max_concurrency: 3,
                        ..BudgetSnapshot::new(10, 60000)
                    },
                    RunContextOverrides::default(),
                    Arc::new(MemoryCheckpointStore::default()),
                )
                .await
                .unwrap();
            let scheduled = result
                .events
                .iter()
                .filter(|e| e.kind == EventKind::NodeScheduled)
                .map(|e| e.node_id.as_deref().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(scheduled, ["root", "z", "b", "a", "join"]);
            assert_eq!(
                result.output,
                V::List(vec![V::text("b"), V::text("a"), V::text("z")])
            );
        }
    }

    #[tokio_orchestration::test]
    async fn priority_retains_actual_routes_across_wait_and_rejects_corruption() {
        use OrchestrationValue as V;
        struct Wait;
        #[async_trait]
        impl NodeExecutor for Wait {
            async fn execute(
                &self,
                _: &NodeSpec,
                _: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                Ok(NodeOutcome::Waiting(WaitHandle {
                    key: "resume".into(),
                    reason: "wait".into(),
                }))
            }
        }
        let mut wait = node("wait");
        wait.kind = "wait".into();
        let edge = |a: &str, b: &str, rank| {
            TransitionSpec {
                from: a.into(),
                to: b.into(),
                condition: TransitionCondition::Always,
            }
            .with_priority(rank)
        };
        let mut not_taken = edge("wait", "a", 0);
        not_taken.condition = TransitionCondition::OutputEquals(V::text("other"));
        let definition = flow(
            vec![node("root"), node("a"), node("b"), wait],
            vec![
                edge("root", "a", 30),
                edge("root", "b", 20),
                edge("root", "wait", 1),
                not_taken.with_priority(0),
            ],
        );
        let rt = InlineRuntime::new(
            "app",
            "inline",
            definition,
            NodeRegistry::default()
                .with_executor("replace", Arc::new(ReplaceNode))
                .with_executor("wait", Arc::new(Wait)),
        )
        .unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let cancel = CancellationHandle::new();
        let result = rt
            .run_with_checkpoint_store("order", V::text("input"), &cancel, false, store.clone())
            .await;
        assert!(
            matches!(result, Err(RuntimeError::Waiting { .. })),
            "{result:?}"
        );
        let cp = store.load("order").await.unwrap().unwrap();
        assert_eq!(cp.pending.len(), 2);
        rt.validate_checkpoint(&cp).unwrap();
        let mut missing = cp.clone();
        missing.admission = None;
        assert!(rt.validate_checkpoint(&missing).is_err());
        for i in 0..4 {
            let mut bad = cp.clone();
            let saved = &mut bad.admission.as_mut().unwrap().pending_routes;
            match i {
                0 => *saved = None,
                1 => saved.as_mut().unwrap().get_mut("a").unwrap()[0].source = "unknown".into(),
                2 => saved.as_mut().unwrap().get_mut("b").unwrap()[0].priority = Some(0),
                _ => bad.pending.get_mut("a").unwrap().push(V::Null),
            }
            assert!(rt.validate_checkpoint(&bad).is_err());
        }
        let result = rt
            .resume_from_checkpoint_with_resolution(
                cp,
                "resume",
                V::text("done"),
                &cancel,
                false,
                store,
            )
            .await
            .unwrap();
        let scheduled = result
            .events
            .iter()
            .filter(|e| e.kind == EventKind::NodeScheduled)
            .map(|e| e.node_id.as_deref().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(scheduled, ["root", "wait", "b", "a"]);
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
        definition.nodes[1] = node("loop")
            .with_loop_policy(parrot_orchestration_core::LoopPolicy {
                counter_key: "visits".into(),
                max_iterations: 5,
                allow_reentry: false,
            })
            .unwrap();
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
        let m = metrics::Metrics::default();
        let result = m
            .scope(runtime.run("timeout-retry", OrchestrationValue::text("ok")))
            .await
            .unwrap();
        let text = m.prometheus();
        assert!(text.contains("orchestration_runs_completed_total 1\n"));
        assert!(text.contains("orchestration_run_duration_ms_count 1\n"));
        assert!(text.contains("orchestration_node_retries_total 1\n"));
        assert!(text.contains("orchestration_node_duration_ms_count 2\n"));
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
    async fn schema_admission_blocks_unbound_scheme_before_a_side_effect() {
        let mut spec = flow(vec![node("side-effect")], vec![]);
        spec.output_schema = SchemaDescriptor::scheme(
            "order",
            1,
            b"(record (paid bool))".to_vec(),
            SchemaKind::Map,
        )
        .unwrap();
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            spec,
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(|_| {
                    panic!("side effect preceded schema admission")
                })),
            ),
        )
        .unwrap();
        assert!(matches!(
            runtime.run("run", OrchestrationValue::Null).await,
            Err(RuntimeError::InvalidInput(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn schema_admission_rejects_bad_state_on_reconciliation_without_commit() {
        let mut spec = flow(vec![node("remote")], vec![]);
        spec.state_schema = SchemaDescriptor::native("state", 1, SchemaKind::Text).unwrap();
        let runtime = InlineRuntime::new(
            "app",
            "inline",
            spec,
            NodeRegistry::default().with_executor("replace", Arc::new(UnknownNode)),
        )
        .unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let durable = DurableRuntime::new(
            runtime,
            store.clone(),
            Arc::new(MemoryIdempotencyStore::default()),
        );
        assert!(matches!(
            durable
                .run("start", "run", OrchestrationValue::text("waiting"))
                .await,
            Err(RuntimeError::Unknown { .. })
        ));
        let initial = store.load("run").await.unwrap();
        assert!(matches!(
            durable
                .resolve(
                    "resolution",
                    "run",
                    "payment-1",
                    OrchestrationValue::Bool(true)
                )
                .await,
            Err(RuntimeError::InvalidOutput { .. })
        ));
        assert_eq!(store.load("run").await.unwrap(), initial);
        durable
            .resolve(
                "resolution",
                "run",
                "payment-1",
                OrchestrationValue::text("paid"),
            )
            .await
            .unwrap();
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
        let m = metrics::Metrics::default();
        assert!(matches!(
            m.scope(runtime.run("unknown", OrchestrationValue::Null)).await,
            Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == "payment-1"
        ));
        assert!(m
            .prometheus()
            .contains("orchestration_runs_unknown_total 1\n"));
        assert!(m
            .prometheus()
            .contains("orchestration_runs_failed_total 0\n"));
        assert!(!m.prometheus().contains("payment-1"));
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
                admission: None,
                run_id: "resume-run".into(),
                flow_id: "test".into(),
                flow_version: 1,
                state: RunState::new(OrchestrationValue::text("before")),
                checkpoint_version: 0,
                fencing_token: 0,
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
            admission: None,
            run_id: "cas-run".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::text("before")),
            checkpoint_version: 0,
            fencing_token: 0,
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
        next.checkpoint_version = 1;
        store
            .compare_and_set_cas("cas-run", 0, next.clone())
            .await
            .unwrap();
        assert!(matches!(
            store.compare_and_set_cas("cas-run", 0, next.clone()).await,
            Err(DurableError::Conflict)
        ));
        let mut fenced = next.clone();
        fenced.checkpoint_version = 2;
        fenced.fencing_token = 7;
        store
            .compare_and_set_fenced("cas-run", 1, 7, fenced.clone())
            .await
            .unwrap();
        let mut mismatched_token = fenced.clone();
        mismatched_token.checkpoint_version = 3;
        mismatched_token.fencing_token = 6;
        assert!(matches!(
            store
                .compare_and_set_fenced("cas-run", 2, 7, mismatched_token)
                .await,
            Err(DurableError::Fenced)
        ));
        fenced.checkpoint_version = 3;
        assert!(matches!(
            store.compare_and_set_fenced("cas-run", 2, 6, fenced).await,
            Err(DurableError::Fenced)
        ));

        let mut stale_save = next.clone();
        stale_save.checkpoint_version = 2;
        stale_save.fencing_token = 6;
        assert!(matches!(
            store.save(stale_save).await,
            Err(DurableError::Fenced)
        ));

        let mut stale_cas = next.clone();
        stale_cas.checkpoint_version = 3;
        stale_cas.fencing_token = 6;
        assert!(matches!(
            store.compare_and_set("cas-run", 2, stale_cas).await,
            Err(DurableError::Fenced)
        ));
    }

    #[tokio_orchestration::test]
    async fn memory_checkpoint_store_fenced_cas_is_atomic_under_contention() {
        let store = Arc::new(MemoryCheckpointStore::default());
        let initial = RunCheckpoint {
            admission: None,
            run_id: "contended-run".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::text("initial")),
            checkpoint_version: 0,
            fencing_token: 0,
            output: None,
            steps: 0,
            completed: false,
            input: Some(OrchestrationValue::text("input")),
            pending: BTreeMap::new(),
            completed_nodes: BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        };
        store.save(initial.clone()).await.unwrap();

        let attempts = (1..=32)
            .map(|token| {
                let store = store.clone();
                let mut checkpoint = initial.clone();
                checkpoint.checkpoint_version = 1;
                checkpoint.fencing_token = token;
                tokio_orchestration::spawn(async move {
                    store
                        .compare_and_set_fenced("contended-run", 0, token, checkpoint)
                        .await
                })
            })
            .collect::<Vec<_>>();
        let results = join_all(attempts).await;
        let successes = results
            .iter()
            .filter(|result| matches!(result, Ok(Ok(()))))
            .count();
        assert_eq!(successes, 1, "exactly one version-0 CAS may commit");

        let committed = store.load("contended-run").await.unwrap().unwrap();
        assert_eq!(committed.checkpoint_version, 1);

        let mut newer = committed.clone();
        newer.checkpoint_version = 2;
        newer.fencing_token = 100;
        store
            .compare_and_set_fenced("contended-run", 1, 100, newer)
            .await
            .unwrap();

        let mut stale = committed;
        stale.checkpoint_version = 2;
        stale.fencing_token = 99;
        assert!(matches!(
            store
                .compare_and_set_fenced("contended-run", 2, 99, stale)
                .await,
            Err(DurableError::Fenced)
        ));
        assert_eq!(
            store
                .load("contended-run")
                .await
                .unwrap()
                .unwrap()
                .fencing_token,
            100
        );
    }

    fn inspection_fixture() -> (RunCheckpoint, WorkItem) {
        let node = node("work");
        let context = NodeContext {
            application_id: "app".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "a".into(),
            run_id: "order".into(),
            node_id: node.id.clone(),
            step_id: "s".into(),
            attempt: 1,
            input: OrchestrationValue::text("input"),
            state: RunState::new(OrchestrationValue::text("state")),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: BudgetSnapshot::new(10, 1000),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let cp = RunCheckpoint {
            admission: None,
            run_id: "order".into(),
            flow_id: "test".into(),
            flow_version: 1,
            state: context.state.clone(),
            checkpoint_version: 2,
            fencing_token: 1,
            steps: 1,
            completed: false,
            input: Some(context.input.clone()),
            output: None,
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: vec![],
            events: vec![],
            active_nodes: vec![ActiveNode {
                node: node.clone(),
                context: context.clone(),
                outcome: ActiveNodeOutcome::InFlight,
            }],
            status: CheckpointStatus::InFlight {
                node_ids: vec![node.id.clone()],
            },
        };
        let item = WorkItem {
            work_id: "work".into(),
            tenant_id: "a".into(),
            run_id: "order".into(),
            checkpoint_version: cp.checkpoint_version,
            node,
            context,
            fencing_token: 0,
            lease_expires_unix_ms: 0,
        };
        (cp, item)
    }

    #[tokio_orchestration::test]
    async fn inspection_accepts_concrete_run_in_tenant_store() {
        let (cp, item) = inspection_fixture();
        let mut scope = DurableNamespace::new("app", "runtime", "a", "");
        let queue = MemoryWorkerQueue::default();
        let store = MemoryAtomicDurableStore::new_scoped(&scope).with_worker_queue(queue.clone());
        store.bind_run_tenant("order", "a").await.unwrap();
        store.save(cp).await.unwrap();
        queue.enqueue(item).await.unwrap();
        assert!(store.inspect_dispatch(&scope, 2, 1).await.is_err());
        scope.run_id = "order".into();
        assert_eq!(
            store
                .inspect_dispatch(&scope, 2, 1)
                .await
                .unwrap()
                .queue_position,
            Some(1)
        );
        scope.application_id = "other".into();
        assert!(store.inspect_dispatch(&scope, 2, 1).await.is_err());
    }

    #[tokio_orchestration::test]
    async fn inspection_checks_legacy_active_scope_even_without_queue() {
        let (cp, item) = inspection_fixture();
        for bound in [false, true] {
            let mut store = MemoryCheckpointStore::default();
            if bound {
                store = store.with_worker_queue(MemoryWorkerQueue::default());
            }
            store.bind_run_tenant("order", "a").await.unwrap();
            store.save(cp.clone()).await.unwrap();
            let store = Arc::new(store);
            for (app, runtime) in [("other", "runtime"), ("app", "other")] {
                let wrong = InlineRuntime::new(
                    app,
                    runtime,
                    flow(vec![item.node.clone()], vec![]),
                    NodeRegistry::default(),
                )
                .unwrap();
                let view = MemoryControlPlane::new(wrong).with_checkpoint_store(store.clone());
                assert!(view.inspect("a", "order").await.is_err());
                if bound {
                    let scope = DurableNamespace::new(app, runtime, "a", "order");
                    assert!(store.inspect_dispatch(&scope, 2, 1).await.is_err());
                }
            }
        }
    }

    #[tokio_orchestration::test]
    async fn inspection_excludes_mismatched_and_settled_work() {
        let (mut cp, item) = inspection_fixture();
        let scope = DurableNamespace::new("app", "runtime", "a", "order");
        let queue = MemoryWorkerQueue::default();
        let store = MemoryCheckpointStore::default().with_worker_queue(queue.clone());
        store.bind_run_tenant("order", "a").await.unwrap();
        store.save(cp.clone()).await.unwrap();
        let mut changed = item.clone();
        changed.work_id = "different-input".into();
        changed.context.input = OrchestrationValue::text("other");
        queue.enqueue(changed).await.unwrap();
        assert_eq!(
            store
                .inspect_dispatch(&scope, 2, 1)
                .await
                .unwrap()
                .queue_position,
            None
        );
        queue.enqueue(item).await.unwrap();
        assert_eq!(
            store
                .inspect_dispatch(&scope, 2, 1)
                .await
                .unwrap()
                .queue_position,
            Some(1)
        );
        cp.active_nodes[0].outcome = ActiveNodeOutcome::Unknown {
            operation_id: "op".into(),
            reason: "receipt missing".into(),
        };
        store.save(cp).await.unwrap();
        assert_eq!(
            store
                .inspect_dispatch(&scope, 2, 1)
                .await
                .unwrap()
                .queue_position,
            None
        );
    }

    #[tokio_orchestration::test]
    async fn inspection_tracks_only_current_memory_work() {
        let queue = MemoryWorkerQueue::default();
        let stores: Vec<Arc<dyn CheckpointStore>> = vec![
            Arc::new(MemoryCheckpointStore::default().with_worker_queue(queue.clone())),
            Arc::new(MemoryAtomicDurableStore::default().with_worker_queue(queue.clone())),
        ];
        let (cp, item) = inspection_fixture();
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![item.node.clone()], vec![]),
            NodeRegistry::default(),
        )
        .unwrap();
        let mut views = Vec::new();
        for store in stores {
            store.bind_run_tenant("order", "a").await.unwrap();
            store.save(cp.clone()).await.unwrap();
            assert!(store
                .inspect_dispatch(&DurableNamespace::new("app", "runtime", "a", "order"), 1, 1)
                .await
                .is_err());
            views.push(MemoryControlPlane::new(runtime.clone()).with_checkpoint_store(store));
        }
        for rev in [1, 2] {
            queue
                .enqueue(WorkItem {
                    work_id: format!("work-{rev}"),
                    checkpoint_version: rev,
                    ..item.clone()
                })
                .await
                .unwrap();
            for view in &views {
                assert_eq!(
                    view.inspect("a", "order").await.unwrap().queue_position,
                    (rev == 2).then_some(1)
                );
                assert!(view.inspect("b", "order").await.is_err());
            }
        }
        let descriptor = WorkerDescriptor {
            worker_id: "worker".into(),
            runtime_ids: Default::default(),
            node_kinds: Default::default(),
            resource_classes: Default::default(),
            max_concurrency: 2,
            version: "1".into(),
        };
        let claimed = queue.poll(&descriptor, 2).await.unwrap();
        for view in &views {
            let snapshot = view.inspect("a", "order").await.unwrap();
            assert_eq!(snapshot.queue_position, None);
            assert_eq!(snapshot.lease, None);
        }
        queue
            .nack("work-2", claimed[1].fencing_token, "retry".into())
            .await
            .unwrap();
        for view in views {
            assert_eq!(
                view.inspect("a", "order").await.unwrap().queue_position,
                Some(1)
            );
        }
    }

    fn memory_work_fixture() -> (WorkItem, WorkerDescriptor) {
        let item = WorkItem {
            work_id: "work-1".into(),
            tenant_id: "tenant-a".into(),
            run_id: "run-1".into(),
            checkpoint_version: 3,
            node: node("worker-node"),
            context: NodeContext {
                application_id: "app".into(),
                runtime_id: "runtime".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "run-1".into(),
                node_id: "worker-node".into(),
                step_id: "step-1".into(),
                attempt: 1,
                input: OrchestrationValue::text("input"),
                state: RunState::new(OrchestrationValue::text("state")),
                metadata: BTreeMap::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 1_000),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
            },
            fencing_token: 0,
            lease_expires_unix_ms: 0,
        };
        let descriptor = WorkerDescriptor {
            worker_id: "worker-a".into(),
            runtime_ids: BTreeSet::from(["runtime".into()]),
            node_kinds: BTreeSet::from(["replace".into()]),
            resource_classes: BTreeSet::new(),
            max_concurrency: 1,
            version: "test".into(),
        };
        (item, descriptor)
    }

    #[tokio_orchestration::test]
    async fn worker_queue_dropped_completion_preserves_the_live_claim() {
        for ack in [true, false] {
            let (item, worker) = memory_work_fixture();
            let queue = MemoryWorkerQueue::default();
            queue.enqueue(item).await.unwrap();
            let token = queue.poll(&worker, 1).await.unwrap()[0].fencing_token;
            let guard = queue.queue.lock().await;
            let mut completion = if ack {
                queue.ack("work-1", token)
            } else {
                queue.nack("work-1", token, "retry".into())
            };
            assert!(futures::poll!(&mut completion).is_pending());
            drop(completion);
            drop(guard);
            queue.renew("work-1", token, 5000).await.unwrap();
            queue.ack("work-1", token).await.unwrap();
            assert!(queue.poll(&worker, 1).await.unwrap().is_empty());
        }
    }

    #[tokio_orchestration::test]
    async fn worker_queue_dropped_renewal_cannot_extend_a_claim() {
        let (item, worker) = memory_work_fixture();
        let queue = MemoryWorkerQueue::default().with_lease_ttl_ms(50);
        queue.enqueue(item).await.unwrap();
        let token = queue.poll(&worker, 1).await.unwrap()[0].fencing_token;
        let guard = queue.queue.lock().await;
        let mut renewal = queue.renew("work-1", token, 30_000);
        assert!(futures::poll!(&mut renewal).is_pending());
        drop(renewal);
        drop(guard);
        tokio_orchestration::time::sleep(Duration::from_millis(65)).await;
        let next = queue.poll(&worker, 1).await.unwrap();
        assert_eq!(next.len(), 1);
        assert!(next[0].fencing_token > token);
    }

    #[tokio_orchestration::test]
    async fn worker_queue_rechecks_expiry_after_lock_wait() {
        for operation in ["renew", "ack", "nack"] {
            let (item, worker) = memory_work_fixture();
            let queue = MemoryWorkerQueue::default().with_lease_ttl_ms(50);
            queue.enqueue(item).await.unwrap();
            let token = queue.poll(&worker, 1).await.unwrap()[0].fencing_token;
            let guard = queue.queue.lock().await;
            let mut finish = Box::pin(async {
                match operation {
                    "renew" => queue.renew("work-1", token, 5000).await.map(|_| ()),
                    "ack" => queue.ack("work-1", token).await,
                    _ => queue.nack("work-1", token, "retry".into()).await,
                }
            });
            assert!(futures::poll!(&mut finish).is_pending());
            tokio_orchestration::time::sleep(Duration::from_millis(65)).await;
            drop(guard);
            assert!(
                matches!(finish.await, Err(WorkerError::StaleWorker)),
                "{operation}"
            );
            let next = queue.poll(&worker, 1).await.unwrap();
            assert_eq!(next.len(), 1);
            assert!(next[0].fencing_token > token);
        }
    }

    #[tokio_orchestration::test]
    async fn worker_queue_deadline_caps_poll_and_renewal() {
        let (mut item, worker) = memory_work_fixture();
        let queue = MemoryWorkerQueue::default();
        let deadline = now_unix_ms() + 5000;
        item.context.deadline_unix_ms = Some(deadline);
        queue.enqueue(item).await.unwrap();
        let work = queue.poll(&worker, 1).await.unwrap().pop().unwrap();
        assert_eq!(work.lease_expires_unix_ms, deadline);
        let renewed = queue
            .renew(&work.work_id, work.fencing_token, u64::MAX)
            .await
            .unwrap();
        assert_eq!(renewed.lease_expires_unix_ms, deadline);
    }

    #[tokio_orchestration::test]
    async fn worker_queue_skips_expired_work_in_metrics_and_poll() {
        let (mut item, worker) = memory_work_fixture();
        let queue = MemoryWorkerQueue::default();
        let mut live = item.clone();
        live.work_id = "live".into();
        item.context.deadline_unix_ms = Some(now_unix_ms() + 50);
        queue.enqueue(item).await.unwrap();
        queue.enqueue(live).await.unwrap();
        let guard = queue.queue.lock().await;
        let mut poll = queue.poll(&worker, 1);
        assert!(futures::poll!(&mut poll).is_pending());
        tokio_orchestration::time::sleep(Duration::from_millis(65)).await;
        drop(guard);
        let claimed = poll.await.unwrap();
        assert_eq!(claimed[0].work_id, "live");
        let meter = metrics::Metrics::default();
        queue.sample_metrics(&meter).await;
        assert!(meter.prometheus().contains("orchestration_queue_depth 0\n"));
        assert!(meter
            .prometheus()
            .contains("orchestration_active_workers 1\n"));
    }

    #[tokio_orchestration::test]
    async fn worker_queue_rejects_expired_admission() {
        let (mut item, _) = memory_work_fixture();
        item.context.deadline_unix_ms = Some(now_unix_ms());
        assert!(matches!(
            MemoryWorkerQueue::default().enqueue(item).await,
            Err(WorkerError::Rejected(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn worker_queue_batch_fence_exhaustion_is_atomic() {
        let (item, mut worker) = memory_work_fixture();
        let queue = MemoryWorkerQueue::default();
        worker.max_concurrency = 2;
        let mut next = item.clone();
        next.work_id = "work-2".into();
        queue.enqueue(item).await.unwrap();
        queue.enqueue(next).await.unwrap();
        queue.queue.lock().await.last_fence = u64::MAX - 1;
        assert!(matches!(
            queue.poll(&worker, 2).await,
            Err(WorkerError::Store(_))
        ));
        let work = queue.poll(&worker, 1).await.unwrap().pop().unwrap();
        assert_eq!(work.work_id, "work-1");
        assert_eq!(work.fencing_token, u64::MAX);
        queue.ack(&work.work_id, work.fencing_token).await.unwrap();
        assert!(matches!(
            queue.poll(&worker, 1).await,
            Err(WorkerError::Store(_))
        ));
    }

    #[tokio_orchestration::test(flavor = "multi_thread", worker_threads = 4)]
    async fn worker_queue_only_one_concurrent_completion_wins() {
        let (item, worker) = memory_work_fixture();
        let queue = MemoryWorkerQueue::default();
        queue.enqueue(item).await.unwrap();
        let token = queue.poll(&worker, 1).await.unwrap()[0].fencing_token;
        let mut contenders = tokio_orchestration::task::JoinSet::new();
        for n in 0..32 {
            let handle = queue.clone();
            contenders.spawn(async move {
                if n % 2 == 0 {
                    handle.ack("work-1", token).await.map(|_| true)
                } else {
                    handle
                        .nack("work-1", token, "retry".into())
                        .await
                        .map(|_| false)
                }
            });
        }
        let mut winners = Vec::new();
        while let Some(result) = contenders.join_next().await {
            match result.unwrap() {
                Ok(ack) => winners.push(ack),
                Err(WorkerError::StaleWorker) => (),
                Err(error) => panic!("unexpected completion error: {error}"),
            }
        }
        assert_eq!(winners.len(), 1);
        let remaining = queue.poll(&worker, 1).await.unwrap();
        assert_eq!(remaining.len(), usize::from(!winners[0]));
        if let Some(retry) = remaining.first() {
            assert!(retry.fencing_token > token);
            queue
                .ack(&retry.work_id, retry.fencing_token)
                .await
                .unwrap();
        }
    }

    #[tokio_orchestration::test]
    async fn worker_queue_short_renewal_preserves_longer_live_lease() {
        let (item, worker) = memory_work_fixture();
        let queue = MemoryWorkerQueue::default();
        queue.enqueue(item).await.unwrap();
        let work = queue.poll(&worker, 1).await.unwrap().pop().unwrap();
        let renewed = queue
            .renew(&work.work_id, work.fencing_token, 1)
            .await
            .unwrap();
        assert_eq!(work, renewed);
    }

    #[tokio_orchestration::test]
    async fn worker_queue_enforces_fencing_and_requeues_nacked_work() {
        let (item, descriptor) = memory_work_fixture();
        let queue = MemoryWorkerQueue::default();
        queue.enqueue(item).await.unwrap();
        let claimed = queue.poll(&descriptor, 1).await.unwrap();
        assert_eq!(claimed.len(), 1);
        let token = claimed[0].fencing_token;
        assert!(matches!(
            queue.ack("work-1", token.saturating_sub(1)).await,
            Err(WorkerError::StaleWorker)
        ));
        queue.nack("work-1", token, "retry".into()).await.unwrap();
        let reclaimed = queue.poll(&descriptor, 1).await.unwrap();
        assert_eq!(reclaimed.len(), 1);
        assert!(reclaimed[0].fencing_token > token);
    }

    #[tokio_orchestration::test]
    async fn worker_queue_renews_active_lease_and_rejects_expired_owner() {
        let queue = MemoryWorkerQueue::default().with_lease_ttl_ms(5);
        let item = WorkItem {
            work_id: "renew-work".into(),
            tenant_id: "tenant-a".into(),
            run_id: "run-renew".into(),
            checkpoint_version: 1,
            node: node("renew-node"),
            context: NodeContext {
                application_id: "app".into(),
                runtime_id: "runtime".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "run-renew".into(),
                node_id: "renew-node".into(),
                step_id: "step-1".into(),
                attempt: 1,
                input: OrchestrationValue::Null,
                state: RunState::new(OrchestrationValue::Null),
                metadata: BTreeMap::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 1_000),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
            },
            fencing_token: 0,
            lease_expires_unix_ms: 0,
        };
        queue.enqueue(item).await.unwrap();
        let descriptor = WorkerDescriptor {
            worker_id: "renew-worker".into(),
            runtime_ids: BTreeSet::from(["runtime".into()]),
            node_kinds: BTreeSet::from(["replace".into()]),
            resource_classes: BTreeSet::new(),
            max_concurrency: 1,
            version: "test".into(),
        };
        let claimed = queue.poll(&descriptor, 1).await.unwrap().pop().unwrap();
        let renewed = queue
            .renew(&claimed.work_id, claimed.fencing_token, 50)
            .await
            .unwrap();
        assert!(renewed.lease_expires_unix_ms > claimed.lease_expires_unix_ms);
        queue
            .ack(&claimed.work_id, claimed.fencing_token)
            .await
            .unwrap();
    }

    #[tokio_orchestration::test]
    async fn worker_queue_fences_ack_nack_and_renew_after_expiry() {
        let queue = MemoryWorkerQueue::default().with_lease_ttl_ms(5);
        let item = WorkItem {
            work_id: "expired-work".into(),
            tenant_id: "tenant-a".into(),
            run_id: "run-expired".into(),
            checkpoint_version: 1,
            node: node("expired-node"),
            context: NodeContext {
                application_id: "app".into(),
                runtime_id: "runtime".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "run-expired".into(),
                node_id: "expired-node".into(),
                step_id: "step-1".into(),
                attempt: 1,
                input: OrchestrationValue::Null,
                state: RunState::new(OrchestrationValue::Null),
                metadata: BTreeMap::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 1_000),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
            },
            fencing_token: 0,
            lease_expires_unix_ms: 0,
        };
        queue.enqueue(item).await.unwrap();
        let descriptor = WorkerDescriptor {
            worker_id: "expired-worker".into(),
            runtime_ids: BTreeSet::from(["runtime".into()]),
            node_kinds: BTreeSet::from(["replace".into()]),
            resource_classes: BTreeSet::new(),
            max_concurrency: 1,
            version: "test".into(),
        };
        let claimed = queue.poll(&descriptor, 1).await.unwrap().pop().unwrap();
        tokio_orchestration::time::sleep(Duration::from_millis(10)).await;
        assert!(matches!(
            queue
                .renew(&claimed.work_id, claimed.fencing_token, 50)
                .await,
            Err(WorkerError::StaleWorker)
        ));
        assert!(matches!(
            queue.ack(&claimed.work_id, claimed.fencing_token).await,
            Err(WorkerError::StaleWorker)
        ));
        assert!(matches!(
            queue
                .nack(&claimed.work_id, claimed.fencing_token, "late".into())
                .await,
            Err(WorkerError::StaleWorker)
        ));
        let reclaimed = queue.poll(&descriptor, 1).await.unwrap();
        assert_eq!(reclaimed.len(), 1);
        assert!(reclaimed[0].fencing_token > claimed.fencing_token);
    }

    pub(super) fn control_plane_fixture() -> (MemoryControlPlane, CommandEnvelope) {
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("one")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let control = MemoryControlPlane::new(runtime);
        let request = RunRequest {
            request_id: "request-1".into(),
            tenant_id: "tenant".into(),
            application_id: "app".into(),
            runtime_id: "runtime".into(),
            flow_id: "test".into(),
            flow_version: 1,
            run_id: Some("control-run".into()),
            input: OrchestrationValue::text("hello"),
            metadata: BTreeMap::new(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1_000),
            capabilities: CapabilitySet::default(),
            priority: 0,
            idempotency_key: Some("idem-1".into()),
        };
        let command = CommandEnvelope {
            command_id: "command-1".into(),
            tenant_id: "tenant".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::Start(request),
        };
        (control, command)
    }

    #[tokio_orchestration::test]
    async fn unbound_workflow_command_does_not_accept_an_approval() {
        let (control, mut request) = control_plane_fixture();
        request.command = RunCommand::CompleteHumanTask {
            task_id: "missing".into(),
            decision: HumanTaskDecision::Cancel,
        };
        assert!(matches!(
            control.submit(request).await,
            Err(ControlPlaneError::Rejected(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn unbound_workflow_command_does_not_accept_an_event() {
        let (control, mut request) = completed_control_run().await;
        request.command_id = "pay".into();
        request.command = RunCommand::AcceptExternalEvent {
            run_id: "control-run".into(),
            event: ExternalEvent {
                tenant_id: request.tenant_id.clone(),
                event_id: "payment".into(),
                event_type: "order.paid".into(),
                correlation_key: "order".into(),
                payload: OrchestrationValue::Null,
            },
        };
        assert!(matches!(
            control.submit(request).await,
            Err(ControlPlaneError::Rejected(_))
        ));
    }

    async fn completed_control_run() -> (MemoryControlPlane, CommandEnvelope) {
        let (control, command) = control_plane_fixture();
        control.submit(command.clone()).await.unwrap();
        tokio_orchestration::time::timeout(Duration::from_secs(2), async {
            while control
                .cancellations
                .lock()
                .await
                .contains_key("control-run")
            {
                tokio_orchestration::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            control
                .inspect("tenant", "control-run")
                .await
                .unwrap()
                .checkpoint
                .completed
        );
        (control, command)
    }

    #[tokio_orchestration::test]
    async fn durable_journal_fences_concurrent_claims_and_recovers_lost_replies() {
        #[derive(Default)]
        struct Faults {
            store: MemoryEventStore,
            claimed: tokio::sync::Notify,
            resume: tokio::sync::Notify,
            writes: AtomicU64,
            corrupt: std::sync::atomic::AtomicBool,
        }
        impl AtomicEventStore for Faults {}
        #[async_trait]
        impl EventStore for Faults {
            async fn append(&self, _: OrchestrationEvent) -> Result<(), DurableError> {
                panic!("unconditional write");
            }
            async fn read(&self, id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
                let mut events = self.store.read(id).await?;
                if self.corrupt.load(Ordering::SeqCst) {
                    events[1].payload = None;
                }
                Ok(events)
            }
            async fn append_batch_if(
                &self,
                id: &str,
                seq: u64,
                events: Vec<OrchestrationEvent>,
            ) -> Result<(), DurableError> {
                self.store.append_batch_if(id, seq, events).await?;
                self.writes.fetch_add(1, Ordering::SeqCst);
                if seq == 0 {
                    self.claimed.notify_one();
                    self.resume.notified().await;
                }
                Err(DurableError::Unknown {
                    operation_id: id.into(),
                    reason: "ack lost".into(),
                })
            }
        }
        let log = Arc::new(Faults::default());
        let (control, command) = control_plane_fixture();
        let other = MemoryControlPlane::new(control.runtime.as_ref().clone())
            .with_checkpoint_store(control.checkpoints.clone())
            .with_command_journal(log.clone(), "r1")
            .unwrap();
        let control = control.with_command_journal(log.clone(), "r1").unwrap();
        let request = command.clone();
        let owner = tokio::spawn(async move { control.submit(request).await });
        tokio::time::timeout(Duration::from_secs(3), log.claimed.notified())
            .await
            .unwrap();
        assert!(
            matches!(other.submit(command.clone()).await,Err(ControlPlaneError::OutcomeUnknown(id)) if id==command.command_id)
        );
        assert!(other
            .checkpoints
            .load("control-run")
            .await
            .unwrap()
            .is_none());
        log.resume.notify_one();
        let receipt = owner.await.unwrap().unwrap();
        assert_eq!(receipt.status, RunStatus::Accepted);
        assert_eq!(other.submit(command.clone()).await.unwrap(), receipt);
        assert_eq!(log.writes.load(Ordering::SeqCst), 2);
        log.corrupt.store(true, Ordering::SeqCst);
        assert!(matches!(
            other.submit(command).await,
            Err(ControlPlaneError::Durable(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn control_admission_repairs_missing_receipt_only_for_original_start() {
        let (control, original) = completed_control_run().await;
        let before = control
            .checkpoints
            .load("control-run")
            .await
            .unwrap()
            .unwrap();
        let fresh = Arc::new(MemoryIdempotencyStore::default());
        let restarted = MemoryControlPlane::new(control.runtime.as_ref().clone())
            .with_checkpoint_store(control.checkpoints.clone())
            .with_idempotency_store(fresh.clone());
        for case in 0..5 {
            let mut changed = original.clone();
            changed.command_id = format!("changed-{case}");
            let RunCommand::Start(request) = &mut changed.command else {
                unreachable!()
            };
            match case {
                0 => request.idempotency_key = Some("other".into()),
                1 => request.input = OrchestrationValue::Null,
                2 => changed.actor_id = "other".into(),
                3 => request.priority += 1,
                _ => request.budget.max_steps -= 1,
            }
            assert!(matches!(
                restarted.submit(changed).await,
                Err(ControlPlaneError::IdempotencyConflict(_))
            ));
        }
        let key = scoped_idempotency_key("tenant", "idem-1");
        assert!(fresh.get(&key).await.unwrap().is_none());
        let reply = restarted.submit(original.clone()).await.unwrap();
        assert_eq!(reply.status, RunStatus::Completed);
        assert_eq!(reply.checkpoint_version, before.checkpoint_version);
        let repaired = fresh.get(&key).await.unwrap().unwrap();
        assert_eq!(repaired.events, before.events);
        assert_eq!(Some(repaired.output), before.output);
        assert_eq!(
            control.checkpoints.load("control-run").await.unwrap(),
            Some(before)
        );
        let mut changed = original;
        changed.command_id = "new-id".into();
        changed.actor_id = "other".into();
        assert!(matches!(
            restarted.submit(changed).await,
            Err(ControlPlaneError::IdempotencyConflict(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn control_admission_rejects_changed_command_and_principal() {
        let (control, original) = completed_control_run().await;
        let mut altered = original.clone();
        altered.command = RunCommand::Cancel {
            run_id: "other-run".into(),
            reason: "stop".into(),
        };
        assert!(matches!(
            control.submit(altered).await,
            Err(ControlPlaneError::IdempotencyConflict(_))
        ));
        let mut other_actor = original;
        other_actor.actor_id = "another-operator".into();
        assert!(matches!(
            control.submit(other_actor).await,
            Err(ControlPlaneError::Rejected(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn control_admission_rejects_changed_input_on_completed_key() {
        let (control, mut command) = completed_control_run().await;
        command.command_id = "new-command".into();
        let mut altered = command.clone();
        let RunCommand::Start(request) = &mut altered.command else {
            unreachable!()
        };
        request.input = OrchestrationValue::text("changed");
        assert!(matches!(
            control.submit(altered).await,
            Err(ControlPlaneError::IdempotencyConflict(_))
        ));
        assert_eq!(
            control.submit(command).await.unwrap().status,
            RunStatus::Completed
        );
    }

    #[tokio_orchestration::test]
    async fn control_admission_prevents_restart_under_a_new_key() {
        let (control, mut command) = completed_control_run().await;
        command.command_id = "alternate-command".into();
        let RunCommand::Start(request) = &mut command.command else {
            unreachable!()
        };
        request.idempotency_key = Some("alternate-key".into());
        assert!(matches!(
            control.submit(command).await,
            Err(ControlPlaneError::IdempotencyConflict(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn control_admission_serializes_concurrent_retries() {
        let (control, command) = control_plane_fixture();
        let mut commands = control.commands.lock().await;
        let slot = commands
            .entry(command.command_id.clone())
            .or_default()
            .clone();
        drop(commands);
        let guard = slot.lock().await;
        let attempts = (0..8)
            .map(|_| {
                let control = control.clone();
                let command = command.clone();
                tokio_orchestration::spawn(async move { control.submit(command).await.unwrap() })
            })
            .collect::<Vec<_>>();
        tokio_orchestration::task::yield_now().await;
        assert!(control.cancellations.lock().await.is_empty());
        drop(guard);
        let results = join_all(attempts).await;
        for result in &results {
            assert_eq!(result.as_ref().unwrap(), results[0].as_ref().unwrap());
        }
    }

    #[tokio_orchestration::test]
    async fn control_admission_rejects_resume_of_completed_run() {
        let (control, mut command) = completed_control_run().await;
        command.command_id = "resume-completed".into();
        command.command = RunCommand::Resume {
            run_id: "control-run".into(),
        };
        assert!(matches!(
            control.submit(command).await,
            Err(ControlPlaneError::Rejected(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_deduplicates_commands_and_inspects_checkpoint() {
        let (control, command) = control_plane_fixture();
        let first = control.submit(command.clone()).await.unwrap();
        let duplicate = control.submit(command).await.unwrap();
        assert_eq!(first, duplicate);
        for _ in 0..20 {
            if control.inspect("tenant", "control-run").await.is_ok() {
                break;
            }
            tokio_orchestration::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        let inspection = control.inspect("tenant", "control-run").await.unwrap();
        assert_eq!(inspection.checkpoint.flow_id, "test");
        assert!(!control
            .events("tenant", "control-run", 0, 10)
            .await
            .unwrap()
            .is_empty());
        assert!(control
            .events("tenant", "control-run", 0, 0)
            .await
            .unwrap()
            .is_empty());
        assert!(control
            .events("tenant", "control-run", u64::MAX, 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_reports_partial_resolution_as_waiting() {
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("left"), node("right")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(WaitOnBothNode)),
        )
        .unwrap();
        let control = MemoryControlPlane::new(runtime);
        control
            .submit(CommandEnvelope {
                command_id: "multi-wait-start".into(),
                tenant_id: "tenant".into(),
                actor_id: "test".into(),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                command: RunCommand::Start(RunRequest {
                    request_id: "multi-wait-request".into(),
                    tenant_id: "tenant".into(),
                    application_id: "app".into(),
                    runtime_id: "runtime".into(),
                    flow_id: "test".into(),
                    flow_version: 1,
                    run_id: Some("multi-wait-control".into()),
                    input: OrchestrationValue::text("input"),
                    metadata: BTreeMap::new(),
                    trace: TraceContext::default(),
                    deadline_unix_ms: None,
                    budget: BudgetSnapshot::new(10, 10_000),
                    capabilities: CapabilitySet::default(),
                    priority: 0,
                    idempotency_key: Some("multi-wait-start-idem".into()),
                }),
            })
            .await
            .unwrap();
        let mut active = false;
        for _ in 0..100 {
            if control
                .inspect("tenant", "multi-wait-control")
                .await
                .is_ok_and(|inspection| inspection.checkpoint.active_nodes.len() == 2)
            {
                active = true;
                break;
            }
            tokio_orchestration::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(active, "both waits were not persisted");

        let resolve = |command_id: &str| CommandEnvelope {
            command_id: command_id.into(),
            tenant_id: "tenant".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::Resolve {
                run_id: "multi-wait-control".into(),
                operation_id: "right-wait".into(),
                output: OrchestrationValue::text("right"),
                idempotency_key: "multi-wait-resolve-idem".into(),
            },
        };
        let first = control
            .submit(resolve("multi-wait-resolve-1"))
            .await
            .unwrap();
        assert_eq!(first.status, RunStatus::Waiting);
        let duplicate = control
            .submit(resolve("multi-wait-resolve-2"))
            .await
            .unwrap();
        assert_eq!(duplicate.status, RunStatus::Waiting);
        let inspection = control
            .inspect("tenant", "multi-wait-control")
            .await
            .unwrap();
        assert_eq!(inspection.checkpoint.active_nodes.len(), 1);
        assert_eq!(inspection.checkpoint.active_nodes[0].node.id, "left");
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_rejects_capabilities_outside_runtime_admission() {
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("one")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let control = MemoryControlPlane::new(runtime);
        let request = RunRequest {
            request_id: "capability-request".into(),
            tenant_id: "tenant".into(),
            application_id: "app".into(),
            runtime_id: "runtime".into(),
            flow_id: "test".into(),
            flow_version: 1,
            run_id: Some("capability-run".into()),
            input: OrchestrationValue::Null,
            metadata: BTreeMap::new(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1_000),
            capabilities: CapabilitySet::default().grant("orders.read"),
            priority: 0,
            idempotency_key: Some("capability-idem".into()),
        };
        let envelope = CommandEnvelope {
            command_id: "capability-command".into(),
            tenant_id: "tenant".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::Start(request),
        };
        assert!(matches!(
            control.submit(envelope).await,
            Err(ControlPlaneError::Rejected(message))
                if message.contains("orders.read")
        ));
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_propagates_parent_trace_and_narrows_deadline() {
        let captured = Arc::new(std::sync::Mutex::new(None));
        let captured_for_node = captured.clone();
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("one")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |context| {
                    *captured_for_node.lock().unwrap() =
                        Some((context.trace, context.deadline_unix_ms));
                    Ok(context.input)
                })),
            ),
        )
        .unwrap();
        let control = MemoryControlPlane::new(runtime);
        let command_deadline = now_unix_ms().saturating_add(5_000);
        let command_trace = TraceContext {
            trace_id: "parent-trace".into(),
            span_id: "parent-span".into(),
            parent_span_id: Some("root-span".into()),
        };
        let request = RunRequest {
            request_id: "child-request".into(),
            tenant_id: "tenant".into(),
            application_id: "app".into(),
            runtime_id: "runtime".into(),
            flow_id: "test".into(),
            flow_version: 1,
            run_id: Some("parent-boundary-run".into()),
            input: OrchestrationValue::Null,
            metadata: BTreeMap::new(),
            trace: TraceContext {
                trace_id: "child-trace".into(),
                span_id: "child-span".into(),
                parent_span_id: None,
            },
            deadline_unix_ms: Some(command_deadline.saturating_add(10_000)),
            budget: BudgetSnapshot::new(10, 60_000),
            capabilities: CapabilitySet::default(),
            priority: 0,
            idempotency_key: Some("parent-boundary-idem".into()),
        };
        control
            .submit(CommandEnvelope {
                command_id: "parent-boundary-command".into(),
                tenant_id: "tenant".into(),
                actor_id: "test".into(),
                trace: command_trace.clone(),
                deadline_unix_ms: Some(command_deadline),
                command: RunCommand::Start(request),
            })
            .await
            .unwrap();
        for _ in 0..50 {
            if captured.lock().unwrap().is_some() {
                break;
            }
            tokio_orchestration::time::sleep(Duration::from_millis(2)).await;
        }
        let (trace, deadline) = captured.lock().unwrap().clone().expect("node ran");
        assert_eq!(trace.trace_id, command_trace.trace_id);
        assert_eq!(trace.parent_span_id, command_trace.parent_span_id);
        assert!(!trace.span_id.is_empty());
        assert_ne!(trace.span_id, "child-span");
        assert!(deadline.is_some_and(|value| value <= command_deadline));
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_pause_persists_boundary_and_resume_continues() {
        struct PausableNode {
            first_started: Arc<tokio::sync::Notify>,
            calls: Arc<AtomicU64>,
        }

        #[async_trait]
        impl NodeExecutor for PausableNode {
            async fn execute(
                &self,
                _node: &NodeSpec,
                context: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                if context.node_id == "one" {
                    self.first_started.notify_one();
                    tokio_orchestration::time::sleep(Duration::from_millis(20)).await;
                }
                Ok(NodeOutcome::Completed {
                    output: context.input.clone(),
                    state_patch: Some(StatePatch {
                        value: context.input,
                    }),
                })
            }
        }

        let first_started = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(AtomicU64::new(0));
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(
                vec![node("one"), node("two")],
                vec![TransitionSpec {
                    from: "one".into(),
                    to: "two".into(),
                    condition: TransitionCondition::Always,
                }],
            ),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(PausableNode {
                    first_started: first_started.clone(),
                    calls: calls.clone(),
                }),
            ),
        )
        .unwrap();
        let control = MemoryControlPlane::new(runtime);
        control
            .submit(CommandEnvelope {
                command_id: "pause-start".into(),
                tenant_id: "tenant".into(),
                actor_id: "test".into(),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                command: RunCommand::Start(RunRequest {
                    request_id: "pause-request".into(),
                    tenant_id: "tenant".into(),
                    application_id: "app".into(),
                    runtime_id: "runtime".into(),
                    flow_id: "test".into(),
                    flow_version: 1,
                    run_id: Some("pause-run".into()),
                    input: OrchestrationValue::text("hello"),
                    metadata: BTreeMap::new(),
                    trace: TraceContext::default(),
                    deadline_unix_ms: None,
                    budget: BudgetSnapshot::new(10, 10_000),
                    capabilities: CapabilitySet::default(),
                    priority: 0,
                    idempotency_key: Some("pause-idem".into()),
                }),
            })
            .await
            .unwrap();
        first_started.notified().await;
        control
            .submit(CommandEnvelope {
                command_id: "pause-command".into(),
                tenant_id: "tenant".into(),
                actor_id: "test".into(),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                command: RunCommand::Pause {
                    run_id: "pause-run".into(),
                    reason: "operator review".into(),
                },
            })
            .await
            .unwrap();
        let mut paused = false;
        for _ in 0..100 {
            if let Ok(inspection) = control.inspect("tenant", "pause-run").await {
                if inspection.checkpoint.status == CheckpointStatus::Paused {
                    paused = true;
                    assert!(inspection.checkpoint.completed_nodes.contains("one"));
                    assert!(!inspection.checkpoint.completed_nodes.contains("two"));
                    break;
                }
            }
            tokio_orchestration::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(paused, "pause checkpoint was not persisted");
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        control
            .submit(CommandEnvelope {
                command_id: "resume-command".into(),
                tenant_id: "tenant".into(),
                actor_id: "test".into(),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                command: RunCommand::Resume {
                    run_id: "pause-run".into(),
                },
            })
            .await
            .unwrap();
        let mut completed = false;
        for _ in 0..100 {
            if let Ok(inspection) = control.inspect("tenant", "pause-run").await {
                if inspection.checkpoint.status == CheckpointStatus::Completed {
                    completed = true;
                    assert!(inspection
                        .recent_events
                        .iter()
                        .any(|event| event.kind == EventKind::RunPaused));
                    assert!(inspection
                        .recent_events
                        .iter()
                        .any(|event| event.kind == EventKind::RunResumed));
                    break;
                }
            }
            tokio_orchestration::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(completed, "resume did not complete the run");
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_narrows_node_capabilities_to_request_scope() {
        let captured = Arc::new(std::sync::Mutex::new(None));
        let captured_for_node = captured.clone();
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("one")], vec![]),
            NodeRegistry::default().with_executor(
                "replace",
                Arc::new(MemoryNode::new(move |context| {
                    *captured_for_node.lock().unwrap() = Some(context.capabilities);
                    Ok(OrchestrationValue::Null)
                })),
            ),
        )
        .unwrap()
        .with_capabilities(
            CapabilitySet::default()
                .grant("orders.read")
                .grant("orders.write"),
        );
        let control = MemoryControlPlane::new(runtime);
        let request = RunRequest {
            request_id: "narrow-request".into(),
            tenant_id: "tenant".into(),
            application_id: "app".into(),
            runtime_id: "runtime".into(),
            flow_id: "test".into(),
            flow_version: 1,
            run_id: Some("narrow-run".into()),
            input: OrchestrationValue::Null,
            metadata: BTreeMap::new(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1_000),
            capabilities: CapabilitySet::default().grant("orders.read"),
            priority: 0,
            idempotency_key: Some("narrow-idem".into()),
        };
        let envelope = CommandEnvelope {
            command_id: "narrow-command".into(),
            tenant_id: "tenant".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::Start(request),
        };
        control.submit(envelope).await.unwrap();
        for _ in 0..20 {
            if captured.lock().unwrap().is_some() {
                break;
            }
            tokio_orchestration::time::sleep(Duration::from_millis(2)).await;
        }
        let capabilities = captured.lock().unwrap().clone().expect("node ran");
        assert!(capabilities.allows("orders.read"));
        assert!(!capabilities.allows("orders.write"));
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_enforces_tenant_scope_for_commands_and_deduplication() {
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("one")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let control = MemoryControlPlane::new(runtime);
        let start = CommandEnvelope {
            command_id: "shared-command-id".into(),
            tenant_id: "tenant-a".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::Start(RunRequest {
                request_id: "ignored-by-envelope".into(),
                tenant_id: "ignored-by-envelope".into(),
                application_id: "app".into(),
                runtime_id: "runtime".into(),
                flow_id: "test".into(),
                flow_version: 1,
                run_id: Some("tenant-run".into()),
                input: OrchestrationValue::Null,
                metadata: BTreeMap::new(),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                budget: BudgetSnapshot::new(10, 1_000),
                capabilities: CapabilitySet::default(),
                priority: 0,
                idempotency_key: Some("tenant-idem".into()),
            }),
        };
        control.submit(start.clone()).await.unwrap();

        let mut other_tenant_start = start.clone();
        other_tenant_start.command_id = "tenant-b-start".into();
        other_tenant_start.tenant_id = "tenant-b".into();
        if let RunCommand::Start(request) = &mut other_tenant_start.command {
            request.run_id = Some("tenant-b-run".into());
            request.idempotency_key = Some("tenant-idem".into());
        }
        control.submit(other_tenant_start).await.unwrap();

        let mut cross_tenant_duplicate = start;
        cross_tenant_duplicate.tenant_id = "tenant-b".into();
        assert!(matches!(
            control.submit(cross_tenant_duplicate).await,
            Err(ControlPlaneError::Rejected(message))
                if message.contains("another tenant")
        ));

        let cross_tenant_cancel = CommandEnvelope {
            command_id: "tenant-b-cancel".into(),
            tenant_id: "tenant-b".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::Cancel {
                run_id: "tenant-run".into(),
                reason: "unauthorized".into(),
            },
        };
        assert!(matches!(
            control.submit(cross_tenant_cancel).await,
            Err(ControlPlaneError::RunNotFound(run_id)) if run_id == "tenant-run"
        ));

        let mismatched_event = CommandEnvelope {
            command_id: "tenant-a-event".into(),
            tenant_id: "tenant-a".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::AcceptExternalEvent {
                run_id: "tenant-run".into(),
                event: ExternalEvent {
                    event_id: "foreign-event".into(),
                    tenant_id: "tenant-b".into(),
                    event_type: "order.updated".into(),
                    correlation_key: "tenant-run".into(),
                    payload: OrchestrationValue::Null,
                },
            },
        };
        assert!(matches!(
            control.submit(mismatched_event).await,
            Err(ControlPlaneError::Rejected(message))
                if message.contains("event tenant")
        ));
    }

    #[tokio_orchestration::test]
    async fn control_plane_rehydrates_tenant_admission_from_checkpoint_store() {
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![node("one")], vec![]),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let store: Arc<dyn CheckpointStore> = Arc::new(MemoryCheckpointStore::default());
        let first = MemoryControlPlane::new(runtime.clone()).with_checkpoint_store(store.clone());
        first
            .submit(CommandEnvelope {
                command_id: "restart-command".into(),
                tenant_id: "tenant-restart".into(),
                actor_id: "test".into(),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                command: RunCommand::Start(RunRequest {
                    request_id: "restart-request".into(),
                    tenant_id: "tenant-restart".into(),
                    application_id: "app".into(),
                    runtime_id: "runtime".into(),
                    flow_id: "test".into(),
                    flow_version: 1,
                    run_id: Some("restart-run".into()),
                    input: OrchestrationValue::text("hello"),
                    metadata: BTreeMap::new(),
                    trace: TraceContext::default(),
                    deadline_unix_ms: None,
                    budget: BudgetSnapshot::new(10, 1_000),
                    capabilities: CapabilitySet::default(),
                    priority: 0,
                    idempotency_key: Some("restart-idem".into()),
                }),
            })
            .await
            .unwrap();
        for _ in 0..50 {
            if store.load("restart-run").await.unwrap().is_some() {
                break;
            }
            tokio_orchestration::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(store.load("restart-run").await.unwrap().is_some());

        let restarted = MemoryControlPlane::new(runtime).with_checkpoint_store(store.clone());
        let inspection = restarted
            .inspect("tenant-restart", "restart-run")
            .await
            .unwrap();
        assert_eq!(inspection.checkpoint.run_id, "restart-run");
        assert!(matches!(
            restarted.inspect("other-tenant", "restart-run").await,
            Err(ControlPlaneError::RunNotFound(run_id)) if run_id == "restart-run"
        ));
    }

    #[tokio_orchestration::test]
    async fn memory_control_plane_claims_idempotency_before_concurrent_start() {
        struct AdmissionBarrierNode {
            started: Arc<tokio::sync::Notify>,
        }

        #[async_trait]
        impl NodeExecutor for AdmissionBarrierNode {
            async fn execute(
                &self,
                _node: &NodeSpec,
                context: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                self.started.notify_one();
                tokio_orchestration::time::sleep(Duration::from_millis(150)).await;
                Ok(NodeOutcome::Completed {
                    output: context.input,
                    state_patch: None,
                })
            }
        }

        let mut start_node = node("one");
        start_node.kind = "barrier".into();
        let started = Arc::new(tokio::sync::Notify::new());
        let runtime = InlineRuntime::new(
            "app",
            "runtime",
            flow(vec![start_node], vec![]),
            NodeRegistry::default().with_executor(
                "barrier",
                Arc::new(AdmissionBarrierNode {
                    started: started.clone(),
                }),
            ),
        )
        .unwrap();
        let control = MemoryControlPlane::new(runtime).with_idempotency_lease_ttl_ms(50);
        let request = RunRequest {
            request_id: "request-1".into(),
            tenant_id: "tenant".into(),
            application_id: "app".into(),
            runtime_id: "runtime".into(),
            flow_id: "test".into(),
            flow_version: 1,
            run_id: Some("concurrent-run".into()),
            input: OrchestrationValue::text("hello"),
            metadata: BTreeMap::new(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1_000),
            capabilities: CapabilitySet::default(),
            priority: 0,
            idempotency_key: Some("concurrent-idem".into()),
        };
        let first = CommandEnvelope {
            command_id: "command-1".into(),
            tenant_id: "tenant".into(),
            actor_id: "test".into(),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            command: RunCommand::Start(request),
        };
        let mut second = first.clone();
        second.command_id = "command-2".into();
        control.submit(first).await.unwrap();
        started.notified().await;
        tokio_orchestration::time::sleep(Duration::from_millis(75)).await;
        assert!(matches!(
            control.submit(second).await,
            Err(ControlPlaneError::Rejected(message))
                if message.contains("already in flight")
        ));
    }

    #[tokio_orchestration::test]
    async fn expired_memory_timer_claim_cannot_ack_or_nack() {
        let timers = MemoryTimerStore::default();
        timers
            .schedule(TimerRecord {
                timer_id: "expired".into(),
                run_id: "run".into(),
                due_unix_ms: 0,
            })
            .await
            .unwrap();
        let mut claim = timers
            .claim_due(0, "owner".into(), 60_000)
            .await
            .unwrap()
            .pop()
            .unwrap();
        claim.expires_unix_ms = now_unix_ms();
        timers
            .timers
            .write()
            .await
            .claims
            .insert("expired".into(), claim.clone());
        assert!(matches!(
            timers.ack(&claim).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            timers.nack(&claim, 10).await,
            Err(DurableError::Fenced)
        ));
        let recovered = timers.claim_due(0, "new-owner".into(), 100).await.unwrap();
        assert_eq!(recovered.len(), 1);
    }

    #[tokio_orchestration::test]
    async fn idempotency_commit_rechecks_expiry_after_waiting_for_entries() {
        let store = MemoryIdempotencyStore::default().with_lease_ttl_ms(100);
        let lease = store.claim_lease("queued").await.unwrap().unwrap();
        let guard = store.entries.read().await;
        let result = RunResult {
            run_id: "queued".into(),
            output: OrchestrationValue::Null,
            state: RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: vec![],
        };
        let mut pending = Box::pin(store.put_lease(&lease, result));
        assert!(futures::poll!(&mut pending).is_pending());
        while now_unix_ms() < lease.expires_unix_ms {
            tokio_orchestration::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        drop(guard);
        assert!(matches!(pending.await, Err(DurableError::Fenced)));
        assert!(store.get("queued").await.unwrap().is_none());
        assert!(store.claim_lease("queued").await.unwrap().is_some());
    }

    #[tokio_orchestration::test]
    async fn claim_queued_behind_commit_cannot_reacquire_completed_key() {
        let store = MemoryIdempotencyStore::default();
        let lease = store.claim_lease("done").await.unwrap().unwrap();
        let guard = store.claims.write().await;
        let result = RunResult {
            run_id: "run".into(),
            output: OrchestrationValue::Null,
            state: RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: vec![],
        };
        let mut commit = Box::pin(store.put_lease(&lease, result));
        let mut retry = Box::pin(store.claim_lease("done"));
        assert!(futures::poll!(&mut commit).is_pending());
        assert!(futures::poll!(&mut retry).is_pending());
        drop(guard);
        commit.await.unwrap();
        assert!(retry.await.unwrap().is_none());
    }

    #[tokio_orchestration::test]
    async fn memory_idempotency_lease_renew_preserves_fencing_and_extends_expiry() {
        let store = MemoryIdempotencyStore::default();
        let lease = store.claim_lease("renew").await.unwrap().unwrap();
        let renewed = store.renew_lease(&lease, 120_000).await.unwrap();
        assert_eq!(renewed.key, lease.key);
        assert_eq!(renewed.token, lease.token);
        assert!(renewed.expires_unix_ms > lease.expires_unix_ms);

        let stale = IdempotencyLease {
            key: lease.key,
            token: "stale-owner".into(),
            expires_unix_ms: renewed.expires_unix_ms,
        };
        assert!(matches!(
            store.renew_lease(&stale, 120_000).await,
            Err(DurableError::Fenced)
        ));
    }

    #[tokio_orchestration::test]
    async fn memory_idempotency_bounded_preserves_existing_keys_at_capacity() {
        let store = MemoryIdempotencyStore::bounded(2);
        let current = store.claim_lease("a").await.unwrap().unwrap();
        assert!(store.claim("b").await.unwrap());
        let peer = store.clone();
        let result = RunResult {
            run_id: "confirmed".into(),
            output: OrchestrationValue::Null,
            state: RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: vec![],
        };
        assert!(matches!(
            peer.put("c".into(), result.clone()).await,
            Err(DurableError::Store(_))
        ));
        peer.put("b".into(), result.clone()).await.unwrap();
        assert!(matches!(peer.claim("c").await, Err(DurableError::Store(_))));
        store
            .claims
            .write()
            .await
            .get_mut("a")
            .unwrap()
            .expires_unix_ms = 0;
        assert!(matches!(
            peer.claim_lease("c").await,
            Err(DurableError::Store(_))
        ));
        let owner = peer.claim_lease("a").await.unwrap().unwrap();
        assert_ne!(owner.token, current.token);
        assert!(matches!(
            store.put_lease(&current, result.clone()).await,
            Err(DurableError::Fenced)
        ));
        peer.put_lease(&owner, result.clone()).await.unwrap();
        store.put("a".into(), result.clone()).await.unwrap();
        assert_eq!(store.get("b").await.unwrap(), Some(result));
        assert!(peer.claim_lease("a").await.unwrap().is_none());
        assert!(matches!(
            store.claim("c").await,
            Err(DurableError::Store(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn memory_idempotency_bounded_admission_is_atomic_and_release_frees_slot() {
        assert!(matches!(
            MemoryIdempotencyStore::bounded(0).claim("a").await,
            Err(DurableError::Store(_))
        ));
        let store = MemoryIdempotencyStore::bounded(1);
        let peer = store.clone();
        let guard = store.claims.write().await;
        let mut a = Box::pin(store.claim_lease("a"));
        let mut b = Box::pin(peer.claim_lease("b"));
        assert!(futures::poll!(&mut a).is_pending());
        assert!(futures::poll!(&mut b).is_pending());
        drop(guard);
        let owner = a.await.unwrap().unwrap();
        assert!(matches!(b.await, Err(DurableError::Store(_))));
        store.release_lease(&owner).await.unwrap();
        assert!(peer.claim("b").await.unwrap());
        peer.release("b").await.unwrap();
        assert!(store.claim("c").await.unwrap());
    }

    #[tokio_orchestration::test]
    async fn memory_idempotency_unrelated_claim_cannot_enable_a_late_put() {
        for legacy in [false, true] {
            let store = MemoryIdempotencyStore::default();
            if legacy {
                assert!(store.claim("order").await.unwrap());
            } else {
                store.claim_lease("order").await.unwrap().unwrap();
            }
            store
                .claims
                .write()
                .await
                .get_mut("order")
                .unwrap()
                .expires_unix_ms = 0;
            let result = RunResult {
                run_id: "order".into(),
                output: OrchestrationValue::Null,
                state: RunState::new(OrchestrationValue::Null),
                steps: 1,
                events: vec![],
            };
            assert!(matches!(
                store.put("order".into(), result.clone()).await,
                Err(DurableError::Fenced)
            ));
            let peer = store.clone();
            let unrelated = peer.claim_lease("other").await.unwrap().unwrap();
            assert!(matches!(
                store.put("order".into(), result.clone()).await,
                Err(DurableError::Fenced)
            ));
            assert!(store.get("order").await.unwrap().is_none());
            let replacement = peer.claim_lease("order").await.unwrap().unwrap();
            peer.put_lease(&replacement, result.clone()).await.unwrap();
            assert_eq!(store.get("order").await.unwrap(), Some(result));
            peer.release_lease(&unrelated).await.unwrap();
            assert!(store.claims.read().await.is_empty());
        }
    }

    #[tokio_orchestration::test]
    async fn memory_idempotency_unrelated_claim_preserves_expired_owner_fence() {
        let store = MemoryIdempotencyStore::default();
        let expired = store.claim_lease("order").await.unwrap().unwrap();
        store
            .claims
            .write()
            .await
            .get_mut("order")
            .unwrap()
            .expires_unix_ms = 0;
        assert!(store.claim("other").await.unwrap());
        assert!(matches!(
            store.release("order").await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            store.release_lease(&expired).await,
            Err(DurableError::Fenced)
        ));
        let (a, b) = futures::join!(store.claim_lease("order"), store.claim_lease("order"));
        let winners = [a.unwrap(), b.unwrap()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(winners.len(), 1);
        assert_ne!(winners[0].token, expired.token);
        assert!(matches!(
            store.renew_lease(&expired, 60_000).await,
            Err(DurableError::Fenced)
        ));
        store.release_lease(&winners[0]).await.unwrap();
        store.release("other").await.unwrap();
        assert!(store.claims.read().await.is_empty());
    }

    #[tokio_orchestration::test]
    async fn memory_idempotency_reclaim_always_gets_a_new_fencing_token() {
        let store = MemoryIdempotencyStore::default().with_lease_ttl_ms(2);
        let first = store.claim_lease("token").await.unwrap().unwrap();
        store
            .claims
            .write()
            .await
            .get_mut("token")
            .unwrap()
            .expires_unix_ms = 0;
        let second = store.claim_lease("token").await.unwrap().unwrap();
        assert_ne!(first.token, second.token);
    }

    #[tokio_orchestration::test]
    async fn durable_runtime_automatically_renews_configured_idempotency_lease() {
        const TTL_MS: u64 = 1_000;
        struct LeaseSlowNode(Arc<MemoryIdempotencyStore>);
        #[async_trait]
        impl NodeExecutor for LeaseSlowNode {
            async fn execute(
                &self,
                _node: &NodeSpec,
                context: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                let key = "auto-renew";
                let initial = self.0.claims.read().await[key].clone();
                // Observe the actual persisted lease across its original expiry.
                // A final renewal at commit cannot satisfy this assertion.
                let remaining = initial.expires_unix_ms.saturating_sub(now_unix_ms());
                tokio_orchestration::time::sleep(Duration::from_millis(remaining + 50)).await;
                let renewed = self.0.claims.read().await[key].clone();
                assert_eq!(renewed.token, initial.token);
                assert!(renewed.expires_unix_ms > initial.expires_unix_ms);
                assert!(self.0.claim_lease(key).await.unwrap().is_none());
                Ok(NodeOutcome::Completed {
                    output: context.input,
                    state_patch: None,
                })
            }
        }

        let idempotency = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(TTL_MS));
        let runtime = InlineRuntime::new(
            "app",
            "durable",
            flow(vec![node("slow")], vec![]),
            NodeRegistry::default()
                .with_executor("replace", Arc::new(LeaseSlowNode(idempotency.clone()))),
        )
        .unwrap();
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        let durable = DurableRuntime::new(runtime, checkpoints, idempotency.clone())
            .with_idempotency_lease_ttl_ms(TTL_MS);

        let result = durable
            .run(
                "auto-renew",
                "auto-renew-run",
                OrchestrationValue::text("ok"),
            )
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("ok"));
        assert!(idempotency.get("auto-renew").await.unwrap().is_some());
    }
}
