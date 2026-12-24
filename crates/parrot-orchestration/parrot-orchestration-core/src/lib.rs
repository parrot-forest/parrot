//! Engine-independent contracts shared by Parrot orchestration applications.
//!
//! This crate intentionally has no dependency on Parrot Actor Runtime, an LLM
//! provider, MCP, or a Scheme VM. Applications register their own node kinds on
//! top of these stable values, graph contracts, events, and outcomes.

mod event;
mod graph;
mod schema;
mod value;

pub use event::{EventId, EventKind, OrchestrationEvent};
pub use graph::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, FlowError, FlowId, FlowVersion, NodeSpec,
    NodeTypeId, StatePatch, TransitionCondition, TransitionSpec,
};
pub use schema::{SchemaDescriptor, SchemaError, SchemaKind, SchemaSource};
pub use value::{MediaValue, Metadata, OrchestrationValue, ValueError, ValueLimits};

pub type RunId = String;
pub type NodeId = String;
pub type StepId = String;

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CapabilitySet {
    pub names: std::collections::BTreeSet<String>,
}

impl CapabilitySet {
    pub fn allows(&self, capability: &str) -> bool {
        self.names.contains(capability)
    }
    pub fn grant(mut self, capability: impl Into<String>) -> Self {
        self.names.insert(capability.into());
        self
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BudgetSnapshot {
    pub max_steps: u32,
    pub consumed_steps: u32,
    pub max_wall_time_ms: u64,
    pub consumed_wall_time_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TraceContext {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunState {
    pub value: OrchestrationValue,
    pub version: u64,
    pub updated_by: Option<NodeId>,
}

impl RunState {
    pub fn new(value: OrchestrationValue) -> Self {
        Self {
            value,
            version: 0,
            updated_by: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodeContext {
    pub application_id: String,
    pub runtime_id: String,
    pub tenant_id: String,
    pub run_id: RunId,
    pub node_id: NodeId,
    pub step_id: StepId,
    pub attempt: u32,
    pub input: OrchestrationValue,
    pub state: RunState,
    pub metadata: Metadata,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WaitHandle {
    pub key: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SuspendReason {
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodeFailure {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum NodeOutcome {
    Completed {
        output: OrchestrationValue,
        state_patch: Option<StatePatch>,
    },
    Waiting(WaitHandle),
    Suspended(SuspendReason),
    Failed(NodeFailure),
    /// The side effect may have been accepted remotely, but its result is not
    /// known. Durable applications must reconcile this operation by idempotency
    /// key before retrying it.
    Unknown {
        operation_id: String,
        reason: String,
    },
    Cancelled,
}
