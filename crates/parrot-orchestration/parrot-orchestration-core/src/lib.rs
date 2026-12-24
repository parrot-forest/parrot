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
pub use value::{Metadata, OrchestrationValue, ValueError, ValueLimits};

pub type RunId = String;
pub type NodeId = String;
pub type StepId = String;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TraceContext {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
}

impl Default for TraceContext {
    fn default() -> Self {
        Self {
            trace_id: String::new(),
            span_id: String::new(),
            parent_span_id: None,
        }
    }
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
    Cancelled,
}
