//! Engine-independent domain contracts for Parrot Agent.
//!
//! This crate deliberately contains no Parrot engine, provider SDK, network, or
//! Scheme VM dependency. Scheme datum bytes are carried as an authoritative
//! schema source and interpreted by the Scheme integration owned by its host.

mod event;
mod graph;
mod message;
mod policy;
mod schema;
mod session;
mod tool;
mod value;

pub use event::{AgentEvent, EventId, EventKind};
pub use graph::{
    builtin_reducers, EdgeCondition, EdgeDefinition, GraphBudget, GraphDefinition, GraphError,
    GraphId, GraphVersion, NodeDefinition, NodeId, NodeKind, RunState, StateError, StateReducer,
};
pub use message::{
    ChatMessage, ContentPart, MediaError, MediaLimits, MediaReader, MediaRef, MediaSource,
    MediaStore, MemoryMediaStore, MessageRole, ToolCallId,
};
pub use policy::{validate_tool_effect, BudgetError, CapabilityPolicy, UsageBudget, UsageTotals};
pub use schema::{AgentSchema, CanonicalSchema, SchemaCompatibility, SchemaError, SchemaSource};
pub use session::{
    ContextCompactor, KeepLastMessages, Session, SessionError, SessionId, Turn, TurnId,
};
pub use tool::{
    ApprovalPolicy, EffectClass, ToolCall, ToolCapabilities, ToolDefinition, ToolError,
};
pub use value::{AgentValue, ValueError, ValueLimits};

pub type Metadata = std::collections::BTreeMap<String, AgentValue>;

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TraceContext {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
}
