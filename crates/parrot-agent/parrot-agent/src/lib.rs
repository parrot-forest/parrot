//! Application-facing Parrot Agent facade.

pub use parrot_agent_core as core;
pub use parrot_agent_durable as durable;
#[cfg(not(target_arch = "wasm32"))]
pub use parrot_agent_mcp as mcp;
pub use parrot_agent_provider_api as provider_api;
#[cfg(not(target_arch = "wasm32"))]
pub use parrot_agent_providers as providers;
#[cfg(not(target_arch = "wasm32"))]
pub use parrot_agent_runtime as runtime;
pub use parrot_agent_wire as wire;
#[cfg(not(target_arch = "wasm32"))]
mod mcp_tool;
#[cfg(not(target_arch = "wasm32"))]
pub use mcp_tool::register_mcp_tool;

pub mod prelude {
    pub use parrot_agent_core::{
        AgentEvent, AgentSchema, AgentValue, CapabilityPolicy, ChatMessage, ContentPart,
        GraphDefinition, ToolDefinition, TraceContext, UsageBudget, UsageTotals,
    };
    pub use parrot_agent_durable::{
        Checkpoint, CheckpointStore, EventStore, FileStore, MemoryStore,
    };
    #[cfg(not(target_arch = "wasm32"))]
    pub use parrot_agent_mcp::{McpSession, McpTransport, MemoryTransport, RetryingTransport};
    pub use parrot_agent_provider_api::{
        ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError,
    };
    #[cfg(not(target_arch = "wasm32"))]
    pub use parrot_agent_providers::{MockProvider, ProviderRegistry, ProviderRouter};
    #[cfg(not(target_arch = "wasm32"))]
    pub use parrot_agent_runtime::{
        ActixRunActor, ActorNodeAdapter, ActorToolAdapter, CancellationFlag, EventBus, GraphRunner,
        NodeContext, NodeExecutor, NodeResult, ProviderNodeAdapter, RunActor, RunCommand,
        RunInspection, RunStatus, ToolExecutor, ToolNodeAdapter, ToolPolicy, ToolRegistry,
        ToolRunner,
    };
}
