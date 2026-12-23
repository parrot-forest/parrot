//! Application-facing Parrot Agent facade.

pub use parrot_agent_core as core;
pub use parrot_agent_durable as durable;
pub use parrot_agent_mcp as mcp;
pub use parrot_agent_provider_api as provider_api;
pub use parrot_agent_providers as providers;
pub use parrot_agent_runtime as runtime;
pub use parrot_agent_wire as wire;

pub mod prelude {
    pub use parrot_agent_core::{
        AgentEvent, AgentSchema, AgentValue, CapabilityPolicy, ChatMessage, ContentPart,
        GraphDefinition, ToolDefinition, TraceContext, UsageBudget, UsageTotals,
    };
    pub use parrot_agent_durable::{
        Checkpoint, CheckpointStore, EventStore, FileStore, MemoryStore,
    };
    pub use parrot_agent_mcp::{McpSession, McpTransport, MemoryTransport, RetryingTransport};
    pub use parrot_agent_provider_api::{
        ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError,
    };
    pub use parrot_agent_providers::{MockProvider, ProviderRegistry, ProviderRouter};
    pub use parrot_agent_runtime::{
        ActixRunActor, ActorNodeAdapter, ActorToolAdapter, CancellationFlag, EventBus, GraphRunner,
        NodeContext, NodeExecutor, NodeResult, ProviderNodeAdapter, RunActor, RunCommand,
        RunInspection, RunStatus, ToolExecutor, ToolNodeAdapter, ToolPolicy, ToolRegistry,
        ToolRunner,
    };
}
