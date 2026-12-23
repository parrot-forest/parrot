//! End-to-end functional showcase for H0-H5 Agent contracts.

use async_trait::async_trait;
use parrot_agent::core::{
    AgentSchema, AgentValue, ApprovalPolicy, CanonicalSchema, EdgeCondition, EdgeDefinition,
    EffectClass, GraphDefinition, NodeDefinition, NodeKind, ToolCall, ToolError,
};
use parrot_agent::durable::{Checkpoint, CheckpointStore, FileStore};
use parrot_agent::mcp::{
    McpCapabilities, McpError, McpNotification, McpRequest, McpResponse, McpServer, McpSession,
    MemoryTransport,
};
use parrot_agent::prelude::*;
use parrot_agent::wire::{WireEnvelope, WIRE_VERSION};
use std::collections::BTreeMap;
use std::sync::Arc;

fn schema(id: &str) -> AgentSchema {
    AgentSchema::from_scheme_datum(id, 1, b"(any)".to_vec(), CanonicalSchema::Any).unwrap()
}

struct CountLetters;
#[async_trait]
impl ToolExecutor for CountLetters {
    async fn execute(&self, call: ToolCall) -> Result<AgentValue, ToolError> {
        match call.input {
            AgentValue::Text(s) => Ok(AgentValue::Integer(s.chars().count() as i64)),
            _ => Err(ToolError::InvalidInput("expected provider text".into())),
        }
    }
}

struct ApprovedCount(ToolRunner, ToolDefinition);

#[async_trait]
impl NodeExecutor for ApprovedCount {
    async fn execute(
        &self,
        _node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, parrot_agent::runtime::RuntimeError> {
        let call = ToolCall {
            call_id: context.step_id.clone(),
            tool: self.1.clone(),
            input: context.state.value,
            messages: vec![],
            metadata: context.metadata,
            idempotency_key: Some(context.step_id),
        };
        let output =
            self.0
                .call(call)
                .await
                .map_err(|err| parrot_agent::runtime::RuntimeError::Node {
                    node: _node.id.clone(),
                    reason: err.to_string(),
                })?;
        Ok(NodeResult {
            output,
            events: Vec::new(),
        })
    }
}

fn graph() -> GraphDefinition {
    let node_schema = schema("node");
    GraphDefinition {
        id: "showcase".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![
            NodeDefinition {
                id: "a".into(),
                kind: NodeKind::Provider,
                input_schema: node_schema.clone(),
                output_schema: node_schema.clone(),
                state_reads: Vec::new(),
                state_writes: Vec::new(),
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
            NodeDefinition {
                id: "b".into(),
                kind: NodeKind::Tool,
                input_schema: node_schema.clone(),
                output_schema: node_schema,
                state_reads: Vec::new(),
                state_writes: Vec::new(),
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
        ],
        edges: vec![EdgeDefinition {
            from: "a".into(),
            to: "b".into(),
            condition: EdgeCondition::Always,
        }],
        budgets: Default::default(),
        metadata: BTreeMap::new(),
    }
}

struct ShowcaseMcp;
#[async_trait]
impl McpServer for ShowcaseMcp {
    async fn handle(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        match request {
            McpRequest::Initialize {
                protocol_version,
                capabilities,
            } => Ok(McpResponse::Initialized {
                protocol_version,
                capabilities,
            }),
            McpRequest::ToolsCall { .. } => Ok(McpResponse::ToolResult {
                content: Vec::new(),
                structured: Some(AgentValue::Text("ok".into())),
                is_error: false,
            }),
            _ => Ok(McpResponse::Empty),
        }
    }
    async fn notify(&self, _notification: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args_os().nth(1);
    let root = dir
        .as_ref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("parrot-agent-showcase-{}", std::process::id()))
        });
    std::fs::create_dir(&root)?;
    let store = FileStore::open(&root)?;
    let tool = ToolDefinition {
        name: "count".into(),
        description: "Count characters in the approved text".into(),
        version: "1".into(),
        input_schema: schema("text"),
        output_schema: Some(schema("count")),
        capabilities: Default::default(),
        timeout_ms: Some(1000),
        approval_policy: ApprovalPolicy::BeforeCall,
        effect_class: EffectClass::ReadOnly,
    };
    let registry = ToolRegistry::default();
    registry.register(tool.clone(), Arc::new(CountLetters))?;
    let tools = ToolRunner::new(registry)
        .with_scope("demo")
        .with_approval(|scope, call| {
            scope == "demo"
                && call.tool.name == "count"
                && call.input == AgentValue::Text("mock".into())
        });
    let provider = Arc::new(MockProvider::new("mock"));
    let runner = GraphRunner::new(graph())?
        .with_executor(
            "a",
            Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock")),
        )
        .with_executor("b", Arc::new(ApprovedCount(tools.clone(), tool)));
    let result = runner.run("showcase-run", AgentValue::Integer(1)).await?;
    assert_eq!(provider.call_count(), 1);
    assert_eq!(tools.usage().calls, 1);
    for event in &result.events {
        store.append(&result.run_id, event.clone()).await?;
    }
    store
        .save(
            Checkpoint {
                run_id: "showcase-run".into(),
                graph_version: 1,
                version: result.state.version,
                state: result.state.clone(),
                last_event_id: result.events.last().map(|e| e.identity().1.into()),
            },
            Some(0),
        )
        .await?;

    let recovered =
        parrot_agent::durable::recover(&FileStore::open_existing(&root)?, &result.run_id).await?;
    assert_eq!(recovered.checkpoint.state, result.state);
    assert_eq!(recovered.events_replayed, 0);

    let transport = MemoryTransport::new(Arc::new(ShowcaseMcp));
    let mut session = McpSession::new(transport);
    session
        .initialize("2025-06-18", McpCapabilities::default())
        .await?;
    let mcp = session
        .call_tool("echo", AgentValue::Text("hello".into()))
        .await?;
    let wire = WireEnvelope {
        version: WIRE_VERSION,
        request_id: "showcase-request".into(),
        run_id: Some("showcase-run".into()),
        kind: "result".into(),
        payload: result.output.clone(),
        metadata: BTreeMap::new(),
    };
    let roundtrip = WireEnvelope::<AgentValue>::decode(&wire.encode()?)?;
    assert_eq!(roundtrip.payload, AgentValue::Integer(4));
    assert!(matches!(
        mcp,
        McpResponse::ToolResult {
            is_error: false,
            ..
        }
    ));
    if dir.is_none() {
        std::fs::remove_dir_all(root)?;
    }
    println!(
        "H0-H5 showcase graph={:?} provider=mock approval=ok mcp=ok durable=file wire=v{}",
        result.output, WIRE_VERSION
    );
    Ok(())
}
