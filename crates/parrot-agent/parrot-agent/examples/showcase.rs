//! End-to-end functional showcase for H0-H5 Agent contracts.

use async_trait::async_trait;
use parrot_agent::core::{
    AgentSchema, AgentValue, CanonicalSchema, EdgeCondition, EdgeDefinition, GraphDefinition,
    NodeDefinition, NodeKind,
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

struct Increment;
#[async_trait]
impl NodeExecutor for Increment {
    async fn execute(
        &self,
        _node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, parrot_agent::runtime::RuntimeError> {
        let output = match context.state.value {
            AgentValue::Integer(value) => AgentValue::Integer(value + 1),
            value => value,
        };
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
                kind: NodeKind::Transform,
                input_schema: node_schema.clone(),
                output_schema: node_schema.clone(),
                state_reads: Vec::new(),
                state_writes: Vec::new(),
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
            NodeDefinition {
                id: "b".into(),
                kind: NodeKind::Transform,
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
    let runner = GraphRunner::new(graph())?
        .with_executor("a", Arc::new(Increment))
        .with_executor("b", Arc::new(Increment));
    let result = runner.run("showcase-run", AgentValue::Integer(1)).await?;

    let root = std::env::temp_dir().join(format!("parrot-agent-showcase-{}", std::process::id()));
    let store = FileStore::open(&root)?;
    store
        .save(
            Checkpoint {
                run_id: "showcase-run".into(),
                graph_version: 1,
                version: result.state.version,
                state: result.state.clone(),
                last_event_id: Some("showcase-run:complete".into()),
            },
            Some(0),
        )
        .await?;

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
    assert_eq!(roundtrip.payload, AgentValue::Integer(3));
    assert!(matches!(
        mcp,
        McpResponse::ToolResult {
            is_error: false,
            ..
        }
    ));
    let _ = std::fs::remove_dir_all(root);
    println!(
        "H0-H5 showcase graph={:?} mcp=ok durable=file wire=v{}",
        result.output, WIRE_VERSION
    );
    Ok(())
}
