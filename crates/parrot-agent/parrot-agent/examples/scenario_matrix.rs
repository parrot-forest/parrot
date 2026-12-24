//! Runnable cross-scenario guide for the Parrot Agent facade.
//!
//! This example intentionally keeps every dependency in the facade prelude so
//! it can be copied into an application and then split into separate modules.

use async_trait::async_trait;
use parrot_agent::{
    core::*,
    durable::{recover, Checkpoint, CheckpointStore, EventStore, MemoryStore},
    mcp::{
        McpCapabilities, McpError, McpNotification, McpRequest, McpResponse, McpServer, McpSession,
        MemoryTransport,
    },
    providers::{text_request, MockProvider, ProviderRegistry, ProviderRouter, RoutePolicy},
    runtime::{GraphRunner, KeepLastMessages, NodeContext, NodeExecutor, NodeResult, Session},
    wire::{WireEnvelope, WIRE_VERSION},
};
use std::collections::BTreeMap;
use std::sync::Arc;

fn any_schema(id: &str) -> AgentSchema {
    AgentSchema::from_scheme_datum(id, 1, b"(any)".to_vec(), CanonicalSchema::Any).unwrap()
}

fn one_node_graph() -> GraphDefinition {
    let schema = any_schema("scenario");
    GraphDefinition {
        id: "scenario-graph".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema.clone(),
        nodes: vec![NodeDefinition {
            id: "identity".into(),
            kind: NodeKind::Transform,
            input_schema: schema.clone(),
            output_schema: schema,
            state_reads: vec![],
            state_writes: vec![],
            timeout_ms: None,
            metadata: BTreeMap::new(),
        }],
        edges: vec![],
        budgets: Default::default(),
        metadata: BTreeMap::new(),
    }
}

struct Identity;

#[async_trait]
impl NodeExecutor for Identity {
    async fn execute(
        &self,
        _node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, parrot_agent::runtime::RuntimeError> {
        Ok(NodeResult {
            output: context.state.value,
            events: vec![],
        })
    }
}

struct DemoMcp;

#[async_trait]
impl McpServer for DemoMcp {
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
                content: vec![ContentPart::Text {
                    text: "mcp-ok".into(),
                }],
                structured: Some(AgentValue::Text("mcp-ok".into())),
                is_error: false,
            }),
            _ => Ok(McpResponse::Empty),
        }
    }

    async fn notify(&self, _notification: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
}

async fn multimedia() -> Result<(), Box<dyn std::error::Error>> {
    let store =
        MemoryMediaStore::default().scoped("tutorial", 1024, std::time::Duration::from_secs(60));
    let image = store.put("image/png", vec![1, 2, 3]).await?;
    let audio = MediaRef::inline("audio/wav", vec![4, 5]);
    let video = MediaRef::inline("video/mp4", vec![6, 7]);
    let file = MediaRef::inline("application/pdf", vec![8, 9]);
    let message = ChatMessage {
        role: MessageRole::User,
        parts: vec![
            ContentPart::Text {
                text: "inspect these attachments".into(),
            },
            ContentPart::Image {
                media: image.clone(),
                alt: Some("diagram".into()),
            },
            ContentPart::Audio {
                media: audio,
                transcript: None,
            },
            ContentPart::Video {
                media: video,
                transcript: None,
            },
            ContentPart::File {
                media: file,
                filename: Some("report.pdf".into()),
            },
        ],
        name: None,
        tool_call_id: None,
        metadata: BTreeMap::new(),
    };
    message.validate(MediaLimits::default())?;
    assert_eq!(store.open(&image).await?.data, vec![1, 2, 3]);
    println!("multimedia: text/image/audio/video/file validated");
    Ok(())
}

async fn provider_routing() -> Result<(), Box<dyn std::error::Error>> {
    let first = Arc::new(MockProvider::new("native"));
    let second = Arc::new(MockProvider::new("company-gateway"));
    first.push_response(Err(parrot_agent_provider_api::ProviderError::Unavailable(
        "native is offline".into(),
    )));
    let registry = ProviderRegistry::default();
    registry.register(first)?;
    registry.register(second.clone())?;
    let router = ProviderRouter::new(
        registry,
        RoutePolicy {
            preferred: vec!["native".into(), "company-gateway".into()],
            max_attempts: 1,
            backoff: std::time::Duration::ZERO,
            ..Default::default()
        },
    );
    let response = router.complete(text_request("routing-1", "hello")).await?;
    assert_eq!(response.provider_id, "company-gateway");
    let events = router.stream(text_request("routing-2", "stream")).await?;
    assert!(events.iter().any(|event| matches!(
        event,
        parrot_agent_provider_api::ProviderEvent::Completed(_)
    )));
    println!("provider-routing: native -> company-gateway fallback and stream validated");
    Ok(())
}

async fn graph_and_durable() -> Result<(), Box<dyn std::error::Error>> {
    let runner = GraphRunner::new(one_node_graph())?.with_executor("identity", Arc::new(Identity));
    let result = runner
        .run("scenario-run", AgentValue::Text("ok".into()))
        .await?;
    assert_eq!(result.output, AgentValue::Text("ok".into()));

    let store = MemoryStore::default();
    for event in result.events.clone() {
        store.append(&result.run_id, event).await?;
    }
    store
        .save(
            Checkpoint {
                run_id: result.run_id.clone(),
                graph_version: 1,
                version: result.state.version,
                state: result.state.clone(),
                last_event_id: result.events.last().map(|event| event.identity().1.into()),
            },
            Some(0),
        )
        .await?;
    let recovered = recover(&store, &result.run_id).await?;
    assert_eq!(recovered.checkpoint.state, result.state);
    println!("graph-durable: run, event journal, checkpoint and recovery validated");
    Ok(())
}

fn session() {
    let mut session = Session::new("tutorial-session");
    let turn = session.begin_turn("turn-1").unwrap();
    turn.messages
        .push(ChatMessage::text(MessageRole::User, "hi"));
    turn.messages
        .push(ChatMessage::text(MessageRole::Assistant, "hello"));
    session
        .complete_turn("turn-1", AgentValue::Text("done".into()))
        .unwrap();
    assert_eq!(session.compact(&KeepLastMessages(1)).len(), 1);
    println!("session: versioned turn and audited compaction validated");
}

async fn mcp_and_wire() -> Result<(), Box<dyn std::error::Error>> {
    let transport = MemoryTransport::new(Arc::new(DemoMcp));
    let mut session = McpSession::new(transport);
    session
        .initialize("2025-06-18", McpCapabilities::default())
        .await?;
    let response = session
        .call_tool("echo", AgentValue::Text("hello".into()))
        .await?;
    assert!(matches!(
        response,
        McpResponse::ToolResult {
            is_error: false,
            ..
        }
    ));

    let envelope = WireEnvelope {
        version: WIRE_VERSION,
        request_id: "wire-1".into(),
        run_id: Some("scenario-run".into()),
        kind: "value".into(),
        payload: AgentValue::Text("wire-ok".into()),
        metadata: BTreeMap::new(),
    };
    let decoded = WireEnvelope::<AgentValue>::decode(&envelope.encode()?)?;
    assert_eq!(decoded.payload, AgentValue::Text("wire-ok".into()));
    println!("mcp-wire: initialize, tool call and versioned envelope validated");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    multimedia().await?;
    provider_routing().await?;
    graph_and_durable().await?;
    session();
    mcp_and_wire().await?;
    println!("scenario-matrix: all runnable scenarios passed");
    Ok(())
}
