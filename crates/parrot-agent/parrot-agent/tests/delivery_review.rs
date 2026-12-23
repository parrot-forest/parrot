use async_trait::async_trait;
use parrot_agent::{core::*, durable::*, mcp::*, providers::*, runtime::*};
use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Arc,
};
use std::time::Duration;

fn schema(kind: CanonicalSchema) -> AgentSchema {
    let datum = match kind {
        CanonicalSchema::Integer => "(integer)",
        _ => "(any)",
    };
    AgentSchema::from_scheme_datum("test", 1, datum.as_bytes().to_vec(), kind).unwrap()
}

fn graph() -> GraphDefinition {
    let any = schema(CanonicalSchema::Any);
    GraphDefinition {
        id: "test".into(),
        version: 1,
        input_schema: any.clone(),
        state_schema: any.clone(),
        output_schema: any.clone(),
        nodes: vec![NodeDefinition {
            id: "only".into(),
            kind: NodeKind::Transform,
            input_schema: any.clone(),
            output_schema: any,
            state_reads: vec![],
            state_writes: vec![],
            timeout_ms: None,
            metadata: Default::default(),
        }],
        edges: vec![],
        budgets: Default::default(),
        metadata: Default::default(),
    }
}

struct Node(Option<CancellationFlag>);
#[async_trait]
impl NodeExecutor for Node {
    async fn execute(
        &self,
        _: &NodeDefinition,
        ctx: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        if let Some(flag) = &self.0 {
            flag.cancel();
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        Ok(NodeResult {
            output: ctx.state.value,
            events: vec![],
        })
    }
}

fn runner(g: GraphDefinition, flag: Option<CancellationFlag>) -> GraphRunner {
    GraphRunner::new(g)
        .unwrap()
        .with_executor("only", Arc::new(Node(flag)))
}

#[tokio::test]
async fn wall_deadline_covers_last_node() {
    let mut g = graph();
    g.budgets.max_wall_time_ms = 2;
    let out = runner(g, None).run("r", AgentValue::Null).await;
    assert!(
        matches!(out, Err(RuntimeError::WallTimeExceeded)),
        "{out:?}"
    );
}

#[tokio::test]
async fn cancellation_during_last_node() {
    let flag = CancellationFlag::new();
    let out = runner(graph(), Some(flag.clone()))
        .run_with_cancel("r", AgentValue::Null, &flag)
        .await;
    assert!(matches!(out, Err(RuntimeError::Cancelled(_))), "{out:?}");
}

#[tokio::test]
async fn node_input_schema_blocks_invalid_value() {
    let mut g = graph();
    g.nodes[0].input_schema = schema(CanonicalSchema::Integer);
    assert!(runner(g, None)
        .run("r", AgentValue::Text("x".into()))
        .await
        .is_err());
}

#[tokio::test]
async fn graph_state_schema_enforced() {
    let mut g = graph();
    g.state_schema = schema(CanonicalSchema::Integer);
    assert!(runner(g, None)
        .run("r", AgentValue::Text("x".into()))
        .await
        .is_err());
}

#[tokio::test]
async fn node_timeout_control() {
    let mut g = graph();
    g.nodes[0].timeout_ms = Some(2);
    let out = runner(g, None).run("r", AgentValue::Null).await;
    assert!(matches!(out, Err(RuntimeError::Node{reason,..}) if reason=="node timeout"));
}

struct Write(Arc<AtomicUsize>);
#[async_trait]
impl ToolExecutor for Write {
    async fn execute(&self, _: ToolCall) -> Result<AgentValue, ToolError> {
        self.0.fetch_add(1, SeqCst);
        tokio::task::yield_now().await;
        Ok(AgentValue::Null)
    }
}
fn setup(approval: ApprovalPolicy) -> (ToolRunner, ToolCall, Arc<AtomicUsize>) {
    let reg = ToolRegistry::default();
    let count = Arc::new(AtomicUsize::new(0));
    let tool = ToolDefinition {
        name: "write".into(),
        version: "1".into(),
        description: String::new(),
        input_schema: schema(CanonicalSchema::Any),
        output_schema: None,
        capabilities: Default::default(),
        timeout_ms: None,
        approval_policy: approval,
        effect_class: EffectClass::NonIdempotentWrite,
    };
    reg.register(tool.clone(), Arc::new(Write(count.clone())))
        .unwrap();
    let call = ToolCall {
        call_id: "c".into(),
        tool,
        input: AgentValue::Null,
        messages: vec![],
        metadata: Default::default(),
        idempotency_key: Some("same".into()),
    };
    (ToolRunner::new(reg), call, count)
}

#[tokio::test]
async fn concurrent_duplicate_write_once() {
    let (r, c, count) = setup(ApprovalPolicy::Never);
    let _ = tokio::join!(r.call(c.clone()), r.call(c));
    assert_eq!(count.load(SeqCst), 1);
}

#[tokio::test]
async fn completed_duplicate_control() {
    let (r, c, count) = setup(ApprovalPolicy::Never);
    r.call(c.clone()).await.unwrap();
    r.call(c).await.unwrap();
    assert_eq!(count.load(SeqCst), 1);
}

#[tokio::test]
async fn zero_call_budget_prevents_effect() {
    let (r, c, count) = setup(ApprovalPolicy::Never);
    let mut policy = ToolPolicy::default();
    policy.budget.max_calls = 0;
    let out = r.with_policy(policy).call(c).await;
    assert!(matches!(out, Err(ToolRuntimeError::BudgetExceeded(_))));
    assert_eq!(count.load(SeqCst), 0);
}

#[tokio::test]
async fn approval_before_effect() {
    let (r, c, count) = setup(ApprovalPolicy::BeforeCall);
    let _ = r.call(c).await;
    assert_eq!(count.load(SeqCst), 0);
}

#[tokio::test]
async fn streaming_respects_budget() {
    let reg = ProviderRegistry::default();
    reg.register(Arc::new(MockProvider::new("test"))).unwrap();
    let mut policy = RoutePolicy::default();
    policy.budget.max_calls = 0;
    let r = ProviderRouter::new(reg, policy);
    assert!(r.stream(text_request("r", "a")).await.is_err());
}

#[tokio::test]
async fn provider_node_rejects_unsupported_image() {
    let p = Arc::new(MockProvider::new("test"));
    let mut g = graph();
    g.nodes[0].kind = NodeKind::Provider;
    let r = GraphRunner::new(g).unwrap().with_executor(
        "only",
        Arc::new(ProviderNodeAdapter::new(p.clone(), "mock")),
    );
    let _ = r
        .run(
            "r",
            AgentValue::Media(MediaRef::inline("image/png", vec![0])),
        )
        .await;
    assert_eq!(p.call_count(), 0);
}

#[test]
fn scheme_and_canonical_mismatch_cannot_be_exact() {
    let result =
        AgentSchema::from_scheme_datum("s", 1, b"(integer)".to_vec(), CanonicalSchema::String);
    assert!(
        result.is_err(),
        "a Scheme datum and canonical schema mismatch must be rejected"
    );
}

#[test]
fn unresolved_schema_ref_must_not_accept_arbitrary_values() {
    let s = schema(CanonicalSchema::Any);
    let mut json = s.to_json_projection().unwrap();
    json["$ref"] = "#/$defs/missing".into();
    let result = AgentSchema::from_json("a", 1, json);
    assert!(
        result.is_err(),
        "an unresolved JSON Schema reference must be rejected"
    );
}

#[test]
fn tagged_map_roundtrip() {
    let v = AgentValue::Map(
        [
            ("$symbol".to_string(), AgentValue::Text("value".into())),
            ("other".to_string(), AgentValue::Integer(3)),
        ]
        .into(),
    );
    assert_eq!(
        AgentValue::from_tagged_json(v.to_tagged_json().unwrap()).unwrap(),
        v
    );
}

#[tokio::test]
async fn checkpoint_replay_starts_after_cursor() {
    let store = MemoryStore::default();
    store
        .append(
            "r",
            AgentEvent::Checkpoint {
                run_id: "r".into(),
                event_id: "e1".into(),
                version: 1,
            },
        )
        .await
        .unwrap();
    store
        .save(
            Checkpoint {
                run_id: "r".into(),
                graph_version: 1,
                version: 1,
                state: RunState {
                    value: AgentValue::Null,
                    version: 1,
                    updated_by: None,
                },
                last_event_id: Some("e1".into()),
            },
            Some(0),
        )
        .await
        .unwrap();
    let rec = recover(&store, "r").await.unwrap();
    assert_eq!(rec.events_replayed, 0);
}

struct LostReply(Arc<AtomicUsize>);
#[async_trait]
impl McpServer for LostReply {
    async fn handle(&self, req: McpRequest) -> Result<McpResponse, McpError> {
        match req {
            McpRequest::Initialize {
                protocol_version,
                capabilities,
            } => Ok(McpResponse::Initialized {
                protocol_version,
                capabilities,
            }),
            McpRequest::ToolsCall { .. } => {
                self.0.fetch_add(1, SeqCst);
                Err(McpError::Disconnected)
            }
            _ => Ok(McpResponse::Empty),
        }
    }
    async fn notify(&self, _: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
}

#[tokio::test]
async fn lost_mcp_reply_cannot_repeat_write() {
    let count = Arc::new(AtomicUsize::new(0));
    let transport = MemoryTransport::new(Arc::new(LostReply(count.clone())));
    let mut s = McpSession::new(RetryingTransport::new(transport, 1, Duration::ZERO));
    s.initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    let _ = s.call_tool("write", AgentValue::Null).await;
    assert_eq!(count.load(SeqCst), 1);
}
