use async_trait::async_trait;
use parrot_agent::{
    core::{
        AgentSchema, AgentValue, ApprovalPolicy, CanonicalSchema, ChatMessage, ContentPart,
        EffectClass, MessageRole, ToolDefinition,
    },
    durable::MemoryIdempotencyStore,
    mcp::{
        McpCapabilities, McpError, McpNotification, McpRequest, McpResponse, McpSession,
        McpTransport,
    },
    provider_api::{
        FinishReason, ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError,
        ProviderEvent, ToolCallDelta,
    },
    providers::MockProvider,
    register_mcp_tool,
    runtime::{ToolLoopExecutor, ToolLoopPolicy, ToolRegistry, ToolRunner},
};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    Arc, Mutex,
};

fn def() -> ToolDefinition {
    let schema =
        AgentSchema::from_scheme_datum("n", 1, b"(integer)".to_vec(), CanonicalSchema::Integer)
            .unwrap();
    ToolDefinition {
        name: "add".into(),
        version: "v1".into(),
        description: "increment".into(),
        input_schema: schema.clone(),
        output_schema: Some(schema),
        capabilities: Default::default(),
        timeout_ms: None,
        approval_policy: ApprovalPolicy::BeforeCall,
        effect_class: EffectClass::NonIdempotentWrite,
    }
}

#[derive(Default)]
struct Server {
    calls: Mutex<Vec<i64>>,
    revoked: AtomicBool,
}

#[async_trait]
impl McpTransport for Server {
    async fn request(&self, req: McpRequest) -> Result<McpResponse, McpError> {
        Ok(match req {
            McpRequest::Initialize {
                protocol_version, ..
            } => McpResponse::Initialized {
                protocol_version,
                capabilities: McpCapabilities {
                    tools: true,
                    ..Default::default()
                },
            },
            McpRequest::ToolsList { cursor: None } => McpResponse::Tools {
                tools: vec![],
                next_cursor: Some("2".into()),
            },
            McpRequest::ToolsList { cursor: Some(_) } => {
                let mut tool = def();
                if self.revoked.load(SeqCst) {
                    tool.version = "v2".into()
                }
                McpResponse::Tools {
                    tools: vec![tool],
                    next_cursor: None,
                }
            }
            McpRequest::ToolsCall {
                name,
                arguments: AgentValue::Integer(value),
            } => {
                assert_eq!(name, "add");
                self.calls.lock().unwrap().push(value);
                McpResponse::ToolResult {
                    content: vec![],
                    structured: Some(AgentValue::Integer(value + 1)),
                    is_error: false,
                }
            }
            _ => panic!("unexpected MCP request"),
        })
    }
    async fn notify(&self, _: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
    async fn close(&self) -> Result<(), McpError> {
        Ok(())
    }
}

struct Model {
    hits: AtomicUsize,
    caps: ProviderCapabilities,
    mode: &'static str,
}

#[async_trait]
impl Provider for Model {
    fn id(&self) -> &str {
        "model"
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.caps
    }
    async fn complete(&self, _: ModelRequest) -> Result<ModelResponse, ProviderError> {
        panic!("nonstream")
    }
    async fn stream_into(
        &self,
        r: ModelRequest,
        tx: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        self.hits.fetch_add(1, SeqCst);
        let mut response = MockProvider::response(&r, "done", self.id());
        if r.messages.len() == 1 {
            response.finish_reason = FinishReason::ToolCall;
            for (index, sequence, bytes, last) in [
                (1, 0, b"2".to_vec(), true),
                (0, 0, b"1".to_vec(), false),
                (0, 1, b"3".to_vec(), true),
            ] {
                let mut delta = ToolCallDelta {
                    index,
                    sequence,
                    id: format!("c{index}"),
                    name: "srv.add".into(),
                    bytes,
                    last,
                };
                if index == 1 {
                    match self.mode {
                        "missing" => continue,
                        "duplicate" => delta.id = "c0".into(),
                        "invalid" => delta.bytes = b"null".to_vec(),
                        "truncated" => delta.last = false,
                        "unknown" => delta.name = "srv.unknown".into(),
                        _ => (),
                    }
                }
                if self.mode == "gap" && sequence == 1 {
                    delta.sequence = 2
                }
                let event = ProviderEvent::Delta {
                    request_id: r.request_id.clone(),
                    content: delta.into_part(),
                };
                tx.send(event).await.map_err(|_| ProviderError::Cancelled)?;
            }
            if self.mode == "lost" {
                return Err(ProviderError::Timeout);
            }
        } else {
            assert_eq!(r.messages.len(), 4);
            for (m, id, value) in [(&r.messages[2], "c0", 14), (&r.messages[3], "c1", 3)] {
                assert_eq!(m.tool_call_id.as_deref(), Some(id));
                assert!(
                    matches!(&m.parts[0],ContentPart::Data{value:AgentValue::Integer(v),..} if *v==value)
                );
            }
            tx.send(ProviderEvent::Delta {
                request_id: r.request_id.clone(),
                content: ContentPart::Text {
                    text: "done".into(),
                },
            })
            .await
            .map_err(|_| ProviderError::Cancelled)?;
        }
        tx.send(ProviderEvent::Completed(response))
            .await
            .map_err(|_| ProviderError::Cancelled)
    }
}

struct Setup {
    server: Arc<Server>,
    model: Arc<Model>,
    registry: ToolRegistry,
    ledger: Arc<MemoryIdempotencyStore>,
    request: ModelRequest,
}

impl Setup {
    async fn new(mode: &'static str) -> Self {
        let server = Arc::new(Server::default());
        let mut session = McpSession::new(server.clone());
        session.initialize("v1", Default::default()).await.unwrap();
        let registry = ToolRegistry::default();
        let tool = register_mcp_tool(&registry, "srv", Arc::new(session), def())
            .await
            .unwrap();
        let model = Arc::new(Model {
            hits: AtomicUsize::new(0),
            mode,
            caps: ProviderCapabilities {
                streaming: true,
                text_input: true,
                text_output: true,
                tool_calling: true,
                ..Default::default()
            },
        });
        let request = ModelRequest {
            request_id: "id".into(),
            model: "model".into(),
            messages: vec![ChatMessage::text(MessageRole::User, "request")],
            tools: vec![tool],
            output_schema: None,
            max_tokens: Some(32),
            temperature: None,
            metadata: Default::default(),
        };
        Self {
            server,
            model,
            registry,
            request,
            ledger: Default::default(),
        }
    }
    fn runner(&self, approved: bool, policy: ToolLoopPolicy) -> ToolLoopExecutor {
        ToolLoopExecutor::new(
            self.model.clone(),
            ToolRunner::new(self.registry.clone())
                .with_approval(move |scope, _| approved && scope == "tenant"),
            self.ledger.clone(),
            "tenant",
            policy,
        )
    }
}

#[tokio::test]
async fn budget_rejection_does_not_create_an_unknown_round() {
    use parrot_agent::{core::UsageBudget, provider_api::RunUsage, runtime::ToolLoopError};
    let s = Setup::new("ok").await;
    let exec = s.runner(true, Default::default());
    let denied = RunUsage::new(UsageBudget {
        max_calls: 0,
        ..Default::default()
    });
    let run = || exec.run("r", s.request.clone(), None);
    assert!(matches!(
        denied.scope(run()).await,
        Err(ToolLoopError::Budget(_))
    ));
    assert_eq!(s.model.hits.load(SeqCst), 0);
    let meter = RunUsage::new(Default::default());
    meter.scope(run()).await.unwrap();
    assert_eq!(s.model.hits.load(SeqCst), 2);
    let paid = meter.totals();
    meter.scope(run()).await.unwrap();
    assert_eq!(paid, meter.totals());
    assert_eq!(s.model.hits.load(SeqCst), 2);
}

#[tokio::test]
async fn resumed_calls_obey_tighter_byte_limits() {
    let s = Setup::new("ok").await;
    assert!(s
        .runner(false, Default::default())
        .run("r", s.request.clone(), None)
        .await
        .is_err());
    let tighter = ToolLoopPolicy {
        max_argument_bytes: 1,
        ..Default::default()
    };
    assert!(s
        .runner(true, tighter)
        .run("r", s.request.clone(), None)
        .await
        .is_err());
    assert!(s.server.calls.lock().unwrap().is_empty());
    assert_eq!(s.model.hits.load(SeqCst), 1);
}

#[tokio::test]
async fn approval_resume_and_replay_preserve_call_order_and_usage() {
    let s = Setup::new("ok").await;
    assert!(s
        .runner(false, Default::default())
        .run("r", s.request.clone(), None)
        .await
        .is_err());
    assert!(s.server.calls.lock().unwrap().is_empty());
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let response = s
        .runner(true, Default::default())
        .run("r", s.request.clone(), Some(&tx))
        .await
        .unwrap();
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert!(matches!(
        rx.recv().await,
        Some(ProviderEvent::Delta {
            content: ContentPart::Text { .. },
            ..
        })
    ));
    assert_eq!(
        s.runner(true, Default::default())
            .run("r", s.request.clone(), None)
            .await
            .unwrap(),
        response
    );
    let mut different = s.request.clone();
    different.model = "other".into();
    assert!(s
        .runner(true, Default::default())
        .run("r", different, None)
        .await
        .is_err());
    assert_eq!(s.model.hits.load(SeqCst), 2);
    assert_eq!(*s.server.calls.lock().unwrap(), vec![13, 2]);
}

#[tokio::test]
async fn invalid_round_or_lost_tail_never_dispatches_or_reissues() {
    for mode in [
        "duplicate",
        "invalid",
        "truncated",
        "unknown",
        "gap",
        "lost",
    ] {
        let s = Setup::new(mode).await;
        for _ in 0..2 {
            assert!(
                s.runner(true, Default::default())
                    .run("r", s.request.clone(), None)
                    .await
                    .is_err(),
                "{mode}"
            );
        }
        assert!(s.server.calls.lock().unwrap().is_empty());
        assert_eq!(s.model.hits.load(SeqCst), 1);
    }
}

#[tokio::test]
async fn recheck_remote_catalogue_after_approval_and_enforce_limits() {
    let s = Setup::new("ok").await;
    let runner = s.runner(true, Default::default());
    s.server.revoked.store(true, SeqCst);
    assert!(runner.run("r", s.request.clone(), None).await.is_err());
    assert!(s.server.calls.lock().unwrap().is_empty());
    for policy in [
        ToolLoopPolicy {
            max_rounds: 1,
            ..Default::default()
        },
        ToolLoopPolicy {
            max_calls: 1,
            ..Default::default()
        },
        ToolLoopPolicy {
            max_argument_bytes: 1,
            ..Default::default()
        },
        ToolLoopPolicy {
            max_total_argument_bytes: 2,
            ..Default::default()
        },
        ToolLoopPolicy {
            max_events_per_round: 2,
            ..Default::default()
        },
    ] {
        let s = Setup::new("ok").await;
        assert!(s
            .runner(true, policy)
            .run("r", s.request.clone(), None)
            .await
            .is_err());
        assert!(s.server.calls.lock().unwrap().is_empty());
    }
}
