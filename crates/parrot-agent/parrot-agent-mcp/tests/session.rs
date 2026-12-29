use async_trait::async_trait;
use parrot::thread::{ThreadActorSystem, ThreadContext};
use parrot_agent_core::AgentValue;
use parrot_agent_mcp::{
    ActorMcpTransport, McpActorRequest, McpActorResponse, McpCapabilities, McpError,
    McpNotification, McpRequest, McpResponse, McpServer, McpSession, McpTransport, MemoryTransport,
    RetryingTransport,
};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    address::ActorRef,
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use std::sync::{Arc, Mutex};

struct FakeTransport {
    seen: Arc<Mutex<Vec<McpRequest>>>,
}
#[async_trait]
impl McpTransport for FakeTransport {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        self.seen.lock().unwrap().push(request.clone());
        match request {
            McpRequest::Initialize {
                protocol_version, ..
            } => Ok(McpResponse::Initialized {
                protocol_version,
                capabilities: McpCapabilities {
                    sampling: true,
                    elicitation: true,
                    ..Default::default()
                },
            }),
            McpRequest::ToolsCall { .. } => Ok(McpResponse::ToolResult {
                content: Vec::new(),
                structured: Some(AgentValue::Text("ok".into())),
                is_error: false,
            }),
            McpRequest::CompletionComplete { .. } => Ok(McpResponse::Completion {
                values: vec!["completed".into()],
                total: Some(1),
            }),
            McpRequest::SamplingCreate { .. } => Ok(McpResponse::SamplingResult {
                content: vec![parrot_agent_core::ContentPart::Text {
                    text: "sampled".into(),
                }],
            }),
            McpRequest::ElicitationCreate { .. } => Ok(McpResponse::ElicitationResult {
                action: "accept".into(),
                content: Some(AgentValue::Bool(true)),
            }),
            _ => Ok(McpResponse::Empty),
        }
    }
    async fn notify(&self, _notification: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
    async fn close(&self) -> Result<(), McpError> {
        Ok(())
    }
}

#[tokio::test]
async fn session_requires_initialize_and_maps_tool_call() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut session = McpSession::new(FakeTransport { seen: seen.clone() });
    assert!(matches!(
        session.call_tool("echo", AgentValue::Null).await,
        Err(McpError::NotInitialized)
    ));
    assert!(matches!(
        session
            .request(McpRequest::ToolsList { cursor: None })
            .await,
        Err(McpError::NotInitialized)
    ));
    session
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    let response = session
        .call_tool("echo", AgentValue::Text("hi".into()))
        .await
        .unwrap();
    assert!(matches!(
        response,
        McpResponse::ToolResult {
            is_error: false,
            ..
        }
    ));
    assert!(matches!(
        session.complete("prompt", "par").await.unwrap(),
        McpResponse::Completion { values, .. } if values == vec!["completed"]
    ));
    assert!(matches!(
        session.sample(Vec::new(), None).await.unwrap(),
        McpResponse::SamplingResult { .. }
    ));
    assert!(matches!(
        session.elicit("confirm").await.unwrap(),
        McpResponse::ElicitationResult { action, .. } if action == "accept"
    ));
    assert_eq!(seen.lock().unwrap().len(), 5);
}

struct McpEchoActor;
impl Actor for McpEchoActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let request = message
                .downcast::<McpActorRequest>()
                .map_err(|_| ActorError::MessageHandlingError("unknown MCP request".into()))?;
            let response = match request.request {
                McpRequest::Initialize {
                    protocol_version,
                    capabilities,
                } => McpResponse::Initialized {
                    protocol_version,
                    capabilities,
                },
                McpRequest::ToolsList { .. } => McpResponse::Tools {
                    tools: Vec::new(),
                    next_cursor: None,
                },
                McpRequest::ToolsCall { name, .. } if name == "wrong-envelope" => {
                    return Ok(Box::new(()) as BoxedMessage);
                }
                McpRequest::TasksCancel { .. } => McpResponse::Task {
                    task_id: "different".into(),
                    status: parrot_agent_mcp::TaskStatus::Cancelled,
                    result: None,
                },
                _ => McpResponse::Empty,
            };
            Ok(Box::new(McpActorResponse { response }) as BoxedMessage)
        })
    }
}

#[tokio::test]
async fn settlement_actor_lost_envelope_is_unknown_for_writes() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(McpEchoActor, EmptyConfig)
        .await
        .unwrap();
    let transport = ActorMcpTransport::new(actor.clone_boxed());
    let result = transport
        .request(McpRequest::ToolsCall {
            name: "wrong-envelope".into(),
            arguments: AgentValue::Null,
        })
        .await;
    system.shutdown_internal().await.unwrap();
    assert_eq!(result, Err(McpError::OutcomeUnknown));
}

#[tokio::test]
async fn settlement_mismatched_effect_reply_never_confirms_the_wrong_operation() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(McpEchoActor, EmptyConfig)
        .await
        .unwrap();
    let mut session = McpSession::new(ActorMcpTransport::new(actor.clone_boxed()));
    session
        .initialize(
            "2025-06-18",
            McpCapabilities {
                tasks: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let cancel = session.cancel_task("original").await;
    let write = session.call_tool("write", AgentValue::Null).await;
    let read = session.get_task("original").await;
    system.shutdown_internal().await.unwrap();
    assert_eq!(cancel, Err(McpError::OutcomeUnknown));
    assert_eq!(write, Err(McpError::OutcomeUnknown));
    assert!(matches!(read, Err(McpError::Protocol(_))));
}

#[tokio::test]
async fn actor_transport_roundtrips_over_parrot_mailbox() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(McpEchoActor, EmptyConfig)
        .await
        .unwrap();
    let transport = ActorMcpTransport::new(actor.clone_boxed());
    let mut session = McpSession::new(transport);
    session
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    assert!(matches!(
        session.list_tools(None).await.unwrap(),
        McpResponse::Tools { .. }
    ));
    system.shutdown_internal().await.unwrap();
}

struct MemoryServer;
#[async_trait]
impl McpServer for MemoryServer {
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
                structured: Some(AgentValue::Text("memory".into())),
                is_error: false,
            }),
            _ => Ok(McpResponse::Empty),
        }
    }

    async fn notify(&self, _notification: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
}

#[tokio::test]
async fn memory_transport_and_retrying_decorator_preserve_protocol_boundary() {
    let transport = MemoryTransport::new(Arc::new(MemoryServer));
    let retrying = RetryingTransport::new(transport, 1, std::time::Duration::from_millis(1));
    let mut session = McpSession::new(retrying);
    session
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    assert!(matches!(
        session.call_tool("echo", AgentValue::Null).await.unwrap(),
        McpResponse::ToolResult {
            is_error: false,
            ..
        }
    ));
}

#[tokio::test]
async fn mcp_retry_needs_a_second_call_reservation() {
    for max_calls in [1, 2] {
        let transport = MemoryTransport::new(Arc::new(MemoryServer));
        transport.disconnect();
        let mut session = McpSession::new(RetryingTransport::new(
            transport,
            1,
            std::time::Duration::ZERO,
        ));
        let usage = parrot_agent_provider_api::RunUsage::new(parrot_agent_core::UsageBudget {
            max_calls,
            ..Default::default()
        });
        let result = usage
            .scope(session.initialize("2025-06-18", McpCapabilities::default()))
            .await;
        if max_calls == 1 {
            assert!(matches!(result, Err(McpError::Protocol(reason)) if reason.contains("calls")));
            assert!(session.capabilities().is_none());
        } else {
            result.unwrap();
        }
        assert_eq!(usage.totals().calls, max_calls);
    }
}

#[tokio::test]
async fn retrying_transport_reconnects_after_disconnect() {
    let transport = MemoryTransport::new(Arc::new(MemoryServer));
    transport.disconnect();
    let retrying = RetryingTransport::new(transport, 1, std::time::Duration::ZERO);
    let mut session = McpSession::new(retrying);
    session
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
}
