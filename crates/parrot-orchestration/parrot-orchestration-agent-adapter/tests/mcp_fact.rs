use async_trait::async_trait;
use parrot_agent_core::AgentValue;
use parrot_agent_mcp::{
    McpCapabilities, McpError, McpNotification, McpRequest, McpResponse, McpServer, McpSession,
    MemoryTransport,
};
use parrot_decision_core::{
    DecisionOutcome, ExternalFactProvider, FactGateway, FactRequest, ProviderFactGateway,
    UnknownReason,
};
use parrot_orchestration_agent_adapter::McpFactProvider;
use parrot_orchestration_core::OrchestrationValue;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

#[path = "mcp_fact/recovery.rs"]
mod recovery;

struct FactServer {
    requests: Arc<Mutex<Vec<McpRequest>>>,
    result: AgentValue,
}

#[async_trait]
impl McpServer for FactServer {
    async fn handle(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        self.requests.lock().unwrap().push(request.clone());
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
                structured: Some(self.result.clone()),
                is_error: false,
            }),
            _ => Ok(McpResponse::Empty),
        }
    }

    async fn notify(&self, _notification: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
}

fn request(required_capability: &str) -> FactRequest {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    FactRequest {
        provider: "mcp-facts".into(),
        fact_name: "customer_profile".into(),
        tenant_id: "tenant-a".into(),
        request_id: "request-a".into(),
        deadline: now + 5_000,
        now_unix_ms: now,
        required_capability: required_capability.into(),
        idempotency_key: "idempotency-a".into(),
    }
}

async fn provider() -> (
    Arc<McpFactProvider<Arc<MemoryTransport>>>,
    Arc<MemoryTransport>,
    Arc<Mutex<Vec<McpRequest>>>,
) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let transport = Arc::new(MemoryTransport::new(Arc::new(FactServer {
        requests: requests.clone(),
        result: AgentValue::Map(BTreeMap::from([
            ("segment".into(), AgentValue::Text("gold".into())),
            ("score".into(), AgentValue::Integer(7)),
        ])),
    })));
    let session = Arc::new(tokio::sync::Mutex::new(McpSession::new(transport.clone())));
    session
        .lock()
        .await
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    (
        Arc::new(McpFactProvider::new(session, "mcp-facts")),
        transport,
        requests,
    )
}

#[tokio::test]
async fn mcp_fact_provider_preserves_structured_values_and_request_context() {
    let (provider, _transport, requests) = provider().await;
    let response = provider.fetch(request("facts.read")).await.unwrap();
    let value = response.value.unwrap();
    let OrchestrationValue::Map(value) = value else {
        panic!("expected structured map");
    };
    assert_eq!(value["segment"], OrchestrationValue::text("gold"));
    assert_eq!(
        value["score"],
        parrot_orchestration_core::OrchestrationValue::Integer(7)
    );
    assert_eq!(response.source_version, "mcp:mcp-facts:customer_profile");

    let calls = requests.lock().unwrap();
    let Some(McpRequest::ToolsCall { name, arguments }) = calls.last() else {
        panic!("expected MCP tools/call");
    };
    assert_eq!(name, "customer_profile");
    let AgentValue::Map(arguments) = arguments else {
        panic!("expected tagged argument map");
    };
    assert_eq!(arguments["tenant_id"], AgentValue::Text("tenant-a".into()));
    assert_eq!(
        arguments["required_capability"],
        AgentValue::Text("facts.read".into())
    );
}

#[tokio::test]
async fn provider_gateway_rejects_a_capability_before_mcp_dispatch() {
    let (provider, _transport, requests) = provider().await;
    let gateway = ProviderFactGateway::new(provider, ["facts.read".into()]);
    let outcome = gateway.fetch(request("facts.write")).await;
    assert!(matches!(
        outcome,
        DecisionOutcome::Unknown(value)
            if matches!(&value.reason, UnknownReason::Other(reason) if reason == "fact capability denied")
    ));
    assert_eq!(
        requests.lock().unwrap().len(),
        1,
        "only initialize is allowed"
    );
}

#[tokio::test]
async fn disconnect_after_dispatch_is_an_unknown_outcome() {
    let (provider, transport, _requests) = provider().await;
    transport.disconnect();
    let response = provider.fetch(request("facts.read")).await.unwrap();
    let unknown = response.unknown.unwrap();
    assert!(unknown.retryable);
    assert!(matches!(
        unknown.reason,
        UnknownReason::Other(reason) if reason == "mcp_outcome_unknown"
    ));
}

#[tokio::test]
async fn ordinary_read_recovers_after_disconnect_without_caching_unknown() {
    let (provider, transport, requests) = provider().await;
    let gateway = ProviderFactGateway::new(provider, ["facts.read".into()]);
    transport.disconnect();
    assert!(matches!(
        gateway.fetch(request("facts.read")).await,
        DecisionOutcome::Unknown(_)
    ));
    transport.reconnect();
    let result = gateway.fetch(request("facts.read")).await;
    assert!(matches!(result, DecisionOutcome::Decided { .. }));
    assert_eq!(gateway.fetch(request("facts.read")).await, result);
    assert_eq!(
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| matches!(r, McpRequest::ToolsCall { .. }))
            .count(),
        1
    );
}

#[tokio::test]
async fn content_fallback_is_supported_when_structured_result_is_absent() {
    struct TextServer;
    #[async_trait]
    impl McpServer for TextServer {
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
                    content: vec![parrot_agent_core::ContentPart::Text {
                        text: "plain fact".into(),
                    }],
                    structured: None,
                    is_error: false,
                }),
                _ => Ok(McpResponse::Empty),
            }
        }
        async fn notify(&self, _notification: McpNotification) -> Result<(), McpError> {
            Ok(())
        }
    }
    let transport = Arc::new(MemoryTransport::new(Arc::new(TextServer)));
    let session = Arc::new(tokio::sync::Mutex::new(McpSession::new(transport)));
    session
        .lock()
        .await
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    let provider = McpFactProvider::new(session, "mcp-facts");
    let response = provider.fetch(request("facts.read")).await.unwrap();
    assert_eq!(
        response.value,
        Some(parrot_orchestration_core::OrchestrationValue::text(
            "plain fact"
        ))
    );
}
