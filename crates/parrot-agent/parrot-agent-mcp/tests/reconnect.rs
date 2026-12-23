use async_trait::async_trait;
use parrot_agent_core::AgentValue;
use parrot_agent_mcp::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
struct Server(AtomicUsize);
#[async_trait]
impl McpServer for Server {
    async fn handle(&self, req: McpRequest) -> Result<McpResponse, McpError> {
        match req {
            McpRequest::Initialize {
                protocol_version,
                mut capabilities,
            } => {
                capabilities.tools = self.0.fetch_add(1, Ordering::SeqCst) == 0;
                Ok(McpResponse::Initialized {
                    protocol_version,
                    capabilities,
                })
            }
            McpRequest::ToolsCall { .. } => Err(McpError::Disconnected),
            McpRequest::ToolsList { .. } => Ok(McpResponse::Tools {
                tools: vec![],
                next_cursor: Some("stale".into()),
            }),
            _ => Ok(McpResponse::Empty),
        }
    }
    async fn notify(&self, _: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
}
#[tokio::test]
async fn uncertain_effect_bad_cursor_and_reduced_capabilities() {
    let transport = MemoryTransport::new(Arc::new(Server(AtomicUsize::new(0))));
    let mut session = McpSession::new(RetryingTransport::new(
        transport,
        2,
        std::time::Duration::ZERO,
    ));
    session
        .initialize("2025-06-18", Default::default())
        .await
        .unwrap();
    assert_eq!(
        session
            .call_tool("write", AgentValue::Null)
            .await
            .unwrap_err(),
        McpError::OutcomeUnknown
    );
    assert!(matches!(
        session.discover_tools().await,
        Err(McpError::Protocol(_))
    ));
    assert!(matches!(
        session.list_resources(None).await,
        Err(McpError::Protocol(_))
    ));
    session
        .reconnect("2025-06-18", Default::default(), &[])
        .await
        .unwrap();
    assert!(!session.capabilities().unwrap().tools);
    assert!(session.call_tool("write", AgentValue::Null).await.is_err());
}
