#![cfg(test)]

//! External MCP consumer/conformance fixture for Decision facts.
//!
//! The fixture uses the public typed and JSON-RPC transports with `McpSession` against a
//! real loopback HTTP server. It deliberately keeps the MCP session in the
//! existing Agent crate and only uses the orchestration adapter for value and
//! Unknown projection.

use parrot_agent_core::AgentValue;
use parrot_agent_mcp::{HttpTransport, McpCapabilities, McpRequest, McpResponse};
use parrot_decision_core::{ExternalFactProvider, FactRequest, UnknownReason};
use parrot_orchestration_agent_adapter::McpFactProvider;
use parrot_orchestration_core::OrchestrationValue;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

mod ledger;
mod recovery;

struct HttpFixture {
    disconnect_on_tools: AtomicBool,
    calls: AtomicUsize,
}

async fn read_http_json(stream: &mut TcpStream) -> Option<McpRequest> {
    serde_json::from_slice(&read_body(stream).await?).ok()
}

async fn read_body(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 1024];
    let body_start;
    loop {
        let count = stream.read(&mut chunk).await.ok()?;
        if count == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(position) = bytes.windows(4).position(|value| value == b"\r\n\r\n") {
            body_start = position + 4;
            break;
        }
        if bytes.len() > 64 * 1024 {
            return None;
        }
    }
    let headers = std::str::from_utf8(&bytes[..body_start]).ok()?;
    let content_length = headers
        .lines()
        .find_map(|line| {
            line.strip_prefix("Content-Length:")
                .or_else(|| line.strip_prefix("content-length:"))
        })
        .and_then(|value| value.trim().parse::<usize>().ok())?;
    while bytes.len().saturating_sub(body_start) < content_length {
        let count = stream.read(&mut chunk).await.ok()?;
        if count == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..count]);
        if bytes.len() > body_start + content_length + 64 * 1024 {
            return None;
        }
    }
    Some(bytes[body_start..body_start + content_length].to_vec())
}

async fn serve_connection(mut stream: TcpStream, fixture: Arc<HttpFixture>) {
    let Some(request) = read_http_json(&mut stream).await else {
        return;
    };
    fixture.calls.fetch_add(1, Ordering::SeqCst);
    if matches!(request, McpRequest::ToolsCall { .. })
        && fixture.disconnect_on_tools.load(Ordering::SeqCst)
    {
        return;
    }
    let response = match request {
        McpRequest::Initialize {
            protocol_version,
            capabilities,
        } => McpResponse::Initialized {
            protocol_version,
            capabilities,
        },
        McpRequest::ToolsCall { .. } => McpResponse::ToolResult {
            content: Vec::new(),
            structured: Some(AgentValue::Map(BTreeMap::from([
                ("segment".into(), AgentValue::Text("gold".into())),
                ("score".into(), AgentValue::Integer(9)),
            ]))),
            is_error: false,
        },
        _ => McpResponse::Empty,
    };
    send_response(&mut stream, response).await;
}

async fn send_response(stream: &mut TcpStream, response: McpResponse) {
    let body = serde_json::to_vec(&response).expect("encode MCP response");
    send_body(stream, body).await;
}

async fn send_body(stream: &mut TcpStream, body: Vec<u8>) {
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(&body).await;
}

async fn start_server(fixture: Arc<HttpFixture>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind MCP fixture");
    let endpoint = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let fixture = fixture.clone();
            tokio::spawn(serve_connection(stream, fixture));
        }
    });
    (endpoint, task)
}

fn fact_request() -> FactRequest {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as u64;
    FactRequest {
        provider: "remote-mcp".into(),
        fact_name: "customer_profile".into(),
        tenant_id: "tenant-a".into(),
        request_id: "request-a".into(),
        deadline: now + 5_000,
        now_unix_ms: now,
        required_capability: "facts.read".into(),
        idempotency_key: "fact-operation-1".into(),
    }
}

async fn provider(endpoint: &str) -> McpFactProvider<HttpTransport> {
    let transport = HttpTransport::new(endpoint, None).expect("HTTP transport");
    let session = Arc::new(tokio::sync::Mutex::new(parrot_agent_mcp::McpSession::new(
        transport,
    )));
    session
        .lock()
        .await
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .expect("MCP initialize");
    McpFactProvider::new(session, "remote-mcp")
}

#[tokio::test]
async fn remote_http_mcp_fact_preserves_structured_values() {
    let fixture = Arc::new(HttpFixture {
        disconnect_on_tools: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    });
    let (endpoint, server) = start_server(fixture.clone()).await;
    let response = provider(&endpoint)
        .await
        .fetch(fact_request())
        .await
        .unwrap();
    let OrchestrationValue::Map(value) = response.value.expect("structured fact") else {
        panic!("expected structured fact map");
    };
    assert_eq!(value["segment"], OrchestrationValue::text("gold"));
    assert_eq!(value["score"], OrchestrationValue::Integer(9));
    assert!(fixture.calls.load(Ordering::SeqCst) >= 2);
    server.abort();
}

#[tokio::test]
async fn remote_http_disconnect_after_dispatch_is_unknown() {
    let fixture = Arc::new(HttpFixture {
        disconnect_on_tools: AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    });
    let (endpoint, server) = start_server(fixture.clone()).await;
    let response = provider(&endpoint)
        .await
        .fetch(fact_request())
        .await
        .unwrap();
    let unknown = response.unknown.expect("Unknown fact result");
    assert!(unknown.retryable);
    assert!(
        matches!(unknown.reason, UnknownReason::Other(reason) if reason == "mcp_outcome_unknown")
    );
    assert!(fixture.calls.load(Ordering::SeqCst) >= 2);
    server.abort();
}
