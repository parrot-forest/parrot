use async_trait::async_trait;
use parrot_agent_core::{AgentValue, ContentPart};
use parrot_agent_mcp::*;
use serde_json::{json, Value};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[derive(Default)]
struct Observer(Mutex<Vec<Value>>);
#[async_trait]
impl McpPeerHandler for Observer {
    async fn notification(&self, method: &str, params: Value) {
        assert_eq!(method, "notifications/progress");
        self.0.lock().unwrap().push(params);
    }
    async fn request(&self, method: &str, params: Value) -> Result<Value, McpError> {
        assert_eq!(method, "elicitation/create");
        assert_eq!(params["message"], "approve?");
        Ok(json!({"action":"decline"}))
    }
}

async fn setup() -> (TcpListener, StreamableHttpTransport) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let transport = StreamableHttpTransport::new(&endpoint, Some("opaque".into()))
        .unwrap()
        .with_timeout(Duration::from_secs(3));
    (listener, transport)
}

async fn receive(listener: &TcpListener, method: &str) -> (TcpStream, Value) {
    let (socket, _) = timeout(Duration::from_secs(4), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut input = BufReader::new(socket);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        assert!(input.read_line(&mut line).await.unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        headers.push_str(&line.to_ascii_lowercase());
    }
    assert!(headers.contains("authorization: bearer opaque\r\n"));
    if method == "initialize" {
        assert!(!headers.contains("mcp-session-id:"));
    } else {
        assert!(headers.contains("mcp-session-id: tenant-1\r\n"));
        assert!(headers.contains("mcp-protocol-version: 2025-06-18\r\n"));
    }
    if method == "GET" || method == "DELETE" {
        assert!(headers.starts_with(&format!("{} /mcp ", method.to_ascii_lowercase())));
        if method == "GET" {
            assert!(headers.contains("last-event-id: resume-2\r\n"));
            assert!(headers.contains("accept: text/event-stream\r\n"));
        }
        return (input.into_inner(), Value::Null);
    }
    assert!(headers.starts_with("post /mcp "));
    assert!(headers.contains("accept: application/json, text/event-stream"));
    let size = headers
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut bytes = vec![0; size];
    input.read_exact(&mut bytes).await.unwrap();
    let msg: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(msg["jsonrpc"], "2.0");
    if method != "response" {
        assert_eq!(msg["method"], method);
    }
    (input.into_inner(), msg)
}

async fn reply(mut socket: TcpStream, body: Value) {
    let body = body.to_string();
    let data=format!("HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=UTF-8\r\nMcp-Session-Id: tenant-1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
    socket.write_all(data.as_bytes()).await.unwrap();
}

async fn ack(mut socket: TcpStream) {
    socket
        .write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
}

async fn handshake(listener: &TcpListener) {
    let (socket, msg) = receive(listener, "initialize").await;
    assert_eq!(msg["id"], "0");
    assert_eq!(msg["params"]["protocolVersion"], "2025-06-18");
    reply(socket,json!({"jsonrpc":"2.0","id":msg["id"],"result":{
        "protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}
    }})).await;
    let (socket, msg) = receive(listener, "notifications/initialized").await;
    assert!(msg.get("id").is_none());
    ack(socket).await;
}

async fn sse(mut socket: TcpStream, body: &str) -> TcpStream {
    socket
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
    for chunk in body.as_bytes().chunks(7) {
        socket.write_all(chunk).await.unwrap();
    }
    socket
}

fn args() -> AgentValue {
    AgentValue::Map([("count".into(), AgentValue::Integer(42))].into())
}

async fn status_body(mut socket: TcpStream, status: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn settlement_http_error_body_and_original_write_are_both_charged() {
    use parrot_agent_provider_api::RunUsage;
    let (listener, transport) = setup().await;
    let mut session = McpSession::new(transport);
    let ((), init) = tokio::join!(
        handshake(&listener),
        session.initialize("2025-06-18", Default::default())
    );
    init.unwrap();
    let usage = RunUsage::new(Default::default());
    let server = async {
        let (socket, msg) = receive(&listener, "tools/call").await;
        let body = "backend unavailable";
        status_body(socket, "503 Service Unavailable", body).await;
        msg.to_string().len() + body.len()
    };
    let (expected, reply) = tokio::join!(server, usage.scope(session.call_tool("write", args())));
    assert_eq!(reply, Err(McpError::OutcomeUnknown));
    assert_eq!(usage.totals().bytes, expected as u64);
    assert_eq!(usage.totals().calls, 1);
}

#[tokio::test]
async fn settlement_error_overrun_is_sticky_and_stops_the_next_send() {
    use parrot_agent_provider_api::RunUsage;
    let (listener, transport) = setup().await;
    let mut session = McpSession::new(transport);
    let ((), init) = tokio::join!(
        handshake(&listener),
        session.initialize("2025-06-18", Default::default())
    );
    init.unwrap();
    let usage = RunUsage::new(parrot_agent_core::UsageBudget {
        max_bytes: 256,
        ..Default::default()
    });
    let server = async {
        let (socket, _) = receive(&listener, "tools/call").await;
        status_body(socket, "503 Service Unavailable", &"x".repeat(300)).await;
    };
    let ((), reply) = tokio::join!(server, usage.scope(session.call_tool("write", args())));
    assert_eq!(reply, Err(McpError::OutcomeUnknown));
    assert_eq!(
        usage.failure(),
        Some(parrot_agent_core::BudgetError::Exceeded("bytes"))
    );
    assert!(usage
        .scope(session.call_tool("write", args()))
        .await
        .is_err());
    assert!(timeout(Duration::from_millis(30), listener.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn settlement_http_notification_and_delete_bodies_have_a_session_owner() {
    let (listener, transport) = setup().await;
    let meter = McpSessionMeter::new(
        Default::default(),
        McpSessionRates {
            per_call_micros: 7,
            per_byte_micros: 3,
        },
    );
    let mut session = McpSession::new(transport.with_session_meter(meter.clone()));
    let server = async {
        let (socket, init) = receive(&listener, "initialize").await;
        let caps = json!({"jsonrpc":"2.0","id":init["id"],"result":{
            "protocolVersion":"2025-06-18","capabilities":{"tools":{}},
            "serverInfo":{"name":"fixture","version":"1"}
        }});
        reply(socket, caps.clone()).await;
        let (socket, note) = receive(&listener, "notifications/initialized").await;
        status_body(socket, "202 Accepted", "ack").await;
        let (socket, _) = receive(&listener, "DELETE").await;
        status_body(socket, "405 Method Not Allowed", "closed").await;
        init.to_string().len() + caps.to_string().len() + note.to_string().len() + 9
    };
    let client = async {
        session
            .initialize("2025-06-18", Default::default())
            .await
            .unwrap();
        session.close().await.unwrap();
    };
    let (expected, ()) = tokio::join!(server, client);
    let totals = meter.totals();
    assert_eq!(totals.bytes, expected as u64);
    assert_eq!(totals.cost_micros, totals.calls * 7 + totals.bytes * 3);
}

#[tokio::test]
async fn shared_meter_http_unissued_progress_token_and_truncated_body() {
    use parrot_agent_provider_api::RunUsage;
    let (listener, transport) = setup().await;
    let meter = McpSessionMeter::new(Default::default(), Default::default());
    let mut session = McpSession::new(transport.with_session_meter(meter.clone()));
    let startup = RunUsage::new(Default::default());
    let ((), init) = tokio::join!(
        handshake(&listener),
        startup.scope(session.initialize("2025-06-18", Default::default()))
    );
    init.unwrap();
    let note="data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progressToken\":\"1\",\"progress\":2}}\n\n";
    let tail = "data: partial";
    let server = async {
        let (socket, msg) = receive(&listener, "tools/call").await;
        assert!(msg["params"].get("_meta").is_none());
        drop(sse(socket, &format!("{note}{tail}")).await);
        msg.to_string().len()
    };
    let run = RunUsage::new(Default::default());
    let (out, done) = tokio::join!(server, run.scope(session.call_tool("write", args())));
    assert_eq!(done, Err(McpError::OutcomeUnknown));
    assert_eq!(run.totals().bytes, (out + tail.len()) as u64);
    assert_eq!(meter.totals().bytes, note.len() as u64);
    assert_eq!(meter.totals().calls, 1);
}

#[tokio::test]
async fn shared_meter_http_legacy_partial_frame_enforces_bytes_before_eof() {
    let (listener, transport) = setup().await;
    let mut session = McpSession::new(transport);
    let ((), init) = tokio::join!(
        handshake(&listener),
        session.initialize("2025-06-18", Default::default())
    );
    init.unwrap();
    let run = parrot_agent_provider_api::RunUsage::new(parrot_agent_core::UsageBudget {
        max_bytes: 256,
        ..Default::default()
    });
    let server = async {
        let (socket, _) = receive(&listener, "tools/call").await;
        let held = sse(socket, &format!("data: {}", "x".repeat(240))).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        drop(held);
    };
    let ((), response) = tokio::join!(
        server,
        timeout(
            Duration::from_millis(400),
            run.scope(session.call_tool("write", args()))
        )
    );
    assert_eq!(
        response.expect("byte budget was not checked until EOF"),
        Err(McpError::OutcomeUnknown)
    );
    assert_eq!(
        run.failure(),
        Some(parrot_agent_core::BudgetError::Exceeded("bytes"))
    );
}

#[tokio::test]
async fn shared_meter_http_splits_callback_and_resume_from_operation() {
    use parrot_agent_provider_api::RunUsage;
    let (listener, transport) = setup().await;
    let meter = McpSessionMeter::new(
        Default::default(),
        McpSessionRates {
            per_call_micros: 11,
            per_byte_micros: 2,
        },
    );
    let mut session = McpSession::new(
        transport
            .with_session_meter(meter.clone())
            .with_handler(Arc::new(Observer::default())),
    );
    let startup = RunUsage::new(Default::default());
    let ((), init) = tokio::join!(
        handshake(&listener),
        startup.scope(session.initialize("2025-06-18", Default::default()))
    );
    init.unwrap();
    let progress="data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progressToken\":\"1\",\"progress\":2}}\n\n";
    let ping =
        "id: resume-2\r\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"1\",\"method\":\"ping\"}\r\n\r\n";
    let tail = "data: incomplete";
    let result = "data: {\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"content\":[]}}\n\n";
    let server = async {
        let (socket, request) = receive(&listener, "tools/call").await;
        drop(sse(socket, &format!("{progress}{ping}{tail}")).await);
        let (socket, reply) = receive(&listener, "response").await;
        assert_eq!(reply["result"], json!({}));
        ack(socket).await;
        let (socket, _) = receive(&listener, "GET").await;
        drop(sse(socket, result).await);
        (request.to_string().len(), reply.to_string().len())
    };
    let run = RunUsage::new(Default::default());
    let ((out, back), done) = tokio::join!(server, run.scope(session.call_tool("write", args())));
    done.unwrap();
    assert_eq!(run.totals().calls, 2);
    assert_eq!(
        run.totals().bytes,
        (out + progress.len() + tail.len() + result.len()) as u64
    );
    let shared = (back + ping.len()) as u64;
    assert_eq!(meter.totals().calls, 1);
    assert_eq!(meter.totals().bytes, shared);
    assert_eq!(meter.totals().cost_micros, shared * 2 + 11);
}

#[tokio::test]
async fn shared_meter_http_resume_requires_a_second_call_and_never_reposts() {
    use parrot_agent_provider_api::RunUsage;
    let (listener, transport) = setup().await;
    let mut session = McpSession::new(RetryingTransport::new(transport, 3, Duration::ZERO));
    let ((), init) = tokio::join!(
        handshake(&listener),
        session.initialize("2025-06-18", Default::default())
    );
    init.unwrap();
    let run = RunUsage::new(parrot_agent_core::UsageBudget {
        max_calls: 1,
        ..Default::default()
    });
    let server = async {
        let (socket, _) = receive(&listener, "tools/call").await;
        drop(sse(socket, "id: resume-2\n\n").await);
    };
    let ((), result) = tokio::join!(server, run.scope(session.call_tool("write", args())));
    assert_eq!(result, Err(McpError::OutcomeUnknown));
    assert_eq!(
        run.failure(),
        Some(parrot_agent_core::BudgetError::Exceeded("calls"))
    );
    assert_eq!(run.totals().calls, 1);
    assert!(timeout(Duration::from_millis(100), listener.accept())
        .await
        .is_err());
}

#[tokio::test]
async fn shared_meter_http_overflow_is_sticky_and_reconnect_cannot_reset_budget() {
    use parrot_agent_core::{BudgetError, UsageBudget};
    for rates in [
        McpSessionRates {
            per_call_micros: 0,
            per_byte_micros: u64::MAX,
        },
        McpSessionRates {
            per_call_micros: u64::MAX,
            per_byte_micros: 1,
        },
        McpSessionRates {
            per_call_micros: 1,
            per_byte_micros: 0,
        },
    ] {
        let meter = McpSessionMeter::new(
            UsageBudget {
                max_cost_micros: 0,
                ..Default::default()
            },
            rates,
        );
        for _ in 0..2 {
            let (listener, transport) = setup().await;
            let mut session = McpSession::new(transport.with_session_meter(meter.clone()));
            assert!(matches!(
                session.initialize("2025-06-18", Default::default()).await,
                Err(McpError::Protocol(_))
            ));
            assert!(timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err());
            assert_eq!(meter.failure(), Some(BudgetError::Exceeded("cost_micros")));
            assert_eq!(meter.totals(), Default::default());
        }
    }
}

#[tokio::test]
async fn authorization_progress_callbacks_resume_and_cancel_without_reposting() {
    let (listener, transport) = setup().await;
    let observer = Arc::new(Observer::default());
    let mut session = McpSession::new(transport.with_handler(observer.clone()));
    let server = tokio::spawn(async move {
        handshake(&listener).await;
        let (socket, msg) = receive(&listener, "tools/call").await;
        assert_eq!(msg["id"], "1");
        assert_eq!(msg["params"]["_meta"]["progressToken"], "1");
        assert_eq!(msg["params"]["arguments"], json!({"count":42}));
        drop(sse(socket,concat!(
            ": heartbeat\r\nid: resume-1\r\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\r\n",
            "data: \"params\":{\"progressToken\":\"1\",\"progress\":2}}\r\n\r\n",
            "data: {\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"ping\"}\n\n",
            "data: {\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"sampling/createMessage\"}\n\n",
            "id: resume-2\ndata: {\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"elicitation/create\",\"params\":{\"message\":\"approve?\"}}\n\n",
            "id: incomplete\ndata: {"
        )).await);
        for id in 3..=5 {
            let (socket, msg) = receive(&listener, "response").await;
            assert_eq!(msg["id"], id);
            match id {
                3 => assert_eq!(msg["result"], json!({})),
                4 => assert_eq!(msg["error"]["code"], -32601),
                _ => assert_eq!(msg["result"]["action"], "decline"),
            }
            ack(socket).await;
        }
        let (socket, _) = receive(&listener, "GET").await;
        let _held=sse(socket,"data: {\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"content\":[{\"type\":\"image\",\"data\":\"AQI=\",\"mimeType\":\"image/png\"},{\"type\":\"audio\",\"data\":\"AA==\",\"mimeType\":\"audio/wav\"}],\"structuredContent\":{\"$ref\":\"opaque\"}}}\n\n").await;
        let (socket, msg) = receive(&listener, "notifications/cancelled").await;
        assert_eq!(msg["params"]["requestId"], "1");
        assert!(msg.get("id").is_none());
        ack(socket).await;
        let (socket, _) = receive(&listener, "DELETE").await;
        ack(socket).await;
    });
    let caps = session
        .initialize(
            "2025-06-18",
            McpCapabilities {
                elicitation: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!caps.prompts && caps.tools);
    let result = session.call_tool("test", args()).await.unwrap();
    let McpResponse::ToolResult {
        content,
        structured: Some(AgentValue::Map(data)),
        ..
    } = result
    else {
        panic!()
    };
    assert!(matches!(
        content.as_slice(),
        [ContentPart::Image { .. }, ContentPart::Audio { .. }]
    ));
    assert_eq!(data["$ref"], AgentValue::Text("opaque".into()));
    assert_eq!(
        observer.0.lock().unwrap().as_slice(),
        &[json!({"progressToken":"1","progress":2})]
    );
    session
        .notify(McpNotification::Cancelled {
            request_id: "1".into(),
        })
        .await
        .unwrap();
    session.close().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn corrupt_or_missing_write_receipt_never_retries() {
    let (listener, transport) = setup().await;
    let mut session = McpSession::new(RetryingTransport::new(transport, 3, Duration::ZERO));
    let server = tokio::spawn(async move {
        handshake(&listener).await;
        for i in 1..=6 {
            let (socket, msg) = receive(&listener, "tools/call").await;
            assert_eq!(msg["id"], i.to_string());
            let mut frame = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"content":[]}});
            match i {
                1 => frame["id"] = json!("wrong"),
                2 => frame["error"] = json!({"code":-32600,"message":"ambiguous"}),
                3 => frame["result"]["structuredContent"] = json!({"too_big":u64::MAX}),
                4 => frame["jsonrpc"] = json!("1.0"),
                5 => {
                    frame["result"]["content"] =
                        json!([{"type":"audio","mimeType":"audio/wav","data":"!"}])
                }
                _ => continue,
            }
            reply(socket, frame).await;
        }
    });
    session
        .initialize("2025-06-18", Default::default())
        .await
        .unwrap();
    for _ in 1..=6 {
        assert_eq!(
            session.call_tool("test", args()).await,
            Err(McpError::OutcomeUnknown)
        );
    }
    server.await.unwrap();
}

#[tokio::test]
async fn failed_handshake_does_not_admit_calls() {
    let (listener, transport) = setup().await;
    let server = tokio::spawn(async move {
        let (socket, msg) = receive(&listener, "initialize").await;
        reply(socket,json!({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":"wrong","capabilities":{}}})).await;
    });
    assert!(transport
        .request(McpRequest::Initialize {
            protocol_version: "2025-06-18".into(),
            capabilities: Default::default()
        })
        .await
        .is_err());
    assert_eq!(
        transport
            .request(McpRequest::ToolsList { cursor: None })
            .await,
        Err(McpError::NotInitialized)
    );
    server.await.unwrap();
}

#[test]
fn rejects_credentials_fragment_and_non_loopback_plaintext() {
    for url in [
        "https://user@example.org/mcp",
        "https://example.org/#fragment",
        "http://example.org/mcp",
    ] {
        assert!(StreamableHttpTransport::new(url, None).is_err());
    }
    assert!(StreamableHttpTransport::new("https://example.org", Some("key\nbad".into())).is_err());
}

#[tokio::test]
async fn metering_http_rejects_before_send_and_preserves_unknown_after_send() {
    use parrot_agent_provider_api::RunUsage;
    let (listener, transport) = setup().await;
    let mut session = McpSession::new(RetryingTransport::new(transport, 3, Duration::ZERO));
    let ((), init) = tokio::join!(
        handshake(&listener),
        session.initialize("2025-06-18", Default::default())
    );
    init.unwrap();
    let budget = |max_bytes| {
        RunUsage::new(parrot_agent_core::UsageBudget {
            max_bytes,
            ..Default::default()
        })
    };
    let empty = budget(0);
    let result = empty.scope(session.call_tool("write", args())).await;
    assert!(
        matches!(result, Err(McpError::Protocol(ref e)) if e.contains("bytes")),
        "{result:?}"
    );
    assert!(timeout(Duration::from_millis(100), listener.accept())
        .await
        .is_err());
    for sse in [false, true] {
        let serve = || async {
            let (socket, msg) = receive(&listener, "tools/call").await;
            let frame = json!({"jsonrpc":"2.0","id":msg["id"],"result":{"content":[]}});
            let payload = if sse {
                format!("id: resume-2\ndata: {frame}\n\n")
            } else {
                frame.to_string()
            };
            if sse {
                drop(self::sse(socket, &payload).await);
            } else {
                reply(socket, frame).await;
            }
            (msg.to_string().len() + payload.len()) as u64
        };
        let meter = budget(4096);
        let (size, result) = tokio::join!(serve(), meter.scope(session.call_tool("write", args())));
        result.unwrap();
        assert_eq!(meter.totals().bytes, size);
        assert_eq!(meter.totals().calls, 1);
        let exact = budget(size);
        let (_, result) = tokio::join!(serve(), exact.scope(session.call_tool("write", args())));
        result.unwrap();
        assert_eq!(exact.totals().bytes, size);
        let short = budget(size - 1);
        let (_, result) = tokio::join!(serve(), short.scope(session.call_tool("write", args())));
        assert_eq!(result, Err(McpError::OutcomeUnknown));
        assert!(short.failure().is_some());
        assert!(timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err());
    }
}
