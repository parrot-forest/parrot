use parrot_agent_mcp::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{timeout, Duration},
};

#[tokio::test]
async fn stdio_json_lines_complete_initialize() {
    let response = r#"{"Initialized":{"protocol_version":"2025-06-18","capabilities":{"tools":true,"resources":true,"prompts":true,"sampling":false,"elicitation":false,"tasks":false}}}"#;
    let program = if cfg!(windows) { "python" } else { "python3" };
    let command = "import sys\nfor line in sys.stdin: print(sys.argv[1], flush=True)";
    let transport = StdioTransport::spawn(program, &["-u", "-c", command, response])
        .await
        .unwrap();
    let mut session = McpSession::new(transport);
    let caps = session
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    assert!(caps.tools);
    session.close().await.unwrap();
}

async fn receive_http(listener: TcpListener) -> (tokio::net::TcpStream, usize) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = vec![];
    let mut chunk = [0; 4096];
    loop {
        let n = socket.read(&mut chunk).await.unwrap();
        request.extend_from_slice(&chunk[..n]);
        if request.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    assert!(String::from_utf8_lossy(&request).contains("authorization: Bearer secret"));
    let header_end = request.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let size: usize = std::str::from_utf8(&request[..header_end])
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut remaining = vec![0; header_end + size - request.len()];
    socket.read_exact(&mut remaining).await.unwrap();
    (socket, size)
}

#[tokio::test]
async fn settlement_legacy_notification_accounts_for_ack_and_error_bodies() {
    for (status, success) in [("202 Accepted", true), ("503 Unavailable", false)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let transport = HttpTransport::new(&url, Some("secret".into())).unwrap();
        let meter = parrot_agent_provider_api::RunUsage::new(Default::default());
        let server = async {
            let (mut socket, size) = receive_http(listener).await;
            let reply =
                format!("HTTP/1.1 {status}\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbody");
            socket.write_all(reply.as_bytes()).await.unwrap();
            size + 4
        };
        let notification = McpNotification::Cancelled {
            request_id: "cancel".into(),
        };
        let (size, result) = timeout(Duration::from_secs(3), async {
            tokio::join!(server, meter.scope(transport.notify(notification)))
        })
        .await
        .unwrap();
        assert_eq!(result.is_ok(), success);
        assert_eq!(meter.totals().bytes, size as u64);
    }
}

async fn serve(listener: TcpListener, sse: bool) -> usize {
    let (mut socket, size) = receive_http(listener).await;
    let body = r#"{"Initialized":{"protocol_version":"2025-06-18","capabilities":{"tools":true,"resources":true,"prompts":true,"sampling":false,"elicitation":false,"tasks":false}}}"#;
    let (ctype, payload) = if sse {
        ("text/event-stream", format!("data: {body}\n\n"))
    } else {
        ("application/json", body.into())
    };
    let reply=format!("HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",payload.len(),payload);
    socket.write_all(reply.as_bytes()).await.unwrap();
    size + payload.len()
}
#[tokio::test]
async fn streamable_http_and_sse_share_protocol_boundary() {
    for sse in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let transport = HttpTransport::new(&url, Some("secret".into())).unwrap();
        let server = tokio::spawn(serve(listener, sse));
        let mut session = McpSession::new(transport);
        let meter = parrot_agent_provider_api::RunUsage::new(Default::default());
        assert!(
            timeout(
                Duration::from_secs(2),
                meter.scope(session.initialize("2025-06-18", McpCapabilities::default()))
            )
            .await
            .unwrap()
            .unwrap()
            .tools
        );
        let size = timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(meter.totals().bytes, size as u64);
        assert_eq!(meter.totals().calls, 1);
    }
}
#[test]
fn remote_https_policy_rejects_plain_private_hosts() {
    assert!(HttpTransport::new("http://192.168.1.1/mcp", None).is_err());
}

#[tokio::test]
async fn metering_legacy_utf8_and_newlines_are_counted_exactly() {
    use parrot_agent_provider_api::RunUsage;
    let request = McpRequest::TasksCancel {
        task_id: "\u{673a}\u{5668}".into(),
    };
    let line = serde_json::to_vec(&request).unwrap().len() + 1;
    let reply = r#""Empty""#;
    let program = if cfg!(windows) { "python" } else { "python3" };
    let transport = StdioTransport::spawn(
        program,
        &[
            "-I",
            "-u",
            "-c",
            r#"import sys
for line in sys.stdin.buffer:
    sys.stdout.buffer.write(b'"Empty"\n')
    sys.stdout.buffer.flush()"#,
        ],
    )
    .await
    .unwrap();
    let expected = (line + reply.len() + 1) as u64;
    for max_bytes in [0, expected, expected - 1, expected] {
        let meter = RunUsage::new(parrot_agent_core::UsageBudget {
            max_bytes,
            ..Default::default()
        });
        let result = meter.scope(transport.request(request.clone())).await;
        if max_bytes == 0 {
            assert!(matches!(result, Err(McpError::Protocol(_))));
        } else if max_bytes == expected {
            assert_eq!(result, Ok(McpResponse::Empty));
            assert_eq!(meter.totals().bytes, expected);
        } else {
            assert_eq!(result, Err(McpError::OutcomeUnknown));
            assert_eq!(meter.totals().bytes, line as u64);
        }
    }
    transport.close().await.unwrap();
}

#[tokio::test]
async fn metering_legacy_cancelled_exchange_cannot_leak_a_reply() {
    let program = if cfg!(windows) { "python" } else { "python3" };
    let transport = StdioTransport::spawn(
        program,
        &[
            "-I",
            "-u",
            "-c",
            r#"import sys,time
sys.stdin.buffer.readline()
time.sleep(0.25)
print('"Empty"', flush=True)"#,
        ],
    )
    .await
    .unwrap();
    let request = McpRequest::ToolsList { cursor: None };
    assert!(timeout(
        Duration::from_millis(80),
        transport.request(request.clone())
    )
    .await
    .is_err());
    assert_eq!(
        transport.request(request).await,
        Err(McpError::Disconnected)
    );
    transport.close().await.unwrap();
}
