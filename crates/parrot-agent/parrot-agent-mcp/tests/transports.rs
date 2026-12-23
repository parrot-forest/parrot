use parrot_agent_mcp::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{timeout, Duration},
};

#[tokio::test]
async fn stdio_json_lines_complete_initialize() {
    let response = r#"{"Initialized":{"protocol_version":"2025-06-18","capabilities":{"tools":true,"resources":true,"prompts":true,"sampling":false,"elicitation":false,"tasks":false}}}"#;
    let command = format!(
        "while IFS= read -r line; do printf '%s\\n' '{}'; done",
        response
    );
    let transport = StdioTransport::spawn("sh", &["-c", &command])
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

async fn serve(listener: TcpListener, sse: bool) {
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
    let body = r#"{"Initialized":{"protocol_version":"2025-06-18","capabilities":{"tools":true,"resources":true,"prompts":true,"sampling":false,"elicitation":false,"tasks":false}}}"#;
    let (ctype, payload) = if sse {
        ("text/event-stream", format!("data: {body}\n\n"))
    } else {
        ("application/json", body.into())
    };
    let reply=format!("HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",payload.len(),payload);
    socket.write_all(reply.as_bytes()).await.unwrap();
}
#[tokio::test]
async fn streamable_http_and_sse_share_protocol_boundary() {
    for sse in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let transport = HttpTransport::new(&url, Some("secret".into())).unwrap();
        let server = tokio::spawn(serve(listener, sse));
        let mut session = McpSession::new(transport);
        assert!(
            timeout(
                Duration::from_secs(2),
                session.initialize("2025-06-18", McpCapabilities::default())
            )
            .await
            .unwrap()
            .unwrap()
            .tools
        );
        timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
    }
}
#[test]
fn remote_https_policy_rejects_plain_private_hosts() {
    assert!(HttpTransport::new("http://192.168.1.1/mcp", None).is_err());
}
