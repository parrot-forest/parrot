#![cfg(not(target_arch = "wasm32"))]

use parrot_agent::{
    core::{ChatMessage, MessageRole},
    durable::MemoryIdempotencyStore,
    mcp::{McpCapabilities, McpSession, StreamableHttpTransport},
    providers::{text_request, HttpProvider},
    register_mcp_tool,
    runtime::{ToolLoopExecutor, ToolRegistry, ToolRunner},
};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{timeout, Duration},
};

async fn request(server: &TcpListener) -> (TcpStream, Value) {
    let (mut conn, _) = server.accept().await.unwrap();
    let mut bytes = vec![];
    loop {
        assert!(conn.read_buf(&mut bytes).await.unwrap() > 0);
        if let Some((_, body)) = String::from_utf8_lossy(&bytes).split_once("\r\n\r\n") {
            if let Ok(v) = serde_json::from_str(body) {
                return (conn, v);
            }
        }
    }
}

async fn reply(mut conn: TcpStream, media: &str, body: String) {
    let status = if body.is_empty() {
        "202 Accepted"
    } else {
        "200 OK"
    };
    let data = format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: {media}\r\nContent-Length: {}\r\n\r\n{body}", body.len());
    conn.write_all(data.as_bytes()).await.unwrap();
}

async fn mcp(server: &TcpListener) {
    for method in [
        "initialize",
        "notifications/initialized",
        "tools/list",
        "tools/list",
        "tools/list",
        "tools/call",
    ] {
        let (conn, v) = request(server).await;
        assert_eq!(v["method"], method);
        let result = match method {
            "initialize" => {
                json!({"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"local","version":"1"}})
            }
            "notifications/initialized" => {
                reply(conn, "application/json", String::new()).await;
                continue;
            }
            "tools/list" => {
                json!({"tools":[{"name":"add","inputSchema":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"],"additionalProperties":false}}]})
            }
            "tools/call" => {
                assert_eq!(v["params"], json!({"name":"add","arguments":{"n":12}}));
                json!({"content":[],"structuredContent":{"sum":13}})
            }
            _ => unreachable!(),
        };
        reply(
            conn,
            "application/json",
            json!({"jsonrpc":"2.0","id":v["id"],"result":result}).to_string(),
        )
        .await;
    }
}

async fn model(server: &TcpListener) {
    let (conn, v) = request(server).await;
    assert_eq!(v["tools"][0]["function"]["name"], "srv__add");
    assert_eq!(
        v["tools"][0]["function"]["parameters"]["required"],
        json!(["n"])
    );
    let frames = [
        json!({"choices":[{"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"srv__add","arguments":"{\"n\":1"}}]}}]}),
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"2}"}}]}}]}),
        json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}),
        json!({"choices":[],"usage":{"prompt_tokens":2,"completion_tokens":4}}),
    ];
    let body = frames.map(|v| format!("data: {v}\r\n\r\n")).concat() + "data: [DONE]\r\n\r\n";
    reply(conn, "text/event-stream", body).await;
    let (conn, v) = request(server).await;
    let history = v["messages"].as_array().unwrap();
    assert_eq!(history.len(), 3);
    assert_eq!(
        history[1]["tool_calls"],
        json!([{"id":"c1","type":"function","function":{"name":"srv__add","arguments":"{\"n\":12}"}}])
    );
    assert_eq!(
        history[2],
        json!({"role":"tool","content":"{\"sum\":13}","tool_call_id":"c1"})
    );
    reply(conn,"text/event-stream","data: {\"choices\":[{\"delta\":{\"content\":\"13\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".into()).await;
}

#[tokio::test]
async fn native_sse_to_mcp_http_approval_and_replay() {
    let model_server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mcp_server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = async {
        let transport = StreamableHttpTransport::new(
            &format!("http://{}/mcp", mcp_server.local_addr().unwrap()),
            None,
        )
        .unwrap();
        let mut session = McpSession::new(Arc::new(transport));
        session
            .initialize(
                "2025-06-18",
                McpCapabilities {
                    tools: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let tool = session.discover_tools().await.unwrap().remove(0);
        let registry = ToolRegistry::default();
        let offered = register_mcp_tool(&registry, "srv", Arc::new(session), tool)
            .await
            .unwrap();
        let provider = Arc::new(
            HttpProvider::native(
                "native",
                &format!(
                    "http://{}/chat/completions",
                    model_server.local_addr().unwrap()
                ),
                "",
            )
            .unwrap()
            .with_native_tools()
            .unwrap(),
        );
        let ledger = Arc::new(MemoryIdempotencyStore::default());
        let runner = |ok| {
            ToolLoopExecutor::new(
                provider.clone(),
                ToolRunner::new(registry.clone()).with_approval(move |scope, call| {
                    ok && scope == "tenant" && call.tool.name == "srv.add"
                }),
                ledger.clone(),
                "tenant",
                Default::default(),
            )
        };
        let mut input = text_request("initial", "increment");
        input.tools = vec![offered];
        let err = runner(false)
            .run("run", input.clone(), None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, parrot_agent::runtime::ToolLoopError::Tool(_)),
            "{err:?}"
        );
        for _ in 0..2 {
            let answer = runner(true).run("run", input.clone(), None).await.unwrap();
            assert_eq!(
                answer.message,
                ChatMessage::text(MessageRole::Assistant, "13")
            );
        }
    };
    timeout(Duration::from_secs(10), async {
        tokio::join!(client, model(&model_server), mcp(&mcp_server));
    })
    .await
    .unwrap();
}
