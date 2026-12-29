use async_trait::async_trait;
use parrot_agent_core::AgentValue;
use parrot_agent_mcp::*;
use parrot_agent_provider_api::RunUsage;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{net::TcpListener, sync::Notify, time::timeout};

const LIMIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    armed: AtomicBool,
    entered: Notify,
    resume: Notify,
}

#[async_trait]
impl McpSessionGuard for Gate {
    async fn check(&self) -> Result<(), McpError> {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        Ok(())
    }
}

fn initialize() -> McpRequest {
    McpRequest::Initialize {
        protocol_version: "2025-06-18".into(),
        capabilities: Default::default(),
    }
}

// The next valid call returns the number of unwanted frames observed before it.
const SERVER: &str = r#"
import json
init=json.loads(input())
print(json.dumps(dict(jsonrpc="2.0",id=init["id"],result=dict(protocolVersion=init["params"]["protocolVersion"],capabilities=dict(tools={}),serverInfo=dict(name="child",version="1")))),flush=True)
assert json.loads(input())["method"]=="notifications/initialized"
count=0
while True:
    msg=json.loads(input())
    if msg["method"]=="tools/call":
        print(json.dumps(dict(jsonrpc="2.0",id=msg["id"],result=dict(content=[],structuredContent=dict(count=count)))),flush=True)
        if msg["params"]["name"]=="probe":
            break
    count+=1
input()
"#;

fn tool(name: &str) -> McpRequest {
    McpRequest::ToolsCall {
        name: name.into(),
        arguments: AgentValue::Map(Default::default()),
    }
}

async fn stdio_case(notify: bool, cancel: bool) {
    let gate = Arc::new(Gate::default());
    let meter = McpSessionMeter::new(Default::default(), Default::default());
    let program = if cfg!(windows) { "python" } else { "python3" };
    let transport = Arc::new(
        JsonRpcStdioTransport::spawn_guarded(
            program,
            &["-I", "-u", "-c", SERVER],
            None,
            meter,
            gate.clone(),
        )
        .await
        .unwrap()
        .with_timeout(LIMIT),
    );
    transport.request(initialize()).await.unwrap();
    let run = RunUsage::new(Default::default());
    gate.armed.store(true, Ordering::SeqCst);
    let task = tokio::spawn({
        let run = run.clone();
        let t = transport.clone();
        async move {
            run.scope(async {
                if notify {
                    t.notify(McpNotification::Cancelled {
                        request_id: "old".into(),
                    })
                    .await
                } else {
                    t.request(tool("old")).await.map(|_| ())
                }
            })
            .await
        }
    });
    timeout(LIMIT, gate.entered.notified()).await.unwrap();
    let reserved = run.totals();
    assert!(reserved.bytes > 0);
    let result = if cancel {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        gate.resume.notify_one();
        None
    } else {
        run.seal();
        gate.resume.notify_one();
        Some(timeout(LIMIT, task).await.unwrap().unwrap())
    };
    let response = transport.request(tool("probe")).await.unwrap();
    transport.close().await.unwrap();
    let McpResponse::ToolResult { structured, .. } = response else {
        panic!("missing probe")
    };
    assert_eq!(
        structured,
        Some(AgentValue::Map(
            [("count".into(), AgentValue::Integer(0))].into()
        ))
    );
    if let Some(result) = result {
        assert!(matches!(result, Err(McpError::Protocol(_))), "{result:?}");
    }
    assert_eq!(run.totals(), reserved);
}

#[tokio::test]
async fn queued_notification_dropped_before_write() {
    stdio_case(true, true).await;
}

#[tokio::test]
async fn queued_notification_checks_run_after_guard() {
    stdio_case(true, false).await;
}

#[tokio::test]
async fn queued_tool_checks_run_after_guard() {
    stdio_case(false, false).await;
}

#[tokio::test]
async fn queued_tool_dropped_before_write() {
    stdio_case(false, true).await;
}

async fn http_case(seal_session: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate = Arc::new(Gate::default());
    let meter = McpSessionMeter::new(Default::default(), Default::default());
    let t =
        StreamableHttpTransport::new(&format!("http://{}", listener.local_addr().unwrap()), None)
            .unwrap()
            .with_session_meter(meter.clone())
            .with_session_guard(gate.clone());
    let run = RunUsage::new(Default::default());
    gate.armed.store(true, Ordering::SeqCst);
    let task = tokio::spawn({
        let run = run.clone();
        async move { run.scope(t.request(initialize())).await }
    });
    timeout(LIMIT, gate.entered.notified()).await.unwrap();
    let reserved = run.totals();
    assert!(reserved.bytes > 0);
    if seal_session {
        meter.seal();
    } else {
        run.seal();
    }
    gate.resume.notify_one();
    tokio::select! {
        _ = listener.accept() => panic!("HTTP request dispatched after seal"),
        result = timeout(LIMIT, task) => assert!(matches!(result.unwrap().unwrap(),Err(McpError::Protocol(_)))),
    }
    assert_eq!(run.totals(), reserved);
}

#[tokio::test]
async fn queued_http_checks_run_after_guard() {
    http_case(false).await;
}

#[tokio::test]
async fn queued_http_checks_session_after_guard() {
    http_case(true).await;
}
