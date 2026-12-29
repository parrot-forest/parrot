use async_trait::async_trait;
use parrot_agent_core::AgentValue;
use parrot_agent_mcp::*;
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};

// A separate language and process exercises the actual line protocol.
const SERVER: &str = r#"
import json,sys
def receive():
    msg=json.loads(input())
    assert msg["jsonrpc"]=="2.0"
    return msg
def send(**kw):
    print(json.dumps(dict(jsonrpc="2.0",**kw)),flush=True)
def respond(msg):
    assert msg["method"]=="tools/call"
    send(id=msg["id"],result=dict(content=[],structuredContent=msg["params"]["arguments"]))
init=receive()
assert init["method"]=="initialize"
send(id=init["id"],result=dict(protocolVersion=init["params"]["protocolVersion"],capabilities=dict(tools={}),serverInfo=dict(name="child",version="1")))
assert receive()["method"]=="notifications/initialized"
mode=sys.argv[1]
if mode=="reverse":
    requests=[receive() for i in range(32)]
    assert len(set(r["id"] for r in requests))==32
    send(method="notifications/progress",params=dict(progressToken=requests[0]["id"],progress=1))
    send(method="ping",id="server")
    assert receive()==dict(jsonrpc="2.0",id="server",result={})
    for r in reversed(requests):respond(r)
elif mode=="meter":
    a,b=receive(),receive()
    respond(b)
    respond(a)
elif mode=="shared":
    a,b=receive(),receive()
    send(method="notifications/progress",params=dict(progressToken=a["id"],progress=1))
    # Same ID as a client call, but this belongs to the server.
    sys.stdout.buffer.write(b'{"jsonrpc":"2.0","id":"1","method":"ping"}\n')
    sys.stdout.buffer.flush()
    assert receive()==dict(jsonrpc="2.0",id="1",result={})
    respond(b)
    respond(a)
elif mode=="late-shared":
    late=receive()
    send(method="notifications/progress",params=dict(progressToken=late["id"],progress=1))
    current=receive()
    sys.stdout.buffer.write(b'{"jsonrpc":"2.0","id":"1","result":{"content":[]}}\n')
    sys.stdout.buffer.flush()
    respond(current)
elif mode=="budget":
    receive()
    send(method="ping",id="peer")
    receive()
elif mode=="late":
    late=receive()
    send(method="notifications/progress",params=dict(progressToken=late["id"],progress=1))
    next_call=receive()
    respond(late)
    respond(next_call)
elif mode=="stall":
    for i in range(64):receive()
    send(method="notifications/progress",params=dict(progressToken="1",progress=1))
elif mode=="eof":
    receive()
    receive()
    sys.exit(0)
elif mode=="oversized":
    receive()
    print("x"*(8*1024*1024+1),flush=True)
input()
"#;

struct Observer(mpsc::Sender<()>);
#[async_trait]
impl McpPeerHandler for Observer {
    async fn notification(&self, method: &str, _: Value) {
        assert_eq!(method, "notifications/progress");
        self.0.send(()).await.unwrap();
    }
}

async fn setup(mode: &str) -> (Arc<JsonRpcStdioTransport>, mpsc::Receiver<()>) {
    let (tx, rx) = mpsc::channel(1);
    let program = if cfg!(windows) { "python" } else { "python3" };
    let transport = Arc::new(
        JsonRpcStdioTransport::spawn_with_handler(
            program,
            &["-I", "-u", "-c", SERVER, mode],
            Some(Arc::new(Observer(tx))),
        )
        .await
        .unwrap()
        .with_timeout(Duration::from_secs(8)),
    );
    let mut session = McpSession::new(transport.clone());
    session
        .initialize("2025-06-18", Default::default())
        .await
        .unwrap();
    (transport, rx)
}

async fn call(t: Arc<JsonRpcStdioTransport>, i: i64) -> Result<(), McpError> {
    let args = AgentValue::Map([("index".into(), AgentValue::Integer(i))].into());
    let response = t
        .request(McpRequest::ToolsCall {
            name: "echo".into(),
            arguments: args.clone(),
        })
        .await?;
    assert_eq!(
        response,
        McpResponse::ToolResult {
            content: vec![],
            structured: Some(args),
            is_error: false
        }
    );
    Ok(())
}

async fn wait_for_progress(rx: &mut mpsc::Receiver<()>) {
    timeout(Duration::from_secs(4), rx.recv())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_calls_reverse_order_and_interleaved_peer_messages() {
    let (t, mut rx) = setup("reverse").await;
    let calls: Vec<_> = (0..32).map(|i| tokio::spawn(call(t.clone(), i))).collect();
    wait_for_progress(&mut rx).await;
    for c in calls {
        c.await.unwrap().unwrap();
    }
    t.close().await.unwrap();
}

#[tokio::test]
async fn dropped_receiver_does_not_steal_the_next_reply() {
    let (t, mut rx) = setup("late").await;
    let late = tokio::spawn(call(t.clone(), 1));
    wait_for_progress(&mut rx).await;
    late.abort();
    assert!(late.await.unwrap_err().is_cancelled());
    call(t.clone(), 2).await.unwrap();
    t.close().await.unwrap();
}

#[tokio::test]
async fn bounded_pending_map_and_shutdown_wake_all_callers() {
    let (t, mut rx) = setup("stall").await;
    let calls: Vec<_> = (0..64).map(|i| tokio::spawn(call(t.clone(), i))).collect();
    wait_for_progress(&mut rx).await;
    assert!(matches!(
        call(t.clone(), 65).await,
        Err(McpError::Protocol(_))
    ));
    timeout(Duration::from_secs(2), t.close())
        .await
        .unwrap()
        .unwrap();
    for c in calls {
        assert_eq!(c.await.unwrap(), Err(McpError::OutcomeUnknown));
    }
    t.close().await.unwrap();
}

#[tokio::test]
async fn eof_classifies_inflight_reads_and_writes_independently() {
    let (t, _rx) = setup("eof").await;
    let (read, write) = tokio::join!(
        t.request(McpRequest::ToolsList { cursor: None }),
        call(t.clone(), 1)
    );
    assert_eq!(read, Err(McpError::Disconnected));
    assert_eq!(write, Err(McpError::OutcomeUnknown));
    t.close().await.unwrap();
}

#[tokio::test]
async fn unterminated_or_overlong_message_does_not_grow_without_bound() {
    let (t, _rx) = setup("oversized").await;
    assert_eq!(
        t.request(McpRequest::ToolsList { cursor: None }).await,
        Err(McpError::Disconnected)
    );
    t.close().await.unwrap();
}

#[tokio::test]
async fn metering_stdio_isolated_across_reordered_replies() {
    use parrot_agent_provider_api::RunUsage;
    let (t, _rx) = setup("meter").await;
    let budget = |max_bytes| {
        RunUsage::new(parrot_agent_core::UsageBudget {
            max_bytes,
            ..Default::default()
        })
    };
    let empty = budget(0);
    assert!(matches!(
        empty.scope(call(t.clone(), 0)).await,
        Err(McpError::Protocol(_))
    ));
    let small = budget(155);
    let normal = budget(4096);
    let (one, two) = tokio::join!(
        small.scope(call(t.clone(), 1)),
        normal.scope(call(t.clone(), 2))
    );
    assert_eq!(one, Err(McpError::OutcomeUnknown));
    two.unwrap();
    assert!(small.failure().is_some());
    assert!(normal.failure().is_none());
    assert!(small.totals().bytes > 0);
    assert!(normal.totals().bytes > small.totals().bytes);
    t.close().await.unwrap();
}

fn rates() -> McpSessionRates {
    McpSessionRates {
        per_call_micros: 7,
        per_byte_micros: 3,
    }
}

async fn shared_stdio(
    mode: &str,
    meter: McpSessionMeter,
) -> (Arc<JsonRpcStdioTransport>, mpsc::Receiver<()>) {
    let (tx, rx) = mpsc::channel(1);
    let program = if cfg!(windows) { "python" } else { "python3" };
    let transport = Arc::new(
        JsonRpcStdioTransport::spawn_metered(
            program,
            &["-I", "-u", "-c", SERVER, mode],
            Some(Arc::new(Observer(tx))),
            meter,
        )
        .await
        .unwrap()
        .with_timeout(Duration::from_secs(4)),
    );
    let startup = parrot_agent_provider_api::RunUsage::new(Default::default());
    let mut session = McpSession::new(transport.clone());
    startup
        .scope(session.initialize("2025-06-18", Default::default()))
        .await
        .unwrap();
    (transport, rx)
}

#[tokio::test]
async fn shared_meter_stdio_collision_reverse_and_callback_response() {
    use parrot_agent_provider_api::RunUsage;
    let meter = McpSessionMeter::new(Default::default(), rates());
    let (t, mut rx) = shared_stdio("shared", meter.clone()).await;
    assert_eq!(meter.totals(), Default::default());
    let a = RunUsage::new(Default::default());
    let b = RunUsage::new(Default::default());
    let (one, two) = tokio::join!(biased; a.scope(call(t.clone(),1)),b.scope(call(t.clone(),2)));
    one.unwrap();
    two.unwrap();
    wait_for_progress(&mut rx).await;
    let shared = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":\"1\",\"method\":\"ping\"}\n",
        "{\"id\":\"1\",\"jsonrpc\":\"2.0\",\"result\":{}}\n"
    )
    .len() as u64;
    assert_eq!(meter.totals().bytes, shared);
    assert_eq!(meter.totals().calls, 1);
    assert_eq!(meter.totals().cost_micros, 7 + 3 * shared);
    assert!(a.totals().bytes > b.totals().bytes);
    assert_eq!(a.totals().cost_micros + b.totals().cost_micros, 0);
    t.close().await.unwrap();
}

#[tokio::test]
async fn shared_meter_stdio_late_reply_after_drop_is_not_reassigned() {
    use parrot_agent_provider_api::RunUsage;
    let meter = McpSessionMeter::new(Default::default(), rates());
    let (t, mut rx) = shared_stdio("late-shared", meter.clone()).await;
    let a = RunUsage::new(Default::default());
    let b = RunUsage::new(Default::default());
    let late = tokio::spawn({
        let a = a.clone();
        let t = t.clone();
        async move { a.scope(call(t, 1)).await }
    });
    wait_for_progress(&mut rx).await;
    late.abort();
    assert!(late.await.unwrap_err().is_cancelled());
    let frozen = a.totals();
    b.scope(call(t.clone(), 2)).await.unwrap();
    assert_eq!(a.totals(), frozen);
    let n = b"{\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"content\":[]}}\n".len() as u64;
    assert_eq!(meter.totals().bytes, n);
    assert_eq!(meter.totals().calls, 0);
    assert_eq!(meter.totals().cost_micros, n * 3);
    t.close().await.unwrap();
}

#[tokio::test]
async fn shared_meter_stdio_denies_callback_and_preserves_unknown() {
    let meter = McpSessionMeter::new(
        parrot_agent_core::UsageBudget {
            max_calls: 0,
            ..Default::default()
        },
        rates(),
    );
    let (t, _rx) = shared_stdio("budget", meter.clone()).await;
    let run = parrot_agent_provider_api::RunUsage::new(Default::default());
    assert_eq!(
        run.scope(call(t.clone(), 1)).await,
        Err(McpError::OutcomeUnknown)
    );
    assert!(run.failure().is_none());
    assert_eq!(meter.totals(), Default::default());
    assert_eq!(
        meter.failure(),
        Some(parrot_agent_core::BudgetError::Exceeded("calls"))
    );
    t.close().await.unwrap();
    assert!(
        JsonRpcStdioTransport::spawn_metered("unused", &[], None, meter)
            .await
            .is_err()
    );
}
