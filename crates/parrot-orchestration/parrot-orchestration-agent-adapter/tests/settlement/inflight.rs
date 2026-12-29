//! A client can lose its reservation while a response is still on the wire.
use super::*;
use parrot_agent_mcp::{McpError, McpPeerHandler, McpRequest, McpTransport};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fenced;

#[async_trait::async_trait]
impl McpSettlementAuthority for Fenced {
    async fn confirmed(
        &self,
        r: &McpAccountRecord,
    ) -> Result<Option<McpSettlement>, parrot_orchestration_runtime::DurableError> {
        Ok(Some(McpSettlement {
            operation_id: r.operation_id.clone(),
            binding: r.binding,
            generation: r.generation,
            receipt_id: "original".into(),
            cumulative: r.totals,
            exhausted: false,
        }))
    }
}

type Ledger = McpSessionLedger<MemoryAtomicDurableStore>;

fn ledger(route: String) -> Arc<Ledger> {
    let account = McpAccount {
        scope: DurableNamespace::new("app", "rt", "tenant", "session"),
        principal: "owner".into(),
        route,
        tariff_version: "v1".into(),
        budget: Default::default(),
        rates: Default::default(),
    };
    Arc::new(Ledger::new(Arc::new(MemoryAtomicDurableStore::default()), account).unwrap())
}

async fn replace(ledger: &Arc<Ledger>) -> McpAccountRecord {
    let prior = ledger.inspect().await.unwrap().unwrap();
    let settled = ledger
        .reconcile(&prior.operation_id, &Fenced)
        .await
        .unwrap();
    let _replacement = ledger
        .open_billing_http(settled.revision, "new".into(), None)
        .await
        .unwrap();
    let current = ledger.inspect().await.unwrap().unwrap();
    assert_ne!(prior.operation_id, current.operation_id);
    assert_eq!(current.status, McpAccountStatus::Reserved);
    current
}

struct Handler(AtomicUsize);

#[async_trait::async_trait]
impl McpPeerHandler for Handler {
    async fn notification(&self, _: &str, _: serde_json::Value) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Copy)]
enum Phase {
    Initialized,
    Cursor,
    Callback,
    Reply,
}

async fn race(phase: Phase) {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ledger = ledger(format!("http://{}", socket.local_addr().unwrap()));
    let handler = Arc::new(Handler(AtomicUsize::new(0)));
    let transport = ledger
        .open_billing_http(0, "dispatch-only".into(), Some(handler.clone()))
        .await
        .unwrap();
    let client = async {
        let result = transport
            .request(McpRequest::Initialize {
                protocol_version: "2025-06-18".into(),
                capabilities: Default::default(),
            })
            .await;
        assert_eq!(result.unwrap_err(), McpError::OutcomeUnknown);
        assert_eq!(transport.close().await, Err(McpError::OutcomeUnknown));
    };
    let server = async {
        let (mut stream, _, msg) = dispatch::receive(&socket, "POST").await;
        assert_eq!(msg["method"], "initialize");
        let current = replace(&ledger).await;
        let (mime, data) = match phase {
            Phase::Initialized => ("application/json", serde_json::json!({
                "jsonrpc":"2.0", "id":msg["id"],
                "result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"fixture","version":"1"}}
            }).to_string()),
            Phase::Cursor => ("text/event-stream", "id: old\n\n".into()),
            Phase::Callback => ("text/event-stream", "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/message\",\"params\":{}}\n\n".into()),
            Phase::Reply => ("text/event-stream", "data: {\"jsonrpc\":\"2.0\",\"method\":\"ping\",\"id\":77}\n\n".into()),
        };
        stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",data.len()).as_bytes()).await.unwrap();
        current
    };
    let exchange = async {
        tokio::pin!(client);
        let current = tokio::select! {
            ready = server => ready,
            _ = &mut client => panic!("client finished before takeover"),
        };
        tokio::select! {
            biased;
            _ = socket.accept() => panic!("old owner sent another HTTP request"),
            _ = &mut client => (),
        }
        assert_eq!(
            handler.0.load(Ordering::SeqCst),
            0,
            "old owner invoked peer callback"
        );
        assert_eq!(ledger.inspect().await.unwrap(), Some(current));
    };
    tokio::time::timeout(Duration::from_secs(5), exchange)
        .await
        .unwrap();
}

#[tokio::test]
async fn takeover_before_initialized_notification() {
    race(Phase::Initialized).await
}

#[tokio::test]
async fn takeover_before_cursor_resume() {
    race(Phase::Cursor).await
}

#[tokio::test]
async fn takeover_before_peer_notification() {
    race(Phase::Callback).await
}

#[tokio::test]
async fn takeover_before_peer_reply() {
    race(Phase::Reply).await
}

async fn stdio_race(mode: &str) {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ledger = ledger(format!("http://{}", socket.local_addr().unwrap()));
    let handler = Arc::new(Handler(AtomicUsize::new(0)));
    // The side channel opens only after the child receives initialize.
    // Do not release its reply until the next reservation is durable.
    let child = r#"
import json, socket, sys
init=json.loads(input())
assert init["method"]=="initialize"
peer=socket.create_connection(("127.0.0.1",int(sys.argv[1])))
assert peer.recv(1)==b"x"
if sys.argv[2]=="callback":
    print(json.dumps(dict(jsonrpc="2.0",method="notifications/message",params={})),flush=True)
else:
    result=dict(protocolVersion="2025-06-18",capabilities={},serverInfo=dict(name="test",version="1"))
    print(json.dumps(dict(jsonrpc="2.0",id=init["id"],result=result)),flush=True)
peer.sendall(sys.stdin.buffer.readline())
"#;
    let program = if cfg!(windows) { "python" } else { "python3" };
    let transport = ledger
        .open_stdio(
            0,
            program,
            &[
                "-u",
                "-c",
                child,
                &socket.local_addr().unwrap().port().to_string(),
                mode,
            ],
            Some(handler.clone()),
        )
        .await
        .unwrap();
    let run = async {
        let response = transport
            .request(McpRequest::Initialize {
                protocol_version: "2025-06-18".into(),
                capabilities: Default::default(),
            })
            .await;
        assert_eq!(response.unwrap_err(), McpError::OutcomeUnknown);
        assert_eq!(transport.close().await, Err(McpError::OutcomeUnknown));
    };
    let takeover = async {
        let (mut signal, _) = socket.accept().await.unwrap();
        let current = replace(&ledger).await;
        signal.write_all(b"x").await.unwrap();
        let mut output = vec![];
        signal.read_to_end(&mut output).await.unwrap();
        assert!(output.is_empty(), "child received a stale protocol message");
        current
    };
    let (_, current) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run, takeover)
    })
    .await
    .unwrap();
    assert_eq!(handler.0.load(Ordering::SeqCst), 0);
    assert_eq!(ledger.inspect().await.unwrap(), Some(current));
}

#[tokio::test]
async fn takeover_before_stdio_writer() {
    stdio_race("writer").await;
}

#[tokio::test]
async fn takeover_before_stdio_callback() {
    stdio_race("callback").await;
}
