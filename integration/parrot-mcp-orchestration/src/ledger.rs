use super::*;
use async_trait::async_trait;
use parrot_agent_core::{UsageBudget, UsageTotals};
use parrot_agent_mcp::{McpError, McpSession, McpSessionRates, McpTransport};
use parrot_orchestration_agent_adapter::mcp_ledger::*;
use parrot_orchestration_durable::FileDurableServiceStore;
use parrot_orchestration_runtime::{DurableError, DurableNamespace, MemoryAtomicDurableStore};
use serde_json::{json, Value};
use std::{path::Path, time::Duration};

fn account(route: &str) -> McpAccount {
    McpAccount {
        scope: DurableNamespace::new("decision", "test", "tenant-a", "customer-facts"),
        principal: "worker".into(),
        route: route.into(),
        tariff_version: "2026".into(),
        budget: UsageBudget {
            max_calls: 3,
            ..Default::default()
        },
        rates: McpSessionRates {
            per_call_micros: 7,
            per_byte_micros: 2,
        },
    }
}

fn open(root: &Path, endpoint: &str) -> Arc<McpSessionLedger<FileDurableServiceStore>> {
    let policy = account(endpoint);
    let store = Arc::new(FileDurableServiceStore::new_scoped(root, &policy.scope));
    Arc::new(McpSessionLedger::new(store, policy).unwrap())
}

struct Receipt(&'static str);

#[derive(Default)]
struct FaultStore {
    inner: MemoryAtomicDurableStore,
    broken: AtomicBool,
    last: std::sync::Mutex<Option<RunCheckpoint>>,
    rollback: std::sync::Mutex<Option<RunCheckpoint>>,
    missing: AtomicBool,
    commits: AtomicUsize,
}

use parrot_orchestration_core::OrchestrationEvent;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, EventStore, RunCheckpoint,
};

#[async_trait]
impl AtomicDurableStore for FaultStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        self.inner.commit(request).await?;
        self.commits.fetch_add(1, Ordering::SeqCst);
        Err(DurableError::Unknown {
            operation_id: "session".into(),
            reason: "lost acknowledgement".into(),
        })
    }
}

#[async_trait]
impl CheckpointStore for FaultStore {
    async fn load(&self, key: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        if self.missing.load(Ordering::SeqCst) {
            return Ok(None);
        }
        if let Some(old) = self.rollback.lock().unwrap().clone() {
            return Ok(Some(old));
        }
        let loaded = self.inner.load(key).await?;
        *self.last.lock().unwrap() = loaded.clone();
        Ok(loaded)
    }
    async fn save(&self, _: RunCheckpoint) -> Result<(), DurableError> {
        panic!("unconditional write")
    }
}

#[async_trait]
impl EventStore for FaultStore {
    async fn read(&self, key: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        let mut events = self.inner.read(key).await?;
        if self.broken.load(Ordering::SeqCst) {
            events.last_mut().unwrap().payload = None;
        }
        Ok(events)
    }
    async fn append(&self, _: OrchestrationEvent) -> Result<(), DurableError> {
        panic!("non-atomic event")
    }
}

#[tokio::test]
async fn ledger_old_or_missing_checkpoint_cannot_hide_a_newer_audit_event() {
    let store = Arc::new(FaultStore::default());
    let policy = account("http://127.0.0.1:1/rpc");
    let ledger = Arc::new(McpSessionLedger::new(store.clone(), policy).unwrap());
    let first = ledger.open_http(0, None, None).await.unwrap();
    first.close().await.unwrap();
    let checkpoint = store.last.lock().unwrap().clone().unwrap();
    let _second = ledger.open_http(2, None, None).await.unwrap();
    *store.rollback.lock().unwrap() = Some(checkpoint);
    assert!(
        ledger.inspect().await.is_err(),
        "stale settled state hid an active owner"
    );
    store.missing.store(true, Ordering::SeqCst);
    assert!(
        ledger.inspect().await.is_err(),
        "missing checkpoint hid an active owner"
    );
}

#[tokio::test]
async fn ledger_lost_commit_ack_and_corrupt_audit() {
    let store = Arc::new(FaultStore::default());
    let ledger =
        Arc::new(McpSessionLedger::new(store.clone(), account("http://127.0.0.1:1/rpc")).unwrap());
    let t = ledger.open_http(0, None, None).await.unwrap();
    t.close().await.unwrap();
    assert_eq!(store.commits.load(Ordering::SeqCst), 2);
    store.broken.store(true, Ordering::SeqCst);
    assert!(ledger.inspect().await.is_err());
    assert!(ledger.open_http(2, None, None).await.is_err());
    store.broken.store(false, Ordering::SeqCst);
    let record = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(record.status, McpAccountStatus::Settled);
    assert_eq!(record.revision, 2);
}

#[tokio::test]
async fn ledger_cancel_after_send_holds_reservation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let route = format!("http://{}/rpc", listener.local_addr().unwrap());
    let ledger = Arc::new(
        McpSessionLedger::new(
            Arc::new(MemoryAtomicDurableStore::default()),
            account(&route),
        )
        .unwrap(),
    );
    let t = Arc::new(ledger.open_http(0, None, None).await.unwrap());
    let request = tokio::spawn({
        let t = t.clone();
        async move {
            McpSession::new(t)
                .initialize("2025-06-18", Default::default())
                .await
        }
    });
    let mut stream = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap()
        .0;
    let sent = read_body(&mut stream).await.unwrap().len() as u64;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(t.reconnect().await, Err(McpError::OutcomeUnknown));
    assert_eq!(t.close().await, Err(McpError::OutcomeUnknown));
    let record = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(record.status, McpAccountStatus::Reserved);
    assert_eq!(record.totals.bytes, sent);
    assert_eq!(record.totals.calls, 1);
    assert!(ledger.open_http(record.revision, None, None).await.is_err());
}

#[tokio::test]
async fn ledger_stdio_closes_once_and_account_restores() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path(), "stdio:billing:v1");
    let program = if cfg!(windows) { "python" } else { "python3" };
    let child = r#"
import json
init=json.loads(input())
print(json.dumps(dict(jsonrpc="2.0",id=init["id"],result=dict(protocolVersion=init["params"]["protocolVersion"],capabilities=dict(tools={}),serverInfo=dict(name="child",version="1")))),flush=True)
assert json.loads(input())["method"]=="notifications/initialized"
msg=json.loads(input())
print(json.dumps(dict(jsonrpc="2.0",id="1",method="ping")),flush=True)
assert json.loads(input())["result"]=={}
print(json.dumps(dict(jsonrpc="2.0",id=msg["id"],result=dict(content=[]))),flush=True)
input()
"#;
    let transport = ledger
        .open_stdio(0, program, &["-I", "-u", "-c", child], None)
        .await
        .unwrap();
    let mut session = McpSession::new(transport);
    session
        .initialize("2025-06-18", Default::default())
        .await
        .unwrap();
    session
        .call_tool("price", AgentValue::Map(Default::default()))
        .await
        .unwrap();
    session.close().await.unwrap();
    let next = open(dir.path(), "stdio:billing:v1");
    let record = next.inspect().await.unwrap().unwrap();
    assert_eq!(record.status, McpAccountStatus::Settled);
    assert_eq!(record.totals.calls, 3);
    assert_eq!(record.totals.cost_micros, record.totals.bytes * 2 + 21);
}
#[async_trait]
impl McpSettlementAuthority for Receipt {
    async fn confirmed(&self, r: &McpAccountRecord) -> Result<Option<McpSettlement>, DurableError> {
        let mut s = McpSettlement {
            binding: r.binding,
            operation_id: r.operation_id.clone(),
            generation: r.generation,
            receipt_id: "receipt-1".into(),
            cumulative: r.totals,
            exhausted: false,
        };
        match self.0 {
            "unknown" => return Ok(None),
            "foreign" => s.binding[0] ^= 1,
            "old" => s.generation -= 1,
            "operation" => s.operation_id.push('x'),
            "lower" => s.cumulative.bytes -= 1,
            "excess" => s.cumulative.calls = u64::MAX,
            "empty" => s.receipt_id.clear(),
            "confirmed" => {}
            _ => panic!(),
        }
        Ok(Some(s))
    }
}

#[tokio::test]
async fn ledger_competing_owners_fencing_and_policy_drift() {
    let store = Arc::new(MemoryAtomicDurableStore::default());
    let policy = account("http://127.0.0.1:1/mcp");
    let connect = |p| Arc::new(McpSessionLedger::new(store.clone(), p).unwrap());
    let a = connect(policy.clone());
    let b = connect(policy.clone());
    let (x, y) = tokio::join!(a.open_http(0, None, None), b.open_http(0, None, None));
    assert_ne!(x.is_ok(), y.is_ok());
    let old = x.or(y).unwrap();
    let current = a.inspect().await.unwrap().unwrap();
    for i in 0..5 {
        let mut drift = policy.clone();
        match i {
            0 => drift.principal = "other".into(),
            1 => drift.route.push('2'),
            2 => drift.tariff_version = "2027".into(),
            3 => drift.rates.per_call_micros += 1,
            _ => drift.budget.max_calls += 1,
        }
        assert!(connect(drift).inspect().await.is_err());
    }
    let mut foreign = policy;
    foreign.scope.tenant_id = "tenant-b".into();
    assert!(connect(foreign).inspect().await.unwrap().is_none());
    let op = &current.operation_id;
    let (l, r) = tokio::join!(
        a.reconcile(op, &Receipt("confirmed")),
        b.reconcile(op, &Receipt("confirmed"))
    );
    let settled = l.unwrap();
    assert_eq!(settled, r.unwrap());
    assert_eq!(settled.revision, 2);
    assert!(a.open_http(current.revision, None, None).await.is_err());
    let fresh = b.open_http(settled.revision, None, None).await.unwrap();
    assert!(matches!(
        old.reconnect().await,
        Err(McpError::OutcomeUnknown)
    ));
    assert!(matches!(old.close().await, Err(McpError::OutcomeUnknown)));
    assert!(a.reconcile(op, &Receipt("confirmed")).await.is_err());
    fresh.close().await.unwrap();
    fresh.close().await.unwrap();
    let final_state = b.inspect().await.unwrap().unwrap();
    assert_eq!(final_state.revision, 4);
    assert_eq!(final_state.status, McpAccountStatus::Settled);
}

#[tokio::test]
async fn ledger_fenced_connection_cannot_delete_a_reassigned_session() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let route = format!("http://{}/rpc", listener.local_addr().unwrap());
    let old = open(dir.path(), &route);
    let client = Arc::new(old.open_http(0, None, None).await.unwrap());
    let mut session = McpSession::new(client.clone());
    let server = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let message: Value =
            serde_json::from_slice(&read_body(&mut stream).await.unwrap()).unwrap();
        assert_eq!(message["method"], "initialize");
        let body = json!({"jsonrpc":"2.0","id":message["id"],"result":{
            "protocolVersion":"2025-06-18","capabilities":{"tools":{}},
            "serverInfo":{"name":"test","version":"1"}
        }})
        .to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: reused\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(), body
        );
        stream.write_all(reply.as_bytes()).await.unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        let message: Value =
            serde_json::from_slice(&read_body(&mut stream).await.unwrap()).unwrap();
        assert_eq!(message["method"], "notifications/initialized");
        stream
            .write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    };
    let ((), init) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(server, session.initialize("2025-06-18", Default::default()))
    })
    .await
    .unwrap();
    init.unwrap();
    let next = open(dir.path(), &route);
    let previous = next.inspect().await.unwrap().unwrap();
    let settled = next
        .reconcile(&previous.operation_id, &Receipt("confirmed"))
        .await
        .unwrap();
    let current = next.open_http(settled.revision, None, None).await.unwrap();
    let reserved = next.inspect().await.unwrap().unwrap();
    let close = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            result = session.close() => result,
            _ = listener.accept() => panic!("fenced owner sent a network request during close"),
        }
    })
    .await
    .unwrap();
    assert_eq!(close, Err(McpError::OutcomeUnknown));
    assert_eq!(client.close().await, Err(McpError::OutcomeUnknown));
    assert_eq!(next.inspect().await.unwrap().unwrap(), reserved);
    current.close().await.unwrap();
}

async fn serve(listener: &TcpListener) -> u64 {
    let mut n = 0;
    for method in ["initialize", "notifications/initialized", "tools/call"] {
        let (mut stream, _) = listener.accept().await.unwrap();
        let body = read_body(&mut stream).await.unwrap();
        n += body.len();
        let msg: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(msg["method"], method);
        let result = match method {
            "initialize" => {
                json!({"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"test","version":"1"}})
            }
            "tools/call" => json!({"content":[]}),
            _ => {
                stream
                    .write_all(
                        b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                continue;
            }
        };
        let bytes = json!({"jsonrpc":"2.0","id":msg["id"],"result":result})
            .to_string()
            .into_bytes();
        n += bytes.len();
        send_body(&mut stream, bytes).await;
    }
    n as u64
}

#[tokio::test]
async fn ledger_process_exit_preserves_unsettled_usage_and_remaining_quota() {
    const ROOT: &str = "PARROT_MCP_LEDGER_TEST_DIR";
    const URL: &str = "PARROT_MCP_LEDGER_URL";
    if let Some(dir) = std::env::var_os(ROOT) {
        let ledger = open(Path::new(&dir), &std::env::var(URL).unwrap());
        let transport = ledger.open_http(0, None, None).await.unwrap();
        let mut session = McpSession::new(transport);
        session
            .initialize("2025-06-18", Default::default())
            .await
            .unwrap();
        session
            .call_tool("price", AgentValue::Map(Default::default()))
            .await
            .unwrap();
        std::process::exit(74);
    }
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/rpc", listener.local_addr().unwrap());
    let child = async {
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ledger::ledger_process_exit_preserves_unsettled_usage_and_remaining_quota",
                "--nocapture",
            ])
            .env(ROOT, dir.path())
            .env(URL, &url)
            .kill_on_drop(true)
            .output()
            .await
            .unwrap()
    };
    let (out, bytes) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(child, serve(&listener))
    })
    .await
    .unwrap();
    assert_eq!(
        out.status.code(),
        Some(74),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let ledger = open(dir.path(), &url);
    let record = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(record.status, McpAccountStatus::Reserved);
    assert_eq!(
        record.totals,
        UsageTotals {
            calls: 2,
            bytes,
            cost_micros: 14 + bytes * 2,
            ..Default::default()
        }
    );
    assert!(matches!(
        ledger.open_http(record.revision, None, None).await,
        Err(DurableError::Unknown { .. })
    ));
    for invalid in [
        "unknown",
        "foreign",
        "old",
        "operation",
        "lower",
        "excess",
        "empty",
    ] {
        assert!(ledger
            .reconcile(&record.operation_id, &Receipt(invalid))
            .await
            .is_err());
        assert_eq!(ledger.inspect().await.unwrap().as_ref(), Some(&record));
    }
    let settled = ledger
        .reconcile(&record.operation_id, &Receipt("confirmed"))
        .await
        .unwrap();
    assert_eq!(
        settled,
        ledger
            .reconcile(&record.operation_id, &Receipt("unknown"))
            .await
            .unwrap()
    );
    assert_eq!(settled.status, McpAccountStatus::Settled);
    assert_eq!(settled.receipt_id.as_deref(), Some("receipt-1"));
    assert!(
        tokio::time::timeout(Duration::from_millis(80), listener.accept())
            .await
            .is_err()
    );

    let next = open(dir.path(), &url);
    let connection = next.open_http(settled.revision, None, None).await.unwrap();
    let mut session = McpSession::new(connection);
    let server = async {
        for method in ["initialize", "notifications/initialized"] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let msg: Value =
                serde_json::from_slice(&read_body(&mut stream).await.unwrap()).unwrap();
            assert_eq!(msg["method"], method);
            if method == "initialize" {
                send_body(&mut stream,json!({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"test","version":"1"}}}).to_string().into_bytes()).await;
            } else {
                stream
                    .write_all(
                        b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
            }
        }
    };
    let ((), init) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(server, session.initialize("2025-06-18", Default::default()))
    })
    .await
    .unwrap();
    init.unwrap();
    assert!(matches!(
        session
            .call_tool("price", AgentValue::Map(Default::default()))
            .await,
        Err(McpError::Protocol(_))
    ));
    session.close().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(80), listener.accept())
            .await
            .is_err()
    );
    let final_state = next.inspect().await.unwrap().unwrap();
    assert_eq!(final_state.status, McpAccountStatus::Exhausted);
    assert_eq!(final_state.totals.calls, 3);
    assert!(matches!(
        next.open_http(final_state.revision, None, None).await,
        Err(DurableError::Fenced)
    ));
}
