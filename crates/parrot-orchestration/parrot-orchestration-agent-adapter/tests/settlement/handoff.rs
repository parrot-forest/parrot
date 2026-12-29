//! The controller keeps the original client alive across remote settlement.
use super::*;
use parrot_agent_core::AgentValue;
use parrot_agent_mcp::{McpError, McpRequest, McpSession, McpSessionRates, McpTransport};
use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
use parrot_orchestration_runtime::DurableError;
use std::io::Write;

type Ledger = McpSessionLedger<PostgresAtomicDurableStore>;

async fn serve(socket: &TcpListener, lookup: &str) {
    for method in ["initialize", "notifications/initialized", "tools/call"] {
        let (mut stream, id, msg) = dispatch::receive(socket, "POST").await;
        assert_eq!(id.as_deref(), Some(lookup));
        assert_eq!(msg["method"], method);
        let result = match method {
            "initialize" => serde_json::json!({"protocolVersion":"2025-06-18",
                "capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}}),
            "tools/call" => serde_json::json!({"content":[]}),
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
        let body = serde_json::json!({"jsonrpc":"2.0","id":msg["id"],"result":result}).to_string();
        stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: shared\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    }
}

async fn owner(ledger: Arc<Ledger>, socket: TcpListener, local: Option<McpAccount>) {
    let transport = ledger
        .open_billing_http(0, "dispatch-only".into(), None)
        .await
        .unwrap();
    let id = ledger
        .inspect()
        .await
        .unwrap()
        .unwrap()
        .lookup_id()
        .unwrap();
    let mut session = McpSession::new(transport);
    let call = async {
        session
            .initialize("2025-06-18", Default::default())
            .await
            .unwrap();
        session
            .call_tool("write", AgentValue::Map(Default::default()))
            .await
            .unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(serve(&socket, &id), call)
    })
    .await
    .unwrap();
    let before = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(before.totals.calls, 2);
    assert_eq!(before.revision, 3);
    if let Some(account) = local {
        takeover(account, &id, false).await;
    } else {
        println!("MCP_READY {} {}", socket.local_addr().unwrap().port(), id);
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "resume");
    }
    let current = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(current.status, McpAccountStatus::Exhausted);
    assert_ne!(before.operation_id, current.operation_id);
    assert_eq!(before.totals, current.totals);
    let stale = async {
        assert_eq!(
            session
                .call_tool("write", AgentValue::Map(Default::default()))
                .await,
            Err(McpError::OutcomeUnknown)
        );
        assert_eq!(session.close().await, Err(McpError::OutcomeUnknown));
    };
    tokio::select! {
        biased;
        _ = socket.accept() => panic!("unexpected stale POST or DELETE"),
        _ = stale => (),
    }
    assert_eq!(ledger.inspect().await.unwrap(), Some(current));
    println!("MCP_STALE_REJECTED");
}

async fn settle(
    ledger: &Ledger,
    prior: &McpAccountRecord,
    exhausted: bool,
) -> Result<McpAccountRecord, DurableError> {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = HttpMcpSettlementAuthority::new(
        &format!("http://{}", socket.local_addr().unwrap()),
        "read-only",
        key(),
        4,
    )
    .unwrap()
    .with_opaque_receipts();
    let lookup = prior.lookup_id().unwrap();
    for scenario in ["old-key", "not-fenced", "confirmed"] {
        let response = exchange(
            &socket,
            &format!("mcp-charge/{lookup}"),
            ledger.reconcile(&prior.operation_id, &authority),
            |nonce| {
                let mut stmt = statement(
                    nonce,
                    McpCharge {
                        lookup_id: lookup.clone(),
                        receipt_id: format!("bill-{}", prior.generation),
                        cumulative: prior.totals,
                        exhausted,
                    },
                );
                if scenario == "old-key" {
                    stmt.signing_generation = 3;
                }
                stmt.previous_writer_fenced = scenario != "not-fenced";
                let signature = signer()
                    .sign(&stmt.signing_bytes().unwrap())
                    .as_ref()
                    .to_vec();
                (
                    200,
                    serde_json::to_vec(&SignedSettlement {
                        statement: stmt,
                        signature,
                    })
                    .unwrap(),
                )
            },
        )
        .await;
        if scenario == "confirmed" {
            let receipt = response?;
            assert_eq!(receipt.totals, prior.totals);
            assert_eq!(
                receipt,
                ledger
                    .reconcile(&prior.operation_id, &authority)
                    .await
                    .unwrap()
            );
            return Ok(receipt);
        }
        assert!(response.is_err());
        assert_eq!(ledger.inspect().await.unwrap().as_ref(), Some(prior));
    }
    unreachable!()
}

struct NoNewBill;

#[async_trait::async_trait]
impl McpSettlementAuthority for NoNewBill {
    async fn confirmed(&self, _: &McpAccountRecord) -> Result<Option<McpSettlement>, DurableError> {
        panic!("a committed settlement must replay without consulting the gateway")
    }
}

async fn takeover(mut account: McpAccount, lookup: &str, interrupted: bool) {
    let store = connect(&account.scope.application_id).await;
    let ledger = Arc::new(Ledger::new(store.clone(), account.clone()).unwrap());
    account.principal = "other".into();
    assert!(Ledger::new(store, account)
        .unwrap()
        .inspect()
        .await
        .is_err());
    let prior = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(prior.lookup_id().unwrap(), lookup);
    assert_eq!(prior.generation, 1);
    assert_eq!(prior.totals.calls, 2);
    assert!(prior.totals.bytes > 0);
    assert_eq!(prior.totals.cost_micros, 14 + 2 * prior.totals.bytes);
    let settled = if prior.status == McpAccountStatus::Settled {
        assert!(!interrupted);
        assert_eq!(prior.revision, 4);
        let replay = ledger
            .reconcile(&prior.operation_id, &NoNewBill)
            .await
            .unwrap();
        assert_eq!(replay, prior);
        println!("MCP_REPLAYED_RECEIPT");
        replay
    } else {
        assert_eq!(prior.status, McpAccountStatus::Reserved);
        assert_eq!(prior.revision, 3);
        assert!(matches!(
            ledger.open_http(prior.revision, None, None).await,
            Err(DurableError::Unknown { .. })
        ));
        let result = settle(&ledger, &prior, false).await;
        if interrupted {
            assert!(matches!(
                result,
                Err(DurableError::Unknown { operation_id, .. }) if operation_id == prior.operation_id
            ));
            println!("MCP_SETTLEMENT_UNKNOWN {lookup}");
            return;
        }
        println!("MCP_RECONCILED_RESERVATION");
        result.unwrap()
    };
    assert_eq!(settled.receipt_id.as_deref(), Some("bill-1"));
    assert_eq!(settled.status, McpAccountStatus::Settled);
    let new = ledger
        .open_billing_http(settled.revision, "rotated".into(), None)
        .await
        .unwrap();
    let request = McpRequest::Initialize {
        protocol_version: "2025-06-18".into(),
        capabilities: Default::default(),
    };
    assert!(matches!(new.request(request).await,Err(McpError::Protocol(e)) if e.contains("calls")));
    assert_eq!(new.close().await, Err(McpError::OutcomeUnknown));
    let reserved = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(reserved.status, McpAccountStatus::Reserved);
    assert_eq!(reserved.totals, prior.totals);
    assert_ne!(reserved.lookup_id().unwrap(), lookup);
    let result = settle(&ledger, &reserved, true).await.unwrap();
    assert_eq!(result.status, McpAccountStatus::Exhausted);
    assert_eq!((result.generation, result.revision), (5, 6));
    assert!(matches!(
        ledger.open_http(6, None, None).await,
        Err(DurableError::Fenced)
    ));
    println!(
        "MCP_RECOVERED {} {} {}",
        result.totals.calls, result.totals.bytes, result.totals.cost_micros
    );
}

async fn connect(app: &str) -> Arc<PostgresAtomicDurableStore> {
    // Bound the read-back when the controller stops the primary during COMMIT.
    let db = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    Arc::new(PostgresAtomicDurableStore::new(
        db,
        DurableNamespace::new(app, "rt", "tenant", ""),
    ))
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL or tools/orchestration_postgres_handoff.py --case mcp"]
async fn shared_mcp_session() {
    let role = std::env::var("PARROT_TEST_HANDOFF_ROLE").unwrap_or_else(|_| "local".into());
    let app = if role == "local" {
        uuid::Uuid::new_v4().to_string()
    } else {
        std::env::var("PARROT_TEST_HANDOFF_APP").unwrap()
    };
    let (listener, port, lookup) = match role.as_str() {
        "owner" | "local" => {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            (Some(listener), port, String::new())
        }
        "takeover" | "lost-settlement" => {
            let mut line = String::new();
            std::io::stdin().read_line(&mut line).unwrap();
            let (port, id) = line.trim().split_once(' ').unwrap();
            (None, port.parse::<u16>().unwrap(), id.to_string())
        }
        _ => panic!("unexpected role"),
    };
    let account = McpAccount {
        scope: DurableNamespace::new(&app, "rt", "tenant", "shared"),
        principal: "customer".into(),
        route: format!("http://127.0.0.1:{port}"),
        tariff_version: "v1".into(),
        budget: UsageBudget {
            max_calls: 2,
            ..Default::default()
        },
        rates: McpSessionRates {
            per_call_micros: 7,
            per_byte_micros: 2,
        },
    };
    if let Some(listener) = listener {
        let store = connect(&app).await;
        store.migrate().await.unwrap();
        let ledger = Arc::new(Ledger::new(store, account.clone()).unwrap());
        owner(ledger, listener, (role == "local").then_some(account)).await;
    } else {
        takeover(account, &lookup, role == "lost-settlement").await;
    }
}
