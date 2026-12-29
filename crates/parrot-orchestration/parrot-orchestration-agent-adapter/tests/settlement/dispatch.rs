use super::*;
use parrot_agent_mcp::{McpError, McpRequest, McpTransport};
use parrot_agent_provider_api::ProviderCapabilities;
use tokio::net::TcpStream;

fn gateway(url: &str) -> HttpProvider {
    HttpProvider::native("gateway", url, "dispatch-only")
        .unwrap()
        .gateway(
            "private-tenant",
            Arc::new(JsonLinesGateway),
            ProviderCapabilities {
                text_input: true,
                text_output: true,
                streaming: true,
                ..Default::default()
            },
        )
        .unwrap()
}

#[tokio::test]
async fn receipt_headers_require_opt_in_and_reservation() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    let reg = ProviderRegistry::default();
    assert!(reg
        .register_billing_gateway(HttpProvider::native("vendor", &url, "token").unwrap())
        .is_err());
    reg.register_billing_gateway(gateway(&url)).unwrap();
    let router = ProviderRouter::new(reg.clone(), Default::default());
    let req = text_request("req", "prompt");
    assert!(router.complete(req.clone()).await.is_err());
    assert!(reg
        .get("gateway")
        .unwrap()
        .complete(req.clone())
        .await
        .is_err());
    let plain = ProviderRegistry::default();
    plain.register(Arc::new(gateway(&url))).unwrap();
    let router = ProviderRouter::new(plain, Default::default());
    let server = async {
        let (_, id, _) = receive(&socket, "POST").await;
        assert!(id.is_none());
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(router.complete(req), server)
    })
    .await
    .unwrap();
    assert!(result.is_err());
}

async fn billing_router(db: &sqlx::PgPool, scope: &str, url: &str) -> ProviderRouter {
    let registry = ProviderRegistry::default();
    registry.register_billing_gateway(gateway(url)).unwrap();
    let policy = RoutePolicy {
        budget: UsageBudget {
            max_cost_micros: 100,
            ..Default::default()
        },
        ..Default::default()
    };
    ProviderRouter::postgres(
        registry,
        policy,
        db.clone(),
        scope,
        UsageTotals {
            calls: 1,
            input_tokens: 100,
            output_tokens: 100,
            bytes: 4096,
            cost_micros: 100,
        },
    )
    .await
    .unwrap()
    .for_run("private-tenant", "app", "run")
    .unwrap()
}

async fn confirm(
    server: &TcpListener,
    router: &ProviderRouter,
    auth: &HttpProviderBillingAuthority,
    bill: ProviderCharge,
) -> Result<ProviderAttempt, ProviderError> {
    exchange(
        server,
        &format!("provider-charge/{}", bill.lookup_id),
        router.reconcile_provider_bill("one", auth),
        |challenge| {
            let stmt = statement(challenge, bill);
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
    .await
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn successful_inference_holds_budget_until_independent_confirmation() {
    let mut db =
        sqlx::PgPool::connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
            .await
            .unwrap();
    prepare(&db).await;
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let scope = uuid::Uuid::new_v4().to_string();
    let mut router = billing_router(&db, &scope, &url).await;
    let mode = std::env::var("PARROT_TEST_PROVIDER_PROMOTION").ok();
    let request = text_request("one", "hello");
    let serve = async {
        let (mut stream, id, _) = receive(&server, "POST").await;
        let body = serde_json::to_vec(&MockProvider::response(&request, "ok", "gateway")).unwrap();
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        stream.write_all(&body).await.unwrap();
        id.unwrap()
    };
    let (result, id) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(router.complete(request.clone()), serve)
    })
    .await
    .unwrap();
    let mut usage = result.unwrap().usage;
    let record = router.provider_attempt("one").await.unwrap().unwrap();
    assert_eq!(record.state, ProviderBillingState::Pending);
    assert_eq!(record.usage, usage);
    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(2),
            router.complete(text_request("two", "new"))
        )
        .await
        .unwrap(),
        Err(RouteError::Provider(ProviderError::BudgetExceeded(_)))
    ));
    assert!(router.provider_attempt("two").await.unwrap().is_none());
    let auth = HttpProviderBillingAuthority::new(&url, "read-only", key(), 4)
        .unwrap()
        .with_opaque_receipts();
    usage.estimated_cost_micros = 42;
    assert_eq!(record.key.lookup_id().unwrap(), id);
    let bill = || ProviderCharge {
        lookup_id: id.clone(),
        receipt: "paid".into(),
        usage: usage.clone(),
    };
    let result = if let Some(mode) = mode {
        promotion_step("PROVIDER_READY", "post");
        let ambiguous = confirm(&server, &router, &auth, bill()).await;
        assert!(
            matches!(&ambiguous, Err(ProviderError::OutcomeUnknown { request_id, provider_id })
            if request_id == "one" && provider_id == "gateway"),
            "{ambiguous:?}"
        );
        drop(router);
        drop(db);
        promotion_step("PROVIDER_UNKNOWN", "recover");
        db = sqlx::PgPool::connect(&std::env::var("PARROT_TEST_STANDBY_URL").unwrap())
            .await
            .unwrap();
        router = billing_router(&db, &scope, &url).await;
        let latest = router.provider_attempt("one").await.unwrap().unwrap();
        assert_eq!(latest.key, record.key);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(2), router.complete(request.clone()))
                .await
                .unwrap(),
            Err(RouteError::Provider(ProviderError::OutcomeUnknown { .. }))
        ));
        match mode.as_str() {
            "retained" => {
                assert!(matches!(
                    latest.state,
                    ProviderBillingState::Verified { .. }
                ));
                latest
            }
            "absent" => {
                assert_eq!(latest, record);
                assert!(matches!(
                    router.complete(text_request("two", "new")).await,
                    Err(RouteError::Provider(ProviderError::BudgetExceeded(_)))
                ));
                confirm(&server, &router, &auth, bill()).await.unwrap()
            }
            _ => panic!("unrecognized promotion mode"),
        }
    } else {
        confirm(&server, &router, &auth, bill()).await.unwrap()
    };
    assert!(matches!(
        &result.state,
        ProviderBillingState::Verified { receipt } if receipt == "paid"
    ));
    assert_eq!(result.usage, usage);
    assert_eq!(
        router.durable_usage_for("gateway", "mock").await.unwrap(),
        Some(result.charged().unwrap())
    );
    // Replay must return the durable result without opening another HTTP connection.
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(2),
            router.reconcile_provider_bill("one", &auth)
        )
        .await
        .unwrap()
        .unwrap(),
        result
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
    let allocated: i64 = sqlx::query_scalar(
        "select (allocated->>'cost_micros')::bigint from parrot_provider_budgets where scope=$1",
    )
    .bind(&scope)
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(allocated, 42);
    println!("PROVIDER_SETTLED");
}

fn promotion_step(marker: &str, expected: &str) {
    use std::io::Write;
    println!("{marker}");
    std::io::stdout().flush().unwrap();
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line.trim(), expected);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn provider_dispatch_links_stream_and_unary_to_independent_bills() {
    let db = sqlx::PgPool::connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    prepare(&db).await;
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    let reg = ProviderRegistry::default();
    reg.register_billing_gateway(gateway(&url)).unwrap();
    let router = ProviderRouter::postgres(
        reg,
        Default::default(),
        db,
        &uuid::Uuid::new_v4().to_string(),
        UsageTotals {
            calls: 1,
            input_tokens: 100,
            output_tokens: 100,
            bytes: 4096,
            cost_micros: 100,
        },
    )
    .await
    .unwrap()
    .for_run("private-tenant", "app", "run")
    .unwrap();
    let server = async {
        let mut ids = std::collections::HashMap::new();
        for _ in 0..2 {
            let (_, id, msg) = receive(&socket, "POST").await;
            let req = msg["request"]["request_id"].as_str().unwrap();
            assert_eq!(msg["stream"].as_bool().unwrap_or(false), req == "stream");
            assert!(ids.insert(req.to_owned(), id.unwrap()).is_none());
        }
        ids
    };
    let (one, two, ids) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            router.complete(text_request("unary", "a")),
            router.stream(text_request("stream", "b")),
            server
        )
    })
    .await
    .unwrap();
    assert!(one.is_err() && two.is_err());
    assert_ne!(ids["stream"], ids["unary"]);
    let auth = HttpProviderBillingAuthority::new(&url, "read-only", key(), 4)
        .unwrap()
        .with_opaque_receipts();
    for (request, other) in [("unary", "stream"), ("stream", "unary")] {
        let prior = router.provider_attempt(request).await.unwrap().unwrap();
        assert_eq!(prior.state, ProviderBillingState::Pending);
        assert_eq!(prior.key.lookup_id().unwrap(), ids[request]);
        let path = format!("provider-charge/{}", ids[request]);
        for target in [other, request] {
            let outcome = exchange(
                &socket,
                &path,
                router.reconcile_provider_bill(request, &auth),
                |nonce| {
                    let stmt = statement(
                        nonce,
                        ProviderCharge {
                            lookup_id: ids[target].clone(),
                            receipt: format!("receipt-{target}"),
                            usage: Usage {
                                estimated_cost_micros: 27,
                                ..Default::default()
                            },
                        },
                    );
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
            if request == target {
                assert!(matches!(
                    outcome.unwrap().state,
                    ProviderBillingState::Verified { .. }
                ));
            } else {
                assert!(matches!(outcome, Err(ProviderError::OutcomeUnknown { .. })));
                assert_eq!(
                    router.provider_attempt(request).await.unwrap(),
                    Some(prior.clone())
                );
            }
        }
    }
    let actual = router
        .durable_usage_for("gateway", "mock")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((actual.calls, actual.cost_micros), (2, 54));
}

pub(super) async fn prepare(db: &sqlx::PgPool) {
    let mut tx = db.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(2608727)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(PROVIDER_USAGE_SCHEMA)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

pub(super) async fn receive(
    server: &TcpListener,
    method: &str,
) -> (TcpStream, Option<String>, serde_json::Value) {
    let (mut stream, _) = server.accept().await.unwrap();
    let mut buf = vec![];
    while !buf.ends_with(b"\r\n\r\n") {
        buf.push(stream.read_u8().await.unwrap());
        assert!(buf.len() < 8192);
    }
    let headers = String::from_utf8(buf).unwrap();
    assert!(headers.starts_with(method));
    assert!(headers.contains("authorization: Bearer dispatch-only\r\n"));
    let ids: Vec<_> = headers
        .lines()
        .filter_map(|l| l.strip_prefix("parrot-receipt-id: "))
        .collect();
    assert!(ids.len() <= 1);
    if let Some(id) = ids.first() {
        assert_eq!(id.len(), 64);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
    }
    let len = headers
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .unwrap_or("0")
        .parse::<usize>()
        .unwrap();
    let mut body = vec![0; len];
    stream.read_exact(&mut body).await.unwrap();
    let msg = if len == 0 {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&body).unwrap()
    };
    (stream, ids.first().map(|s| s.to_string()), msg)
}

#[tokio::test]
async fn mcp_uses_one_opaque_id_through_close_and_waits_for_bill() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let route = format!("http://{}", socket.local_addr().unwrap());
    let account = McpAccount {
        scope: DurableNamespace::new("a", "rt", "private-tenant", "private-session"),
        principal: "private-user".into(),
        route: route.clone(),
        tariff_version: "v1".into(),
        budget: Default::default(),
        rates: Default::default(),
    };
    let ledger = Arc::new(
        McpSessionLedger::new(Arc::new(MemoryAtomicDurableStore::default()), account).unwrap(),
    );
    assert!(ledger
        .open_billing_http(0, String::new(), None)
        .await
        .is_err());
    assert!(ledger.inspect().await.unwrap().is_none());
    let session = ledger
        .open_billing_http(0, "dispatch-only".into(), None)
        .await
        .unwrap();
    let run = async {
        session
            .request(McpRequest::Initialize {
                protocol_version: "2025-06-18".into(),
                capabilities: Default::default(),
            })
            .await
            .unwrap();
        assert!(matches!(
            session.close().await,
            Err(McpError::OutcomeUnknown)
        ));
    };
    let serve = async {
        let (mut init, id, msg) = receive(&socket, "POST").await;
        assert_eq!(msg["method"], "initialize");
        let response=serde_json::json!({"jsonrpc":"2.0","id":msg["id"],"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"gateway","version":"1"}}}).to_string();
        init.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: svc\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",response.len()).as_bytes()).await.unwrap();
        for method in ["POST", "DELETE"] {
            let (mut stream, actual, _) = receive(&socket, method).await;
            assert_eq!(actual, id);
            stream
                .write_all(
                    b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        }
        id.unwrap()
    };
    let (_, id) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(run, serve) })
        .await
        .unwrap();
    let prior = ledger.inspect().await.unwrap().unwrap();
    assert_eq!(prior.status, McpAccountStatus::Reserved);
    assert_eq!(prior.lookup_id().unwrap(), id);
    assert!(ledger
        .open_billing_http(prior.revision, "dispatch-only".into(), None)
        .await
        .is_err());
    let auth = HttpMcpSettlementAuthority::new(&route, "read-only", key(), 4)
        .unwrap()
        .with_opaque_receipts();
    let path = format!("mcp-charge/{id}");
    for expected in ["a".repeat(64), id.clone()] {
        let receipt = exchange(
            &socket,
            &path,
            ledger.reconcile(&prior.operation_id, &auth),
            |nonce| {
                let stmt = statement(
                    nonce,
                    McpCharge {
                        lookup_id: expected.clone(),
                        receipt_id: "end".into(),
                        exhausted: false,
                        cumulative: UsageTotals {
                            calls: 10,
                            bytes: 8192,
                            cost_micros: 5,
                            ..Default::default()
                        },
                    },
                );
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
        if expected == id {
            assert_eq!(receipt.unwrap().status, McpAccountStatus::Settled);
        } else {
            assert!(receipt.is_err());
            assert_eq!(ledger.inspect().await.unwrap(), Some(prior.clone()));
        }
    }
}
