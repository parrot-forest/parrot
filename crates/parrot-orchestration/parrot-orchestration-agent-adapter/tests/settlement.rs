#![cfg(feature = "receipt-http")]

#[path = "settlement/dispatch.rs"]
mod dispatch;
#[path = "settlement/handoff.rs"]
mod handoff;
#[path = "settlement/inflight.rs"]
mod inflight;

use parrot_agent_core::{UsageBudget, UsageTotals};
use parrot_agent_provider_api::{ProviderError, Usage};
use parrot_agent_providers::*;
use parrot_orchestration_agent_adapter::{mcp_ledger::*, settlement::*};
use parrot_orchestration_runtime::{DurableNamespace, MemoryAtomicDurableStore};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn signer() -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[47; 32]).unwrap()
}
fn key() -> [u8; 32] {
    signer().public_key().as_ref().try_into().unwrap()
}
fn statement<T>(challenge: String, final_bill: T) -> SettlementStatement<T> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    SettlementStatement {
        challenge,
        signing_generation: 4,
        issued_unix_ms: now - 500,
        expires_unix_ms: now + 60_000,
        previous_writer_fenced: true,
        final_bill,
    }
}
async fn exchange<T>(
    server: &TcpListener,
    path: &str,
    get: impl std::future::Future<Output = T>,
    reply: impl FnOnce(String) -> (u16, Vec<u8>),
) -> T {
    let serve = async {
        let (mut stream, _) = server.accept().await.unwrap();
        let mut buf = Vec::new();
        while !buf.ends_with(b"\r\n\r\n") {
            assert!(stream.read_buf(&mut buf).await.unwrap() > 0 && buf.len() < 8192);
        }
        let req = String::from_utf8(buf).unwrap();
        assert!(req.starts_with(&format!("GET /v1/{path}/4 HTTP/1.1\r\n")));
        assert!(req.contains("authorization: Bearer read-only\r\n"));
        assert!(req.contains("cache-control: no-store\r\n"));
        assert!(!req.contains("private-"));
        let challenge = req
            .lines()
            .find_map(|l| l.strip_prefix("parrot-receipt-challenge: "))
            .unwrap();
        uuid::Uuid::parse_str(challenge).unwrap();
        let (status, body) = reply(challenge.into());
        stream
            .write_all(
                format!(
                    "HTTP/1.1 {status} response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        stream.write_all(&body).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(get, serve).0 })
        .await
        .unwrap()
}

#[tokio::test]
async fn mcp_requires_fresh_fenced_bill_and_settles_once() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let account = McpAccount {
        scope: DurableNamespace::new("app", "rt", "private-tenant", "private-session"),
        principal: "private-user".into(),
        route: url.clone(),
        tariff_version: "v1".into(),
        budget: UsageBudget::default(),
        rates: Default::default(),
    };
    let db = Arc::new(MemoryAtomicDurableStore::default());
    let original = Arc::new(McpSessionLedger::new(db.clone(), account.clone()).unwrap());
    drop(original.open_http(0, None, None).await.unwrap());
    drop(original);
    let ledger = McpSessionLedger::new(db, account).unwrap();
    let prior = ledger.inspect().await.unwrap().unwrap();
    let authority = HttpMcpSettlementAuthority::new(&url, "read-only", key(), 4).unwrap();
    let path = format!(
        "mcp-settlement/{}",
        HttpMcpSettlementAuthority::lookup_id(&prior).unwrap()
    );
    let bill = McpSettlement {
        operation_id: prior.operation_id.clone(),
        generation: prior.generation,
        binding: prior.binding,
        cumulative: UsageTotals {
            calls: 1,
            bytes: 15,
            cost_micros: 7,
            ..Default::default()
        },
        exhausted: false,
        receipt_id: "private-receipt".into(),
    };
    let reconcile = || ledger.reconcile(&prior.operation_id, &authority);
    for status in [202, 204, 404, 401, 403, 503] {
        assert!(exchange(&server, &path, reconcile(), |_| (status, vec![]))
            .await
            .is_err());
        assert_eq!(ledger.inspect().await.unwrap(), Some(prior.clone()));
    }
    let mut previous = None;
    for mode in [
        "save",
        "replay",
        "expired",
        "future",
        "too-long",
        "unfenced",
        "rotation",
        "session",
        "binding",
        "operation",
        "signature",
        "budget",
        "good",
    ] {
        let result = exchange(&server, &path, reconcile(), |nonce| {
            let mut stmt = statement(nonce, bill.clone());
            match mode {
                "save" => {
                    previous = Some(stmt.challenge.clone());
                    stmt.previous_writer_fenced = false;
                }
                "replay" => stmt.challenge = previous.take().unwrap(),
                "expired" => stmt.expires_unix_ms = stmt.issued_unix_ms,
                "future" => stmt.issued_unix_ms += 50_000,
                "too-long" => stmt.expires_unix_ms += 300_000,
                "unfenced" => stmt.previous_writer_fenced = false,
                "rotation" => stmt.signing_generation = 3,
                "session" => stmt.final_bill.generation += 1,
                "binding" => stmt.final_bill.binding[0] ^= 1,
                "operation" => stmt.final_bill.operation_id.push('x'),
                "budget" => stmt.final_bill.cumulative.calls = u64::MAX,
                _ => {}
            }
            let mut signature = signer()
                .sign(&stmt.signing_bytes().unwrap())
                .as_ref()
                .to_vec();
            if mode == "signature" {
                signature[0] ^= 1;
            }
            (
                200,
                serde_json::to_vec(&SignedSettlement {
                    statement: stmt,
                    signature,
                })
                .unwrap(),
            )
        })
        .await;
        if mode == "good" {
            let result = result.unwrap();
            assert_eq!(result.status, McpAccountStatus::Settled);
            assert_eq!(result.totals, bill.cumulative);
            drop(server);
            assert_eq!(reconcile().await.unwrap(), result);
            return;
        }
        assert!(result.is_err(), "{mode}");
        assert_eq!(ledger.inspect().await.unwrap(), Some(prior.clone()));
    }
    unreachable!();
}

#[test]
fn authority_configuration_fails_closed() {
    for url in [
        "http://example.com",
        "https://u:p@example.com",
        "https://example.com/?token=secret",
        "https://example.com/#x",
    ] {
        assert!(HttpProviderBillingAuthority::new(url, "token", key(), 1).is_err());
    }
    let base = "https://billing.example.com";
    assert!(HttpProviderBillingAuthority::new(base, "", key(), 1).is_err());
    assert!(HttpProviderBillingAuthority::new(base, "a\nb", key(), 1).is_err());
    assert!(HttpMcpSettlementAuthority::new(base, "token", [0; 32], 1).is_err());
    assert!(HttpMcpSettlementAuthority::new(base, "token", key(), 0).is_err());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn expired_mcp_invoice_cannot_release_reservation_after_lock_wait() {
    use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let db = sqlx::PgPool::connect(&url).await.unwrap();
    let app = uuid::Uuid::new_v4().to_string();
    let store = Arc::new(PostgresAtomicDurableStore::new(
        db.clone(),
        DurableNamespace::new(&app, "rt", "tenant", ""),
    ));
    store.migrate().await.unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let route = format!("http://{}", server.local_addr().unwrap());
    let account = McpAccount {
        scope: DurableNamespace::new(&app, "rt", "tenant", "shared"),
        principal: "customer".into(),
        route: route.clone(),
        tariff_version: "v1".into(),
        budget: UsageBudget::default(),
        rates: Default::default(),
    };
    let ledger = Arc::new(McpSessionLedger::new(store, account).unwrap());
    drop(ledger.open_http(0, None, None).await.unwrap());
    let prior = ledger.inspect().await.unwrap().unwrap();
    let authority = HttpMcpSettlementAuthority::new(&route, "read-only", key(), 4)
        .unwrap()
        .with_opaque_receipts();
    let id = prior.lookup_id().unwrap();
    let path = format!("mcp-charge/{id}");
    let bill = || McpCharge {
        lookup_id: id.clone(),
        receipt_id: "receipt".into(),
        cumulative: prior.totals,
        exhausted: false,
    };
    let reconcile = || ledger.reconcile(&prior.operation_id, &authority);
    let gate = if external_lock(&app) {
        None
    } else {
        let mut gate = db.begin().await.unwrap();
        sqlx::query("select 1 from orchestration_runs where application_id=$1 for update")
            .bind(&app)
            .fetch_one(&mut *gate)
            .await
            .unwrap();
        Some(gate)
    };
    let expiry = statement(String::new(), ()).issued_unix_ms + 1500;
    let reply = |challenge, expires| {
        let mut stmt = statement(challenge, bill());
        if expires {
            stmt.expires_unix_ms = expiry;
        }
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
    };
    let (attempt, ()) = tokio::join!(
        exchange(&server, &path, reconcile(), |nonce| reply(nonce, true)),
        release_after_expiry(&db, gate, expiry)
    );
    assert!(attempt.is_err(), "expired MCP bill accepted");
    assert_eq!(ledger.inspect().await.unwrap(), Some(prior.clone()));
    let done = exchange(&server, &path, reconcile(), |nonce| reply(nonce, false))
        .await
        .unwrap();
    assert_eq!(done.status, McpAccountStatus::Settled);
    assert_eq!(done.operation_id, prior.operation_id);
    assert_eq!(done.revision, prior.revision + 1);
    assert_eq!(reconcile().await.unwrap(), done);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn provider_lost_reply_is_reconciled_without_another_dispatch() {
    provider_lost_reply(false).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn expired_provider_invoice_cannot_release_reservation_after_lock_wait() {
    provider_lost_reply(true).await;
}

fn external_lock(scope: &str) -> bool {
    if std::env::var("PARROT_TEST_HANDOFF_ROLE").as_deref() != Ok("settlement-writer") {
        return false;
    }
    use std::io::Write;
    println!("SETTLEMENT_READY {scope}");
    std::io::stdout().flush().unwrap();
    let mut ack = String::new();
    std::io::stdin().read_line(&mut ack).unwrap();
    assert_eq!(ack.trim(), "locked");
    true
}

async fn release_after_expiry(
    db: &sqlx::PgPool,
    gate: Option<sqlx::Transaction<'_, sqlx::Postgres>>,
    expiry: u64,
) {
    let Some(mut gate) = gate else {
        use std::io::Write;
        println!("SETTLEMENT_EXPIRY {expiry}");
        std::io::stdout().flush().unwrap();
        return;
    };
    let pid: i32 = sqlx::query_scalar("select pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "select exists(select 1 from pg_stat_activity where $1=any(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(db)
            .await
            .unwrap();
            if blocked {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("settlement never reached the locked row");
    sqlx::query("select pg_sleep(greatest(0.0, $1::double precision / 1000 - extract(epoch from clock_timestamp())) + 0.01)")
        .bind(expiry as f64).execute(db).await.unwrap();
    gate.rollback().await.unwrap();
}

async fn provider_lost_reply(block: bool) {
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let db = sqlx::PgPool::connect(&url).await.unwrap();
    dispatch::prepare(&db).await;
    let scope = uuid::Uuid::new_v4().to_string();
    let provider = Arc::new(MockProvider::new("p"));
    provider.push_response(Err(ProviderError::Timeout));
    let create = |pool| {
        let registry = ProviderRegistry::default();
        registry.register(provider.clone()).unwrap();
        ProviderRouter::postgres(
            registry,
            RoutePolicy::default(),
            pool,
            &scope,
            UsageTotals {
                calls: 1,
                input_tokens: 100,
                output_tokens: 100,
                bytes: 4096,
                cost_micros: 100,
            },
        )
    };
    let router = create(db.clone())
        .await
        .unwrap()
        .for_run("private-tenant", "app", "run")
        .unwrap();
    let request = text_request("private-id", "private-prompt");
    assert!(router.complete(request.clone()).await.is_err());
    drop(router);
    let fresh = create(sqlx::PgPool::connect(&url).await.unwrap())
        .await
        .unwrap()
        .for_run("private-tenant", "app", "run")
        .unwrap();
    let prior = fresh.provider_attempt("private-id").await.unwrap().unwrap();
    assert_eq!(prior.state, ProviderBillingState::Pending);
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = HttpProviderBillingAuthority::new(
        &format!("http://{}", server.local_addr().unwrap()),
        "read-only",
        key(),
        4,
    )
    .unwrap();
    let path = format!(
        "provider-bill/{}",
        HttpProviderBillingAuthority::lookup_id(&prior.key).unwrap()
    );
    let reconcile = || fresh.reconcile_provider_bill("private-id", &authority);
    let bill = ProviderBill {
        key: prior.key.clone(),
        receipt: "private-invoice".into(),
        usage: Usage {
            output_tokens: 2,
            estimated_cost_micros: 41,
            ..Default::default()
        },
    };
    if block {
        let remote = external_lock(&scope);
        let mut tx = db.begin().await.unwrap();
        let allocated: serde_json::Value = sqlx::query_scalar(if remote {
            "select allocated from parrot_provider_budgets where scope=$1"
        } else {
            "select allocated from parrot_provider_budgets where scope=$1 for update"
        })
        .bind(&scope)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let gate = if remote {
            tx.rollback().await.unwrap();
            None
        } else {
            Some(tx)
        };
        let expiry = statement(String::new(), ()).issued_unix_ms + 1500;
        let call = exchange(&server, &path, reconcile(), |nonce| {
            let mut stmt = statement(nonce, bill.clone());
            stmt.expires_unix_ms = expiry;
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
        });
        let (attempt, ()) = tokio::join!(call, release_after_expiry(&db, gate, expiry));
        assert!(
            matches!(attempt, Err(ProviderError::OutcomeUnknown { .. })),
            "expired bill: {attempt:?}"
        );
        assert_eq!(
            fresh.provider_attempt("private-id").await.unwrap(),
            Some(prior.clone())
        );
        let unchanged: serde_json::Value =
            sqlx::query_scalar("select allocated from parrot_provider_budgets where scope=$1")
                .bind(&scope)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(unchanged, allocated);
    }
    for mode in [
        "missing",
        "tenant",
        "provider",
        "attempt",
        "generation",
        "tamper",
        "good",
    ] {
        let result = exchange(&server, &path, reconcile(), |nonce| {
            let mut stmt = statement(nonce, bill.clone());
            match mode {
                "missing" => return (404, vec![]),
                "tenant" => stmt.final_bill.key.tenant.push('x'),
                "provider" => stmt.final_bill.key.provider.push('x'),
                "attempt" => stmt.final_bill.key.attempt += 1,
                "generation" => stmt.signing_generation += 1,
                _ => {}
            }
            let signature = signer()
                .sign(&stmt.signing_bytes().unwrap())
                .as_ref()
                .to_vec();
            if mode == "tamper" {
                stmt.final_bill.usage.estimated_cost_micros = 0;
            }
            (
                200,
                serde_json::to_vec(&SignedSettlement {
                    statement: stmt,
                    signature,
                })
                .unwrap(),
            )
        })
        .await;
        if mode == "good" {
            let result = result.unwrap();
            assert_eq!(
                result.state,
                ProviderBillingState::Verified {
                    receipt: bill.receipt.clone()
                }
            );
            assert_eq!(result.charged().unwrap().cost_micros, 41);
            assert_eq!(reconcile().await.unwrap(), result);
        } else {
            assert!(
                matches!(result, Err(ProviderError::OutcomeUnknown { .. })),
                "{mode}: {result:?}"
            );
            assert_eq!(
                fresh.provider_attempt("private-id").await.unwrap(),
                Some(prior.clone())
            );
        }
    }
    assert!(fresh.complete(request).await.is_err());
    assert_eq!(provider.call_count(), 1);
}
