#![cfg(feature = "postgres")]

use async_trait::async_trait;
use parrot_agent_core::{UsageBudget, UsageTotals};
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError, ProviderEvent,
    RunUsage, Usage,
};
use parrot_agent_providers::*;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::{sync::Arc, time::Duration};

async fn database() -> PgPool {
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(2608727)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(PROVIDER_USAGE_SCHEMA)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    pool
}

async fn scope(pool: &PgPool) -> String {
    sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(pool)
        .await
        .unwrap()
}

fn hold() -> UsageTotals {
    UsageTotals {
        calls: 1,
        input_tokens: 20,
        output_tokens: 10,
        bytes: 1024,
        cost_micros: 100,
    }
}
fn policy(n: u64) -> RoutePolicy {
    RoutePolicy {
        budget: UsageBudget {
            max_calls: n,
            max_cost_micros: 100,
            ..Default::default()
        },
        ..Default::default()
    }
}
async fn open(db: &PgPool, s: &str, providers: Vec<Arc<dyn Provider>>, n: u64) -> ProviderRouter {
    let registry = ProviderRegistry::default();
    for p in providers {
        registry.register(p).unwrap();
    }
    ProviderRouter::postgres(registry, policy(n), db.clone(), s, hold())
        .await
        .unwrap()
}
fn bind(root: &ProviderRouter) -> ProviderRouter {
    root.for_run("t", "a", "r").unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires PostgreSQL"]
async fn independent_pools_share_limits_and_reject_duplicate_dispatch() {
    let pool = database().await;
    let s = scope(&pool).await;
    let p = Arc::new(MockProvider::new("p"));
    let left = open(&pool, &s, vec![p.clone()], 3).await;
    let right = open(&database().await, &s, vec![p.clone()], 3).await;
    let request = text_request("same", "private-prompt");
    assert!(left.complete(request.clone()).await.is_err());
    assert!(ProviderRouter::postgres(
        ProviderRegistry::default(),
        policy(4),
        pool.clone(),
        &s,
        hold()
    )
    .await
    .is_err());
    let a = bind(&left);
    let b = bind(&right);
    let (one, two) = tokio::join!(a.complete(request.clone()), b.complete(request.clone()));
    assert_ne!(one.is_ok(), two.is_ok());
    assert!(a.complete(text_request("same", "changed")).await.is_err());
    assert!(a.stream(request.clone()).await.is_err());
    assert_eq!(p.call_count(), 1);
    let other = right.for_run("t2", "a", "r").unwrap();
    other.complete(request.clone()).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..12 {
        let client = if i % 2 == 0 { a.clone() } else { b.clone() };
        tasks.spawn(async move {
            client
                .complete(text_request(format!("next-{i}"), "x"))
                .await
        });
    }
    let mut count = 0;
    while let Some(task) = tasks.join_next().await {
        match task.unwrap() {
            Ok(_) => count += 1,
            Err(RouteError::Provider(ProviderError::BudgetExceeded(_))) => {}
            result => panic!("{result:?}"),
        }
    }
    assert_eq!(count, 1);
    assert_eq!(p.call_count(), 3);
    assert_eq!(
        b.durable_usage_for("p", "mock")
            .await
            .unwrap()
            .unwrap()
            .calls,
        2
    );
    assert_eq!(
        other
            .durable_usage_for("p", "mock")
            .await
            .unwrap()
            .unwrap()
            .calls,
        1
    );
    assert!(other
        .durable_usage_for("p", "other")
        .await
        .unwrap()
        .is_none());
    let leaked:bool=sqlx::query_scalar("select exists(select from parrot_provider_attempts where scope=$1 and record::text like '%private-prompt%')").bind(&s).fetch_one(&pool).await.unwrap();
    assert!(!leaked);
}

struct Source(Option<ProviderBill>);
#[async_trait]
impl ProviderBillingAuthority for Source {
    async fn lookup(&self, _: &ProviderAttemptKey) -> Result<Option<ProviderBill>, ProviderError> {
        Ok(self.0.clone())
    }
}

async fn check_receipt_binding(verified: bool, replacement: Option<Vec<u8>>) {
    let pool = database().await;
    let s = scope(&pool).await;
    let p = Arc::new(MockProvider::new("p"));
    let router = bind(&open(&pool, &s, vec![p.clone()], 3).await);
    let request = text_request("invoice", "x");
    router.complete(request.clone()).await.unwrap();
    if verified {
        let attempt = router.provider_attempt("invoice").await.unwrap().unwrap();
        let bill = ProviderBill {
            key: attempt.key,
            receipt: "invoice-1".into(),
            usage: attempt.usage,
        };
        router
            .reconcile_provider_bill("invoice", &Source(Some(bill)))
            .await
            .unwrap();
    }
    let changed = sqlx::query("update parrot_provider_attempts set receipt=$2 where scope=$1")
        .bind(&s)
        .bind(replacement)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    let reader = bind(&open(&database().await, &s, vec![p.clone()], 3).await);
    assert!(matches!(
        reader.provider_attempt("invoice").await,
        Err(ProviderError::Protocol(_))
    ));
    assert!(matches!(
        reader
            .reconcile_provider_bill("invoice", &Source(None))
            .await,
        Err(ProviderError::Protocol(_))
    ));
    assert!(matches!(
        reader.complete(request).await,
        Err(RouteError::Provider(ProviderError::Protocol(_)))
    ));
    assert_eq!(p.call_count(), 1);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn receipt_binding_rejects_missing_verified_receipt() {
    check_receipt_binding(true, None).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn receipt_binding_rejects_wrong_verified_receipt() {
    check_receipt_binding(true, Some(vec![7; 32])).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn receipt_binding_rejects_receipt_on_unverified_attempt() {
    check_receipt_binding(false, Some(vec![8; 32])).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn retry_is_bound_to_the_actual_provider_and_receipts_are_unique() {
    let pool = database().await;
    let s = scope(&pool).await;
    let a = Arc::new(MockProvider::new("a"));
    let b = Arc::new(MockProvider::new("b"));
    let req = text_request("retry", "x");
    a.push_response(Err(ProviderError::NotDispatched("offline".into())));
    let mut response = MockProvider::response(&req, "ok", "b");
    response.usage.output_tokens = 7;
    b.push_response(Ok(response));
    let r = bind(&open(&pool, &s, vec![a.clone(), b.clone()], 6).await);
    r.complete(req.clone()).await.unwrap();
    let first = r.provider_attempt("retry").await.unwrap().unwrap();
    assert_eq!(first.key.attempt, 2);
    assert_eq!(first.key.provider, "b");
    assert_eq!(first.state, ProviderBillingState::Reported);
    assert_eq!(
        r.durable_usage_for("a", "mock")
            .await
            .unwrap()
            .unwrap()
            .calls,
        1
    );
    assert_eq!(
        r.durable_usage_for("b", "mock")
            .await
            .unwrap()
            .unwrap()
            .output_tokens,
        7
    );
    let mut bill = ProviderBill {
        key: first.key.clone(),
        receipt: "invoice-1".into(),
        usage: first.usage.clone(),
    };
    bill.usage.output_tokens = 6;
    assert!(r
        .reconcile_provider_bill("retry", &Source(Some(bill.clone())))
        .await
        .is_err());
    bill.usage.output_tokens = 7;
    bill.key.tenant = "other".into();
    assert!(r
        .reconcile_provider_bill("retry", &Source(Some(bill.clone())))
        .await
        .is_err());
    bill.key = first.key;
    let verified = r
        .reconcile_provider_bill("retry", &Source(Some(bill.clone())))
        .await
        .unwrap();
    assert_eq!(
        r.reconcile_provider_bill("retry", &Source(None))
            .await
            .unwrap(),
        verified
    );
    assert!(r.complete(req).await.is_err());
    assert_eq!(a.call_count(), 1);
    let resumed = bind(&open(&pool, &s, vec![b.clone()], 6).await);
    resumed.complete(text_request("second", "x")).await.unwrap();
    bill.key = resumed
        .provider_attempt("second")
        .await
        .unwrap()
        .unwrap()
        .key;
    assert!(resumed
        .reconcile_provider_bill("second", &Source(Some(bill)))
        .await
        .is_err());
    assert_eq!(
        resumed
            .provider_attempt("second")
            .await
            .unwrap()
            .unwrap()
            .state,
        ProviderBillingState::Reported
    );
    assert_eq!(b.call_count(), 2);
}

struct Streaming(ProviderCapabilities, Option<Arc<tokio::sync::Notify>>);
#[async_trait]
impl Provider for Streaming {
    fn id(&self) -> &str {
        "p"
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.0
    }
    fn input_byte_reservation(&self, _: &ModelRequest) -> Result<u64, ProviderError> {
        Ok(10)
    }
    async fn complete(&self, _: ModelRequest) -> Result<ModelResponse, ProviderError> {
        unreachable!()
    }
    async fn stream_into(
        &self,
        r: ModelRequest,
        tx: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let mut u = Usage {
            output_tokens: 3,
            estimated_cost_micros: 4,
            ..Default::default()
        };
        tx.send(ProviderEvent::Usage(u.clone())).await.unwrap();
        if r.request_id == "drop" {
            return std::future::pending().await;
        }
        if let Some(gate) = &self.1 {
            gate.notified().await;
        }
        match r.request_id.as_str() {
            "late-delta" => {
                tx.send(ProviderEvent::Delta {
                    request_id: r.request_id.clone(),
                    content: parrot_agent_core::ContentPart::Text {
                        text: "late".into(),
                    },
                })
                .await
                .unwrap();
            }
            "late-completion" => {}
            id => {
                if id == "late-usage" {
                    u.output_tokens = 4;
                }
                tx.send(ProviderEvent::Usage(u.clone())).await.unwrap();
            }
        }
        let mut response = MockProvider::response(&r, "ok", "p");
        u.output_tokens = match r.request_id.as_str() {
            "backwards" => 1,
            "excess" => 11,
            _ => 5,
        };
        u.output_bytes = 9;
        response.usage = u;
        tx.send(ProviderEvent::Completed(response)).await.unwrap();
        Ok(())
    }
}
fn streaming() -> Arc<dyn Provider> {
    gated_stream(None)
}

fn gated_stream(gate: Option<Arc<tokio::sync::Notify>>) -> Arc<dyn Provider> {
    Arc::new(Streaming(
        ProviderCapabilities {
            streaming: true,
            text_input: true,
            ..Default::default()
        },
        gate,
    ))
}

struct RacingBills(tokio::sync::Barrier);

async fn check_late_frame(id: &'static str) {
    let pool = database().await;
    let s = scope(&pool).await;
    let gate = (id == "late-delta").then(|| Arc::new(tokio::sync::Notify::new()));
    let writer = bind(&open(&pool, &s, vec![gated_stream(gate.clone())], 3).await);
    let reader = bind(&open(&database().await, &s, vec![], 3).await);
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let producer = tokio::spawn(async move { writer.stream_into(text_request(id, "x"), tx).await });
    let first = if gate.is_some() {
        rx.recv().await
    } else {
        None
    };
    let prior = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(row) = reader.provider_attempt(id).await.unwrap() {
                let ready = match id {
                    "late-usage" => row.usage.output_tokens == 4,
                    "late-completion" => row.state == ProviderBillingState::Reported,
                    _ => row.usage.output_tokens == 3,
                };
                if ready {
                    break row;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stream did not reach the expected billing state");
    let authority = Source(Some(ProviderBill {
        key: prior.key,
        receipt: format!("receipt-{id}"),
        usage: prior.usage,
    }));
    let settled = tokio::time::timeout(
        Duration::from_secs(5),
        reader.reconcile_provider_bill(id, &authority),
    )
    .await
    .expect("backpressure must not hold the billing lock")
    .unwrap();
    let delivered = if let Some(gate) = gate {
        gate.notify_one();
        first
    } else {
        rx.recv().await
    };
    assert!(matches!(delivered, Some(ProviderEvent::Usage(u)) if u.output_tokens == 3));
    let late = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap();
    assert!(
        late.is_none(),
        "{id} frame after bill verification: {late:?}"
    );
    assert!(matches!(producer.await.unwrap(),
        Err(RouteError::Provider(ProviderError::OutcomeUnknown { request_id, .. })) if request_id == id
    ));
    assert_eq!(reader.provider_attempt(id).await.unwrap(), Some(settled));
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn verified_bill_fences_late_delta() {
    check_late_frame("late-delta").await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn verified_bill_fences_buffered_usage() {
    check_late_frame("late-usage").await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn verified_bill_fences_buffered_completion() {
    check_late_frame("late-completion").await;
}

#[async_trait]
impl ProviderBillingAuthority for RacingBills {
    async fn lookup(
        &self,
        key: &ProviderAttemptKey,
    ) -> Result<Option<ProviderBill>, ProviderError> {
        let leader = self.0.wait().await.is_leader();
        Ok(Some(ProviderBill {
            key: key.clone(),
            receipt: format!("receipt-{leader}"),
            usage: Usage {
                output_tokens: 7,
                estimated_cost_micros: 8,
                ..Default::default()
            },
        }))
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn competing_reconciliation_fences_late_stream_and_commits_once() {
    let pool = database().await;
    let s = scope(&pool).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let r = bind(&open(&pool, &s, vec![gated_stream(Some(gate.clone()))], 3).await);
    let a = bind(&open(&database().await, &s, vec![streaming()], 3).await);
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let producer = tokio::spawn(async move { r.stream_into(text_request("race", "x"), tx).await });
    assert!(matches!(rx.recv().await, Some(ProviderEvent::Usage(_))));
    let bills = RacingBills(tokio::sync::Barrier::new(2));
    let (left, right) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            a.reconcile_provider_bill("race", &bills),
            a.reconcile_provider_bill("race", &bills)
        )
    })
    .await
    .unwrap();
    assert_ne!(left.is_ok(), right.is_ok());
    let verified = left.or(right).unwrap();
    gate.notify_one();
    assert!(matches!(
        producer.await.unwrap(),
        Err(RouteError::Provider(ProviderError::OutcomeUnknown { .. }))
    ));
    assert!(rx.recv().await.is_none());
    assert_eq!(a.provider_attempt("race").await.unwrap().unwrap(), verified);
    let allocated: sqlx::types::Json<UsageTotals> =
        sqlx::query_scalar("select allocated from parrot_provider_budgets where scope=$1")
            .bind(&s)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(allocated.0, verified.charged().unwrap());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn stream_exit_keeps_reservation_until_independent_bill() {
    const ENV: &str = "PARROT_ROUTER_BILLING_CHILD";
    let pool = database().await;
    if let Ok(s) = std::env::var(ENV) {
        let r = bind(&open(&pool, &s, vec![streaming()], 4).await);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        tokio::select! {
            value=rx.recv()=>assert!(matches!(value,Some(ProviderEvent::Usage(_)))),
            _=r.stream_into(text_request("drop","x"),tx)=>panic!("expected a pending stream")
        }
        std::process::exit(78);
    }
    let s = scope(&pool).await;
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "stream_exit_keeps_reservation_until_independent_bill",
        ])
        .env(ENV, &s)
        .status()
        .unwrap();
    assert_eq!(result.code(), Some(78));
    let r = bind(&open(&pool, &s, vec![streaming()], 4).await);
    let pending = r.provider_attempt("drop").await.unwrap().unwrap();
    assert_eq!(pending.state, ProviderBillingState::Pending);
    assert_eq!(pending.usage.output_tokens, 3);
    assert_eq!(pending.charged().unwrap().bytes, 10);
    assert!(matches!(
        r.stream(text_request("drop", "x")).await,
        Err(RouteError::Provider(ProviderError::OutcomeUnknown { .. }))
    ));
    assert!(matches!(
        r.stream(text_request("other", "x")).await,
        Err(RouteError::Provider(ProviderError::BudgetExceeded(_)))
    ));
    assert!(matches!(
        r.reconcile_provider_bill("drop", &Source(None)).await,
        Err(ProviderError::OutcomeUnknown { .. })
    ));
    let bill = Source(Some(ProviderBill {
        key: pending.key,
        receipt: "external".into(),
        usage: Usage {
            output_tokens: 6,
            estimated_cost_micros: 9,
            ..Default::default()
        },
    }));
    r.reconcile_provider_bill("drop", &bill).await.unwrap();
    assert_eq!(
        r.durable_usage_for("p", "mock")
            .await
            .unwrap()
            .unwrap()
            .cost_micros,
        9
    );
    assert!(r.stream(text_request("drop", "x")).await.is_err());
    assert_eq!(r.usage(), UsageTotals::default());
    let persisted: serde_json::Value =
        sqlx::query_scalar("select allocated from parrot_provider_budgets where scope=$1")
            .bind(&s)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(persisted["calls"], 1);
    assert_eq!(persisted["cost_micros"], 9);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn cumulative_stream_rejects_rollback_and_excess_without_terminal() {
    let pool = database().await;
    for id in ["ok", "backwards", "excess"] {
        let s = scope(&pool).await;
        let r = bind(&open(&pool, &s, vec![streaming()], 2).await);
        let (out, mut rx) = tokio::sync::mpsc::channel(8);
        let result = r.stream_into(text_request(id, "x"), out).await;
        assert_eq!(result.is_ok(), id == "ok");
        let mut completed = 0;
        while let Some(item) = rx.recv().await {
            if matches!(item, ProviderEvent::Completed(_)) {
                completed += 1
            }
        }
        assert_eq!(completed, usize::from(id == "ok"));
        let record = r.provider_attempt(id).await.unwrap().unwrap();
        let usage = r.durable_usage_for("p", "mock").await.unwrap().unwrap();
        assert_eq!(record.charged().unwrap(), usage);
        assert_eq!(usage.calls, 1);
        assert_eq!(usage.cost_micros, 4);
        if id == "ok" {
            assert_eq!(record.state, ProviderBillingState::Reported);
            assert_eq!(usage.output_tokens, 5);
            assert_eq!(usage.bytes, 19);
        } else {
            assert_eq!(record.state, ProviderBillingState::Pending);
            assert_eq!(usage.output_tokens, 3);
        }
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn deadline_with_full_channel_keeps_hold_until_verified_bill() {
    let pool = database().await;
    let s = scope(&pool).await;
    let registry = ProviderRegistry::default();
    registry.register(streaming()).unwrap();
    let mut cfg = policy(3);
    cfg.request_timeout = Some(Duration::from_millis(500));
    let writer = bind(
        &ProviderRouter::postgres(registry, cfg, pool.clone(), &s, hold())
            .await
            .unwrap(),
    );
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let permit = tx.clone().try_reserve_owned().unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        writer.stream_into(text_request("full", "x"), tx),
    )
    .await
    .unwrap();
    drop(permit);
    assert!(rx.recv().await.is_none());
    assert!(matches!(
        result, Err(RouteError::Provider(ProviderError::OutcomeUnknown { provider_id, request_id }))
            if provider_id == "p" && request_id == "full"
    ));
    drop(writer);
    let reader = bind(&open(&database().await, &s, vec![streaming()], 3).await);
    let pending = reader.provider_attempt("full").await.unwrap().unwrap();
    assert_eq!(pending.state, ProviderBillingState::Pending);
    assert_eq!(pending.usage.output_tokens, 3);
    assert_eq!(pending.usage.estimated_cost_micros, 4);
    let allocation = || async {
        sqlx::query_scalar::<_, sqlx::types::Json<UsageTotals>>(
            "select allocated from parrot_provider_budgets where scope=$1",
        )
        .bind(&s)
        .fetch_one(&pool)
        .await
        .unwrap()
        .0
    };
    assert_eq!(allocation().await, hold());
    assert!(matches!(
        reader.stream(text_request("full", "x")).await,
        Err(RouteError::Provider(ProviderError::OutcomeUnknown { .. }))
    ));
    let bill = Source(Some(ProviderBill {
        key: pending.key,
        receipt: "confirmed-after-timeout".into(),
        usage: Usage {
            output_tokens: 5,
            estimated_cost_micros: 8,
            ..Default::default()
        },
    }));
    let verified = reader.reconcile_provider_bill("full", &bill).await.unwrap();
    assert_eq!(verified.charged().unwrap().cost_micros, 8);
    assert_eq!(allocation().await, verified.charged().unwrap());
    assert_eq!(
        reader
            .reconcile_provider_bill("full", &Source(None))
            .await
            .unwrap(),
        verified
    );
    assert_eq!(allocation().await, verified.charged().unwrap());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn deadline_waiting_on_database_or_rejected_meter_never_dispatches() {
    let pool = database().await;
    let s = scope(&pool).await;
    let p = Arc::new(MockProvider::new("p"));
    let registry = ProviderRegistry::default();
    registry.register(p.clone()).unwrap();
    let mut cfg = policy(1);
    cfg.request_timeout = Some(Duration::from_millis(150));
    let r = bind(
        &ProviderRouter::postgres(registry, cfg, pool.clone(), &s, hold())
            .await
            .unwrap(),
    );
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("select scope from parrot_provider_budgets where scope=$1 for update")
        .bind(&s)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let call = tokio::time::timeout(
        Duration::from_secs(3),
        r.complete(text_request("timeout", "x")),
    )
    .await
    .unwrap();
    assert!(call.is_err());
    tx.rollback().await.unwrap();
    assert!(r.provider_attempt("timeout").await.unwrap().is_none());
    let meter = RunUsage::new(UsageBudget {
        max_calls: 0,
        ..Default::default()
    });
    assert!(meter
        .scope(r.complete(text_request("reject", "x")))
        .await
        .is_err());
    assert!(r.provider_attempt("reject").await.unwrap().is_none());
    assert_eq!(p.call_count(), 0);
    r.complete(text_request("ok", "x")).await.unwrap();
    assert_eq!(p.call_count(), 1);
}
