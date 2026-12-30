use super::*;
#[path = "fact_deadline.rs"]
mod fact_deadline;
#[path = "cache_handoff.rs"]
mod handoff;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn waiting_repeatable_reader_sees_revocation_after_lock() {
    let (pool, t, db) = deployed().await;
    db.revise_cache_access("reader", &decision(), 0, true)
        .await
        .unwrap();
    let workers = PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    sqlx::query("set default_transaction_isolation='repeatable read'")
        .execute(&workers)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("select pg_backend_pid()")
        .fetch_one(&workers)
        .await
        .unwrap();
    let reader = cache(&store(&workers, &t, 11), "reader", 60_000);
    assert!(!reader.evaluate("r", "2").await.unwrap().hit);
    let mut blocked = pool.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1,37))")
        .bind(scope(&t))
        .execute(&mut *blocked)
        .await
        .unwrap();
    let revoke = async {
        loop {
            let waiting:bool=sqlx::query_scalar("select exists(select from pg_locks where pid=$1 and locktype='advisory' and not granted)")
                .bind(pid).fetch_one(&pool).await.unwrap();
            if waiting {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
        db.revise_cache_access("reader", &decision(), 1, false)
            .await
            .unwrap();
        blocked.commit().await.unwrap();
    };
    let (result, _) = timeout(Duration::from_secs(5), async {
        tokio::join!(reader.evaluate("r", "2"), revoke)
    })
    .await
    .unwrap();
    assert!(
        matches!(result, Err(Denied)),
        "a waiting reader must see the committed revocation"
    );
}
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use tokio::{
    sync::Notify,
    time::{sleep, timeout, Duration},
};

fn decision() -> CacheResource {
    CacheResource::Decision {
        version: "2".into(),
    }
}
fn route() -> CacheResource {
    CacheResource::Fact {
        provider: "risk".into(),
        name: "score".into(),
        capability: "read".into(),
    }
}
fn cache(db: &PostgresPolicyStore, principal: &str, ttl: u64) -> PostgresDecisionCache {
    PostgresDecisionCache::new(db.clone(), principal, &[45; 32], ttl).unwrap()
}
async fn deployed() -> (PgPool, String, PostgresPolicyStore) {
    let (pool, t, db) = setup().await;
    publish(&db, &plan(1, "1", "2", 100)).await;
    db.admit_with_facts("r", &input(&t, 1), &facts(&t, "snap", 1))
        .await
        .unwrap();
    (pool, t, db)
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn independent_process_reads_then_revokes_a_warm_entry() {
    if let Ok(t) = std::env::var("PARROT_CACHE_TEST_TENANT") {
        let db = store(&pool().await, &t, 11);
        let result = cache(&db, "reader", 60_000)
            .evaluate("r", "2")
            .await
            .unwrap();
        assert!(result.hit);
        assert_eq!(result.value, example("2").expected);
        db.revise_cache_access("reader", &decision(), 1, false)
            .await
            .unwrap();
        return;
    }
    let (_, t, db) = deployed().await;
    let c = cache(&db, "reader", 60_000);
    assert!(matches!(c.evaluate("r", "2").await, Err(Denied)));
    assert_eq!(
        db.revise_cache_access("reader", &decision(), 0, true)
            .await
            .unwrap(),
        1
    );
    assert!(!c.evaluate("r", "2").await.unwrap().hit);
    assert!(matches!(
        cache(&db, "other", 60_000).evaluate("r", "2").await,
        Err(Denied)
    ));
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "postgres::shared_cache::independent_process_reads_then_revokes_a_warm_entry",
        ])
        .env("PARROT_CACHE_TEST_TENANT", &t)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        db.cache_access("reader", &decision()).await.unwrap(),
        Some((2, false))
    );
    assert!(matches!(c.evaluate("r", "2").await, Err(Denied)));
    assert!(matches!(
        db.revise_cache_access("reader", &decision(), 1, true).await,
        Err(Conflict)
    ));
    db.revise_cache_access("reader", &decision(), 2, true)
        .await
        .unwrap();
    assert!(!c.evaluate("r", "2").await.unwrap().hit);
    assert!(c.evaluate("r", "2").await.unwrap().hit);
    let target = decision();
    let (a, b) = tokio::join!(
        db.revise_cache_access("reader", &target, 3, true),
        db.revise_cache_access("reader", &target, 3, true)
    );
    assert!(matches!(
        (a, b),
        (Ok(4), Err(Conflict)) | (Err(Conflict), Ok(4))
    ));
    assert!(!c.evaluate("r", "2").await.unwrap().hit);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn cache_checks_expiry_integrity_deployment_and_vetted_input() {
    let (pool, t, db) = deployed().await;
    db.revise_cache_access("reader", &decision(), 0, true)
        .await
        .unwrap();
    let short = cache(&db, "reader", 15);
    assert!(!short.evaluate("r", "2").await.unwrap().hit);
    sleep(Duration::from_millis(35)).await;
    assert_eq!(db.purge_shared_cache(1).await.unwrap(), 1);
    let c = cache(&db, "reader", 60_000);
    assert!(!c.evaluate("r", "2").await.unwrap().hit);
    assert!(c.evaluate("r", "2").await.unwrap().hit);
    assert!(
        !cache(&db, "reader", 0)
            .evaluate("r", "2")
            .await
            .unwrap()
            .hit
    );
    let revoked = store(&pool, &t, 12);
    assert!(matches!(
        cache(&revoked, "reader", 60_000).evaluate("r", "2").await,
        Err(Untrusted)
    ));
    let mut off = plan(2, "1", "2", 100);
    off.disabled = true;
    db.publish(&off, &sign(&db, &off), &[]).await.unwrap();
    assert!(matches!(c.evaluate("r", "2").await, Err(Disabled)));
    publish(&db, &plan(3, "1", "2", 0)).await;
    assert!(!c.evaluate("r", "2").await.unwrap().hit);
    sqlx::query("update decision_shared_cache set expires_ms=expires_ms+60000 where scope=$1")
        .bind(scope(&t))
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(c.evaluate("r", "2").await, Err(Untrusted)));
    db.revise_cache_access("reader", &decision(), 1, true)
        .await
        .unwrap();
    assert!(!c.evaluate("r", "2").await.unwrap().hit);
    sqlx::query("update decision_fact_snapshots set body='corrupt' where tenant=$1")
        .bind(&t)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(c.evaluate("r", "2").await, Err(Invalid)));
}

#[derive(Default)]
struct Source {
    calls: AtomicUsize,
    started: Notify,
    resume: Notify,
    block: bool,
    journal: bool,
}
#[async_trait::async_trait]
impl ExternalFactProvider for Source {
    fn allows_gateway_cache(&self) -> bool {
        !self.journal
    }
    async fn fetch(&self, _: FactRequest) -> Result<FactResponse, DecisionError> {
        let index = self.calls.fetch_add(1, SeqCst);
        if index == 0 && self.block {
            self.started.notify_one();
            self.resume.notified().await;
        }
        Ok(FactResponse {
            source_version: "v1".into(),
            value: Some(V::Integer(index as i64)),
            unknown: None,
        })
    }
}
fn req(t: &str) -> FactRequest {
    FactRequest {
        tenant_id: t.into(),
        provider: "risk".into(),
        fact_name: "score".into(),
        required_capability: "read".into(),
        request_id: "req".into(),
        idempotency_key: "operation-1".into(),
        now_unix_ms: 1,
        deadline: 4_000_000_000_000,
    }
}
fn gateway(db: &PostgresPolicyStore, source: &Arc<Source>) -> PostgresFactProvider<Source> {
    PostgresFactProvider::new(cache(db, "provider", 60_000), source.clone(), route()).unwrap()
}
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn shared_fact_route_tenant_expiry_and_journal_isolation() {
    let (_, t, db) = deployed().await;
    let source = Arc::new(Source::default());
    let provider = gateway(&db, &source);
    assert!(!provider.allows_gateway_cache());
    assert!(provider.fetch(req(&t)).await.is_err());
    db.revise_cache_access("provider", &route(), 0, true)
        .await
        .unwrap();
    assert!(!provider.fetch_shared(req(&t)).await.unwrap().hit);
    let mut next = req(&t);
    next.request_id = "retry".into();
    assert!(
        gateway(&db, &source)
            .fetch_shared(next.clone())
            .await
            .unwrap()
            .hit
    );
    next.required_capability = "another".into();
    assert!(provider.fetch(next).await.is_err());
    assert!(provider.fetch(req("another")).await.is_err());
    let mut expired = req(&t);
    expired.deadline = 2;
    assert!(provider.fetch(expired).await.is_err());
    assert_eq!(source.calls.load(SeqCst), 1);
    let journal = Arc::new(Source {
        journal: true,
        ..Default::default()
    });
    let durable = gateway(&db, &journal);
    assert!(!durable.fetch_shared(req(&t)).await.unwrap().hit);
    assert!(!durable.fetch_shared(req(&t)).await.unwrap().hit);
    assert_eq!(journal.calls.load(SeqCst), 2);
    db.revise_cache_access("provider", &route(), 1, false)
        .await
        .unwrap();
    assert!(provider.fetch(req(&t)).await.is_err());
    assert!(durable.fetch(req(&t)).await.is_err());
    assert_eq!(source.calls.load(SeqCst), 1);
    assert_eq!(journal.calls.load(SeqCst), 2);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn revoke_regrant_during_dispatch_rejects_late_fill() {
    let (_, t, db) = deployed().await;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let worker = store(&pool, &t, 11);
    let source = Arc::new(Source {
        block: true,
        ..Default::default()
    });
    let provider = gateway(&worker, &source);
    db.revise_cache_access("provider", &route(), 0, true)
        .await
        .unwrap();
    let change = async {
        source.started.notified().await;
        worker
            .revise_cache_access("provider", &route(), 1, false)
            .await
            .unwrap();
        worker
            .revise_cache_access("provider", &route(), 2, true)
            .await
            .unwrap();
        source.resume.notify_one();
    };
    let (first, _) = timeout(Duration::from_secs(5), async {
        tokio::join!(provider.fetch(req(&t)), change)
    })
    .await
    .unwrap();
    assert!(
        matches!(first,Err(DecisionError::OutcomeUnknown{operation_id:Some(id),retryable:false,..}) if id=="operation-1")
    );
    assert!(!provider.fetch_shared(req(&t)).await.unwrap().hit);
    assert!(provider.fetch_shared(req(&t)).await.unwrap().hit);
    assert_eq!(source.calls.load(SeqCst), 2);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn slower_concurrent_read_cannot_overwrite_another_answer() {
    let (_, t, db) = deployed().await;
    let source = Arc::new(Source {
        block: true,
        ..Default::default()
    });
    let provider = gateway(&db, &source);
    db.revise_cache_access("provider", &route(), 0, true)
        .await
        .unwrap();
    let second = async {
        source.started.notified().await;
        let winner = provider.fetch(req(&t)).await.unwrap();
        source.resume.notify_one();
        winner
    };
    let (late, first) = timeout(Duration::from_secs(5), async {
        tokio::join!(provider.fetch(req(&t)), second)
    })
    .await
    .unwrap();
    assert!(matches!(late, Err(DecisionError::OutcomeUnknown { .. })));
    let cached = provider.fetch_shared(req(&t)).await.unwrap();
    assert!(cached.hit);
    assert_eq!(cached.value, first);
    assert_eq!(source.calls.load(SeqCst), 2);
}
