//! A worker can still lose its lease while waiting for the feed head.
use super::{
    store, wait_for_blocked_expiry, wait_for_blocked_worker, wait_for_expiry, DurableError,
    PostgresAtomicDurableStore, TimerRecord, TimerStore,
};
use parrot_orchestration_core::EventType;
use parrot_orchestration_runtime::LeaseStore;

const RUN: &str = "run-1";
const TTL: u64 = 500;

async fn block_feed(
    db: &PostgresAtomicDurableStore,
) -> (sqlx::Transaction<'static, sqlx::Postgres>, i32) {
    let mut blocker = db.pool().begin().await.unwrap();
    let pid = sqlx::query_scalar(
        "select pg_backend_pid() from orchestration_feed_heads
         where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for update",
    )
    .bind(&db.namespace().application_id)
    .bind(&db.namespace().runtime_id)
    .bind(&db.namespace().tenant_id)
    .bind(RUN)
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    (blocker, pid)
}

// For a new claim its expiry is not visible outside the stalled transaction.
// The worker has already assigned the TTL by the time it blocks on the feed.
async fn wait_past_new_ttl(db: &PostgresAtomicDurableStore, pid: i32) {
    wait_for_blocked_worker(db, pid).await;
    let now: i64 =
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp()) * 1000)::bigint")
            .fetch_one(db.pool())
            .await
            .unwrap();
    wait_for_expiry(db, now as u64 + TTL).await;
}

fn timer(id: &str) -> TimerRecord {
    TimerRecord {
        run_id: RUN.into(),
        timer_id: id.into(),
        due_unix_ms: 1,
    }
}

#[tokio::test]
async fn expired_timer_batch_rolls_back_before_delivery() {
    let Some(db) = store().await else { return };
    for id in ["a", "b"] {
        db.schedule(timer(id)).await.unwrap();
    }
    let original = db.read_feed(RUN, 0, 20).await.unwrap();
    let (gate, pid) = block_feed(&db).await;
    let worker = db.clone();
    let call = tokio::spawn(async move { worker.claim_due(1, "old".into(), TTL).await });
    wait_past_new_ttl(&db, pid).await;
    gate.commit().await.unwrap();
    let result = call.await.unwrap();
    assert!(matches!(result, Err(DurableError::Fenced)), "{result:?}");
    assert_eq!(db.read_feed(RUN, 0, 20).await.unwrap(), original);
    let claims = db.claim_due(1, "next".into(), 30_000).await.unwrap();
    assert_eq!(claims.len(), 2);
    for claim in claims {
        assert_eq!(claim.fencing_token, 1);
        db.ack(&claim).await.unwrap();
    }
}

async fn settle_timer(retry: bool) {
    let Some(db) = store().await else { return };
    db.schedule(timer("a")).await.unwrap();
    let claim = db
        .claim_due(1, "old".into(), TTL)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let original = db.read_feed(RUN, 0, 20).await.unwrap();
    let (gate, pid) = block_feed(&db).await;
    let worker = db.clone();
    let old = claim.clone();
    let call = tokio::spawn(async move {
        if retry {
            worker.nack(&old, 99).await
        } else {
            worker.ack(&old).await
        }
    });
    wait_for_blocked_expiry(&db, pid, claim.expires_unix_ms).await;
    gate.commit().await.unwrap();
    let result = call.await.unwrap();
    assert!(matches!(result, Err(DurableError::Fenced)), "{result:?}");
    assert_eq!(db.read_feed(RUN, 0, 20).await.unwrap(), original);
    let next = db
        .claim_due(1, "next".into(), 30_000)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(next.timer, timer("a"));
    assert_eq!(next.fencing_token, claim.fencing_token + 1);
    assert!(matches!(db.ack(&claim).await, Err(DurableError::Fenced)));
    db.ack(&next).await.unwrap();
}

#[tokio::test]
async fn expired_ack_keeps_original_timer() {
    settle_timer(false).await;
}

#[tokio::test]
async fn expired_nack_cannot_postpone_delivery() {
    settle_timer(true).await;
}

#[tokio::test]
async fn expired_acquisition_cannot_consume_a_generation() {
    let Some(db) = store().await else { return };
    db.schedule(timer("seed")).await.unwrap();
    let original = db.read_feed(RUN, 0, 20).await.unwrap();
    let (gate, pid) = block_feed(&db).await;
    let worker = db.clone();
    let call = tokio::spawn(async move { worker.acquire_run_lease(RUN, "old", TTL).await });
    wait_past_new_ttl(&db, pid).await;
    gate.commit().await.unwrap();
    let result = call.await.unwrap();
    assert!(matches!(result, Err(DurableError::Fenced)), "{result:?}");
    assert_eq!(db.read_feed(RUN, 0, 20).await.unwrap(), original);
    let next = db.acquire_run_lease(RUN, "next", 30_000).await.unwrap();
    assert_eq!(next.fencing_token, 1);
}

#[tokio::test]
async fn expired_release_preserves_takeover_history() {
    let Some(db) = store().await else { return };
    let mut lease = db.acquire_run_lease(RUN, "old", TTL).await.unwrap();
    let expiry = lease.expires_unix_ms;
    // The store must use the locked row, not a caller-supplied expiry.
    lease.expires_unix_ms = u64::MAX;
    let original = db.read_feed(RUN, 0, 20).await.unwrap();
    let (gate, pid) = block_feed(&db).await;
    let worker = db.clone();
    let call = tokio::spawn(async move { worker.release_fenced(&lease).await });
    wait_for_blocked_expiry(&db, pid, expiry).await;
    gate.commit().await.unwrap();
    let result = call.await.unwrap();
    assert!(matches!(result, Err(DurableError::Fenced)), "{result:?}");
    assert_eq!(db.read_feed(RUN, 0, 20).await.unwrap(), original);
    let next = db.acquire_run_lease(RUN, "next", 30_000).await.unwrap();
    assert_eq!(next.fencing_token, 2);
    let events = db.read_feed(RUN, 0, 20).await.unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(
        events[1].event_type,
        parrot_orchestration_core::EventType::LeaseLost
    );
    assert_eq!(events[1].worker_id.as_deref(), Some("old"));
    assert_eq!(events[2].worker_id.as_deref(), Some("next"));
}

#[tokio::test]
async fn one_blocked_head_rolls_back_all_runs_without_sequence_gaps() {
    let Some(base) = store().await else { return };
    let mut scope = base.namespace().clone();
    scope.run_id.clear();
    let db = PostgresAtomicDurableStore::new(base.pool().clone(), scope);
    let runs = ["run-0", RUN];
    for run in runs {
        db.schedule(TimerRecord {
            run_id: run.into(),
            ..timer(run)
        })
        .await
        .unwrap();
    }
    // run-0 sorts first. Its head has already advanced when run-1 stalls.
    let (gate, pid) = block_feed(&db).await;
    let worker = db.clone();
    let call = tokio::spawn(async move { worker.claim_due(1, "old".into(), TTL).await });
    wait_past_new_ttl(&db, pid).await;
    gate.commit().await.unwrap();
    assert!(matches!(call.await.unwrap(), Err(DurableError::Fenced)));
    for run in runs {
        let feed = db.read_feed(run, 0, 10).await.unwrap();
        assert_eq!(feed.len(), 1);
        assert_eq!(feed[0].event_type, EventType::TimerScheduled);
    }
    let claims = db.claim_due(1, "next".into(), 30_000).await.unwrap();
    assert_eq!(claims.len(), 2);
    for claim in claims {
        assert_eq!(claim.fencing_token, 1);
        db.ack(&claim).await.unwrap();
    }
    for run in runs {
        let feed = db.read_feed(run, 0, 10).await.unwrap();
        assert_eq!(
            feed.iter()
                .map(|e| (e.sequence, e.event_type))
                .collect::<Vec<_>>(),
            [
                (1, EventType::TimerScheduled),
                (2, EventType::TimerClaimed),
                (3, EventType::TimerDelivered)
            ]
        );
    }
}

#[tokio::test]
async fn release_uses_renewed_generation_expiry() {
    let Some(db) = store().await else { return };
    let old = db.acquire_run_lease(RUN, "owner", TTL).await.unwrap();
    let renewed = db
        .renew(&old.key, &old.owner, old.fencing_token, 0, 30_000)
        .await
        .unwrap();
    assert_eq!(renewed.fencing_token, old.fencing_token);
    wait_for_expiry(&db, old.expires_unix_ms).await;
    db.release_fenced(&old).await.unwrap();
    let next = db.acquire_run_lease(RUN, "next", 30_000).await.unwrap();
    assert_eq!(next.fencing_token, renewed.fencing_token + 1);
    let feed = db.read_feed(RUN, 0, 10).await.unwrap();
    assert_eq!(feed.len(), 3);
    assert_eq!(feed[1].event_type, EventType::LeaseReleased);
    assert_eq!(feed[2].event_type, EventType::LeaseAcquired);
}
