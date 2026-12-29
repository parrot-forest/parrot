use super::*;
use parrot_orchestration_core::EventType::*;
const RUN: &str = "run-1";

#[tokio::test]
#[ignore = "requires the isolated PostgreSQL feed promotion controller"]
async fn subscription_handoff() {
    use parrot_orchestration_runtime::CancellationHandle;
    use std::io::Write;
    use tokio::time::{timeout, Duration};
    let app = std::env::var("PARROT_TEST_HANDOFF_APP").unwrap();
    assert!(app.starts_with("parrot-handoff-"));
    let role = std::env::var("PARROT_TEST_HANDOFF_ROLE").unwrap();
    let mode = std::env::var("PARROT_FEED_FAULT").unwrap();
    assert!(matches!(mode.as_str(), "unacked" | "commit"));
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let db = PostgresAtomicDurableStore::new(
        pool,
        DurableNamespace::new(app, "runtime", "tenant-a", RUN),
    );
    let consumer = "billing";
    if role == "owner" {
        db.migrate().await.unwrap();
        db.commit(request()).await.unwrap();
        db.append(event(RUN, "later")).await.unwrap();
    }
    let page = db.read_feed(RUN, 0, 10).await.unwrap();
    assert_eq!(page.len(), 3);
    assert_eq!(
        page.iter().map(|e| e.sequence).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert!(page.iter().all(|e| e.payload.is_none()));
    assert!(!serde_json::to_string(&page).unwrap().contains("SECRET"));
    assert_eq!(db.feed_cursor(RUN, "other").await.unwrap(), 0);
    if role == "stale" {
        assert_eq!(db.feed_cursor(RUN, consumer).await.unwrap(), 3);
        for e in &page[..2] {
            assert!(matches!(
                db.ack_feed(RUN, consumer, e.sequence, &e.event_id).await,
                Err(DurableError::Conflict)
            ));
        }
        assert_eq!(db.feed_cursor(RUN, consumer).await.unwrap(), 3);
        println!("FEED_STALE {mode}");
        return;
    }
    let stop = CancellationHandle::new();
    let start = |db: PostgresAtomicDurableStore| {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let cancel = stop.clone();
        (
            rx,
            tokio::spawn(async move { db.stream_feed(RUN, consumer, tx, &cancel).await }),
        )
    };
    timeout(Duration::from_secs(30), async {
        if role == "owner" {
            let (mut rx, _task) = start(db.clone());
            let first = rx.recv().await.unwrap();
            assert_eq!(first, page[0]);
            db.ack_feed(RUN, consumer, 1, &first.event_id)
                .await
                .unwrap();
            let second = rx.recv().await.unwrap();
            assert_eq!(second, page[1]);
            assert_eq!(db.feed_cursor(RUN, consumer).await.unwrap(), 1);
            println!("FEED_DELIVERY {}", second.event_id);
            std::io::stdout().flush().unwrap();
            if mode == "unacked" {
                std::process::exit(91);
            }
            println!("FEED_BEFORE_COMMIT");
            std::io::stdout().flush().unwrap();
            let mut signal = String::new();
            std::io::stdin().read_line(&mut signal).unwrap();
            assert_eq!(signal.trim(), "commit");
            let result = db.ack_feed(RUN, consumer, 2, &second.event_id).await;
            assert!(
                matches!(result, Err(DurableError::Unknown { ref operation_id, .. })
                if operation_id.contains("feed-ack") && operation_id.contains(&second.event_id)),
                "{result:?}"
            );
            println!("FEED_ACK_LOST");
            std::io::stdout().flush().unwrap();
            std::process::exit(92);
        }
        assert_eq!(role, "takeover");
        let mut id = String::new();
        std::io::stdin().read_line(&mut id).unwrap();
        assert_eq!(id.trim(), page[1].event_id);
        let current = if mode == "unacked" { 1 } else { 2 };
        assert_eq!(db.feed_cursor(RUN, consumer).await.unwrap(), current);
        if current == 1 {
            assert!(db
                .ack_feed(RUN, consumer, 3, &page[2].event_id)
                .await
                .is_err());
        }
        assert!(db
            .ack_feed(RUN, consumer, current + 1, &page[0].event_id)
            .await
            .is_err());
        let (mut rx, task) = start(db.clone());
        for expected in &page[current as usize..] {
            let event = rx.recv().await.unwrap();
            assert_eq!(&event, expected);
            assert!(timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err());
            for _ in 0..2 {
                db.ack_feed(RUN, consumer, event.sequence, &event.event_id)
                    .await
                    .unwrap();
            }
        }
        stop.cancel();
        task.await.unwrap().unwrap();
        assert_eq!(db.feed_cursor(RUN, consumer).await.unwrap(), 3);
        assert_eq!(db.feed_cursor(RUN, "other").await.unwrap(), 0);
        println!("FEED_RECOVERED {mode}");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stream_rejects_cursor_rollback_while_waiting_for_ack() {
    use parrot_orchestration_runtime::CancellationHandle;
    use tokio::time::{timeout, Duration};

    let Some(db) = store().await else { return };
    db.commit(request()).await.unwrap();
    let page = db.read_feed(RUN, 0, 2).await.unwrap();
    db.ack_feed(RUN, "billing", 1, &page[0].event_id)
        .await
        .unwrap();
    let (send, mut recv) = tokio::sync::mpsc::channel(1);
    let reader = db.clone();
    let task = tokio::spawn(async move {
        reader
            .stream_feed(RUN, "billing", send, &CancellationHandle::new())
            .await
    });
    let limit = Duration::from_secs(3);
    assert_eq!(timeout(limit, recv.recv()).await.unwrap().unwrap(), page[1]);
    // Simulate reconnecting to a replica that lost the already observed ack.
    let removed = sqlx::query(
        "delete from orchestration_feed_acks where application_id=$1 and consumer='billing'",
    )
    .bind(&db.namespace().application_id)
    .execute(db.pool())
    .await
    .unwrap();
    assert_eq!(removed.rows_affected(), 1);
    assert!(matches!(
        timeout(limit, task)
            .await
            .expect("stalled after rollback")
            .unwrap(),
        Err(DurableError::Conflict)
    ));
    assert!(recv.recv().await.is_none());
    assert_eq!(db.feed_cursor(RUN, "billing").await.unwrap(), 0);
    // A fresh subscription can replay from the surviving durable cursor.
    assert_eq!(db.read_feed(RUN, 0, 2).await.unwrap(), page);
}

#[tokio::test]
async fn cursor_rejects_acknowledgement_beyond_the_feed_head() {
    let Some(db) = store().await else { return };
    db.commit(request()).await.unwrap();
    let page = db.read_feed(RUN, 0, 2).await.unwrap();
    db.ack_feed(RUN, "billing", 1, &page[0].event_id)
        .await
        .unwrap();
    sqlx::query("update orchestration_feed_acks set sequence=3 where application_id=$1")
        .bind(&db.namespace().application_id)
        .execute(db.pool())
        .await
        .unwrap();
    assert!(matches!(
        db.feed_cursor(RUN, "billing").await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(db.feed_cursor(RUN, "other").await.unwrap(), 0);
}

#[tokio::test]
async fn cursor_rejects_missing_head_without_hiding_committed_events() {
    let Some(db) = store().await else { return };
    assert!(db.read_feed(RUN, 0, 1).await.unwrap().is_empty());
    db.commit(request()).await.unwrap();
    let first = db.read_feed(RUN, 0, 1).await.unwrap().remove(0);
    db.ack_feed(RUN, "billing", 1, &first.event_id)
        .await
        .unwrap();
    sqlx::query("delete from orchestration_feed_heads where application_id=$1")
        .bind(&db.namespace().application_id)
        .execute(db.pool())
        .await
        .unwrap();
    assert!(matches!(
        db.feed_cursor(RUN, "billing").await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.read_feed(RUN, 0, 1).await,
        Err(DurableError::Conflict)
    ));
}

#[tokio::test]
async fn missing_tail_blocks_reads_and_acknowledgements() {
    let Some(db) = store().await else { return };
    db.commit(request()).await.unwrap();
    let first = db.read_feed(RUN, 0, 1).await.unwrap().remove(0);
    sqlx::query("delete from orchestration_feed where application_id=$1 and sequence=2")
        .bind(&db.namespace().application_id)
        .execute(db.pool())
        .await
        .unwrap();
    assert!(matches!(
        db.read_feed(RUN, 0, 1).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.ack_feed(RUN, "billing", 1, &first.event_id).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.feed_cursor(RUN, "billing").await,
        Err(DurableError::Conflict)
    ));
}

#[tokio::test]
async fn direct_append_publishes_only_the_committed_suffix() {
    let Some(db) = store().await else { return };
    let original = request().events;
    for _ in 0..2 {
        db.append_batch_if(RUN, 0, original.clone()).await.unwrap();
    }
    let mut conflict = original[0].clone();
    conflict.payload = None;
    assert!(db
        .append_batch_if(RUN, 1, vec![event(RUN, "new"), conflict])
        .await
        .is_err());
    assert_eq!(db.read(RUN).await.unwrap(), original);
    let page = db.read_feed(RUN, 0, 10).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].attempt, Some(2));
    assert_eq!(page[0].checkpoint_version, None);
    assert!(page[0].payload.is_none());
    assert_eq!(page[0].event_type, NodeCompleted);
}

#[tokio::test]
async fn stream_waits_for_ack_and_reconnects_after_interruption() {
    use parrot_orchestration_runtime::CancellationHandle;
    use tokio::time::{timeout, Duration};
    let Some(db) = store().await else { return };
    db.commit(request()).await.unwrap();
    let launch = |stop: CancellationHandle| {
        let reader = db.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let handle =
            tokio::spawn(async move { reader.stream_feed(RUN, "invoices", tx, &stop).await });
        (rx, handle)
    };
    timeout(Duration::from_secs(5), async {
        let stop = CancellationHandle::new();
        let (mut rx, task) = launch(stop.clone());
        let first = rx.recv().await.unwrap();
        assert!(timeout(Duration::from_millis(120), rx.recv())
            .await
            .is_err());
        stop.cancel();
        task.await.unwrap().unwrap();
        assert_eq!(db.feed_cursor(RUN, "invoices").await.unwrap(), 0);
        let (mut rx, task) = launch(CancellationHandle::new());
        assert_eq!(rx.recv().await.unwrap(), first);
        db.ack_feed(RUN, "invoices", 1, &first.event_id)
            .await
            .unwrap();
        assert_eq!(rx.recv().await.unwrap().sequence, 2);
        drop(rx);
        task.await.unwrap().unwrap();
        assert_eq!(db.feed_cursor(RUN, "invoices").await.unwrap(), 1);
    })
    .await
    .unwrap();
}
fn request() -> DurableCommitRequest {
    let mut e = event(RUN, "step:attempt:2:complete");
    e.payload = Some(OrchestrationValue::text("SECRET-MEDIA-URL"));
    let mut cp = checkpoint(RUN, 0, 0);
    cp.events = vec![e.clone()];
    DurableCommitRequest {
        checkpoint: cp,
        expected_checkpoint_version: 0,
        expected_event_sequence: 0,
        events: vec![e],
        effects: vec![],
        fencing_token: 0,
    }
}

#[tokio::test]
async fn cursor_is_contiguous_redacted_and_durable() {
    let Some(db) = store().await else { return };
    db.commit(request()).await.unwrap();
    assert!(db.commit(request()).await.is_err());
    let page = db.read_feed(RUN, 0, 32).await.unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].event_type, NodeCompleted);
    assert_eq!(page[0].attempt, Some(2));
    assert_eq!(page[1].event_type, CheckpointWritten);
    assert_ne!(page[0].payload_digest, page[1].payload_digest);
    assert_eq!(page[1].checkpoint_version, Some(1));
    assert!(!serde_json::to_string(&page).unwrap().contains("SECRET"));
    for (i, e) in page.iter().enumerate() {
        assert_eq!(e.sequence, i as u64 + 1);
        assert!(e.occurred_unix_ms > 0);
        assert!(e.payload.is_none());
    }
    assert_eq!(db.feed_cursor(RUN, "first").await.unwrap(), 0);
    assert!(db
        .ack_feed(RUN, "first", 2, &page[1].event_id)
        .await
        .is_err());
    assert!(db
        .ack_feed(RUN, "first", 1, &page[1].event_id)
        .await
        .is_err());
    let ack = || db.ack_feed(RUN, "first", 1, &page[0].event_id);
    let (a, b) = tokio::join!(ack(), ack());
    a.unwrap();
    b.unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let new = PostgresAtomicDurableStore::new(pool, db.namespace().clone());
    let pos = new.feed_cursor(RUN, "first").await.unwrap();
    assert_eq!(pos, 1);
    assert_eq!(new.read_feed(RUN, pos, 1).await.unwrap(), page[1..]);
    new.ack_feed(RUN, "first", 2, &page[1].event_id)
        .await
        .unwrap();
    assert!(ack().await.is_err());
    assert_eq!(new.feed_cursor(RUN, "second").await.unwrap(), 0);
    assert!(new.read_feed(RUN, 2, 10).await.unwrap().is_empty());
    assert!(new.read_feed(RUN, 3, 10).await.is_err());
    assert!(new.read_feed(RUN, 0, 1025).await.is_err());
    let mut ns = db.namespace().clone();
    ns.tenant_id = "other".into();
    let other = PostgresAtomicDurableStore::new(db.pool().clone(), ns);
    assert!(other.read_feed(RUN, 0, 2).await.unwrap().is_empty());
    assert!(other
        .ack_feed(RUN, "first", 1, &page[0].event_id)
        .await
        .is_err());
}

#[tokio::test]
async fn effect_conflict_and_missing_sequence_fail_closed() {
    let Some(db) = store().await else { return };
    let mut req = request();
    let mut effect = OutboxRecord {
        outbox_id: "one".into(),
        tenant_id: "tenant-a".into(),
        operation_id: "x".into(),
        payload: OrchestrationValue::Null,
        attempts: 0,
        delivered: false,
    };
    db.enqueue(effect.clone()).await.unwrap();
    effect.operation_id = "y".into();
    req.effects.push(effect);
    assert!(db.commit(req).await.is_err());
    assert!(db.read_feed(RUN, 0, 1).await.unwrap().is_empty());
    db.commit(request()).await.unwrap();
    sqlx::query("delete from orchestration_feed where application_id=$1 and sequence=1")
        .bind(&db.namespace().application_id)
        .execute(db.pool())
        .await
        .unwrap();
    assert!(db.read_feed(RUN, 0, 10).await.is_err());
}

#[tokio::test]
async fn reacquisition_and_release_are_distinct() {
    let Some(db) = store().await else { return };
    let old = db.acquire_run_lease(RUN, "first", 10000).await.unwrap();
    sqlx::query("update orchestration_leases set expires_unix_ms=1 where application_id=$1")
        .bind(&db.namespace().application_id)
        .execute(db.pool())
        .await
        .unwrap();
    let metrics = parrot_orchestration_runtime::metrics::Metrics::default();
    let new = metrics
        .scope(db.acquire_run_lease(RUN, "second", 10000))
        .await
        .unwrap();
    assert!(metrics
        .prometheus()
        .contains("orchestration_lease_lost_total 1\n"));
    assert!(db.release_fenced(&old).await.is_err());
    db.release_fenced(&new).await.unwrap();
    let events = db.read_feed(RUN, 0, 10).await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.event_type).collect::<Vec<_>>(),
        [LeaseAcquired, LeaseLost, LeaseAcquired, LeaseReleased]
    );
    assert_eq!(events[1].worker_id.as_deref(), Some("first"));
    assert_eq!(events[1].fencing_token, Some(old.fencing_token));
    assert_eq!(events[3].fencing_token, Some(new.fencing_token));
}

#[tokio::test]
async fn timer_delivery_after_nack_is_observed_once() {
    let Some(db) = store().await else { return };
    for i in 0..2 {
        db.schedule(TimerRecord {
            run_id: RUN.into(),
            timer_id: format!("private-{i}"),
            due_unix_ms: 1,
        })
        .await
        .unwrap();
    }
    let claims = db.claim_due(2, "a".into(), 10000).await.unwrap();
    let metrics = parrot_orchestration_runtime::metrics::Metrics::default();
    let mut forged = claims[0].clone();
    forged.timer.due_unix_ms += 1;
    assert!(metrics.scope(TimerStore::ack(&db, &forged)).await.is_err());
    assert!(metrics
        .scope(TimerStore::nack(&db, &forged, 3))
        .await
        .is_err());
    TimerStore::nack(&db, &claims[0], 2).await.unwrap();
    metrics
        .scope(TimerStore::ack(&db, &claims[1]))
        .await
        .unwrap();
    assert!(metrics
        .prometheus()
        .contains("orchestration_timer_delivery_lag_ms_count 1\n"));
    let second = db.claim_due(2, "b".into(), 10000).await.unwrap();
    assert!(TimerStore::ack(&db, &claims[0]).await.is_err());
    TimerStore::ack(&db, &second[0]).await.unwrap();
    let page = db.read_feed(RUN, 0, 10).await.unwrap();
    assert!(!serde_json::to_string(&page).unwrap().contains("private"));
    assert_eq!(
        page.iter().map(|e| e.event_type).collect::<Vec<_>>(),
        [
            TimerScheduled,
            TimerScheduled,
            TimerClaimed,
            TimerClaimed,
            TimerRescheduled,
            TimerDelivered,
            TimerClaimed,
            TimerDelivered
        ]
    );
    assert_eq!(page[0].correlation_digest, page[7].correlation_digest);
    assert_ne!(page[0].correlation_digest, page[5].correlation_digest);
    assert_eq!(page[7].worker_id.as_deref(), Some("b"));
}
