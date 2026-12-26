#![cfg(feature = "postgres")]

use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue, RunState};
use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStatus, CheckpointStore, DurableCommitRequest, DurableNamespace,
    EventCursor, EventStore, IdempotencyStore, OutboxRecord, OutboxStore, RunCheckpoint, RunResult,
    TimerRecord, TimerStore,
};
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};

fn database_url() -> Option<String> {
    std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())
}

fn suffix() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos()
        .to_string()
}

fn checkpoint(run_id: &str, version: u64, fencing_token: u64) -> RunCheckpoint {
    RunCheckpoint {
        run_id: run_id.into(),
        flow_id: "flow".into(),
        flow_version: 1,
        state: RunState::new(OrchestrationValue::text("state")),
        checkpoint_version: version,
        fencing_token,
        output: None,
        steps: 1,
        completed: false,
        input: Some(OrchestrationValue::text("input")),
        pending: BTreeMap::new(),
        completed_nodes: BTreeSet::new(),
        terminal: Vec::new(),
        events: Vec::new(),
        active_nodes: Vec::new(),
        status: CheckpointStatus::InProgress,
    }
}

fn event(run_id: &str, event_id: &str) -> OrchestrationEvent {
    OrchestrationEvent {
        event_id: event_id.into(),
        run_id: run_id.into(),
        step_id: Some("step".into()),
        node_id: Some("node".into()),
        kind: EventKind::NodeCompleted,
        payload: Some(OrchestrationValue::text(event_id)),
    }
}

async fn store() -> Option<PostgresAtomicDurableStore> {
    let url = database_url()?;
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await
        .expect("connect to PostgreSQL test service");
    let namespace = DurableNamespace::new(
        format!("orchestration-test-{}", suffix()),
        "runtime",
        "tenant-a",
        "run-1",
    );
    let store = PostgresAtomicDurableStore::new(pool, namespace);
    store.migrate().await.expect("apply orchestration schema");
    Some(store)
}

#[tokio::test]
async fn postgres_atomic_commit_cas_cursor_and_namespace_are_consistent() {
    let Some(store) = store().await else {
        eprintln!("skipping PostgreSQL integration test because PARROT_ORCHESTRATION_DATABASE_URL is unset");
        return;
    };
    let run_id = "run-1";
    let first_event = event(run_id, "event-1");
    store
        .commit(DurableCommitRequest {
            checkpoint: checkpoint(run_id, 0, 7),
            expected_checkpoint_version: 0,
            expected_event_sequence: 0,
            events: vec![first_event.clone(), first_event.clone()],
            effects: vec![OutboxRecord {
                outbox_id: "effect-1".into(),
                tenant_id: "tenant-a".into(),
                operation_id: "operation-1".into(),
                payload: OrchestrationValue::text("payload"),
                attempts: 0,
                delivered: false,
            }],
            fencing_token: 7,
        })
        .await
        .expect("initial atomic commit");

    assert_eq!(store.read(run_id).await.expect("read events").len(), 1);
    assert_eq!(
        store
            .load(run_id)
            .await
            .expect("load checkpoint")
            .unwrap()
            .checkpoint_version,
        1
    );

    let page = store
        .read_from(run_id, None, 1)
        .await
        .expect("read first event page");
    assert_eq!(page.events.len(), 1);
    assert!(page.next.is_none());
    let zero = store
        .read_from(
            run_id,
            Some(&EventCursor {
                run_id: run_id.into(),
                offset: 0,
            }),
            0,
        )
        .await
        .expect("zero-limit cursor query");
    assert!(zero.events.is_empty());
    assert_eq!(zero.next.unwrap().offset, 0);

    let next = checkpoint(run_id, 1, 7);
    store
        .compare_and_set(run_id, 1, next)
        .await
        .expect("checkpoint CAS");
    let stale = store
        .compare_and_set(run_id, 1, checkpoint(run_id, 2, 7))
        .await;
    assert!(matches!(
        stale,
        Err(parrot_orchestration_runtime::DurableError::Conflict)
    ));

    let effects = store.pending("tenant-a", 10).await.expect("pending outbox");
    assert_eq!(effects.len(), 1);
    OutboxStore::nack(&store, "effect-1")
        .await
        .expect("nack outbox");
    assert_eq!(store.pending("tenant-a", 10).await.unwrap()[0].attempts, 1);
    OutboxStore::ack(&store, "effect-1")
        .await
        .expect("ack outbox");
    assert!(store.pending("tenant-a", 10).await.unwrap().is_empty());

    let other = PostgresAtomicDurableStore::new(
        store.pool().clone(),
        DurableNamespace::new(
            store.namespace().application_id.clone(),
            "runtime",
            "tenant-b",
            run_id,
        ),
    );
    assert!(other.read(run_id).await.unwrap().is_empty());
}

#[tokio::test]
async fn postgres_idempotency_lease_and_timer_claims_fence_stale_workers() {
    let Some(store) = store().await else {
        eprintln!("skipping PostgreSQL integration test because PARROT_ORCHESTRATION_DATABASE_URL is unset");
        return;
    };
    let lease = store
        .claim_lease("idempotency-key")
        .await
        .expect("claim idempotency lease")
        .expect("first worker claims lease");
    let renewed = store
        .renew_lease(&lease, 60_000)
        .await
        .expect("renew idempotency lease");
    assert_eq!(renewed.token, lease.token);
    let result = RunResult {
        run_id: "run-1".into(),
        output: OrchestrationValue::text("done"),
        state: RunState::new(OrchestrationValue::text("state")),
        steps: 1,
        events: Vec::new(),
    };
    store
        .put_lease(&renewed, result.clone())
        .await
        .expect("commit idempotency result");
    assert_eq!(store.get("idempotency-key").await.unwrap(), Some(result));
    assert!(store
        .claim_lease("idempotency-key")
        .await
        .unwrap()
        .is_none());

    let now = 4_000_000_000_000;
    store
        .schedule(TimerRecord {
            timer_id: "timer-1".into(),
            run_id: "run-1".into(),
            due_unix_ms: now,
        })
        .await
        .expect("schedule timer");
    let claim = store
        .claim_due(now, "worker-a".into(), 60_000)
        .await
        .expect("claim timer")
        .pop()
        .expect("timer claim");
    let second = store
        .claim_due(now, "worker-b".into(), 60_000)
        .await
        .expect("second timer claim");
    assert!(second.is_empty());
    assert!(TimerStore::ack(&store, &claim).await.is_ok());
    assert!(matches!(
        TimerStore::ack(&store, &claim).await,
        Err(parrot_orchestration_runtime::DurableError::Fenced)
    ));
}
