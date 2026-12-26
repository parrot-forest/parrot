#![cfg(feature = "postgres")]

use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue, RunState};
use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStatus, CheckpointStore, DurableCommitRequest, DurableError,
    DurableNamespace, EventCursor, EventStore, IdempotencyStore, LeaseStore, OutboxRecord,
    OutboxStore, RunCheckpoint, RunResult, TimerRecord, TimerStore,
};
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeMap, BTreeSet};

fn database_url() -> Option<String> {
    std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())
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
    // Parallel tests and independent runners can observe the same wall clock.
    let suffix: String = sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .expect("allocate a unique test namespace");
    let namespace = DurableNamespace::new(
        format!("orchestration-test-{suffix}"),
        "runtime",
        "tenant-a",
        "run-1",
    );
    let store = PostgresAtomicDurableStore::new(pool, namespace);
    store.migrate().await.expect("apply orchestration schema");
    Some(store)
}

#[tokio::test]
async fn postgres_keeps_checkpoint_json_in_sync_and_rejects_unrepresentable_revisions() {
    let Some(store) = store().await else { return };
    let run = "run-1";
    let request = DurableCommitRequest {
        checkpoint: checkpoint(run, 0, 0),
        expected_checkpoint_version: 0,
        expected_event_sequence: 0,
        events: vec![],
        effects: vec![],
        fencing_token: 9,
    };
    let overflow = i64::MAX as u64 + 1;
    let mut invalid = request.clone();
    invalid.fencing_token = overflow;
    assert!(matches!(
        store.commit(invalid).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        store.save(checkpoint(run, overflow, 0)).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        store.save(checkpoint(run, 1, overflow)).await,
        Err(DurableError::Conflict)
    ));
    assert!(store.load(run).await.unwrap().is_none());
    store.commit(request.clone()).await.unwrap();
    let (revision, fence, json): (i64, i64, serde_json::Value) = sqlx::query_as(
        "select checkpoint_version, fencing_token, checkpoint from orchestration_runs
         where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4",
    )
    .bind(&store.namespace().application_id)
    .bind(&store.namespace().runtime_id)
    .bind(&store.namespace().tenant_id)
    .bind(run)
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!((revision, fence), (1, 9));
    assert_eq!(
        serde_json::from_value::<RunCheckpoint>(json).unwrap(),
        checkpoint(run, 1, 9)
    );
    let last = checkpoint(run, i64::MAX as u64, 9);
    store.save(last.clone()).await.unwrap();
    let exhausted = DurableCommitRequest {
        checkpoint: last.clone(),
        expected_checkpoint_version: last.checkpoint_version,
        ..request
    };
    assert!(matches!(
        store.commit(exhausted).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(store.load(run).await.unwrap(), Some(last));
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
    assert_eq!(
        store
            .load(run_id)
            .await
            .unwrap()
            .unwrap()
            .checkpoint_version,
        2
    );
    assert!(matches!(
        store
            .compare_and_set_fenced(run_id, 2, 8, checkpoint(run_id, 3, 9))
            .await,
        Err(DurableError::Fenced)
    ));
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
async fn concurrent_first_commit_has_one_winner_and_outbox_conflict_rolls_back() {
    let Some(store) = store().await else { return };
    let request = |id: &str| DurableCommitRequest {
        checkpoint: checkpoint("run-1", 0, 7),
        expected_checkpoint_version: 0,
        expected_event_sequence: 0,
        events: vec![event("run-1", id)],
        effects: vec![OutboxRecord {
            outbox_id: "effect".into(),
            tenant_id: "tenant-a".into(),
            operation_id: id.into(),
            payload: OrchestrationValue::text(id),
            attempts: 0,
            delivered: false,
        }],
        fencing_token: 7,
    };
    let (a, b) = tokio::join!(store.commit(request("a")), store.commit(request("b")));
    let winner = match (a, b) {
        (Ok(()), Err(DurableError::Conflict)) => "a",
        (Err(DurableError::Conflict), Ok(())) => "b",
        other => panic!("unexpected commit outcomes: {other:?}"),
    };
    let mut conflict = request("conflicting");
    conflict.expected_checkpoint_version = 1;
    conflict.checkpoint.checkpoint_version = 1;
    conflict.expected_event_sequence = 1;
    assert!(matches!(
        store.commit(conflict).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(
        store
            .load("run-1")
            .await
            .unwrap()
            .unwrap()
            .checkpoint_version,
        1
    );
    assert_eq!(store.read("run-1").await.unwrap(), request(winner).events);
    assert_eq!(
        store.pending("tenant-a", 10).await.unwrap(),
        request(winner).effects
    );
}

#[tokio::test]
async fn postgres_first_claim_and_lease_are_exclusive_and_never_reuse_fences() {
    let Some(store) = store().await else { return };
    let mut workers = tokio::task::JoinSet::new();
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(16));
    for id in 0..16 {
        let store = store.clone();
        let gate = gate.clone();
        workers.spawn(async move {
            gate.wait().await;
            let claim = store.claim_lease("key").await.unwrap();
            let lease = store.acquire("job".into(), id.to_string(), 10, 100).await;
            (claim, lease)
        });
    }
    let mut claims = vec![];
    let mut leases = vec![];
    while let Some(worker) = workers.join_next().await {
        let (claim, lease) = worker.unwrap();
        claims.extend(claim);
        match lease {
            Ok(lease) => leases.push(lease),
            Err(DurableError::Conflict) => (),
            other => panic!("unexpected acquire result: {other:?}"),
        }
    }
    assert_eq!(claims.len(), 1);
    assert_eq!(leases.len(), 1);
    let old = &leases[0];
    LeaseStore::release(&store, "job", &old.owner)
        .await
        .unwrap();
    let next = store
        .acquire("job".into(), old.owner.clone(), 11, 100)
        .await
        .unwrap();
    assert!(next.fencing_token > old.fencing_token);
    assert!(matches!(
        store
            .renew("job", &old.owner, old.fencing_token, 12, 100)
            .await,
        Err(DurableError::Fenced)
    ));
    store.release_lease(&claims[0]).await.unwrap();
    let replacement = store.claim_lease("key").await.unwrap().unwrap();
    assert!(matches!(
        store.release_lease(&claims[0]).await,
        Err(DurableError::Fenced)
    ));
    store.renew_lease(&replacement, 10_000).await.unwrap();
}

#[tokio::test]
async fn fixed_run_timer_queries_do_not_consume_other_runs_or_active_claims() {
    let Some(first) = store().await else { return };
    let mut other_namespace = first.namespace().clone();
    other_namespace.run_id = "run-2".into();
    let second = PostgresAtomicDurableStore::new(first.pool().clone(), other_namespace);
    let now = 4_000_000_000_000;
    for store in [&first, &second] {
        store
            .schedule(TimerRecord {
                timer_id: format!("timer-{}", store.namespace().run_id),
                run_id: store.namespace().run_id.clone(),
                due_unix_ms: now,
            })
            .await
            .unwrap();
    }
    let claims = first.claim_due(now, "worker".into(), 100).await.unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].timer.run_id, "run-1");
    #[allow(deprecated)]
    let due = first.due(now).await.unwrap();
    assert!(due.is_empty());
    let replacement = first.claim_due(now + 100, "new".into(), 100).await.unwrap();
    assert_eq!(replacement.len(), 1);
    assert!(replacement[0].fencing_token > claims[0].fencing_token);
    assert!(matches!(
        TimerStore::nack(&first, &claims[0], now).await,
        Err(DurableError::Fenced)
    ));
    TimerStore::ack(&first, &replacement[0]).await.unwrap();
    let other = second.claim_due(now, "worker".into(), 100).await.unwrap();
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].timer.run_id, "run-2");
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
