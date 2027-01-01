#![cfg(feature = "postgres-core")]
#[cfg(feature = "workflow")]
#[path = "postgres/activity.rs"]
mod activity;
#[path = "postgres/feed.rs"]
mod feed;
#[path = "postgres/feed_expiry.rs"]
mod feed_expiry;

#[path = "postgres/handoff.rs"]
mod handoff;
#[cfg(feature = "workflow")]
#[path = "postgres/inbox.rs"]
mod inbox;
#[cfg(feature = "workflow")]
#[path = "postgres/migration.rs"]
mod migration;
#[path = "postgres/production.rs"]
mod production;
#[path = "postgres/supervisor.rs"]
mod supervisor;
#[path = "postgres/worker.rs"]
mod worker;
#[cfg(feature = "workflow")]
#[path = "postgres/workflow.rs"]
mod workflow;

use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue, RunState};
use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
use parrot_orchestration_durable::service::{
    serve_tcp, DurableServiceClient, DurableServiceHandler, DurableServiceOperation,
    DurableServiceRequest, DurableServiceResponse, StoreBackedDurableService,
    TcpDurableServiceTransport,
};
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStatus, CheckpointStore, DurableCommitRequest, DurableError,
    DurableNamespace, EventCursor, EventStore, IdempotencyStore, LeaseStore, OutboxRecord,
    OutboxStore, RunCheckpoint, RunResult, TimerRecord, TimerStore,
};
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};

fn database_url() -> Option<String> {
    std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())
}

fn checkpoint(run_id: &str, version: u64, fencing_token: u64) -> RunCheckpoint {
    RunCheckpoint {
        admission: None,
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
    // All fixtures in this test binary share one server and schema. Keep
    // per-test pools and namespaces, but do not enqueue another schema
    // transaction alongside every short-lived lease. Migration contract
    // tests still invoke migrate() directly with concurrent writers.
    static SCHEMA: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    SCHEMA
        .get_or_init(|| async { store.migrate().await.expect("apply orchestration schema") })
        .await;
    Some(store)
}

#[tokio::test]
async fn postgres_checkpoint_boundary_fenced_first_write_has_one_winner() {
    let Some(db) = store().await else { return };
    let run = "run-1";
    let (a, b) = tokio::join!(
        db.compare_and_set_fenced(run, 0, 7, checkpoint(run, 1, 7)),
        db.compare_and_set_fenced(run, 0, 8, checkpoint(run, 1, 8)),
    );
    let winner = match (a, b) {
        (Ok(()), Err(DurableError::Conflict)) => 7,
        (Err(DurableError::Conflict), Ok(())) => 8,
        results => panic!("expected exactly one commit: {results:?}"),
    };
    assert!(matches!(
        db.compare_and_set_fenced(run, 1, 0, checkpoint(run, 2, 0))
            .await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        db.compare_and_set_fenced(run, 1, 9, checkpoint(run, 2, 10))
            .await,
        Err(DurableError::Fenced)
    ));
    assert_eq!(
        db.load(run).await.unwrap(),
        Some(checkpoint(run, 1, winner))
    );
    db.compare_and_set_fenced(run, 1, 9, checkpoint(run, 2, 9))
        .await
        .unwrap();
    assert_eq!(db.load(run).await.unwrap(), Some(checkpoint(run, 2, 9)));
}

#[tokio::test]
async fn postgres_sealed_log_compares_prefix_and_serializes_reclamation() {
    use parrot_orchestration_runtime::EventRetention;
    let Some(db) = store().await else { return };
    let run = "run-1";
    let mut cp = checkpoint(run, 1, 1);
    cp.completed = true;
    cp.status = CheckpointStatus::Completed;
    cp.output = Some(OrchestrationValue::text("done"));
    let events = [event(run, "a"), event(run, "b"), event(run, "c")];
    db.append_batch_if(run, 0, events.to_vec()).await.unwrap();
    db.save(cp.clone()).await.unwrap();
    let floor = EventRetention {
        first: 0,
        binding: [1; 32],
    };
    assert!(db
        .trim_completed_prefix(&cp, floor, 3, &events[1..])
        .await
        .is_err());
    assert_eq!(db.retention(run).await.unwrap(), None);
    assert_eq!(db.read(run).await.unwrap(), events);
    let (a, b) = tokio::join!(
        db.trim_completed_prefix(&cp, floor, 3, &events[..1]),
        db.trim_completed_prefix(&cp, floor, 3, &events[..1]),
    );
    assert_ne!(a.is_ok(), b.is_ok(), "{a:?} {b:?}");
    let current = db.retention(run).await.unwrap().unwrap();
    assert_eq!(current, EventRetention { first: 1, ..floor });
    assert!(db.read_from(run, None, 1).await.is_err());
    let cursor = EventCursor {
        run_id: run.into(),
        offset: 1,
    };
    assert_eq!(
        db.read_from(run, Some(&cursor), 1).await.unwrap().events,
        events[1..2]
    );
    assert!(db
        .trim_completed_prefix(&cp, current, 3, &events[1..])
        .await
        .is_err());
    db.trim_completed_prefix(&cp, current, 3, &events[1..2])
        .await
        .unwrap();
    assert_eq!(db.retention(run).await.unwrap().unwrap().first, 2);
    assert!(matches!(
        db.append(event(run, "d")).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(db.save(cp).await, Err(DurableError::Fenced)));
}

#[tokio::test]
async fn postgres_event_conflicting_batch_leaves_cursor_unchanged() {
    let Some(db) = store().await else { return };
    let run = "run-1";
    let a = event(run, "a");
    let b = event(run, "b");
    db.append_batch_if(run, 0, vec![a.clone(), b.clone()])
        .await
        .unwrap();
    let cursor = db.read_from(run, None, 1).await.unwrap().next.unwrap();
    assert_eq!(cursor.offset, 1);
    let c = event(run, "c");
    let mut changed = c.clone();
    changed.node_id = Some("other".into());
    assert!(matches!(
        db.append_batch_if(run, 2, vec![event(run, "prior"), c.clone(), changed])
            .await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(db.read(run).await.unwrap(), [a, b.clone()]);
    db.append_batch_if(run, 2, vec![c.clone()]).await.unwrap();
    let last = db.read_from(run, Some(&cursor), 2).await.unwrap();
    assert_eq!(last.events, [b, c]);
    assert!(last.next.is_none());
}

#[tokio::test]
async fn postgres_concurrent_appends_choose_sequence_under_run_lock() {
    let Some(db) = store().await else { return };
    let db = Arc::new(db);
    let ns = db.namespace();
    let mut gate = db.pool().begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "select pg_backend_pid() from pg_advisory_xact_lock(hashtextextended($1, 0))",
    )
    .bind(format!(
        "{}:{}:{}:{}",
        ns.application_id, ns.runtime_id, ns.tenant_id, ns.run_id
    ))
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    let writers = ["a", "b"].map(|id| {
        let db = db.clone();
        tokio::spawn(async move { db.append(event("run-1", id)).await })
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "select count(*) from pg_locks w join pg_locks g
                 using (locktype, database, classid, objid, objsubid)
                 where g.pid=$1 and g.locktype='advisory' and g.granted and not w.granted",
            )
            .bind(pid)
            .fetch_one(db.pool())
            .await
            .unwrap();
            if blocked == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both writers must reach the run lock");
    gate.commit().await.unwrap();
    for task in writers {
        task.await.unwrap().unwrap();
    }
    let original = db.read("run-1").await.unwrap();
    assert_eq!(original.len(), 2);
    for id in ["a", "b"] {
        assert!(original.contains(&event("run-1", id)));
        db.append(event("run-1", id)).await.unwrap();
    }
    assert!(matches!(
        db.append_batch_if("run-1", 1, vec![event("run-1", "c")])
            .await,
        Err(DurableError::Conflict)
    ));
    let mut changed = event("run-1", "a");
    changed.payload = None;
    assert!(matches!(
        db.append(changed).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(db.read("run-1").await.unwrap(), original);
}

#[tokio::test]
async fn postgres_detached_inbox_receipts_cannot_enter_event_history() {
    let Some(db) = store().await else { return };
    let mut receipt = event("run-1", "parrot.workflow.receipt.v1:unverified");
    receipt.kind = EventKind::ExternalEventAccepted;
    receipt.payload = None;
    let mut request = DurableCommitRequest {
        checkpoint: checkpoint("run-1", 0, 0),
        expected_checkpoint_version: 0,
        expected_event_sequence: 0,
        events: vec![receipt.clone()],
        effects: leased_commit(1).effects,
        fencing_token: 1,
    };
    assert!(matches!(
        db.commit(request.clone()).await,
        Err(DurableError::Conflict)
    ));
    request.checkpoint.events.push(receipt.clone());
    assert!(matches!(
        db.commit(request.clone()).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.append(receipt.clone()).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.append_batch_if("run-1", 0, vec![event("run-1", "normal"), receipt])
            .await,
        Err(DurableError::Conflict)
    ));
    assert!(db.load("run-1").await.unwrap().is_none());
    assert!(db.read("run-1").await.unwrap().is_empty());
    assert!(db.pending("tenant-a", 10).await.unwrap().is_empty());
    request.events[0].event_id = "another-application".into();
    request.checkpoint.events.clone_from(&request.events);
    db.commit(request).await.unwrap();
    assert_eq!(db.read("run-1").await.unwrap().len(), 1);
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
    for window in [0..1, u64::MAX - 1..u64::MAX, 1..1] {
        assert!(matches!(
            store
                .commit_with_validity(request.clone(), Some(window))
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(store.load(run).await.unwrap().is_none());
    }
    store
        .commit_with_validity(request.clone(), Some(0..u64::MAX))
        .await
        .unwrap();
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
async fn postgres_run_lease_fences_stale_owner_before_replacement_writes() {
    let Some(first) = store().await else { return };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let second = PostgresAtomicDurableStore::new(pool, first.namespace().clone());
    let run = "run-1";
    first.save(checkpoint(run, 1, 7)).await.unwrap();
    let old = first
        .acquire_run_lease(run, "worker", 30_000)
        .await
        .unwrap();
    assert!(old.fencing_token > 7);
    assert!(matches!(
        second.acquire_run_lease(run, "worker", 30_000).await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        LeaseStore::release(&first, &old.key, &old.owner).await,
        Err(DurableError::Fenced)
    ));
    first.release_fenced(&old).await.unwrap();
    assert!(matches!(
        first.save(checkpoint(run, 2, old.fencing_token)).await,
        Err(DurableError::Fenced)
    ));
    let current = second
        .acquire_run_lease(run, "worker", 30_000)
        .await
        .unwrap();
    assert!(current.fencing_token > old.fencing_token);
    assert!(matches!(
        first.release_fenced(&old).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        first
            .renew(&old.key, &old.owner, old.fencing_token, 0, 30_000)
            .await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        first.append(event(run, "bypass")).await,
        Err(DurableError::Fenced)
    ));
    for fence in [0, old.fencing_token, current.fencing_token + 1] {
        assert!(matches!(
            first.save(checkpoint(run, 2, fence)).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            first
                .compare_and_set(run, 1, checkpoint(run, 1, fence))
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            first.commit(leased_commit(fence)).await,
            Err(DurableError::Fenced)
        ));
    }
    assert_eq!(second.load(run).await.unwrap(), Some(checkpoint(run, 1, 7)));
    assert!(second.read(run).await.unwrap().is_empty());
    assert!(second.pending("tenant-a", 10).await.unwrap().is_empty());
    second
        .commit(leased_commit(current.fencing_token))
        .await
        .unwrap();
    assert_eq!(
        first.load(run).await.unwrap(),
        Some(checkpoint(run, 2, current.fencing_token))
    );
    assert_eq!(
        first.read(run).await.unwrap(),
        leased_commit(current.fencing_token).events
    );
    assert_eq!(
        first.pending("tenant-a", 10).await.unwrap(),
        leased_commit(current.fencing_token).effects
    );
    second.release_fenced(&current).await.unwrap();
}

fn leased_commit(fencing_token: u64) -> DurableCommitRequest {
    DurableCommitRequest {
        checkpoint: checkpoint("run-1", 1, fencing_token),
        expected_checkpoint_version: 1,
        expected_event_sequence: 0,
        events: vec![event("run-1", "event")],
        effects: vec![OutboxRecord {
            outbox_id: "receipt".into(),
            tenant_id: "tenant-a".into(),
            operation_id: "operation".into(),
            payload: OrchestrationValue::text("paid"),
            attempts: 0,
            delivered: false,
        }],
        fencing_token,
    }
}

async fn wait_for_blocked_worker(store: &PostgresAtomicDurableStore, pid: i32) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "select exists(select 1 from pg_stat_activity where $1 = any(pg_blocking_pids(pid)))"
            ).bind(pid).fetch_one(store.pool()).await.unwrap();
            if blocked { break; }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }).await.expect("worker never reached the locked row");
}

async fn wait_for_blocked_expiry(store: &PostgresAtomicDurableStore, pid: i32, expiry: u64) {
    wait_for_blocked_worker(store, pid).await;
    wait_for_expiry(store, expiry).await;
}

async fn wait_for_expiry(store: &PostgresAtomicDurableStore, expiry: u64) {
    sqlx::query("select pg_sleep(greatest(0.0, $1::double precision / 1000 - extract(epoch from clock_timestamp())) + 0.01)")
        .bind(expiry as f64).execute(store.pool()).await.unwrap();
}

#[tokio::test]
async fn postgres_timed_commit_expiring_while_blocked_publishes_nothing() {
    let Some(db) = store().await else { return };
    let ns = db.namespace();
    let mut gate = db.pool().begin().await.unwrap();
    let (pid, expiry): (i32, i64) = sqlx::query_as(
        "select pg_backend_pid(), floor(extract(epoch from clock_timestamp()) * 1000)::bigint + 1000
         from pg_advisory_xact_lock(hashtextextended($1, 0))",
    )
    .bind(format!(
        "{}:{}:{}:{}",
        ns.application_id, ns.runtime_id, ns.tenant_id, ns.run_id
    ))
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    let expiry = u64::try_from(expiry).unwrap();
    let request = DurableCommitRequest {
        checkpoint: checkpoint("run-1", 0, 0),
        expected_checkpoint_version: 0,
        ..leased_commit(1)
    };
    let peer = db.clone();
    let delayed = request.clone();
    let writer =
        tokio::spawn(async move { peer.commit_with_validity(delayed, Some(0..expiry)).await });
    wait_for_blocked_expiry(&db, pid, expiry).await;
    gate.commit().await.unwrap();
    assert!(matches!(writer.await.unwrap(), Err(DurableError::Fenced)));
    assert!(db.load("run-1").await.unwrap().is_none());
    assert!(db.read("run-1").await.unwrap().is_empty());
    assert!(db.pending("tenant-a", 10).await.unwrap().is_empty());
    db.commit(request).await.unwrap();
    assert_eq!(
        db.load("run-1").await.unwrap(),
        Some(checkpoint("run-1", 1, 1))
    );
    assert_eq!(db.read("run-1").await.unwrap(), leased_commit(1).events);
    assert_eq!(
        db.pending("tenant-a", 10).await.unwrap(),
        leased_commit(1).effects
    );
}

#[tokio::test]
async fn postgres_waiting_writer_sees_first_enrollment_even_with_repeatable_read_default() {
    let Some(store) = store().await else { return };
    let ns = store.namespace();
    let mut enrollment = store.pool().begin().await.unwrap();
    let lock_key = format!(
        "{}:{}:{}:{}",
        ns.application_id, ns.runtime_id, ns.tenant_id, ns.run_id
    );
    let pid: i32 = sqlx::query_scalar(
        "select pg_backend_pid() from pg_advisory_xact_lock(hashtextextended($1, 0))",
    )
    .bind(lock_key)
    .fetch_one(&mut *enrollment)
    .await
    .unwrap();
    let writer = repeatable_read_peer(&store).await;
    let call = tokio::spawn(async move { writer.save(checkpoint("run-1", 1, 0)).await });
    wait_for_blocked_worker(&store, pid).await;
    sqlx::query(
        "insert into orchestration_leases
         (application_id,runtime_id,tenant_id,lease_key,owner,fencing_token,expires_unix_ms)
         values ($1,$2,$3,'parrot:run-lease:v1:run-1','first',1,0)",
    )
    .bind(&ns.application_id)
    .bind(&ns.runtime_id)
    .bind(&ns.tenant_id)
    .execute(&mut *enrollment)
    .await
    .unwrap();
    enrollment.commit().await.unwrap();
    assert!(matches!(call.await.unwrap(), Err(DurableError::Fenced)));
    assert!(store.load("run-1").await.unwrap().is_none());
}

#[tokio::test]
async fn postgres_idempotency_legacy_put_cannot_commit_after_lock_wait() {
    let Some(db) = store().await else { return };
    let key = "legacy-wait";
    assert!(db.claim(key).await.unwrap());
    let mut blocker = db.pool().begin().await.unwrap();
    let (pid, expiry): (i32, i64) = sqlx::query_as(
        "update orchestration_idempotency
         set lease_expires_unix_ms=floor(extract(epoch from clock_timestamp()) * 1000)::bigint + 350
         where application_id=$1 and idem_key=$2 and lease_token like 'legacy:%'
         returning pg_backend_pid(), lease_expires_unix_ms",
    )
    .bind(&db.namespace().application_id)
    .bind(key)
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let peer = db.clone();
    let delayed = tokio::spawn(async move { peer.put(key.into(), run_result()).await });
    wait_for_blocked_expiry(&db, pid, expiry.try_into().unwrap()).await;
    blocker.commit().await.unwrap();
    let result = delayed.await.unwrap();
    assert!(matches!(result, Err(DurableError::Fenced)), "{result:?}");
    assert!(db.get(key).await.unwrap().is_none());
    let successor = db.claim_lease(key).await.unwrap().unwrap();
    db.put_lease(&successor, run_result()).await.unwrap();
    assert_eq!(db.get(key).await.unwrap(), Some(run_result()));
}

async fn repeatable_read_peer(db: &PostgresAtomicDurableStore) -> PostgresAtomicDurableStore {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("set default_transaction_isolation='repeatable read'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    PostgresAtomicDurableStore::new(pool, db.namespace().clone())
}

#[tokio::test]
async fn postgres_idempotency_first_put_race_observes_committed_owner() {
    let Some(db) = store().await else { return };
    assert_first_put_race(&db, &db).await;
}

#[tokio::test]
async fn postgres_idempotency_first_put_handles_repeatable_read_default() {
    let Some(db) = store().await else { return };
    let peer = repeatable_read_peer(&db).await;
    assert_first_put_race(&db, &peer).await;
}

async fn assert_first_put_race(
    db: &PostgresAtomicDurableStore,
    writer: &PostgresAtomicDurableStore,
) {
    let ns = db.namespace();
    for key in ["replay", "conflict", "fenced", "rollback"] {
        let mut first = db.pool().begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar(
            "insert into orchestration_idempotency
             (application_id, runtime_id, tenant_id, idem_key, result, lease_token, lease_expires_unix_ms)
             values ($1,$2,$3,$4,case when $4='fenced' then null else $5::jsonb end,
                      case when $4='fenced' then 'owner' end,
                      case when $4='fenced' then floor(extract(epoch from clock_timestamp())*1000)::bigint + 60000 end)
             returning pg_backend_pid()",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(key)
        .bind(serde_json::to_value(run_result()).unwrap())
        .fetch_one(&mut *first)
        .await
        .unwrap();
        let peer = writer.clone();
        let mut value = run_result();
        if key == "conflict" || key == "rollback" {
            value.steps += 1;
        }
        let request = value.clone();
        let second = tokio::spawn(async move { peer.put(key.into(), request).await });
        wait_for_blocked_worker(db, pid).await;
        if key == "rollback" {
            first.rollback().await.unwrap();
        } else {
            first.commit().await.unwrap();
        }
        let result = second.await.unwrap();
        match key {
            "fenced" => {
                assert!(matches!(result, Err(DurableError::Fenced)), "{result:?}");
                assert!(db.get(key).await.unwrap().is_none());
                assert!(db.claim_lease(key).await.unwrap().is_none());
            }
            "conflict" => {
                assert!(matches!(result, Err(DurableError::Conflict)), "{result:?}");
                assert_eq!(db.get(key).await.unwrap(), Some(run_result()));
            }
            _ => {
                result.unwrap();
                assert_eq!(db.get(key).await.unwrap(), Some(value));
            }
        }
    }
}

#[tokio::test]
async fn postgres_key_only_idempotency_cannot_override_a_token_claim() {
    let Some(store) = store().await else { return };
    for key in ["legacy-put", "legacy-release"] {
        let lease = store.claim_lease(key).await.unwrap().unwrap();
        let result = if key == "legacy-put" {
            store.put(key.into(), run_result()).await
        } else {
            IdempotencyStore::release(&store, key).await
        };
        assert!(
            matches!(result, Err(DurableError::Fenced)),
            "{key}: {result:?}"
        );
        store.put_lease(&lease, run_result()).await.unwrap();
        assert_eq!(store.get(key).await.unwrap(), Some(run_result()));
    }
    assert!(store.claim("compat").await.unwrap());
    assert!(!store.claim("compat").await.unwrap());
    IdempotencyStore::release(&store, "compat").await.unwrap();
    assert!(store.claim("compat").await.unwrap());
    store.put("compat".into(), run_result()).await.unwrap();
    assert_eq!(store.get("compat").await.unwrap(), Some(run_result()));
}

#[tokio::test]
async fn unrelated_claim_preserves_expired_fence_across_backends() {
    use parrot_orchestration_durable::FileIdempotencyStore;
    use parrot_orchestration_runtime::MemoryIdempotencyStore;

    async fn exercise(store: &dyn IdempotencyStore) {
        let key = "expired-order";
        let original = store.claim_lease(key).await.unwrap().unwrap();
        let old = store.renew_lease(&original, 200).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let other = store
            .claim_lease("independent-order")
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            store.put(key.into(), run_result()).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            store.release(key).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            store.release_lease(&old).await,
            Err(DurableError::Fenced)
        ));
        assert!(store.get(key).await.unwrap().is_none());
        let (a, b) = tokio::join!(store.claim_lease(key), store.claim_lease(key));
        let current = match (a.unwrap(), b.unwrap()) {
            (Some(lease), None) | (None, Some(lease)) => lease,
            other => panic!("expected one new owner, got {other:?}"),
        };
        assert_ne!(current.token, old.token);
        assert!(matches!(
            store.put_lease(&old, run_result()).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            store.renew_lease(&old, 60_000).await,
            Err(DurableError::Fenced)
        ));
        store.put_lease(&current, run_result()).await.unwrap();
        assert_eq!(store.get(key).await.unwrap(), Some(run_result()));
        assert!(store.claim_lease(key).await.unwrap().is_none());
        store.release_lease(&other).await.unwrap();
    }

    exercise(&MemoryIdempotencyStore::default()).await;
    let root = tempfile::tempdir().unwrap();
    exercise(&FileIdempotencyStore::new(root.path())).await;
    if let Some(db) = store().await {
        exercise(&db).await;
        println!("PostgreSQL expired claim and takeover verified");
    }
}

#[tokio::test]
async fn postgres_blocked_idempotency_operations_recheck_expiry() {
    let Some(store) = store().await else { return };
    for key in ["put", "renew", "release"] {
        let lease = store.claim_lease(key).await.unwrap().unwrap();
        let lease = store.renew_lease(&lease, 350).await.unwrap();
        let expiry = lease.expires_unix_ms;
        let mut blocker = store.pool().begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar(
            "select pg_backend_pid() from orchestration_idempotency
             where application_id=$1 and idem_key=$2 for update",
        )
        .bind(&store.namespace().application_id)
        .bind(key)
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
        let worker = store.clone();
        let token = lease.token.clone();
        let call = tokio::spawn(async move {
            match key {
                "put" => worker.put_lease(&lease, run_result()).await,
                "renew" => worker.renew_lease(&lease, 30_000).await.map(|_| ()),
                "release" => worker.release_lease(&lease).await,
                _ => unreachable!(),
            }
        });
        wait_for_blocked_expiry(&store, pid, expiry).await;
        blocker.commit().await.unwrap();
        let result = call.await.unwrap();
        assert!(
            matches!(result, Err(DurableError::Fenced)),
            "late {key}: {result:?}"
        );
        assert!(store.get(key).await.unwrap().is_none());
        let successor = store.claim_lease(key).await.unwrap().unwrap();
        assert_ne!(successor.token, token);
        store.put_lease(&successor, run_result()).await.unwrap();
        assert_eq!(store.get(key).await.unwrap(), Some(run_result()));
    }
}

#[tokio::test]
async fn postgres_blocked_generation_release_and_final_commit_recheck_expiry() {
    let Some(store) = store().await else { return };
    store.save(checkpoint("run-1", 1, 0)).await.unwrap();
    for commit in [true, false] {
        let lease = store
            .acquire_run_lease("run-1", "worker", 350)
            .await
            .unwrap();
        let expiry = lease.expires_unix_ms;
        let mut blocker = store.pool().begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar(
            "select pg_backend_pid() from orchestration_leases
             where application_id=$1 and lease_key=$2 for update",
        )
        .bind(&store.namespace().application_id)
        .bind(&lease.key)
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
        let worker = store.clone();
        let call = tokio::spawn(async move {
            if commit {
                worker
                    .commit(leased_commit(lease.fencing_token))
                    .await
                    .map(|_| ())
            } else {
                worker.release_fenced(&lease).await
            }
        });
        wait_for_blocked_expiry(&store, pid, expiry).await;
        blocker.commit().await.unwrap();
        let result = call.await.unwrap();
        assert!(
            matches!(result, Err(DurableError::Fenced)),
            "commit={commit}: {result:?}"
        );
        assert_eq!(
            store.load("run-1").await.unwrap(),
            Some(checkpoint("run-1", 1, 0))
        );
        assert!(store.read("run-1").await.unwrap().is_empty());
        assert!(store.pending("tenant-a", 10).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn postgres_blocked_renewal_cannot_resurrect_an_expired_lease() {
    let Some(store) = store().await else { return };
    let lease = store.acquire_run_lease("run-1", "lost", 350).await.unwrap();
    let mut blocker = store.pool().begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "select pg_backend_pid() from orchestration_leases where application_id=$1 and lease_key=$2 for update"
    ).bind(&store.namespace().application_id).bind(&lease.key).fetch_one(&mut *blocker).await.unwrap();
    let worker = store.clone();
    let call = tokio::spawn(async move {
        worker
            .renew(&lease.key, &lease.owner, lease.fencing_token, 0, 30_000)
            .await
    });
    wait_for_blocked_expiry(&store, pid, lease.expires_unix_ms).await;
    blocker.commit().await.unwrap();
    let result = call.await.unwrap();
    assert!(
        matches!(result, Err(DurableError::Fenced)),
        "late renewal: {result:?}"
    );
    let replacement = store
        .acquire_run_lease("run-1", "replacement", 30_000)
        .await
        .unwrap();
    assert!(replacement.fencing_token > lease.fencing_token);
}

#[tokio::test]
async fn postgres_run_lease_expiry_during_blocked_commit_rolls_back_all_writes() {
    let Some(store) = store().await else { return };
    let run = "run-1";
    store.save(checkpoint(run, 1, 0)).await.unwrap();
    let mut blocker = store.pool().begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "select pg_backend_pid() from orchestration_runs where application_id=$1 and run_id=$2 for update"
    ).bind(&store.namespace().application_id).bind(run).fetch_one(&mut *blocker).await.unwrap();
    let old = store.acquire_run_lease(run, "lost", 350).await.unwrap();
    let worker = store.clone();
    let call = tokio::spawn(async move { worker.commit(leased_commit(old.fencing_token)).await });
    wait_for_blocked_expiry(&store, pid, old.expires_unix_ms).await;
    blocker.commit().await.unwrap();
    assert!(matches!(call.await.unwrap(), Err(DurableError::Fenced)));
    assert_eq!(store.load(run).await.unwrap(), Some(checkpoint(run, 1, 0)));
    assert!(store.read(run).await.unwrap().is_empty());
    assert!(store.pending("tenant-a", 10).await.unwrap().is_empty());
    let current = store
        .acquire_run_lease(run, "replacement", 30_000)
        .await
        .unwrap();
    assert!(current.fencing_token > old.fencing_token);
    store
        .commit(leased_commit(current.fencing_token))
        .await
        .unwrap();
}

#[tokio::test]
async fn postgres_outbox_settlement_is_tenant_bound() {
    let Some(db) = store().await else { return };
    let row = OutboxRecord {
        outbox_id: "purchase".into(),
        tenant_id: "tenant-a".into(),
        operation_id: "order".into(),
        payload: OrchestrationValue::Null,
        attempts: 0,
        delivered: false,
    };
    db.enqueue(row.clone()).await.unwrap();
    assert!(matches!(
        db.ack_for_tenant("tenant-b", "purchase").await,
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        db.nack_for_tenant("tenant-b", "purchase").await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(db.pending("tenant-a", 1).await.unwrap(), [row]);
    db.nack_for_tenant("tenant-a", "purchase").await.unwrap();
    assert_eq!(db.pending("tenant-a", 1).await.unwrap()[0].attempts, 1);
    db.ack_for_tenant("tenant-a", "purchase").await.unwrap();
    assert!(db.pending("tenant-a", 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn postgres_concurrent_outbox_replay_checks_the_winning_payload() {
    let Some(store) = store().await else { return };
    let ns = store.namespace();
    let original = leased_commit(0).effects.remove(0);
    let mut blocker = store.pool().begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "insert into orchestration_outbox
         (application_id,runtime_id,tenant_id,outbox_id,operation_id,payload,attempts,delivered)
         values ($1,$2,$3,$4,$5,$6,7,true) returning pg_backend_pid()",
    )
    .bind(&ns.application_id)
    .bind(&ns.runtime_id)
    .bind(&ns.tenant_id)
    .bind(&original.outbox_id)
    .bind(&original.operation_id)
    .bind(serde_json::to_value(&original.payload).unwrap())
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let mut conflict = original.clone();
    conflict.payload = OrchestrationValue::text("different");
    let worker = store.clone();
    let call = tokio::spawn(async move { worker.enqueue(conflict).await });
    wait_for_blocked_worker(&store, pid).await;
    blocker.commit().await.unwrap();
    let result = call.await.unwrap();
    assert!(
        matches!(result, Err(DurableError::Conflict)),
        "lost conflict: {result:?}"
    );
    store.enqueue(original.clone()).await.unwrap();
    let mut conflict = original.clone();
    conflict.operation_id = "other".into();
    assert!(matches!(
        store.enqueue(conflict).await,
        Err(DurableError::Conflict)
    ));
    let delivered: (i32, bool) = sqlx::query_as(
        "select attempts, delivered from orchestration_outbox where application_id=$1 and outbox_id=$2"
    ).bind(&ns.application_id).bind(&original.outbox_id).fetch_one(store.pool()).await.unwrap();
    assert_eq!(delivered, (7, true));
    assert!(store.pending("tenant-a", 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn postgres_outbox_attempt_overflow_rolls_back_atomic_and_standalone_writes() {
    let Some(store) = store().await else { return };
    store.save(checkpoint("run-1", 1, 0)).await.unwrap();
    let mut request = leased_commit(0);
    request.effects[0].attempts = u32::MAX;
    assert!(matches!(
        store.commit(request.clone()).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(
        store.load("run-1").await.unwrap(),
        Some(checkpoint("run-1", 1, 0))
    );
    assert!(store.read("run-1").await.unwrap().is_empty());
    assert!(matches!(
        store.enqueue(request.effects.remove(0)).await,
        Err(DurableError::Conflict)
    ));
    assert!(store.pending("tenant-a", 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn postgres_atomic_commit_reconciles_uncertain_database_acknowledgement() {
    let Some(store) = store().await else { return };
    store.save(checkpoint("run-1", 1, 0)).await.unwrap();
    let mut request = leased_commit(7);
    if std::env::var_os("PARROT_TEST_LOST_DATABASE_ACK").is_some() {
        // The isolated fixture withholds synchronous replica acknowledgement
        // only for this connection, then ends it while COMMIT waits.
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("set synchronous_commit = 'remote_apply'")
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let worker = PostgresAtomicDurableStore::new(pool, store.namespace().clone());
        let result = worker.commit(request.clone()).await;
        let identity = |kind: &str, key: &str, revision: u64| {
            let ns = store.namespace();
            let parts = serde_json::json!([
                ns.application_id,
                ns.runtime_id,
                ns.tenant_id,
                ns.run_id,
                kind,
                key,
                revision
            ]);
            format!("postgres:v1:{parts}")
        };
        assert!(
            matches!(&result, Err(DurableError::Unknown { operation_id, .. })
            if operation_id == &identity("commit", "run-1", 2)),
            "lost database acknowledgement: {result:?}"
        );
        assert_eq!(
            store.pending("tenant-a", 10).await.unwrap(),
            request.effects
        );
        let result = OutboxStore::nack(&worker, "receipt").await;
        assert!(
            matches!(&result, Err(DurableError::Unknown { operation_id, .. })
            if operation_id == &identity("nack-outbox", "receipt", 0)),
            "lost outbox acknowledgement: {result:?}"
        );
        request.effects[0].attempts += 1;
    } else {
        store.commit(request.clone()).await.unwrap();
    }
    assert_eq!(
        store.load("run-1").await.unwrap(),
        Some(checkpoint("run-1", 2, 7))
    );
    assert_eq!(store.read("run-1").await.unwrap(), request.events);
    assert_eq!(
        store.pending("tenant-a", 10).await.unwrap(),
        request.effects
    );
}

#[tokio::test]
async fn postgres_reconnect_preserves_fences_events_and_outbox() {
    let Some(store) = store().await else { return };
    let run = "run-1";
    store.save(checkpoint(run, 1, 7)).await.unwrap();
    let old = store.acquire_run_lease(run, "writer", 1_000).await.unwrap();
    assert_eq!(old.fencing_token, 8);
    let commit = leased_commit(old.fencing_token);
    store.commit(commit.clone()).await.unwrap();
    let ns = store.namespace().clone();
    store.pool().close().await;
    // The isolated replication driver waits for the acknowledged commit
    // before stopping the old primary and promoting this standby.
    let standby = std::env::var("PARROT_TEST_STANDBY_URL").ok();
    let url = database_url().unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(standby.as_deref().unwrap_or(&url))
        .await
        .unwrap();
    if standby.is_some() {
        let recovering: bool = sqlx::query_scalar("select pg_is_in_recovery()")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(recovering);
        println!("STANDBY_READY");
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while sqlx::query_scalar::<_, bool>("select pg_is_in_recovery()")
                .fetch_one(&pool)
                .await
                .unwrap()
            {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("standby promotion timed out");
    }
    let recovered = PostgresAtomicDurableStore::new(pool, ns);
    assert_eq!(
        recovered.load(run).await.unwrap(),
        Some(checkpoint(run, 2, 8))
    );
    assert_eq!(recovered.read(run).await.unwrap(), commit.events);
    assert_eq!(
        recovered.pending("tenant-a", 10).await.unwrap(),
        commit.effects
    );
    wait_for_expiry(&recovered, old.expires_unix_ms).await;
    assert!(matches!(
        recovered
            .compare_and_set(run, 2, checkpoint(run, 2, 8))
            .await,
        Err(DurableError::Fenced)
    ));
    let next = recovered
        .acquire_run_lease(run, "writer", 30_000)
        .await
        .unwrap();
    assert_eq!(next.fencing_token, 9);
    assert!(matches!(
        recovered.release_fenced(&old).await,
        Err(DurableError::Fenced)
    ));
    recovered
        .compare_and_set_fenced(run, 2, 9, checkpoint(run, 2, 9))
        .await
        .unwrap();
    assert_eq!(
        recovered.load(run).await.unwrap(),
        Some(checkpoint(run, 3, 9))
    );
    assert_eq!(recovered.read(run).await.unwrap(), commit.events);
    assert_eq!(
        recovered.pending("tenant-a", 10).await.unwrap(),
        commit.effects
    );
    recovered.release_fenced(&next).await.unwrap();
}

async fn start_postgres_replica(
    ns: &DurableNamespace,
    mode: &str,
) -> (
    tokio::process::Child,
    DurableServiceClient<TcpDurableServiceTransport>,
) {
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "postgres_tcp_replicas_reconcile_committed_reply_loss_and_fence_old_owner",
            "--nocapture",
        ])
        .env("PARROT_TEST_POSTGRES_REPLICA", mode)
        .env("PARROT_TEST_POSTGRES_REPLICA_APP", &ns.application_id)
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let endpoint = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some(addr) = line.strip_prefix("READY ") {
                return addr.to_owned();
            }
        }
        panic!("replica exited before binding")
    })
    .await
    .unwrap();
    let client = DurableServiceClient::new(
        Arc::new(TcpDurableServiceTransport::new(endpoint)),
        ns.clone(),
    );
    (child, client)
}

#[tokio::test]
async fn postgres_tcp_replicas_reconcile_committed_reply_loss_and_fence_old_owner() {
    const CHILD: &str = "PARROT_TEST_POSTGRES_REPLICA";
    const APP: &str = "PARROT_TEST_POSTGRES_REPLICA_APP";

    struct Replica {
        service: StoreBackedDurableService<PostgresAtomicDurableStore>,
        lose_commit_reply: bool,
    }

    #[async_trait::async_trait]
    impl DurableServiceHandler for Replica {
        async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
            let commit = matches!(request.operation, DurableServiceOperation::Commit(_));
            let response = self.service.handle(request).await;
            if self.lose_commit_reply && commit && response.result.is_ok() {
                std::process::exit(72);
            }
            response
        }
    }

    if let Ok(mode) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let ns = DurableNamespace::new(std::env::var(APP).unwrap(), "runtime", "tenant-a", "run-1");
        let pg = PostgresAtomicDurableStore::new(pool, ns.clone());
        let replica = Replica {
            service: StoreBackedDurableService::new(Arc::new(pg), ns),
            lose_commit_reply: mode == "exit",
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        println!("READY {}", listener.local_addr().unwrap());
        serve_tcp(listener, Arc::new(replica)).await.unwrap();
        return;
    }

    let Some(store) = store().await else { return };
    let (mut primary, a) = start_postgres_replica(store.namespace(), "exit").await;
    let (mut standby, b) = start_postgres_replica(store.namespace(), "normal").await;
    let run = "run-1";
    a.save(checkpoint(run, 1, 7)).await.unwrap();
    let old = a.acquire_run_lease(run, "worker", 30_000).await.unwrap();
    assert_eq!(old.fencing_token, 8);
    assert!(matches!(
        b.acquire_run_lease(run, "worker", 30_000).await,
        Err(DurableError::Conflict)
    ));
    let old = a
        .renew(&old.key, &old.owner, old.fencing_token, 0, 1_000)
        .await
        .unwrap();
    let request = leased_commit(old.fencing_token);
    assert!(
        matches!(a.commit(request.clone()).await, Err(DurableError::Unknown { operation_id, .. }) if !operation_id.is_empty())
    );
    let exit = tokio::time::timeout(std::time::Duration::from_secs(10), primary.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit.code(), Some(72));
    assert_eq!(b.load(run).await.unwrap(), Some(checkpoint(run, 2, 8)));
    assert_eq!(b.read(run).await.unwrap(), request.events);
    assert_eq!(b.pending("tenant-a", 10).await.unwrap(), request.effects);
    wait_for_expiry(&store, old.expires_unix_ms).await;
    let current = b.acquire_run_lease(run, "worker", 30_000).await.unwrap();
    assert_eq!(current.fencing_token, 9);
    let (mut restarted, c) = start_postgres_replica(store.namespace(), "normal").await;
    assert!(matches!(
        c.release_fenced(&old).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        c.compare_and_set(run, 2, checkpoint(run, 2, 8)).await,
        Err(DurableError::Fenced)
    ));
    b.compare_and_set(run, 2, checkpoint(run, 2, 9))
        .await
        .unwrap();
    b.release_fenced(&current).await.unwrap();
    assert_eq!(c.load(run).await.unwrap(), Some(checkpoint(run, 3, 9)));
    assert_eq!(c.read(run).await.unwrap(), request.events);
    assert_eq!(c.pending("tenant-a", 10).await.unwrap(), request.effects);
    restarted.kill().await.unwrap();
    standby.kill().await.unwrap();
}

#[tokio::test]
async fn postgres_worker_exit_recovers_run_lease_without_deleting_the_generation() {
    const CHILD: &str = "PARROT_TEST_PG_WORKER_APP";
    if let Ok(app) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let worker = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", "tenant-a", "run-1"),
        );
        let lease = worker
            .acquire_run_lease("run-1", "former", 300)
            .await
            .unwrap();
        assert_eq!(lease.fencing_token, 1);
        // Simulate a crash immediately after the database acknowledged acquisition.
        std::process::exit(71);
    }
    let Some(store) = store().await else { return };
    store.save(checkpoint("run-1", 1, 0)).await.unwrap();
    let exit = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "postgres_worker_exit_recovers_run_lease_without_deleting_the_generation",
            ])
            .env(CHILD, &store.namespace().application_id)
            .kill_on_drop(true)
            .status(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(exit.code(), Some(71));
    let lease = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match store
                .acquire_run_lease("run-1", "replacement", 30_000)
                .await
            {
                Ok(lease) => break lease,
                Err(DurableError::Conflict) => {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await
                }
                other => panic!("unexpected takeover: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(lease.fencing_token, 2);
    assert!(matches!(
        store.commit(leased_commit(1)).await,
        Err(DurableError::Fenced)
    ));
    assert_eq!(
        store.load("run-1").await.unwrap(),
        Some(checkpoint("run-1", 1, 0))
    );
    let renewed = store
        .renew(&lease.key, &lease.owner, lease.fencing_token, 0, 30_000)
        .await
        .unwrap();
    store
        .commit(leased_commit(renewed.fencing_token))
        .await
        .unwrap();
    store.release_fenced(&renewed).await.unwrap();
}

#[tokio::test]
async fn postgres_worker_lease_ignores_remote_clock_skew() {
    let Some(first) = store().await else { return };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let second = PostgresAtomicDurableStore::new(pool, first.namespace().clone());
    let lease = first
        .acquire("job".into(), "worker-a".into(), 1, 30_000)
        .await
        .unwrap();
    let early = second
        .acquire("job".into(), "worker-b".into(), 4_000_000_000_000, 30_000)
        .await;
    assert!(
        matches!(early, Err(DurableError::Conflict)),
        "clock skew displaced live owner: {early:?}"
    );
    let renewed = first
        .renew("job", "worker-a", lease.fencing_token, u64::MAX, 30_000)
        .await
        .unwrap();
    assert!(renewed.expires_unix_ms >= lease.expires_unix_ms);
    assert_eq!(renewed.fencing_token, lease.fencing_token);
    assert!(first.acquire("key".into(), "a".into(), 0, 0).await.is_err());
    assert!(first
        .acquire("key".into(), "a".into(), 0, u64::MAX)
        .await
        .is_err());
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
            let lease = store
                .acquire("job".into(), id.to_string(), 10, 30_000)
                .await;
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
    assert!(matches!(
        LeaseStore::release(&store, "job", &old.owner).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        store
            .acquire("job".into(), old.owner.clone(), 11, 30_000)
            .await,
        Err(DurableError::Conflict)
    ));
    store.release_fenced(old).await.unwrap();
    let next = store
        .acquire("job".into(), old.owner.clone(), 11, 30_000)
        .await
        .unwrap();
    assert!(next.fencing_token > old.fencing_token);
    assert!(matches!(
        store.release_fenced(old).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        LeaseStore::release(&store, "job", &old.owner).await,
        Err(DurableError::Fenced)
    ));
    store
        .renew("job", &old.owner, next.fencing_token, 0, 30_000)
        .await
        .unwrap();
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
async fn postgres_timer_cutoff_cannot_steal_or_delete_a_live_claim() {
    let Some(store) = store().await else { return };
    store
        .schedule(TimerRecord {
            timer_id: "skew".into(),
            run_id: "run-1".into(),
            due_unix_ms: 1,
        })
        .await
        .unwrap();
    let claim = store
        .claim_due(1, "first".into(), 30_000)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let future = 4_000_000_000_000;
    assert!(store
        .claim_due(future, "second".into(), 30_000)
        .await
        .unwrap()
        .is_empty());
    #[allow(deprecated)]
    let due = store.due(future).await.unwrap();
    assert!(due.is_empty());
    TimerStore::nack(&store, &claim, 200).await.unwrap();
    assert!(store
        .claim_due(199, "second".into(), 30_000)
        .await
        .unwrap()
        .is_empty());
    let next = store
        .claim_due(200, "second".into(), 30_000)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(next.fencing_token > claim.fencing_token);
    assert_ne!(next.claim_id, claim.claim_id);
    TimerStore::ack(&store, &next).await.unwrap();
}

#[tokio::test]
async fn postgres_timer_blocked_ack_and_nack_cannot_modify_an_expired_claim() {
    let Some(store) = store().await else { return };
    for key in ["ack", "nack"] {
        store
            .schedule(TimerRecord {
                timer_id: key.into(),
                run_id: "run-1".into(),
                due_unix_ms: 1,
            })
            .await
            .unwrap();
        let now: i64 =
            sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
                .fetch_one(store.pool())
                .await
                .unwrap();
        let claim = store
            .claim_due(now as u64, "lost".into(), 350)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let expiry = claim.expires_unix_ms;
        let generation = claim.fencing_token;
        let mut blocker = store.pool().begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar(
            "select pg_backend_pid() from orchestration_timers where application_id=$1 and timer_id=$2 for update"
        ).bind(&store.namespace().application_id).bind(key).fetch_one(&mut *blocker).await.unwrap();
        let worker = store.clone();
        let call = tokio::spawn(async move {
            if key == "ack" {
                TimerStore::ack(&worker, &claim).await
            } else {
                TimerStore::nack(&worker, &claim, 999).await
            }
        });
        wait_for_blocked_expiry(&store, pid, expiry).await;
        blocker.commit().await.unwrap();
        let result = call.await.unwrap();
        assert!(
            matches!(result, Err(DurableError::Fenced)),
            "late {key}: {result:?}"
        );
        let next = store
            .claim_due(1, "next".into(), 30_000)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(next.timer.due_unix_ms, 1);
        assert_eq!(next.fencing_token, generation + 1);
        TimerStore::ack(&store, &next).await.unwrap();
    }
}

#[test]
fn postgres_fenced_timer_releases_row_before_worker_stops_polling() {
    let Some(url) = database_url() else { return };
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let first = runtime();
    let second = runtime();
    let original = first.block_on(store()).unwrap();
    let successor = second.block_on(async {
        let pool = PgPoolOptions::new().connect(&url).await.unwrap();
        PostgresAtomicDurableStore::new(pool, original.namespace().clone())
    });
    for key in ["ack", "nack"] {
        let stale = first.block_on(async {
            original
                .schedule(TimerRecord {
                    timer_id: key.into(),
                    run_id: "run-1".into(),
                    due_unix_ms: 1,
                })
                .await
                .unwrap();
            let claim = original
                .claim_due(1, "old".into(), 30_000)
                .await
                .unwrap()
                .pop()
                .unwrap();
            sqlx::query(
                "update orchestration_timers set claim_expires_unix_ms=1
                         where application_id=$1 and timer_id=$2",
            )
            .bind(&original.namespace().application_id)
            .bind(key)
            .execute(original.pool())
            .await
            .unwrap();
            let result = if key == "ack" {
                TimerStore::ack(&original, &claim).await
            } else {
                TimerStore::nack(&original, &claim, 999).await
            };
            assert!(matches!(result, Err(DurableError::Fenced)));
            claim
        });
        // No background task on the original runtime can flush a deferred rollback.
        second.block_on(async {
            let mut claims = successor.claim_due(1, "new".into(), 30_000).await.unwrap();
            assert_eq!(claims.len(), 1, "timer still locked after rejected {key}");
            let next = claims.pop().unwrap();
            assert_eq!(next.timer, stale.timer);
            assert_eq!(next.fencing_token, stale.fencing_token + 1);
            TimerStore::ack(&successor, &next).await.unwrap();
        });
    }
}

#[tokio::test]
async fn postgres_timer_batches_skip_locked_keep_order_and_never_overlap() {
    let Some(store) = store().await else { return };
    let ns = store.namespace();
    sqlx::query(
        "insert into orchestration_timers
         (application_id, runtime_id, tenant_id, timer_id, run_id, due_unix_ms)
         select $1, $2, $3, lpad(id::text, 4, '0'), $4, id%3
         from generate_series(0, 2048) as id",
    )
    .bind(&ns.application_id)
    .bind(&ns.runtime_id)
    .bind(&ns.tenant_id)
    .bind(&ns.run_id)
    .execute(store.pool())
    .await
    .unwrap();
    let mut blocker = store.pool().begin().await.unwrap();
    sqlx::query(
        "select 1 from orchestration_timers where application_id=$1 and timer_id='0000' for update",
    )
    .bind(&ns.application_id)
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let mut workers = tokio::task::JoinSet::new();
    for id in 0..4 {
        let worker = store.clone();
        workers.spawn(async move { worker.claim_due(2, id.to_string(), 30_000).await.unwrap() });
    }
    let mut timers = BTreeSet::new();
    let mut tokens = BTreeSet::new();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(batch) = workers.join_next().await {
            let batch = batch.unwrap();
            assert!(batch.len() <= 1024);
            assert!(batch.windows(2).all(|pair| {
                let [a, b] = [&pair[0].timer, &pair[1].timer];
                (a.due_unix_ms, &a.timer_id) < (b.due_unix_ms, &b.timer_id)
            }));
            for c in batch {
                assert_eq!(c.fencing_token, 1);
                assert!(timers.insert(c.timer.timer_id));
                assert!(tokens.insert(c.claim_id));
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(timers.len(), 2048);
    assert!(!timers.contains("0000"));
    blocker.commit().await.unwrap();
    let last = store.claim_due(2, "retry".into(), 30_000).await.unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].timer.timer_id, "0000");
}

#[tokio::test]
async fn postgres_timer_exhausted_generation_aborts_the_batch() {
    let Some(store) = store().await else { return };
    for id in ["a", "z"] {
        store
            .schedule(TimerRecord {
                timer_id: id.into(),
                run_id: "run-1".into(),
                due_unix_ms: 0,
            })
            .await
            .unwrap();
    }
    sqlx::query(
        "update orchestration_timers set fencing_token=$2 where application_id=$1 and timer_id='z'",
    )
    .bind(&store.namespace().application_id)
    .bind(i64::MAX)
    .execute(store.pool())
    .await
    .unwrap();
    assert!(store.claim_due(0, "worker".into(), 30_000).await.is_err());
    let rows: Vec<(String, i64, Option<String>)> = sqlx::query_as(
        "select timer_id, fencing_token, claim_id from orchestration_timers where application_id=$1 order by timer_id"
    ).bind(&store.namespace().application_id).fetch_all(store.pool()).await.unwrap();
    assert_eq!(
        rows,
        vec![("a".into(), 0, None), ("z".into(), i64::MAX, None)]
    );
}

#[tokio::test]
async fn postgres_timer_rejects_overflow_without_mutating_the_row() {
    let Some(store) = store().await else { return };
    let mut timer = TimerRecord {
        timer_id: "bounds".into(),
        run_id: "run-1".into(),
        due_unix_ms: u64::MAX,
    };
    assert!(matches!(
        store.schedule(timer.clone()).await,
        Err(DurableError::Conflict)
    ));
    timer.due_unix_ms = 0;
    store.schedule(timer).await.unwrap();
    assert!(store.claim_due(0, " ".into(), 30_000).await.is_err());
    assert!(store.claim_due(0, "worker".into(), 0).await.is_err());
    let claim = store
        .claim_due(0, "worker".into(), 30_000)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(matches!(
        TimerStore::nack(&store, &claim, u64::MAX).await,
        Err(DurableError::Conflict)
    ));
    TimerStore::ack(&store, &claim).await.unwrap();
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
    let claims = first.claim_due(now, "worker".into(), 30_000).await.unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].timer.run_id, "run-1");
    #[allow(deprecated)]
    let due = first.due(now).await.unwrap();
    assert!(due.is_empty());
    // This test isolates run filtering from wall-clock scheduling. Real
    // expiry while ack/nack are blocked is exercised separately.
    let expired = sqlx::query(
        "update orchestration_timers set claim_expires_unix_ms = 0
         where application_id=$1 and timer_id=$2 and claim_id=$3",
    )
    .bind(&first.namespace().application_id)
    .bind(&claims[0].timer.timer_id)
    .bind(&claims[0].claim_id)
    .execute(first.pool())
    .await
    .unwrap();
    assert_eq!(expired.rows_affected(), 1);
    let replacement = first
        .claim_due(now + 100, "new".into(), 30_000)
        .await
        .unwrap();
    assert_eq!(replacement.len(), 1);
    assert!(replacement[0].fencing_token > claims[0].fencing_token);
    assert!(matches!(
        TimerStore::nack(&first, &claims[0], now).await,
        Err(DurableError::Fenced)
    ));
    TimerStore::ack(&first, &replacement[0]).await.unwrap();
    let other = second
        .claim_due(now, "worker".into(), 30_000)
        .await
        .unwrap();
    assert_eq!(other.len(), 1);
    assert_eq!(other[0].timer.run_id, "run-2");
}

fn run_result() -> RunResult {
    RunResult {
        run_id: "run-1".into(),
        output: OrchestrationValue::text("done"),
        state: RunState::new(OrchestrationValue::text("state")),
        steps: 1,
        events: Vec::new(),
    }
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
    let result = run_result();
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
