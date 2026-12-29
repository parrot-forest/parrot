use super::*;
use parrot_orchestration_durable::postgres::{StartState, StartTicket};

fn context(tenant: &str) -> RunContextOverrides {
    RunContextOverrides {
        tenant_id: tenant.into(),
        ..Default::default()
    }
}

struct ExitBeforeCheckpoint;

pub(super) struct PauseCommit {
    pub(super) reached: Notify,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    calls: AtomicUsize,
    completed_only: bool,
}

impl PauseCommit {
    pub(super) fn new(completed_only: bool) -> (Arc<Self>, std::sync::mpsc::Sender<()>) {
        let (release, rx) = std::sync::mpsc::channel();
        (
            Arc::new(Self {
                reached: Notify::new(),
                release: std::sync::Mutex::new(rx),
                calls: AtomicUsize::new(0),
                completed_only,
            }),
            release,
        )
    }
}

impl parrot_orchestration_runtime::OutboxProjection for PauseCommit {
    fn project(
        &self,
        _: &str,
        event: &parrot_orchestration_core::OrchestrationEvent,
    ) -> Result<Vec<parrot_orchestration_runtime::OutboxRecord>, RuntimeError> {
        if (!self.completed_only || event.kind == EventKind::NodeCompleted)
            && self.calls.fetch_add(1, Ordering::SeqCst) == 0
        {
            tokio::task::block_in_place(|| {
                self.reached.notify_one();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(4))
                    .unwrap();
            });
        }
        Ok(vec![])
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn durable_queue_cancel_wins_after_claim_before_checkpoint() {
    let Some(db) = store().await else { return };
    let a = "tenant-a";
    authorize(&db, a).await;
    let (pause, release) = PauseCommit::new(false);
    let gate = Arc::new(Gate::default());
    let control = class_owner(&db, a, gate.clone(), 1).await.unwrap();
    let s = class_owner_projected(&db, a, gate.clone(), 1, Some(pause.clone()))
        .await
        .unwrap();
    enqueue(&s, a, "run-1").await;
    let owner = s.clone();
    let task = tokio::spawn(async move {
        owner
            .dispatch_queued_start(&CancellationHandle::new())
            .await
    });
    timeout(Duration::from_secs(3), pause.reached.notified())
        .await
        .unwrap();
    assert_eq!(
        control.cancel_queued_start("run-1").await.unwrap().state,
        StartState::Cancelled
    );
    release.send(()).unwrap();
    let report = timeout(Duration::from_secs(4), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!matches!(report.status, RecoveryStatus::Completed(_)));
    assert_eq!(gate.calls.load(Ordering::SeqCst), 0);
    assert!(db.load("run-1").await.unwrap().is_none());
    control.cancel_queued_start("run-1").await.unwrap();
    let events = db.read_feed("run-1", 0, 20).await.unwrap();
    use parrot_orchestration_core::EventType;
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == EventType::RunQueued)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == EventType::RunCancelled)
            .count(),
        1
    );
    assert!(!events.iter().any(|e| e.event_type == EventType::RunStarted));
    assert_eq!(
        s.start_ticket("run-1").await.unwrap().unwrap().state,
        StartState::Cancelled
    );
}

#[tokio::test]
async fn durable_queue_dequeue_rechecks_live_authority_and_bound_run() {
    let Some(db) = store().await else { return };
    let a = "tenant-a";
    authorize(&db, a).await;
    let gate = Arc::new(Gate::default());
    let s = class_owner(&db, a, gate.clone(), 1).await.unwrap();
    let t = enqueue(&s, a, "run-1").await;
    let other = (*s).clone().for_run("different").unwrap();
    assert!(other.start_ticket("run-1").await.is_err());
    assert!(other.cancel_queued_start("run-1").await.is_err());
    assert!(other
        .dispatch_queued_start(&CancellationHandle::new())
        .await
        .unwrap()
        .is_none());
    PostgresCapabilityAuthority::new(db.pool().clone())
        .publish(&scope(&db, a), 1, None)
        .await
        .unwrap();
    assert!(s
        .dispatch_queued_start(&CancellationHandle::new())
        .await
        .is_err());
    assert_eq!(s.start_ticket("run-1").await.unwrap().unwrap(), t);
    assert!(db.load("run-1").await.unwrap().is_none());
    assert_eq!(gate.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        s.cancel_queued_start("run-1").await.unwrap().state,
        StartState::Cancelled
    );
}

#[tokio::test]
async fn durable_queue_rejects_corrupt_deadline_then_continues() {
    let Some(db) = store().await else { return };
    let a = "tenant-a";
    authorize(&db, a).await;
    let s = class_owner(&db, a, Arc::new(ReplaceNode), 1).await.unwrap();
    enqueue(&s, a, "run-1").await;
    enqueue(&s, a, "good").await;
    sqlx::query("update orchestration_starts set deadline=deadline+100000 where application_id=$1 and run_id='run-1'")
        .bind(&db.namespace().application_id).execute(db.pool()).await.unwrap();
    let signal = CancellationHandle::new();
    let report = s.dispatch_queued_start(&signal).await.unwrap().unwrap();
    assert!(matches!(
        report.status,
        RecoveryStatus::Storage(DurableError::Conflict)
    ));
    assert_eq!(
        s.start_ticket("run-1").await.unwrap().unwrap().state,
        StartState::Rejected
    );
    assert!(db.load("run-1").await.unwrap().is_none());
    let next = s.dispatch_queued_start(&signal).await.unwrap().unwrap();
    assert_eq!(next.run_id, "good");
    assert!(matches!(next.status, RecoveryStatus::Completed(_)));
}
impl parrot_orchestration_runtime::OutboxProjection for ExitBeforeCheckpoint {
    fn project(
        &self,
        _: &str,
        _: &parrot_orchestration_core::OrchestrationEvent,
    ) -> Result<Vec<parrot_orchestration_runtime::OutboxRecord>, RuntimeError> {
        std::process::exit(79)
    }
}

#[tokio::test]
async fn durable_queue_worker_lost_before_first_commit_then_serve() {
    const CHILD: &str = "PARROT_START_QUEUE_EXIT";
    let a = "tenant-a";
    if let Ok(app) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let db = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", a, "run-1"),
        );
        let worker = class_owner_projected(
            &db,
            a,
            Arc::new(Crash),
            1,
            Some(Arc::new(ExitBeforeCheckpoint)),
        )
        .await
        .unwrap();
        panic!(
            "unexpected result {:?}",
            worker
                .dispatch_queued_start(&CancellationHandle::new())
                .await
        );
    }
    let Some(db) = store().await else { return };
    authorize(&db, a).await;
    let controller = class_owner(&db, a, Arc::new(ReplaceNode), 1).await.unwrap();
    let original = enqueue(&controller, a, "run-1").await;
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "production::start_queue::durable_queue_worker_lost_before_first_commit_then_serve",
            "--nocapture",
        ])
        .env(CHILD, &db.namespace().application_id)
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(79),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(db.load("run-1").await.unwrap().is_none());
    assert_eq!(
        controller.start_ticket("run-1").await.unwrap().unwrap(),
        original
    );
    let stop = CancellationHandle::new();
    assert!(controller
        .dispatch_queued_start(&stop)
        .await
        .unwrap()
        .is_none());
    let (send, mut recv) = tokio::sync::mpsc::channel(2);
    let mut worker = (*controller).clone();
    let signal = stop.clone();
    let task = tokio::spawn(async move { worker.serve(&signal, send).await });
    let result = timeout(Duration::from_secs(6), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.run_id, "run-1");
    assert!(
        matches!(result.status, RecoveryStatus::Completed(_)),
        "{:?}",
        result.status
    );
    stop.cancel();
    task.await.unwrap().unwrap();
    assert!(db.load("run-1").await.unwrap().unwrap().completed);
    assert_eq!(
        controller
            .start_ticket("run-1")
            .await
            .unwrap()
            .unwrap()
            .state,
        StartState::Started
    );
}
fn budget() -> BudgetSnapshot {
    BudgetSnapshot {
        max_concurrency: 1,
        ..BudgetSnapshot::new(50, 30000)
    }
}

async fn enqueue(s: &PostgresRunSupervisor, tenant: &str, id: &str) -> StartTicket {
    s.enqueue_start(id, OrchestrationValue::text(id), budget(), context(tenant))
        .await
        .unwrap()
}

#[tokio::test]
async fn durable_queue_restart_duplicate_and_cancel_preserve_fifo() {
    let Some(db) = store().await else { return };
    let a = "tenant-a";
    let b = "tenant-b";
    authorize(&db, a).await;
    authorize(&db, b).await;
    let first = class_owner(&db, a, Arc::new(ReplaceNode), 1).await.unwrap();
    let peer = class_owner(&db, b, Arc::new(ReplaceNode), 1).await.unwrap();
    let x = enqueue(&first, a, "z").await;
    assert_eq!(x, enqueue(&first, a, "z").await);
    assert!(first
        .enqueue_start("z", OrchestrationValue::Null, budget(), context(a))
        .await
        .is_err());
    assert!(peer.start_ticket("z").await.unwrap().is_none());
    assert!(peer.cancel_queued_start("z").await.is_err());
    let y = enqueue(&peer, b, "a").await;
    assert!(y.position > x.position);
    let stop = CancellationHandle::new();
    assert!(peer.dispatch_queued_start(&stop).await.unwrap().is_none());
    full(start(peer.clone(), b, "skip", 1).await);
    drop(first);
    let next = class_owner(&db, a, Arc::new(ReplaceNode), 1).await.unwrap();
    assert_eq!(next.start_ticket("z").await.unwrap().unwrap(), x);
    let cancelled = next.cancel_queued_start("z").await.unwrap();
    assert_eq!(cancelled.state, StartState::Cancelled);
    assert_eq!(cancelled, enqueue(&next, a, "z").await);
    assert_eq!(cancelled, next.cancel_queued_start("z").await.unwrap());
    assert!(matches!(
        start(next, a, "z", 1).await,
        RecoveryStatus::Superseded
    ));
    let r = peer.dispatch_queued_start(&stop).await.unwrap().unwrap();
    assert_eq!(r.run_id, "a");
    assert!(
        matches!(r.status, RecoveryStatus::Completed(_)),
        "{:?}",
        r.status
    );
    assert_eq!(
        peer.cancel_queued_start("a").await.unwrap().state,
        StartState::Started
    );
    assert!(peer.dispatch_queued_start(&stop).await.unwrap().is_none());
}

#[tokio::test]
async fn durable_queue_timeout_capacity_and_replay() {
    let Some(db) = store().await else { return };
    let a = "tenant-a";
    authorize(&db, a).await;
    let s = class_owner(&db, a, Arc::new(ReplaceNode), 1).await.unwrap();
    let brief = BudgetSnapshot {
        max_wall_time_ms: 150,
        ..budget()
    };
    let excessive = BudgetSnapshot {
        max_steps: u32::MAX,
        ..budget()
    };
    assert!(s
        .enqueue_start("bad", OrchestrationValue::Null, excessive, context(a))
        .await
        .is_err());
    assert!(s.start_ticket("bad").await.unwrap().is_none());
    let t = s
        .enqueue_start("short", OrchestrationValue::Null, brief.clone(), context(a))
        .await
        .unwrap();
    for id in ["1", "2", "3"] {
        enqueue(&s, a, id).await;
    }
    assert!(s
        .enqueue_start("4", OrchestrationValue::Null, budget(), context(a))
        .await
        .is_err());
    sleep(Duration::from_millis(200)).await;
    let expired = s
        .enqueue_start("short", OrchestrationValue::Null, brief, context(a))
        .await
        .unwrap();
    assert_eq!(expired.state, StartState::Expired);
    assert_eq!(expired.expires_unix_ms, t.expires_unix_ms);
    enqueue(&s, a, "4").await;
    let stop = CancellationHandle::new();
    assert_eq!(
        s.dispatch_queued_start(&stop)
            .await
            .unwrap()
            .unwrap()
            .run_id,
        "1"
    );
    assert_eq!(s.start_ticket("short").await.unwrap().unwrap(), expired);
}

#[tokio::test]
async fn durable_queue_two_dispatchers_only_one_handoff() {
    let Some(db) = store().await else { return };
    let a = "tenant-a";
    authorize(&db, a).await;
    let gate = Arc::new(Gate::default());
    let s = class_owner(&db, a, gate.clone(), 1).await.unwrap();
    let other = class_owner(&db, a, gate.clone(), 1).await.unwrap();
    enqueue(&s, a, "run-1").await;
    let stop = CancellationHandle::new();
    let owner = s.clone();
    let task = tokio::spawn(async move {
        owner
            .dispatch_queued_start(&CancellationHandle::new())
            .await
    });
    timeout(Duration::from_secs(4), gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(
        other.cancel_queued_start("run-1").await.unwrap().state,
        StartState::Started
    );
    assert!(other.dispatch_queued_start(&stop).await.unwrap().is_none());
    gate.release.notify_one();
    timeout(Duration::from_secs(4), gate.entered.notified())
        .await
        .unwrap();
    gate.release.notify_one();
    let report = task.await.unwrap().unwrap().unwrap();
    assert!(matches!(report.status, RecoveryStatus::Completed(_)));
    assert_eq!(gate.calls.load(Ordering::SeqCst), 2);
    assert!(db.load("run-1").await.unwrap().unwrap().completed);
}
