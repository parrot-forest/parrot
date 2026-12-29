use super::*;
#[path = "application_wait.rs"]
mod application_wait;
use parrot_orchestration_core::{
    BudgetSnapshot, ExecutionProfile, FlowDefinition, NodeSpec, SchemaDescriptor, SchemaKind,
};
use parrot_orchestration_durable::postgres::{
    PostgresRunSupervisor, RecoveryStatus, SupervisorPolicy,
};
use parrot_orchestration_runtime::{
    CancellationHandle, InlineRuntime, NodeRegistry, ReplaceNode, RunContextOverrides,
};

fn policy(owner: &str) -> SupervisorPolicy {
    SupervisorPolicy {
        owner: owner.into(),
        lease_ms: 500,
        poll_ms: 15,
        page_size: 1,
        parallel: false,
    }
}
fn runtime(db: &PostgresAtomicDurableStore) -> InlineRuntime {
    with_executor(db, Arc::new(ReplaceNode))
}

fn with_executor(
    db: &PostgresAtomicDurableStore,
    executor: Arc<dyn parrot_orchestration_runtime::NodeExecutor>,
) -> InlineRuntime {
    let schema = SchemaDescriptor::native("any", 1, SchemaKind::Any).unwrap();
    let node = NodeSpec {
        id: "step".into(),
        kind: "work".into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    };
    let flow = FlowDefinition {
        id: "flow".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    };
    InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", executor),
    )
    .unwrap()
}

fn context() -> RunContextOverrides {
    RunContextOverrides {
        tenant_id: "tenant-a".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn duplicate_start_does_not_enroll_unmanaged_run() {
    let Some(db) = store().await else { return };
    let original = checkpoint("run-1", 1, 0);
    db.save(original.clone()).await.unwrap();
    let mut supervisor =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", runtime(&db), policy("other"))
            .unwrap();
    let stop = CancellationHandle::new();
    let result = supervisor
        .start(
            "run-1",
            OrchestrationValue::Null,
            BudgetSnapshot::new(10, 30000),
            context(),
            &CancellationHandle::new(),
            &stop,
        )
        .await;
    assert!(matches!(result, RecoveryStatus::Superseded));
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), original);
    let reports = supervisor.recover_page(&stop).await.unwrap();
    assert!(
        reports.is_empty(),
        "unmanaged run was enrolled: {reports:?}"
    );
    db.append(event("run-1", "still-unmanaged")).await.unwrap();
}

use parrot_orchestration_core::{NodeContext, NodeOutcome};
use parrot_orchestration_runtime::{NodeError, NodeExecutor, RuntimeError};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Default)]
struct Payment(AtomicUsize);
#[async_trait::async_trait]
impl NodeExecutor for Payment {
    async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        if ctx.run_id == "bank" {
            return Ok(NodeOutcome::Unknown {
                operation_id: "bank-42".into(),
                reason: "receipt missing".into(),
            });
        }
        tokio::time::sleep(Duration::from_millis(1100)).await;
        Ok(NodeOutcome::Completed {
            output: ctx.input,
            state_patch: None,
        })
    }
}

fn instance(base: &PostgresAtomicDurableStore, id: &str) -> PostgresAtomicDurableStore {
    PostgresAtomicDurableStore::new(
        base.pool().clone(),
        DurableNamespace::new(&base.namespace().application_id, "runtime", "tenant-a", id),
    )
}

#[tokio::test]
async fn live_run_renews_then_explicit_resolution_is_fenced() {
    let Some(db) = store().await else { return };
    let pay = Arc::new(Payment::default());
    let rt = with_executor(&db, pay.clone());
    let writer =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", rt.clone(), policy("writer"))
            .unwrap();
    let mut rival =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", rt, policy("rival")).unwrap();
    let stop = CancellationHandle::new();
    let cancel = CancellationHandle::new();
    let run = writer.start(
        "slow",
        OrchestrationValue::text("once"),
        BudgetSnapshot::new(10, 30000),
        context(),
        &cancel,
        &stop,
    );
    let compete = async {
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert!(rival.recover_page(&stop).await.unwrap().is_empty());
        assert!(matches!(
            instance(&db, "slow")
                .acquire_run_lease("slow", "rival", 1000)
                .await,
            Err(DurableError::Conflict)
        ));
    };
    let (result, ()) = tokio::join!(run, compete);
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    let result = writer
        .start(
            "bank",
            OrchestrationValue::text("pay"),
            BudgetSnapshot::new(10, 30000),
            context(),
            &cancel,
            &stop,
        )
        .await;
    assert!(
        matches!(
            result,
            RecoveryStatus::Runtime(RuntimeError::Unknown { .. })
        ),
        "{result:?}"
    );
    let bank = instance(&db, "bank");
    let before = bank.load("bank").await.unwrap().unwrap();
    assert!(rival.recover_page(&stop).await.unwrap().is_empty());
    assert!(matches!(
        rival
            .resume_paused("bank", before.checkpoint_version, &stop)
            .await,
        RecoveryStatus::Superseded
    ));
    let resolve = async |who: &PostgresRunSupervisor| {
        who.resolve(
            "bank",
            before.checkpoint_version,
            "bank-42".into(),
            OrchestrationValue::text("paid"),
            &stop,
        )
        .await
    };
    let (a, b) = tokio::join!(resolve(&writer), resolve(&rival));
    assert!(
        matches!(
            (&a, &b),
            (RecoveryStatus::Completed(_), RecoveryStatus::Superseded)
                | (RecoveryStatus::Superseded, RecoveryStatus::Completed(_))
        ),
        "{a:?} {b:?}"
    );
    let saved = bank.load("bank").await.unwrap().unwrap();
    assert_eq!(saved.output, Some(OrchestrationValue::text("paid")));
    assert_eq!(pay.0.load(Ordering::SeqCst), 2);
    assert!(saved.fencing_token > before.fencing_token);
}

#[tokio::test]
async fn shutdown_keeps_pause_and_only_explicit_resume_advances() {
    let Some(db) = store().await else { return };
    let writer =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", runtime(&db), policy("old"))
            .unwrap();
    let stop = CancellationHandle::new();
    let cancel = CancellationHandle::new();
    cancel.pause();
    let run = writer.start(
        "run-1",
        OrchestrationValue::text("resume"),
        BudgetSnapshot::new(10, 30000),
        context(),
        &cancel,
        &stop,
    );
    let wait = async {
        loop {
            if let Some(cp) = db.load("run-1").await.unwrap() {
                if matches!(cp.status, CheckpointStatus::Paused) {
                    stop.cancel();
                    break cp;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let (status, cp) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(run, wait) })
            .await
            .unwrap();
    assert!(matches!(status, RecoveryStatus::Stopped));
    tokio::time::sleep(Duration::from_millis(600)).await;
    let mut next =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", runtime(&db), policy("next"))
            .unwrap();
    let live = CancellationHandle::new();
    assert!(next.recover_page(&live).await.unwrap().is_empty());
    assert_eq!(db.load("run-1").await.unwrap(), Some(cp.clone()));
    assert!(matches!(
        next.resume_paused("run-1", cp.checkpoint_version, &live)
            .await,
        RecoveryStatus::Completed(_)
    ));
    assert!(matches!(
        next.resume_paused("run-1", cp.checkpoint_version, &live)
            .await,
        RecoveryStatus::Superseded
    ));
}

#[derive(Default)]
struct Interrupted {
    entered: tokio::sync::Notify,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl NodeExecutor for Interrupted {
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        std::future::pending().await
    }

    async fn recover_attempt(
        &self,
        _: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        if ctx.run_id == "during-serve" {
            self.entered.notify_one();
            return std::future::pending().await;
        }
        Ok((ctx.run_id == "b").then(|| NodeOutcome::Completed {
            output: OrchestrationValue::text("verified"),
            state_patch: None,
        }))
    }
}

#[tokio::test]
async fn shutdown_closed_reports_drains_inflight_recovery() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Interrupted::default());
    let make = |id: &str| {
        let mut p = policy(id);
        p.lease_ms = 30000;
        PostgresRunSupervisor::new(
            db.pool().clone(),
            "tenant-a",
            with_executor(&db, node.clone()),
            p,
        )
        .unwrap()
    };
    let writer = make("writer");
    let stop = CancellationHandle::new();
    let cancel = CancellationHandle::new();
    let start = writer.start(
        "during-serve",
        OrchestrationValue::Null,
        BudgetSnapshot::new(10, 30000),
        context(),
        &cancel,
        &stop,
    );
    let wait = async {
        node.entered.notified().await;
        stop.cancel()
    };
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(start, wait) })
            .await
            .unwrap();
    assert!(matches!(result, RecoveryStatus::Stopped));
    let mut reader = make("reader");
    let original = CancellationHandle::new();
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let close = async {
        node.entered.notified().await;
        drop(rx)
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(reader.serve(&original, tx), close)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(!original.is_cancelled());
    let expires:i64=sqlx::query_scalar("select expires_unix_ms from orchestration_leases where application_id=$1 and owner='reader'")
        .bind(&db.namespace().application_id).fetch_one(db.pool()).await.unwrap();
    assert_eq!(expires, 0);
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_releases_generation_before_returning() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Interrupted::default());
    let mut p = policy("outgoing");
    p.lease_ms = 30000;
    let old = PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        with_executor(&db, node.clone()),
        p,
    )
    .unwrap();
    let cancel = CancellationHandle::new();
    let stop = CancellationHandle::new();
    let run = old.start(
        "run-1",
        OrchestrationValue::Null,
        BudgetSnapshot::new(10, 30000),
        context(),
        &cancel,
        &stop,
    );
    let shutdown = async {
        node.entered.notified().await;
        stop.cancel()
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(run, shutdown)
    })
    .await
    .unwrap();
    assert!(matches!(result, RecoveryStatus::Stopped));
    let expires:i64=sqlx::query_scalar("select expires_unix_ms from orchestration_leases where application_id=$1 and owner='outgoing'")
        .bind(&db.namespace().application_id).fetch_one(db.pool()).await.unwrap();
    assert_eq!(expires, 0);
    assert!(!cancel.is_cancelled());
    let mut next = PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        with_executor(&db, node.clone()),
        policy("new"),
    )
    .unwrap();
    let page = next.recover_page(&CancellationHandle::new()).await.unwrap();
    assert_eq!(page.len(), 1);
    assert!(matches!(
        page[0].status,
        RecoveryStatus::Runtime(RuntimeError::Unknown { .. })
    ));
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn missing_receipt_never_redispatches_or_starves_next_page() {
    let Some(db) = store().await else { return };
    let executor = Arc::new(Interrupted::default());
    let deployed = with_executor(&db, executor.clone());
    let writer = PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        deployed.clone(),
        policy("writer"),
    )
    .unwrap();
    for id in ["a", "b"] {
        let stop = CancellationHandle::new();
        let cancel = CancellationHandle::new();
        let started = writer.start(
            id,
            OrchestrationValue::text("request"),
            BudgetSnapshot::new(10, 30000),
            context(),
            &cancel,
            &stop,
        );
        let shutdown = async {
            executor.entered.notified().await;
            stop.cancel();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(started, shutdown)
        })
        .await
        .unwrap();
        assert!(matches!(result, RecoveryStatus::Stopped));
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let stop = CancellationHandle::new();
    let mut wrong = PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-b",
        deployed.clone(),
        policy("wrong"),
    )
    .unwrap();
    assert!(wrong.recover_page(&stop).await.unwrap().is_empty());
    let mut reader =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", deployed, policy("reader"))
            .unwrap();
    let a = instance(&db, "a");
    let before = a.load("a").await.unwrap().unwrap();
    for _ in 0..2 {
        let first = reader.recover_page(&stop).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].run_id, "a");
        assert!(
            matches!(
                first[0].status,
                RecoveryStatus::Runtime(RuntimeError::Unknown { .. })
            ),
            "{first:?}"
        );
        assert_eq!(a.load("a").await.unwrap().unwrap(), before);
        let second = reader.recover_page(&stop).await.unwrap();
        if second.is_empty() {
            break;
        }
        assert_eq!(second[0].run_id, "b");
        assert!(
            matches!(second[0].status, RecoveryStatus::Completed(_)),
            "{second:?}"
        );
        assert!(reader.recover_page(&stop).await.unwrap().is_empty());
    }
    assert_eq!(
        instance(&db, "b").load("b").await.unwrap().unwrap().output,
        Some(OrchestrationValue::text("verified"))
    );
    assert_eq!(executor.calls.load(Ordering::SeqCst), 2);
}

#[path = "control.rs"]
mod control;
