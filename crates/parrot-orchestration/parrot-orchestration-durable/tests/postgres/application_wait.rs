use super::*;
use parrot_orchestration_core::WaitHandle;
use parrot_orchestration_durable::postgres::ApplicationWaitPolicy;
use parrot_orchestration_runtime::{CommandEnvelope, ResolutionProof, RunCommand};
use std::sync::atomic::AtomicBool;

#[derive(Default)]
struct Inventory {
    calls: AtomicUsize,
    ready: AtomicBool,
    unknown: bool,
}

#[async_trait::async_trait]
impl NodeExecutor for Inventory {
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(if self.unknown {
            NodeOutcome::Unknown {
                operation_id: "stock".into(),
                reason: "lost reply".into(),
            }
        } else {
            NodeOutcome::Waiting(WaitHandle {
                key: "stock".into(),
                reason: "inventory".into(),
            })
        })
    }

    async fn resolution_proof(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
        id: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        assert_eq!(id, "stock");
        Ok(if self.ready.load(Ordering::SeqCst) {
            ResolutionProof::Ready(OrchestrationValue::text("in stock"))
        } else {
            ResolutionProof::Pending
        })
    }
}

fn supervisor(
    db: &PostgresAtomicDurableStore,
    node: Arc<Inventory>,
    owner: &str,
) -> PostgresRunSupervisor {
    PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        with_executor(db, node),
        policy(owner),
    )
    .unwrap()
}
async fn begin(db: &PostgresAtomicDurableStore, node: Arc<Inventory>) -> RunCheckpoint {
    begin_with(db, supervisor(db, node, "origin")).await
}

async fn wake_count(db: &PostgresAtomicDurableStore) -> i64 {
    sqlx::query_scalar(
        "select count(*) from orchestration_application_wakes where application_id=$1",
    )
    .bind(&db.namespace().application_id)
    .fetch_one(db.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn resolution_intent_survives_reconnect_and_missing_idempotency_result() {
    use parrot_orchestration_runtime::{DurableRuntime, StepResolution};
    let Some(original) = store().await else {
        return;
    };
    let db = Arc::new(original);
    let mut graph = runtime(&db).flow().clone();
    let mut second = graph.nodes[0].clone();
    second.id = "step-b".into();
    graph.nodes.push(second);
    let inventory = Arc::new(Inventory::default());
    let rt = InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        graph,
        NodeRegistry::default().with_executor("work", inventory.clone()),
    )
    .unwrap();
    let result = rt
        .run_with_cancel_and_budget_context_and_checkpoint(
            "run-1",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            true,
            BudgetSnapshot {
                max_concurrency: 2,
                ..BudgetSnapshot::new(10, 30000)
            },
            context(),
            db.clone(),
        )
        .await;
    assert!(
        matches!(result, Err(RuntimeError::Waiting { .. })),
        "{result:?}"
    );
    let cp = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), 2);
    let target = |i: usize| StepResolution {
        step_id: cp.active_nodes[i].context.step_id.clone(),
        operation_id: "stock".into(),
        output: OrchestrationValue::text("in stock"),
    };
    let live = DurableRuntime::new(rt.clone(), db.clone(), db.clone())
        .with_tenant("tenant-a")
        .unwrap();
    inventory.ready.store(true, Ordering::SeqCst);
    let partial = live.resolve_step("right", "run-1", target(1)).await;
    assert!(
        matches!(partial, Err(RuntimeError::Waiting { .. })),
        "{partial:?}"
    );
    let saved = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(saved.state.updated_by.as_deref(), Some("step-b"));
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let remote = Arc::new(PostgresAtomicDurableStore::new(
        pool,
        db.namespace().clone(),
    ));
    let next = DurableRuntime::new(rt, remote.clone(), remote.clone())
        .with_tenant("tenant-a")
        .unwrap();
    let removed = sqlx::query("delete from orchestration_idempotency where application_id=$1 and runtime_id=$2 and tenant_id=$3 and idem_key='right' and result is not null")
        .bind(&db.namespace().application_id).bind("runtime").bind("tenant-a").execute(remote.pool()).await.unwrap();
    assert_eq!(removed.rows_affected(), 1);
    assert!(matches!(
        next.resolve_step("right", "run-1", target(0)).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert!(matches!(
        next.resolve_step("right", "run-1", target(1)).await,
        Err(RuntimeError::Waiting { .. })
    ));
    assert!(db.get("right").await.unwrap().is_some());
    assert_eq!(db.load("run-1").await.unwrap(), Some(saved));
    let done = next.resolve_step("left", "run-1", target(0)).await.unwrap();
    let before = remote.load("run-1").await.unwrap().unwrap();
    assert!(before.completed);
    assert_eq!(
        live.resolve_step("right", "run-1", target(1))
            .await
            .unwrap(),
        done
    );
    assert!(matches!(
        live.resolve_step("right", "run-2", target(1)).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert_eq!(db.load("run-1").await.unwrap(), Some(before));
    assert_eq!(db.read("run-1").await.unwrap(), done.events);
    assert_eq!(inventory.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn shared_wait_key_survives_takeover_and_step_resolution() {
    let Some(db) = store().await else { return };
    let mut graph = runtime(&db).flow().clone();
    let mut second = graph.nodes[0].clone();
    second.kind = "second".into();
    second.id = "step-b".into();
    graph.nodes.push(second);
    let first = Arc::new(Inventory::default());
    let last = Arc::new(Inventory::default());
    let build = |pool, owner| {
        let rt = InlineRuntime::new(
            &db.namespace().application_id,
            "runtime",
            graph.clone(),
            NodeRegistry::default()
                .with_executor("work", first.clone())
                .with_executor("second", last.clone()),
        )
        .unwrap();
        PostgresRunSupervisor::new(
            pool,
            "tenant-a",
            rt,
            SupervisorPolicy {
                parallel: true,
                ..policy(owner)
            },
        )
        .unwrap()
        .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
        .unwrap()
        .with_application_wait("second", "1", ApplicationWaitPolicy::Receipt)
        .unwrap()
    };
    let stop = CancellationHandle::new();
    let result = build(db.pool().clone(), "origin")
        .start(
            "run-1",
            OrchestrationValue::Null,
            BudgetSnapshot {
                max_concurrency: 2,
                ..BudgetSnapshot::new(10, 30000)
            },
            context(),
            &stop,
            &stop,
        )
        .await;
    assert!(
        matches!(
            result,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{result:?}"
    );
    let initial = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(initial.active_nodes.len(), 2);
    assert_eq!(wake_count(&db).await, 2);
    let independent = PgPoolOptions::new()
        .max_connections(6)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let mut reader = build(independent, "receiver");
    let rev = initial.checkpoint_version;
    let ctx = &initial.active_nodes[1].context;
    assert_eq!(ctx.node_id, "step-b");
    last.ready.store(true, Ordering::SeqCst);
    let denied = reader
        .resolve(
            "run-1",
            rev,
            "stock".into(),
            OrchestrationValue::text("in stock"),
            &stop,
        )
        .await;
    assert!(
        matches!(
            denied,
            RecoveryStatus::Runtime(RuntimeError::InvalidInput(_))
        ),
        "{denied:?}"
    );
    assert_eq!(db.load("run-1").await.unwrap(), Some(initial.clone()));
    reader
        .notify_application_wait("run-1", rev, &ctx.step_id, ctx.attempt, "stock")
        .await
        .unwrap();
    let reports = reader.recover_page(&stop).await.unwrap();
    assert_eq!(reports.len(), 1);
    let partial = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(
        partial.state.updated_by.as_deref(),
        Some("step-b"),
        "{reports:?}"
    );
    assert_eq!(partial.active_nodes.len(), 1);
    assert_eq!(partial.active_nodes[0].node.id, "step");
    assert_eq!(wake_count(&db).await, 1);
    first.ready.store(true, Ordering::SeqCst);
    let resolution = parrot_orchestration_runtime::StepResolution {
        step_id: partial.active_nodes[0].context.step_id.clone(),
        operation_id: "stock".into(),
        output: OrchestrationValue::text("in stock"),
    };
    let stale = reader
        .resolve_step("run-1", rev, resolution.clone(), &stop)
        .await;
    assert!(!matches!(stale, RecoveryStatus::Completed(_)));
    assert_eq!(db.load("run-1").await.unwrap(), Some(partial.clone()));
    let result = reader
        .resolve_step("run-1", partial.checkpoint_version, resolution, &stop)
        .await;
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    assert_eq!(wake_count(&db).await, 0);
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(last.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn migration_pins_legacy_wait_and_preserves_existing_notification() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory::default());
    let cp = begin(&db, node.clone()).await;
    let rev = cp.checkpoint_version;
    let mut reader = supervisor(&db, node.clone(), "new")
        .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
        .unwrap();
    let wrong = supervisor(&db, node.clone(), "wrong")
        .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
        .unwrap();
    assert!(reader
        .bind_application_waits("run-1", rev + 1)
        .await
        .is_err());
    assert!(reader.bind_application_waits("other", rev).await.is_err());
    let set_lease = async |offset: i64| {
        sqlx::query("update orchestration_leases set expires_unix_ms=floor(extract(epoch from clock_timestamp())*1000)::bigint+$2
          where application_id=$1")
            .bind(&db.namespace().application_id).bind(offset).execute(db.pool()).await.unwrap();
    };
    set_lease(30000).await;
    assert!(reader.bind_application_waits("run-1", rev).await.is_err());
    assert_eq!(wake_count(&db).await, 0);
    set_lease(-1).await;
    assert_eq!(
        reader.bind_application_waits("run-1", rev).await.unwrap(),
        1
    );
    assert!(wrong.bind_application_waits("run-1", rev).await.is_err());
    assert!(wrong
        .submit_application_control(rev, &cancel())
        .await
        .is_err());
    let stop = CancellationHandle::new();
    node.ready.store(true, Ordering::SeqCst);
    assert!(reader.recover_page(&stop).await.unwrap().is_empty());
    assert_eq!(db.load("run-1").await.unwrap(), Some(cp.clone()));
    let ctx = &cp.active_nodes[0].context;
    reader
        .notify_application_wait("run-1", rev, &ctx.step_id, ctx.attempt, "stock")
        .await
        .unwrap();
    assert_eq!(
        reader.bind_application_waits("run-1", rev).await.unwrap(),
        1
    );
    let reports = reader.recover_page(&stop).await.unwrap();
    assert!(matches!(&reports[..],[r] if matches!(r.status,RecoveryStatus::Completed(_))));
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
    assert_eq!(wake_count(&db).await, 0);
    assert!(reader.bind_application_waits("run-1", rev).await.is_err());
}

#[tokio::test]
async fn parallel_migration_requires_all_deployed_routes_in_one_transaction() {
    let Some(db) = store().await else { return };
    let mut graph = runtime(&db).flow().clone();
    let mut second = graph.nodes[0].clone();
    second.kind = "other".into();
    second.id = "step-b".into();
    graph.nodes.push(second);
    struct Waiting;
    #[async_trait::async_trait]
    impl NodeExecutor for Waiting {
        async fn execute(&self, node: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            Ok(NodeOutcome::Waiting(WaitHandle {
                key: node.id.clone(),
                reason: "awaiting proof".into(),
            }))
        }
    }
    let rt = InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        graph,
        NodeRegistry::default()
            .with_executor("work", Arc::new(Waiting))
            .with_executor("other", Arc::new(Waiting)),
    )
    .unwrap();
    let owner = PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        rt,
        SupervisorPolicy {
            parallel: true,
            ..policy("batch")
        },
    )
    .unwrap();
    let stop = CancellationHandle::new();
    let result = owner
        .start(
            "run-1",
            OrchestrationValue::Null,
            BudgetSnapshot {
                max_concurrency: 2,
                ..BudgetSnapshot::new(10, 30000)
            },
            context(),
            &stop,
            &stop,
        )
        .await;
    assert!(
        matches!(
            result,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{result:?}"
    );
    let cp = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), 2);
    let rev = cp.checkpoint_version;
    let partial = owner
        .with_application_wait(
            &cp.active_nodes[0].node.kind,
            "1",
            ApplicationWaitPolicy::Receipt,
        )
        .unwrap();
    assert!(partial.bind_application_waits("run-1", rev).await.is_err());
    assert_eq!(wake_count(&db).await, 0);
    let complete = partial
        .with_application_wait(
            &cp.active_nodes[1].node.kind,
            "1",
            ApplicationWaitPolicy::Passive,
        )
        .unwrap();
    let (a, b) = tokio::join!(
        complete.bind_application_waits("run-1", rev),
        complete.bind_application_waits("run-1", rev)
    );
    assert_eq!((a.unwrap(), b.unwrap()), (2, 2));
    assert_eq!(wake_count(&db).await, 2);
    assert_eq!(db.load("run-1").await.unwrap(), Some(cp));
}

async fn begin_with(
    db: &PostgresAtomicDurableStore,
    origin: PostgresRunSupervisor,
) -> RunCheckpoint {
    let stop = CancellationHandle::new();
    let status = origin
        .start(
            "run-1",
            OrchestrationValue::Null,
            BudgetSnapshot::new(10, 30000),
            context(),
            &stop,
            &stop,
        )
        .await;
    assert!(
        matches!(
            status,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. } | RuntimeError::Unknown { .. })
        ),
        "{status:?}"
    );
    db.load("run-1").await.unwrap().unwrap()
}
fn cancel() -> CommandEnvelope {
    CommandEnvelope {
        command_id: "cancel-inventory".into(),
        tenant_id: "tenant-a".into(),
        actor_id: "service".into(),
        trace: Default::default(),
        deadline_unix_ms: None,
        command: RunCommand::Cancel {
            run_id: "run-1".into(),
            reason: "cancel".into(),
        },
    }
}

#[tokio::test]
#[cfg(not(feature = "workflow"))]
async fn standalone_rejects_reserved_nodes_before_supervisor_admission() {
    let Some(db) = store().await else { return };
    let mut graph = runtime(&db).flow().clone();
    graph.nodes[0].kind = "workflow.timer".into();
    let mixed = InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        graph,
        NodeRegistry::default().with_executor("workflow.timer", Arc::new(ReplaceNode)),
    )
    .unwrap();
    assert!(matches!(
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", mixed, policy("standalone")),
        Err(DurableError::Conflict)
    ));
    assert!(db.load("run-1").await.unwrap().is_none());
}

#[tokio::test]
async fn same_key_workflow_receipts_do_not_wake_an_independent_application() {
    for (kind, unknown, mixed) in [
        ("approval", false, false),
        ("subflow", false, false),
        ("subflow", true, false),
        #[cfg(feature = "workflow")]
        ("approval", false, true),
        #[cfg(feature = "workflow")]
        ("subflow", false, true),
        #[cfg(feature = "workflow")]
        ("subflow", true, true),
    ] {
        let Some(db) = store().await else { return };
        let node = Arc::new(Inventory {
            unknown,
            ..Default::default()
        });
        let owner = if mixed {
            // Keep Workflow selectors in the query alongside the custom wait.
            let mut graph = runtime(&db).flow().clone();
            let mut other = graph.nodes[0].clone();
            other.id = "other".into();
            other.kind = if kind == "approval" {
                "workflow.human_task"
            } else {
                "workflow.subflow"
            }
            .into();
            let registry = NodeRegistry::default()
                .with_executor("work", node.clone())
                .with_executor(&other.kind, Arc::new(ReplaceNode));
            graph.nodes.push(other);
            let rt = InlineRuntime::new(&db.namespace().application_id, "runtime", graph, registry)
                .unwrap();
            PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", rt, policy("mixed")).unwrap()
        } else {
            supervisor(&db, node.clone(), "inventory")
        };
        let mut active = owner
            .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
            .unwrap();
        let cp = begin_with(&db, active.clone()).await;
        node.ready.store(true, Ordering::SeqCst);
        let ns = db.namespace();
        sqlx::query(
            "insert into orchestration_workflow_receipts
            (application_id,runtime_id,tenant_id,run_id,kind,object_id,operation_id,body,resumable)
            values($1,$2,$3,$4,$5,'stock','other',bytea 'unused',true)",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&ns.run_id)
        .bind(kind)
        .execute(db.pool())
        .await
        .unwrap();
        let stop = CancellationHandle::new();
        let reports = active.recover_page(&stop).await.unwrap();
        assert!(reports.is_empty(), "{kind} {unknown}: {reports:?}");
        assert_eq!(db.load("run-1").await.unwrap(), Some(cp.clone()));
        let ctx = &cp
            .active_nodes
            .iter()
            .find(|a| a.node.kind == "work")
            .unwrap()
            .context;
        active
            .notify_application_wait(
                "run-1",
                cp.checkpoint_version,
                &ctx.step_id,
                ctx.attempt,
                "stock",
            )
            .await
            .unwrap();
        let reports = active.recover_page(&stop).await.unwrap();
        assert!(matches!(&reports[..],[r] if matches!(r.status,RecoveryStatus::Completed(_))));
        assert_eq!(node.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn application_wait_rechecks_proof_and_rejects_stale_notifications() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory::default());
    let cp = begin(&db, node.clone()).await;
    let step = &cp.active_nodes[0].context.step_id;
    let attempt = cp.active_nodes[0].context.attempt;
    let revision = cp.checkpoint_version;
    let stop = CancellationHandle::new();
    let mut plain = supervisor(&db, node.clone(), "other");
    for (kind, version) in [("work", "2"), ("unknown", "1"), ("workflow.timer", "1")] {
        assert!(plain
            .clone()
            .with_application_wait(kind, version, ApplicationWaitPolicy::Receipt)
            .is_err());
    }
    assert!(plain
        .notify_application_wait("run-1", revision, step, attempt, "stock")
        .await
        .is_err());
    let mut active = plain
        .clone()
        .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
        .unwrap();
    assert!(active
        .clone()
        .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
        .is_err());
    assert!(active
        .submit_application_control(revision, &cancel())
        .await
        .is_err());
    for (id, v, s, a, op) in [
        ("run-1", revision + 1, step.as_str(), attempt, "stock"),
        ("run-1", revision, "wrong", attempt, "stock"),
        ("run-1", revision, step, attempt + 1, "stock"),
        ("run-1", revision, step, attempt, "other"),
        ("run-2", revision, step, attempt, "stock"),
    ] {
        assert!(active
            .notify_application_wait(id, v, s, a, op)
            .await
            .is_err());
    }
    let foreign = PostgresRunSupervisor::new(
        db.pool().clone(),
        "other",
        with_executor(&db, node.clone()),
        policy("other"),
    )
    .unwrap()
    .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
    .unwrap();
    assert!(foreign
        .notify_application_wait("run-1", revision, step, attempt, "stock")
        .await
        .is_err());
    assert!(active.recover_page(&stop).await.unwrap().is_empty());
    for _ in 0..2 {
        active
            .notify_application_wait("run-1", revision, step, attempt, "stock")
            .await
            .unwrap();
    }
    assert!(plain.recover_page(&stop).await.unwrap().is_empty());
    let reports = active.recover_page(&stop).await.unwrap();
    assert_eq!(reports.len(), 1);
    assert!(matches!(reports[0].status, RecoveryStatus::Superseded));
    assert_eq!(db.load("run-1").await.unwrap(), Some(cp.clone()));
    assert_eq!(wake_count(&db).await, 1);
    node.ready.store(true, Ordering::SeqCst);
    let restored = |owner| {
        supervisor(&db, node.clone(), owner)
            .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
            .unwrap()
    };
    let (mut left, mut right) = (restored("a"), restored("b"));
    let (a, b) = tokio::join!(left.recover_page(&stop), right.recover_page(&stop));
    let reports: Vec<_> = a.unwrap().into_iter().chain(b.unwrap()).collect();
    assert_eq!(
        reports
            .iter()
            .filter(|r| matches!(r.status, RecoveryStatus::Completed(_)))
            .count(),
        1,
        "{reports:?}"
    );
    assert_eq!(
        db.load("run-1").await.unwrap().unwrap().output,
        Some(OrchestrationValue::text("in stock"))
    );
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
    assert_eq!(wake_count(&db).await, 0);
    assert!(left
        .notify_application_wait("run-1", revision, step, attempt, "stock")
        .await
        .is_err());
}

#[tokio::test]
async fn cancellation_rejects_reconfigured_node_before_writing_anything() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory::default());
    let cp = begin(&db, node.clone()).await;
    let mut flow = runtime(&db).flow().clone();
    flow.nodes[0].config = OrchestrationValue::text("other stock contract");
    let changed = InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", node.clone()),
    )
    .unwrap();
    let wrong = PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", changed, policy("wrong"))
        .unwrap()
        .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
        .unwrap();
    let result = wrong
        .submit_application_control(cp.checkpoint_version, &cancel())
        .await;
    assert!(matches!(result, Err(DurableError::Conflict)), "{result:?}");
    assert_eq!(wake_count(&db).await, 0);
    let commands: i64 = sqlx::query_scalar(
        "select count(*) from orchestration_run_commands where application_id=$1",
    )
    .bind(&db.namespace().application_id)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(commands, 0);
    assert_eq!(db.load("run-1").await.unwrap(), Some(cp.clone()));
    supervisor(&db, node, "right")
        .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
        .unwrap()
        .submit_application_control(cp.checkpoint_version, &cancel())
        .await
        .unwrap();
}

#[tokio::test]
async fn cancellation_is_private_to_application_and_reads_old_receipts() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory::default());
    let make = |owner| {
        supervisor(&db, node.clone(), owner)
            .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
            .unwrap()
    };
    let cp = begin_with(&db, make("first")).await;
    let rev = cp.checkpoint_version;
    for _ in 0..2 {
        make("controller")
            .submit_application_control(rev, &cancel())
            .await
            .unwrap();
    }
    let app = &db.namespace().application_id;
    let rows: i64 = sqlx::query_scalar(
        "select count(*) from orchestration_workflow_receipts where application_id=$1",
    )
    .bind(app)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(rows, 0);
    // Recreate the on-disk representation from a pre-split deployment.
    let moved = sqlx::query("with old as (
        delete from orchestration_application_cancellations where application_id=$1 returning *)
        insert into orchestration_workflow_receipts
        (application_id,runtime_id,tenant_id,run_id,kind,object_id,operation_id,body,resumable)
        select application_id,runtime_id,tenant_id,run_id,'wait_cancel',step_id,proof,convert_to(command_id,'UTF8'),true from old")
        .bind(app).execute(db.pool()).await.unwrap().rows_affected();
    assert_eq!(moved, 1);
    let reports = make("restored")
        .recover_page(&CancellationHandle::new())
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(
        db.load("run-1").await.unwrap().unwrap().status,
        CheckpointStatus::Cancelled,
        "{reports:?}"
    );
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancellation_rejects_stale_attempt_and_conflicting_legacy_proof() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory::default());
    let make = |owner| {
        supervisor(&db, node.clone(), owner)
            .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
            .unwrap()
    };
    let cp = begin_with(&db, make("first")).await;
    make("controller")
        .submit_application_control(cp.checkpoint_version, &cancel())
        .await
        .unwrap();
    let app = &db.namespace().application_id;
    let stop = CancellationHandle::new();
    for (damage, repair) in [
        ("update orchestration_application_cancellations set attempt=attempt+1 where application_id=$1",
         "update orchestration_application_cancellations set attempt=attempt-1 where application_id=$1"),
        ("insert into orchestration_workflow_receipts
          (application_id,runtime_id,tenant_id,run_id,kind,object_id,operation_id,body,resumable)
          select application_id,runtime_id,tenant_id,run_id,'wait_cancel',step_id,'wrong',convert_to(command_id,'UTF8'),true
          from orchestration_application_cancellations where application_id=$1",
         "delete from orchestration_workflow_receipts where application_id=$1 and kind='wait_cancel'"),
    ] {
        assert_eq!(sqlx::query(damage).bind(app).execute(db.pool()).await.unwrap().rows_affected(), 1);
        let reports = make("stale").recover_page(&stop).await.unwrap();
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(!matches!(reports[0].status, RecoveryStatus::Completed(_)), "{reports:?}");
        assert_eq!(db.load("run-1").await.unwrap().as_ref(), Some(&cp));
        assert_eq!(node.calls.load(Ordering::SeqCst), 1);
        assert_eq!(sqlx::query(repair).bind(app).execute(db.pool()).await.unwrap().rows_affected(), 1);
    }
    let reports = make("restored").recover_page(&stop).await.unwrap();
    assert_eq!(
        db.load("run-1").await.unwrap().unwrap().status,
        CheckpointStatus::Cancelled,
        "{reports:?}"
    );
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn application_wait_cancellation_survives_controller_change() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory::default());
    let cp = begin(&db, node.clone()).await;
    let make = |owner| {
        supervisor(&db, node.clone(), owner)
            .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
            .unwrap()
    };
    make("a")
        .submit_application_control(cp.checkpoint_version, &cancel())
        .await
        .unwrap();
    node.ready.store(true, Ordering::SeqCst);
    let mut wrong = supervisor(&db, node.clone(), "mismatch")
        .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
        .unwrap();
    assert!(wrong
        .recover_page(&CancellationHandle::new())
        .await
        .unwrap()
        .is_empty());
    let ctx = &cp.active_nodes[0].context;
    assert!(wrong
        .notify_application_wait(
            "run-1",
            cp.checkpoint_version,
            &ctx.step_id,
            ctx.attempt,
            "stock"
        )
        .await
        .is_err());
    assert!(matches!(
        wrong
            .resolve(
                "run-1",
                cp.checkpoint_version,
                "stock".into(),
                OrchestrationValue::text("in stock"),
                &CancellationHandle::new()
            )
            .await,
        RecoveryStatus::Storage(DurableError::Conflict)
    ));
    assert_eq!(db.load("run-1").await.unwrap(), Some(cp));
    let reports = make("b")
        .recover_page(&CancellationHandle::new())
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(
        db.load("run-1").await.unwrap().unwrap().status,
        CheckpointStatus::Cancelled,
        "{reports:?}"
    );
    assert_eq!(wake_count(&db).await, 0);
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn application_wait_pins_receipt_before_first_notification() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory::default());
    let mut origin = supervisor(&db, node.clone(), "origin")
        .with_application_wait("work", "1", ApplicationWaitPolicy::Receipt)
        .unwrap();
    let cp = begin_with(&db, origin.clone()).await;
    assert_eq!(wake_count(&db).await, 1);
    let ctx = &cp.active_nodes[0].context;
    let wrong = supervisor(&db, node.clone(), "wrong")
        .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
        .unwrap();
    assert!(wrong
        .submit_application_control(cp.checkpoint_version, &cancel())
        .await
        .is_err());
    let stop = CancellationHandle::new();
    node.ready.store(true, Ordering::SeqCst);
    assert!(origin.recover_page(&stop).await.unwrap().is_empty());
    origin
        .notify_application_wait(
            "run-1",
            cp.checkpoint_version,
            &ctx.step_id,
            ctx.attempt,
            "stock",
        )
        .await
        .unwrap();
    let reports = origin.recover_page(&stop).await.unwrap();
    assert!(
        matches!(reports[0].status, RecoveryStatus::Completed(_)),
        "{reports:?}"
    );
    assert_eq!(wake_count(&db).await, 0);
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn application_wait_unknown_needs_proof_even_when_passive() {
    let Some(db) = store().await else { return };
    let node = Arc::new(Inventory {
        unknown: true,
        ..Default::default()
    });
    let cp = begin(&db, node.clone()).await;
    let mut s = supervisor(&db, node.clone(), "recovery")
        .with_application_wait("work", "1", ApplicationWaitPolicy::Passive)
        .unwrap();
    assert!(s
        .submit_application_control(cp.checkpoint_version, &cancel())
        .await
        .is_err());
    let ctx = &cp.active_nodes[0].context;
    s.notify_application_wait(
        "run-1",
        cp.checkpoint_version,
        &ctx.step_id,
        ctx.attempt,
        "stock",
    )
    .await
    .unwrap();
    node.ready.store(true, Ordering::SeqCst);
    let reports = s.recover_page(&CancellationHandle::new()).await.unwrap();
    assert!(
        matches!(reports[0].status, RecoveryStatus::Completed(_)),
        "{reports:?}"
    );
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}
