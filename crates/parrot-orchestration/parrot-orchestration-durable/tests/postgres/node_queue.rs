use super::*;
use parrot_orchestration_core::{EventKind, OrchestrationEvent};
use parrot_orchestration_runtime::{OutboxProjection, OutboxRecord};

struct ReceiptNode {
    pool: sqlx::PgPool,
    exit: bool,
    receipts: bool,
    measured: bool,
}
#[async_trait::async_trait]
impl NodeExecutor for ReceiptNode {
    fn interrupted_operation_id(&self, node: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some(format!("payment-{}", node.id))
    }

    fn reservation(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
    ) -> parrot_orchestration_runtime::ResourceCost {
        parrot_orchestration_runtime::ResourceCost {
            cost_micros: 4,
            ..Default::default()
        }
    }
    fn usage(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
        _: &OrchestrationValue,
        _: parrot_orchestration_runtime::ResourceCost,
    ) -> parrot_orchestration_runtime::ResourceCost {
        parrot_orchestration_runtime::ResourceCost {
            cost_micros: 1,
            ..Default::default()
        }
    }
    async fn execute(&self, n: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        sqlx::query("insert into dispatch_test_effects(app,node) values ($1,$2)")
            .bind(&ctx.application_id)
            .bind(&n.id)
            .execute(&self.pool)
            .await
            .unwrap();
        if self.exit {
            std::process::exit(81)
        }
        if std::env::var("PARROT_EXIT_NODE").as_deref() == Ok("83")
            && n.id == "step-b"
            && ctx.attempt == 1
        {
            return Err(NodeError::Failed("transient".into()));
        }
        ReplaceNode.execute(n, ctx).await
    }
    async fn recover_attempt(
        &self,
        n: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        if !self.receipts {
            return Ok(None);
        }
        if self.measured {
            return Ok(operation_receipts::queued_ledger(self.pool.clone(), ctx)
                .await
                .recover_attempt(n, ctx, &format!("payment-{}", n.id))
                .await
                .unwrap());
        }
        let present: bool = sqlx::query_scalar(
            "select exists(select from dispatch_test_effects where app=$1 and node=$2)",
        )
        .bind(&ctx.application_id)
        .bind(&n.id)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        assert!(
            present,
            "an undispatched step was treated as already dispatched"
        );
        Ok(Some(ReplaceNode.execute(n, ctx.clone()).await.unwrap()))
    }
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<parrot_orchestration_runtime::ResolutionProof, RuntimeError> {
        use parrot_orchestration_runtime::ResolutionProof;
        assert_eq!(operation, format!("payment-{}", node.id));
        if !self.measured {
            return Ok(ResolutionProof::External);
        }
        Ok(operation_receipts::queued_ledger(self.pool.clone(), ctx)
            .await
            .proof(node, ctx, operation)
            .await
            .unwrap())
    }
}

struct ExitOnCommit;
impl OutboxProjection for ExitOnCommit {
    fn project(
        &self,
        _: &str,
        event: &OrchestrationEvent,
    ) -> Result<Vec<OutboxRecord>, RuntimeError> {
        if event.kind == EventKind::NodeCompleted {
            std::process::exit(std::env::var("PARROT_EXIT_NODE").unwrap().parse().unwrap())
        }
        Ok(vec![])
    }
}

#[tokio::test]
async fn node_queue_process_recovery() {
    process_recovery(false, false).await
}

#[tokio::test]
async fn bounded_process_recovery() {
    process_recovery(true, false).await
}

pub(super) async fn process_recovery(bounded: bool, pull: bool) {
    const CHILD: &str = "PARROT_DISPATCH_QUEUE_CRASH";
    let tenant = "tenant-a";
    if let Ok(app) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let db = PostgresAtomicDurableStore::new(
            pool.clone(),
            DurableNamespace::new(app, "runtime", tenant, "run-1"),
        );
        if std::env::var("PARROT_TEST_HANDOFF_ROLE").as_deref() == Ok("owner") {
            db.migrate().await.unwrap();
            initialize(&db, tenant).await;
        }
        let executor = Arc::new(ReceiptNode {
            pool,
            exit: std::env::var("PARROT_EXIT_NODE").unwrap() == "81",
            receipts: false,
            measured: false,
        });
        let owner = class_owner_projected(&db, tenant, executor, 1, Some(Arc::new(ExitOnCommit)))
            .await
            .unwrap();
        panic!(
            "unexpected result {:?}",
            start(owner, tenant, "run-1", 1).await
        );
    }
    for exit in [81, 82, 83, 84, 85] {
        if pull && exit != 81 {
            continue;
        }
        let Some(db) = store().await else { return };
        let app = &db.namespace().application_id;
        initialize(&db, tenant).await;
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "production::node_queue::node_queue_process_recovery",
                "--nocapture",
            ])
            .env(CHILD, app)
            .env("PARROT_EXIT_NODE", exit.to_string())
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(exit),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        recover_crash(db, exit, bounded, pull).await;
    }
}

#[tokio::test]
#[ignore = "requires the isolated PostgreSQL queue promotion controller"]
async fn queue_handoff() {
    let app = std::env::var("PARROT_TEST_HANDOFF_APP").unwrap();
    assert!(app.starts_with("parrot-handoff-"));
    let exit: i32 = std::env::var("PARROT_EXIT_NODE").unwrap().parse().unwrap();
    assert!(matches!(exit, 81 | 82));
    let role = std::env::var("PARROT_TEST_HANDOFF_ROLE").unwrap();
    if role == "owner" {
        assert_eq!(std::env::var("PARROT_DISPATCH_QUEUE_CRASH").unwrap(), app);
        process_recovery(true, false).await;
        panic!("owner did not exit at the requested boundary");
    }
    let pool = PgPoolOptions::new()
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let db = PostgresAtomicDurableStore::new(
        pool,
        DurableNamespace::new(app, "runtime", "tenant-a", "run-1"),
    );
    if role == "takeover" {
        let initial = db.load("run-1").await.unwrap().unwrap();
        println!("QUEUE_INITIAL {}", serde_json::to_string(&initial).unwrap());
        let admission = initial.admission.as_ref().unwrap();
        assert_eq!(admission.budget.consumed_cost_micros, 8);
        assert!(admission
            .dispatch_queue
            .values()
            .all(|t| t.reserved.cost_micros == 4));
        recover_crash(db, exit, true, false).await;
        println!("QUEUE_RECOVERED {exit}");
        return;
    }
    assert_eq!(role, "stale");
    let mut input = String::new();
    std::io::stdin().read_line(&mut input).unwrap();
    let old: RunCheckpoint = serde_json::from_str(&input).unwrap();
    let cp = db.load("run-1").await.unwrap().unwrap();
    assert!(cp.completed && cp.checkpoint_version > old.checkpoint_version);
    assert!(cp.fencing_token > old.fencing_token);
    assert_eq!(
        cp.admission.as_ref().unwrap().budget.consumed_cost_micros,
        2
    );
    assert_eq!(cp.steps, 2);
    let mut stale = old;
    stale.checkpoint_version = cp.checkpoint_version;
    assert!(matches!(
        db.compare_and_set_fenced("run-1", cp.checkpoint_version, stale.fencing_token, stale)
            .await,
        Err(DurableError::Fenced)
    ));
    assert_eq!(db.load("run-1").await.unwrap().as_ref(), Some(&cp));
    let events = db.read("run-1").await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::RunCompleted)
            .count(),
        1
    );
    for node in ["step", "step-b"] {
        assert_eq!(events.iter().filter(|e| e.kind == EventKind::NodeCompleted && e.node_id.as_deref() == Some(node)).count(), 1);
    }
    let usage = db.production_usage("tenant-a").await.unwrap();
    assert_eq!(
        (usage.global_slots, usage.tenant_slots, usage.owner_runs),
        (0, 0, 0)
    );
    println!("QUEUE_FENCED {exit}");
}

async fn initialize(db: &PostgresAtomicDurableStore, tenant: &str) {
    let mut tx = db.pool().begin().await.unwrap();
    sqlx::query(
        "select pg_advisory_xact_lock(hashtext('parrot-test'),hashtext('dispatch_test_effects'))",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "create table if not exists dispatch_test_effects(app text not null,node text not null)",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    authorize(db, tenant).await;
}

async fn recover_crash(db: PostgresAtomicDurableStore, exit: i32, bounded: bool, pull: bool) {
    let tenant = "tenant-a";
    let app = &db.namespace().application_id;
    let cp = db.load("run-1").await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::InFlight { .. }));
    let tickets = &cp.admission.as_ref().unwrap().dispatch_queue;
    assert_eq!(tickets.len(), 2);
    for (i, a) in cp.active_nodes.iter().enumerate() {
        assert_eq!(tickets[&a.context.step_id].position, i as u32);
    }
    let (queued,done):(i64,i64)=sqlx::query_as("select count(*) filter (where claimed_by is null),
            count(*) filter(where result is not null) from orchestration_node_attempts where application_id=$1")
            .bind(app).fetch_one(db.pool()).await.unwrap();
    assert_eq!(
        (queued, done),
        match exit {
            81 => (1, 0),
            82 | 84 | 85 => (0, 2),
            _ => (0, 3),
        }
    );
    let stop = CancellationHandle::new();
    timeout(Duration::from_secs(4), async {
        while db.production_usage(tenant).await.unwrap().global_slots != 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let mut unknown = (*class_owner(
        &db,
        tenant,
        Arc::new(ReceiptNode {
            pool: db.pool().clone(),
            exit: false,
            receipts: false,
            measured: false,
        }),
        1,
    )
    .await
    .unwrap())
    .clone();
    if bounded {
        unknown = unknown.with_recovery_window(1).unwrap();
    }
    if exit >= 84 {
        let sql = if exit == 84 {
            "delete from orchestration_node_attempts where application_id=$1 and step_id='run-1:step:2'"
        } else {
            "update orchestration_node_attempts set result='{}' where application_id=$1 and step_id='run-1:step:2'"
        };
        assert_eq!(
            sqlx::query(sql)
                .bind(app)
                .execute(db.pool())
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }
    let mut report = unknown.recover_page(&stop).await.unwrap().pop().unwrap();
    if exit >= 84 {
        assert!(
            matches!(
                &report.status,
                RecoveryStatus::Runtime(RuntimeError::Unknown { node, operation_id, .. })
                    if node == "step-b" && operation_id == "payment-step-b"
            ),
            "{:?}",
            report.status
        );
        assert_eq!(db.load("run-1").await.unwrap().unwrap(), cp);
        let count: i64 =
            sqlx::query_scalar("select count(*) from dispatch_test_effects where app=$1")
                .bind(app)
                .fetch_one(db.pool())
                .await
                .unwrap();
        assert_eq!(count, 2);
        return;
    }
    if exit == 81 {
        assert!(
            matches!(
                &report.status,
                RecoveryStatus::Runtime(RuntimeError::Unknown { node, operation_id, .. })
                    if node == "step" && operation_id == "payment-step"
            ),
            "{:?}",
            report.status
        );
        assert_eq!(db.load("run-1").await.unwrap().unwrap(), cp);
        let mut next = (*class_owner(
            &db,
            tenant,
            Arc::new(ReceiptNode {
                pool: db.pool().clone(),
                exit: false,
                receipts: true,
                measured: bounded,
            }),
            1,
        )
        .await
        .unwrap())
        .clone();
        if bounded {
            next = next.with_recovery_window(1).unwrap();
        }
        if pull {
            #[cfg(feature = "receipt-http-core")]
            {
                report = operation_receipts::lookup::pull_after_crash(&db, next, &stop).await;
            }
            #[cfg(not(feature = "receipt-http-core"))]
            unreachable!();
        } else {
            if bounded {
                operation_receipts::submit_after_crash(&db).await;
            }
            report = next.recover_page(&stop).await.unwrap().pop().unwrap();
        }
    }
    assert!(
        matches!(&report.status,RecoveryStatus::Completed(r) if r.steps==2),
        "{:?}",
        report.status
    );
    let writes: Vec<(String, i64)> = sqlx::query_as(
        "select node,count(*) from dispatch_test_effects where app=$1 group by node order by node",
    )
    .bind(app)
    .fetch_all(db.pool())
    .await
    .unwrap();
    assert_eq!(
        writes,
        vec![
            ("step".into(), 1),
            ("step-b".into(), if exit == 83 { 2 } else { 1 })
        ]
    );
    let final_cp = db.load("run-1").await.unwrap().unwrap();
    assert!(final_cp.completed);
    assert_eq!(
        final_cp.admission.unwrap().budget.consumed_cost_micros,
        match exit {
            81 if bounded => 2,
            81 => 5,
            82 => 2,
            _ => 6,
        },
        "exit {exit}"
    );
    let rows: i64 = sqlx::query_scalar(
        "select count(*) from orchestration_node_attempts where application_id=$1",
    )
    .bind(app)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(rows, 0);
}
