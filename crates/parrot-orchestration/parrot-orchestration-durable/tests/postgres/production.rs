use super::*;
#[path = "bounded.rs"]
mod bounded;
#[path = "history.rs"]
mod history;
#[path = "node_queue.rs"]
mod node_queue;
#[path = "operation_receipts.rs"]
mod operation_receipts;
#[path = "start_queue.rs"]
mod start_queue;
#[cfg(feature = "workflow")]
#[path = "subflow_window.rs"]
mod subflow_window;
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilityGrant, CapabilityPolicy, CapabilitySet, ExecutionProfile,
    FlowDefinition, NodeContext, NodeOutcome, NodeRetryPolicy, NodeSpec, SchemaDescriptor,
    SideEffectClass,
};
use parrot_orchestration_durable::postgres::{
    PostgresCapabilityAuthority, PostgresRunSupervisor, ProductionConfig, RecoveryStatus,
    SupervisorPolicy,
};
use parrot_orchestration_runtime::{
    CancellationHandle, DeploymentCatalog, InlineRuntime, NodeContract, NodeError, NodeExecutor,
    NodeRegistry, PolicyScope, ReplaceNode, RunContextOverrides, RuntimeError,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    sync::Notify,
    time::{sleep, timeout, Duration},
};

fn config() -> ProductionConfig {
    serde_json::from_value(serde_json::json!({
        "profile":"durable-production","durable":"postgres","worker_count":2,
        "lease_ttl_ms":900,"lease_renew_interval_ms":250,"event_cursor_retention_days":7,
        "max_global_concurrency":3,"max_tenant_concurrency":2
    }))
    .unwrap()
}

fn policy(tenant: &str) -> CapabilityPolicy {
    CapabilityPolicy {
        policy_version: "one".into(),
        grants: vec![CapabilityGrant {
            name: "work".into(),
            tenant_id: tenant.into(),
            resource: Some("step".into()),
            operations: BTreeSet::from(["work".into()]),
            expires_unix_ms: None,
            delegation_depth: 0,
        }],
        denies: vec![],
        delegations_used: 0,
    }
}

fn scope(db: &PostgresAtomicDurableStore, tenant: &str) -> PolicyScope {
    PolicyScope::new(&db.namespace().application_id, "runtime", tenant)
}

async fn authorize(db: &PostgresAtomicDurableStore, tenant: &str) {
    PostgresCapabilityAuthority::new(db.pool().clone())
        .publish(&scope(db, tenant), 0, Some(policy(tenant)))
        .await
        .unwrap();
}

#[derive(Default)]
struct Gate {
    calls: AtomicUsize,
    entered: Notify,
    release: Notify,
}

#[async_trait::async_trait]
impl NodeExecutor for Gate {
    async fn execute(&self, n: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        ReplaceNode.execute(n, ctx).await
    }
}

fn runtime(
    db: &PostgresAtomicDurableStore,
    tenant: &str,
    executor: Arc<dyn NodeExecutor>,
    strict: bool,
) -> InlineRuntime {
    runtime_graph(db, tenant, executor, strict, None)
}

fn runtime_graph(
    db: &PostgresAtomicDurableStore,
    tenant: &str,
    executor: Arc<dyn NodeExecutor>,
    strict: bool,
    first_class: Option<&str>,
) -> InlineRuntime {
    let schema = SchemaDescriptor::any("any").unwrap();
    let effect = SideEffectClass::Pure;
    let n = NodeSpec {
        id: "step".into(),
        kind: "work".into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: CapabilitySet::default().grant("work"),
        metadata: Default::default(),
    }
    .with_retry_policy(NodeRetryPolicy {
        effect: Some(effect),
        ..Default::default()
    })
    .unwrap();
    let nodes = if let Some(class) = first_class {
        let first = n.clone().with_resource(class, 1).unwrap();
        let mut second = n.with_resource("cpu", 1).unwrap();
        second.id = "step-b".into();
        second.max_attempts = 2;
        second.metadata.insert(
            "parrot.auth.resource".into(),
            OrchestrationValue::text("step"),
        );
        vec![first, second]
    } else {
        vec![n]
    };
    let flow = FlowDefinition {
        id: "test".into(),
        version: 1,
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        state_schema: schema.clone(),
        nodes,
        transitions: vec![],
        policies: Default::default(),
    };
    let registry = if strict {
        let mut catalog = DeploymentCatalog::default();
        catalog
            .register_executor(
                "work",
                "1",
                NodeContract {
                    implementation_id: "worker".into(),
                    input_schema: schema.clone(),
                    output_schema: schema.clone(),
                    config_schema: schema,
                    execution: ExecutionProfile::Inline,
                    effect,
                    required_capabilities: BTreeSet::from(["work".into()]),
                },
                executor,
            )
            .unwrap();
        catalog.register_flow(&flow).unwrap();
        catalog.into_registry()
    } else {
        NodeRegistry::default().with_executor("work", executor)
    };
    InlineRuntime::new(&db.namespace().application_id, "runtime", flow, registry)
        .unwrap()
        .with_capabilities(CapabilitySet::scoped(policy(tenant)).unwrap())
}

#[tokio::test]
async fn feed_preserves_deployment_trace_and_fence() {
    use parrot_orchestration_core::{EventType, TraceContext};
    let Some(db) = store().await else { return };
    authorize(&db, "tenant-a").await;
    let owner = supervisor(&db, "tenant-a", "runner", Arc::new(ReplaceNode)).await;
    let result = owner
        .start(
            "run-1",
            OrchestrationValue::text("private-secret"),
            BudgetSnapshot::new(30, 30000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                trace: TraceContext {
                    trace_id: "trace-tenant-a".into(),
                    span_id: "parent".into(),
                    parent_span_id: None,
                },
                ..Default::default()
            },
            &CancellationHandle::new(),
            &CancellationHandle::new(),
        )
        .await;
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    let page = db.read_feed("run-1", 0, 100).await.unwrap();
    assert!(!serde_json::to_string(&page)
        .unwrap()
        .contains("private-secret"));
    for kind in [
        EventType::RunStarted,
        EventType::RunAdmitted,
        EventType::NodeStarted,
        EventType::RunCompleted,
        EventType::CheckpointWritten,
    ] {
        let e = page.iter().find(|e| e.event_type == kind).unwrap();
        assert_eq!(e.trace.trace_id, "trace-tenant-a");
        assert_eq!(e.worker_id.as_deref(), Some("runner"));
        assert!(e.fencing_token.unwrap() > 0);
    }
}

async fn supervisor(
    db: &PostgresAtomicDurableStore,
    tenant: &str,
    owner: &str,
    executor: Arc<dyn NodeExecutor>,
) -> Arc<PostgresRunSupervisor> {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    Arc::new(
        PostgresRunSupervisor::production(
            pool,
            tenant,
            runtime(db, tenant, executor, true),
            owner,
            config(),
        )
        .await
        .unwrap(),
    )
}

async fn start(
    owner: Arc<PostgresRunSupervisor>,
    tenant: &str,
    id: &str,
    width: u32,
) -> RecoveryStatus {
    owner
        .start(
            id,
            OrchestrationValue::text("input"),
            BudgetSnapshot {
                max_concurrency: width,
                ..BudgetSnapshot::new(50, 30000)
            },
            RunContextOverrides {
                tenant_id: tenant.into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &CancellationHandle::new(),
        )
        .await
}

fn full(result: RecoveryStatus) {
    assert!(
        matches!(
            result,
            RecoveryStatus::Runtime(RuntimeError::ResourceExhausted {
                resource: "production concurrency",
                ..
            })
        ),
        "{result:?}"
    );
}

#[test]
fn rejects_wrong_backend_unsafe_renewal_and_unbounded_limits() {
    let mut value = serde_json::to_value(config()).unwrap();
    value["typo"] = true.into();
    assert!(serde_json::from_value::<ProductionConfig>(value).is_err());
    for index in 0..8 {
        let mut invalid = config();
        match index {
            0 => invalid.durable = "memory".into(),
            1 => invalid.worker_count = 0,
            2 => invalid.lease_renew_interval_ms = 0,
            3 => invalid.lease_renew_interval_ms = 301,
            4 => invalid.max_tenant_concurrency = 4,
            5 => invalid.max_tenant_concurrency = 0,
            6 => invalid.event_cursor_retention_days = 0,
            _ => invalid.profile = "inline-dev".into(),
        }
        assert!(invalid.validate().is_err());
    }
}

#[tokio::test]
async fn class_quota_survives_worker_exit_until_lease_expiry() {
    const CHILD: &str = "PARROT_CLASS_QUOTA_CHILD_APP";
    if let Ok(app) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let db = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", "tenant-a", "run-1"),
        );
        let child = class_owner(&db, "tenant-a", Arc::new(Crash), 1)
            .await
            .unwrap();
        panic!(
            "unexpected result {:?}",
            start(child, "tenant-a", "run-1", 1).await
        );
    }
    let Some(db) = store().await else { return };
    authorize(&db, "tenant-a").await;
    authorize(&db, "tenant-b").await;
    let b = class_owner(&db, "tenant-b", Arc::new(ReplaceNode), 1)
        .await
        .unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "production::class_quota_survives_worker_exit_until_lease_expiry",
            "--nocapture",
        ])
        .env(CHILD, &db.namespace().application_id)
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(73),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let original = db.load("run-1").await.unwrap().unwrap();
    assert!(matches!(original.status, CheckpointStatus::InFlight { .. }));
    full(start(b.clone(), "tenant-b", "next", 1).await);
    timeout(Duration::from_secs(5), async {
        while db.production_usage("tenant-a").await.unwrap().global_slots > 0 {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        start(b, "tenant-b", "next", 1).await,
        RecoveryStatus::Completed(_)
    ));
    assert_eq!(db.load("run-1").await.unwrap(), Some(original));
}

#[tokio::test]
async fn class_quota_shared_across_pools_and_tenants() {
    let Some(db) = store().await else { return };
    authorize(&db, "tenant-a").await;
    authorize(&db, "tenant-b").await;
    let gate = Arc::new(Gate::default());
    let a = class_owner(&db, "tenant-a", gate.clone(), 1).await.unwrap();
    let b = class_owner(&db, "tenant-b", Arc::new(ReplaceNode), 1)
        .await
        .unwrap();
    let running = tokio::spawn(start(a, "tenant-a", "first", 1));
    timeout(Duration::from_secs(4), gate.entered.notified())
        .await
        .unwrap();
    full(start(b.clone(), "tenant-b", "second", 1).await);
    assert!(class_owner(&db, "tenant-b", Arc::new(ReplaceNode), 2)
        .await
        .is_err());
    assert!(PostgresRunSupervisor::production(
        db.pool().clone(),
        "tenant-b",
        runtime(&db, "tenant-b", Arc::new(ReplaceNode), true),
        "unclassified",
        config()
    )
    .await
    .is_err());
    gate.release.notify_one();
    timeout(Duration::from_secs(4), gate.entered.notified())
        .await
        .unwrap();
    gate.release.notify_one();
    assert!(matches!(
        running.await.unwrap(),
        RecoveryStatus::Completed(_)
    ));
    assert!(matches!(
        start(b, "tenant-b", "second", 1).await,
        RecoveryStatus::Completed(_)
    ));
}

async fn class_owner(
    db: &PostgresAtomicDurableStore,
    tenant: &str,
    executor: Arc<dyn NodeExecutor>,
    limit: u32,
) -> Result<Arc<PostgresRunSupervisor>, DurableError> {
    class_owner_projected(db, tenant, executor, limit, None).await
}

async fn class_owner_projected(
    db: &PostgresAtomicDurableStore,
    tenant: &str,
    executor: Arc<dyn NodeExecutor>,
    limit: u32,
    projection: Option<Arc<dyn parrot_orchestration_runtime::OutboxProjection>>,
) -> Result<Arc<PostgresRunSupervisor>, DurableError> {
    resource_owner(db, tenant, executor, limit, projection, "cpu").await
}

async fn resource_owner(
    db: &PostgresAtomicDurableStore,
    tenant: &str,
    executor: Arc<dyn NodeExecutor>,
    limit: u32,
    projection: Option<Arc<dyn parrot_orchestration_runtime::OutboxProjection>>,
    first_class: &str,
) -> Result<Arc<PostgresRunSupervisor>, DurableError> {
    use parrot_orchestration_runtime::{ClassPolicy, ConcurrencyController, ConcurrencyPolicy};
    let mut class_limits = BTreeMap::new();
    for class in ["cpu", first_class] {
        class_limits.insert(
            class.into(),
            ClassPolicy {
                limit,
                queue_capacity: 4,
                queue_timeout_ms: 5000,
                priority: 0,
            },
        );
    }
    let controller = ConcurrencyController::new(ConcurrencyPolicy {
        global_limit: 3,
        per_runtime_limit: 3,
        per_tenant_limit: 2,
        per_run_limit: 2,
        queue_capacity: 4,
        class_limits,
    })
    .unwrap();
    let mut rt = runtime_graph(db, tenant, executor, true, Some(first_class))
        .with_concurrency(controller)
        .unwrap();
    if let Some(projection) = projection {
        rt = rt.with_outbox_projection(projection);
    }
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    PostgresRunSupervisor::production(pool, tenant, rt, tenant, config())
        .await
        .map(Arc::new)
}

#[tokio::test]
async fn parallel_profile_requires_and_executes_with_resource_controller() {
    use parrot_orchestration_runtime::{ClassPolicy, ConcurrencyController, ConcurrencyPolicy};
    let Some(db) = store().await else { return };
    let tenant = "tenant-a";
    authorize(&db, tenant).await;
    let rt = runtime_graph(&db, tenant, Arc::new(ReplaceNode), true, Some("cpu"));
    let build =
        |rt| PostgresRunSupervisor::production(db.pool().clone(), tenant, rt, "worker", config());
    let rejected = build(rt.clone()).await.err().expect("missing controller");
    assert!(
        rejected.to_string().contains("concurrency controller"),
        "{rejected:?}"
    );
    let c = ConcurrencyController::new(ConcurrencyPolicy {
        global_limit: 3,
        per_runtime_limit: 2,
        per_tenant_limit: 2,
        per_run_limit: 2,
        queue_capacity: 2,
        class_limits: std::collections::BTreeMap::from([(
            "cpu".into(),
            ClassPolicy {
                limit: 1,
                queue_capacity: 1,
                queue_timeout_ms: 5000,
                priority: 0,
            },
        )]),
    })
    .unwrap();
    let owner = Arc::new(
        build(rt.with_concurrency(c.clone()).unwrap())
            .await
            .unwrap(),
    );
    let result = start(owner, tenant, "two", 2).await;
    assert!(
        matches!(&result,RecoveryStatus::Completed(r) if r.steps==2),
        "{result:?}"
    );
    assert_eq!(c.usage(), Default::default());
}

#[tokio::test]
async fn profile_requires_authority_catalog_and_blocks_legacy_writers() {
    let Some(db) = store().await else { return };
    let tenant = "tenant-a";
    let gate = Arc::new(Gate::default());
    let build = |strict, cfg| {
        PostgresRunSupervisor::production(
            db.pool().clone(),
            tenant,
            runtime(&db, tenant, gate.clone(), strict),
            "worker",
            cfg,
        )
    };
    assert!(build(true, config()).await.is_err());
    authorize(&db, tenant).await;
    assert!(build(false, config()).await.is_err());
    let owner = Arc::new(build(true, config()).await.unwrap());
    let mut mismatch = config();
    mismatch.max_global_concurrency = 4;
    assert!(build(true, mismatch).await.is_err());
    let legacy = PostgresRunSupervisor::new(
        db.pool().clone(),
        tenant,
        runtime(&db, tenant, gate.clone(), true),
        SupervisorPolicy {
            owner: "legacy".into(),
            lease_ms: 1000,
            poll_ms: 20,
            page_size: 1,
            parallel: true,
        },
    )
    .unwrap();
    assert!(matches!(
        start(Arc::new(legacy), tenant, "run-1", 1).await,
        RecoveryStatus::Storage(DurableError::Fenced)
    ));
    assert!(matches!(
        db.save(checkpoint("run-1", 1, 0)).await,
        Err(DurableError::Fenced)
    ));
    assert!(db.load("run-1").await.unwrap().is_none());
    PostgresCapabilityAuthority::new(db.pool().clone())
        .publish(&scope(&db, tenant), 1, None)
        .await
        .unwrap();
    assert!(matches!(
        start(owner, tenant, "run-1", 1).await,
        RecoveryStatus::Runtime(RuntimeError::CapabilityDenied { .. })
    ));
    assert_eq!(gate.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_reserves_saved_width_before_consuming_pause() {
    let Some(db) = store().await else { return };
    let tenant = "tenant-a";
    authorize(&db, tenant).await;
    let original = supervisor(&db, tenant, "original", Arc::new(ReplaceNode)).await;
    let local = CancellationHandle::new();
    local.pause();
    let stop = CancellationHandle::new();
    let job = original.start(
        "run-1",
        OrchestrationValue::text("resume"),
        BudgetSnapshot {
            max_concurrency: 2,
            ..BudgetSnapshot::new(10, 30000)
        },
        RunContextOverrides {
            tenant_id: tenant.into(),
            ..Default::default()
        },
        &local,
        &stop,
    );
    let (status, checkpoint) = tokio::join!(job, async {
        let cp = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(cp) = db.load("run-1").await.unwrap() {
                    if cp.status == CheckpointStatus::Paused {
                        break cp;
                    }
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        stop.cancel();
        cp
    });
    assert!(matches!(status, RecoveryStatus::Stopped));
    sleep(Duration::from_millis(1100)).await;
    let gate = Arc::new(Gate::default());
    let busy = supervisor(&db, tenant, "busy", gate.clone()).await;
    let job = tokio::spawn(start(busy, tenant, "unrelated", 1));
    timeout(Duration::from_secs(4), gate.entered.notified())
        .await
        .unwrap();
    let next = supervisor(&db, tenant, "next", Arc::new(ReplaceNode)).await;
    let signal = CancellationHandle::new();
    full(
        next.resume_paused("run-1", checkpoint.checkpoint_version, &signal)
            .await,
    );
    assert_eq!(db.load("run-1").await.unwrap().as_ref(), Some(&checkpoint));
    gate.release.notify_one();
    assert!(matches!(job.await.unwrap(), RecoveryStatus::Completed(_)));
    let result = next
        .resume_paused("run-1", checkpoint.checkpoint_version, &signal)
        .await;
    assert!(
        matches!(&result,RecoveryStatus::Completed(r) if r.output==OrchestrationValue::text("resume")),
        "{result:?}"
    );
    assert_eq!(db.production_usage("next").await.unwrap().global_slots, 0);
}

#[tokio::test]
async fn worker_limit_is_shared_even_across_tenants_and_pools() {
    let Some(db) = store().await else { return };
    let (a, b) = ("tenant-a", "tenant-b");
    authorize(&db, a).await;
    authorize(&db, b).await;
    let gate = Arc::new(Gate::default());
    let first = supervisor(&db, a, "host", gate.clone()).await;
    let second = supervisor(&db, b, "host", gate.clone()).await;
    let job_a = tokio::spawn(start(first, a, "run-a", 1));
    timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    let job_b = tokio::spawn(start(second, b, "run-b", 1));
    timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(db.production_usage("host").await.unwrap().owner_runs, 2);
    let same = supervisor(&db, a, "host", Arc::new(ReplaceNode)).await;
    full(start(same, a, "run-c", 1).await);
    let independent = supervisor(&db, a, "independent", Arc::new(ReplaceNode)).await;
    assert!(matches!(
        start(independent, a, "run-c", 1).await,
        RecoveryStatus::Completed(_)
    ));
    gate.release.notify_waiters();
    assert!(matches!(job_a.await.unwrap(), RecoveryStatus::Completed(_)));
    assert!(matches!(job_b.await.unwrap(), RecoveryStatus::Completed(_)));
}

#[tokio::test]
async fn upgrades_a_legacy_lease_in_an_isolated_schema() {
    use parrot_orchestration_durable::postgres::POSTGRES_SCHEMA;
    let Some(db) = store().await else { return };
    let mut tx = db.pool().begin().await.unwrap();
    // The schema and all of its data are rolled back, including on failure.
    let schema: String =
        sqlx::query_scalar("select 'test_' || replace(gen_random_uuid()::text,'-','')")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    sqlx::raw_sql(&format!(
        "create schema {schema}; set local search_path = {schema},pg_catalog;"
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::raw_sql(
        "create table orchestration_leases (
            application_id text not null, runtime_id text not null, tenant_id text not null,
            lease_key text not null, owner text not null, fencing_token bigint not null,
            expires_unix_ms bigint not null, primary key(application_id,runtime_id,tenant_id,lease_key)
         );
         insert into orchestration_leases values ('app','rt','tenant','key','old',9,1234);"
    ).execute(&mut *tx).await.unwrap();
    for expected in [0_i64, 2] {
        sqlx::raw_sql(POSTGRES_SCHEMA)
            .execute(&mut *tx)
            .await
            .unwrap();
        let row: (String, i64, i64, i64) = sqlx::query_as(
            "select owner,fencing_token,expires_unix_ms,reserved_slots from orchestration_leases",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(row, ("old".into(), 9, 1234, expected));
        sqlx::query("update orchestration_leases set reserved_slots=2")
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn repeated_migration_does_not_wait_for_a_lease_writer() {
    let Some(db) = store().await else { return };
    let mut tx = db.pool().begin().await.unwrap();
    sqlx::query("lock table orchestration_leases in row exclusive mode")
        .execute(&mut *tx)
        .await
        .unwrap();
    let result = timeout(Duration::from_secs(2), db.migrate()).await;
    tx.rollback().await.unwrap();
    result
        .expect("migration blocked on installed lease schema")
        .unwrap();
}

#[tokio::test]
async fn repeated_migration_does_not_lock_active_workflow_writers() {
    let Some(db) = store().await else { return };
    let mut tx = db.pool().begin().await.unwrap();
    sqlx::query(
        "lock table orchestration_run_commands, orchestration_inbox,
        orchestration_work, orchestration_timers, orchestration_starts,
        orchestration_outbox in row exclusive mode",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let result = timeout(Duration::from_secs(2), db.migrate()).await;
    tx.rollback().await.unwrap();
    result
        .expect("migration blocked on installed workflow schema")
        .unwrap();
}

#[tokio::test]
async fn activation_does_not_strand_an_existing_namespace() {
    let Some(db) = store().await else { return };
    let tenant = "tenant-a";
    authorize(&db, tenant).await;
    let cp = checkpoint("run-1", 1, 0);
    db.save(cp.clone()).await.unwrap();
    let profile = PostgresRunSupervisor::production(
        db.pool().clone(),
        tenant,
        runtime(&db, tenant, Arc::new(ReplaceNode), true),
        "host",
        config(),
    )
    .await;
    assert!(matches!(profile, Err(DurableError::Conflict)));
    assert_eq!(db.load("run-1").await.unwrap(), Some(cp));
    assert!(db.production_usage("host").await.is_err());
}

#[tokio::test]
async fn concurrent_tenants_share_weighted_slots_and_renewal() {
    let Some(db) = store().await else { return };
    let (a, b) = ("tenant-a", "tenant-b");
    authorize(&db, a).await;
    authorize(&db, b).await;
    let gate = Arc::new(Gate::default());
    let first = supervisor(&db, a, "first", gate.clone()).await;
    let second = supervisor(&db, a, "second", Arc::new(ReplaceNode)).await;
    let other = supervisor(&db, b, "other", Arc::new(ReplaceNode)).await;
    let job = tokio::spawn(start(first, a, "run-1", 2));
    timeout(Duration::from_secs(4), gate.entered.notified())
        .await
        .unwrap();
    sleep(Duration::from_millis(1200)).await;
    let usage = db.production_usage("first").await.unwrap();
    assert_eq!(
        (usage.global_slots, usage.tenant_slots, usage.owner_runs),
        (2, 2, 1)
    );
    full(start(second.clone(), a, "run-2", 1).await);
    full(start(other.clone(), b, "run-2", 2).await);
    assert!(matches!(
        start(other, b, "run-2", 1).await,
        RecoveryStatus::Completed(_)
    ));
    gate.release.notify_one();
    assert!(matches!(job.await.unwrap(), RecoveryStatus::Completed(_)));
    assert_eq!(db.production_usage("first").await.unwrap().global_slots, 0);
    assert!(matches!(
        start(second, a, "run-2", 2).await,
        RecoveryStatus::Completed(_)
    ));
}

struct Crash;
#[async_trait::async_trait]
impl NodeExecutor for Crash {
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        std::process::exit(73)
    }
}

#[tokio::test]
async fn crashed_process_holds_capacity_until_database_expiry() {
    const CHILD: &str = "PARROT_QUOTA_CHILD_APP";
    let tenant = "tenant-a";
    if let Ok(app) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let db = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", tenant, "run-1"),
        );
        let child = supervisor(&db, tenant, "exiting", Arc::new(Crash)).await;
        panic!(
            "unexpected result {:?}",
            start(child, tenant, "run-1", 2).await
        );
    }
    let Some(db) = store().await else { return };
    authorize(&db, tenant).await;
    let next = supervisor(&db, tenant, "next", Arc::new(ReplaceNode)).await;
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "production::crashed_process_holds_capacity_until_database_expiry",
            "--nocapture",
        ])
        .env(CHILD, &db.namespace().application_id)
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(73),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let original = db.load("run-1").await.unwrap().unwrap();
    assert!(matches!(original.status, CheckpointStatus::InFlight { .. }));
    assert_eq!(
        db.production_usage("exiting").await.unwrap().tenant_slots,
        2
    );
    full(start(next.clone(), tenant, "next", 1).await);
    timeout(Duration::from_secs(5), async {
        while db.production_usage("exiting").await.unwrap().global_slots > 0 {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        start(next, tenant, "next", 2).await,
        RecoveryStatus::Completed(_)
    ));
    assert_eq!(db.load("run-1").await.unwrap(), Some(original));
}

#[tokio::test]
async fn competing_pools_admit_one_then_reclaim_abandoned_slots() {
    let Some(db) = store().await else { return };
    let tenant = "tenant-a";
    authorize(&db, tenant).await;
    let gate = Arc::new(Gate::default());
    let mut jobs = tokio::task::JoinSet::new();
    for i in 0..6 {
        let worker = supervisor(&db, tenant, &format!("worker-{i}"), gate.clone()).await;
        jobs.spawn(async move { start(worker, tenant, &format!("run-{i}"), 2).await });
    }
    timeout(Duration::from_secs(5), async {
        gate.entered.notified().await;
        for _ in 0..5 {
            full(jobs.join_next().await.unwrap().unwrap());
        }
    })
    .await
    .unwrap();
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
    jobs.shutdown().await;
    sleep(Duration::from_millis(1100)).await;
    assert_eq!(db.production_usage("next").await.unwrap().global_slots, 0);
    let next = supervisor(&db, tenant, "next", Arc::new(ReplaceNode)).await;
    assert!(matches!(
        start(next, tenant, "next", 2).await,
        RecoveryStatus::Completed(_)
    ));
}
