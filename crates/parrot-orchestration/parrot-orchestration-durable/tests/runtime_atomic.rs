use parrot_orchestration_core::{
    BudgetSnapshot, EventKind, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationEvent,
    OrchestrationValue, SchemaDescriptor, SchemaKind,
};
use parrot_orchestration_durable::FileAtomicDurableStore;
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStore, InlineRuntime, NodeRegistry, OutboxProjection,
    OutboxRecord, ReplaceNode, RunContextOverrides, RunResult, RuntimeError,
};
use std::sync::Arc;

struct Payment;

#[tokio::test]
async fn metrics_timer_uses_only_original_claim_and_successful_ack() {
    use parrot_orchestration_runtime::{
        metrics::Metrics, MemoryTimerStore, TimerRecord, TimerStore,
    };
    let dir = tempfile::tempdir().unwrap();
    let file = parrot_orchestration_durable::FileTimerStore::new(dir.path());
    let memory = MemoryTimerStore::default();
    for db in [&file as &dyn TimerStore, &memory as &dyn TimerStore] {
        let meter = Metrics::default();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        db.schedule(TimerRecord {
            timer_id: "secret".into(),
            run_id: "private".into(),
            due_unix_ms: now - 1,
        })
        .await
        .unwrap();
        let claim = db
            .claim_due(now, "owner".into(), 30000)
            .await
            .unwrap()
            .remove(0);
        for i in 0..4 {
            let mut invalid = claim.clone();
            match i {
                0 => invalid.fencing_token ^= 1,
                1 => invalid.timer.run_id.push('x'),
                2 => invalid.timer.due_unix_ms += 1,
                _ => invalid.expires_unix_ms += 1,
            }
            assert!(meter.scope(db.ack(&invalid)).await.is_err());
            assert!(meter.scope(db.nack(&invalid, now)).await.is_err());
        }
        meter.scope(db.ack(&claim)).await.unwrap();
        assert!(meter.scope(db.ack(&claim)).await.is_err());
        assert!(meter
            .prometheus()
            .contains("orchestration_timer_delivery_lag_ms_count 1\n"));
    }
}

#[tokio::test]
async fn atomic_feed_uses_committed_run_and_redacts_payment() {
    use parrot_orchestration_core::EventType;
    use parrot_orchestration_runtime::{
        feed::EventFeed, DurableNamespace, MemoryAtomicDurableStore,
    };
    async fn check<T: CheckpointStore + EventFeed + 'static>(store: Arc<T>) {
        let result = run("app", store.clone()).await.unwrap();
        let events = store.read_feed("order", 0, 1024).await.unwrap();
        assert_eq!(events[0].event_type, EventType::RunAdmitted);
        assert_eq!(events[1].event_type, EventType::RunStarted);
        assert!(events.iter().all(|e| e.payload.is_none()
            && e.tenant_id == "merchant"
            && e.checkpoint_version.is_some()));
        assert_eq!(
            events.last().unwrap().event_type,
            EventType::CheckpointWritten
        );
        let cp = store.load("order").await.unwrap().unwrap();
        assert_eq!(cp.events, result.events);
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type == EventType::CheckpointWritten)
                .count() as u64,
            cp.checkpoint_version
        );
    }
    let ns = DurableNamespace::new("app", "runtime", "merchant", "order");
    let root = tempfile::tempdir().unwrap();
    check(Arc::new(MemoryAtomicDurableStore::new_scoped(&ns))).await;
    check(Arc::new(FileAtomicDurableStore::new_scoped(
        root.path(),
        &ns,
    )))
    .await;
    let bad = DurableNamespace::new("app", "runtime", "wrong", "order");
    let wrong = Arc::new(FileAtomicDurableStore::new_scoped(root.path(), &bad));
    assert!(run("app", wrong.clone()).await.is_err());
    assert!(wrong.load("order").await.unwrap().is_none());
    assert!(wrong.read_feed("order", 0, 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn deployment_profile_rejects_cached_cross_tenant_result() {
    use parrot_orchestration_durable::FileIdempotencyStore;
    use parrot_orchestration_runtime::{DurableNamespace, DurableRuntime};
    let root = tempfile::tempdir().unwrap();
    let build = |owner: &str, caller: &str| {
        let scope = DurableNamespace::new("app", "runtime", owner, "");
        DurableRuntime::new(
            runtime("app"),
            Arc::new(FileAtomicDurableStore::new_scoped(root.path(), &scope)),
            Arc::new(FileIdempotencyStore::new_scoped(root.path(), &scope)),
        )
        .with_tenant(caller)
        .unwrap()
    };
    let a = build("a", "a");
    a.run("payment", "run", OrchestrationValue::text("a"))
        .await
        .unwrap();
    let wrong = build("a", "b");
    assert!(wrong.checkpoint("run").await.is_err());
    assert!(wrong
        .run("payment", "run", OrchestrationValue::text("b"))
        .await
        .is_err());
    assert!(wrong
        .run("new-key", "run", OrchestrationValue::text("b"))
        .await
        .is_err());
    let b = build("b", "b");
    assert_eq!(
        b.run("payment", "run", OrchestrationValue::text("b"))
            .await
            .unwrap()
            .output,
        OrchestrationValue::text("b")
    );
    assert_eq!(
        a.checkpoint("run")
            .await
            .unwrap()
            .unwrap()
            .admission
            .unwrap()
            .context
            .tenant_id,
        "a"
    );
}

#[tokio::test]
async fn deployment_profile_inline_limits_events_and_checks_resources() {
    use parrot_orchestration_runtime::InlineDevConfig;
    let mut config: InlineDevConfig = serde_json::from_str(
        r#"{"profile":"inline-dev","durable":"memory","event_bus_capacity":1,"max_concurrency":1}"#,
    )
    .unwrap();
    let flow = runtime("app").flow().clone();
    let registry = || NodeRegistry::default().with_executor("work", Arc::new(ReplaceNode));
    let deployed = config.build("app", "rt", flow.clone(), registry()).unwrap();
    let mut sub = deployed.events.subscribe();
    assert_eq!(deployed.health().response("/readyz").0, 200);
    assert_eq!(deployed.health().response("/other").0, 404);
    let result = deployed
        .runtime
        .run("one", OrchestrationValue::text("data"))
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("data"));
    assert!(matches!(
        sub.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
    ));
    assert_eq!(deployed.usage().active_units, 0);
    assert_eq!(
        deployed.runtime.concurrency_policy().unwrap().global_limit,
        1
    );
    let mut heavy = flow.clone();
    heavy.nodes[0] = heavy.nodes[0].clone().with_resource("cpu", 2).unwrap();
    assert!(config.build("app", "rt", heavy, registry()).is_err());
    assert!(config
        .build("app", "rt", flow.clone(), NodeRegistry::default())
        .is_err());
    for bad in [0, 65537, usize::MAX] {
        config.event_bus_capacity = bad;
        assert!(config.build("app", "rt", flow.clone(), registry()).is_err());
    }
    config.event_bus_capacity = 256;
    config.durable = "postgres".into();
    assert!(config.validate().is_err());
    let mut raw = serde_json::to_value(&config).unwrap();
    raw["unknown"] = true.into();
    assert!(serde_json::from_value::<InlineDevConfig>(raw).is_err());
}

#[tokio::test]
async fn deployment_profile_file_exclusive_reopen_and_injected_failure() {
    use parrot_orchestration_durable::SingleProcessTestConfig;
    let dir = tempfile::tempdir().unwrap();
    let mut config: SingleProcessTestConfig = serde_json::from_value(serde_json::json!({
        "profile":"single-process-test", "durable":"file","file_root":dir.path(),
        "worker_count":1,"enable_fault_injection":true
    }))
    .unwrap();
    let file = config.start(runtime("app"), "merchant").await.unwrap();
    assert_eq!(file.health().await.response("/readyz").0, 200);
    assert!(config.start(runtime("app"), "merchant").await.is_err());
    assert!(config.start(runtime("another"), "merchant").await.is_ok());
    file.fail_next_write().unwrap();
    assert!(file.fail_next_write().is_err());
    let value = OrchestrationValue::text("paid");
    let result = file.run("once", "r", value.clone()).await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("injected checkpoint write failure"));
    assert!(file.checkpoint("r").await.unwrap().is_none());
    let done = file.run("once", "r", value.clone()).await.unwrap();
    drop(file);
    config.enable_fault_injection = false;
    let again = config.start(runtime("app"), "merchant").await.unwrap();
    assert!(again.fail_next_write().is_err());
    assert_eq!(again.run("once", "r", value).await.unwrap(), done);
    assert!(again.checkpoint("r").await.unwrap().unwrap().completed);
    config.worker_count = 2;
    assert!(config.validate().is_err());
    config.worker_count = 1;
    config.file_root = "relative".into();
    assert!(config.validate().is_err());
    config.file_root = dir.path().into();
    config.profile = "durable-production".into();
    assert!(config.validate().is_err());
}
impl OutboxProjection for Payment {
    fn project(
        &self,
        tenant: &str,
        event: &OrchestrationEvent,
    ) -> Result<Vec<OutboxRecord>, RuntimeError> {
        Ok(if event.kind == EventKind::NodeCompleted {
            vec![OutboxRecord {
                tenant_id: tenant.into(),
                operation_id: "payment-42".into(),
                outbox_id: "order-notification".into(),
                payload: event.payload.clone().unwrap(),
                attempts: 0,
                delivered: false,
            }]
        } else {
            vec![]
        })
    }
}

fn runtime(app: &str) -> InlineRuntime {
    let schema = SchemaDescriptor::native("any", 1, SchemaKind::Any).unwrap();
    let node = NodeSpec {
        id: "payment".into(),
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
        id: "order".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    };
    InlineRuntime::new(
        app,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", Arc::new(ReplaceNode)),
    )
    .unwrap()
    .with_outbox_projection(Arc::new(Payment))
}

async fn run(app: &str, store: Arc<dyn CheckpointStore>) -> Result<RunResult, RuntimeError> {
    runtime(app)
        .run_with_cancel_and_budget_context_and_checkpoint(
            "order",
            OrchestrationValue::text("paid"),
            &CancellationHandle::new(),
            false,
            BudgetSnapshot::new(10, 5000),
            RunContextOverrides {
                tenant_id: "merchant".into(),
                ..Default::default()
            },
            store,
        )
        .await
}

#[tokio::test]
async fn file_runtime_atomic_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let result = run("app", Arc::new(FileAtomicDurableStore::new(dir.path())))
        .await
        .unwrap();
    let fresh = FileAtomicDurableStore::new(dir.path());
    let saved = fresh.load("order").await.unwrap().unwrap();
    assert!(saved.completed);
    assert_eq!(saved.events, result.events);
    assert_eq!(fresh.events("order").await.unwrap(), result.events);
    let pending = fresh.pending_effects("order").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].payload, OrchestrationValue::text("paid"));
}

#[cfg(feature = "postgres-core")]
#[tokio::test]
async fn postgres_control_plane_pages_past_checkpoint_and_rejects_sequence_gaps() {
    use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
    use parrot_orchestration_runtime::{
        ControlPlaneError, DurableNamespace, EventStore, MemoryControlPlane,
        OrchestrationControlPlane,
    };
    let Ok(url) = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
    else {
        return;
    };
    let app = uuid::Uuid::new_v4().to_string();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let ns = DurableNamespace::new(&app, "runtime", "merchant", "order");
    let db = Arc::new(PostgresAtomicDurableStore::new(pool.clone(), ns.clone()));
    db.migrate().await.unwrap();
    let result = run(&app, db.clone()).await.unwrap();
    let offset = result.events.len();
    let mut extra = result.events[0].clone();
    extra.event_id = "post-commit".into();
    extra.kind = EventKind::ExternalEventAccepted;
    db.append_batch_if("order", offset as u64, vec![extra.clone()])
        .await
        .unwrap();
    let plane = MemoryControlPlane::new(runtime(&app)).with_checkpoint_store(db);
    let first = plane
        .event_page("merchant", "order", None, offset)
        .await
        .unwrap();
    assert_eq!(first.events, result.events);
    let cursor = first.next.unwrap();
    let fresh = PostgresAtomicDurableStore::new(sqlx::PgPool::connect(&url).await.unwrap(), ns);
    let plane = MemoryControlPlane::new(runtime(&app)).with_checkpoint_store(Arc::new(fresh));
    let probe = plane
        .event_page("merchant", "order", Some(&cursor), 0)
        .await
        .unwrap();
    assert_eq!(probe.next.as_ref(), Some(&cursor));
    let suffix = plane
        .event_page("merchant", "order", Some(&cursor), usize::MAX)
        .await
        .unwrap();
    assert_eq!(suffix.events, vec![extra]);
    assert!(suffix.next.is_none());
    assert!(plane
        .events("merchant", "order", u64::MAX, 5)
        .await
        .unwrap()
        .is_empty());
    assert!(plane.events("foreign", "order", 0, 5).await.is_err());
    let deleted=sqlx::query("delete from orchestration_events where application_id=$1 and runtime_id='runtime' and tenant_id='merchant' and run_id='order' and sequence=1")
        .bind(&app).execute(&pool).await.unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    for (start, limit) in [(0, 1), (1, 0), (1, 3)] {
        assert!(matches!(
            plane.events("merchant", "order", start, limit).await,
            Err(ControlPlaneError::Durable(_))
        ));
    }
}

#[cfg(feature = "postgres-core")]
#[tokio::test]
async fn postgres_runtime_atomic_reopen_and_rollback() {
    use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
    use parrot_orchestration_runtime::{
        CheckpointStatus, DurableNamespace, EventStore, OutboxStore,
    };
    let Ok(url) = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
    else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    for conflict in [true, false] {
        let app = uuid::Uuid::new_v4().to_string();
        let ns = DurableNamespace::new(&app, "runtime", "merchant", "order");
        let store = Arc::new(PostgresAtomicDurableStore::new(pool.clone(), ns.clone()));
        store.migrate().await.unwrap();
        let existing = OutboxRecord {
            outbox_id: "order-notification".into(),
            operation_id: "prior".into(),
            tenant_id: "merchant".into(),
            payload: OrchestrationValue::Null,
            delivered: false,
            attempts: 0,
        };
        if conflict {
            store.enqueue(existing.clone()).await.unwrap();
        }
        let result = run(&app, store).await;
        let fresh = PostgresAtomicDurableStore::new(sqlx::PgPool::connect(&url).await.unwrap(), ns);
        let cp = fresh.load("order").await.unwrap().unwrap();
        let events = fresh.read("order").await.unwrap();
        assert_eq!(events, cp.events);
        let intents = fresh.pending("merchant", 10).await.unwrap();
        if conflict {
            assert!(matches!(result, Err(RuntimeError::NodeFailed { .. })));
            assert!(matches!(cp.status, CheckpointStatus::InFlight { .. }));
            assert!(events.iter().all(|e| e.kind != EventKind::NodeCompleted));
            assert_eq!(intents, vec![existing]);
        } else {
            assert_eq!(result.unwrap().events, events);
            assert!(cp.completed);
            assert_eq!(intents.len(), 1);
            assert_eq!(intents[0].operation_id, "payment-42");
        }
    }
}
