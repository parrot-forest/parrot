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

#[cfg(feature = "postgres")]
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

#[cfg(feature = "postgres")]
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
