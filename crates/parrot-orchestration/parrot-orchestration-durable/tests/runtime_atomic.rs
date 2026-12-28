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

async fn run(app: &str, store: Arc<dyn CheckpointStore>) -> Result<RunResult, RuntimeError> {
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
    )?
    .with_outbox_projection(Arc::new(Payment))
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
