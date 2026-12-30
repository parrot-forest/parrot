//! A persisted human approval is complete, but its waiting run has not resumed.
use super::*;
use parrot_orchestration_core::{
    BudgetSnapshot, NodeContext, NodeOutcome, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_durable::postgres::PostgresWorkflowStore;
use parrot_orchestration_runtime::{
    CheckpointStatus, MemoryTimerStore, NodeError, ReplaceNode, RunContextOverrides,
};
use parrot_workflow_core::{
    HumanTaskDecision, HumanTaskStore, MemoryCompensationStack, MemoryExternalEventInbox,
    HUMAN_TASK,
};
use parrot_workflow_runtime::workflow_registry_with_durable_stores;

const RUN: &str = "pending-invoice";
const TASK: &str = "approve-price";
pub(super) mod ledger;

struct Counted {
    node: SchemeNode,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for Counted {
    fn interrupted_operation_id(&self, spec: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        self.node.interrupted_operation_id(spec, ctx)
    }

    async fn execute(&self, spec: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(spec, ctx, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        spec: &NodeSpec,
        ctx: NodeContext,
        cancel: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        assert_eq!(ctx.run_id, RUN);
        assert_eq!(ctx.tenant_id, "tenant-a");
        assert_eq!(ctx.input, OrchestrationValue::Integer(7));
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.node.execute_with_cancel(spec, ctx, cancel).await
    }
}

struct Approval {
    cp: Arc<PostgresAtomicDurableStore>,
    tasks: Arc<PostgresWorkflowStore>,
    engine: InlineRuntime,
    increment: Arc<Counted>,
    _host: parrot_scheme::Host,
}

impl Approval {
    async fn new(pool: PgPool, application: &str, registry: SchemaRegistry) -> Self {
        let registry = Arc::new(registry);
        let cp = Arc::new(PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(application, "consumer", "tenant-a", RUN),
        ));
        let tasks = Arc::new(
            PostgresWorkflowStore::new((*cp).clone())
                .unwrap()
                .with_schemas(registry.clone()),
        );
        let mut services = Registry::new();
        if ledger::enabled() {
            ledger::register(&mut services, cp.clone());
        }
        let host = services.for_tenant("tenant-a").unwrap();
        let increment = Arc::new(Counted {
            node: SchemeNode::new(
                context(&host),
                "approved-price.ss",
                "(import (rnrs) (parrot actor)) (+ (request) 1)",
            ),
            calls: AtomicUsize::new(0),
        });
        let executor: Arc<dyn NodeExecutor> = if ledger::enabled() {
            ledger::executor(&host, cp.clone()).await
        } else {
            increment.clone()
        };
        let nodes = workflow_registry_with_durable_stores(
            Arc::new(ReplaceNode),
            Arc::new(MemoryTimerStore::default()),
            Arc::new(MemoryExternalEventInbox::default()),
            tasks.clone(),
            Arc::new(MemoryCompensationStack::default()),
        )
        .with_executor("scheme.node", executor);
        let price = registry.get("price", 1).unwrap().descriptor.clone();
        let mut flow = runtime(Arc::new(ReplaceNode)).flow().clone();
        flow.id = "approve-and-increment".into();
        let review = &mut flow.nodes[0];
        review.id = "review".into();
        review.kind = HUMAN_TASK.into();
        review.config = OrchestrationValue::Map(BTreeMap::from([
            ("task_id".into(), OrchestrationValue::text(TASK)),
            ("assignee".into(), OrchestrationValue::text("reviewer")),
        ]));
        review.output_schema = price.clone();
        let mut compute = node("increment");
        if ledger::enabled() {
            use parrot_orchestration_core::{NodeRetryPolicy, SideEffectClass};
            flow.id = "approve-and-post".into();
            compute = compute
                .with_retry_policy(NodeRetryPolicy {
                    effect: Some(SideEffectClass::ExternalWrite),
                    ..Default::default()
                })
                .unwrap();
        }
        compute.input_schema = price.clone();
        compute.output_schema = price.clone();
        flow.output_schema = price;
        flow.nodes.push(compute);
        flow.transitions.push(TransitionSpec {
            from: "review".into(),
            to: "increment".into(),
            condition: TransitionCondition::Always,
        });
        let engine = InlineRuntime::new(application, "consumer", flow, nodes)
            .unwrap()
            .with_schema_registry(registry)
            .unwrap();
        Self {
            cp,
            tasks,
            engine,
            increment,
            _host: host,
        }
    }
}

pub(super) async fn prepare(db: &PostgresAtomicDurableStore, registry: SchemaRegistry) {
    let a = Approval::new(db.pool().clone(), &db.namespace().application_id, registry).await;
    let result = a
        .engine
        .run_with_cancel_and_budget_context_and_checkpoint(
            RUN,
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            false,
            BudgetSnapshot::new(10, 60_000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            a.cp.clone(),
        )
        .await;
    assert!(
        matches!(&result,Err(RuntimeError::Waiting { wait,.. }) if wait.key==TASK),
        "{result:?}"
    );
    let saved = a.cp.load(RUN).await.unwrap().unwrap();
    assert!(matches!(saved.status, CheckpointStatus::Waiting { .. }));
    let approved = a
        .tasks
        .complete(
            TASK,
            "tenant-a",
            "reviewer",
            0,
            HumanTaskDecision::Approve {
                output: OrchestrationValue::Integer(7),
            },
        )
        .await
        .unwrap();
    assert_eq!(approved.version, 1);
    assert_eq!(a.cp.load(RUN).await.unwrap().as_ref(), Some(&saved));
    assert_eq!(a.increment.calls.load(Ordering::SeqCst), 0);
    println!("SCHEMA_APPROVAL waiting {}", saved.checkpoint_version);
}

pub(super) async fn resume(
    store: &PostgresSchemaDeployments<'_>,
    trust: SchemaTrustRoot,
    release: &SchemaRelease,
    registry: SchemaRegistry,
) {
    let url = std::env::var("PARROT_APPROVAL_DATABASE_URL").unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    let permitted:bool=sqlx::query_scalar("select current_user='workflow_resumer'
        and inet_server_addr() is null and not pg_is_in_recovery() and current_setting('port')='55434'
        and not has_table_privilege('orchestration_schema_deployments','INSERT,UPDATE,DELETE,TRUNCATE')
        and not has_table_privilege('orchestration_schema_authorities','INSERT,UPDATE,DELETE,TRUNCATE')
        and not has_table_privilege('orchestration_workflow_receipts','INSERT,UPDATE,DELETE,TRUNCATE')")
        .fetch_one(&pool).await.unwrap();
    assert!(permitted);
    let a = Approval::new(pool, &release.application, registry).await;
    if ledger::enabled() {
        store.require_authorized(trust, release).await.unwrap();
        ledger::reconcile(a).await;
        return;
    }
    let saved = a.cp.load(RUN).await.unwrap().unwrap();
    assert!(matches!(saved.status, CheckpointStatus::Waiting { .. }));
    a.engine.validate_checkpoint(&saved).unwrap();
    let (op, value) = a.engine.ready_resolution(&saved).await.unwrap().unwrap();
    assert_eq!(op, TASK);
    assert_eq!(value, OrchestrationValue::Integer(7));
    let cancel = CancellationHandle::new();
    let resolve = |output| {
        a.engine.resume_from_checkpoint_with_resolution(
            saved.clone(),
            op.clone(),
            output,
            &cancel,
            false,
            a.cp.clone(),
        )
    };
    assert!(resolve(OrchestrationValue::Integer(8)).await.is_err());
    assert_eq!(a.cp.load(RUN).await.unwrap().as_ref(), Some(&saved));
    assert_eq!(a.increment.calls.load(Ordering::SeqCst), 0);
    store.require_authorized(trust, release).await.unwrap();
    let result = resolve(value.clone()).await.unwrap();
    assert_eq!(result.output, OrchestrationValue::Integer(8));
    let finished = a.cp.load(RUN).await.unwrap().unwrap();
    assert!(finished.completed && finished.checkpoint_version > saved.checkpoint_version);
    assert_eq!(finished.output, Some(result.output));
    assert!(resolve(value).await.is_err());
    assert_eq!(a.cp.load(RUN).await.unwrap().as_ref(), Some(&finished));
    assert_eq!(a.increment.calls.load(Ordering::SeqCst), 1);
    println!(
        "SCHEMA_APPROVAL completed {} {} 7 8 1",
        saved.checkpoint_version, finished.checkpoint_version
    );
}
