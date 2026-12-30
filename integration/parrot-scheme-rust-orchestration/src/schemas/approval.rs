//! The VM authors the schema and both candidate results. A restart must
//! reconstruct the deployment without trusting a validator from the store.
use super::*;
use parrot_orchestration_core::{BudgetSnapshot, OrchestrationValue as Value};
use parrot_orchestration_durable::{FileCheckpointStore, FileHumanTaskStore};
use parrot_orchestration_runtime::{MemoryTimerStore, ReplaceNode, RunContextOverrides};
use parrot_workflow_core::{
    HumanTaskDecision, HumanTaskStore, MemoryCompensationStack, MemoryExternalEventInbox,
    MemoryHumanTaskStore, HUMAN_TASK,
};
use parrot_workflow_runtime::workflow_registry_with_durable_stores;

struct Deployment {
    registry: Arc<SchemaRegistry>,
    output: SchemaDescriptor,
    approved: Value,
    invalid: Value,
}

impl Deployment {
    async fn from_vm() -> Self {
        let mut registry = Registry::new();
        registry
            .scheme(
                "billing.approval/v1",
                &[],
                r#"(import (rnrs))
            '((record (prices (list integer)) (paid bool))
              (map ("paid" #t) ("prices" (7)))
              (map ("paid" #t) ("prices" ("7"))))"#,
            )
            .unwrap();
        let host = registry
            .for_tenant_with_options(
                "tenant",
                parrot_scheme::HostOptions::default()
                    .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
            )
            .unwrap();
        let Datum::List(items, None) = host
            .scope(
                &["billing.approval/v1"],
                Instant::now() + Duration::from_secs(10),
            )
            .unwrap()
            .invoke("billing.approval/v1", Datum::Boolean(false))
            .await
            .unwrap()
        else {
            panic!("expected a schema and two orders")
        };
        let [schema, good, bad] = items.as_slice() else {
            panic!("unexpected approval fixture")
        };
        let compiled = Arc::new(SchemeSchema::from_datum("order", 1, schema).unwrap());
        let mut schemas = SchemaRegistry::default();
        let key = schemas
            .register_validator(compiled.clone(), CompatibilityMode::Exact, vec![])
            .unwrap();
        schemas.freeze(&key).unwrap();
        let approved = from_datum(good).unwrap();
        let invalid = from_datum(bad).unwrap();
        assert_eq!(approved, order(Value::Integer(7)));
        assert_eq!(invalid, order(Value::text("7")));
        Self {
            registry: Arc::new(schemas),
            output: compiled.descriptor().clone(),
            approved,
            invalid,
        }
    }

    fn runtime(&self, app: &str, tasks: Arc<dyn HumanTaskStore>) -> InlineRuntime {
        let mut flow = runtime(Arc::new(ReplaceNode)).flow().clone();
        let node = &mut flow.nodes[0];
        node.kind = HUMAN_TASK.into();
        node.config = Value::Map(BTreeMap::from([
            ("task_id".into(), Value::text("approve")),
            ("assignee".into(), Value::text("reviewer")),
        ]));
        node.output_schema = self.output.clone();
        flow.output_schema = self.output.clone();
        let nodes = workflow_registry_with_durable_stores(
            Arc::new(ReplaceNode),
            Arc::new(MemoryTimerStore::default()),
            Arc::new(MemoryExternalEventInbox::default()),
            tasks,
            Arc::new(MemoryCompensationStack::default()),
        );
        InlineRuntime::new(app, "runtime", flow, nodes)
            .unwrap()
            .with_schema_registry(self.registry.clone())
            .unwrap()
    }

    async fn decide(
        &self,
        app: &str,
        tasks: Arc<dyn HumanTaskStore>,
        cp: Arc<dyn CheckpointStore>,
    ) {
        let runner = self.runtime(app, tasks.clone());
        let result = runner
            .run_with_cancel_and_budget_context_and_checkpoint(
                "order",
                Value::Null,
                &CancellationHandle::new(),
                false,
                BudgetSnapshot::new(10, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant".into(),
                    ..Default::default()
                },
                cp.clone(),
            )
            .await;
        assert!(
            matches!(&result, Err(RuntimeError::Waiting { wait, .. }) if wait.key == "approve"),
            "{result:?}"
        );
        let saved = cp.load("order").await.unwrap().unwrap();
        let initial = tasks.get("approve").await.unwrap().unwrap();
        assert_eq!(initial.version, 0);
        for decision in [
            HumanTaskDecision::Approve {
                output: self.invalid.clone(),
            },
            HumanTaskDecision::Reject {
                output: self.invalid.clone(),
            },
        ] {
            assert!(tasks
                .complete("approve", "tenant", "reviewer", 0, decision)
                .await
                .is_err());
            assert_eq!(tasks.get("approve").await.unwrap().as_ref(), Some(&initial));
            assert!(runner.ready_resolution(&saved).await.unwrap().is_none());
        }
        let approved = tasks
            .complete(
                "approve",
                "tenant",
                "reviewer",
                0,
                HumanTaskDecision::Approve {
                    output: self.approved.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(approved.version, 1);
    }

    async fn recover(
        &self,
        app: &str,
        tasks: Arc<dyn HumanTaskStore>,
        cp: Arc<dyn CheckpointStore>,
    ) {
        let runner = self.runtime(app, tasks);
        let saved = cp.load("order").await.unwrap().unwrap();
        let (op, output) = runner.ready_resolution(&saved).await.unwrap().unwrap();
        assert_eq!(op, "approve");
        assert_eq!(output, self.approved);
        let cancel = CancellationHandle::new();
        assert!(runner
            .resume_from_checkpoint_with_resolution(
                saved.clone(),
                &op,
                order(Value::Integer(8)),
                &cancel,
                false,
                cp.clone(),
            )
            .await
            .is_err());
        assert_eq!(cp.load("order").await.unwrap(), Some(saved.clone()));
        let result = runner
            .resume_from_checkpoint_with_resolution(saved, op, output, &cancel, false, cp.clone())
            .await
            .unwrap();
        assert_eq!(result.output, self.approved);
        assert!(cp.load("order").await.unwrap().unwrap().completed);
    }
}

#[tokio::test]
async fn approved_records_use_deployment_schema_snapshot() {
    let vm = Deployment::from_vm().await;
    let tasks = Arc::new(MemoryHumanTaskStore::default().with_schemas(vm.registry.clone()));
    let cp = Arc::new(MemoryCheckpointStore::default());
    vm.decide("billing", tasks.clone(), cp.clone()).await;
    vm.recover("billing", tasks, cp).await;
}

#[tokio::test]
async fn file_approval_restarts_with_a_new_vm() {
    const ROOT: &str = "PARROT_TEST_VM_APPROVAL";
    if let Some(root) = std::env::var_os(ROOT) {
        let vm = Deployment::from_vm().await;
        let tasks = FileHumanTaskStore::new(&root).with_schemas(vm.registry.clone());
        vm.decide(
            "billing",
            Arc::new(tasks),
            Arc::new(FileCheckpointStore::new(root)),
        )
        .await;
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "schemas::approval::file_approval_restarts_with_a_new_vm",
            "--nocapture",
        ])
        .env(ROOT, root.path())
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let vm = Deployment::from_vm().await;
    let cp = Arc::new(FileCheckpointStore::new(root.path()));
    let waiting = cp.load("order").await.unwrap().unwrap();
    let missing = vm.runtime("billing", Arc::new(FileHumanTaskStore::new(root.path())));
    assert!(missing.ready_resolution(&waiting).await.is_err());
    let tasks = FileHumanTaskStore::new(root.path()).with_schemas(vm.registry.clone());
    vm.recover("billing", Arc::new(tasks), cp).await;
}

#[cfg(feature = "postgres-contracts")]
#[tokio::test]
async fn postgres_approval_restarts_with_a_new_pool_and_vm() {
    use parrot_orchestration_durable::postgres::{
        PostgresAtomicDurableStore, PostgresWorkflowStore,
    };
    use parrot_orchestration_runtime::DurableNamespace;
    let url =
        std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").expect("isolated PostgreSQL required");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let id: String = sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let app = format!("vm-approval-{id}");
    let namespace = DurableNamespace::new(&app, "runtime", "tenant", "order");
    {
        let cp = PostgresAtomicDurableStore::new(pool.clone(), namespace.clone());
        cp.migrate().await.unwrap();
        let vm = Deployment::from_vm().await;
        let tasks = PostgresWorkflowStore::new(cp.clone())
            .unwrap()
            .with_schemas(vm.registry.clone());
        vm.decide(&app, Arc::new(tasks), Arc::new(cp)).await;
    }
    pool.close().await;
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let cp = PostgresAtomicDurableStore::new(pool.clone(), namespace);
    let vm = Deployment::from_vm().await;
    let tasks = PostgresWorkflowStore::new(cp.clone())
        .unwrap()
        .with_schemas(vm.registry.clone());
    vm.recover(&app, Arc::new(tasks), Arc::new(cp)).await;
    pool.close().await;
}
