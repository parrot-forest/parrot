use super::*;
use parrot_orchestration_core::{CompatibilityMode, SchemaRegistry};
use parrot_orchestration_runtime::{
    CheckpointStore, DurableRuntime, MemoryCheckpointStore, MemoryIdempotencyStore, MemoryNode,
    RuntimeError,
};
use parrot_orchestration_scheme_adapter::SchemeSchema;

fn order(price: OrchestrationValue) -> OrchestrationValue {
    OrchestrationValue::Map(BTreeMap::from([
        ("prices".into(), OrchestrationValue::List(vec![price])),
        ("paid".into(), OrchestrationValue::Bool(true)),
    ]))
}

#[tokio::test]
async fn vm_authored_schema_checks_records_before_execution_and_replay() {
    let mut registry = Registry::new();
    registry
        .scheme(
            "billing.schema/v1",
            &[],
            "(import (rnrs)) '(record (prices (list integer)) (paid bool))",
        )
        .unwrap();
    let host = registry
        .for_tenant_with_options(
            "tenant",
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let datum = host
        .scope(
            &["billing.schema/v1"],
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap()
        .invoke("billing.schema/v1", Datum::Boolean(false))
        .await
        .unwrap();
    let compiled = Arc::new(SchemeSchema::from_datum("order", 1, &datum).unwrap());
    let schema = compiled.descriptor().clone();
    let mut schemas = SchemaRegistry::default();
    let key = schemas
        .register_validator(compiled.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    assert!(schemas.admit(&schema).is_err());
    assert!(schemas
        .register_validator(compiled, CompatibilityMode::Exact, vec![])
        .is_err());
    schemas.freeze(&key).unwrap();
    let good = order(OrchestrationValue::Integer(5));
    let bad = order(OrchestrationValue::text("5"));
    assert!(schema.validate(&good).is_err());
    assert!(schemas.validate(&schema, &good).is_ok());
    assert!(schemas.validate(&schema, &bad).is_err());
    let forged = SchemeSchema::compile("order", 1, "(any)").unwrap();
    assert!(schemas.admit(forged.descriptor()).is_err());
    let mut flow = runtime(Arc::new(MemoryNode::new(|ctx| Ok(ctx.input))))
        .flow()
        .clone();
    flow.input_schema = schema.clone();
    flow.state_schema = schema.clone();
    flow.output_schema = schema.clone();
    flow.nodes[0].input_schema = schema.clone();
    flow.nodes[0].output_schema = schema;
    let runtime = InlineRuntime::new(
        "billing",
        "test",
        flow,
        NodeRegistry::default().with_executor(
            "scheme.node",
            Arc::new(MemoryNode::new(|ctx| Ok(ctx.input))),
        ),
    )
    .unwrap()
    .with_schema_registry(Arc::new(schemas))
    .unwrap();
    assert!(matches!(
        runtime.run("invalid", bad.clone()).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    let checkpoints = Arc::new(MemoryCheckpointStore::default());
    let durable = DurableRuntime::new(
        runtime,
        checkpoints.clone(),
        Arc::new(MemoryIdempotencyStore::default()),
    );
    let result = durable.run("key", "run", good.clone()).await.unwrap();
    assert_eq!(result.output, good);
    let mut cp = checkpoints.load("run").await.unwrap().unwrap();
    cp.output = Some(bad);
    checkpoints.save(cp).await.unwrap();
    assert!(matches!(
        durable.run("key", "run", good).await,
        Err(RuntimeError::InvalidInput(_))
    ));
}

#[test]
fn compatibility_and_reference_lifecycle_are_checked_by_digest() {
    use CompatibilityMode::*;
    let mut registry = SchemaRegistry::default();
    let mut install = |version, source, mode| {
        let compiled = SchemeSchema::compile("price", version, source).unwrap();
        let key = registry
            .register_validator(Arc::new(compiled), mode, vec![])
            .unwrap();
        registry.freeze(&key).unwrap();
        key
    };
    let integer = install(1, "(integer)", Exact);
    let number = install(2, "(number)", Backward);
    let narrow = install(3, "(integer)", Forward);
    let full = install(4, "(number)", Full);
    let equivalent = install(5, "  (integer) ", Exact);
    assert!(registry.check_compatibility(&integer, &number).unwrap());
    assert!(registry.check_compatibility(&number, &narrow).unwrap());
    assert!(!registry.check_compatibility(&integer, &full).unwrap());
    assert!(registry.check_compatibility(&number, &full).unwrap());
    assert!(registry.check_compatibility(&integer, &equivalent).unwrap());
    let mut invalid = integer.clone();
    invalid.digest[2] ^= 1;
    assert!(registry
        .register(schema("order"), Exact, vec![invalid.clone()])
        .is_err());
    let parent = registry
        .register(schema("order"), Exact, vec![integer.clone()])
        .unwrap();
    registry.freeze(&parent).unwrap();
    assert!(registry.resolve_reference(&parent, &integer).is_ok());
    assert!(registry.resolve_reference(&parent, &number).is_err());
    assert!(registry.retire(&integer).is_err());
    registry.retire(&parent).unwrap();
    registry.retire(&integer).unwrap();
    assert!(registry.freeze(&integer).is_err());
}

#[test]
fn invalid_scheme_source_and_record_spoofing_are_rejected() {
    for text in [
        "(eval bad)",
        "(list)",
        "(one-of)",
        "(integer) (text)",
        "(record (x bool) (x text))",
        "(record (x . bool))",
    ] {
        assert!(SchemeSchema::compile("id", 1, text).is_err(), "{text}");
    }
    let compiled =
        Arc::new(SchemeSchema::compile("order", 1, "(record (paid (one-of text bool)))").unwrap());
    let mut registry = SchemaRegistry::default();
    let identity = registry
        .register_validator(compiled.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    registry.freeze(&identity).unwrap();
    for wrong in [
        OrchestrationValue::Map(Default::default()),
        order(OrchestrationValue::Integer(5)),
        OrchestrationValue::List(vec![OrchestrationValue::List(vec![
            OrchestrationValue::text("paid"),
            OrchestrationValue::Bool(true),
        ])]),
    ] {
        assert!(registry.validate(compiled.descriptor(), &wrong).is_err());
    }
}

#[tokio::test]
async fn migration_uses_only_its_own_workflow_and_target_scheme_schema() {
    use parrot_orchestration_runtime::{CheckpointStatus, RunCheckpoint};
    use parrot_workflow_runtime::{
        WorkflowCheckpointMigration, WorkflowRuntime, WorkflowVersionRegistry,
    };
    struct Change(bool);
    impl WorkflowCheckpointMigration for Change {
        fn source_version(&self) -> u64 {
            1
        }
        fn target_version(&self) -> u64 {
            2
        }
        fn migrate(&self, mut cp: RunCheckpoint) -> Result<RunCheckpoint, String> {
            cp.flow_version = 2;
            if self.0 {
                cp.state.value = order(OrchestrationValue::Integer(1));
            }
            Ok(cp)
        }
    }
    let versions = WorkflowVersionRegistry::new();
    let target = Arc::new(
        SchemeSchema::compile("order", 2, "(record (prices (list integer)) (paid bool))").unwrap(),
    );
    let mut schemas = SchemaRegistry::default();
    let id = schemas
        .register_validator(target.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    schemas.freeze(&id).unwrap();
    let schemas = Arc::new(schemas);
    for name in ["payments", "returns"] {
        for version in 1..=2 {
            let mut flow = runtime(Arc::new(MemoryNode::new(|ctx| Ok(ctx.input))))
                .flow()
                .clone();
            flow.id = name.into();
            flow.version = version;
            if version == 2 {
                flow.state_schema = target.descriptor().clone();
            }
            let definition = parrot_workflow_core::WorkflowDefinition {
                id: name.into(),
                version,
                flow,
                activities: vec![],
                timers: vec![],
                wait_events: vec![],
                human_tasks: vec![],
                subflows: vec![],
                compensation: Default::default(),
            };
            let deployed = WorkflowRuntime::new(definition, NodeRegistry::default())
                .unwrap()
                .with_schema_registry(schemas.clone())
                .unwrap();
            versions.register(Arc::new(deployed)).await.unwrap();
        }
    }
    let mut cp = RunCheckpoint {
        admission: None,
        run_id: "run".into(),
        flow_id: "returns".into(),
        flow_version: 1,
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        checkpoint_version: 6,
        fencing_token: 12,
        output: None,
        steps: 0,
        completed: false,
        input: Some(OrchestrationValue::Null),
        pending: Default::default(),
        completed_nodes: Default::default(),
        terminal: vec![],
        events: vec![],
        active_nodes: vec![],
        status: CheckpointStatus::Paused,
    };
    versions
        .register_migration(Arc::new(Change(true)))
        .await
        .unwrap();
    versions
        .register_migration_for("payments", Arc::new(Change(true)))
        .await
        .unwrap();
    assert!(versions.migrate_checkpoint(cp.clone(), 2).await.is_err());
    versions
        .register_migration_for("returns", Arc::new(Change(false)))
        .await
        .unwrap();
    assert!(versions.migrate_checkpoint(cp.clone(), 2).await.is_err());
    assert_eq!(cp.state.value, OrchestrationValue::Null);
    cp.flow_id = "payments".into();
    let mut missing = cp.clone();
    missing
        .pending
        .insert("unmapped".into(), vec![OrchestrationValue::Null]);
    assert!(versions.migrate_checkpoint(missing, 2).await.is_err());
    let checked = versions.migrate_checkpoint(cp, 2).await.unwrap();
    assert_eq!(checked.flow_version, 2);
    assert_eq!(checked.state.value, order(OrchestrationValue::Integer(1)));
}
