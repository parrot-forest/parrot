use super::*;
use parrot_orchestration_core::{CompatibilityMode, MediaValue, SchemaRegistry, SchemaValidator};
use parrot_orchestration_runtime::{
    CheckpointStore, DurableRuntime, MemoryCheckpointStore, MemoryIdempotencyStore, MemoryNode,
    RuntimeError,
};
use parrot_orchestration_scheme_adapter::SchemeSchema;

fn attachment() -> OrchestrationValue {
    OrchestrationValue::Media(MediaValue {
        media_type: "audio/ogg".into(),
        uri: None,
        bytes: Some(vec![1, 2, 3]),
        reference: None,
        metadata: BTreeMap::new(),
    })
}

#[test]
fn portable_schema_direct_null_is_not_a_wildcard() {
    let schema = SchemeSchema::compile("attachment", 1, "null").unwrap();
    assert!(schema.validate(&OrchestrationValue::Null).is_ok());
    assert!(schema.validate(&attachment()).is_err());
}

#[test]
fn portable_schema_direct_media_rejects_untyped_values() {
    let schema = SchemeSchema::compile("attachment", 1, "(media)").unwrap();
    assert!(schema.validate(&attachment()).is_ok());
    assert!(schema.validate(&OrchestrationValue::Null).is_err());
}

#[test]
fn portable_schema_registry_rejects_ambiguous_media_source() {
    let mut registry = SchemaRegistry::default();
    let schema = Arc::new(SchemeSchema::compile("attachment", 1, "(media)").unwrap());
    let key = registry
        .register_validator(schema.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    registry.freeze(&key).unwrap();
    let mut value = attachment();
    let OrchestrationValue::Media(item) = &mut value else {
        unreachable!()
    };
    item.uri = Some("media:1".into());
    assert!(registry.validate(schema.descriptor(), &value).is_err());
}

#[test]
fn portable_schema_nested_optional_attachments() {
    let schema =
        SchemeSchema::compile("message", 1, "(record (files (list (one-of media null))))").unwrap();
    let message = |item| {
        OrchestrationValue::Map(BTreeMap::from([(
            "files".into(),
            OrchestrationValue::List(vec![OrchestrationValue::Null, item]),
        )]))
    };
    assert!(schema.validate(&message(attachment())).is_ok());
    assert!(schema
        .validate(&message(OrchestrationValue::List(vec![
            OrchestrationValue::text("media")
        ])))
        .is_err());
    assert!(schema
        .validate(&message(OrchestrationValue::text("null")))
        .is_err());
}

#[test]
fn portable_schema_budget_applies_to_whole_list() {
    let schema = SchemeSchema::compile("payload", 1, "(list text)").unwrap();
    let value = OrchestrationValue::List(vec![OrchestrationValue::text("x".repeat(600_000)); 2]);
    assert!(schema.validate(&value).is_err());
}

#[test]
fn portable_schema_any_can_read_records_without_losing_media_distinctions() {
    let compile = |version, source| SchemeSchema::compile("message", version, source).unwrap();
    let record = compile(1, "(record (amount integer))");
    let any = compile(2, "any");
    assert!(any.accepts_schema(record.descriptor()));
    let media = compile(3, "media");
    let null = compile(4, "null");
    let either = compile(5, "(one-of media null)");
    assert!(!media.accepts_schema(null.descriptor()));
    assert!(!null.accepts_schema(media.descriptor()));
    assert!(either.accepts_schema(media.descriptor()));
    assert!(either.accepts_schema(null.descriptor()));
    assert!(!either.accepts_schema(any.descriptor()));
    assert!(!either.accepts_schema(record.descriptor()));
}

#[test]
fn portable_schema_frozen_union_evolution_preserves_transport_types() {
    let mut schemas = SchemaRegistry::default();
    let mut install = |v, source, mode| {
        let schema = Arc::new(SchemeSchema::compile("attachments", v, source).unwrap());
        let key = schemas.register_validator(schema, mode, vec![]).unwrap();
        schemas.freeze(&key).unwrap();
        key
    };
    let media = install(1, "(list media)", CompatibilityMode::Exact);
    let union = install(2, "(list (one-of null media))", CompatibilityMode::Backward);
    let narrow = install(3, "(list null)", CompatibilityMode::Backward);
    let reverse = install(4, "(list (one-of media null))", CompatibilityMode::Full);
    assert!(schemas.check_compatibility(&media, &union).unwrap());
    assert!(!schemas.check_compatibility(&union, &narrow).unwrap());
    assert!(!schemas.check_compatibility(&media, &narrow).unwrap());
    assert!(schemas.check_compatibility(&union, &reverse).unwrap());
}

#[tokio::test]
async fn portable_schema_vm_multimedia_contract_round_trip() {
    let mut registry = Registry::new();
    registry
        .scheme(
            "message.schema/v1",
            &[],
            "(import (rnrs)) '(record (title text) (files (list (one-of null media))))",
        )
        .unwrap();
    let host = registry
        .for_tenant_with_options(
            "tenant",
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let shape = host
        .scope(
            &["message.schema/v1"],
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap()
        .invoke("message.schema/v1", Datum::Boolean(false))
        .await
        .unwrap();
    let compiled = Arc::new(SchemeSchema::from_datum("message", 1, &shape).unwrap());
    let mut schemas = SchemaRegistry::default();
    let key = schemas
        .register_validator(compiled.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    schemas.freeze(&key).unwrap();
    let image = OrchestrationValue::Media(MediaValue {
        media_type: "image/png".into(),
        uri: Some("media:image".into()),
        bytes: None,
        reference: None,
        metadata: BTreeMap::new(),
    });
    let video = OrchestrationValue::Media(MediaValue {
        media_type: "video/mp4".into(),
        uri: None,
        bytes: None,
        reference: Some(parrot_orchestration_core::MediaReference {
            namespace: "tenant".into(),
            key: "clip".into(),
        }),
        metadata: BTreeMap::new(),
    });
    let message = OrchestrationValue::Map(BTreeMap::from([
        ("title".into(), OrchestrationValue::text("media")),
        (
            "files".into(),
            OrchestrationValue::List(vec![image, video, attachment(), OrchestrationValue::Null]),
        ),
    ]));
    let encoded = parrot_scheme::render_portable_sexpr(&to_datum(&message).unwrap()).unwrap();
    let replay = from_datum(&parrot_scheme::parse_portable_sexpr(&encoded).unwrap()).unwrap();
    assert_eq!(message, replay);
    schemas.validate(compiled.descriptor(), &replay).unwrap();
}

#[test]
fn frozen_scheme_invoice_expression_replays_at_exact_window_end() {
    use parrot_decision_core::{
        Arithmetic, Comparison, ConflictStrategy, DateExpr as D, NumericExpr as N, Predicate as P,
        Rule, RuleSet,
    };
    use parrot_decision_runtime::DecisionNodeExecutor;
    let compiled = Arc::new(
        SchemeSchema::compile("invoice", 1, "(record (amount integer) (at integer))").unwrap(),
    );
    let mut registry = SchemaRegistry::default();
    let key = registry
        .register_validator(compiled.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    registry.freeze(&key).unwrap();
    let rules = RuleSet {
        id: "invoice".into(),
        version: "1".into(),
        input_schema: compiled.descriptor().clone(),
        output_schema: parrot_orchestration_core::SchemaDescriptor::any("out").unwrap(),
        rules: vec![Rule {
            id: "accept".into(),
            priority: 1,
            predicate: P::All(vec![
                P::Numeric {
                    left: N::Binary {
                        op: Arithmetic::Multiply,
                        left: Box::new(N::Path("amount".into())),
                        right: Box::new(N::Integer(2)),
                    },
                    op: Comparison::Equal,
                    right: N::Integer(100),
                },
                P::DateWindow {
                    value: D::Path("at".into()),
                    start: D::Literal("1970-01-01".into()),
                    end: D::UnixMillis(5),
                },
            ]),
            output: OrchestrationValue::Bool(true),
        }],
        default_output: OrchestrationValue::Bool(false),
    };
    let executor =
        DecisionNodeExecutor::new_with_registry(rules.clone(), Arc::new(registry.clone())).unwrap();
    let invoice = |at| {
        parrot_decision_core::object([("amount", OrchestrationValue::Integer(50)), ("at", at)])
    };
    for t in [0, 4, 5] {
        let input = invoice(OrchestrationValue::Integer(t));
        let result = executor.evaluate(&input).unwrap();
        assert_eq!(result.output, OrchestrationValue::Bool(t < 5));
        let strategy = ConflictStrategy::HighestPriority;
        let record = rules
            .record_with_registry(&input, strategy, &registry)
            .unwrap();
        assert_eq!(
            rules
                .replay_with_registry(&record, strategy, &registry)
                .unwrap(),
            result
        );
    }
    assert!(executor
        .evaluate(&invoice(OrchestrationValue::text("1970-01-01")))
        .is_err());
}

fn order(price: OrchestrationValue) -> OrchestrationValue {
    OrchestrationValue::Map(BTreeMap::from([
        ("prices".into(), OrchestrationValue::List(vec![price])),
        ("paid".into(), OrchestrationValue::Bool(true)),
    ]))
}

#[tokio::test]
async fn decision_table_cache_and_replay_share_frozen_order_schema() {
    use parrot_decision_core::{
        CachedDecision, ConflictStrategy, DecisionAuditRecord, DecisionCache, DecisionOutcome,
        DecisionPolicyRegistry, DecisionTable, DecisionTableRow, DefaultInputAdapter,
        InMemoryDecisionCache, InputAdaptationContext, PolicyStatus, RedactionPolicy,
        SchemaChecker,
    };
    use parrot_decision_runtime::DecisionNodeExecutor;
    let compiled = Arc::new(
        SchemeSchema::compile("order", 1, "(record (prices (list integer)) (paid bool))").unwrap(),
    );
    let mut schemas = SchemaRegistry::default();
    let key = schemas
        .register_validator(compiled.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    schemas.freeze(&key).unwrap();
    let good = order(OrchestrationValue::Integer(7));
    let bad = order(OrchestrationValue::text("7"));
    let schema = compiled.descriptor().clone();
    let mut table = DecisionTable {
        id: "orders".into(),
        version: "v1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        columns: vec!["paid".into()],
        rows: vec![DecisionTableRow {
            id: "paid".into(),
            priority: 1,
            values: vec![OrchestrationValue::Bool(true)],
            output: good.clone(),
        }],
        default_output: order(OrchestrationValue::Integer(0)),
    };
    assert!(table.to_ruleset().is_err());
    let executor =
        DecisionNodeExecutor::from_table_with_registry(table.clone(), Arc::new(schemas.clone()))
            .unwrap();
    table.default_output = bad.clone();
    assert!(table.to_ruleset_with_registry(&schemas).is_err());
    let input = executor
        .adapt_input(
            &DefaultInputAdapter,
            good.clone(),
            InputAdaptationContext {
                tenant_id: "shop".into(),
                source: "scheme".into(),
                request_id: "1".into(),
                logical_time: 1,
            },
        )
        .unwrap();
    assert!(executor.evaluate(&bad).is_err());
    let expected = executor.evaluate_input(&input);
    let cache = InMemoryDecisionCache::default();
    let mut forged = expected.clone();
    let DecisionOutcome::Decided { result, .. } = &mut forged else {
        panic!("valid order rejected")
    };
    assert_eq!(result.output, good);
    result.output = bad.clone();
    cache
        .put(
            executor.cache_key(&input, None).unwrap(),
            CachedDecision {
                outcome: forged,
                expires_at: 99,
            },
        )
        .unwrap();
    assert_eq!(
        executor.evaluate_cached(&input, None, &cache, 1, 50),
        expected
    );
    let mut tampered = input.clone();
    tampered.digest.clear();
    assert!(matches!(
        executor.evaluate_input(&tampered),
        DecisionOutcome::Unknown(_)
    ));
    let rules = executor.rules();
    let strategy = ConflictStrategy::FirstMatch;
    let record = rules
        .record_with_registry(&good, strategy, &schemas)
        .unwrap();
    assert_eq!(
        rules
            .replay_with_registry(&record, strategy, &schemas)
            .unwrap()
            .output,
        good
    );
    use parrot_decision_core::{
        DecisionExplanation, DecisionResult, PolicyExample, PolicyRollout, RolloutTarget, RuleMatch,
    };
    let registry = DecisionPolicyRegistry::production();
    let expected = DecisionResult {
        output: good.clone(),
        explanation: DecisionExplanation {
            evaluated_rules: vec!["paid".into()],
            matched: vec![RuleMatch {
                rule_id: "paid".into(),
                priority: 1,
            }],
            policy_version: "v1".into(),
        },
    };
    let mut sample = PolicyExample {
        id: "paid-order".into(),
        input: bad.clone(),
        expected,
    };
    assert!(registry
        .register_verified(
            rules.clone(),
            PolicyStatus::Active,
            strategy,
            &schemas,
            std::slice::from_ref(&sample)
        )
        .is_err());
    assert!(registry.active("orders").is_none());
    sample.input = good.clone();
    let registered = registry
        .register_verified(
            rules.clone(),
            PolicyStatus::Active,
            strategy,
            &schemas,
            &[sample],
        )
        .unwrap();
    let rollout = PolicyRollout {
        policy_id: "orders".into(),
        version: "v1".into(),
        target: RolloutTarget::Tenant("shop".into()),
        salt: "x".into(),
    };
    let selection = registry
        .select("orders", "shop", "checkout", &rollout)
        .unwrap();
    let receipt = registry
        .admit_verified("shop", "checkout", &rollout, &selection)
        .unwrap();
    let approved = DecisionNodeExecutor::from_verified(&receipt);
    assert_eq!(approved.evaluate(&good).unwrap(), record.result);
    assert!(approved.evaluate(&bad).is_err());
    let audit = DecisionAuditRecord::from_evaluation_with_registry(
        "shop",
        "trace",
        &input,
        None,
        rules,
        &good,
        2,
        &RedactionPolicy::default(),
        &schemas,
    )
    .unwrap();
    assert_eq!(registered.digest, audit.policy_digest);
    let checker = SchemaChecker::new(schema.clone(), schema.clone()).with_action_arguments(schema);
    assert!(checker.check_action_registered(&good, &schemas).is_ok());
    assert!(checker.check_action_registered(&bad, &schemas).is_err());
    let runtime = runtime(Arc::new(executor));
    let bound = runtime
        .clone()
        .with_schema_registry(Arc::new(schemas.clone()))
        .unwrap();
    schemas.retire(&key).unwrap();
    assert!(runtime.with_schema_registry(Arc::new(schemas)).is_err());
    assert_eq!(bound.run("order", good.clone()).await.unwrap().output, good);
}

#[tokio::test]
async fn approved_records_use_deployment_schema_snapshot() {
    use parrot_workflow_core::{
        HumanTaskRecord, HumanTaskStatus, HumanTaskStore, MemoryHumanTaskStore,
    };
    use parrot_workflow_runtime::HumanTaskNode;
    let compiled = Arc::new(
        SchemeSchema::compile("order", 1, "(record (prices (list integer)) (paid bool))").unwrap(),
    );
    let mut schemas = SchemaRegistry::default();
    let key = schemas
        .register_validator(compiled.clone(), CompatibilityMode::Exact, vec![])
        .unwrap();
    schemas.freeze(&key).unwrap();
    for (price, accepted) in [
        (OrchestrationValue::Integer(7), true),
        (OrchestrationValue::text("7"), false),
    ] {
        let task = Arc::new(MemoryHumanTaskStore::default());
        task.create(HumanTaskRecord {
            task_id: "approve".into(),
            run_id: "order".into(),
            tenant_id: String::new(),
            assignee: "reviewer".into(),
            candidate_groups: vec![],
            title: "approve".into(),
            input: OrchestrationValue::Null,
            status: HumanTaskStatus::Approved,
            due_unix_ms: None,
            version: 1,
            result: Some(order(price.clone())),
        })
        .await
        .unwrap();
        let mut flow = runtime(Arc::new(MemoryNode::new(|ctx| Ok(ctx.input))))
            .flow()
            .clone();
        flow.nodes[0].output_schema = compiled.descriptor().clone();
        let runner = InlineRuntime::new(
            "billing",
            "runtime",
            flow,
            NodeRegistry::default().with_executor(
                "scheme.node",
                Arc::new(HumanTaskNode {
                    task_id: "approve".into(),
                    store: Some(task),
                }),
            ),
        )
        .unwrap()
        .with_schema_registry(Arc::new(schemas.clone()))
        .unwrap();
        let result = runner.run("order", OrchestrationValue::Null).await;
        if accepted {
            assert_eq!(result.unwrap().output, order(price));
        } else {
            assert!(matches!(result, Err(RuntimeError::NodeFailed { .. })));
        }
    }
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
