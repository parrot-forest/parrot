use super::*;
use parrot_orchestration_core::{NodeRetryPolicy, SideEffectClass as Effect};
use OrchestrationValue as V;

fn contract(id: &str, effect: Effect) -> NodeContract {
    NodeContract {
        implementation_id: id.into(),
        input_schema: schema("in"),
        output_schema: schema("out"),
        config_schema: SchemaDescriptor::native("merchant", 1, SchemaKind::Text).unwrap(),
        required_capabilities: Default::default(),
        execution: ExecutionProfile::Inline,
        effect,
    }
}

fn step(id: &str, version: &str, effect: Effect) -> NodeSpec {
    let mut n = node(id);
    n.version = version.into();
    n.input_schema = schema("in");
    n.output_schema = schema("out");
    n.config = V::text("shop");
    n.with_retry_policy(NodeRetryPolicy {
        effect: Some(effect),
        ..Default::default()
    })
    .unwrap()
}

fn edge() -> TransitionSpec {
    TransitionSpec {
        from: "first".into(),
        to: "next".into(),
        condition: TransitionCondition::Always,
    }
}

fn executor(calls: Arc<AtomicU64>, marker: &str) -> Arc<dyn NodeExecutor> {
    let marker = marker.to_owned();
    Arc::new(MemoryNode::new(move |ctx| {
        calls.fetch_add(1, Ordering::SeqCst);
        let V::Text(v) = ctx.input else {
            panic!("unexpected input")
        };
        Ok(V::text(format!("{v}{marker}")))
    }))
}

#[test]
fn deployment_rejects_registration_drift() {
    let mut catalog = DeploymentCatalog::default();
    let c = contract("payments/1", Effect::ExternalWrite);
    catalog
        .register_executor("replace", "1", c.clone(), Arc::new(ReplaceNode))
        .unwrap();
    let n = step("first", "1", Effect::ExternalWrite);
    for i in 0..10 {
        let mut bad = n.clone();
        match i {
            0 => bad.version = "2".into(),
            1 => bad.version.clear(),
            2 => bad.timeout_ms = Some(0),
            3 => bad.metadata.clear(),
            4 => bad = step("first", "1", Effect::Pure),
            5 => bad.required_capabilities = CapabilitySet::default().grant("pay"),
            6 => bad.input_schema = schema("other"),
            7 => bad.output_schema = schema("other"),
            8 => {
                bad.execution = ExecutionProfile::TokioTask {
                    pool: "other".into(),
                }
            }
            _ => bad.id = "bad id".into(),
        }
        assert!(
            catalog.register_flow(&flow(vec![bad], vec![])).is_err(),
            "case {i}"
        );
    }
    let mut f = flow(vec![n], vec![]);
    catalog.register_flow(&f).unwrap();
    assert!(catalog.register_flow(&f).is_err());
    let rt = InlineRuntime::new("app", "rt", f.clone(), catalog.into_registry()).unwrap();
    f.nodes[0].config = V::text("another shop");
    assert!(rt.deploy_flow(f.clone()).is_err());
    f.version += 1;
    assert!(rt.deploy_flow(f).is_err());
}

#[tokio_orchestration::test]
async fn deployment_exact_versions_never_fall_back() {
    let calls = Arc::new(AtomicU64::new(0));
    let mut catalog = DeploymentCatalog::default();
    for version in ["1", "2"] {
        catalog
            .register_executor(
                "replace",
                version,
                contract(version, Effect::Pure),
                executor(calls.clone(), version),
            )
            .unwrap();
        assert!(catalog
            .register_executor(
                "replace",
                version,
                contract("other", Effect::Pure),
                Arc::new(ReplaceNode)
            )
            .is_err());
    }
    let f = flow(
        vec![
            step("first", "2", Effect::Pure),
            step("next", "1", Effect::Pure),
        ],
        vec![edge()],
    );
    catalog.register_flow(&f).unwrap();
    let mut registry = catalog
        .into_registry()
        .with_executor("replace", Arc::new(ReplaceNode));
    assert!(registry.register("extra", Arc::new(ReplaceNode)).is_err());
    let rt = InlineRuntime::new("a", "r", f, registry).unwrap();
    assert_eq!(
        rt.run("versions", V::text("v")).await.unwrap().output,
        V::text("v21")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio_orchestration::test]
async fn deployment_invalid_late_config_and_missing_operation_block_execution() {
    for effect in [
        Effect::Pure,
        Effect::Idempotent,
        Effect::ExternalWrite,
        Effect::Unknown,
    ] {
        let calls = Arc::new(AtomicU64::new(0));
        let mut catalog = DeploymentCatalog::default();
        catalog
            .register_executor(
                "replace",
                "1",
                contract("billing", effect),
                executor(calls.clone(), "bad"),
            )
            .unwrap();
        let mut next = step("next", "1", effect);
        if effect == Effect::Pure {
            next.config = V::Integer(0);
        }
        let f = flow(vec![step("first", "1", effect), next], vec![edge()]);
        catalog.register_flow(&f).unwrap();
        let rt = InlineRuntime::new("a", "r", f, catalog.into_registry()).unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let error = rt
            .run_with_checkpoint_store(
                "config",
                V::text("v"),
                &CancellationHandle::new(),
                false,
                store,
            )
            .await
            .unwrap_err();
        let expected = if effect == Effect::Pure {
            "configuration"
        } else {
            "missing durable operation id"
        };
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio_orchestration::test]
async fn deployment_write_requires_checkpoint_and_complete_batch_identity() {
    struct Write(Arc<AtomicU64>);
    #[async_trait]
    impl NodeExecutor for Write {
        fn interrupted_operation_id(&self, n: &NodeSpec, ctx: &NodeContext) -> Option<String> {
            (n.id != "missing").then(|| format!("{}:payment", ctx.run_id))
        }

        async fn execute(&self, n: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            ReplaceNode.execute(n, ctx).await
        }
    }
    for sibling in [Some("missing"), Some("duplicate"), None] {
        let calls = Arc::new(AtomicU64::new(0));
        let mut catalog = DeploymentCatalog::default();
        let effect = Effect::ExternalWrite;
        catalog
            .register_executor(
                "replace",
                "1",
                contract("write", effect),
                Arc::new(Write(calls.clone())),
            )
            .unwrap();
        let mut nodes = vec![step("billing", "1", effect)];
        if let Some(id) = sibling {
            nodes.push(step(id, "1", effect));
        }
        let f = flow(nodes, vec![]);
        catalog.register_flow(&f).unwrap();
        let rt = InlineRuntime::new("a", "r", f, catalog.into_registry()).unwrap();
        let events = Arc::new(MemoryEventStore::default());
        let rt = rt.with_event_store(events.clone());
        let result = if sibling.is_some() {
            rt.run_with_checkpoint_store(
                "batch",
                V::Null,
                &CancellationHandle::new(),
                true,
                Arc::new(MemoryCheckpointStore::default()),
            )
            .await
        } else {
            rt.run("single", V::Null).await
        };
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "sibling={sibling:?}, {result:?}"
        );
        assert!(events
            .read("batch")
            .await
            .unwrap()
            .iter()
            .all(|event| !matches!(
                event.kind,
                EventKind::NodeStarted | EventKind::NodeScheduled
            )));
        assert!(matches!(result, Err(RuntimeError::InvalidInput(_))));
    }
}

#[tokio_orchestration::test]
async fn deployment_recovery_pins_pending_nodes_and_application() {
    let calls = Arc::new(AtomicU64::new(0));
    let build = |app: &str, implementation: &str, extra: bool| {
        let mut catalog = DeploymentCatalog::default();
        catalog
            .register_executor(
                "replace",
                "1",
                contract("wait", Effect::Pure),
                Arc::new(WaitOnBothNode),
            )
            .unwrap();
        catalog
            .register_executor(
                "replace",
                "2",
                contract(implementation, Effect::Pure),
                executor(calls.clone(), "!"),
            )
            .unwrap();
        if extra {
            catalog
                .register_executor(
                    "replace",
                    "3",
                    contract("extra", Effect::Pure),
                    Arc::new(ReplaceNode),
                )
                .unwrap();
        }
        let f = flow(
            vec![
                step("first", "1", Effect::Pure),
                step("next", "2", Effect::Pure),
            ],
            vec![edge()],
        );
        catalog.register_flow(&f).unwrap();
        InlineRuntime::new(app, "r", f, catalog.into_registry()).unwrap()
    };
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let rt = build("a", "ship", false);
    assert!(matches!(
        rt.run_with_checkpoint_store("order", V::text("v"), &cancel, false, store.clone())
            .await,
        Err(RuntimeError::Waiting { .. })
    ));
    let cp = store.load("order").await.unwrap().unwrap();
    let mut old = cp.clone();
    old.admission.as_mut().unwrap().deployment_digest = None;
    assert!(rt.validate_checkpoint(&old).is_err());
    for bad in [
        build("other", "ship", false),
        build("a", "replacement", false),
    ] {
        assert!(bad.has_ready_receipt(&cp).await.is_err());
        assert!(bad
            .resume_from_checkpoint_with_resolution(
                cp.clone(),
                "first-wait",
                V::text("v"),
                &cancel,
                false,
                store.clone()
            )
            .await
            .is_err());
        assert_eq!(store.load("order").await.unwrap().as_ref(), Some(&cp));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let result = build("a", "ship", true)
        .resume_from_checkpoint_with_resolution(
            cp,
            "first-wait",
            V::text("v"),
            &cancel,
            false,
            store,
        )
        .await
        .unwrap();
    assert_eq!(result.output, V::text("v!"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
