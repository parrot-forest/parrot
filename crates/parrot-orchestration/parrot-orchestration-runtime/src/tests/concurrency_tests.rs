use super::*;
use tokio_orchestration::sync::Notify;

#[tokio::test]
async fn schema_and_concurrency_pins_compose_independently_of_builder_order() {
    let gate = Arc::new(Gate::default());
    let base = build(&[("call", "provider", 1)], &gate);
    let schema = |revision| {
        let snapshot = SchemaRegistry::default()
            .deployment_snapshot("orders", revision)
            .unwrap();
        Arc::new(
            SchemaRegistry::restore_snapshot(
                snapshot.as_bytes(),
                snapshot.digest(),
                "orders",
                revision,
                |_| unreachable!(),
            )
            .unwrap(),
        )
    };
    let bind = |p, revision| {
        base.clone()
            .with_concurrency(ConcurrencyController::new(p).unwrap())
            .unwrap()
            .with_schema_registry(schema(revision))
            .unwrap()
    };
    let partial = base.clone().with_schema_registry(schema(1)).unwrap();
    assert!(matches!(
        partial.run("unbound", OrchestrationValue::Null).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert!(partial.deploy_flow(partial.flow().clone()).is_err());
    assert_eq!(gate.calls.load(Ordering::SeqCst), 0);
    let runtime = partial
        .with_concurrency(ConcurrencyController::new(policy()).unwrap())
        .unwrap();
    let store = Arc::new(MemoryCheckpointStore::default());
    runtime
        .run_with_checkpoint_store(
            "bound",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            true,
            store.clone(),
        )
        .await
        .unwrap();
    let cp = store.load("bound").await.unwrap().unwrap();
    bind(policy(), 1).validate_checkpoint(&cp).unwrap();
    assert!(bind(policy(), 2).validate_checkpoint(&cp).is_err());
    let mut other = policy();
    other.class_limits.get_mut("provider").unwrap().limit = 2;
    assert!(bind(other, 1).validate_checkpoint(&cp).is_err());
    let mut changed = schema(1);
    Arc::make_mut(&mut changed)
        .register(
            SchemaDescriptor::any("new").unwrap(),
            Default::default(),
            vec![],
        )
        .unwrap();
    assert!(base.with_schema_registry(changed).is_err());
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn changed_limits_cannot_resume_or_weaken_a_checkpoint() {
    let gate = Arc::new(Gate::default());
    let setup = |p| {
        build(&[("call", "provider", 1)], &gate)
            .with_concurrency(ConcurrencyController::new(p).unwrap())
            .unwrap()
    };
    let rt = setup(policy());
    let store = Arc::new(MemoryCheckpointStore::default());
    rt.run_with_checkpoint_store(
        "saved",
        OrchestrationValue::Null,
        &CancellationHandle::new(),
        true,
        store.clone(),
    )
    .await
    .unwrap();
    let cp = store.load("saved").await.unwrap().unwrap();
    setup(policy()).validate_checkpoint(&cp).unwrap();
    rt.deploy_flow(rt.flow().clone())
        .unwrap()
        .validate_checkpoint(&cp)
        .unwrap();
    let mut p = policy();
    p.class_limits.get_mut("provider").unwrap().limit = 2;
    assert!(setup(p).validate_checkpoint(&cp).is_err());
    assert!(build(&[("call", "provider", 1)], &gate)
        .validate_checkpoint(&cp)
        .is_err());
    assert!(rt.validate_production("tenant").await.is_err());
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn tenant_and_runtime_isolation_share_only_the_intended_scopes() {
    for same_runtime in [true, false] {
        let gate = Arc::new(Gate::default());
        let mut p = policy();
        p.class_limits.get_mut("provider").unwrap().limit = 4;
        if same_runtime {
            p.per_tenant_limit = 1;
        } else {
            p.per_runtime_limit = 1;
        }
        let c = ConcurrencyController::new(p).unwrap();
        let start = |tenant: &'static str, runtime: &str, id: &'static str| {
            let mut rt = build(&[("hold", "provider", 1)], &gate);
            rt.runtime_id = runtime.into();
            let rt = rt.with_concurrency(c.clone()).unwrap();
            tokio_orchestration::spawn(async move {
                rt.run_with_cancel_and_budget_context(
                    id,
                    OrchestrationValue::Null,
                    &CancellationHandle::new(),
                    true,
                    BudgetSnapshot::new(10, 5000),
                    RunContextOverrides {
                        tenant_id: tenant.into(),
                        ..Default::default()
                    },
                )
                .await
            })
        };
        let a = start("one", "r1", "a");
        gate.entered.notified().await;
        let b = start("one", "r1", "b");
        observe(&c, 1, 1).await;
        let d = if same_runtime {
            start("two", "r1", "c")
        } else {
            start("one", "r2", "c")
        };
        observe(&c, 2, 1).await;
        for handle in [&a, &b, &d] {
            handle.abort();
        }
        for handle in [a, b, d] {
            assert!(handle.await.unwrap_err().is_cancelled());
        }
        assert_eq!(c.usage(), ConcurrencyUsage::default());
    }
}

fn policy() -> ConcurrencyPolicy {
    let class = |priority| ClassPolicy {
        limit: 1,
        queue_capacity: 8,
        queue_timeout_ms: 5000,
        priority,
    };
    ConcurrencyPolicy {
        global_limit: 4,
        per_runtime_limit: 4,
        per_tenant_limit: 4,
        per_run_limit: 4,
        queue_capacity: 8,
        class_limits: BTreeMap::from([("cpu".into(), class(0)), ("provider".into(), class(1))]),
    }
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
    calls: AtomicU64,
}
#[async_trait]
impl NodeExecutor for Gate {
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        ResourceCost {
            external_calls: 1,
            ..Default::default()
        }
    }
    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if node.id.starts_with("hold") {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(NodeOutcome::Completed {
            output: ctx.input,
            state_patch: None,
        })
    }
}

fn build(nodes: &[(&str, &str, u32)], gate: &Arc<Gate>) -> InlineRuntime {
    let nodes = nodes
        .iter()
        .map(|(name, class, units)| node(name).with_resource(*class, *units).unwrap())
        .collect();
    InlineRuntime::new(
        "app",
        "runtime",
        flow(nodes, vec![]),
        NodeRegistry::default().with_executor("replace", gate.clone()),
    )
    .unwrap()
}
async fn observe(controller: &ConcurrencyController, active: u32, waiting: usize) {
    tokio_orchestration::time::timeout(Duration::from_secs(2), async {
        loop {
            let seen = controller.usage();
            if seen.active_units == active && seen.queued_nodes == waiting {
                return;
            }
            tokio_orchestration::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("usage: {:?}", controller.usage()));
}

#[test]
fn graph_admission_rejects_unknown_classes_invalid_bounds_and_implicit_joins() {
    assert!(node("x").with_resource("", 1).is_err());
    assert!(node("x").with_resource("cpu", 0).is_err());
    let mut p = policy();
    p.global_limit = 0;
    assert!(ConcurrencyController::new(p).is_err());
    let c = ConcurrencyController::new(policy()).unwrap();
    let gate = Arc::new(Gate::default());
    assert!(build(&[("a", "cpu", 2)], &gate)
        .with_concurrency(c.clone())
        .is_err());
    assert!(build(&[("a", "gpu", 1)], &gate)
        .with_concurrency(c.clone())
        .is_err());
    let rt = build(&[("a", "cpu", 1), ("b", "provider", 1)], &gate);
    assert!(rt.validate_production_graph().is_err());
    let rt = rt.with_concurrency(c).unwrap();
    rt.validate_production_graph().unwrap();
    let mut graph = rt.flow().clone();
    graph.nodes.push(node("j").with_resource("cpu", 1).unwrap());
    for id in ["a", "b"] {
        graph.transitions.push(TransitionSpec {
            from: id.into(),
            to: "j".into(),
            condition: TransitionCondition::Always,
        });
    }
    assert!(rt
        .deploy_flow(graph.clone())
        .unwrap()
        .validate_production_graph()
        .is_err());
    graph.nodes[2] = graph.nodes[2]
        .clone()
        .with_join_policy(parrot_orchestration_core::JoinPolicy::All)
        .unwrap();
    rt.deploy_flow(graph)
        .unwrap()
        .validate_production_graph()
        .unwrap();
}

#[tokio::test]
async fn blocked_provider_does_not_occupy_cpu_or_the_other_run_slot() {
    let gate = Arc::new(Gate::default());
    let c = ConcurrencyController::new(policy()).unwrap();
    let rt = build(
        &[
            ("hold", "provider", 1),
            ("wait", "provider", 1),
            ("work", "cpu", 1),
        ],
        &gate,
    )
    .with_concurrency(c.clone())
    .unwrap();
    let running = tokio_orchestration::spawn(async move {
        rt.run_with_cancel_and_budget(
            "order",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            true,
            BudgetSnapshot {
                max_concurrency: 2,
                ..BudgetSnapshot::new(10, 5000)
            },
        )
        .await
    });
    observe(&c, 1, 1).await;
    assert_eq!(gate.calls.load(Ordering::SeqCst), 2);
    gate.release.notify_one();
    assert_eq!(running.await.unwrap().unwrap().steps, 3);
    assert_eq!(c.usage(), ConcurrencyUsage::default());
}

fn launch(
    rt: InlineRuntime,
    run: &'static str,
    token: CancellationHandle,
) -> tokio_orchestration::task::JoinHandle<Result<RunResult, RuntimeError>> {
    tokio_orchestration::spawn(async move {
        rt.run_with_checkpoint_store(
            run,
            OrchestrationValue::Null,
            &token,
            true,
            Arc::new(MemoryCheckpointStore::default()),
        )
        .await
    })
}

#[tokio::test]
async fn cancel_and_drop_release_queued_and_granted_units() {
    let gate = Arc::new(Gate::default());
    let controller = ConcurrencyController::new(policy()).unwrap();
    let rt = build(&[("hold", "provider", 1)], &gate)
        .with_concurrency(controller.clone())
        .unwrap();
    let first = launch(rt.clone(), "first", CancellationHandle::new());
    gate.entered.notified().await;
    let cancel = CancellationHandle::new();
    let second = launch(rt.clone(), "second", cancel.clone());
    observe(&controller, 1, 1).await;
    cancel.cancel();
    assert!(matches!(
        second.await.unwrap(),
        Err(RuntimeError::Cancelled(_))
    ));
    observe(&controller, 1, 0).await;
    let third = launch(rt.clone(), "third", CancellationHandle::new());
    observe(&controller, 1, 1).await;
    third.abort();
    assert!(third.await.unwrap_err().is_cancelled());
    observe(&controller, 1, 0).await;
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
    let next = launch(rt, "next", CancellationHandle::new());
    observe(&controller, 1, 1).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    gate.entered.notified().await;
    gate.release.notify_one();
    next.await.unwrap().unwrap();
    assert_eq!(gate.calls.load(Ordering::SeqCst), 2);
    assert_eq!(controller.usage(), ConcurrencyUsage::default());
}

#[tokio::test]
async fn saturation_rejects_the_entire_ready_set_and_rolls_back_tickets() {
    for global in [true, false] {
        let gate = Arc::new(Gate::default());
        let mut p = policy();
        if global {
            p.queue_capacity = 0;
        } else {
            p.class_limits.get_mut("provider").unwrap().queue_capacity = 0;
        }
        let c = ConcurrencyController::new(p).unwrap();
        let holder = launch(
            build(&[("hold", "provider", 1)], &gate)
                .with_concurrency(c.clone())
                .unwrap(),
            "busy",
            CancellationHandle::new(),
        );
        gate.entered.notified().await;
        let rt = build(&[("local", "cpu", 1), ("call", "provider", 1)], &gate)
            .with_concurrency(c.clone())
            .unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let err = rt
            .run_with_checkpoint_store(
                "over",
                OrchestrationValue::Null,
                &token,
                true,
                store.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, RuntimeError::Backpressure { .. }));
        let cp = store.load("over").await.unwrap().unwrap();
        assert!(!cp
            .events
            .iter()
            .any(|e| matches!(e.kind, EventKind::NodeScheduled | EventKind::NodeStarted)));
        assert_eq!(
            cp.admission
                .as_ref()
                .unwrap()
                .budget
                .consumed_external_calls,
            0
        );
        assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
        assert!(matches!(
            rt.resume_from_checkpoint(cp, &token, true, store).await,
            Err(RuntimeError::Backpressure { .. })
        ));
        assert_eq!(
            c.usage().class_units,
            BTreeMap::from([("provider".into(), 1)])
        );
        gate.release.notify_one();
        holder.await.unwrap().unwrap();
        assert_eq!(c.usage(), ConcurrencyUsage::default());
    }
}

#[tokio::test]
async fn queue_expiry_returns_reservation_and_never_calls_handler() {
    let gate = Arc::new(Gate::default());
    let mut p = policy();
    p.class_limits.get_mut("provider").unwrap().queue_timeout_ms = 80;
    let c = ConcurrencyController::new(p).unwrap();
    let rt = build(&[("hold", "provider", 1)], &gate)
        .with_concurrency(c.clone())
        .unwrap();
    let holder = launch(rt.clone(), "busy", CancellationHandle::new());
    gate.entered.notified().await;
    let store = Arc::new(MemoryCheckpointStore::default());
    let err = rt
        .run_with_checkpoint_store(
            "expire",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            true,
            store.clone(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, RuntimeError::Backpressure { .. }));
    let cp = store.load("expire").await.unwrap().unwrap();
    assert_eq!(
        cp.admission
            .as_ref()
            .unwrap()
            .budget
            .consumed_external_calls,
        0
    );
    assert_eq!(cp.steps, 0);
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
    assert_eq!(c.usage().queued_nodes, 0);
    gate.release.notify_one();
    holder.await.unwrap().unwrap();
    assert_eq!(c.usage(), ConcurrencyUsage::default());
}

#[tokio::test]
async fn weighted_global_runtime_tenant_run_and_class_limits_apply_independently() {
    for scope in ["global", "runtime", "tenant", "run", "class", "parent"] {
        let gate = Arc::new(Gate::default());
        let mut p = policy();
        p.class_limits.get_mut("provider").unwrap().limit = 4;
        match scope {
            "global" => p.global_limit = 3,
            "runtime" => p.per_runtime_limit = 3,
            "tenant" => p.per_tenant_limit = 3,
            "run" => p.per_run_limit = 3,
            "class" => p.class_limits.get_mut("provider").unwrap().limit = 3,
            _ => {}
        }
        let c = ConcurrencyController::new(p).unwrap();
        let rt = build(
            &[("hold-a", "provider", 2), ("hold-b", "provider", 2)],
            &gate,
        )
        .with_concurrency(c.clone())
        .unwrap();
        let width = if scope == "parent" { 3 } else { 4 };
        let task = tokio_orchestration::spawn(async move {
            rt.run_with_cancel_and_budget(
                "width",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                true,
                BudgetSnapshot {
                    max_concurrency: width,
                    ..BudgetSnapshot::new(10, 5000)
                },
            )
            .await
        });
        gate.entered.notified().await;
        observe(&c, 2, 1).await;
        assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
        gate.release.notify_one();
        gate.entered.notified().await;
        observe(&c, 2, 0).await;
        gate.release.notify_one();
        task.await.unwrap().unwrap();
        assert_eq!(c.usage(), ConcurrencyUsage::default());
    }
}

#[tokio::test]
async fn queued_cpu_has_priority_when_global_capacity_returns() {
    let gate = Arc::new(Gate::default());
    let mut p = policy();
    p.global_limit = 1;
    let c = ConcurrencyController::new(p).unwrap();
    let provider = build(&[("hold", "provider", 1)], &gate)
        .with_concurrency(c.clone())
        .unwrap();
    let cpu = build(&[("hold-cpu", "cpu", 1)], &gate)
        .with_concurrency(c.clone())
        .unwrap();
    let first = launch(provider.clone(), "first", CancellationHandle::new());
    gate.entered.notified().await;
    let second = launch(provider, "second", CancellationHandle::new());
    observe(&c, 1, 1).await;
    let third = launch(cpu, "third", CancellationHandle::new());
    observe(&c, 1, 2).await;
    gate.release.notify_one();
    first.await.unwrap().unwrap();
    gate.entered.notified().await;
    assert_eq!(c.usage().class_units, BTreeMap::from([("cpu".into(), 1)]));
    gate.release.notify_one();
    third.await.unwrap().unwrap();
    gate.entered.notified().await;
    gate.release.notify_one();
    second.await.unwrap().unwrap();
    assert_eq!(c.usage(), ConcurrencyUsage::default());
}
