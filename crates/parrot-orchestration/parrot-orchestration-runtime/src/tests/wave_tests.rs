use super::*;

#[derive(Clone, Default)]
struct Meter {
    calls: Arc<AtomicU64>,
    quotes: Arc<AtomicU64>,
    child: bool,
    inspect: Option<Arc<MemoryCheckpointStore>>,
}

#[async_trait]
impl NodeExecutor for Meter {
    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        self.child
            .then(|| Arc::new(self.clone()) as Arc<dyn NodeExecutor>)
    }
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        self.quotes.fetch_add(1, Ordering::SeqCst);
        ResourceCost {
            external_calls: 1,
            bytes: 4,
            cost_micros: 3,
        }
    }
    async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        if let Some(store) = &self.inspect {
            let cp = store.load(&ctx.run_id).await.unwrap().unwrap();
            let saved = cp.admission.as_ref().unwrap();
            assert_eq!(cp.active_nodes.len(), 3);
            assert_eq!(saved.budget.consumed_external_calls, 3);
            assert_eq!(saved.budget.consumed_cost_micros, 9);
            assert_eq!(saved.budget.consumed_bytes, 12);
            assert_eq!(saved.dispatch_revisions.len(), 3);
            for job in &cp.active_nodes {
                assert_eq!(
                    saved.dispatch_revisions[&job.context.step_id],
                    cp.checkpoint_version
                );
            }
            assert!(cp.active_nodes.iter().any(|a| a.context == ctx));
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(NodeOutcome::Completed {
            output: ctx.input,
            state_patch: None,
        })
    }
}

fn limits(width: u32) -> BudgetSnapshot {
    BudgetSnapshot {
        max_concurrency: width,
        max_bytes: 12,
        max_external_calls: 3,
        max_cost_micros: 9,
        ..BudgetSnapshot::new(8, 5000)
    }
}

#[tokio::test]
async fn dispatch_width_one_still_saves_all_reservations_in_one_revision() {
    let store = Arc::new(MemoryCheckpointStore::default());
    let meter = Meter {
        inspect: Some(store.clone()),
        ..Default::default()
    };
    runtime(&meter, 0)
        .run_with_cancel_and_budget_context_and_checkpoint(
            "saved",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            true,
            limits(1),
            Default::default(),
            store,
        )
        .await
        .unwrap();
    assert_eq!(meter.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn denied_join_and_loop_leave_replayable_pending_state() {
    use parrot_orchestration_core::{JoinPolicy, LoopPolicy};
    for looped in [false, true] {
        let mut end = node("join");
        end.metadata
            .insert("parrot.budget.bytes".into(), OrchestrationValue::Integer(5));
        let edge = |from: &str| TransitionSpec {
            from: from.into(),
            to: "join".into(),
            condition: TransitionCondition::Always,
        };
        let mut edges = vec![edge("a"), edge("b")];
        end = if looped {
            edges.push(edge("join"));
            end.with_loop_policy(LoopPolicy {
                max_iterations: 1,
                counter_key: "round".into(),
                allow_reentry: false,
            })
            .unwrap()
        } else {
            end.with_join_policy(JoinPolicy::Any).unwrap()
        };
        let mut graph = flow(vec![node("a"), node("b"), end], edges);
        graph.policies.allow_cycles = looped;
        let meter = Arc::new(Meter::default());
        let rt = InlineRuntime::new(
            "app",
            "runtime",
            graph,
            NodeRegistry::default().with_executor("replace", meter.clone()),
        )
        .unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let err = rt
            .run_with_cancel_and_budget_context_and_checkpoint(
                "replay",
                OrchestrationValue::Null,
                &token,
                true,
                limits(2),
                Default::default(),
                store.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            RuntimeError::ResourceExhausted {
                resource: "bytes",
                ..
            }
        ));
        let cp = store.load("replay").await.unwrap().unwrap();
        assert_eq!(cp.steps, 2);
        assert!(cp.pending.contains_key("join"));
        rt.validate_checkpoint(&cp).unwrap();
        let mut reduced = cp.clone();
        let history = std::mem::take(&mut reduced.events);
        let mut index = crate::RecoveryHistory::new(&rt, &reduced).unwrap();
        for event in history {
            index.push(event).unwrap();
        }
        let view = index.finish(&mut reduced, cp.events.len()).unwrap();
        assert!(reduced.events.len() < cp.events.len());
        if looped {
            reduced
                .admission
                .as_mut()
                .unwrap()
                .loops
                .as_mut()
                .unwrap()
                .iterations
                .insert("round".into(), 1);
        } else {
            reduced.pending.get_mut("join").unwrap()[0] = OrchestrationValue::text("forged");
        }
        assert!(view.validate_checkpoint(&reduced).is_err());
        let replay = rt
            .resume_from_checkpoint(cp, &token, true, store)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), replay.to_string());
        assert_eq!(meter.calls.load(Ordering::SeqCst), 2);
    }
}

fn runtime(meter: &Meter, children: usize) -> InlineRuntime {
    let mut nodes = vec![node("a"), node("b"), node("c")];
    for n in nodes.iter_mut().take(children) {
        n.kind = "child".into();
    }
    InlineRuntime::new(
        "app",
        "runtime",
        flow(nodes, vec![]),
        NodeRegistry::default()
            .with_executor("replace", Arc::new(meter.clone()))
            .with_executor(
                "child",
                Arc::new(Meter {
                    child: true,
                    ..meter.clone()
                }),
            ),
    )
    .unwrap()
}

async fn denied(width: u32, resource: &str) {
    let meter = Meter::default();
    let store = Arc::new(MemoryCheckpointStore::default());
    let mut budget = limits(width);
    let mut children = 0;
    match resource {
        "external_calls" => budget.consumed_external_calls = 1,
        "cost_micros" => budget.consumed_cost_micros = 1,
        "bytes" => budget.consumed_bytes = 1,
        "steps" => {
            budget.max_steps = 4;
            children = 2;
        }
        _ => unreachable!(),
    }
    let rt = runtime(&meter, children);
    let token = CancellationHandle::new();
    let error = rt
        .run_with_cancel_and_budget_context_and_checkpoint(
            "denied",
            OrchestrationValue::Null,
            &token,
            true,
            budget.clone(),
            Default::default(),
            store.clone(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        meter.calls.load(Ordering::SeqCst),
        0,
        "width={width} resource={resource}: {error:?}"
    );
    if resource == "steps" {
        assert!(matches!(error, RuntimeError::StepBudgetExceeded));
    } else {
        assert!(matches!(&error, RuntimeError::ResourceExhausted{resource:r,..} if *r==resource));
    }
    let cp = store.load("denied").await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
    assert!(cp.active_nodes.is_empty());
    assert_eq!(cp.steps, 0);
    assert!(!cp
        .events
        .iter()
        .any(|e| matches!(e.kind, EventKind::NodeScheduled | EventKind::NodeStarted)));
    let saved = cp.admission.as_ref().unwrap();
    assert_eq!(
        saved.budget.consumed_external_calls,
        budget.consumed_external_calls
    );
    assert_eq!(saved.budget.consumed_bytes, budget.consumed_bytes);
    assert_eq!(
        saved.budget.consumed_cost_micros,
        budget.consumed_cost_micros
    );
    assert!(saved.child_reservations.is_empty());
    rt.validate_checkpoint(&cp).unwrap();
    let replay = rt
        .resume_from_checkpoint(cp, &token, true, store)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), replay.to_string());
    assert_eq!(meter.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn all_siblings_denied_before_any_external_call() {
    for width in [3, 2, 1] {
        denied(width, "external_calls").await;
    }
}
#[tokio::test]
async fn later_chunk_cannot_partially_spend_bytes_or_cost() {
    for resource in ["bytes", "cost_micros"] {
        for width in [1, 2, 3] {
            denied(width, resource).await;
        }
    }
}
#[tokio::test]
async fn child_step_exhaustion_does_not_dispatch_a_sibling() {
    for width in [1, 2, 3] {
        denied(width, "steps").await;
    }
}
#[tokio::test]
async fn automatic_child_shares_preserve_later_minima_and_quote_once() {
    for width in [1, 2, 3] {
        let meter = Meter::default();
        let result = runtime(&meter, 1)
            .run_with_cancel_and_budget(
                "exact",
                OrchestrationValue::Null,
                &CancellationHandle::new(),
                true,
                limits(width),
            )
            .await
            .unwrap();
        assert_eq!(result.steps, 8);
        assert_eq!(meter.calls.load(Ordering::SeqCst), 3);
        assert_eq!(meter.quotes.load(Ordering::SeqCst), 3);
    }
}
