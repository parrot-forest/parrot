use super::*;
use parrot_orchestration_runtime::ResourceCost;

struct Charge {
    calls: AtomicUsize,
    cost: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for Charge {
    fn interrupted_operation_id(&self, n: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some(format!("pay-{}", n.id))
    }
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        ResourceCost {
            cost_micros: 40,
            bytes: 60,
            external_calls: 3,
        }
    }
    async fn execute(&self, n: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(NodeOutcome::Unknown {
            operation_id: format!("pay-{}", n.id),
            reason: "lost ack".into(),
        })
    }
    async fn resolution_proof(
        &self,
        n: &NodeSpec,
        _: &NodeContext,
        op: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        assert_eq!(op, format!("pay-{}", n.id));
        let cost = self.cost.load(Ordering::SeqCst);
        if cost == 0 {
            return Ok(ResolutionProof::Pending);
        }
        let usage = ResourceCost {
            cost_micros: cost as u64,
            bytes: 11,
            external_calls: 1,
        };
        Ok(match n.config {
            V::Text(ref mode) if mode == "failed" => ResolutionProof::Stopped {
                cause: ResolutionStop::Failed("declined".into()),
                metering: Some((usage, 0)),
            },
            V::Text(ref mode) if mode == "cancel" => ResolutionProof::Stopped {
                cause: ResolutionStop::Cancelled,
                metering: Some((usage, 0)),
            },
            _ => ResolutionProof::Metered {
                output: V::text("paid"),
                usage,
                steps: 0,
            },
        })
    }
}

fn runtime(node: &Arc<Charge>, mode: &str, parallel: bool) -> InlineRuntime {
    let mut flow = graph(mode, Policy::MarkUnknown);
    flow.nodes
        .retain(|n| n.id == "b" || (parallel && n.id == "a"));
    flow.transitions.clear();
    InlineRuntime::new(
        "app",
        "rt",
        flow,
        NodeRegistry::default().with_executor("probe", node.clone()),
    )
    .unwrap()
}

#[tokio::test]
async fn parallel_usage_survives_restart_and_refunds_only_the_matching_attempt() {
    let node = Arc::new(Charge {
        calls: AtomicUsize::new(0),
        cost: AtomicUsize::new(0),
    });
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let rt = runtime(&node, "paid", true);
    assert!(matches!(
        rt.run_with_checkpoint_store("run", V::Null, &cancel, true, store.clone())
            .await,
        Err(RuntimeError::Unknown { .. })
    ));
    let cp = store.load("run").await.unwrap().unwrap();
    let a = cp.admission.as_ref().unwrap();
    assert_eq!(a.budget.consumed_cost_micros, 80);
    assert_eq!(a.operations.len(), 2);
    let step = &cp.active_nodes[0].context.step_id;
    let other = &cp.active_nodes[1].context.step_id;
    let encoded = serde_json::to_value(&cp).unwrap();
    for mutation in 0..4 {
        let mut broken = encoded.clone();
        let hold = &mut broken["admission"]["operations"][step]["reservation"];
        match mutation {
            0 => hold["cost"]["cost_micros"] = 41.into(),
            1 => *hold = encoded["admission"]["operations"][other]["reservation"].clone(),
            2 => broken["active_nodes"][0]["context"]["attempt"] = 2.into(),
            _ => broken["admission"]["budget"]["consumed_cost_micros"] = 79.into(),
        }
        assert!(rt
            .validate_checkpoint(&serde_json::from_value(broken).unwrap())
            .is_err());
    }
    node.cost.store(7, Ordering::SeqCst);
    let result = rt
        .resume_ready_checkpoint(cp.clone(), &cancel, true, store.clone(), None)
        .await;
    assert!(
        matches!(result, Err(RuntimeError::Unknown { .. })),
        "{result:?}"
    );
    let middle = store.load("run").await.unwrap().unwrap();
    let a = middle.admission.as_ref().unwrap();
    assert_eq!(a.budget.consumed_cost_micros, 47);
    assert_eq!(a.operations.len(), 1);
    assert_eq!(
        a.operations[other].reserved_usage().unwrap().cost_micros,
        40
    );
    assert!(rt
        .resume_ready_checkpoint(cp, &cancel, true, store.clone(), None)
        .await
        .is_err());
    assert_eq!(store.load("run").await.unwrap().unwrap(), middle);
    node.cost.store(3, Ordering::SeqCst);
    let restarted = runtime(&node, "paid", true);
    restarted
        .resume_ready_checkpoint(middle, &cancel, true, store.clone(), None)
        .await
        .unwrap()
        .unwrap();
    let end = store.load("run").await.unwrap().unwrap();
    let a = end.admission.unwrap();
    assert_eq!(a.budget.consumed_cost_micros, 10);
    assert_eq!(a.budget.consumed_steps, 2);
    assert!(a.operations.is_empty());
    assert_eq!(node.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn legacy_checkpoint_without_a_hold_keeps_the_charge() {
    let node = Arc::new(Charge {
        calls: AtomicUsize::new(0),
        cost: AtomicUsize::new(7),
    });
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let rt = runtime(&node, "paid", false);
    let _ = rt
        .run_with_checkpoint_store("run", V::Null, &cancel, true, store.clone())
        .await;
    let mut saved = serde_json::to_value(store.load("run").await.unwrap().unwrap()).unwrap();
    for binding in saved["admission"]["operations"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        assert!(binding
            .as_object_mut()
            .unwrap()
            .remove("reservation")
            .is_some());
    }
    let old = serde_json::from_value::<parrot_orchestration_runtime::RunCheckpoint>(saved).unwrap();
    let legacy = Arc::new(MemoryCheckpointStore::default());
    legacy.save(old.clone()).await.unwrap();
    rt.resume_ready_checkpoint(old, &cancel, true, legacy.clone(), None)
        .await
        .unwrap()
        .unwrap();
    let end = legacy.load("run").await.unwrap().unwrap();
    assert_eq!(end.admission.unwrap().budget.consumed_cost_micros, 40);
    assert_eq!(node.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ordinary_operation_recovers_only_measured_usage() {
    for mode in ["paid", "failed", "cancel"] {
        let node = Arc::new(Charge {
            calls: AtomicUsize::new(0),
            cost: AtomicUsize::new(0),
        });
        let store = Arc::new(MemoryCheckpointStore::default());
        let cancel = CancellationHandle::new();
        let result = runtime(&node, mode, false)
            .run_with_checkpoint_store("run", V::Null, &cancel, true, store.clone())
            .await;
        assert!(
            matches!(result, Err(RuntimeError::Unknown { .. })),
            "{result:?}"
        );
        let cp = store.load("run").await.unwrap().unwrap();
        assert_eq!(
            cp.admission.as_ref().unwrap().budget.consumed_cost_micros,
            40
        );
        let rt = runtime(&node, mode, false);
        assert!(rt
            .resume_ready_checkpoint(cp.clone(), &cancel, true, store.clone(), None)
            .await
            .unwrap()
            .is_none());
        node.cost.store(41, Ordering::SeqCst);
        assert!(rt
            .resume_ready_checkpoint(cp.clone(), &cancel, true, store.clone(), None)
            .await
            .is_err());
        assert_eq!(store.load("run").await.unwrap().unwrap(), cp);
        node.cost.store(7, Ordering::SeqCst);
        let outcome = rt
            .resume_ready_checkpoint(cp.clone(), &cancel, true, store.clone(), None)
            .await;
        match mode {
            "paid" => assert!(matches!(outcome, Ok(Some(_))), "{outcome:?}"),
            "failed" => assert!(
                matches!(outcome, Err(RuntimeError::NodeFailed { .. })),
                "{outcome:?}"
            ),
            _ => assert!(
                matches!(outcome, Err(RuntimeError::Cancelled(_))),
                "{outcome:?}"
            ),
        }
        let end = store.load("run").await.unwrap().unwrap();
        let b = &end.admission.as_ref().unwrap().budget;
        assert_eq!(
            (
                b.consumed_cost_micros,
                b.consumed_bytes,
                b.consumed_external_calls,
                b.consumed_steps
            ),
            (7, 11, 1, 1)
        );
        assert!(rt
            .resume_ready_checkpoint(cp, &cancel, true, store.clone(), None)
            .await
            .is_err());
        assert_eq!(store.load("run").await.unwrap().unwrap(), end);
        assert_eq!(node.calls.load(Ordering::SeqCst), 1);
    }
}
