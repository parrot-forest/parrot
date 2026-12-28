extern crate tokio_orchestration as tokio;
use parrot_orchestration_core::{
    EdgeErrorPolicy as Policy, EventKind, FlowDefinition, NodeContext, NodeFailure, NodeOutcome,
    NodeSpec, OrchestrationValue as V, SchemaDescriptor, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, CheckpointStore, InlineRuntime, MemoryCheckpointStore,
    NodeError, NodeExecutor, NodeRegistry, ResolutionProof, ResolutionStop, RuntimeError,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn graph(mode: &str, policy: Policy) -> FlowDefinition {
    let any = SchemaDescriptor::any("any").unwrap();
    let node = |id: &str, mode: &str| NodeSpec {
        id: id.into(),
        kind: "probe".into(),
        version: "1".into(),
        config: V::text(mode),
        input_schema: any.clone(),
        output_schema: any.clone(),
        execution: Default::default(),
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    };
    FlowDefinition {
        id: "reconcile".into(),
        version: 1,
        input_schema: any.clone(),
        state_schema: any.clone(),
        output_schema: any.clone(),
        nodes: vec![node("a", "ok"), node("b", mode), node("after", "ok")],
        transitions: vec![TransitionSpec {
            from: "b".into(),
            to: "after".into(),
            condition: TransitionCondition::Always,
        }],
        policies: Default::default(),
    }
    .with_error_policy("b", policy)
    .unwrap()
}

#[derive(Default)]
struct Probe(AtomicUsize);

struct Child;

#[path = "failure_policy/operation_usage.rs"]
mod operation_usage;
#[async_trait::async_trait]
impl NodeExecutor for Child {
    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        Some(Arc::new(Child))
    }
    fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some("child".into())
    }
    fn failed_child_usage(&self) -> Option<(parrot_orchestration_core::ResourceCost, u32)> {
        Some((Default::default(), 1))
    }
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        Ok(NodeOutcome::Failed(NodeFailure {
            code: "failure".into(),
            message: "verify".into(),
            retryable: false,
        }))
    }
    async fn resolution_proof(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
        _: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        Ok(ResolutionProof::Metered {
            output: V::text("ok"),
            usage: Default::default(),
            steps: 2,
        })
    }
}

#[tokio::test]
async fn pending_child_keeps_reservation_until_metered_resolution() {
    let mut flow = graph("failed", Policy::MarkUnknown);
    flow.nodes.retain(|n| n.id == "b");
    flow.nodes[0]
        .metadata
        .insert("parrot.budget.child_steps".into(), V::Integer(4));
    flow.transitions.clear();
    let rt = InlineRuntime::new(
        "app",
        "rt",
        flow,
        NodeRegistry::default().with_executor("probe", Arc::new(Child)),
    )
    .unwrap();
    let token = CancellationHandle::new();
    let store = Arc::new(MemoryCheckpointStore::default());
    let err = rt
        .run_with_checkpoint_store("child", V::Null, &token, true, store.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, RuntimeError::Unknown { .. }));
    let cp = store.load("child").await.unwrap().unwrap();
    assert_eq!(cp.steps, 5);
    assert_eq!(cp.admission.as_ref().unwrap().child_reservations.len(), 1);
    let result = rt
        .resume_ready_checkpoint(cp, &token, true, store, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.steps, 3);
}

struct Interrupt(tokio::sync::Notify);

#[tokio::test]
async fn missing_parallel_receipt_identifies_original_operation_without_redispatch() {
    struct Payment {
        calls: AtomicUsize,
        started: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl NodeExecutor for Payment {
        fn interrupted_operation_id(&self, node: &NodeSpec, _: &NodeContext) -> Option<String> {
            Some(format!("payment-{}", node.id))
        }
        async fn execute(&self, node: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if node.id == "b" {
                self.started.notify_one();
                return std::future::pending().await;
            }
            Ok(NodeOutcome::Completed {
                output: V::text(&node.id),
                state_patch: None,
            })
        }
        async fn recover_attempt(
            &self,
            node: &NodeSpec,
            _: &NodeContext,
        ) -> Result<Option<NodeOutcome>, RuntimeError> {
            Ok((node.id == "a").then(|| NodeOutcome::Completed {
                output: V::text("a"),
                state_patch: None,
            }))
        }
    }
    let payment = Arc::new(Payment {
        calls: AtomicUsize::new(0),
        started: tokio::sync::Notify::new(),
    });
    let make = || {
        InlineRuntime::new(
            "app",
            "rt",
            graph("ok", Policy::MarkUnknown),
            NodeRegistry::default().with_executor("probe", payment.clone()),
        )
        .unwrap()
    };
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    {
        let rt = make();
        tokio::select! {
            result = rt.run_with_checkpoint_store("payments", V::Null, &cancel, true, store.clone()) => panic!("{result:?}"),
            _ = payment.started.notified() => {},
            _ = tokio::time::sleep(std::time::Duration::from_secs(3)) => panic!("payment stalled"),
        }
    }
    let cp = store.load("payments").await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), 2);
    assert_eq!(cp.active_nodes[0].node.id, "a");
    for _ in 0..2 {
        let err = make()
            .resume_from_checkpoint(cp.clone(), &cancel, true, store.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Unknown { node, operation_id, .. }
            if node == "b" && operation_id == "payment-b"),
            "{err:?}"
        );
        assert_eq!(store.load("payments").await.unwrap().unwrap(), cp);
        assert_eq!(payment.calls.load(Ordering::SeqCst), 2);
    }
}

#[async_trait::async_trait]
impl NodeExecutor for Interrupt {
    async fn execute(&self, node: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        if node.id == "after" {
            self.0.notify_one();
            return std::future::pending().await;
        }
        Ok(NodeOutcome::Completed {
            output: V::text(&node.id),
            state_patch: None,
        })
    }
    async fn recover_attempt(
        &self,
        _: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        Ok(Some(NodeOutcome::Completed {
            output: ctx.input.clone(),
            state_patch: None,
        }))
    }
}

async fn verify_interruption(is_loop: bool) {
    use parrot_orchestration_core::{JoinPolicy, LoopPolicy};
    let mut flow = graph("ok", Policy::StopRun);
    let mut after = flow.nodes.pop().unwrap();
    after
        .metadata
        .insert("parrot.budget.bytes".into(), V::Integer(1));
    if is_loop {
        flow.policies.allow_cycles = true;
        after = after
            .with_loop_policy(LoopPolicy {
                max_iterations: 2,
                counter_key: "visits".into(),
                allow_reentry: false,
            })
            .unwrap();
        flow.transitions.push(TransitionSpec {
            from: "after".into(),
            to: "after".into(),
            condition: TransitionCondition::OutputEquals(V::text("repeat")),
        });
    } else {
        after = after.with_join_policy(JoinPolicy::Any).unwrap();
        flow.transitions.push(TransitionSpec {
            from: "a".into(),
            to: "after".into(),
            condition: TransitionCondition::Always,
        });
    }
    flow.nodes.push(after);
    let executor = Arc::new(Interrupt(tokio::sync::Notify::new()));
    let make = || {
        InlineRuntime::new(
            "app",
            "rt",
            flow.clone(),
            NodeRegistry::default().with_executor("probe", executor.clone()),
        )
        .unwrap()
    };
    let store = Arc::new(MemoryCheckpointStore::default());
    let token = CancellationHandle::new();
    {
        let rt = make();
        tokio::select! {
            result=rt.run_with_checkpoint_store("crash",V::Null,&token,true,store.clone())=> panic!("{result:?}"),
            _=executor.0.notified()=>{},
            _=tokio::time::sleep(std::time::Duration::from_secs(3))=>panic!("dispatch stalled"),
        }
    }
    let cp = store.load("crash").await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::InFlight { .. }));
    let rt = make();
    rt.validate_checkpoint(&cp).unwrap();
    let result = rt
        .resume_from_checkpoint(cp, &token, true, store)
        .await
        .unwrap();
    assert_eq!(result.steps, 3);
}

#[tokio::test]
async fn in_flight_join_survives_reservation_flush() {
    verify_interruption(false).await
}
#[tokio::test]
async fn in_flight_loop_survives_reservation_flush() {
    verify_interruption(true).await
}
#[async_trait::async_trait]
impl NodeExecutor for Probe {
    fn interrupted_operation_id(&self, node: &NodeSpec, _: &NodeContext) -> Option<String> {
        (node.id == "b" && node.config != V::text("unbound")).then(|| "payment".into())
    }
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        _: &NodeContext,
        _: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        Ok(if node.config == V::text("declined") {
            ResolutionProof::Stopped {
                cause: ResolutionStop::Failed("declined".into()),
                metering: None,
            }
        } else {
            ResolutionProof::External
        })
    }
    async fn execute(&self, node: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(if node.config == V::text("ok") {
            NodeOutcome::Completed {
                output: V::text(&node.id),
                state_patch: None,
            }
        } else if node.config == V::text("transport") {
            return Err(NodeError::NonRetryable("disconnected".into()));
        } else if node.config == V::text("unknown") {
            NodeOutcome::Unknown {
                operation_id: "payment".into(),
                reason: "check".into(),
            }
        } else if node.config == V::text("cancel") {
            NodeOutcome::Cancelled
        } else {
            NodeOutcome::Failed(NodeFailure {
                code: "denied".into(),
                message: "check receipt".into(),
                retryable: false,
            })
        })
    }
}
fn runtime(flow: FlowDefinition, probe: &Arc<Probe>) -> InlineRuntime {
    InlineRuntime::new(
        "app",
        "rt",
        flow,
        NodeRegistry::default().with_executor("probe", probe.clone()),
    )
    .unwrap()
}

#[test]
fn failure_policy_rejects_ambiguous_or_invalid_declarations() {
    let mut flow = graph("failed", Policy::Ignore);
    assert!(flow
        .clone()
        .with_error_policy("b", Policy::MarkUnknown)
        .is_err());
    flow.transitions[0].condition = TransitionCondition::OnFailure;
    assert!(flow.validate().is_err());
    flow.nodes[1]
        .metadata
        .insert("parrot.failure.v1".into(), V::text("other"));
    assert!(flow.validate().is_err());
}

#[tokio::test]
async fn ignored_failure_leaves_sibling_output_and_skips_success_path() {
    let p = Arc::new(Probe::default());
    let result = runtime(graph("failed", Policy::Ignore), &p)
        .run("ignore", V::Null)
        .await
        .unwrap();
    assert_eq!(result.output, V::text("a"));
    assert_eq!(p.0.load(Ordering::SeqCst), 2);
    assert!(result
        .events
        .iter()
        .any(|e| e.kind == EventKind::NodeFailed && e.node_id.as_deref() == Some("b")));
    assert!(result
        .events
        .iter()
        .any(|e| e.kind == EventKind::NodeSkipped && e.node_id.as_deref() == Some("after")));
    let mut routed = graph("failed", Policy::Ignore);
    routed.nodes[1].metadata.clear();
    routed.transitions.clear();
    routed = routed
        .with_error_policy(
            "b",
            Policy::RouteTo {
                node_id: "after".into(),
            },
        )
        .unwrap();
    let result = runtime(routed, &p).run("route", V::Null).await.unwrap();
    assert!(result
        .events
        .iter()
        .any(|e| e.kind == EventKind::NodeCompleted && e.node_id.as_deref() == Some("after")));
}

#[tokio::test]
async fn ignore_never_masks_transport_cancellation_or_unknown() {
    for mode in ["transport", "cancel", "unknown"] {
        let p = Arc::new(Probe::default());
        let rt = runtime(graph(mode, Policy::Ignore), &p);
        let err = rt.run("ignore", V::Null).await.unwrap_err();
        assert!(matches!(
            (mode, err),
            ("transport", RuntimeError::NodeFailed { .. })
                | ("cancel", RuntimeError::Cancelled(_))
                | ("unknown", RuntimeError::Unknown { .. })
        ));
    }
}

#[tokio::test]
async fn missing_store_or_identity_rejects_before_sibling_dispatch() {
    let p = Arc::new(Probe::default());
    let rt = runtime(graph("unbound", Policy::MarkUnknown), &p);
    assert!(matches!(
        rt.run("none", V::Null).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    let store = Arc::new(MemoryCheckpointStore::default());
    let err = rt
        .run_with_checkpoint_store("none", V::Null, &CancellationHandle::new(), true, store)
        .await
        .unwrap_err();
    assert!(matches!(err, RuntimeError::InvalidInput(_)));
    assert_eq!(p.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn reconciliation_retains_identity_and_does_not_repeat_writes() {
    for mode in ["failed", "declined", "parallel"] {
        let p = Arc::new(Probe::default());
        let mut flow = graph(mode, Policy::MarkUnknown);
        if mode == "parallel" {
            flow.nodes[0].config = V::text("failed");
        }
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let rt = runtime(flow.clone(), &p);
        let err = rt
            .run_with_checkpoint_store("pay", V::Null, &token, true, store.clone())
            .await
            .unwrap_err();
        assert!(matches!(err,RuntimeError::Unknown{operation_id,..} if operation_id=="payment"));
        let cp = store.load("pay").await.unwrap().unwrap();
        assert!(matches!(cp.status, CheckpointStatus::Unknown { .. }));
        rt.validate_checkpoint(&cp).unwrap();
        let mut bad = cp.clone();
        bad.admission.as_mut().unwrap().operations.clear();
        assert!(rt.validate_checkpoint(&bad).is_err());
        let rt = runtime(flow, &p);
        if mode == "declined" {
            assert!(matches!(
                rt.resume_ready_checkpoint(cp, &token, true, store.clone(), None)
                    .await,
                Err(RuntimeError::NodeFailed { .. })
            ));
        } else {
            let result = rt
                .resume_from_checkpoint_with_resolution(
                    cp,
                    "payment",
                    V::text("settled"),
                    &token,
                    true,
                    store.clone(),
                )
                .await;
            assert_eq!(result.is_ok(), mode == "failed", "{result:?}");
        }
        let terminal = store.load("pay").await.unwrap().unwrap();
        assert!(terminal.active_nodes.is_empty());
        assert_eq!(terminal.completed, mode == "failed");
        assert_eq!(
            p.0.load(Ordering::SeqCst),
            if mode == "failed" { 3 } else { 2 }
        );
    }
}
