extern crate tokio_orchestration as tokio;
use parrot_orchestration_core::{
    EventKind, ExecutionPolicies, FlowDefinition, FlowError, LoopPolicy, NodeContext, NodeOutcome,
    NodeSpec, OrchestrationValue as V, SchemaDescriptor, TransitionCondition as Cond,
    TransitionSpec, WaitHandle,
};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, CheckpointStore, InlineRuntime, MemoryCheckpointStore,
    NodeError, NodeExecutor, NodeRegistry, ReplaceNode, RuntimeError,
};
use std::sync::Arc;

fn node(id: &str) -> NodeSpec {
    NodeSpec {
        id: id.into(),
        kind: "run".into(),
        version: "1".into(),
        input_schema: SchemaDescriptor::any("in").unwrap(),
        output_schema: SchemaDescriptor::any("out").unwrap(),
        config: V::Null,
        execution: Default::default(),
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    }
}
fn policy(max: u32, reentry: bool) -> LoopPolicy {
    LoopPolicy {
        max_iterations: max,
        counter_key: "round".into(),
        allow_reentry: reentry,
    }
}
fn edge(a: &str, b: &str) -> TransitionSpec {
    TransitionSpec {
        from: a.into(),
        to: b.into(),
        condition: Cond::Always,
    }
}
fn graph(max: u32, reentry: bool) -> FlowDefinition {
    let mut h = node("header")
        .with_loop_policy(policy(max, reentry))
        .unwrap();
    h.kind = "header".into();
    let schema = SchemaDescriptor::any("value").unwrap();
    FlowDefinition {
        id: "bounded".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![node("start"), h],
        transitions: vec![edge("start", "header"), edge("header", "header")],
        policies: ExecutionPolicies {
            allow_cycles: true,
            max_steps: 20,
            ..Default::default()
        },
    }
}
fn runtime(flow: FlowDefinition, header: Arc<dyn NodeExecutor>) -> InlineRuntime {
    InlineRuntime::new(
        "app",
        "rt",
        flow,
        NodeRegistry::default()
            .with_executor("run", Arc::new(ReplaceNode))
            .with_executor("header", header),
    )
    .unwrap()
}

#[test]
fn every_cycle_must_cross_a_unique_valid_counter() {
    let mut flow = graph(2, false);
    flow.validate().unwrap();
    flow.nodes.push(node("other"));
    flow.transitions
        .extend([edge("header", "other"), edge("other", "other")]);
    assert_eq!(flow.validate(), Err(FlowError::UnboundedLoop));
    flow.nodes[2] = node("other").with_loop_policy(policy(1, true)).unwrap();
    assert!(matches!(flow.validate(), Err(FlowError::InvalidLoop(_))));
    let mut p = policy(1, true);
    p.counter_key = "second".into();
    flow.nodes[2] = node("other").with_loop_policy(p).unwrap();
    flow.validate().unwrap();
    flow.transitions.pop();
    assert!(matches!(flow.validate(), Err(FlowError::InvalidLoop(_))));
    assert!(node("bad").with_loop_policy(policy(0, true)).is_err());
    let mut malformed = graph(1, false);
    malformed.nodes[1]
        .metadata
        .insert("parrot.loop.v1".into(), V::Bool(true));
    assert!(malformed.validate().is_err());
}

#[tokio::test]
async fn retry_consumes_one_visit_and_two_attempts() {
    struct Retry;
    #[async_trait::async_trait]
    impl NodeExecutor for Retry {
        async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
            if ctx.attempt == 1 {
                return Err(NodeError::Failed("transient".into()));
            }
            Ok(NodeOutcome::Completed {
                output: V::text("done"),
                state_patch: None,
            })
        }
    }
    let mut flow = graph(1, false);
    flow.nodes[1].max_attempts = 2;
    flow.transitions[1].condition = Cond::OutputEquals(V::text("again"));
    let store = Arc::new(MemoryCheckpointStore::default());
    let rt = runtime(flow, Arc::new(Retry));
    let result = rt
        .run_with_checkpoint_store(
            "retry",
            V::Null,
            &CancellationHandle::new(),
            true,
            store.clone(),
        )
        .await
        .unwrap();
    assert_eq!(result.output, V::text("done"));
    let cp = store.load("retry").await.unwrap().unwrap();
    rt.validate_checkpoint(&cp).unwrap();
    assert_eq!(cp.admission.unwrap().loops.unwrap().iterations["round"], 1);
    assert_eq!(
        cp.events
            .iter()
            .filter(|e| e.node_id.as_deref() == Some("header") && e.kind == EventKind::NodeStarted)
            .count(),
        2
    );
}

struct Wait;
#[async_trait::async_trait]
impl NodeExecutor for Wait {
    async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        Ok(NodeOutcome::Waiting(WaitHandle {
            key: ctx.step_id,
            reason: "test".into(),
        }))
    }
}

#[tokio::test]
async fn resume_does_not_reset_or_double_charge_and_terminal_failure_replays() {
    let flow = graph(2, false);
    let store = Arc::new(MemoryCheckpointStore::default());
    let token = CancellationHandle::new();
    let start = runtime(flow.clone(), Arc::new(Wait))
        .run_with_checkpoint_store("run", V::Null, &token, true, store.clone())
        .await;
    assert!(
        matches!(start, Err(RuntimeError::Waiting { .. })),
        "{start:?}"
    );
    for n in 1..=2 {
        let cp = store.load("run").await.unwrap().unwrap();
        let rt = runtime(flow.clone(), Arc::new(Wait));
        assert_eq!(
            cp.admission
                .as_ref()
                .unwrap()
                .loops
                .as_ref()
                .unwrap()
                .iterations["round"],
            n
        );
        rt.validate_checkpoint(&cp).unwrap();
        assert!(runtime(graph(3, false), Arc::new(Wait))
            .validate_checkpoint(&cp)
            .is_err());
        for change in 0..5 {
            let mut bad = cp.clone();
            let a = bad.admission.as_mut().unwrap();
            match change {
                0 => a.loops = None,
                1 => a.loops.as_mut().unwrap().iterations.clear(),
                2 => bad.events.retain(|e| e.kind != EventKind::NodeScheduled),
                3 => a.pending_routes = None,
                _ => bad.active_nodes[0].context.step_id = "run:step:1".into(),
            }
            assert!(rt.validate_checkpoint(&bad).is_err());
        }
        let key = cp.active_nodes[0].context.step_id.clone();
        let cp = serde_json::from_slice(&serde_json::to_vec(&cp).unwrap()).unwrap();
        let result = rt
            .resume_from_checkpoint_with_resolution(cp, &key, V::Null, &token, true, store.clone())
            .await;
        if n == 1 {
            assert!(
                matches!(result, Err(RuntimeError::Waiting { .. })),
                "{result:?}"
            );
        } else {
            assert!(
                matches!(
                    result,
                    Err(RuntimeError::ResourceExhausted {
                        resource: "loop_iterations",
                        ..
                    })
                ),
                "{result:?}"
            );
        }
    }
    let cp = store.load("run").await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
    assert_eq!(cp.steps, 3);
    let result = runtime(flow, Arc::new(Wait))
        .resume_from_checkpoint(cp, &token, true, store)
        .await;
    assert!(
        matches!(
            result,
            Err(RuntimeError::ResourceExhausted {
                resource: "loop_iterations",
                ..
            })
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn over_limit_stops_the_whole_parallel_wave_before_dispatch() {
    let mut flow = graph(1, false);
    flow.nodes.push(node("charge"));
    flow.transitions.push(edge("header", "charge"));
    let store = Arc::new(MemoryCheckpointStore::default());
    let rt = runtime(flow, Arc::new(ReplaceNode));
    let result = rt
        .run_with_checkpoint_store(
            "group",
            V::Null,
            &CancellationHandle::new(),
            true,
            store.clone(),
        )
        .await;
    assert!(
        matches!(
            result,
            Err(RuntimeError::ResourceExhausted {
                resource: "loop_iterations",
                ..
            })
        ),
        "{result:?}"
    );
    let cp = store.load("group").await.unwrap().unwrap();
    assert!(cp
        .events
        .iter()
        .all(|e| e.node_id.as_deref() != Some("charge")));
    assert_eq!(cp.pending.len(), 2);
    rt.validate_checkpoint(&cp).unwrap();
}

#[tokio::test]
async fn external_reentry_is_separate_from_internal_back_edges() {
    for permit in [false, true] {
        let mut flow = graph(2, permit);
        flow.transitions[1].condition = Cond::OutputEquals(V::text("again"));
        flow.nodes.extend([node("later"), node("last")]);
        flow.transitions.extend([
            edge("start", "later"),
            edge("later", "last"),
            edge("last", "header"),
        ]);
        let result = runtime(flow, Arc::new(ReplaceNode))
            .run("external", V::Null)
            .await;
        if permit {
            assert_eq!(result.unwrap().steps, 5)
        } else {
            assert!(
                matches!(
                    result,
                    Err(RuntimeError::ResourceExhausted {
                        resource: "loop_reentry",
                        ..
                    })
                ),
                "{result:?}"
            );
        }
    }
}
