extern crate tokio_orchestration as tokio;
use parrot_orchestration_core::{
    EventKind, FlowDefinition, JoinPolicy as J, NodeContext, NodeFailure, NodeOutcome, NodeSpec,
    OrchestrationValue as V, SchemaDescriptor, TransitionCondition as C, TransitionSpec,
    WaitHandle,
};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, CheckpointStore, InlineRuntime, JoinReducer,
    MemoryCheckpointStore, NodeError, NodeExecutor, NodeRegistry, PendingRoute, RuntimeError,
};
use std::sync::Arc;

fn node(id: &str) -> NodeSpec {
    NodeSpec {
        id: id.into(),
        kind: "test".into(),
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
fn edge(a: &str, b: &str) -> TransitionSpec {
    TransitionSpec {
        from: a.into(),
        to: b.into(),
        condition: C::Always,
    }
}
fn graph(policy: J) -> FlowDefinition {
    let schema = SchemaDescriptor::any("value").unwrap();
    FlowDefinition {
        id: "race".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![
            node("a"),
            node("b"),
            node("c"),
            node("join").with_join_policy(policy).unwrap(),
        ],
        transitions: vec![
            edge("a", "join").with_priority(2),
            edge("b", "join").with_priority(0),
            edge("c", "join").with_priority(1),
        ],
        policies: Default::default(),
    }
}
struct Probe;
#[async_trait::async_trait]
impl NodeExecutor for Probe {
    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        match &node.config {
            V::Text(s) if s == "wait" => {
                return Ok(NodeOutcome::Waiting(WaitHandle {
                    key: node.id.clone(),
                    reason: "pending".into(),
                }))
            }
            V::Text(s) if s == "unknown" => {
                return Ok(NodeOutcome::Unknown {
                    operation_id: "op".into(),
                    reason: "pending".into(),
                })
            }
            V::Text(s) if s == "failed" => {
                return Ok(NodeOutcome::Failed(NodeFailure {
                    code: "denied".into(),
                    message: "failed".into(),
                    retryable: false,
                }))
            }
            V::Text(s) if s == "slow" => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await
            }
            _ => {}
        }
        Ok(NodeOutcome::Completed {
            output: if node.id == "join" {
                ctx.input
            } else {
                V::text(&node.id)
            },
            state_patch: None,
        })
    }
}
struct Merge;
impl JoinReducer for Merge {
    fn reduce(&self, routes: &[PendingRoute], values: &[V]) -> Result<V, String> {
        if routes.len() != values.len() {
            return Err("shape".into());
        }
        Ok(V::Map(
            routes
                .iter()
                .map(|r| r.source.clone())
                .zip(values.iter().cloned())
                .collect(),
        ))
    }
}
fn registry(version: &str) -> NodeRegistry {
    let mut r = NodeRegistry::default().with_executor("test", Arc::new(Probe));
    r.register_join_reducer("merge", version, Arc::new(Merge))
        .unwrap();
    r
}
fn runtime(flow: FlowDefinition) -> InlineRuntime {
    InlineRuntime::new("app", "rt", flow, registry("1")).unwrap()
}
fn custom() -> J {
    J::Custom {
        reducer_id: "merge".into(),
    }
}
#[test]
fn graph_and_reducer_binding_reject_invalid_policies() {
    assert!(node("bad")
        .with_join_policy(J::Quorum { required: 0 })
        .is_err());
    assert!(graph(J::Quorum { required: 4 }).validate().is_err());
    let mut invalid = graph(J::FirstSuccessful);
    invalid.transitions[0].condition = C::OnFailure;
    assert!(invalid.validate().is_err());
    let mut one = graph(J::Any);
    one.transitions.truncate(1);
    assert!(one.validate().is_err());
    assert!(InlineRuntime::new("app", "rt", graph(custom()), NodeRegistry::default()).is_err());
    assert!(registry("1")
        .register_join_reducer("merge", "2", Arc::new(Merge))
        .is_err());
}

#[tokio::test]
async fn all_policies_have_stable_wave_order_and_replay() {
    for (policy, expected) in [
        (
            J::All,
            V::List(vec![V::text("b"), V::text("c"), V::text("a")]),
        ),
        (J::Any, V::text("b")),
        (
            J::Quorum { required: 2 },
            V::List(vec![V::text("b"), V::text("c")]),
        ),
        (J::FirstSuccessful, V::text("b")),
        (
            custom(),
            V::Map(
                ["a", "b", "c"]
                    .into_iter()
                    .map(|id| (id.into(), V::text(id)))
                    .collect(),
            ),
        ),
    ] {
        for slow in 0..3 {
            let mut flow = graph(policy.clone());
            flow.nodes[slow].config = V::text("slow");
            let rt = runtime(flow.clone());
            let store = Arc::new(MemoryCheckpointStore::default());
            let token = CancellationHandle::new();
            let result = rt
                .run_with_checkpoint_store("order", V::Null, &token, true, store.clone())
                .await
                .unwrap();
            assert_eq!(result.output, expected);
            let cp = store.load("order").await.unwrap().unwrap();
            rt.validate_checkpoint(&cp).unwrap();
            let replay = runtime(flow)
                .resume_from_checkpoint(cp, &token, true, store)
                .await
                .unwrap();
            assert_eq!(replay.output, expected);
        }
    }
}

#[tokio::test]
async fn late_success_is_settled_without_redispatch() {
    let mut flow = graph(J::Any);
    flow.nodes.extend([node("x"), node("y")]);
    flow.transitions.extend([edge("x", "y"), edge("y", "b")]);
    let store = Arc::new(MemoryCheckpointStore::default());
    let rt = runtime(flow);
    let result = rt
        .run_with_checkpoint_store(
            "early",
            V::Null,
            &CancellationHandle::new(),
            true,
            store.clone(),
        )
        .await
        .unwrap();
    assert_eq!(result.output, V::text("c"));
    let cp = store.load("early").await.unwrap().unwrap();
    rt.validate_checkpoint(&cp).unwrap();
    assert!(cp.pending.is_empty());
    let visits: Vec<_> = cp
        .events
        .iter()
        .filter(|e| e.kind == EventKind::NodeScheduled)
        .map(|e| e.node_id.as_deref().unwrap())
        .collect();
    assert_eq!(visits.iter().filter(|s| **s == "join").count(), 1);
    assert!(visits.iter().position(|s| *s == "join") < visits.iter().position(|s| *s == "b"));
    assert_eq!(result.steps, 6);
}

#[tokio::test]
async fn confirmed_failure_is_not_a_success_vote() {
    for policy in [
        J::FirstSuccessful,
        J::Quorum { required: 2 },
        J::Quorum { required: 3 },
        J::Any,
    ] {
        let mut flow = graph(policy.clone());
        flow.nodes[1].config = V::text("failed");
        let rt = runtime(flow);
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let result = rt
            .run_with_checkpoint_store("failure", V::Null, &token, true, store.clone())
            .await;
        match policy {
            J::FirstSuccessful => assert_eq!(result.unwrap().output, V::text("c")),
            J::Quorum { required: 2 } => assert_eq!(
                result.unwrap().output,
                V::List(vec![V::text("c"), V::text("a")])
            ),
            _ => {
                let cp = store.load("failure").await.unwrap().unwrap();
                assert!(
                    matches!(cp.status, CheckpointStatus::Failed { .. }),
                    "{result:?}"
                );
                let replay = rt.resume_from_checkpoint(cp, &token, true, store).await;
                assert_eq!(
                    replay.unwrap_err().to_string(),
                    result.unwrap_err().to_string()
                );
            }
        }
    }
}

#[tokio::test]
async fn wait_and_unknown_preserve_winner_across_resolution() {
    for (mode, key) in [("wait", "b"), ("unknown", "op")] {
        let mut flow = graph(J::Any);
        flow.nodes[1].config = V::text(mode);
        let rt = runtime(flow.clone());
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let result = rt
            .run_with_checkpoint_store("blocked", V::Null, &token, true, store.clone())
            .await;
        assert!(
            matches!(
                result,
                Err(RuntimeError::Waiting { .. } | RuntimeError::Unknown { .. })
            ),
            "{result:?}"
        );
        let cp = store.load("blocked").await.unwrap().unwrap();
        rt.validate_checkpoint(&cp).unwrap();
        assert_eq!(cp.pending["join"], vec![V::text("c")]);
        for n in 0..4 {
            let mut bad = cp.clone();
            let admission = bad.admission.as_mut().unwrap();
            match n {
                0 => admission.joins = None,
                1 => admission.joins.as_mut().unwrap().selections.clear(),
                2 => bad.pending.get_mut("join").unwrap()[0] = V::Null,
                _ => {
                    admission
                        .pending_routes
                        .as_mut()
                        .unwrap()
                        .get_mut("join")
                        .unwrap()[0]
                        .source = "a".into()
                }
            }
            assert!(rt.validate_checkpoint(&bad).is_err());
        }
        let cp = serde_json::from_slice(&serde_json::to_vec(&cp).unwrap()).unwrap();
        let result = runtime(flow)
            .resume_from_checkpoint_with_resolution(
                cp,
                key,
                V::text("late"),
                &token,
                true,
                store.clone(),
            )
            .await
            .unwrap();
        assert_eq!(result.output, V::text("c"));
        let cp = store.load("blocked").await.unwrap().unwrap();
        rt.validate_checkpoint(&cp).unwrap();
        assert!(cp.active_nodes.is_empty());
    }
}

#[tokio::test]
async fn forged_winner_and_pending_vote_are_rejected() {
    for policy in [J::Any, J::Quorum { required: 3 }] {
        let mut flow = graph(policy.clone());
        if policy == J::Any {
            flow.nodes[3].config = V::text("wait")
        } else {
            flow.nodes[1].config = V::text("wait")
        }
        let rt = runtime(flow);
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        assert!(matches!(
            rt.run_with_checkpoint_store("forged", V::Null, &token, true, store.clone())
                .await,
            Err(RuntimeError::Waiting { .. })
        ));
        let mut cp = store.load("forged").await.unwrap().unwrap();
        rt.validate_checkpoint(&cp).unwrap();
        if policy == J::Any {
            let mut changed = cp.clone();
            let receipt = changed
                .admission
                .as_mut()
                .unwrap()
                .joins
                .as_mut()
                .unwrap()
                .selections
                .get_mut("join")
                .unwrap();
            receipt.values_digest[0] ^= 1;
            assert!(rt.validate_checkpoint(&changed).is_err(), "forged digest");
            let receipt = cp
                .admission
                .as_mut()
                .unwrap()
                .joins
                .as_mut()
                .unwrap()
                .selections
                .get_mut("join")
                .unwrap();
            receipt.sources[0] = PendingRoute {
                source: "a".into(),
                priority: Some(2),
            };
        } else {
            cp.pending.get_mut("join").unwrap()[0] = V::text("forged");
        }
        assert!(rt.validate_checkpoint(&cp).is_err(), "forged {policy:?}");
    }
}

#[tokio::test]
async fn custom_reducer_version_is_pinned_before_dispatch() {
    let mut flow = graph(custom());
    flow.nodes[1].config = V::text("wait");
    let rt = runtime(flow.clone());
    let store = Arc::new(MemoryCheckpointStore::default());
    let token = CancellationHandle::new();
    assert!(matches!(
        rt.run_with_checkpoint_store("versions", V::Null, &token, true, store.clone())
            .await,
        Err(RuntimeError::Waiting { .. })
    ));
    let cp = store.load("versions").await.unwrap().unwrap();
    let changed = InlineRuntime::new("app", "rt", flow, registry("2")).unwrap();
    assert!(changed.validate_checkpoint(&cp).is_err());
    assert!(rt.validate_checkpoint(&cp).is_ok());
}

#[tokio::test]
async fn skipped_branches_are_not_failed_votes_but_an_active_quorum_needs_enough_votes() {
    for active in 0..=2 {
        let mut flow = graph(J::Quorum { required: 2 });
        flow.nodes.push(node("start"));
        flow.nodes.push(node("fallback"));
        flow.transitions.push(edge("start", "fallback"));
        for (i, target) in ["a", "b", "c"].iter().enumerate() {
            let mut route = edge("start", target);
            if i >= active {
                route.condition = C::OutputEquals(V::text("unselected"));
            }
            flow.transitions.push(route);
        }
        let rt = runtime(flow);
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let result = rt
            .run_with_checkpoint_store("votes", V::Null, &token, true, store.clone())
            .await;
        let cp = store.load("votes").await.unwrap().unwrap();
        rt.validate_checkpoint(&cp).unwrap();
        let seen = |kind| {
            cp.events
                .iter()
                .any(|event| event.node_id.as_deref() == Some("join") && event.kind == kind)
        };
        assert_eq!(seen(EventKind::NodeSkipped), active == 0);
        assert_eq!(seen(EventKind::NodeScheduled), active == 2);
        if active == 1 {
            let err = result.unwrap_err();
            assert!(matches!(&err, RuntimeError::NodeFailed { node, .. } if node == "join"));
            let replay = rt.resume_from_checkpoint(cp, &token, true, store).await;
            assert_eq!(err.to_string(), replay.unwrap_err().to_string());
        } else {
            result.unwrap();
        }
    }
}

struct InvalidReducer(bool);
impl JoinReducer for InvalidReducer {
    fn reduce(&self, _: &[PendingRoute], _: &[V]) -> Result<V, String> {
        if self.0 {
            Err("rejected".into())
        } else {
            Ok(V::Null)
        }
    }
}

#[tokio::test]
async fn invalid_custom_result_or_reducer_error_prevents_dispatch_and_replays_failure() {
    for reject in [true, false] {
        let mut flow = graph(custom());
        flow.nodes[3].input_schema =
            SchemaDescriptor::native("joined", 1, parrot_orchestration_core::SchemaKind::Map)
                .unwrap();
        let mut registry = NodeRegistry::default().with_executor("test", Arc::new(Probe));
        registry
            .register_join_reducer("merge", "1", Arc::new(InvalidReducer(reject)))
            .unwrap();
        let rt = InlineRuntime::new("app", "rt", flow, registry).unwrap();
        let store = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let err = rt
            .run_with_checkpoint_store("invalid", V::Null, &token, true, store.clone())
            .await
            .unwrap_err();
        assert!(matches!(&err, RuntimeError::NodeFailed { node, .. } if node == "join"));
        let cp = store.load("invalid").await.unwrap().unwrap();
        assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
        assert!(!cp
            .events
            .iter()
            .any(|event| event.node_id.as_deref() == Some("join")
                && event.kind == EventKind::NodeScheduled));
        rt.validate_checkpoint(&cp).unwrap();
        let replay = rt.resume_from_checkpoint(cp, &token, true, store).await;
        assert_eq!(err.to_string(), replay.unwrap_err().to_string());
    }
}
