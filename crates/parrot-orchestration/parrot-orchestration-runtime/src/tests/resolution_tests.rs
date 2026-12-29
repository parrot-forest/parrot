use super::*;

struct SharedWait {
    right_ready: bool,
}

#[async_trait]
impl NodeExecutor for SharedWait {
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        Ok(NodeOutcome::Waiting(WaitHandle {
            key: "approval".into(),
            reason: "parallel review".into(),
        }))
    }

    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        _: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        assert_eq!(operation, "approval");
        Ok(if !self.right_ready {
            ResolutionProof::External
        } else if node.id == "right" {
            ResolutionProof::Ready(OrchestrationValue::text("right-result"))
        } else {
            ResolutionProof::Pending
        })
    }
}

async fn setup(right_ready: bool) -> (InlineRuntime, Arc<MemoryCheckpointStore>, RunCheckpoint) {
    let rt = InlineRuntime::new(
        "test-app",
        "durable",
        flow(vec![node("left"), node("right")], vec![]),
        NodeRegistry::default().with_executor("replace", Arc::new(SharedWait { right_ready })),
    )
    .unwrap();
    let store = Arc::new(MemoryCheckpointStore::default());
    let first = rt
        .run_with_checkpoint_store(
            "shared",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            true,
            store.clone(),
        )
        .await;
    assert!(
        matches!(first, Err(RuntimeError::Waiting { .. })),
        "{first:?}"
    );
    let cp = store.load("shared").await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), 2);
    assert_eq!(cp.active_nodes[0].node.id, "left");
    (rt, store, cp)
}

#[tokio_orchestration::test]
async fn ambiguous_external_key_never_resolves_the_first_sibling() {
    let (rt, store, cp) = setup(false).await;
    let result = rt
        .resume_from_checkpoint_with_resolution(
            cp.clone(),
            "approval",
            OrchestrationValue::text("right-result"),
            &CancellationHandle::new(),
            true,
            store.clone(),
        )
        .await;
    assert!(
        matches!(result, Err(RuntimeError::InvalidInput(_))),
        "{result:?}"
    );
    assert_eq!(store.load("shared").await.unwrap(), Some(cp));
}

#[tokio_orchestration::test]
async fn second_ready_proof_keeps_its_step_when_keys_are_shared() {
    let (rt, store, cp) = setup(true).await;
    let result = rt
        .resume_ready_checkpoint(cp, &CancellationHandle::new(), true, store.clone(), None)
        .await;
    assert!(
        matches!(&result, Err(RuntimeError::Waiting { node, .. }) if node=="left"),
        "{result:?}"
    );
    let saved = store.load("shared").await.unwrap().unwrap();
    assert_eq!(saved.active_nodes.len(), 1);
    assert_eq!(saved.active_nodes[0].node.id, "left");
    assert_eq!(saved.state.updated_by.as_deref(), Some("right"));
    assert_eq!(saved.state.value, OrchestrationValue::text("right-result"));
    assert!(!rt.has_ready_receipt(&saved).await.unwrap());
}

#[tokio_orchestration::test]
async fn discovery_requires_a_step_to_represent_ambiguous_results() {
    let (rt, store, cp) = setup(true).await;
    assert!(matches!(
        rt.ready_resolution(&cp).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    let ready = rt.ready_step_resolution(&cp).await.unwrap().unwrap();
    assert_eq!(ready.step_id, cp.active_nodes[1].context.step_id);
    assert_eq!(ready.operation_id, "approval");
    let mut wrong = ready.clone();
    wrong.step_id = cp.active_nodes[0].context.step_id.clone();
    let token = CancellationHandle::new();
    let denied = rt
        .resume_from_checkpoint_with_step_resolution(
            cp.clone(),
            wrong,
            &token,
            true,
            store.clone(),
            None,
        )
        .await;
    assert!(matches!(denied, Err(RuntimeError::NodeFailed { .. })));
    assert_eq!(store.load("shared").await.unwrap(), Some(cp.clone()));
    let result = rt
        .resume_from_checkpoint_with_step_resolution(cp, ready, &token, true, store.clone(), None)
        .await;
    assert!(matches!(result, Err(RuntimeError::Waiting { node, .. }) if node == "left"));
}

#[tokio_orchestration::test]
async fn precise_durable_resolution_survives_wrong_target_retry_and_replay() {
    let (rt, store, cp) = setup(false).await;
    let durable = DurableRuntime::new(
        rt,
        store.clone(),
        Arc::new(MemoryIdempotencyStore::default()),
    );
    let target = StepResolution {
        step_id: cp.active_nodes[1].context.step_id.clone(),
        operation_id: "approval".into(),
        output: OrchestrationValue::text("right-result"),
    };
    let ambiguous = durable
        .resolve("command", "shared", "approval", target.output.clone())
        .await;
    assert!(matches!(ambiguous, Err(RuntimeError::InvalidInput(_))));
    for wrong in [
        StepResolution {
            step_id: "missing".into(),
            ..target.clone()
        },
        StepResolution {
            operation_id: "different".into(),
            ..target.clone()
        },
    ] {
        let denied = durable.resolve_step("command", "shared", wrong).await;
        assert!(matches!(denied, Err(RuntimeError::NodeFailed { .. })));
        assert_eq!(store.load("shared").await.unwrap(), Some(cp.clone()));
    }
    for _ in 0..2 {
        let result = durable
            .resolve_step("command", "shared", target.clone())
            .await;
        assert!(
            matches!(&result, Err(RuntimeError::Waiting { node, .. }) if node=="left"),
            "{result:?}"
        );
        let saved = store.load("shared").await.unwrap().unwrap();
        assert_eq!(saved.checkpoint_version, cp.checkpoint_version + 1);
        assert_eq!(saved.state.updated_by.as_deref(), Some("right"));
    }
    let stale = durable.resolve_step("stale", "shared", target).await;
    assert!(matches!(stale, Err(RuntimeError::NodeFailed { .. })));
    durable
        .resolve(
            "left-command",
            "shared",
            "approval",
            OrchestrationValue::text("left-result"),
        )
        .await
        .unwrap();
    let final_cp = store.load("shared").await.unwrap().unwrap();
    assert!(final_cp.completed);
    assert!(final_cp.active_nodes.is_empty());
}

#[tokio_orchestration::test]
async fn legacy_outcome_is_scoped_to_the_named_node() {
    let (_, _, mut cp) = setup(false).await;
    cp.active_nodes.swap(0, 1);
    for active in &mut cp.active_nodes {
        active.outcome = ActiveNodeOutcome::InFlight;
    }
    let i = cp.resolution_index("approval", None).unwrap();
    assert_eq!(cp.active_nodes[i].node.id, "left");
    assert!(cp
        .resolution_index("approval", Some(&cp.active_nodes[0].context.step_id))
        .is_err());
}

#[tokio_orchestration::test]
async fn wait_and_unknown_share_the_same_resolution_namespace() {
    let (_, _, mut cp) = setup(false).await;
    cp.active_nodes[1].outcome = ActiveNodeOutcome::Unknown {
        operation_id: "approval".into(),
        reason: "lost acknowledgement".into(),
    };
    assert!(matches!(
        cp.resolution_index("approval", None),
        Err(RuntimeError::InvalidInput(_))
    ));
    let right = cp.active_nodes[1].context.step_id.clone();
    assert_eq!(cp.resolution_index("approval", Some(&right)).unwrap(), 1);
    cp.active_nodes[0].context.step_id = right.clone();
    assert!(matches!(
        cp.resolution_index("approval", Some(&right)),
        Err(RuntimeError::InvalidInput(_))
    ));
}
