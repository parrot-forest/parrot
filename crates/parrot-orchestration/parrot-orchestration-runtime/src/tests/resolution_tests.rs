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
        .run_with_cancel_and_budget_context_and_checkpoint(
            "shared",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            true,
            BudgetSnapshot::new(10, 10_000),
            RunContextOverrides {
                tenant_id: "reviews".into(),
                ..Default::default()
            },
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
async fn step_command_checks_owner_version_and_payload_before_mutating() {
    let (rt, store, original) = setup(false).await;
    store.bind_run_tenant("shared", "reviews").await.unwrap();
    let plane = MemoryControlPlane::new(rt).with_checkpoint_store(store.clone());
    let submit = |id: &str, version: u64, index: usize| CommandEnvelope {
        command_id: id.into(),
        tenant_id: "reviews".into(),
        actor_id: "reviewer".into(),
        trace: Default::default(),
        deadline_unix_ms: None,
        command: RunCommand::ResolveStep {
            run_id: "shared".into(),
            expected_version: version,
            resolution: StepResolution {
                step_id: original.active_nodes[index].context.step_id.clone(),
                operation_id: "approval".into(),
                output: OrchestrationValue::text("accepted"),
            },
        },
    };
    let version = original.checkpoint_version;
    let right = submit("right", version, 1);
    // A binding alone must never override the checkpoint's admitted tenant.
    let inconsistent = Arc::new(MemoryCheckpointStore::default());
    inconsistent
        .bind_run_tenant("shared", "other")
        .await
        .unwrap();
    inconsistent.save(original.clone()).await.unwrap();
    let wrong = MemoryControlPlane::new(plane.runtime.as_ref().clone())
        .with_checkpoint_store(inconsistent.clone());
    assert!(matches!(
        wrong.submit(CommandEnvelope { tenant_id: "other".into(), ..right.clone() }).await,
        Err(ControlPlaneError::Rejected(message)) if message.contains("durable tenant mismatch")
    ));
    assert_eq!(
        inconsistent.load("shared").await.unwrap().as_ref(),
        Some(&original)
    );
    let bytes = serde_json::to_vec(&right).unwrap();
    assert_eq!(
        serde_json::from_slice::<CommandEnvelope>(&bytes).unwrap(),
        right
    );
    for invalid in [
        submit("missing", 0, 1),
        submit("future", version + 1, 1),
        CommandEnvelope {
            actor_id: " ".into(),
            ..right.clone()
        },
        CommandEnvelope {
            tenant_id: "other".into(),
            ..right.clone()
        },
        CommandEnvelope {
            deadline_unix_ms: Some(0),
            ..right.clone()
        },
    ] {
        assert!(plane.submit(invalid).await.is_err());
        assert_eq!(
            store.load("shared").await.unwrap().as_ref(),
            Some(&original)
        );
    }
    let receipt = plane.submit(right.clone()).await.unwrap();
    assert_eq!(receipt.status, RunStatus::Waiting);
    assert_eq!(receipt.checkpoint_version, version + 1);
    let partial = store.load("shared").await.unwrap().unwrap();
    assert_eq!(partial.state.updated_by.as_deref(), Some("right"));
    assert!(matches!(
        plane.submit(submit("right", version, 0)).await,
        Err(ControlPlaneError::IdempotencyConflict(_))
    ));
    assert!(matches!(
        plane
            .submit(CommandEnvelope {
                actor_id: "other".into(),
                ..right.clone()
            })
            .await,
        Err(ControlPlaneError::Rejected(_))
    ));
    assert!(matches!(
        plane.submit(submit("stale", version, 0)).await,
        Err(ControlPlaneError::Rejected(message)) if message.contains("stale resolution checkpoint")
    ));
    assert_eq!(store.load("shared").await.unwrap(), Some(partial));
    let done = plane.submit(submit("left", version + 1, 0)).await.unwrap();
    assert_eq!(done.status, RunStatus::Completed);
    assert_eq!(plane.submit(right).await.unwrap(), receipt);
    assert!(store.load("shared").await.unwrap().unwrap().completed);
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
