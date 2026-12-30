use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct ReceiptProbe {
    reads: AtomicUsize,
    confirmations: AtomicUsize,
}

#[async_trait]
impl NodeExecutor for ReceiptProbe {
    fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some("original".into())
    }

    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        Ok(NodeOutcome::Unknown {
            operation_id: "original".into(),
            reason: "missing reply".into(),
        })
    }

    async fn resolution_proof(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
        _: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(ResolutionProof::Ready(OrchestrationValue::text("settled")))
    }

    async fn confirm_resolution(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
        _: &str,
        _: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        self.confirmations.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

async fn unknown_checkpoint(legacy: bool) -> (InlineRuntime, Arc<ReceiptProbe>, RunCheckpoint) {
    let probe = Arc::new(ReceiptProbe::default());
    let rt = InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![node("charge")], vec![]),
        NodeRegistry::default().with_executor("replace", probe.clone()),
    )
    .unwrap();
    let store = Arc::new(MemoryCheckpointStore::default());
    assert!(matches!(
        rt.run_with_checkpoint_store(
            "billing",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            false,
            store.clone(),
        )
        .await,
        Err(RuntimeError::Unknown { .. })
    ));
    let mut cp = store.load("billing").await.unwrap().unwrap();
    if legacy {
        let mut wire = serde_json::to_value(cp).unwrap();
        wire["active_nodes"][0]
            .as_object_mut()
            .unwrap()
            .remove("outcome");
        cp = serde_json::from_value(wire).unwrap();
    }
    (rt, probe, cp)
}

#[tokio_orchestration::test]
async fn recovery_identity_legacy_receipt_is_discoverable() {
    let (rt, probe, cp) = unknown_checkpoint(true).await;
    let ready = rt
        .ready_step_resolution(&cp)
        .await
        .unwrap()
        .expect("missing receipt");
    assert_eq!(ready.operation_id, "original");
    assert_eq!(ready.step_id, cp.active_nodes[0].context.step_id);
    assert_eq!(probe.reads.load(Ordering::SeqCst), 1);
}

#[tokio_orchestration::test]
async fn recovery_identity_legacy_receipt_requires_confirmation() {
    let (rt, probe, cp) = unknown_checkpoint(true).await;
    let store = Arc::new(MemoryCheckpointStore::default());
    store.save(cp.clone()).await.unwrap();
    let result = rt
        .resume_from_checkpoint_with_resolution(
            cp,
            "original",
            OrchestrationValue::text("settled"),
            &CancellationHandle::new(),
            false,
            store,
        )
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("settled"));
    assert_eq!(probe.confirmations.load(Ordering::SeqCst), 1);
}

async fn reject_mismatch(legacy: bool) {
    let (rt, probe, mut cp) = unknown_checkpoint(legacy).await;
    if let CheckpointStatus::Unknown { operation_id, .. } = &mut cp.status {
        *operation_id = "other".into();
    }
    if let ActiveNodeOutcome::Unknown { operation_id, .. } = &mut cp.active_nodes[0].outcome {
        *operation_id = "other".into();
    }
    let store = Arc::new(MemoryCheckpointStore::default());
    store.save(cp.clone()).await.unwrap();
    let result = rt
        .resume_from_checkpoint_with_resolution(
            cp.clone(),
            "other",
            OrchestrationValue::text("settled"),
            &CancellationHandle::new(),
            false,
            store.clone(),
        )
        .await;
    assert!(
        matches!(result, Err(RuntimeError::Unknown { ref operation_id, .. }) if operation_id == "original"),
        "{result:?}"
    );
    assert_eq!(
        probe.reads.load(Ordering::SeqCst),
        0,
        "queried wrong operation"
    );
    assert!(rt.ready_step_resolution(&cp).await.is_err());
    assert_eq!(probe.reads.load(Ordering::SeqCst), 0);
    assert_eq!(probe.confirmations.load(Ordering::SeqCst), 0);
    assert_eq!(store.load("billing").await.unwrap().unwrap(), cp);
}

#[tokio_orchestration::test]
async fn recovery_identity_checks_binding_before_query() {
    reject_mismatch(false).await;
}

#[tokio_orchestration::test]
async fn recovery_identity_legacy_mismatch_preserves_checkpoint() {
    reject_mismatch(true).await;
}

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

pub(super) async fn setup(
    right_ready: bool,
) -> (InlineRuntime, Arc<MemoryCheckpointStore>, RunCheckpoint) {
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
async fn replay_rejects_other_runs_and_start_keys() {
    let (rt, store, cp) = setup(false).await;
    let keys = Arc::new(MemoryIdempotencyStore::default());
    let durable = DurableRuntime::new(rt, store, keys);
    assert!(matches!(
        durable
            .resolve_step("partial", "shared", step(&cp, 1))
            .await,
        Err(RuntimeError::Waiting { .. })
    ));
    let original = durable
        .resolve_step("finish", "shared", step(&cp, 0))
        .await
        .unwrap();
    let other = durable
        .resolve("finish", "other", "approval", OrchestrationValue::Null)
        .await;
    assert!(
        matches!(other, Err(RuntimeError::InvalidInput(_))),
        "{other:?}"
    );
    assert!(durable
        .run("finish", "shared", OrchestrationValue::Null)
        .await
        .is_err());
    assert_eq!(
        durable
            .run("start", "shared", OrchestrationValue::Null)
            .await
            .unwrap(),
        original
    );
    assert!(durable
        .resolve("start", "shared", "approval", OrchestrationValue::Null)
        .await
        .is_err());
}

pub(super) fn step(cp: &RunCheckpoint, i: usize) -> StepResolution {
    StepResolution {
        step_id: cp.active_nodes[i].context.step_id.clone(),
        operation_id: "approval".into(),
        output: OrchestrationValue::text(&cp.active_nodes[i].node.id),
    }
}

#[tokio_orchestration::test]
async fn replay_rejects_changed_intent_at_partial_and_terminal_checkpoints() {
    let (rt, store, cp) = setup(false).await;
    let keys = Arc::new(MemoryIdempotencyStore::default());
    let durable = DurableRuntime::new(rt, store.clone(), keys);
    let right = step(&cp, 1);
    assert!(matches!(
        durable
            .resolve_step("review", "shared", right.clone())
            .await,
        Err(RuntimeError::Waiting { .. })
    ));
    for terminal in [false, true] {
        if terminal {
            durable
                .resolve_step("finish", "shared", step(&cp, 0))
                .await
                .unwrap();
        }
        let saved = store.load("shared").await.unwrap();
        for changed in [
            step(&cp, 0),
            StepResolution {
                operation_id: "another".into(),
                ..right.clone()
            },
            StepResolution {
                output: OrchestrationValue::Null,
                ..right.clone()
            },
        ] {
            let result = durable.resolve_step("review", "shared", changed).await;
            assert!(
                matches!(result, Err(RuntimeError::InvalidInput(_))),
                "{result:?}"
            );
        }
        let downgrade = durable
            .resolve("review", "shared", "approval", right.output.clone())
            .await;
        assert!(
            matches!(downgrade, Err(RuntimeError::InvalidInput(_))),
            "{downgrade:?}"
        );
        let replay = durable
            .resolve_step("review", "shared", right.clone())
            .await;
        if terminal {
            assert!(replay.is_ok());
        } else {
            assert!(matches!(replay, Err(RuntimeError::Waiting { .. })));
        }
        assert_eq!(store.load("shared").await.unwrap(), saved);
    }
}

#[tokio_orchestration::test]
async fn replay_recovers_committed_resolution_after_cache_loss() {
    let (rt, store, cp) = setup(false).await;
    for i in [1, 0] {
        let key = format!("review-{i}");
        let apply = || {
            DurableRuntime::new(
                rt.clone(),
                store.clone(),
                Arc::new(MemoryIdempotencyStore::default()),
            )
        };
        let before = apply().resolve_step(&key, "shared", step(&cp, i)).await;
        let saved = store.load("shared").await.unwrap();
        let after = apply().resolve_step(&key, "shared", step(&cp, i)).await;
        if i == 1 {
            assert!(matches!(before, Err(RuntimeError::Waiting { .. })));
            assert!(
                matches!(after, Err(RuntimeError::Waiting { .. })),
                "{after:?}"
            );
        } else {
            assert_eq!(before.unwrap(), after.unwrap());
        }
        assert_eq!(store.load("shared").await.unwrap(), saved);
    }
}

#[tokio_orchestration::test]
async fn unknown_confirmation_is_not_repeated_after_cache_write_failure() {
    struct Payment(std::sync::atomic::AtomicUsize);
    #[async_trait]
    impl NodeExecutor for Payment {
        async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            Ok(NodeOutcome::Unknown {
                operation_id: "charge".into(),
                reason: "lost".into(),
            })
        }
        async fn confirm_resolution(
            &self,
            _: &NodeSpec,
            _: &NodeContext,
            op: &str,
            _: &OrchestrationValue,
        ) -> Result<(), RuntimeError> {
            assert_eq!(op, "charge");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct FailOnce(MemoryIdempotencyStore, std::sync::atomic::AtomicBool);
    #[async_trait]
    impl IdempotencyStore for FailOnce {
        async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
            self.0.get(key).await
        }
        async fn put(&self, _: String, _: RunResult) -> Result<(), DurableError> {
            panic!("unfenced publication")
        }
        async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
            self.0.claim_lease(key).await
        }
        async fn renew_lease(
            &self,
            lease: &IdempotencyLease,
            ttl: u64,
        ) -> Result<IdempotencyLease, DurableError> {
            self.0.renew_lease(lease, ttl).await
        }
        async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
            self.0.release_lease(lease).await
        }
        async fn put_lease(
            &self,
            lease: &IdempotencyLease,
            value: RunResult,
        ) -> Result<(), DurableError> {
            if self.1.swap(false, Ordering::SeqCst) {
                // The injected failure is known to precede the write.
                self.0.release_lease(lease).await?;
                return Err(DurableError::Store("cache write failed".into()));
            }
            self.0.put_lease(lease, value).await
        }
    }
    let payment = Arc::new(Payment(0.into()));
    let rt = InlineRuntime::new(
        "app",
        "payment",
        flow(vec![node("pay")], vec![]),
        NodeRegistry::default().with_executor("replace", payment.clone()),
    )
    .unwrap();
    let store = Arc::new(MemoryCheckpointStore::default());
    let durable = DurableRuntime::new(
        rt,
        store.clone(),
        Arc::new(FailOnce(Default::default(), true.into())),
    );
    assert!(matches!(
        durable
            .run("start", "order", OrchestrationValue::Null)
            .await,
        Err(RuntimeError::Unknown { .. })
    ));
    let submit = |value| {
        durable.resolve(
            "receipt",
            "order",
            "charge",
            OrchestrationValue::Bool(value),
        )
    };
    assert!(
        matches!(submit(true).await, Err(RuntimeError::NodeFailed { message, .. }) if message.contains("cache write failed"))
    );
    let saved = store.load("order").await.unwrap().unwrap();
    assert!(saved.completed);
    assert!(matches!(
        submit(false).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    for _ in 0..2 {
        assert_eq!(
            submit(true).await.unwrap().output,
            OrchestrationValue::Bool(true)
        );
    }
    assert_eq!(payment.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.load("order").await.unwrap(), Some(saved));
}

#[tokio_orchestration::test]
async fn checkpoint_boundary_never_infers_cas_from_load_and_save() {
    #[derive(Default)]
    struct Plain(AtomicUsize);
    #[async_trait]
    impl CheckpointStore for Plain {
        async fn load(&self, _: &str) -> Result<Option<RunCheckpoint>, DurableError> {
            Ok(None)
        }
        async fn save(&self, _: RunCheckpoint) -> Result<(), DurableError> {
            tokio_orchestration::task::yield_now().await;
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let plain = Plain::default();
    let (_, _, mut cp) = setup(false).await;
    cp.checkpoint_version = 1;
    let (a, b) = tokio_orchestration::join!(
        plain.compare_and_set("shared", 0, cp.clone()),
        plain.compare_and_set_cas("shared", 0, cp.clone()),
    );
    assert!(
        a.is_err() && b.is_err(),
        "unsupported CAS writes: {a:?} {b:?}"
    );
    assert_eq!(plain.0.load(Ordering::SeqCst), 0);
}

#[tokio_orchestration::test]
async fn checkpoint_boundary_plain_cas_cannot_claim_fencing() {
    #[derive(Default)]
    struct VersionOnly(AtomicUsize);
    #[async_trait]
    impl CheckpointStore for VersionOnly {
        async fn load(&self, _: &str) -> Result<Option<RunCheckpoint>, DurableError> {
            Ok(None)
        }
        async fn save(&self, _: RunCheckpoint) -> Result<(), DurableError> {
            panic!("unexpected save")
        }
        async fn compare_and_set(
            &self,
            _: &str,
            _: u64,
            _: RunCheckpoint,
        ) -> Result<(), DurableError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let store = VersionOnly::default();
    let (_, _, mut cp) = setup(false).await;
    cp.checkpoint_version = 1;
    for token in [0, 7] {
        cp.fencing_token = token;
        let result = store
            .compare_and_set_fenced("shared", 0, token, cp.clone())
            .await;
        assert!(matches!(result, Err(DurableError::Fenced)), "{result:?}");
    }
    assert_eq!(store.0.load(Ordering::SeqCst), 0);
}

#[tokio_orchestration::test]
async fn failed_read_after_partial_commit_releases_lease_for_exact_recovery() {
    struct LostRead(Arc<MemoryCheckpointStore>, std::sync::atomic::AtomicBool);
    #[async_trait]
    impl CheckpointStore for LostRead {
        async fn load(&self, run: &str) -> Result<Option<RunCheckpoint>, DurableError> {
            if self.1.swap(false, Ordering::SeqCst) {
                return Err(DurableError::Store("lost post-commit read".into()));
            }
            self.0.load(run).await
        }
        async fn save(&self, cp: RunCheckpoint) -> Result<(), DurableError> {
            self.0.save(cp).await
        }
        async fn compare_and_set_fenced(
            &self,
            run: &str,
            expected: u64,
            token: u64,
            cp: RunCheckpoint,
        ) -> Result<(), DurableError> {
            self.0
                .compare_and_set_fenced(run, expected, token, cp)
                .await?;
            self.1.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
    let (rt, store, cp) = setup(false).await;
    let keys = Arc::new(MemoryIdempotencyStore::default());
    let durable = DurableRuntime::new(
        rt,
        Arc::new(LostRead(store.clone(), false.into())),
        keys.clone(),
    )
    .with_idempotency_lease_ttl_ms(60_000);
    let retry = || durable.resolve_step("recover", "shared", step(&cp, 1));
    assert!(
        matches!(retry().await, Err(RuntimeError::NodeFailed { message, .. }) if message.contains("lost post-commit read"))
    );
    let saved = store.load("shared").await.unwrap().unwrap();
    assert_eq!(saved.checkpoint_version, cp.checkpoint_version + 1);
    assert!(keys.get("recover").await.unwrap().is_none());
    assert!(matches!(
        durable
            .resolve_step("recover", "shared", step(&cp, 0))
            .await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert!(matches!(retry().await, Err(RuntimeError::Waiting { .. })));
    assert!(keys.get("recover").await.unwrap().is_some());
    assert_eq!(store.load("shared").await.unwrap(), Some(saved));
}

#[tokio_orchestration::test]
async fn legacy_cache_cannot_establish_a_resolution_and_bad_history_is_rejected() {
    let (rt, store, cp) = setup(false).await;
    let keys = Arc::new(MemoryIdempotencyStore::default());
    let durable = DurableRuntime::new(rt.clone(), store.clone(), keys);
    assert!(matches!(
        durable.resolve_step("review", "shared", step(&cp, 1)).await,
        Err(RuntimeError::Waiting { .. })
    ));
    let updated = store.load("shared").await.unwrap().unwrap();
    let mut legacy = serde_json::to_value(&updated).unwrap();
    legacy["admission"]
        .as_object_mut()
        .unwrap()
        .remove("resolution_digests")
        .unwrap();
    let mut old: RunCheckpoint = serde_json::from_value(legacy).unwrap();
    rt.validate_checkpoint(&old).unwrap();
    store.save(old.clone()).await.unwrap();
    assert!(matches!(
        durable.resolve_step("review", "shared", step(&cp, 1)).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert_eq!(store.load("shared").await.unwrap().as_ref(), Some(&old));
    old.admission
        .as_mut()
        .unwrap()
        .resolution_digests
        .insert("not-a-digest".into(), [0; 32]);
    assert!(rt.validate_checkpoint(&old).is_err());
    old.admission.as_mut().unwrap().resolution_digests = (0..=old.steps)
        .map(|i| (format!("{i:064x}"), [0; 32]))
        .collect();
    assert!(rt.validate_checkpoint(&old).is_err());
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
async fn recovery_identity_resolving_sibling_preserves_inherited_wait() {
    let (rt, _, mut cp) = setup(true).await;
    cp.active_nodes[0].outcome = ActiveNodeOutcome::InFlight;
    let store = Arc::new(MemoryCheckpointStore::default());
    store.save(cp.clone()).await.unwrap();
    let result = rt
        .resume_ready_checkpoint(cp, &CancellationHandle::new(), true, store.clone(), None)
        .await;
    assert!(
        matches!(result, Err(RuntimeError::Waiting { ref node, .. }) if node == "left"),
        "{result:?}"
    );
    let pending = store.load("shared").await.unwrap().unwrap();
    assert_eq!(pending.active_nodes.len(), 1);
    assert_eq!(pending.state.updated_by.as_deref(), Some("right"));
    assert!(matches!(
        &pending.active_nodes[0].outcome,
        ActiveNodeOutcome::Waiting { wait } if wait.key == "approval"
    ));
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
