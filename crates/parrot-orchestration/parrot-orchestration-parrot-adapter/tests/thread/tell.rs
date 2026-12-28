use super::*;
use parrot_orchestration_core::{NodeContext, NodeOutcome, OrchestrationEvent};
use parrot_orchestration_parrot_adapter::{ActorTellJournal, ActorTellOutcome, ActorTellReceipt};
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, DurableError, EventStore,
    MemoryAtomicDurableStore, ResolutionProof, ResolutionStop, RunCheckpoint,
};

#[derive(Default)]
struct Transport {
    deliveries: Mutex<Vec<ActorNodeRequest>>,
    hold: tokio::sync::Notify,
    block: bool,
}

#[async_trait]
impl DeliveryReceiptProvider for Transport {
    async fn deliver_with_receipt(
        &self,
        _: &dyn ActorRef,
        request: ActorNodeRequest,
        timeout: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError> {
        let operation_id = request.operation_id.clone();
        assert!(timeout.is_some_and(|t| !t.is_zero() && t <= Duration::from_secs(30)));
        self.deliveries.lock().unwrap().push(request);
        if self.block {
            self.hold.notify_one();
            return std::future::pending().await;
        }
        Ok(DeliveryReceipt {
            operation_id,
            status: DeliveryReceiptStatus::Completed,
            detail: None,
        })
    }
}

#[derive(Default)]
struct FaultStore {
    inner: MemoryAtomicDurableStore,
    lose_version: AtomicUsize,
}

#[async_trait]
impl AtomicDurableStore for FaultStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        let version = request.checkpoint.checkpoint_version;
        self.inner.commit(request).await?;
        if self.lose_version.load(Ordering::SeqCst) == version as usize {
            return Err(DurableError::Unknown {
                operation_id: "commit".into(),
                reason: "lost ack".into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl CheckpointStore for FaultStore {
    async fn load(&self, key: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.inner.load(key).await
    }
    async fn save(&self, row: RunCheckpoint) -> Result<(), DurableError> {
        self.inner.save(row).await
    }
}

#[async_trait]
impl EventStore for FaultStore {
    async fn append(&self, e: OrchestrationEvent) -> Result<(), DurableError> {
        self.inner.append(e).await
    }
    async fn read(&self, key: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        self.inner.read(key).await
    }
}

fn journal(store: Arc<FaultStore>, actor: &str) -> ActorTellJournal {
    ActorTellJournal::new(store, "tenant", "app", "thread", actor).unwrap()
}

async fn dispatch(adapter: &ActorNodeAdapter, node: &NodeSpec, ctx: &NodeContext) {
    assert!(matches!(adapter.execute(node,ctx.clone()).await.unwrap(),
        NodeOutcome::Unknown{operation_id,..} if operation_id==format!("{}:{}",ctx.run_id,ctx.step_id)));
}

#[tokio::test]
async fn transport_success_does_not_settle_and_only_one_handler_can_claim() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let store = Arc::new(FaultStore::default());
    let target = journal(store.clone(), &actor.path());
    let other = journal(store.clone(), "different");
    let transport = Arc::new(Transport::default());
    let base = ActorNodeAdapter::new(actor.clone_boxed()).with_delivery_receipt(transport.clone());
    assert!(base.clone().with_durable_tell(other.clone()).is_err());
    let adapter = base.with_durable_tell(target.clone()).unwrap();
    let (mut node, ctx) = stream_fixture();
    node.timeout_ms = None;
    tokio::join!(
        dispatch(&adapter, &node, &ctx),
        dispatch(&adapter, &node, &ctx)
    );
    let request = transport.deliveries.lock().unwrap()[0].clone();
    assert!(other.claim(&request).await.is_err());
    for i in 0..5 {
        let mut modified = request.clone();
        match i {
            0 => modified.tenant_id.push('x'),
            1 => modified.input = OrchestrationValue::Null,
            2 => modified.deadline_unix_ms = Some(u64::MAX),
            3 => modified.idempotency_key.push('x'),
            _ => {
                modified.capabilities.names.insert("grant".into());
            }
        }
        assert!(target.claim(&modified).await.is_err());
    }
    let (a, b) = tokio::join!(target.claim(&request), target.claim(&request));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a.is_some(), b.is_some());
    let owner = a.or(b).unwrap();
    assert!(!target.withdraw_unclaimed(&node, &ctx).await.unwrap());
    assert!(target.claim(&request).await.unwrap().is_none());
    let receipt = owner
        .receipt("invoice-1", ActorTellOutcome::Completed)
        .unwrap();
    assert!(owner.receipt("", ActorTellOutcome::Completed).is_err());
    assert!(owner
        .receipt(
            "invoice",
            ActorTellOutcome::Failed {
                code: "body\n".into()
            }
        )
        .is_err());
    for field in ["outcome", "reference"] {
        let mut data = serde_json::to_value(&receipt).unwrap();
        data[field] = serde_json::json!("Cancelled");
        let forged: ActorTellReceipt = serde_json::from_value(data).unwrap();
        assert!(target.reconcile(&node, &ctx, &forged).await.is_err());
    }
    assert_eq!(
        adapter
            .resolution_proof(&node, &ctx, &request.operation_id)
            .await
            .unwrap(),
        ResolutionProof::Pending
    );
    store.lose_version.store(3, Ordering::SeqCst);
    owner.settle(&receipt).await.unwrap();
    target.reconcile(&node, &ctx, &receipt).await.unwrap();
    assert!(owner
        .settle(
            &owner
                .receipt("invoice-1", ActorTellOutcome::Cancelled)
                .unwrap()
        )
        .await
        .is_err());
    assert!(matches!(
        adapter.clone().execute(&node, ctx.clone()).await.unwrap(),
        NodeOutcome::Completed { .. }
    ));
    assert_eq!(
        adapter
            .resolution_proof(&node, &ctx, &request.operation_id)
            .await
            .unwrap(),
        ResolutionProof::Ready(OrchestrationValue::Null)
    );
    assert!(adapter
        .resolution_proof(&node, &ctx, "other")
        .await
        .is_err());
    let mut changed = ctx.clone();
    changed.flow_version += 1;
    assert!(adapter.recover_attempt(&node, &changed).await.is_err());
    dispatch(&adapter, &node, &changed).await;
    let key = target.ledger_key(&node, &ctx).unwrap();
    assert_eq!(store.read(&key).await.unwrap().len(), 3);
    let mut row = store.load(&key).await.unwrap().unwrap();
    row.state.value = OrchestrationValue::Null;
    store.save(row).await.unwrap();
    assert!(adapter.recover_attempt(&node, &ctx).await.is_err());
    dispatch(&adapter, &node, &ctx).await;
    assert_eq!(transport.deliveries.lock().unwrap().len(), 1);
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn cancellation_withdraws_only_unclaimed_tells_and_preserves_late_decisions() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let target = journal(Arc::new(FaultStore::default()), &actor.path());
    let transport = Arc::new(Transport {
        block: true,
        ..Default::default()
    });
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_delivery_receipt(transport.clone())
        .with_durable_tell(target.clone())
        .unwrap();
    let (node, mut ctx) = stream_fixture();
    for (i, late) in [
        None,
        Some(ActorTellOutcome::Cancelled),
        Some(ActorTellOutcome::Failed {
            code: "declined".into(),
        }),
        Some(ActorTellOutcome::Completed),
    ]
    .into_iter()
    .enumerate()
    {
        ctx.run_id = format!("cancel-{i}");
        let token = CancellationHandle::new();
        let (outcome, (request, claim)) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(
                adapter.execute_with_cancel(&node, ctx.clone(), &token),
                async {
                    transport.hold.notified().await;
                    let request = transport.deliveries.lock().unwrap()[i].clone();
                    let claim = if late.is_some() {
                        Some(target.claim(&request).await.unwrap().unwrap())
                    } else {
                        None
                    };
                    token.cancel();
                    (request, claim)
                }
            )
        })
        .await
        .unwrap();
        assert!(
            matches!(outcome,Ok(NodeOutcome::Unknown{operation_id,..}) if operation_id==request.operation_id)
        );
        assert!(target.claim(&request).await.unwrap().is_none());
        let proof = || adapter.resolution_proof(&node, &ctx, &request.operation_id);
        assert_eq!(
            target.withdraw_unclaimed(&node, &ctx).await.unwrap(),
            late.is_none()
        );
        if let Some(owner) = claim {
            assert_eq!(proof().await.unwrap(), ResolutionProof::Pending);
            owner
                .settle(&owner.receipt("invoice-id", late.clone().unwrap()).unwrap())
                .await
                .unwrap();
        }
        let expected = match late {
            Some(ActorTellOutcome::Failed { code }) => ResolutionProof::Stopped {
                cause: ResolutionStop::Failed(code),
                metering: None,
            },
            Some(ActorTellOutcome::Completed) => ResolutionProof::Ready(OrchestrationValue::Null),
            _ => ResolutionProof::Stopped {
                cause: ResolutionStop::Cancelled,
                metering: None,
            },
        };
        assert_eq!(proof().await.unwrap(), expected);
    }
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn lost_offer_and_claim_ack_never_grant_a_second_execution() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let store = Arc::new(FaultStore::default());
    let target = journal(store.clone(), &actor.path());
    let transport = Arc::new(Transport::default());
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_delivery_receipt(transport.clone())
        .with_durable_tell(target.clone())
        .unwrap();
    let (node, mut ctx) = stream_fixture();
    store.lose_version.store(1, Ordering::SeqCst);
    dispatch(&adapter, &node, &ctx).await;
    dispatch(&adapter, &node, &ctx).await;
    assert!(transport.deliveries.lock().unwrap().is_empty());
    assert!(target.withdraw_unclaimed(&node, &ctx).await.unwrap());
    ctx.run_id = "next".into();
    store.lose_version.store(2, Ordering::SeqCst);
    dispatch(&adapter, &node, &ctx).await;
    let request = transport.deliveries.lock().unwrap()[0].clone();
    assert!(matches!(
        target.claim(&request).await,
        Err(DurableError::Unknown { .. })
    ));
    assert!(target.claim(&request).await.unwrap().is_none());
    assert!(!target.withdraw_unclaimed(&node, &ctx).await.unwrap());
    assert_eq!(target.recover_attempt(&node, &ctx).await.unwrap(), None);
    dispatch(&adapter, &node, &ctx).await;
    assert_eq!(transport.deliveries.lock().unwrap().len(), 1);
    system.shutdown_internal().await.unwrap();
}
