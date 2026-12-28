use super::*;

fn runtime() -> InlineRuntime {
    InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![node("payment")], vec![]),
        NodeRegistry::default()
            .with_executor("replace", Arc::new(MemoryNode::new(|ctx| Ok(ctx.input)))),
    )
    .unwrap()
}

#[tokio::test]
async fn checkpoint_and_durable_stream_have_identical_events() {
    let store = Arc::new(MemoryAtomicDurableStore::default());
    let result = runtime()
        .run_with_checkpoint_store(
            "order",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            false,
            store.clone(),
        )
        .await
        .unwrap();
    let cp = store.load("order").await.unwrap().unwrap();
    assert_eq!(cp.events, result.events);
    assert!(!cp.events.is_empty());
    assert_eq!(store.events("order").await, result.events);
}

struct Delivery;
impl OutboxProjection for Delivery {
    fn project(
        &self,
        tenant: &str,
        event: &OrchestrationEvent,
    ) -> Result<Vec<OutboxRecord>, RuntimeError> {
        Ok(if event.kind == EventKind::NodeCompleted {
            vec![OutboxRecord {
                outbox_id: event.event_id.clone(),
                operation_id: event.step_id.clone().unwrap(),
                tenant_id: tenant.into(),
                payload: event.payload.clone().unwrap(),
                attempts: 0,
                delivered: false,
            }]
        } else {
            vec![]
        })
    }
}

async fn order(
    rt: &InlineRuntime,
    store: Arc<dyn CheckpointStore>,
) -> Result<RunResult, RuntimeError> {
    rt.run_with_cancel_and_budget_context_and_checkpoint(
        "order",
        OrchestrationValue::text("paid"),
        &CancellationHandle::new(),
        false,
        BudgetSnapshot::new(10, 5000),
        RunContextOverrides {
            tenant_id: "merchant".into(),
            ..Default::default()
        },
        store,
    )
    .await
}

#[derive(Default)]
struct LostAck(MemoryAtomicDurableStore);
#[async_trait]
impl CheckpointStore for LostAck {
    fn atomic_store(&self) -> Option<&dyn RuntimeAtomicStore> {
        Some(self)
    }
    async fn load(&self, id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.0.load(id).await
    }
    async fn save(&self, _: RunCheckpoint) -> Result<(), DurableError> {
        panic!("non-atomic save")
    }
}
#[async_trait]
impl EventStore for LostAck {
    async fn read(&self, id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        self.0.read(id).await
    }
    async fn append(&self, _: OrchestrationEvent) -> Result<(), DurableError> {
        panic!("non-atomic append")
    }
}
#[async_trait]
impl AtomicDurableStore for LostAck {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        let lose = !request.effects.is_empty();
        self.0.commit(request).await?;
        if lose {
            return Err(DurableError::Unknown {
                operation_id: "commit-42".into(),
                reason: "disconnect".into(),
            });
        }
        Ok(())
    }
}

#[tokio::test]
async fn lost_commit_reply_recovers_from_cursor_without_duplicate_effect() {
    let store = Arc::new(LostAck::default());
    let bus = EventBus::default();
    let mut observer = bus.subscribe();
    let rt = runtime()
        .with_outbox_projection(Arc::new(Delivery))
        .with_event_bus(bus);
    assert!(
        matches!(order(&rt,store.clone()).await,Err(RuntimeError::Unknown{operation_id,..}) if operation_id=="commit-42")
    );
    let saved = store.load("order").await.unwrap().unwrap();
    let mut visible = Vec::new();
    while let Ok(ev) = observer.try_recv() {
        visible.push(ev)
    }
    assert_eq!(visible, saved.events[..saved.events.len() - 1]);
    let page = store
        .0
        .read_from("order", None, visible.len())
        .await
        .unwrap();
    assert_eq!(page.events, visible);
    let cursor = page.next.unwrap();
    let result = rt
        .resume_from_checkpoint(saved, &CancellationHandle::new(), false, store.clone())
        .await
        .unwrap();
    let suffix = store.0.read_from("order", Some(&cursor), 20).await.unwrap();
    assert_eq!(suffix.events, result.events[cursor.offset..]);
    assert_eq!(store.0.pending_effects().await.len(), 1);
    assert_eq!(store.0.events("order").await, result.events);
}

#[tokio::test]
async fn failed_outbox_insertion_never_publishes_or_advances() {
    let store = Arc::new(MemoryAtomicDurableStore::default());
    let existing = OutboxRecord {
        tenant_id: "merchant".into(),
        outbox_id: "order:step:1:attempt:1:completed".into(),
        operation_id: "unrelated".into(),
        payload: OrchestrationValue::Null,
        attempts: 0,
        delivered: false,
    };
    store.enqueue(existing.clone()).await.unwrap();
    let bus = EventBus::default();
    let mut observer = bus.subscribe();
    let rt = runtime()
        .with_event_bus(bus)
        .with_outbox_projection(Arc::new(Delivery));
    assert!(order(&rt, store.clone()).await.is_err());
    let cp = store.load("order").await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::InFlight { .. }));
    let mut visible = Vec::new();
    while let Ok(ev) = observer.try_recv() {
        visible.push(ev)
    }
    assert_eq!(visible, cp.events);
    assert_eq!(store.events("order").await, cp.events);
    assert_eq!(store.pending_effects().await, vec![existing]);
}

#[tokio::test]
async fn separate_sinks_and_legacy_outbox_are_rejected_before_start() {
    let store = Arc::new(MemoryAtomicDurableStore::default());
    let rt = runtime().with_event_store(Arc::new(MemoryEventStore::default()));
    assert!(matches!(
        order(&rt, store.clone()).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert!(store.load("order").await.unwrap().is_none());
    let legacy = Arc::new(MemoryCheckpointStore::default());
    assert!(matches!(
        order(
            &runtime().with_outbox_projection(Arc::new(Delivery)),
            legacy.clone()
        )
        .await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert!(legacy.load("order").await.unwrap().is_none());
    let result = order(&runtime().with_event_store(store.clone()), store.clone())
        .await
        .unwrap();
    assert_eq!(result.events, store.events("order").await);
}

#[tokio::test]
async fn legacy_checkpoint_repair_preserves_history_without_projection_or_rebroadcast() {
    let original = Arc::new(LostAck::default());
    let rt = runtime().with_outbox_projection(Arc::new(Delivery));
    assert!(matches!(
        order(&rt, original.clone()).await,
        Err(RuntimeError::Unknown { .. })
    ));
    let cp = original.load("order").await.unwrap().unwrap();
    assert_eq!(cp.events.last().unwrap().kind, EventKind::NodeCompleted);
    for count in [0, 2] {
        let upgraded = Arc::new(MemoryAtomicDurableStore::default());
        upgraded.save(cp.clone()).await.unwrap();
        upgraded
            .append_batch(cp.events[..count].to_vec())
            .await
            .unwrap();
        let bus = EventBus::default();
        let mut receiver = bus.subscribe();
        let result = rt
            .clone()
            .with_event_bus(bus)
            .resume_from_checkpoint(
                cp.clone(),
                &CancellationHandle::new(),
                false,
                upgraded.clone(),
            )
            .await
            .unwrap();
        assert_eq!(upgraded.events("order").await, result.events);
        assert!(upgraded.pending_effects().await.is_empty());
        assert_eq!(receiver.try_recv().unwrap().kind, EventKind::RunCompleted);
        assert!(receiver.try_recv().is_err());
    }
    let corrupt = Arc::new(MemoryAtomicDurableStore::default());
    corrupt.save(cp.clone()).await.unwrap();
    corrupt.append(cp.events[1].clone()).await.unwrap();
    assert!(rt
        .resume_from_checkpoint(
            cp.clone(),
            &CancellationHandle::new(),
            false,
            corrupt.clone()
        )
        .await
        .is_err());
    assert_eq!(corrupt.load("order").await.unwrap().unwrap(), cp);
    assert_eq!(corrupt.events("order").await, vec![cp.events[1].clone()]);
}

#[tokio::test]
async fn control_plane_reads_committed_suffix_after_reopen() {
    let db = Arc::new(MemoryAtomicDurableStore::default());
    let result = order(&runtime(), db.clone()).await.unwrap();
    let offset = result.events.len() as u64;
    let appended = OrchestrationEvent {
        run_id: "order".into(),
        event_id: "after-commit".into(),
        node_id: None,
        step_id: None,
        kind: EventKind::ExternalEventAccepted,
        payload: None,
    };
    db.append_batch_if("order", offset, vec![appended.clone()])
        .await
        .unwrap();
    let plane = MemoryControlPlane::new(runtime()).with_checkpoint_store(db.clone());
    assert_eq!(
        plane.events("merchant", "order", offset, 1).await.unwrap(),
        vec![appended]
    );
    assert!(plane.events("foreign", "order", offset, 1).await.is_err());
    assert!(plane
        .events("merchant", "order", u64::MAX, 1)
        .await
        .unwrap()
        .is_empty());
    assert!(plane
        .events("merchant", "order", offset, 0)
        .await
        .unwrap()
        .is_empty());
    let next = plane
        .event_page("merchant", "order", None, offset as usize)
        .await
        .unwrap()
        .next
        .unwrap();
    assert_eq!(next.offset, offset as usize);
    let fresh = MemoryControlPlane::new(runtime()).with_checkpoint_store(db);
    let empty = fresh
        .event_page("merchant", "order", Some(&next), 0)
        .await
        .unwrap();
    assert_eq!(empty.next.as_ref(), Some(&next));
    let page = fresh
        .event_page("merchant", "order", Some(&next), usize::MAX)
        .await
        .unwrap();
    assert_eq!(page.events[0].event_id, "after-commit");
    assert!(page.next.is_none());
    let other = EventCursor {
        run_id: "other".into(),
        offset: 0,
    };
    assert!(matches!(
        fresh.event_page("merchant", "order", Some(&other), 1).await,
        Err(ControlPlaneError::Rejected(_))
    ));
}

#[tokio::test]
async fn control_plane_rejects_missing_or_divergent_atomic_history() {
    let db = Arc::new(MemoryAtomicDurableStore::default());
    order(&runtime(), db.clone()).await.unwrap();
    let checkpoint = db.load("order").await.unwrap().unwrap();
    let damaged = Arc::new(MemoryAtomicDurableStore::default());
    damaged.bind_run_tenant("order", "merchant").await.unwrap();
    damaged.save(checkpoint.clone()).await.unwrap();
    let plane = MemoryControlPlane::new(runtime()).with_checkpoint_store(damaged.clone());
    assert!(matches!(
        plane.events("merchant", "order", 0, 1).await,
        Err(ControlPlaneError::Durable(_))
    ));
    damaged.append(checkpoint.events[1].clone()).await.unwrap();
    assert!(matches!(
        plane.events("merchant", "order", 0, 1).await,
        Err(ControlPlaneError::Durable(_))
    ));

    let legacy = Arc::new(MemoryCheckpointStore::default());
    legacy.bind_run_tenant("order", "merchant").await.unwrap();
    legacy.save(checkpoint.clone()).await.unwrap();
    let legacy = MemoryControlPlane::new(runtime()).with_checkpoint_store(legacy);
    let page = legacy
        .event_page("merchant", "order", None, 1)
        .await
        .unwrap();
    assert_eq!(page.events, checkpoint.events[..1]);
    assert_eq!(page.next.unwrap().offset, 1);
}
