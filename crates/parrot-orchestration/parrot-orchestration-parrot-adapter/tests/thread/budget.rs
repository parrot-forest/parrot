use super::store::FaultStore;
use super::*;
use parrot_orchestration_core::{BudgetSnapshot, NodeOutcome};
use parrot_orchestration_parrot_adapter::{
    ActorStreamCommand, ActorStreamItem, ActorStreamJournal, ActorStreamServer, ActorTellJournal,
};

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn uncertain(outcome: NodeOutcome) {
    assert!(
        matches!(&outcome, NodeOutcome::Unknown { operation_id, .. }
        if operation_id == "run:run:step"),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn exhausted_parent_does_not_enter_the_mailbox() {
    let system = ThreadActorSystem::shared(Default::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let actor = system
        .spawn_root_typed_thread(
            FailingActor {
                calls: calls.clone(),
            },
            EmptyConfig,
        )
        .await
        .unwrap();
    let adapter = ActorNodeAdapter::new(actor.clone_boxed());
    let (node, mut ctx) = stream_fixture();
    let mut results = Vec::new();
    for (limit, consumed) in [(0, 0), (100, 100), (100, 101)] {
        ctx.budget = BudgetSnapshot::new(5, limit);
        ctx.budget.consumed_wall_time_ms = consumed;
        results.push(adapter.execute(&node, ctx.clone()).await);
    }
    system.shutdown_internal().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    for result in results {
        uncertain(result.unwrap());
    }
}

#[tokio::test]
async fn expired_budget_precedes_durable_admission_and_sink_allocation() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let store = Arc::new(FaultStore::default());
    let journal =
        ActorTellJournal::new(store.clone(), "tenant", "app", "thread", &actor.path()).unwrap();
    let base = ActorNodeAdapter::new(actor.clone_boxed());
    let tell = base.clone().with_durable_tell(journal).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let sinks = count.clone();
    let stream = base
        .with_durable_stream(
            ActorStreamJournal::new(store.clone()),
            "reader",
            move |_| {
                sinks.fetch_add(1, Ordering::SeqCst);
                Arc::new(RecordingStreamSink::default())
            },
        )
        .unwrap();
    let (node, mut ctx) = stream_fixture();
    ctx.deadline_unix_ms = Some(now() + 30_000);
    ctx.budget = BudgetSnapshot::new(5, 100);
    ctx.budget.consumed_wall_time_ms = 100;
    let a = tell.execute(&node, ctx.clone()).await;
    let b = stream.execute(&node, ctx).await;
    system.shutdown_internal().await.unwrap();
    assert!(
        store.windows.lock().unwrap().is_empty(),
        "attempted to write a durable admission"
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    uncertain(a.unwrap());
    uncertain(b.unwrap());
}

#[derive(Default)]
struct Receipt {
    observed: Mutex<Vec<(u64, Duration)>>,
    stall: Duration,
}

#[async_trait]
impl DeliveryReceiptProvider for Receipt {
    async fn deliver_with_receipt(
        &self,
        _: &dyn ActorRef,
        request: ActorNodeRequest,
        timeout: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError> {
        self.observed
            .lock()
            .unwrap()
            .push((request.deadline_unix_ms.unwrap(), timeout.unwrap()));
        // Complete in one poll, even when the caller's timer is ready.
        std::thread::sleep(self.stall);
        Ok(DeliveryReceipt {
            operation_id: request.operation_id,
            status: DeliveryReceiptStatus::Completed,
            detail: None,
        })
    }
}

#[tokio::test]
async fn parent_remaining_time_caps_wire_and_local_timeout() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let receipt = Arc::new(Receipt::default());
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_tell()
        .with_delivery_receipt(receipt.clone());
    let (node, mut ctx) = stream_fixture();
    ctx.budget = BudgetSnapshot::new(5, 10_000);
    ctx.budget.consumed_wall_time_ms = 9_750;
    for deadline in [None, Some(now() + 5000), Some(now() + 200)] {
        ctx.deadline_unix_ms = deadline;
        assert!(matches!(
            adapter.execute(&node, ctx.clone()).await.unwrap(),
            NodeOutcome::Completed { .. }
        ));
    }
    system.shutdown_internal().await.unwrap();
    let limits = receipt.observed.lock().unwrap();
    assert_eq!(limits.len(), 3);
    for ((deadline, timeout), cap) in limits.iter().zip([250, 250, 200]) {
        assert!(
            *timeout <= Duration::from_millis(cap),
            "transport got {timeout:?}"
        );
        assert!(*deadline <= now() + cap);
    }
}

#[tokio::test]
async fn non_yielding_late_receipt_cannot_report_success() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let receipt = Arc::new(Receipt {
        stall: Duration::from_millis(80),
        ..Default::default()
    });
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_tell()
        .with_delivery_receipt(receipt.clone());
    let (mut node, ctx) = stream_fixture();
    node.timeout_ms = Some(40);
    let result = adapter.execute(&node, ctx).await.unwrap();
    system.shutdown_internal().await.unwrap();
    assert_eq!(receipt.observed.lock().unwrap().len(), 1);
    uncertain(result);
}

struct SummaryActor(ActorStreamServer);

impl Actor for SummaryActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn state(&self) -> ActorState {
        ActorState::Running
    }

    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let command = message.downcast::<ActorStreamCommand>().unwrap();
            let frame = self
                .0
                .handle(*command, |_| {
                    futures::stream::iter([ActorStreamItem::Complete(OrchestrationValue::Null)])
                })
                .await;
            Ok(Box::new(frame) as BoxedMessage)
        })
    }
}

#[derive(Default)]
struct BlockingSink {
    block_close: bool,
    sent: AtomicUsize,
    closed: AtomicUsize,
    cancelled: AtomicUsize,
}

#[async_trait]
impl StreamSink for BlockingSink {
    async fn send(&self, _: StreamChunk) -> Result<(), StreamSinkError> {
        if self.sent.fetch_add(1, Ordering::SeqCst) == 0 && !self.block_close {
            std::thread::sleep(Duration::from_millis(250));
        }
        Ok(())
    }
    async fn close(&self) -> Result<(), StreamSinkError> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        if self.block_close {
            std::thread::sleep(Duration::from_millis(250));
        }
        Ok(())
    }
    async fn cancel(&self, _: &str) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn late_aggregate_send_stops_before_next_chunk_and_close() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(StreamActor, EmptyConfig)
        .await
        .unwrap();
    let sink = Arc::new(BlockingSink::default());
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_stream()
        .with_stream_sink(sink.clone());
    let (mut node, ctx) = stream_fixture();
    node.timeout_ms = Some(150);
    let result = adapter.execute(&node, ctx).await.unwrap();
    system.shutdown_internal().await.unwrap();
    assert_eq!(sink.sent.load(Ordering::SeqCst), 1);
    assert_eq!(sink.closed.load(Ordering::SeqCst), 0);
    assert_eq!(sink.cancelled.load(Ordering::SeqCst), 1);
    uncertain(result);
}

#[tokio::test]
async fn late_incremental_close_cannot_report_completion() {
    let system = ThreadActorSystem::shared(Default::default());
    let server = ActorStreamServer::new(std::num::NonZeroUsize::MIN, Duration::from_secs(5));
    let actor = system
        .spawn_root_typed_thread(SummaryActor(server), EmptyConfig)
        .await
        .unwrap();
    let sink = Arc::new(BlockingSink {
        block_close: true,
        ..Default::default()
    });
    let target = sink.clone();
    let adapter =
        ActorNodeAdapter::new(actor.clone_boxed()).with_incremental_stream(move |_| target.clone());
    let (mut node, ctx) = stream_fixture();
    node.timeout_ms = Some(150);
    let result = adapter.execute(&node, ctx).await.unwrap();
    system.shutdown_internal().await.unwrap();
    assert_eq!(sink.sent.load(Ordering::SeqCst), 1);
    assert_eq!(sink.closed.load(Ordering::SeqCst), 1);
    uncertain(result);
    assert_eq!(sink.cancelled.load(Ordering::SeqCst), 1);
}
