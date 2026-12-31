use super::store::FaultStore;
use super::*;
use parrot_orchestration_core::NodeOutcome;
use parrot_orchestration_parrot_adapter::{
    ActorStreamCommand, ActorStreamId, ActorStreamItem, ActorStreamJournal, ActorStreamServer,
};
use std::num::NonZeroUsize;

pub(super) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

pub(super) fn open(deadline: u64) -> ActorStreamCommand {
    let (_, ctx) = stream_fixture();
    ActorStreamCommand::Open {
        nonce: [1; 16],
        request: Box::new(ActorNodeRequest {
            operation_id: format!("{}:{}", ctx.run_id, ctx.step_id),
            idempotency_key: "tenant:app:run:run:step".into(),
            application_id: ctx.application_id,
            flow_version: ctx.flow_version,
            run_id: ctx.run_id,
            node_id: ctx.node_id,
            step_id: ctx.step_id,
            attempt: ctx.attempt,
            trace_id: ctx.trace.trace_id,
            span_id: ctx.trace.span_id,
            parent_span_id: ctx.trace.parent_span_id,
            tenant_id: ctx.tenant_id,
            deadline_unix_ms: Some(deadline),
            metadata: ctx.metadata,
            capabilities: ctx.capabilities,
            budget: ctx.budget,
            input: ctx.input,
        }),
    }
}

#[tokio::test]
async fn server_budget_rejects_exhausted_open_before_reservation() {
    let store = Arc::new(FaultStore::default());
    let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(10))
        .with_journal(ActorStreamJournal::new(store.clone()));
    let mut command = open(now() + 30_000);
    let ActorStreamCommand::Open { request, .. } = &mut command else {
        unreachable!()
    };
    request.budget = parrot_orchestration_core::BudgetSnapshot::new(1, 50);
    request.budget.consumed_wall_time_ms = 50;
    let opened = Arc::new(AtomicUsize::new(0));
    let count = opened.clone();
    server
        .handle(command, move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            futures::stream::empty()
        })
        .await;
    assert!(store.windows.lock().unwrap().is_empty());
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    assert_eq!(server.active().await, 0);
}

#[tokio::test]
async fn server_budget_caps_journal_and_producer() {
    let store = Arc::new(FaultStore::default());
    let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(10))
        .with_journal(ActorStreamJournal::new(store.clone()));
    let mut command = open(now() + 30_000);
    let ActorStreamCommand::Open { request, .. } = &mut command else {
        unreachable!()
    };
    request.budget = parrot_orchestration_core::BudgetSnapshot::new(1, 2_000);
    request.budget.consumed_wall_time_ms = 1_500;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let before = now();
    server
        .handle(command, move |request| {
            tx.send(request.deadline_unix_ms.unwrap()).unwrap();
            futures::stream::empty()
        })
        .await;
    let end = rx.await.unwrap();
    assert!((before + 500..=now() + 500).contains(&end));
    assert_eq!(*store.windows.lock().unwrap(), [Some(0..end)]);
}

#[tokio::test]
async fn server_budget_stops_before_polling_a_late_factory_result() {
    let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_millis(100));
    let polls = Arc::new(AtomicUsize::new(0));
    let count = polls.clone();
    let opened = Arc::new(AtomicUsize::new(0));
    let starts = opened.clone();
    server
        .handle(open(now() + 30_000), move |_| {
            starts.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(160));
            futures::stream::once(async move {
                count.fetch_add(1, Ordering::SeqCst);
                ActorStreamItem::Complete(OrchestrationValue::Null)
            })
        })
        .await;
    assert_eq!(opened.load(Ordering::SeqCst), 1);
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert_eq!(server.active().await, 0);
}

#[tokio::test]
async fn expired_binding_does_not_allocate_sink_or_invocation() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let store = Arc::new(FaultStore::default());
    let journal = ActorStreamJournal::new(store.clone());
    let recovery = parrot_orchestration_parrot_adapter::ActorStreamRecovery::new(
        actor.path(),
        journal.clone(),
        "reader",
    )
    .unwrap();
    let sinks = Arc::new(AtomicUsize::new(0));
    let count = sinks.clone();
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_durable_stream(journal, "reader", move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            Arc::new(StalledClose::default())
        })
        .unwrap();
    let (mut node, mut ctx) = stream_fixture();
    node.timeout_ms = Some(30_000);
    let deadline = now() + 10_000;
    ctx.deadline_unix_ms = Some(deadline);
    *store.lock_time.lock().unwrap() = Some(deadline);
    let outcome = adapter.execute(&node, ctx.clone()).await.unwrap();
    system.shutdown_internal().await.unwrap();
    assert!(matches!(outcome, NodeOutcome::Unknown { .. }));
    assert_eq!(
        sinks.load(Ordering::SeqCst),
        0,
        "expired binding allocated a sink"
    );
    assert!(recovery.invocation(&node, &ctx).await.is_err());
    assert_eq!(*store.windows.lock().unwrap(), [Some(0..deadline)]);
}

#[tokio::test]
async fn stream_credit_rejects_oversized_frames_before_journal_append() {
    for final_frame in [false, true] {
        let value = OrchestrationValue::text("λ\n\"");
        let bytes = serde_json::to_vec(&value).unwrap().len();
        for max_encoded_bytes in [bytes - 1, bytes] {
            let journal = ActorStreamJournal::new(Arc::new(FaultStore::default()));
            let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(2))
                .with_journal(journal.clone())
                .with_value_limits(parrot_orchestration_core::ValueLimits {
                    max_encoded_bytes,
                    ..Default::default()
                });
            let command = open(now() + 5000);
            let id = ActorStreamId::from_command(&command);
            let item = if final_frame {
                ActorStreamItem::Complete(value.clone())
            } else {
                ActorStreamItem::Chunk(value.clone())
            };
            server
                .handle(command, move |_| futures::stream::iter([item]))
                .await;
            let progress = journal.progress(&id).await.unwrap();
            let accepted = max_encoded_bytes == bytes;
            assert_eq!(progress.next_sequence, u64::from(accepted));
            assert_eq!(
                progress.summary,
                (final_frame && accepted).then(|| value.clone())
            );
            server
                .handle(ActorStreamCommand::Cancel { id }, |_| {
                    futures::stream::empty()
                })
                .await;
        }
    }
}

#[tokio::test]
async fn expired_reservation_cannot_open_producer() {
    let store = Arc::new(FaultStore::default());
    let journal = ActorStreamJournal::new(store.clone());
    let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(30))
        .with_journal(journal.clone());
    let deadline = now() + 10_000;
    let command = open(deadline);
    let id = ActorStreamId::from_command(&command);
    *store.lock_time.lock().unwrap() = Some(deadline);
    let opened = Arc::new(AtomicUsize::new(0));
    let count = opened.clone();
    server
        .handle(command, move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            futures::stream::empty()
        })
        .await;
    assert_eq!(
        opened.load(Ordering::SeqCst),
        0,
        "expired reservation opened producer"
    );
    assert!(journal.progress(&id).await.is_err());
    assert_eq!(*store.windows.lock().unwrap(), [Some(0..deadline)]);
}

#[tokio::test]
async fn server_lifetime_caps_reservation_and_factory_but_retains_summary() {
    let store = Arc::new(FaultStore::default());
    let journal = ActorStreamJournal::new(store.clone());
    let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(2))
        .with_journal(journal.clone());
    let before = now();
    let command = open(before + 30_000);
    let id = ActorStreamId::from_command(&command);
    let (tx, rx) = tokio::sync::oneshot::channel();
    server
        .handle(command, move |request| {
            tx.send(request.deadline_unix_ms.unwrap()).unwrap();
            futures::stream::iter([ActorStreamItem::Complete(OrchestrationValue::Null)])
        })
        .await;
    let deadline = rx.await.unwrap();
    assert!(
        (before + 2000..=now() + 2000).contains(&deadline),
        "producer exceeded server lifetime"
    );
    assert_eq!(*store.windows.lock().unwrap(), [Some(0..deadline), None]);
    assert_eq!(
        journal.progress(&id).await.unwrap().summary,
        Some(OrchestrationValue::Null)
    );
}

#[tokio::test]
async fn caller_drop_during_reservation_suppresses_factory_and_releases_slot() {
    let store = Arc::new(FaultStore {
        hold: true,
        ..Default::default()
    });
    let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(10))
        .with_journal(ActorStreamJournal::new(store.clone()));
    let opened = Arc::new(AtomicUsize::new(0));
    let count = opened.clone();
    let target = server.clone();
    let task = tokio::spawn(async move {
        target
            .handle(open(now() + 10_000), move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                futures::stream::pending()
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), store.entered.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.active().await != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stream capacity leaked");
    assert!(store.windows.lock().unwrap().is_empty());
    assert_eq!(
        opened.load(Ordering::SeqCst),
        0,
        "abandoned request opened producer"
    );
}
