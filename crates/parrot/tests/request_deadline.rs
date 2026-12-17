use parrot_api::{
    address::{ActorRefExt, WaitPolicy},
    errors::ActorError,
    message::{Message, MessageOptions},
    typed::{ParrotMsgVariant, ParrotTypedDispatch},
    typed_channel::{TypedActorRef, typed_channel},
    types::{ActorResult, BoxedFuture},
};
use std::time::Duration;
use tokio::time::{Instant, advance};

struct Query(Option<Duration>);
impl Message for Query {
    type Result = u64;
    fn message_options(&self) -> Option<MessageOptions> {
        Some(MessageOptions {
            timeout: self.0,
            ..Default::default()
        })
    }
}
struct Probe;
impl ParrotTypedDispatch for Probe {
    type Msg = Query;
    type Reply = u64;
    fn dispatch(&mut self, _: Query) -> BoxedFuture<'_, ActorResult<u64>> {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(240)).await;
            Ok(42)
        })
    }
}
impl ParrotMsgVariant<Probe> for Query {
    fn inject(message: Query) -> Query {
        message
    }
    fn extract(reply: u64) -> ActorResult<u64> {
        Ok(reply)
    }
}
fn expired<T>(result: ActorResult<T>) {
    assert!(matches!(
        result,
        Err(ActorError::Timeout | ActorError::TimeoutDetail(_))
    ));
}
const DEFAULT: Duration = Duration::from_millis(80);
async fn views(actor: TypedActorRef<Probe, Query>) {
    let dynamic = actor.clone().into_dyn();
    assert_eq!(dynamic.request_default_timeout(), DEFAULT);
    expired(actor.ask(Query(None)).await);
    assert_eq!(dynamic.ask(Query(None)).await.unwrap(), 42);
    let response = dynamic
        .send_with_timeout(Box::new(Query(None)), None)
        .await
        .unwrap();
    assert_eq!(*response.downcast::<u64>().unwrap(), 42);
    expired(
        actor
            .ask_with_policy(Query(None), WaitPolicy::Inherit)
            .await,
    );
    expired(
        dynamic
            .ask_with_policy(Query(None), WaitPolicy::Inherit)
            .await,
    );
    assert_eq!(
        actor
            .ask_with_policy(Query(Some(Duration::from_secs(2))), WaitPolicy::Inherit)
            .await
            .unwrap(),
        42
    );
    assert_eq!(
        dynamic
            .ask_with_policy(Query(Some(DEFAULT)), WaitPolicy::Unbounded)
            .await
            .unwrap(),
        42
    );
    actor.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thread_preserves_old_80_240_difference_and_unifies_new_views() {
    let system =
        parrot::thread::ThreadActorSystem::shared(parrot::thread::ThreadActorSystemConfig {
            default_ask_timeout: DEFAULT,
            ..Default::default()
        });
    let actor = system
        .spawn_typed::<Probe, Query>(Probe, "/user/thread-deadline")
        .await
        .unwrap();
    views(actor).await;
    system.shutdown_internal().await.unwrap();
}

#[test]
fn actix_preserves_old_80_240_difference_and_unifies_new_views() {
    actix::System::new().block_on(async {
        let system =
            parrot::actix::ActixActorSystem::with_settings(parrot::actix::ActixSystemSettings {
                ask_timeout: DEFAULT,
                ..Default::default()
            })
            .await
            .unwrap();
        let system = std::sync::Arc::new(system);
        let actor = system
            .spawn_typed::<Probe, Query>(Probe, "/user/actix-deadline")
            .await
            .unwrap();
        views(actor).await;
        system.as_ref().clone().shutdown().await.unwrap();
    });
}

#[tokio::test(start_paused = true)]
async fn diagnosed_cancellation_cannot_complete_the_next_request() {
    use parrot_api::address::{ExecutionOutcome, FailureKind, RequestStage};
    let (tx, rx) = typed_channel::<Probe>(1);
    let actor = TypedActorRef::<Probe, Query>::new(tx, "/raw".into());
    let err = actor
        .ask_cancellable(Query(None), WaitPolicy::Inherit, std::future::ready(()))
        .await
        .unwrap_err();
    assert_eq!(err.outcome, ExecutionOutcome::NotAdmitted);
    assert!(rx.is_empty());
    let (cancel, signal) = tokio::sync::oneshot::channel();
    let mut request = actor.ask_cancellable(Query(None), WaitPolicy::Inherit, async move {
        signal.await.unwrap()
    });
    assert!(futures::poll!(&mut request).is_pending());
    let late = rx.try_recv().unwrap().reply.unwrap();
    cancel.send(()).unwrap();
    let err = request.await.unwrap_err();
    assert_eq!(err.kind, FailureKind::Cancelled);
    assert_eq!(err.outcome, ExecutionOutcome::Unknown);
    assert_eq!(err.stage, RequestStage::Dispatch);
    let mut timeout = actor.ask_diagnosed(Query(None), WaitPolicy::Within(DEFAULT));
    assert!(futures::poll!(&mut timeout).is_pending());
    let delayed = rx.try_recv().unwrap().reply.unwrap();
    advance(DEFAULT).await;
    let err = timeout.await.unwrap_err();
    assert_eq!(err.outcome, ExecutionOutcome::Unknown);
    assert_eq!(err.kind, FailureKind::Timeout);
    let mut next = actor.ask_diagnosed(Query(None), WaitPolicy::Inherit);
    assert!(futures::poll!(&mut next).is_pending());
    assert!(late.send(Ok(1)).is_err());
    assert!(delayed.send(Ok(2)).is_err());
    rx.try_recv().unwrap().reply.unwrap().send(Ok(3)).unwrap();
    assert_eq!(next.await.unwrap(), 3);
    assert!(rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn stale_and_overflowing_requests_never_enter_an_empty_mailbox() {
    let (tx, rx) = typed_channel::<Probe>(1);
    let actor = TypedActorRef::<Probe, Query>::new(tx, "/raw".into());
    let dynamic = actor.clone().into_dyn();
    let deferred = actor.ask_with_policy(Query(None), WaitPolicy::Within(DEFAULT));
    advance(DEFAULT).await;
    expired(deferred.await);
    expired(
        dynamic
            .ask_with_policy(Query(None), WaitPolicy::Within(Duration::ZERO))
            .await,
    );
    assert!(matches!(
        actor
            .ask_with_policy(Query(None), WaitPolicy::Within(Duration::MAX))
            .await,
        Err(ActorError::MessageHandlingError(_))
    ));
    assert!(rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn full_capacity_expiry_and_retry_share_an_absolute_deadline() {
    let (tx, rx) = typed_channel::<Probe>(1);
    let actor = TypedActorRef::<Probe, Query>::new(tx, "/raw".into());
    let dynamic = actor.clone().into_dyn();
    actor.tell(Query(None)).await.unwrap();
    let policy = WaitPolicy::Until(Instant::now() + DEFAULT);
    let mut first = dynamic.ask_with_policy(Query(None), policy);
    assert!(futures::poll!(&mut first).is_pending());
    advance(DEFAULT).await;
    expired(first.await);
    assert!(rx.try_recv().unwrap().reply.is_none());
    expired(actor.ask_with_policy(Query(None), policy).await);
    expired(dynamic.ask_with_policy(Query(None), policy).await);
    assert!(rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn explicit_override_beats_declaration_and_deadline_wins_reply_tie() {
    let (tx, rx) = typed_channel::<Probe>(1);
    let actor = TypedActorRef::<Probe, Query>::new(tx, "/raw".into());
    let dynamic = actor.clone().into_dyn();
    let mut first = dynamic.ask_with_policy(
        Query(Some(Duration::from_millis(1))),
        WaitPolicy::Within(DEFAULT),
    );
    assert!(futures::poll!(&mut first).is_pending());
    let reply = rx.try_recv().unwrap().reply.unwrap();
    advance(DEFAULT / 2).await;
    assert!(futures::poll!(&mut first).is_pending());
    reply.send(Ok(17)).unwrap();
    assert_eq!(first.await.unwrap(), 17);
    let second = actor.ask_with_policy(Query(None), WaitPolicy::Within(DEFAULT));
    tokio::pin!(second);
    assert!(futures::poll!(&mut second).is_pending());
    let reply = rx.try_recv().unwrap().reply.unwrap();
    advance(DEFAULT).await;
    reply.send(Ok(99)).unwrap();
    expired(second.await);
}
