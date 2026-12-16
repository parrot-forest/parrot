// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::{
    future::{poll_fn, Future},
    sync::Arc,
    task::Poll,
};

async fn check(managed: bool, fail: bool, publish: bool) {
    let lifecycle = Arc::new(EventLifecycle {
        watch: crate::death_watch::DeathWatch::new(2),
        channel: TypedChannelState::default(),
    });
    let (actor, _inbox) = TypedActorRef::<BenchActor, BenchMsg>::managed_channel(
        1,
        "/exchange".into(),
        lifecycle.clone(),
        DEFAULT_ASK_TIMEOUT,
    );
    let reply = if fail {
        Err(ActorError::MessageHandlingError("original error".into()))
    } else {
        Ok(BenchReply::Echo(73))
    };
    let (sender, receiver) = ManagedReply::<BenchReply>::channel();
    let (raw_sender, raw_receiver) = reply_channel::<BenchActor>();
    let mut managed_receive = receiver.into_retained_receive();
    let mut raw_receive = raw_receiver.recv_async();
    let mut first = Some((sender, reply));
    // Force the receiver to observe an empty channel, then commit a reply
    // and seal before the caller can poll its close branch. Keep the send
    // halves live in the no-reply case to distinguish closure from disconnect.
    let receive = poll_fn(|cx| {
        let result = if managed {
            std::pin::Pin::new(&mut managed_receive)
                .poll(cx)
                .map_err(|_| ())
        } else {
            std::pin::Pin::new(&mut raw_receive)
                .poll(cx)
                .map_err(|_| ())
        };
        if first.is_some() {
            assert!(result.is_pending());
            if publish {
                let (tx, value) = first.take().unwrap();
                if managed {
                    tx.send(value).unwrap();
                } else {
                    raw_sender.try_send(value).unwrap();
                }
            } else if lifecycle.channel.is_sealed() {
                return Poll::Pending;
            }
            lifecycle.channel.seal();
        }
        result
    });
    let result = actor.exchange(async { Ok(()) }, receive, None).await;
    assert!(lifecycle.channel.is_sealed());
    match result {
        Ok(BenchReply::Echo(73)) if publish && !fail => {}
        Err(ActorError::MessageHandlingError(reason))
            if publish && fail && reason == "original error" => {}
        Err(ActorError::Stopped) if !publish => {}
        other => panic!("unexpected result at closure: {other:?}"),
    }
}
#[tokio::test]
async fn managed_value_published_before_seal_in_same_poll() {
    check(true, false, true).await;
}
#[tokio::test]
async fn managed_error_published_before_seal_in_same_poll() {
    check(true, true, true).await;
}
#[tokio::test]
async fn raw_value_published_before_seal_in_same_poll() {
    check(false, false, true).await;
}
#[tokio::test]
async fn raw_error_published_before_seal_in_same_poll() {
    check(false, true, true).await;
}
#[tokio::test]
async fn seal_without_a_reply_does_not_wait_for_disconnect() {
    for managed in [true, false] {
        tokio::time::timeout(Duration::from_secs(2), check(managed, false, false))
            .await
            .unwrap();
    }
}

#[derive(Default)]
struct LastRegistration {
    drops: Arc<std::sync::atomic::AtomicUsize>,
}

impl std::task::Wake for LastRegistration {
    fn wake(self: Arc<Self>) {}
}

impl Drop for LastRegistration {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        panic!("last ASK registration retired");
    }
}

async fn retire(with_lifecycle: bool, timed: bool, cancel: bool, failure: bool) {
    use std::task::{Context, Waker};

    let (tx, inbox) = typed_channel::<BenchActor>(1);
    let actor = TypedActorRef::<BenchActor, BenchMsg>::new(tx, "/retirement".into());
    let actor = if with_lifecycle {
        actor.with_lifecycle(
            Arc::new(EventLifecycle {
                watch: crate::death_watch::DeathWatch::new(2),
                channel: TypedChannelState::default(),
            }),
            DEFAULT_ASK_TIMEOUT,
        )
    } else {
        actor
    };
    let registration = Arc::new(LastRegistration::default());
    let drops = registration.drops.clone();
    let waker = Waker::from(registration);
    let mut ask = Box::pin(actor.ask_checked(
        BenchMsg::Echo(99),
        if timed {
            AskTimeout::Declared
        } else {
            AskTimeout::Unbounded
        },
    ));
    assert!(ask
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    let reply = inbox.try_recv().unwrap().reply.unwrap();
    drop(waker);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    if cancel {
        drop(ask);
        assert!(reply.try_send(Ok(BenchReply::Echo(99))).is_err());
    } else {
        let value = if failure {
            Err(ActorError::MessageHandlingError("business".into()))
        } else {
            Ok(BenchReply::Echo(99))
        };
        reply.try_send(value).unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        let result = ask.await;
        if failure {
            assert!(matches!(result, Err(ActorError::MessageHandlingError(s)) if s == "business"));
        } else {
            assert!(
                matches!(result, Err(ActorError::Panic(s)) if s.contains("last ASK registration"))
            );
        }
    }
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn closure_wait_retirement_preserves_business_error() {
    retire(true, false, false, true).await;
}

#[tokio::test]
async fn closure_wait_retirement_vetoes_success() {
    retire(true, false, false, false).await;
}

#[tokio::test]
async fn timer_retirement_preserves_business_error() {
    retire(false, true, false, true).await;
}

#[tokio::test]
async fn timer_retirement_vetoes_success() {
    retire(false, true, false, false).await;
}

#[tokio::test]
async fn cancellation_contains_waiter_retirement() {
    for (lifecycle, timed) in [(true, false), (false, true), (true, true)] {
        retire(lifecycle, timed, true, false).await;
    }
}
