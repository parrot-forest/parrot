// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use futures::FutureExt;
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
    let (sender, mut managed_receive) = ManagedReply::<BenchReply>::channel();
    let (raw_sender, raw_receiver) = reply_channel::<BenchActor>();
    let mut raw_receive = raw_receiver.recv_async();
    let mut first = Some((sender, reply));
    // Force the receiver to observe an empty channel, then commit a reply
    // and seal before the caller can poll its close branch. Keep the send
    // halves live in the no-reply case to distinguish closure from disconnect.
    let receive = poll_fn(|cx| {
        let result = if managed {
            std::pin::Pin::new(&mut managed_receive).poll(cx)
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
// The contracts only need timers. Avoid registering an I/O driver in Miri.
fn run(future: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(future);
}

#[test]
fn managed_value_published_before_seal_in_same_poll() {
    run(check(true, false, true));
}
#[test]
fn managed_error_published_before_seal_in_same_poll() {
    run(check(true, true, true));
}
#[test]
fn raw_value_published_before_seal_in_same_poll() {
    run(check(false, false, true));
}
#[test]
fn raw_error_published_before_seal_in_same_poll() {
    run(check(false, true, true));
}
#[test]
fn seal_without_a_reply_does_not_wait_for_disconnect() {
    run(async {
        for managed in [true, false] {
            tokio::time::timeout(Duration::from_secs(2), check(managed, false, false))
                .await
                .unwrap();
        }
    });
}

#[derive(Default)]
struct LastRegistration {
    drops: Arc<std::sync::atomic::AtomicUsize>,
    wakes: Arc<std::sync::atomic::AtomicUsize>,
}

impl std::task::Wake for LastRegistration {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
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
    let wakes = registration.wakes.clone();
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
    assert_eq!(wakes.load(Ordering::SeqCst), usize::from(!cancel));
}

#[test]
fn closure_wait_retirement_preserves_business_error() {
    run(retire(true, false, false, true));
}

#[test]
fn closure_wait_retirement_vetoes_success() {
    run(retire(true, false, false, false));
}

#[test]
fn timer_retirement_preserves_business_error() {
    run(retire(false, true, false, true));
}

#[test]
fn timer_retirement_vetoes_success() {
    run(retire(false, true, false, false));
}

#[test]
fn cancellation_contains_waiter_retirement() {
    run(async {
        for (lifecycle, timed) in [(true, false), (false, true), (true, true)] {
            retire(lifecycle, timed, true, false).await;
        }
    });
}

fn lifecycle() -> Arc<EventLifecycle> {
    Arc::new(EventLifecycle {
        watch: crate::death_watch::DeathWatch::new(2),
        channel: TypedChannelState::default(),
    })
}

#[test]
fn managed_view_cannot_reopen_business_admission() {
    run(async {
        let owner = lifecycle();
        let (actor, inbox) = TypedActorRef::<BenchActor, BenchMsg>::managed_channel(
            1,
            "/sealed".into(),
            owner.clone(),
            DEFAULT_ASK_TIMEOUT,
        );
        let other = lifecycle();
        let view = actor
            .clone()
            .with_lifecycle(other.clone(), Duration::from_secs(1));
        owner.channel.seal_business();
        assert!(matches!(
            actor.tell(BenchMsg::Echo(1)).await,
            Err(ActorError::Stopped)
        ));
        assert!(matches!(
            view.tell(BenchMsg::Echo(2)).await,
            Err(ActorError::Stopped)
        ));
        assert!(matches!(
            view.ask_unbounded(BenchMsg::Echo(3)).now_or_never(),
            Some(Err(ActorError::Stopped))
        ));
        assert!(inbox.try_recv().is_err());
        view.stop().await.unwrap();
        assert!(!actor.is_alive());
        assert!(!other.channel.is_sealed());
    });
}

#[test]
fn managed_view_waits_on_the_receivers_capacity_signal() {
    run(async {
        let owner = lifecycle();
        let (actor, inbox) = TypedActorRef::<BenchActor, BenchMsg>::managed_channel(
            1,
            "/capacity".into(),
            owner.clone(),
            DEFAULT_ASK_TIMEOUT,
        );
        let view = actor
            .clone()
            .with_lifecycle(lifecycle(), DEFAULT_ASK_TIMEOUT);
        actor.tell(BenchMsg::Echo(1)).await.unwrap();
        let mut next = Box::pin(view.tell(BenchMsg::Echo(2)));
        assert!(futures::poll!(&mut next).is_pending());
        assert!(matches!(inbox.try_recv().unwrap().msg, BenchMsg::Echo(1)));
        owner.channel.notify_capacity();
        assert!(matches!(futures::poll!(&mut next), Poll::Ready(Ok(()))));
        assert!(matches!(inbox.try_recv().unwrap().msg, BenchMsg::Echo(2)));
        assert!(inbox.try_recv().is_err());
    });
}

fn cancel_full(ask: bool) {
    use std::task::{Context, Waker};
    run(async {
        let owner = lifecycle();
        let (actor, inbox) = TypedActorRef::<BenchActor, BenchMsg>::managed_channel(
            1,
            "/cancel".into(),
            owner.clone(),
            DEFAULT_ASK_TIMEOUT,
        );
        actor.tell(BenchMsg::Echo(1)).await.unwrap();
        let registration = Arc::new(LastRegistration::default());
        let drops = registration.drops.clone();
        let wakes = registration.wakes.clone();
        let waker = Waker::from(registration);
        let mut pending = Box::pin(async {
            if ask {
                actor.ask_unbounded(BenchMsg::Echo(2)).await.map(drop)
            } else {
                actor.tell(BenchMsg::Echo(2)).await
            }
        });
        assert!(pending
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        drop(waker);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(pending);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(matches!(inbox.try_recv().unwrap().msg, BenchMsg::Echo(1)));
        owner.channel.notify_capacity();
        assert_eq!(wakes.load(Ordering::SeqCst), 0);
        assert!(inbox.try_recv().is_err());
        actor.tell(BenchMsg::Echo(3)).await.unwrap();
        assert!(matches!(inbox.try_recv().unwrap().msg, BenchMsg::Echo(3)));
    });
}

#[test]
fn cancelling_full_ask_contains_registration_failure() {
    cancel_full(true);
}

#[test]
fn cancelling_full_tell_contains_registration_failure() {
    cancel_full(false);
}

#[test]
fn capacity_registration_failure_rejects_the_uncommitted_message() {
    use std::task::{Context, Waker};
    run(async {
        for replace in [false, true] {
            let owner = lifecycle();
            let (actor, inbox) = TypedActorRef::<BenchActor, BenchMsg>::managed_channel(
                1,
                "/registration".into(),
                owner.clone(),
                DEFAULT_ASK_TIMEOUT,
            );
            actor.tell(BenchMsg::Echo(1)).await.unwrap();
            let mut next = Box::pin(actor.tell(BenchMsg::Echo(2)));
            let clone_failure = crate::waker_probe::on_clone(|| panic!("registration clone"));
            let (waker, reason) = if replace {
                let first = Waker::from(Arc::new(LastRegistration::default()));
                assert!(next
                    .as_mut()
                    .poll(&mut Context::from_waker(&first))
                    .is_pending());
                drop(first);
                (Waker::noop(), "last ASK registration retired")
            } else {
                (&clone_failure, "registration clone")
            };
            assert!(matches!(
                next.as_mut().poll(&mut Context::from_waker(waker)),
                Poll::Ready(Err(ActorError::Panic(s))) if s == reason
            ));
            assert!(matches!(inbox.try_recv().unwrap().msg, BenchMsg::Echo(1)));
            owner.channel.notify_capacity();
            assert!(inbox.try_recv().is_err());
            assert!(owner
                .channel
                .available
                .state
                .lock()
                .unwrap()
                .first
                .is_none());
        }
    });
}
