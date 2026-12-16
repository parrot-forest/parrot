// SPDX-License-Identifier: AGPL-3.0-only
//! Cancellation must not turn user cleanup into a second unwinding panic.
#[path = "../../parrot-remote/tests/support/exact_child.rs"]
mod exact_child;

use futures::Sink;
use parrot_api::{
    Message,
    trace::{SpanStatus, TraceRecorder},
    typed::{ParrotMsgVariant, ParrotTypedDispatch},
    typed_channel::{TypedActorRef, TypedEnvelope, consume_one},
    types::{ActorResult, BoxedFuture},
};
use std::{
    future::{Future, pending, ready},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
    time::Duration,
};

fn bad_clone() -> Waker {
    const TABLE: RawWakerVTable =
        RawWakerVTable::new(|_| panic!("registration failed"), |_| {}, |_| {}, |_| {});
    // SAFETY: no vtable entry dereferences or owns the null data pointer.
    unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &TABLE)) }
}

fn expect_panic(f: impl FnOnce(), message: &str) {
    let payload = catch_unwind(AssertUnwindSafe(f)).expect_err("expected panic");
    assert_eq!(payload.downcast_ref::<&str>().copied(), Some(message));
}

struct Payload(Arc<AtomicUsize>);
impl Drop for Payload {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
        panic!("payload cleanup");
    }
}
impl Message for Payload {
    type Result = Self;
}
struct Actor(bool);
impl ParrotTypedDispatch for Actor {
    type Msg = Payload;
    type Reply = Payload;
    fn dispatch(&mut self, value: Payload) -> BoxedFuture<'_, ActorResult<Payload>> {
        if self.0 {
            Box::pin(async move {
                pending::<()>().await;
                Ok(value)
            })
        } else {
            Box::pin(ready(Ok(value)))
        }
    }
}
impl ParrotMsgVariant<Actor> for Payload {
    fn inject(msg: Payload) -> Self {
        msg
    }
    fn extract(value: Payload) -> ActorResult<Self> {
        Ok(value)
    }
}

fn isolated(name: &str, run: impl FnOnce()) {
    const FLAG: &str = "PARROT_SEND_UNWIND_CHILD";
    if std::env::var(FLAG).as_deref() == Ok(name) {
        run();
    } else {
        exact_child::run_blocking(name, FLAG, name.as_ref(), Duration::from_secs(15));
    }
}

#[test]
fn sink_keeps_unsent_item_on_failed_registration() {
    let (tx, rx) = flume::bounded(1);
    tx.try_send(31).unwrap();
    let mut sink = tx.into_sink();
    Pin::new(&mut sink).start_send(47).unwrap();
    expect_panic(
        || {
            let _ = Pin::new(&mut sink).poll_flush(&mut Context::from_waker(&bad_clone()));
        },
        "registration failed",
    );
    assert_eq!(rx.try_recv(), Ok(31));
    assert_eq!(
        Pin::new(&mut sink).poll_flush(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(()))
    );
    assert_eq!(rx.try_recv(), Ok(47));
    assert!(rx.is_empty());
}

fn admission(ask: bool) {
    let (tx, rx) = flume::bounded(0);
    let actor = TypedActorRef::<Actor, Payload>::new(tx, "/raw".into());
    let drops = Arc::<AtomicUsize>::default();
    let value = Payload(drops.clone());
    let waker = bad_clone();
    let mut cx = Context::from_waker(&waker);
    expect_panic(
        || {
            if ask {
                let _ = std::pin::pin!(actor.ask_unbounded(value)).poll(&mut cx);
            } else {
                let _ = std::pin::pin!(actor.tell(value)).poll(&mut cx);
            }
        },
        "registration failed",
    );
    assert_eq!(drops.load(SeqCst), 1);
    assert!(rx.try_recv().is_err());
}

enum Stage {
    Unpolled,
    Pending,
    Reply,
    ReplyClone,
}
fn consumer(stage: Stage, unwind: bool) {
    let drops = Arc::<AtomicUsize>::default();
    let (tx, rx) = flume::bounded(0);
    let recorder = TraceRecorder::new(2).unwrap();
    let env = recorder
        .root()
        .in_scope(|| TypedEnvelope::new(Payload(drops.clone()), Some(tx)));
    let mut actor = Actor(matches!(stage, Stage::Pending));
    let mut work = Box::pin(consume_one(&mut actor, env));
    if matches!(stage, Stage::ReplyClone) {
        expect_panic(
            || {
                let _ = work.as_mut().poll(&mut Context::from_waker(&bad_clone()));
            },
            "registration failed",
        );
        drop(work);
    } else {
        if !matches!(stage, Stage::Unpolled) {
            assert!(
                work.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert_eq!(drops.load(SeqCst), 0);
        if unwind {
            expect_panic(
                move || {
                    let _owner = work;
                    panic!("caller failed");
                },
                "caller failed",
            );
        } else {
            expect_panic(|| drop(work), "payload cleanup");
        }
    }
    assert_eq!(drops.load(SeqCst), 1);
    assert!(rx.is_disconnected() && rx.is_empty());
    recorder.close();
    let snapshot = recorder.drain();
    assert!(snapshot.terminal);
    match stage {
        Stage::Unpolled => assert_eq!(snapshot.counts.started, 0),
        Stage::Pending => assert_eq!(snapshot.records[0].status, SpanStatus::Panicked),
        Stage::Reply | Stage::ReplyClone => assert_eq!(snapshot.records[0].status, SpanStatus::Ok),
    }
}

struct BadObserver {
    wakes: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}
impl Wake for BadObserver {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, SeqCst);
    }
}
impl Drop for BadObserver {
    fn drop(&mut self) {
        self.drops.fetch_add(1, SeqCst);
        panic!("observer cleanup");
    }
}

fn cancel_queued() {
    let (tx, rx) = flume::bounded(0);
    let drops = Arc::<AtomicUsize>::default();
    let observers = Arc::<AtomicUsize>::default();
    let wakes = Arc::<AtomicUsize>::default();
    let mut send = Box::pin(tx.into_send_async(Payload(drops.clone())));
    let waker = Waker::from(Arc::new(BadObserver {
        wakes: wakes.clone(),
        drops: observers.clone(),
    }));
    assert!(
        send.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    expect_panic(|| drop(send), "payload cleanup");
    assert_eq!(drops.load(SeqCst), 1);
    assert_eq!(observers.load(SeqCst), 1);
    assert!(rx.try_recv().is_err());
    assert_eq!(wakes.load(SeqCst), 0);
}

macro_rules! case {
    ($name:ident, $body:expr) => {
        #[test]
        fn $name() {
            isolated(stringify!($name), || $body);
        }
    };
}
case!(tell_registration_unwind, admission(false));
case!(ask_registration_unwind, admission(true));
case!(unpolled_consumer_unwind, consumer(Stage::Unpolled, true));
case!(pending_handler_unwind, consumer(Stage::Pending, true));
case!(blocked_reply_unwind, consumer(Stage::Reply, true));
case!(
    reply_registration_unwind,
    consumer(Stage::ReplyClone, false)
);
case!(
    pending_handler_explicit_drop,
    consumer(Stage::Pending, false)
);
case!(blocked_reply_explicit_drop, consumer(Stage::Reply, false));
case!(queued_payload_and_observer_drop, cancel_queued());
