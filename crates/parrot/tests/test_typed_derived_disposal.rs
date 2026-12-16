// SPDX-License-Identifier: AGPL-3.0-only
//! Exercise the actual derive expansion and the standalone consumer in isolated processes.
#[path = "../../parrot-remote/tests/support/exact_child.rs"]
mod exact_child;

use futures::FutureExt;
use parrot::{actix::ActixActorSystem, thread::ThreadActorSystem};
use parrot_api::{
    Message, ParrotTypedActor,
    errors::ActorError,
    local_typed::{LocalBoxedFuture, LocalTypedReceive},
    trace::{SpanStatus, TraceRecorder},
    typed::{ParrotTypedDispatch, TypedReceive},
    typed_channel::{TypedEnvelope, consume_one, reply_channel},
    types::{ActorResult, BoxedFuture},
};
use std::{
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Poll},
    time::Duration,
};

#[derive(Default)]
struct Counts {
    created: AtomicUsize,
    polls: AtomicUsize,
    dropped: AtomicUsize,
    replies: AtomicUsize,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    PollPanic,
    ReplyPanic,
    YieldOnce,
}
pub struct Request(Arc<Counts>, Mode);
impl Message for Request {
    type Result = Output;
}
pub struct Output(Arc<Counts>, Mode);
impl Drop for Output {
    fn drop(&mut self) {
        self.0.replies.fetch_add(1, SeqCst);
        if self.1 == Mode::ReplyPanic {
            panic!("discarded reply failure");
        }
    }
}

struct Handler(Request);
impl Handler {
    fn new(request: Request) -> Self {
        request.0.created.fetch_add(1, SeqCst);
        Self(request)
    }
}
impl Future for Handler {
    type Output = ActorResult<Output>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Request(counts, mode) = &self.0;
        let n = counts.polls.fetch_add(1, SeqCst);
        match mode {
            Mode::PollPanic => panic!("first poll failure"),
            Mode::YieldOnce if n == 0 => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            _ => Poll::Ready(Ok(Output(counts.clone(), *mode))),
        }
    }
}
impl Drop for Handler {
    fn drop(&mut self) {
        let Request(counts, mode) = &self.0;
        counts.dropped.fetch_add(1, SeqCst);
        if *mode != Mode::YieldOnce {
            panic!("handler drop failure");
        }
    }
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Request))]
struct Derived;
impl TypedReceive<Request> for Derived {
    fn receive_typed(&mut self, msg: Request) -> BoxedFuture<'_, ActorResult<Output>> {
        Box::pin(Handler::new(msg))
    }
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Request), local)]
struct Local(Rc<()>);
impl LocalTypedReceive<Request> for Local {
    fn receive_typed(&mut self, msg: Request) -> LocalBoxedFuture<'_, ActorResult<Output>> {
        assert_eq!(Rc::strong_count(&self.0), 1);
        Box::pin(Handler::new(msg))
    }
}

// Isolate consume_one from the derive so a fix to one cannot mask a fault in the other.
struct Raw;
impl ParrotTypedDispatch for Raw {
    type Msg = Request;
    type Reply = Output;
    fn dispatch(&mut self, msg: Request) -> BoxedFuture<'_, ActorResult<Output>> {
        Box::pin(Handler::new(msg))
    }
}

enum Engine {
    Thread,
    Actix,
    Local,
    Standalone,
    StandaloneDerived,
}
async fn check(engine: Engine, mode: Mode) {
    let counts = Arc::<Counts>::default();
    let request = Request(counts.clone(), mode);
    let expected = if mode == Mode::PollPanic {
        "first poll failure"
    } else {
        "handler drop failure"
    };
    macro_rules! managed {
        ($actor:expr) => {{
            let actor = $actor;
            let error = actor.ask(request).await.err().expect("published a failed reply");
            assert!(matches!(&error, ActorError::Panic(msg) if msg.contains(expected)), "{error:?}");
            let stop = actor.stop().await.unwrap_err();
            assert!(stop.to_string().contains("handler drop failure"), "{stop:?}");
        }};
    }
    match engine {
        Engine::Thread => {
            let system = ThreadActorSystem::shared(Default::default());
            managed!(
                system
                    .spawn_typed::<Derived, Request>(Derived, "/derived")
                    .await
                    .unwrap()
            );
            system.shutdown_internal().await.unwrap();
        }
        Engine::Actix | Engine::Local => {
            let system = Arc::new(ActixActorSystem::with_arbiter_count(1).await.unwrap());
            if matches!(engine, Engine::Local) {
                managed!(
                    system
                        .spawn_local_typed::<Local, Request, _>(|| Local(Rc::new(())), "/local")
                        .await
                        .unwrap()
                );
            } else {
                managed!(
                    system
                        .spawn_typed::<Derived, Request>(Derived, "/derived")
                        .await
                        .unwrap()
                );
            }
            system.as_ref().clone().shutdown().await.unwrap();
        }
        Engine::Standalone => standalone(&mut Raw, request, expected).await,
        Engine::StandaloneDerived => {
            standalone(&mut Derived, DerivedMsg::Request(request), expected).await
        }
    }
    assert_eq!(counts.created.load(SeqCst), 1);
    assert_eq!(counts.polls.load(SeqCst), 1);
    assert_eq!(counts.dropped.load(SeqCst), 1);
    assert_eq!(
        counts.replies.load(SeqCst),
        usize::from(mode == Mode::ReplyPanic)
    );
}

async fn standalone<A: ParrotTypedDispatch>(actor: &mut A, msg: A::Msg, expected: &str) {
    let recorder = TraceRecorder::new(2).unwrap();
    let (tx, rx) = reply_channel::<A>();
    let env = recorder
        .root()
        .in_scope(|| TypedEnvelope::new(msg, Some(tx)));
    let payload = AssertUnwindSafe(consume_one(actor, env))
        .catch_unwind()
        .await
        .unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>().copied(), Some(expected));
    assert!(rx.is_disconnected() && rx.is_empty());
    recorder.close();
    let snapshot = recorder.drain();
    assert!(snapshot.terminal);
    assert_eq!(snapshot.records.len(), 1);
    assert_eq!(snapshot.records[0].status, SpanStatus::Panicked);
}

macro_rules! isolated {
    ($name:ident, $engine:ident, $mode:ident) => {
        #[test]
        fn $name() {
            const KEY: &str = "PARROT_DERIVED_DISPOSAL_CHILD";
            let name = stringify!($name);
            if std::env::var(KEY).as_deref() == Ok(name) {
                actix::System::new().block_on(check(Engine::$engine, Mode::$mode));
            } else {
                exact_child::run_blocking(name, KEY, name.as_ref(), Duration::from_secs(20));
            }
        }
    };
}
isolated!(thread_poll_and_drop, Thread, PollPanic);
isolated!(actix_poll_and_drop, Actix, PollPanic);
isolated!(local_poll_and_drop, Local, PollPanic);
isolated!(raw_poll_and_drop, Standalone, PollPanic);
isolated!(derived_poll_and_drop, StandaloneDerived, PollPanic);
isolated!(thread_drop_and_reply, Thread, ReplyPanic);
isolated!(actix_drop_and_reply, Actix, ReplyPanic);
isolated!(local_drop_and_reply, Local, ReplyPanic);
isolated!(raw_drop_and_reply, Standalone, ReplyPanic);
isolated!(derived_drop_and_reply, StandaloneDerived, ReplyPanic);

#[tokio::test]
async fn derived_dispatch_is_lazy_and_reuses_the_pending_future() {
    let mut actor = Derived;
    for cancel in [true, false] {
        let counts = Arc::<Counts>::default();
        let message = || DerivedMsg::Request(Request(counts.clone(), Mode::YieldOnce));
        drop(actor.dispatch(message()));
        assert_eq!(counts.created.load(SeqCst), 0);
        let mut dispatch = actor.dispatch(message());
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert_eq!(counts.dropped.load(SeqCst), 0);
        if cancel {
            drop(dispatch);
        } else {
            let DerivedReply::Request(out) = dispatch.await.unwrap();
            assert!(Arc::ptr_eq(&counts, &out.0));
        }
        assert_eq!(counts.created.load(SeqCst), 1);
        assert_eq!(counts.dropped.load(SeqCst), 1);
        assert_eq!(counts.polls.load(SeqCst), if cancel { 1 } else { 2 });
        assert_eq!(counts.replies.load(SeqCst), usize::from(!cancel));
    }
}
