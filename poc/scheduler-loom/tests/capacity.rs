// SPDX-License-Identifier: AGPL-3.0-only
//! Compile the production capacity queue with Loom's locks, atomics and IDs.
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::{sync, thread};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

#[path = "../../../crates/parrot-api/src/typed_channel/capacity.rs"]
mod capacity;
use capacity::{Capacity, Wait};

// Use the production waker owner without pulling an async runtime into Loom.
#[allow(dead_code)]
mod errors {
    pub enum ActorError {
        Panic(String),
    }
}
mod types {
    pub type ActorResult<T> = Result<T, super::errors::ActorError>;
    pub type BoxedFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;
}
#[allow(dead_code)]
#[path = "../../../crates/parrot-api/src/owned_input.rs"]
mod owned_input;

struct TypedChannelState;
impl TypedChannelState {
    fn notify(callback: impl FnOnce()) {
        // All model wakers are infallible. Let Loom report assertion failures.
        callback();
    }
}

#[derive(Default)]
struct Signal(AtomicUsize);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Signal {
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    fn poll(self: &Arc<Self>, wait: &mut Wait<'_>) -> Poll<()> {
        let waker = Waker::from(self.clone());
        Pin::new(wait).poll(&mut Context::from_waker(&waker))
    }
}

#[test]
fn first_poll_observes_the_only_dequeue() {
    loom::model(|| {
        let queue = sync::Arc::new(Capacity::default());
        let mut wait = queue.notified();
        let signal = Arc::new(Signal::default());
        let other = queue.clone();
        let release = thread::spawn(move || other.notify_one());
        let pending = signal.poll(&mut wait).is_pending();
        release.join().unwrap();
        assert_eq!(
            signal.count(),
            usize::from(pending),
            "first poll lost its wake"
        );
        if pending {
            assert!(signal.poll(&mut wait).is_ready());
        }
        assert!(queue.is_empty());
    });
}

#[test]
fn replacement_receives_or_observes_the_only_dequeue() {
    loom::model(|| {
        let queue = sync::Arc::new(Capacity::default());
        let [old, new] = std::array::from_fn(|_| Arc::new(Signal::default()));
        let mut wait = queue.notified();
        assert!(old.poll(&mut wait).is_pending());
        let other = queue.clone();
        let release = thread::spawn(move || other.notify_one());
        let pending = new.poll(&mut wait).is_pending();
        release.join().unwrap();
        assert_eq!(old.count() + new.count(), 1, "one callback per slot");
        assert_eq!(
            new.count(),
            usize::from(pending),
            "replacement lost its wake"
        );
        if pending {
            assert!(new.poll(&mut wait).is_ready());
        }
        assert!(queue.is_empty());
    });
}

#[test]
fn concurrent_cancellation_transfers_to_exactly_one_survivor() {
    loom::model(|| {
        let queue = sync::Arc::new(Capacity::default());
        let [a, b, c] = std::array::from_fn(|_| Arc::new(Signal::default()));
        let [mut first, mut next, mut last] = std::array::from_fn(|_| queue.notified());
        assert!(a.poll(&mut first).is_pending());
        assert!(b.poll(&mut next).is_pending());
        assert!(c.poll(&mut last).is_pending());
        let other = queue.clone();
        let release = thread::spawn(move || other.notify_one());
        drop(first);
        release.join().unwrap();
        assert_eq!(
            [b.count(), c.count()],
            [1, 0],
            "one survivor must receive the slot"
        );
        assert!(b.poll(&mut next).is_ready());
        assert!(c.poll(&mut last).is_pending());
        queue.notify_one();
        assert_eq!(c.count(), 1);
        assert!(c.poll(&mut last).is_ready());
        assert!(queue.is_empty());
    });
}

#[test]
fn close_and_dequeue_wake_each_registration_once() {
    loom::model(|| {
        let queue = sync::Arc::new(Capacity::default());
        let [a, b] = std::array::from_fn(|_| Arc::new(Signal::default()));
        let [mut first, mut second] = std::array::from_fn(|_| queue.notified());
        assert!(a.poll(&mut first).is_pending());
        assert!(b.poll(&mut second).is_pending());
        let other = queue.clone();
        let release = thread::spawn(move || other.notify_one());
        queue.notify_all();
        release.join().unwrap();
        assert_eq!(
            [a.count(), b.count()],
            [1, 1],
            "close must reach both senders"
        );
        assert!(a.poll(&mut first).is_ready());
        assert!(b.poll(&mut second).is_ready());
        assert!(queue.is_empty());
    });
}

#[test]
fn a_second_thread_can_signal_while_the_first_is_in_wake() {
    struct Pausing(AtomicUsize);
    impl Wake for Pausing {
        fn wake(self: Arc<Self>) {
            thread::yield_now();
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    loom::model(|| {
        let queue = sync::Arc::new(Capacity::default());
        let signal = Arc::new(Pausing(AtomicUsize::new(0)));
        let waker = Waker::from(signal.clone());
        let mut cx = Context::from_waker(&waker);
        let mut waits = [queue.notified(), queue.notified()];
        for wait in &mut waits {
            assert!(Pin::new(wait).poll(&mut cx).is_pending());
        }
        let other = queue.clone();
        let release = thread::spawn(move || other.notify_one());
        queue.notify_one();
        let observed = signal.0.load(Ordering::SeqCst);
        release.join().unwrap();
        assert!(observed > 0, "both notifications stalled");
        assert_eq!(signal.0.load(Ordering::SeqCst), 2);
        for wait in &mut waits {
            assert!(Pin::new(wait).poll(&mut cx).is_ready());
        }
        assert!(queue.is_empty());
    });
}
