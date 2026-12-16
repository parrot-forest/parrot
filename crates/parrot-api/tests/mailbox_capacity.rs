// SPDX-License-Identifier: AGPL-3.0-only
//! Registered receivers have not yet consumed the messages that woke them.
use flume::{bounded, SendGate, TrySendError};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

#[path = "../../parrot-remote/tests/support/exact_report.rs"]
mod exact_report;

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn poll<F: Future + Unpin>(f: &mut F, waker: &Waker) -> Poll<F::Output> {
    std::pin::Pin::new(f).poll(&mut Context::from_waker(waker))
}

fn check_bound(deferred: bool) {
    for cap in [1, 2, 7] {
        let (tx, rx) = bounded(cap);
        let mut receivers: Vec<_> = (0..cap + 2).map(|_| rx.recv_async()).collect();
        for waiter in &mut receivers {
            assert!(poll(waiter, Waker::noop()).is_pending());
        }
        for i in 0..cap {
            tx.try_send(i).unwrap();
        }
        assert!(tx.is_full());
        let result = if deferred {
            let (result, wakes) = tx.try_send_deferred(cap);
            drop(wakes);
            result
        } else {
            tx.try_send(cap)
        };
        assert_eq!(result, Err(TrySendError::Full(cap)));
        assert_eq!(rx.len(), cap);
        drop(receivers);
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            (0..cap).collect::<Vec<_>>()
        );
    }
}

#[test]
fn try_send_respects_capacity_with_parked_receivers() {
    check_bound(false);
}

#[test]
fn deferred_send_respects_capacity_with_parked_receivers() {
    check_bound(true);
}

#[test]
fn queued_send_waits_and_wakes_the_next_receiver_on_refill() {
    let (tx, rx) = bounded(1);
    let mut first = rx.recv_async();
    let mut second = rx.recv_async();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    assert!(poll(&mut first, Waker::noop()).is_pending());
    assert!(poll(&mut second, &waker).is_pending());
    tx.try_send(10).unwrap();
    let mut send = tx.send_async(11);
    assert!(poll(&mut send, Waker::noop()).is_pending());
    assert_eq!(wakes.0.load(Ordering::SeqCst), 0);
    // A different receiver wins the first message. Its dequeue must also
    // make the newly admitted message visible to an already parked waiter.
    assert_eq!(rx.try_recv(), Ok(10));
    assert_eq!(poll(&mut send, Waker::noop()), Poll::Ready(Ok(())));
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert_eq!(poll(&mut second, &waker), Poll::Ready(Ok(11)));
    assert!(rx.is_empty());
}

#[test]
fn revocation_returns_the_unadmitted_message() {
    let (tx, rx) = bounded(1);
    let gate = SendGate::default();
    let mut first = rx.recv_async();
    let mut second = rx.recv_async();
    assert!(poll(&mut first, Waker::noop()).is_pending());
    assert!(poll(&mut second, Waker::noop()).is_pending());
    tx.try_send(10).unwrap();
    let (mut send, wakes) = gate.send_deferred(&tx, 11);
    drop(wakes);
    assert!(poll(&mut send, Waker::noop()).is_pending());
    drop(gate.close_deferred());
    assert_eq!(
        poll(&mut send, Waker::noop()),
        Poll::Ready(Err(flume::SendError(11)))
    );
    assert_eq!(poll(&mut first, Waker::noop()), Poll::Ready(Ok(10)));
    assert!(rx.is_empty());
}

#[test]
fn zero_capacity_requires_one_registered_receiver_per_send() {
    let (tx, rx) = bounded(0);
    let mut first = rx.recv_async();
    let mut second = rx.recv_async();
    assert_eq!(tx.try_send(1), Err(TrySendError::Full(1)));
    assert!(poll(&mut first, Waker::noop()).is_pending());
    assert!(poll(&mut second, Waker::noop()).is_pending());
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    assert_eq!(tx.try_send(3), Err(TrySendError::Full(3)));
    assert_eq!(poll(&mut first, Waker::noop()), Poll::Ready(Ok(1)));
    assert_eq!(poll(&mut second, Waker::noop()), Poll::Ready(Ok(2)));
}

#[test]
fn after_drain_an_arrival_cannot_overtake_queued_senders() {
    let (tx, rx) = bounded(2);
    tx.try_send(10).unwrap();
    tx.try_send(11).unwrap();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut a = tx.send_async(12);
    let mut b = tx.send_async(13);
    assert!(poll(&mut a, &waker).is_pending());
    assert!(poll(&mut b, &waker).is_pending());
    let drained = rx.drain();
    assert_eq!(wakes.0.load(Ordering::SeqCst), 0);
    assert_eq!(tx.try_send(14), Err(TrySendError::Full(14)));
    assert_eq!(wakes.0.load(Ordering::SeqCst), 2);
    assert_eq!(drained.collect::<Vec<_>>(), [10, 11]);
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), [12, 13]);
    assert_eq!(poll(&mut a, &waker), Poll::Ready(Ok(())));
    assert_eq!(poll(&mut b, &waker), Poll::Ready(Ok(())));
}

fn observe_after_drain(observe: impl FnOnce(&flume::Sender<u8>, &flume::Receiver<u8>)) {
    let (tx, rx) = bounded(2);
    let mut first = rx.recv_async();
    let mut second = rx.recv_async();
    assert!(poll(&mut first, Waker::noop()).is_pending());
    assert!(poll(&mut second, Waker::noop()).is_pending());
    let mut a = rx.recv_async();
    let mut b = rx.recv_async();
    let wa = Arc::new(Wakes::default());
    let wb = Arc::new(Wakes::default());
    assert!(poll(&mut a, &Waker::from(wa.clone())).is_pending());
    assert!(poll(&mut b, &Waker::from(wb.clone())).is_pending());
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    let mut third = tx.send_async(3);
    let mut fourth = tx.send_async(4);
    assert!(poll(&mut third, Waker::noop()).is_pending());
    assert!(poll(&mut fourth, Waker::noop()).is_pending());
    assert_eq!(rx.drain().collect::<Vec<_>>(), [1, 2]);
    drop((first, second));
    let counts = || (wa.0.load(Ordering::SeqCst), wb.0.load(Ordering::SeqCst));
    assert_eq!(counts(), (0, 0));

    // A length query can admit both offers. Neither waiting task should
    // have to poll speculatively or depend on a later unrelated send.
    observe(&tx, &rx);
    assert_eq!(counts(), (1, 1), "missing receiver notification on refill");
    assert_eq!(poll(&mut third, Waker::noop()), Poll::Ready(Ok(())));
    assert_eq!(poll(&mut fourth, Waker::noop()), Poll::Ready(Ok(())));
    assert_eq!(poll(&mut a, Waker::noop()), Poll::Ready(Ok(3)));
    assert_eq!(poll(&mut b, Waker::noop()), Poll::Ready(Ok(4)));
    assert!(rx.is_empty());
}

#[test]
fn len_notifies_receivers_of_promoted_offers() {
    observe_after_drain(|tx, _| assert_eq!(tx.len(), 2));
    observe_after_drain(|_, rx| assert_eq!(rx.len(), 2));
}

#[test]
fn is_empty_notifies_receivers_of_promoted_offers() {
    observe_after_drain(|tx, _| assert!(!tx.is_empty()));
    observe_after_drain(|_, rx| assert!(!rx.is_empty()));
}

#[test]
fn is_full_notifies_receivers_of_promoted_offers() {
    observe_after_drain(|tx, _| assert!(tx.is_full()));
    observe_after_drain(|_, rx| assert!(rx.is_full()));
}

#[test]
fn deferred_stream_notification_cannot_consume_the_next_waker() {
    use futures::StreamExt;
    for cap in [0, 1] {
        let (tx, rx) = bounded(cap);
        let mut stream = rx.stream();
        let old = Arc::new(Wakes::default());
        let next = Arc::new(Wakes::default());
        let old_waker = Waker::from(old.clone());
        let next_waker = Waker::from(next.clone());
        assert!(poll(&mut stream.next(), &old_waker).is_pending());
        let (result, notification) = tx.try_send_deferred(41);
        result.unwrap();
        assert_eq!(old.0.load(Ordering::SeqCst), 0);
        assert_eq!(poll(&mut stream.next(), &old_waker), Poll::Ready(Some(41)));
        assert!(poll(&mut stream.next(), &next_waker).is_pending());
        drop(notification);
        assert_eq!(next.0.load(Ordering::SeqCst), 0);
        tx.try_send(42).unwrap();
        assert_eq!(next.0.load(Ordering::SeqCst), 1);
        assert_eq!(poll(&mut stream.next(), &next_waker), Poll::Ready(Some(42)));
        drop(tx);
        assert_eq!(poll(&mut stream.next(), &next_waker), Poll::Ready(None));
    }
}

struct PanicsOnWake(Arc<AtomicUsize>);

impl Wake for PanicsOnWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("sibling receiver wake");
    }
}

fn sibling_wake(stream: bool) {
    use futures::StreamExt;
    let (tx, rx) = bounded(2);
    let mut first = rx.recv_async();
    let mut items = rx.stream();
    let mut next = items.next();
    let mut follower = rx.recv_async();
    let mut second = rx.recv_async();
    let mut third = rx.recv_async();
    let count = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(PanicsOnWake(count.clone())));
    if stream {
        assert!(poll(&mut next, Waker::noop()).is_pending());
        // A stream forwards its initial wake to one more receiver.
        assert!(poll(&mut follower, Waker::noop()).is_pending());
    } else {
        assert!(poll(&mut first, Waker::noop()).is_pending());
    }
    assert!(poll(&mut second, Waker::noop()).is_pending());
    assert!(poll(&mut third, &waker).is_pending());
    tx.try_send(41).unwrap();
    tx.try_send(42).unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 0);
    if stream {
        assert_eq!(poll(&mut next, Waker::noop()), Poll::Ready(Some(41)));
    } else {
        assert_eq!(poll(&mut first, Waker::noop()), Poll::Ready(Ok(41)));
    }
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(poll(&mut second, Waker::noop()), Poll::Ready(Ok(42)));
    assert!(poll(&mut third, Waker::noop()).is_pending());
    tx.try_send(43).unwrap();
    assert_eq!(poll(&mut third, Waker::noop()), Poll::Ready(Ok(43)));
    assert!(rx.is_empty());
}

#[test]
fn sibling_waker_panic_cannot_revoke_a_claimed_message() {
    sibling_wake(false);
}

#[test]
fn sibling_waker_panic_cannot_revoke_a_claimed_stream_item() {
    sibling_wake(true);
}

struct LastReader {
    drops: Arc<AtomicUsize>,
    wakes: Arc<AtomicUsize>,
}

impl Wake for LastReader {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

impl Drop for LastReader {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        panic!("receiver registration retired");
    }
}

fn retire_reader(stream: bool, unwinding: bool) {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    let (tx, rx) = bounded::<u8>(0);
    let drops = Arc::new(AtomicUsize::new(0));
    let wakes = Arc::new(AtomicUsize::new(0));
    let result = catch_unwind(AssertUnwindSafe(|| {
        use futures::StreamExt;
        let mut receive = rx.recv_async();
        let mut items = rx.stream();
        let waker = Waker::from(Arc::new(LastReader {
            drops: drops.clone(),
            wakes: wakes.clone(),
        }));
        if stream {
            assert!(poll(&mut items.next(), &waker).is_pending());
        } else {
            assert!(poll(&mut receive, &waker).is_pending());
        }
        drop(waker);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        if unwinding {
            panic!("owner failed");
        }
    }));
    let expected = if unwinding {
        "owner failed"
    } else {
        "receiver registration retired"
    };
    assert_eq!(result.unwrap_err().downcast_ref::<&str>(), Some(&expected));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(wakes.load(Ordering::SeqCst), 0);
    assert_eq!(tx.try_send(1), Err(TrySendError::Full(1)));
    let mut next = rx.recv_async();
    assert!(poll(&mut next, Waker::noop()).is_pending());
    tx.try_send(2).unwrap();
    assert_eq!(poll(&mut next, Waker::noop()), Poll::Ready(Ok(2)));
    assert!(rx.is_empty());
}

#[test]
fn normal_reader_cancellation_propagates_registration_failure() {
    for stream in [false, true] {
        retire_reader(stream, false);
    }
}

fn check_unwind(name: &str, stream: bool) {
    const KEY: &str = "PARROT_READER_UNWIND_CASE";
    if cfg!(miri) || std::env::var(KEY).as_deref() == Ok(name) {
        retire_reader(stream, true);
        println!("READER_RETIRED {name}");
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(exact_report::args(name))
        .env(KEY, name)
        .env_remove("RUST_TEST_NOCAPTURE")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{}\n{stdout}\n{stderr}",
        output.status
    );
    exact_report::verify(name, &stdout, &stderr);
    assert!(stdout
        .lines()
        .any(|line| line == format!("READER_RETIRED {name}")));
}

#[test]
fn receive_cancellation_preserves_owner_unwind() {
    check_unwind("receive_cancellation_preserves_owner_unwind", false);
}

#[test]
fn stream_cancellation_preserves_owner_unwind() {
    check_unwind("stream_cancellation_preserves_owner_unwind", true);
}

// Cloning the caller's waker creates a registration with independent cleanup.
// Only the registration panics. The original waker remains usable.
fn temporary_registration(drops: &Arc<AtomicUsize>) -> Waker {
    use std::task::{RawWaker, RawWakerVTable};
    unsafe fn clone(data: *const ()) -> RawWaker {
        // SAFETY: borrow the original Arc count, leaving it for wake or drop.
        let source =
            std::mem::ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<AtomicUsize>()) });
        RawWaker::from(Arc::new(LastReader {
            drops: Arc::clone(&source),
            wakes: Arc::new(AtomicUsize::new(0)),
        }))
    }
    unsafe fn release(data: *const ()) {
        // SAFETY: both consuming operations release the one original count.
        drop(unsafe { Arc::from_raw(data.cast::<AtomicUsize>()) });
    }
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, release, |_| {}, release);
    let raw = RawWaker::new(Arc::into_raw(drops.clone()).cast(), &VTABLE);
    // SAFETY: all callbacks implement a no-op wake for the same task and
    // own or borrow thread-safe state according to the vtable contract.
    unsafe { Waker::from_raw(raw) }
}

fn immediate_receive(stream: bool) {
    use futures::StreamExt;
    let (tx, rx) = bounded(2);
    tx.try_send(41).unwrap();
    tx.try_send(42).unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let waker = temporary_registration(&drops);
    if stream {
        assert_eq!(poll(&mut rx.stream().next(), &waker), Poll::Ready(Some(41)));
    } else {
        assert_eq!(poll(&mut rx.recv_async(), &waker), Poll::Ready(Ok(41)));
    }
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(rx.try_recv(), Ok(42));
    assert!(rx.is_empty());
}

#[test]
fn immediate_receive_survives_unused_registration_panic() {
    immediate_receive(false);
}

#[test]
fn immediate_stream_survives_unused_registration_panic() {
    immediate_receive(true);
}

#[test]
fn immediate_send_survives_unused_registration_panic() {
    let (tx, rx) = bounded(1);
    let drops = Arc::new(AtomicUsize::new(0));
    let waker = temporary_registration(&drops);
    assert_eq!(poll(&mut tx.send_async(41), &waker), Poll::Ready(Ok(())));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(rx.try_recv(), Ok(41));
    assert!(rx.is_empty());
}

#[test]
fn disconnected_send_returns_payload_despite_unused_registration_panic() {
    let (tx, rx) = bounded(1);
    drop(rx);
    let drops = Arc::new(AtomicUsize::new(0));
    let waker = temporary_registration(&drops);
    assert_eq!(
        poll(&mut tx.send_async(41), &waker),
        Poll::Ready(Err(flume::SendError(41)))
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
