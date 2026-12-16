// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::{
    future::Future,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};

#[test]
fn unread_reply_and_waiter_are_retired_independently_after_unlock() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    struct Hostile(Arc<AtomicUsize>, &'static str, Arc<AtomicUsize>);
    impl std::task::Wake for Hostile {
        fn wake(self: Arc<Self>) {
            self.2.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl Drop for Hostile {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::panic::panic_any(self.1);
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let wakes = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = ManagedReply::channel();
    let waker = std::task::Waker::from(Arc::new(Hostile(count.clone(), "waiter", wakes.clone())));
    assert!(Pin::new(&mut rx)
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    drop(waker);
    assert!(tx
        .send(Ok(Hostile(count.clone(), "value", wakes.clone())))
        .is_ok());
    assert_eq!(wakes.load(Ordering::SeqCst), 1);
    let inner = rx.inner.clone();
    let error = std::panic::catch_unwind(move || drop(rx)).unwrap_err();
    assert_eq!(error.downcast_ref::<&str>(), Some(&"value"));
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert!(inner.state.try_lock().unwrap().rx_closed);
}

#[test]
fn reply_during_registration_is_ready_and_consumed_once() {
    let (tx, mut rx) = ManagedReply::channel();
    let inner = rx.inner.clone();
    let tx = Mutex::new(Some(tx));
    let waker = crate::waker_probe::on_clone(move || {
        assert!(
            inner.state.try_lock().is_ok(),
            "clone ran under the reply lock"
        );
        if let Some(tx) = tx.lock().unwrap().take() {
            tx.send(Ok(31u32)).unwrap();
        }
    });
    assert!(matches!(
        Pin::new(&mut rx).poll(&mut Context::from_waker(&waker)),
        Poll::Ready(Ok(Ok(31)))
    ));
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    ));
}

#[test]
fn published_reply_has_no_second_sender() {
    let (tx, mut rx) = ManagedReply::channel();
    tx.send(Ok(51)).unwrap();
    assert_eq!(rx.try_recv().unwrap().unwrap(), 51);
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    ));
}

#[test]
fn completed_broadcast_needs_no_registration() {
    let signal = IsolatedNotify::default();
    let mut waiter = Box::pin(signal.notified());
    signal.notify_waiters();
    let waker = crate::waker_probe::on_clone(|| panic!("already notified"));
    assert!(waiter
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_ready());
}

#[test]
fn broadcast_during_registration_is_observed() {
    let signal = std::sync::Arc::new(IsolatedNotify::default());
    let other = signal.clone();
    let waker = crate::waker_probe::on_clone(move || {
        assert!(
            other.state.try_lock().is_ok(),
            "clone ran under the broadcast lock"
        );
        other.notify_waiters();
    });
    let mut waiter = Box::pin(signal.notified());
    assert!(waiter
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_ready());
}

#[derive(Default)]
struct Counter(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Counter {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[test]
fn stable_observers_keep_their_wakers_until_replaced() {
    use std::sync::{atomic::Ordering, Arc};
    let signal = IsolatedNotify::default();
    let clones = Arc::new(Counter::default());
    let observed = clones.clone();
    let stable = crate::waker_probe::on_clone(move || {
        observed.0.fetch_add(1, Ordering::Relaxed);
    });
    let mut waiters = [signal.notified(), signal.notified()];
    let mut cx = Context::from_waker(&stable);
    let polls = if cfg!(miri) { 8 } else { 4096 };
    for _ in 0..polls {
        for waiter in &mut waiters {
            assert!(Pin::new(waiter).poll(&mut cx).is_pending());
        }
    }
    assert_eq!(clones.0.load(Ordering::Relaxed), 2);
    let wakes = Arc::new(Counter::default());
    let next = std::task::Waker::from(wakes.clone());
    for waiter in &mut waiters {
        assert!(Pin::new(waiter)
            .poll(&mut Context::from_waker(&next))
            .is_pending());
    }
    signal.notify_waiters();
    assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
}

#[test]
fn broadcast_during_waker_replacement_does_not_rearm_the_old_observer() {
    use std::sync::{atomic::Ordering, Arc};
    let signal = Arc::new(IsolatedNotify::default());
    let mut waiter = signal.notified();
    let wakes = Arc::new(Counter::default());
    let first = std::task::Waker::from(wakes.clone());
    assert!(Pin::new(&mut waiter)
        .poll(&mut Context::from_waker(&first))
        .is_pending());
    let other = signal.clone();
    let next = crate::waker_probe::on_clone(move || {
        assert!(other.state.try_lock().is_ok());
        other.notify_waiters();
    });
    assert!(Pin::new(&mut waiter)
        .poll(&mut Context::from_waker(&next))
        .is_ready());
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    let state = signal.state.lock().unwrap();
    assert!(state.first.is_none() && state.others.is_empty());
}

#[test]
fn cancellation_after_broadcast_cannot_remove_a_new_registration() {
    let signal = IsolatedNotify::default();
    let mut first = signal.notified();
    let mut second = signal.notified();
    let noop = std::task::Waker::noop();
    for waiter in [&mut first, &mut second] {
        assert!(Pin::new(waiter)
            .poll(&mut Context::from_waker(noop))
            .is_pending());
    }
    signal.notify_waiters();
    let count = std::sync::Arc::new(Counter::default());
    let waker = std::task::Waker::from(count.clone());
    let mut new = [signal.notified(), signal.notified()];
    for waiter in &mut new {
        assert!(Pin::new(&mut *waiter)
            .poll(&mut Context::from_waker(noop))
            .is_pending());
        assert!(Pin::new(waiter)
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
    }
    drop((first, second));
    signal.notify_waiters();
    assert_eq!(count.0.load(std::sync::atomic::Ordering::Relaxed), 2);
    for mut waiter in new {
        assert!(Pin::new(&mut waiter)
            .poll(&mut Context::from_waker(noop))
            .is_ready());
    }
}

#[test]
fn recycled_first_slot_and_wrapped_id_preserve_other_observers() {
    use std::sync::{atomic::Ordering, Arc};
    let signal = IsolatedNotify::default();
    let counts = std::array::from_fn::<_, 4, _>(|_| Arc::new(Counter::default()));
    let register = |index: usize| {
        let mut waiter = signal.notified();
        let waker = std::task::Waker::from(counts[index].clone());
        assert!(Pin::new(&mut waiter)
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        waiter
    };
    let first = register(0);
    let _second = register(1);
    drop(first);
    let _third = register(2);
    signal.state.lock().unwrap().next_id = u64::MAX;
    let _fourth = register(3);
    signal.notify_waiters();
    assert_eq!(
        counts.map(|count| count.0.load(Ordering::Relaxed)),
        [0, 1, 1, 1]
    );
}

#[test]
fn broadcast_racing_registration_observes_generation_or_wakes_exactly_once() {
    use std::sync::{atomic::Ordering, Arc, Barrier};
    let signal = IsolatedNotify::default();
    let barrier = Barrier::new(2);
    let rounds = if cfg!(miri) { 4 } else { 512 };
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..rounds {
                barrier.wait();
                signal.notify_waiters();
                barrier.wait();
            }
        });
        // Finish every rendezvous even if a registration loses its wake.
        let mut mismatches = 0;
        for _ in 0..rounds {
            let count = Arc::new(Counter::default());
            let waker = std::task::Waker::from(count.clone());
            let mut cx = Context::from_waker(&waker);
            let mut waiter = signal.notified();
            barrier.wait();
            let registered = Pin::new(&mut waiter).poll(&mut cx).is_pending();
            barrier.wait();
            if count.0.load(Ordering::Relaxed) != usize::from(registered)
                || (registered && Pin::new(&mut waiter).poll(&mut cx).is_pending())
            {
                mismatches += 1;
            }
        }
        assert_eq!(mismatches, 0);
    });
}

#[test]
fn bulk_cancellation_notifies_only_remaining_observers() {
    let sizes: &[usize] = if cfg!(any(miri, debug_assertions)) {
        &[32, 256]
    } else {
        &[2048, 8192, 32768]
    };
    for &size in sizes {
        let signal = IsolatedNotify::default();
        let count = std::sync::Arc::new(Counter::default());
        let waker = std::task::Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        let mut waiters: Vec<_> = (0..size).map(|_| signal.notified()).collect();
        for waiter in &mut waiters {
            assert!(Pin::new(waiter).poll(&mut cx).is_pending());
        }
        // Cancel from the back, forcing a linear search to visit every live
        // registration on implementations without an index.
        let started = std::time::Instant::now();
        while waiters.len() > size / 4 {
            drop(waiters.pop().unwrap());
        }
        let elapsed = started.elapsed();
        assert_eq!(std::sync::Arc::strong_count(&count), 2 + size / 4);
        signal.notify_waiters();
        assert_eq!(count.0.load(std::sync::atomic::Ordering::Relaxed), size / 4);
        for waiter in &mut waiters {
            assert!(Pin::new(waiter).poll(&mut cx).is_ready());
        }
        println!(
            "registered={size} retained={} cancel_ns={}",
            size / 4,
            elapsed.as_nanos()
        );
    }
}
