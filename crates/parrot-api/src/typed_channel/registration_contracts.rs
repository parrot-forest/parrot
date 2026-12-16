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
