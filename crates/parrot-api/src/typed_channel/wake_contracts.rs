// SPDX-License-Identifier: AGPL-3.0-only
use super::TypedChannelState;
use crate::errors::ActorError;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
};

#[derive(Default)]
struct Observer {
    calls: AtomicUsize,
    fail: bool,
}

impl Wake for Observer {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(!self.fail, "injected mailbox notification failure");
    }
}

fn poll<F: Future>(future: Pin<&mut F>, observer: &Arc<Observer>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(&Waker::from(observer.clone())))
}

fn failing_observer() -> Arc<Observer> {
    Arc::new(Observer {
        fail: true,
        ..Default::default()
    })
}

#[test]
fn cancelled_first_waiter_leaves_the_only_wake_for_a_survivor() {
    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(1);
    for id in 0..16 {
        futures::executor::block_on(state.enqueue(&tx, id)).unwrap();
        assert_eq!(rx.try_recv(), Ok(id));
        state.notify_capacity();
    }
    tx.try_send(16).unwrap();
    let cancelled = Arc::new(Observer::default());
    let mut first = Box::pin(state.enqueue(&tx, 17));
    assert!(poll(first.as_mut(), &cancelled).is_pending());
    drop(first);
    let survivor = Arc::new(Observer::default());
    let mut second = Box::pin(state.enqueue(&tx, 18));
    assert!(poll(second.as_mut(), &survivor).is_pending());
    assert_eq!(rx.try_recv(), Ok(16));
    state.notify_capacity();
    assert_eq!(cancelled.calls.load(Ordering::SeqCst), 0);
    assert_eq!(survivor.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll(second.as_mut(), &survivor),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_recv(), Ok(18));
    assert!(rx.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_full_races_a_single_dequeue_or_seal_without_a_second_wake() {
    // Each iteration starts cold. Keep both channel ends alive so dropping a
    // peer cannot accidentally rescue a lost wake.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        for i in 0..512 {
            let state = Arc::new(TypedChannelState::default());
            let (tx, rx) = flume::bounded(1);
            tx.try_send(i).unwrap();
            let gate = Arc::new(tokio::sync::Barrier::new(2));
            let sender = {
                let gate = gate.clone();
                let state = state.clone();
                let tx = tx.clone();
                tokio::spawn(async move {
                    gate.wait().await;
                    state.enqueue(&tx, i + 1).await
                })
            };
            gate.wait().await;
            if i % 2 == 0 {
                assert_eq!(rx.try_recv(), Ok(i));
                state.notify_capacity();
                sender.await.unwrap().unwrap();
                assert_eq!(rx.try_recv(), Ok(i + 1));
            } else {
                state.seal_business();
                assert!(matches!(sender.await.unwrap(), Err(ActorError::Stopped)));
                assert_eq!(rx.try_recv(), Ok(i));
            }
            assert!(rx.try_recv().is_err());
        }
    })
    .await
    .expect("cold mailbox admission lost its only wake");
}

#[test]
fn receiver_notification_preserves_committed_send() {
    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(1);
    let observer = failing_observer();
    let mut recv = std::pin::pin!(rx.recv_async());
    assert!(poll(recv.as_mut(), &observer).is_pending());
    futures::executor::block_on(state.enqueue(&tx, 41)).expect("sender observes committed success");
    assert_eq!(observer.calls.load(Ordering::SeqCst), 1);
    assert_eq!(futures::executor::block_on(recv), Ok(41));
    assert!(rx.try_recv().is_err());
}

#[test]
fn capacity_notification_keeps_mailbox_usable() {
    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(1);
    tx.try_send(1).unwrap();
    let observer = failing_observer();
    let mut pending = std::pin::pin!(state.enqueue(&tx, 2));
    assert!(poll(pending.as_mut(), &observer).is_pending());
    assert_eq!(rx.try_recv(), Ok(1));
    state.notify_capacity();
    assert_eq!(observer.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll(pending.as_mut(), &observer),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_recv(), Ok(2));
}

#[test]
fn business_seal_rejects_waiter_and_preserves_close_observer() {
    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(1);
    tx.try_send(1).unwrap();
    let observer = failing_observer();
    let mut pending = std::pin::pin!(state.enqueue(&tx, 2));
    let closing = Arc::new(Observer::default());
    let mut closed = std::pin::pin!(state.closed());
    assert!(poll(pending.as_mut(), &observer).is_pending());
    assert!(poll(closed.as_mut(), &closing).is_pending());
    state.seal_business();
    assert_eq!(observer.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll(pending.as_mut(), &observer),
        Poll::Ready(Err(ActorError::Stopped))
    ));
    assert_eq!(rx.try_recv(), Ok(1));
    assert!(rx.try_recv().is_err());
    assert_eq!(closing.calls.load(Ordering::SeqCst), 0);
    assert!(!state.is_sealed());
    state.seal();
    assert_eq!(closing.calls.load(Ordering::SeqCst), 1);
    assert!(poll(closed.as_mut(), &closing).is_ready());
}

#[test]
fn final_seal_notifies_capacity_and_close_observers() {
    let state = TypedChannelState::default();
    let (tx, _rx) = flume::bounded(1);
    tx.try_send(1).unwrap();
    let observer = failing_observer();
    let mut pending = std::pin::pin!(state.enqueue(&tx, 2));
    assert!(poll(pending.as_mut(), &observer).is_pending());
    let healthy = Arc::new(Observer::default());
    let mut first = std::pin::pin!(state.closed());
    let mut second = std::pin::pin!(state.closed());
    assert!(poll(first.as_mut(), &observer).is_pending());
    assert!(poll(second.as_mut(), &healthy).is_pending());
    let seal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| state.seal()));
    assert_eq!(
        healthy.calls.load(Ordering::SeqCst),
        1,
        "closure must wake the independent observer"
    );
    assert!(seal.is_ok());
    assert_eq!(observer.calls.load(Ordering::SeqCst), 2);
    assert!(poll(first.as_mut(), &observer).is_ready());
    assert!(poll(second.as_mut(), &healthy).is_ready());
    assert!(matches!(
        poll(pending.as_mut(), &observer),
        Poll::Ready(Err(ActorError::Stopped))
    ));
}
