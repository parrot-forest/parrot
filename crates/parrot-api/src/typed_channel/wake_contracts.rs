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

#[derive(Clone, Copy, PartialEq)]
enum OnWake {
    Cancel,
    Commit,
    Keep,
}

fn failed_wake(action: OnWake) {
    type SendTask = Pin<Box<dyn Future<Output = crate::types::ActorResult<()>> + Send>>;
    struct FailingWake {
        action: OnWake,
        task: std::sync::Mutex<Option<SendTask>>,
        calls: AtomicUsize,
    }
    impl Wake for FailingWake {
        fn wake(self: Arc<Self>) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.action != OnWake::Keep {
                let mut task = self.task.lock().unwrap().take().unwrap();
                if self.action == OnWake::Commit {
                    let mut cx = Context::from_waker(Waker::noop());
                    let _ = task.as_mut().poll(&mut cx);
                }
                drop(task);
            }
            panic!("executor failed after handling the wake");
        }
    }

    let state = Arc::new(TypedChannelState::default());
    let (tx, rx) = flume::bounded(1);
    tx.try_send(0).unwrap();
    let failed = Arc::new(FailingWake {
        action,
        task: std::sync::Mutex::new(None),
        calls: AtomicUsize::new(0),
    });
    let mut first = Box::pin({
        let state = state.clone();
        let tx = tx.clone();
        async move { state.enqueue(&tx, 1).await }
    });
    let waker = Waker::from(failed.clone());
    assert!(first
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    *failed.task.lock().unwrap() = Some(first);
    let observers = [Arc::new(Observer::default()), Arc::new(Observer::default())];
    let counts = || observers.each_ref().map(|o| o.calls.load(Ordering::SeqCst));
    let [mut second, mut third] = [2, 3].map(|n| Box::pin(state.enqueue(&tx, n)));
    assert!(poll(second.as_mut(), &observers[0]).is_pending());
    assert!(poll(third.as_mut(), &observers[1]).is_pending());
    assert_eq!(rx.try_recv(), Ok(0));
    state.notify_capacity();
    assert_eq!(failed.calls.load(Ordering::SeqCst), 1);
    if action == OnWake::Keep {
        assert_eq!(counts(), [1, 0]);
        drop(failed.task.lock().unwrap().take().unwrap());
    }
    if action == OnWake::Commit {
        assert_eq!(rx.try_recv(), Ok(1));
        assert_eq!(counts(), [0, 0], "already consumed the freed slot");
        state.notify_capacity();
    }
    assert_eq!(counts(), [1, 0], "only one slot can be handed off");
    assert!(matches!(
        poll(second.as_mut(), &observers[0]),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_recv(), Ok(2));
    state.notify_capacity();
    assert_eq!(counts(), [1, 1]);
    assert!(matches!(
        poll(third.as_mut(), &observers[1]),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_recv(), Ok(3));
    assert!(rx.try_recv().is_err());
    assert!(state.available.is_empty());
}

#[test]
fn cancellation_inside_failed_wake_forwards_only_once() {
    failed_wake(OnWake::Cancel);
}

#[test]
fn cancellation_after_failed_wake_cannot_forward_again() {
    failed_wake(OnWake::Keep);
}

#[test]
fn commit_inside_failed_wake_consumes_the_slot() {
    failed_wake(OnWake::Commit);
}

#[test]
fn concurrent_dequeue_survives_cancellation_during_failed_wake() {
    paused_wake(true);
}

#[test]
fn concurrent_dequeue_progresses_before_an_unrelated_wake_returns() {
    paused_wake(false);
}

fn paused_wake(cancel_first: bool) {
    use std::sync::{mpsc, Mutex};

    struct PausedWake(mpsc::Sender<()>, Mutex<mpsc::Receiver<()>>);
    impl Wake for PausedWake {
        fn wake(self: Arc<Self>) {
            self.0.send(()).unwrap();
            let _ = self.1.lock().unwrap().recv();
            panic!("callback failed after cancellation");
        }
    }

    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(2);
    tx.try_send(0).unwrap();
    tx.try_send(1).unwrap();
    let (entered, start) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let waker = Waker::from(Arc::new(PausedWake(entered, Mutex::new(wait))));
    let mut first = Box::pin(state.enqueue(&tx, 2));
    assert!(first
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    let observers = std::array::from_fn::<_, 3, _>(|_| Arc::new(Observer::default()));
    let counts = || observers.each_ref().map(|o| o.calls.load(Ordering::SeqCst));
    let mut senders = [3, 4, 5].map(|id| Box::pin(state.enqueue(&tx, id)));
    for (send, obs) in senders.iter_mut().zip(&observers) {
        assert!(poll(send.as_mut(), obs).is_pending());
    }
    assert_eq!(rx.try_recv(), Ok(0));
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| state.notify_capacity());
        // Release the worker on unwind as well.
        let release = release;
        start
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        // The blocked callback might itself be waiting for a different
        // sender to make progress. Observe each handoff before releasing it.
        if cancel_first {
            drop(first);
            assert_eq!(counts(), [1, 0, 0], "cancellation stalled");
            assert_eq!(rx.try_recv(), Ok(1));
            state.notify_capacity();
        } else {
            assert_eq!(rx.try_recv(), Ok(1));
            state.notify_capacity();
            assert_eq!(counts(), [1, 0, 0], "dequeue stalled");
            drop(first);
        }
        assert_eq!(counts(), [1, 1, 0]);
        for i in 0..2 {
            assert!(matches!(
                poll(senders[i].as_mut(), &observers[i]),
                Poll::Ready(Ok(()))
            ));
        }
        drop(release);
        worker.join().unwrap();
    });
    assert_eq!(counts(), [1, 1, 0], "late panic forwarded twice");
    assert_eq!(rx.try_recv(), Ok(3));
    state.notify_capacity();
    assert_eq!(observers[2].calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll(senders[2].as_mut(), &observers[2]),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), [4, 5]);
    assert!(state.available.is_empty());
}

#[test]
fn one_dequeue_schedules_one_waiting_sender() {
    struct Schedule(usize, std::sync::mpsc::Sender<usize>);
    impl Wake for Schedule {
        fn wake(self: Arc<Self>) {
            self.1.send(self.0).unwrap();
        }
    }
    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(1);
    let (schedule, ready) = std::sync::mpsc::channel();
    let count = if cfg!(miri) { 8 } else { 512 };
    tx.try_send(0).unwrap();
    let mut senders: Vec<_> = (0..count)
        .map(|i| {
            let waker = Waker::from(Arc::new(Schedule(i, schedule.clone())));
            let mut send = Box::pin(state.enqueue(&tx, i + 1));
            assert!(send
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending());
            (send, waker)
        })
        .collect();
    let mut callbacks = 0;
    let start = std::time::Instant::now();
    for expected in 0..count {
        assert_eq!(rx.try_recv(), Ok(expected));
        state.notify_capacity();
        let mut committed = 0;
        for id in ready.try_iter() {
            callbacks += 1;
            let (send, waker) = &mut senders[id];
            if let Poll::Ready(result) = send.as_mut().poll(&mut Context::from_waker(waker)) {
                result.unwrap();
                committed += 1;
            }
        }
        assert_eq!(committed, 1);
    }
    let elapsed = start.elapsed();
    assert_eq!(rx.try_recv(), Ok(count));
    assert!(rx.try_recv().is_err());
    println!(
        "queued={count} callbacks={callbacks} elapsed_ns={}",
        elapsed.as_nanos()
    );
    assert_eq!(callbacks, count);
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

#[test]
fn cancellation_after_selection_hands_the_only_slot_to_the_next_sender() {
    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(1);
    tx.try_send(0).unwrap();
    let observers = std::array::from_fn::<_, 3, _>(|_| Arc::new(Observer::default()));
    let counts = || observers.each_ref().map(|o| o.calls.load(Ordering::SeqCst));
    let [mut first, mut next, mut last] = [1, 2, 3].map(|n| Box::pin(state.enqueue(&tx, n)));
    for (send, obs) in [&mut first, &mut next, &mut last]
        .into_iter()
        .zip(&observers)
    {
        assert!(poll(send.as_mut(), obs).is_pending());
    }
    assert_eq!(rx.try_recv(), Ok(0));
    state.notify_capacity();
    assert_eq!(counts(), [1, 0, 0]);
    drop(first);
    assert_eq!(counts(), [1, 1, 0]);
    assert!(matches!(
        poll(next.as_mut(), &observers[1]),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_recv(), Ok(2));
    state.notify_capacity();
    assert_eq!(counts(), [1, 1, 1]);
    assert!(matches!(
        poll(last.as_mut(), &observers[2]),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_recv(), Ok(3));
    assert!(rx.try_recv().is_err());
}

#[test]
fn synchronous_cancellations_forward_capacity_without_nested_wakes() {
    type SendTask = Pin<Box<dyn Future<Output = crate::types::ActorResult<()>> + Send>>;
    struct Cancel {
        task: std::sync::Mutex<Option<SendTask>>,
        calls: Arc<AtomicUsize>,
        depth: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    }
    impl Wake for Cancel {
        fn wake(self: Arc<Self>) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let depth = self.depth.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(depth, Ordering::SeqCst);
            let task = self.task.lock().unwrap().take();
            drop(task);
            self.depth.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let state = Arc::new(TypedChannelState::default());
    let (tx, rx) = flume::bounded(1);
    tx.try_send(0).unwrap();
    let [calls, depth, peak] = std::array::from_fn(|_| Arc::new(AtomicUsize::new(0)));
    let count = if cfg!(miri) { 4 } else { 1024 };
    for id in 1..=count {
        let state = state.clone();
        let tx = tx.clone();
        let mut task = Box::pin(async move { state.enqueue(&tx, id).await });
        let cancel = Arc::new(Cancel {
            task: std::sync::Mutex::new(None),
            calls: calls.clone(),
            depth: depth.clone(),
            peak: peak.clone(),
        });
        let waker = Waker::from(cancel.clone());
        assert!(task
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        *cancel.task.lock().unwrap() = Some(task);
    }
    let survivor = Arc::new(Observer::default());
    let mut last = Box::pin(state.enqueue(&tx, count + 1));
    assert!(poll(last.as_mut(), &survivor).is_pending());
    assert_eq!(rx.try_recv(), Ok(0));
    state.notify_capacity();
    assert_eq!(calls.load(Ordering::SeqCst), count);
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    assert_eq!(survivor.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll(last.as_mut(), &survivor),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_recv(), Ok(count + 1));
    assert!(rx.try_recv().is_err());
    assert!(state.available.is_empty());
}

#[test]
fn capacity_during_waker_clone_or_replacement_is_not_lost() {
    for replace in [false, true] {
        let state = Arc::new(TypedChannelState::default());
        let (tx, rx) = flume::bounded(1);
        tx.try_send(1).unwrap();
        let mut send = Box::pin(state.enqueue(&tx, 2));
        let first = Arc::new(Observer::default());
        if replace {
            assert!(poll(send.as_mut(), &first).is_pending());
        }
        let owner = state.clone();
        let receiver = rx.clone();
        let cloned = crate::waker_probe::on_clone(move || {
            assert_eq!(receiver.try_recv(), Ok(1));
            owner.notify_capacity();
        });
        assert!(matches!(
            send.as_mut().poll(&mut Context::from_waker(&cloned)),
            Poll::Ready(Ok(()))
        ));
        assert_eq!(first.calls.load(Ordering::SeqCst), usize::from(replace));
        assert_eq!(rx.try_recv(), Ok(2));
        assert!(state.available.is_empty());
    }
}

#[test]
fn failed_callback_passes_capacity_and_seal_still_rejects_every_waiter() {
    for business_only in [true, false] {
        let state = TypedChannelState::default();
        let (tx, rx) = flume::bounded(1);
        tx.try_send(0).unwrap();
        let observers = [
            failing_observer(),
            Arc::new(Observer::default()),
            failing_observer(),
            Arc::new(Observer::default()),
        ];
        let mut senders = [1, 2, 3, 4].map(|id| Box::pin(state.enqueue(&tx, id)));
        for (send, obs) in senders.iter_mut().zip(&observers) {
            assert!(poll(send.as_mut(), obs).is_pending());
        }
        assert_eq!(rx.try_recv(), Ok(0));
        state.notify_capacity();
        let counts = || observers.each_ref().map(|o| o.calls.load(Ordering::SeqCst));
        assert_eq!(counts(), [1, 1, 0, 0]);
        assert!(matches!(
            poll(senders[1].as_mut(), &observers[1]),
            Poll::Ready(Ok(()))
        ));
        if business_only {
            state.seal_business();
        } else {
            state.seal();
        }
        assert_eq!(counts(), [1, 1, 1, 1]);
        for id in [0, 2, 3] {
            assert!(matches!(
                poll(senders[id].as_mut(), &observers[id]),
                Poll::Ready(Err(ActorError::Stopped))
            ));
        }
        assert_eq!(rx.try_recv(), Ok(2));
        assert!(rx.try_recv().is_err());
    }
}

#[test]
fn successive_dequeues_wake_distinct_senders_before_they_can_repoll() {
    let state = TypedChannelState::default();
    let (tx, rx) = flume::bounded(3);
    for id in 0..3 {
        tx.try_send(id).unwrap();
    }
    let observers = std::array::from_fn::<_, 4, _>(|_| Arc::new(Observer::default()));
    let mut senders = [3, 4, 5, 6].map(|id| Box::pin(state.enqueue(&tx, id)));
    for (send, obs) in senders.iter_mut().zip(&observers) {
        assert!(poll(send.as_mut(), obs).is_pending());
    }
    for id in 0..3 {
        assert_eq!(rx.try_recv(), Ok(id));
        state.notify_capacity();
    }
    assert_eq!(
        observers.each_ref().map(|o| o.calls.load(Ordering::SeqCst)),
        [1, 1, 1, 0]
    );
    for id in [2, 1, 0] {
        assert!(matches!(
            poll(senders[id].as_mut(), &observers[id]),
            Poll::Ready(Ok(()))
        ));
    }
    assert_eq!(rx.try_recv(), Ok(5));
    state.notify_capacity();
    assert_eq!(observers[3].calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll(senders[3].as_mut(), &observers[3]),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), [4, 3, 6]);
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
