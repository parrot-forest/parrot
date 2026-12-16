// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use std::task::Wake;

#[test]
fn cancelling_a_queue_retires_all_values_before_resuming_the_first_failure() {
    #[derive(Debug)]
    struct Value(usize, Arc<AtomicUsize>);
    impl Drop for Value {
        fn drop(&mut self) {
            self.1.fetch_add(1, Ordering::SeqCst);
            if self.0 != 3 {
                std::panic::panic_any(self.0);
            }
        }
    }
    for unwind in [false, true] {
        let count = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = channel(3);
        for i in 1..=3 {
            tx.try_send(Value(i, count.clone())).unwrap();
        }
        let error = std::panic::catch_unwind(move || {
            let _held = rx;
            if unwind {
                std::panic::panic_any(0usize);
            }
        })
        .unwrap_err();
        assert_eq!(error.downcast_ref::<usize>(), Some(&usize::from(!unwind)));
        assert_eq!(count.load(Ordering::SeqCst), 3);
        assert!(tx.is_closed());
    }
}

#[test]
fn registration_rechecks_a_send_inside_waker_clone() {
    for many in [false, true] {
        let (tx, mut rx) = channel(2);
        let waker = crate::waker_probe::on_clone(move || {
            assert!(
                tx.inner.state.0.try_lock().is_ok(),
                "clone ran under the queue lock"
            );
            tx.try_send(73).unwrap();
        });
        let mut cx = Context::from_waker(&waker);
        if many {
            let mut buffer = vec![1];
            assert_eq!(rx.poll_recv_many(&mut cx, &mut buffer, 2), Poll::Ready(1));
            assert_eq!(buffer, [1, 73]);
        } else {
            assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Some(73)));
        }
        assert!(rx.is_empty());
    }
}

struct Retire(DeferredSender<u8>, Arc<AtomicUsize>);
impl Wake for Retire {
    fn wake(self: Arc<Self>) {
        panic!("registration replacement must not signal data availability");
    }
}
impl Drop for Retire {
    fn drop(&mut self) {
        self.1.store(
            if self.0.inner.state.0.try_lock().is_ok() {
                1
            } else {
                2
            },
            Ordering::SeqCst,
        );
    }
}

#[test]
fn replaced_and_closed_waiters_retire_after_unlock() {
    for mode in 0..4 {
        let (tx, mut rx) = channel(1);
        let observed = Arc::new(AtomicUsize::new(0));
        let waker = Waker::from(Arc::new(Retire(tx.clone(), observed.clone())));
        assert!(rx.poll_recv(&mut Context::from_waker(&waker)).is_pending());
        drop(waker);
        let mut cx = Context::from_waker(Waker::noop());
        match mode {
            0 => assert!(rx.poll_recv(&mut cx).is_pending()),
            1 => assert!(rx.poll_recv_many(&mut cx, &mut vec![], 1).is_pending()),
            2 => {
                rx.close();
                assert_eq!(observed.load(Ordering::SeqCst), 0);
                drop(rx);
            }
            _ => drop(rx),
        }
        assert_eq!(observed.load(Ordering::SeqCst), 1, "mode {mode}");
    }
}

#[test]
fn last_sender_wakes_closed_receiver_once() {
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (tx, mut rx) = channel::<u8>(1);
    let last = tx.clone();
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    assert!(rx.poll_recv(&mut Context::from_waker(&waker)).is_pending());
    rx.close();
    drop(tx);
    assert_eq!(count.0.load(Ordering::SeqCst), 0);
    drop(last);
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
    drop(rx);
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
}
