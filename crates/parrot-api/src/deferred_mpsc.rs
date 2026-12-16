//! Bounded FIFO MPSC channel with deferred receiver wakeups.
//!
//! Commits queue admission while the caller holds application locks and returns
//! a [`DeferredSendWakes`] guard whose `Drop` delivers the receiver wakeup
//! after all caller locks have been released. Works purely on standard Rust and
//! upstream crates.io `tokio`, requiring no patched `tokio` runtime.

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
pub use tokio::sync::mpsc::error::{TryRecvError, TrySendError};

#[cfg(test)]
mod registration_contracts;

struct State<T> {
    queue: VecDeque<T>,
    rx_closed: bool,
    tx_closed: bool,
    waker: Option<Waker>,
}

struct Inner<T> {
    state: AssertUnwindSafe<Mutex<State<T>>>,
    condvar: Condvar,
    max_capacity: usize,
    strong_senders: AtomicUsize,
    weak_senders: AtomicUsize,
}

impl<T> Inner<T> {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, State<T>> {
        self.state.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Guard owning a deferred receiver notification.
///
/// Drop after releasing application locks so receiver wake callbacks cannot
/// deadlock or run reentrantly under internal locks.
#[derive(Default)]
pub struct DeferredSendWakes {
    waker: Option<Waker>,
}

impl DeferredSendWakes {
    pub fn empty() -> Self {
        Self { waker: None }
    }
}

impl fmt::Debug for DeferredSendWakes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredSendWakes")
            .field("pending", &self.waker.is_some())
            .finish()
    }
}

impl Drop for DeferredSendWakes {
    fn drop(&mut self) {
        if let Some(waker) = self.waker.take() {
            if std::thread::panicking() {
                if let Err(payload) =
                    std::panic::catch_unwind(AssertUnwindSafe(move || waker.wake()))
                {
                    if let Err(secondary) =
                        std::panic::catch_unwind(AssertUnwindSafe(|| drop(payload)))
                    {
                        std::mem::forget(secondary);
                    }
                }
            } else {
                waker.wake();
            }
        }
    }
}

pub struct DeferredSender<T> {
    inner: Arc<Inner<T>>,
}

pub struct DeferredWeakSender<T> {
    inner: Arc<Inner<T>>,
}

pub struct DeferredReceiver<T> {
    inner: Arc<Inner<T>>,
}

pub type Sender<T> = DeferredSender<T>;
pub type Receiver<T> = DeferredReceiver<T>;

// State invariants hold even across unwinding waker callbacks.
impl<T: Send> UnwindSafe for DeferredSender<T> {}
impl<T: Send> RefUnwindSafe for DeferredSender<T> {}
impl<T: Send> UnwindSafe for DeferredWeakSender<T> {}
impl<T: Send> RefUnwindSafe for DeferredWeakSender<T> {}
impl<T: Send> UnwindSafe for DeferredReceiver<T> {}
impl<T: Send> RefUnwindSafe for DeferredReceiver<T> {}

/// Creates a bounded channel with `capacity` slots (`capacity` must be > 0).
pub fn channel<T>(capacity: usize) -> (DeferredSender<T>, DeferredReceiver<T>) {
    assert!(capacity > 0, "mpsc bounded channel requires buffer > 0");
    let inner = Arc::new(Inner {
        state: AssertUnwindSafe(Mutex::new(State {
            queue: VecDeque::new(),
            rx_closed: false,
            tx_closed: false,
            waker: None,
        })),
        condvar: Condvar::new(),
        max_capacity: capacity,
        strong_senders: AtomicUsize::new(1),
        weak_senders: AtomicUsize::new(0),
    });
    (
        DeferredSender {
            inner: Arc::clone(&inner),
        },
        DeferredReceiver { inner },
    )
}

impl<T> fmt::Debug for DeferredSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredSender")
            .field("max_capacity", &self.inner.max_capacity)
            .finish()
    }
}

impl<T> fmt::Debug for DeferredReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredReceiver")
            .field("max_capacity", &self.inner.max_capacity)
            .finish()
    }
}

impl<T> Clone for DeferredSender<T> {
    fn clone(&self) -> Self {
        self.inner.strong_senders.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> Drop for DeferredSender<T> {
    fn drop(&mut self) {
        if self.inner.strong_senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            let waker = {
                let mut state = self.inner.lock_state();
                state.tx_closed = true;
                self.inner.condvar.notify_all();
                state.waker.take()
            };
            drop(DeferredSendWakes { waker });
        }
    }
}

impl<T> Clone for DeferredWeakSender<T> {
    fn clone(&self) -> Self {
        self.inner.weak_senders.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> Drop for DeferredWeakSender<T> {
    fn drop(&mut self) {
        self.inner.weak_senders.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<T> DeferredWeakSender<T> {
    pub fn upgrade(&self) -> Option<DeferredSender<T>> {
        let mut current = self.inner.strong_senders.load(Ordering::Acquire);
        loop {
            if current == 0 {
                return None;
            }
            match self.inner.strong_senders.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(DeferredSender {
                        inner: Arc::clone(&self.inner),
                    });
                }
                Err(next) => current = next,
            }
        }
    }
}

impl<T> DeferredSender<T> {
    pub fn try_send_deferred(&self, value: T) -> (Result<(), TrySendError<T>>, DeferredSendWakes) {
        let mut state = self.inner.lock_state();
        if state.rx_closed {
            return (Err(TrySendError::Closed(value)), DeferredSendWakes::empty());
        }
        if state.queue.len() >= self.inner.max_capacity {
            return (Err(TrySendError::Full(value)), DeferredSendWakes::empty());
        }
        state.queue.push_back(value);
        let waker = state.waker.take();
        self.inner.condvar.notify_one();
        drop(state);
        (Ok(()), DeferredSendWakes { waker })
    }

    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let (result, wakes) = self.try_send_deferred(value);
        drop(wakes);
        result
    }

    pub fn is_closed(&self) -> bool {
        self.inner.lock_state().rx_closed
    }

    pub fn capacity(&self) -> usize {
        let state = self.inner.lock_state();
        self.inner.max_capacity.saturating_sub(state.queue.len())
    }

    pub fn max_capacity(&self) -> usize {
        self.inner.max_capacity
    }

    pub fn downgrade(&self) -> DeferredWeakSender<T> {
        self.inner.weak_senders.fetch_add(1, Ordering::Relaxed);
        DeferredWeakSender {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> Drop for DeferredReceiver<T> {
    fn drop(&mut self) {
        let mut state = self.inner.lock_state();
        state.rx_closed = true;
        let waiter = state.waker.take();
        let drained: VecDeque<T> = std::mem::take(&mut state.queue);
        drop(state);
        // A waiter may own a sender. Separately retire every queued value
        // even if another destructor panics during cancellation.
        let mut cleanup = crate::owned_input::Retirement::default();
        cleanup.release(waiter);
        for value in drained {
            cleanup.release(value);
        }
        cleanup.finish();
    }
}

impl<T> DeferredReceiver<T> {
    pub fn close(&mut self) {
        // The last sender still notifies the parked receiver after the
        // subscription owner has released its table lock.
        self.inner.lock_state().rx_closed = true;
    }

    pub fn is_closed(&self) -> bool {
        let state = self.inner.lock_state();
        state.rx_closed || state.tx_closed
    }

    pub fn is_empty(&self) -> bool {
        self.inner.lock_state().queue.is_empty()
    }

    pub fn len(&self) -> usize {
        self.inner.lock_state().queue.len()
    }

    pub fn capacity(&self) -> usize {
        let state = self.inner.lock_state();
        self.inner.max_capacity.saturating_sub(state.queue.len())
    }

    pub fn max_capacity(&self) -> usize {
        self.inner.max_capacity
    }

    pub fn sender_strong_count(&self) -> usize {
        self.inner.strong_senders.load(Ordering::Acquire)
    }

    pub fn sender_weak_count(&self) -> usize {
        self.inner.weak_senders.load(Ordering::Acquire)
    }

    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let mut state = self.inner.lock_state();
        if let Some(value) = state.queue.pop_front() {
            return Ok(value);
        }
        if state.tx_closed || state.rx_closed {
            Err(TryRecvError::Disconnected)
        } else {
            Err(TryRecvError::Empty)
        }
    }

    fn poll_queue<R>(
        &mut self,
        cx: &mut Context<'_>,
        read: impl FnOnce(&mut VecDeque<T>) -> R,
    ) -> Poll<R> {
        let mut state = self.inner.lock_state();
        if !state.queue.is_empty() || state.tx_closed || state.rx_closed {
            return Poll::Ready(read(&mut state.queue));
        }
        if state
            .waker
            .as_ref()
            .is_some_and(|old| old.will_wake(cx.waker()))
        {
            return Poll::Pending;
        }
        // RawWaker::clone can synchronously send or close the channel.
        drop(state);
        let mut waiter = crate::owned_input::Input::new(cx.waker().clone());
        let mut state = self.inner.lock_state();
        if !state.queue.is_empty() || state.tx_closed || state.rx_closed {
            return Poll::Ready(read(&mut state.queue));
        }
        let old = state.waker.replace(waiter.take());
        drop(state);
        drop(old);
        Poll::Pending
    }

    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.poll_queue(cx, VecDeque::pop_front)
    }

    pub fn poll_recv_many(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut Vec<T>,
        limit: usize,
    ) -> Poll<usize> {
        if limit == 0 {
            return Poll::Ready(0);
        }
        self.poll_queue(cx, |queue| {
            let count = limit.min(queue.len());
            buffer.reserve(count);
            buffer.extend(queue.drain(..count));
            count
        })
    }

    pub async fn recv(&mut self) -> Option<T> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    pub async fn recv_many(&mut self, buffer: &mut Vec<T>, limit: usize) -> usize {
        poll_fn(|cx| self.poll_recv_many(cx, buffer, limit)).await
    }

    pub fn blocking_recv(&mut self) -> Option<T> {
        let mut state = self.inner.lock_state();
        loop {
            if let Some(value) = state.queue.pop_front() {
                return Some(value);
            }
            if state.tx_closed || state.rx_closed {
                return None;
            }
            state = self
                .inner
                .condvar
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    pub fn blocking_recv_many(&mut self, buffer: &mut Vec<T>, limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }
        let mut state = self.inner.lock_state();
        loop {
            let mut count = 0;
            while count < limit {
                let Some(value) = state.queue.pop_front() else {
                    break;
                };
                buffer.push(value);
                count += 1;
            }
            if count > 0 {
                return count;
            }
            if state.tx_closed || state.rx_closed {
                return 0;
            }
            state = self
                .inner
                .condvar
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }
    }
}
