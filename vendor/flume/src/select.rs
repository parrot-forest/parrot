//! Types that permit waiting upon multiple blocking operations using the [`Selector`] interface.

use crate::*;
use spin1::Mutex as Spinlock;
use std::{any::Any, marker::PhantomData};

#[cfg(feature = "eventual-fairness")]
use nanorand::Rng;

#[cfg(test)]
mod wake_contracts;

// A unique token corresponding to an event in a selector
type Token = usize;
type Choice = Arc<Spinlock<Option<Token>>>;
const CANCELLED: Token = usize::MAX;

#[derive(Clone)]
pub(super) struct Arm {
    token: Token,
    choice: Choice,
}

impl Arm {
    // Only commit while holding the channel lock. Never call user code,
    // acquire a channel lock or notify a waiter under a choice lock.
    pub(super) fn claim(&self) -> bool {
        self.claim_if(|| true)
    }

    fn claim_if(&self, ready: impl FnOnce() -> bool) -> bool {
        let mut winner = self.choice.lock();
        if winner.is_some() || !ready() {
            return false;
        }
        *winner = Some(self.token);
        true
    }

    fn pair(&self, peer: &Self) -> bool {
        if Arc::ptr_eq(&self.choice, &peer.choice) {
            return false;
        }
        // Crossed selectors can meet concurrently on different channels.
        let (a, b) = if Arc::as_ptr(&self.choice) < Arc::as_ptr(&peer.choice) {
            (self, peer)
        } else {
            (peer, self)
        };
        let mut first = a.choice.lock();
        let mut second = b.choice.lock();
        if first.is_some() || second.is_some() {
            return false;
        }
        *first = Some(a.token);
        *second = Some(b.token);
        true
    }
}

struct SelectSignal(
    thread::Thread,
    Arm,
    AtomicBool,
    Arc<Spinlock<VecDeque<Token>>>,
);

impl Signal for SelectSignal {
    fn accepts_send(&self) -> bool {
        self.1.claim()
    }
    fn prepare(&self) {
        self.2.store(true, Ordering::SeqCst);
    }
    fn fire(&self) -> bool {
        self.3.lock().push_back(self.1.token);
        self.0.unpark();
        false
    }

    fn as_any(&self) -> &(dyn Any + 'static) {
        self
    }
    fn as_ptr(&self) -> *const () {
        self as *const _ as *const ()
    }
}

// Only zero-capacity selector receivers use a slot. A notification
// transferred from a cancelled waiter may encounter a losing arm.
pub(super) fn claim_slot(signal: &dyn Signal) -> bool {
    signal
        .as_any()
        .downcast_ref::<SelectSignal>()
        .is_none_or(|s| s.1.claim())
}

impl<U> Chan<U> {
    // A zero-capacity selector receiver owns a slot. Reserve both choices
    // before transferring the value. A selector must skip its own arms.
    pub(super) fn rendezvous(
        &mut self,
        value: U,
        sender: Option<&Arm>,
        wakes: &mut DeferredSendWakes<U>,
    ) -> Result<(), U> {
        let index = self.waiting.iter().position(|hook| {
            let receiver = hook.signal().as_any().downcast_ref::<SelectSignal>();
            match (sender, receiver) {
                (Some(a), Some(b)) => a.pair(&b.1),
                (None, Some(b)) => b.1.claim(),
                (Some(a), None) => a.claim(),
                (None, None) => true,
            }
        });
        let Some(index) = index else {
            return Err(value);
        };
        let hook = self.waiting.remove(index).unwrap();
        let (value, signal) = hook.fire_send(value);
        let stream = signal.is_stream();
        wakes.push(hook);
        if let Some(value) = value {
            self.queue.push_back(value);
            if stream {
                self.try_wake_receiver_if_pending(wakes);
            }
        }
        Ok(())
    }

    fn select_value(&mut self, receiver: &Arm, wakes: &mut DeferredSendWakes<U>) -> Option<U> {
        if !self.queue.is_empty() {
            return if receiver.claim() {
                self.take_next(wakes)
            } else {
                None
            };
        }
        let (_, sending) = self.sending.as_mut()?;
        let index = sending.iter().position(|hook| {
            let signal = hook.signal();
            if let Some(sender) = signal.as_any().downcast_ref::<SelectSignal>() {
                receiver.pair(&sender.1)
            } else {
                receiver.claim_if(|| signal.accepts_send())
            }
        })?;
        let sender = sending.remove(index).unwrap();
        let (value, _) = sender.fire_recv();
        wakes.push_pending_sender(sender);
        self.refill(wakes);
        Some(value)
    }
}

trait Selection<'a, T> {
    fn init(&mut self) -> bool;
    fn poll(&mut self) -> bool;
    fn deinit(&mut self);
    fn finish(&mut self) -> T;
}

/// An error that may be emitted when attempting to wait for a value on a receiver.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SelectError {
    /// A timeout occurred when waiting on a `Selector`.
    Timeout,
}

impl fmt::Display for SelectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SelectError::Timeout => "timeout occurred".fmt(f),
        }
    }
}

impl std::error::Error for SelectError {}

/// A type used to wait upon multiple blocking operations at once.
///
/// A [`Selector`] implements [`select`](https://en.wikipedia.org/wiki/Select_(Unix))-like behaviour,
/// allowing a thread to wait upon the result of more than one operation at once.
/// Only the selected operation can commit. A send and a receive in this same
/// selector cannot rendezvous with each other on a zero-capacity channel.
///
/// # Examples
/// ```
/// let (tx0, rx0) = parrot_flume::unbounded();
/// let (tx1, rx1) = parrot_flume::unbounded();
///
/// std::thread::spawn(move || {
///     tx0.send(true).unwrap();
///     tx1.send(42).unwrap();
/// });
///
/// parrot_flume::Selector::new()
///     .recv(&rx0, |b| println!("Received {:?}", b))
///     .recv(&rx1, |n| println!("Received {:?}", n))
///     .wait();
/// ```
pub struct Selector<'a, T: 'a> {
    selections: Vec<Box<dyn Selection<'a, T> + 'a>>,
    choice: Choice,
    next_poll: usize,
    signalled: Arc<Spinlock<VecDeque<Token>>>,
    #[cfg(feature = "eventual-fairness")]
    rng: nanorand::WyRand,
    phantom: PhantomData<*const ()>,
}

impl<'a, T: 'a> Default for Selector<'a, T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a, T: 'a> fmt::Debug for Selector<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("Selector").finish()
    }
}

impl<'a, T> Selector<'a, T> {
    /// Create a new selector.
    pub fn new() -> Self {
        Self {
            selections: Vec::new(),
            choice: Arc::default(),
            next_poll: 0,
            signalled: Arc::default(),
            phantom: PhantomData,
            #[cfg(feature = "eventual-fairness")]
            rng: nanorand::WyRand::new(),
        }
    }

    /// Add a send operation to the selector that sends the provided value.
    ///
    /// Once added, the selector can be used to run the provided handler function on completion of this operation.
    pub fn send<U, F: FnMut(Result<(), SendError<U>>) -> T + 'a>(
        mut self,
        sender: &'a Sender<U>,
        msg: U,
        mapper: F,
    ) -> Self {
        struct SendSelection<'a, T, F, U> {
            sender: &'a Sender<U>,
            msg: Option<U>,
            arm: Arm,
            signalled: Arc<Spinlock<VecDeque<Token>>>,
            hook: Option<Arc<Hook<U, SelectSignal>>>,
            mapper: F,
            result: Option<Result<(), SendError<U>>>,
            phantom: PhantomData<T>,
        }

        impl<'a, T, F, U> Selection<'a, T> for SendSelection<'a, T, F, U>
        where
            F: FnMut(Result<(), SendError<U>>) -> T,
        {
            fn init(&mut self) -> bool {
                let shared = &self.sender.shared;
                let mut wakes = DeferredSendWakes::new();
                let mut chan = wait_lock(&shared.chan);
                let result = if shared.is_disconnected() {
                    if !self.arm.claim() {
                        return false;
                    }
                    Err(SendError(self.msg.take().unwrap()))
                } else {
                    let value = self.msg.take().unwrap();
                    if let Err(value) = chan.try_deliver_inner(value, &mut wakes, Some(&self.arm)) {
                        if self.arm.choice.lock().is_some() {
                            self.msg = Some(value);
                            return false;
                        }
                        let signal = SelectSignal(
                            thread::current(),
                            self.arm.clone(),
                            AtomicBool::new(false),
                            self.signalled.clone(),
                        );
                        let hook = Hook::slot(Some(value), signal);
                        chan.sending.as_mut().unwrap().1.push_back(hook.clone());
                        self.hook = Some(hook);
                        return false;
                    }
                    Ok(())
                };
                drop(chan);
                drop(wakes);
                self.result = Some(result);
                true
            }

            fn poll(&mut self) -> bool {
                let Some(hook) = self.hook.as_ref() else {
                    return false;
                };
                let chan = wait_lock(&self.sender.shared.chan);
                let res = if hook.is_empty() {
                    Ok(())
                } else if self.sender.shared.is_disconnected() && self.arm.claim() {
                    Err(SendError(hook.try_take().unwrap()))
                } else {
                    return false;
                };
                drop(chan);
                self.result = Some(res);
                true
            }

            fn finish(&mut self) -> T {
                (self.mapper)(self.result.take().expect("selected result"))
            }

            fn deinit(&mut self) {
                // Defer losing payload destruction until all arms are detached.
                if let Some(hook) = &self.hook {
                    wait_lock(&self.sender.shared.chan)
                        .sending
                        .as_mut()
                        .unwrap()
                        .1
                        .retain(|s| s.signal().as_ptr() != hook.signal().as_ptr());
                }
            }
        }

        let token = self.selections.len();
        self.selections.push(Box::new(SendSelection {
            sender,
            msg: Some(msg),
            arm: Arm {
                token,
                choice: self.choice.clone(),
            },
            signalled: self.signalled.clone(),
            hook: None,
            mapper,
            result: None,
            phantom: PhantomData,
        }));

        self
    }

    /// Add a receive operation to the selector.
    ///
    /// Once added, the selector can be used to run the provided handler function on completion of this operation.
    pub fn recv<U, F: FnMut(Result<U, RecvError>) -> T + 'a>(
        mut self,
        receiver: &'a Receiver<U>,
        mapper: F,
    ) -> Self {
        struct RecvSelection<'a, T, F, U> {
            receiver: &'a Receiver<U>,
            arm: Arm,
            signalled: Arc<Spinlock<VecDeque<Token>>>,
            hook: Option<Arc<Hook<U, SelectSignal>>>,
            mapper: F,
            result: Option<Result<U, RecvError>>,
            phantom: PhantomData<T>,
        }

        impl<'a, T, F, U> Selection<'a, T> for RecvSelection<'a, T, F, U>
        where
            F: FnMut(Result<U, RecvError>) -> T,
        {
            fn init(&mut self) -> bool {
                self.poll()
            }

            fn poll(&mut self) -> bool {
                let res = {
                    let shared = &self.receiver.shared;
                    let mut wakes = DeferredSendWakes::new();
                    let mut chan = wait_lock(&shared.chan);
                    let handoff = self.hook.as_ref().and_then(|h| h.lock()?.take());
                    if let Some(msg) = handoff.or_else(|| chan.select_value(&self.arm, &mut wakes))
                    {
                        Ok(msg)
                    } else if shared.is_disconnected() && self.arm.claim() {
                        Err(RecvError::Disconnected)
                    } else {
                        if self.arm.choice.lock().is_some() {
                            return false;
                        }
                        if let Some(hook) = &self.hook {
                            // A competing consumer may have taken the buffered
                            // value after notification. Rearm exactly once.
                            if hook.signal().2.swap(false, Ordering::SeqCst) {
                                chan.waiting.push_back(hook.clone());
                            }
                        } else {
                            let signal = SelectSignal(
                                thread::current(),
                                self.arm.clone(),
                                AtomicBool::new(false),
                                self.signalled.clone(),
                            );
                            let hook = if matches!(chan.sending, Some((0, _))) {
                                Hook::slot(None, signal)
                            } else {
                                Hook::trigger(signal)
                            };
                            chan.waiting.push_back(hook.clone());
                            self.hook = Some(hook);
                        }
                        return false;
                    }
                };

                self.result = Some(res);
                true
            }

            fn finish(&mut self) -> T {
                (self.mapper)(self.result.take().expect("selected result"))
            }

            fn deinit(&mut self) {
                if let Some(hook) = self.hook.take() {
                    // Remove hook
                    let hook: Arc<Hook<U, dyn Signal>> = hook;
                    wait_lock(&self.receiver.shared.chan)
                        .waiting
                        .retain(|s| s.signal().as_ptr() != hook.signal().as_ptr());
                    // If we were woken, but never polled, wake up another
                    if self.result.is_none()
                        && hook
                            .signal()
                            .as_any()
                            .downcast_ref::<SelectSignal>()
                            .unwrap()
                            .2
                            .load(Ordering::SeqCst)
                    {
                        let mut wakes = DeferredSendWakes::new();
                        wait_lock(&self.receiver.shared.chan)
                            .try_wake_receiver_if_pending(&mut wakes);
                    }
                }
            }
        }

        let token = self.selections.len();
        self.selections.push(Box::new(RecvSelection {
            receiver,
            arm: Arm {
                token,
                choice: self.choice.clone(),
            },
            signalled: self.signalled.clone(),
            hook: None,
            mapper,
            result: None,
            phantom: PhantomData,
        }));

        self
    }

    fn wait_inner(mut self, deadline: Option<Instant>) -> Option<T> {
        #[cfg(feature = "eventual-fairness")]
        {
            self.next_poll = self.rng.generate_range(0..self.selections.len());
        }

        let ready = 'outer: {
            // Init signals
            for _ in 0..self.selections.len() {
                if self.selections[self.next_poll].init() {
                    break 'outer true;
                }
                self.next_poll = (self.next_poll + 1) % self.selections.len();
            }

            // Speculatively poll
            if self.poll() {
                break 'outer true;
            }

            loop {
                if deadline.map(|d| Instant::now() >= d).unwrap_or(false) {
                    break 'outer self.poll();
                }

                // Thread unpark permits coalesce. Consume all queued tokens
                // before parking, and release the token lock before polling.
                let token = self.signalled.lock().pop_front();
                if let Some(token) = token {
                    if self.selections[token].poll() {
                        break 'outer true;
                    }
                    continue;
                }

                if let Some(deadline) = deadline {
                    thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
                } else {
                    thread::park();
                }
            }
        };

        let token = *self.choice.lock().get_or_insert(CANCELLED);
        if token == CANCELLED {
            return None;
        }
        if !ready {
            // The peer committed between the final poll and timeout.
            assert!(self.selections[token].poll(), "committed handoff");
        }
        // A mapper can wait for another receiver. Unlink losing registrations
        // and transfer pending notifications before invoking any mapper.
        let mut selections = self.detach();
        Some(selections[token].finish())
    }

    fn detach(&mut self) -> Vec<Box<dyn Selection<'a, T> + 'a>> {
        let mut selections = std::mem::take(&mut self.selections);
        for selection in &mut selections {
            // A transferred notification can run a panicking sibling waker.
            crate::deferred::notify_safely(|| selection.deinit());
        }
        selections
    }

    fn poll(&mut self) -> bool {
        for _ in 0..self.selections.len() {
            if self.selections[self.next_poll].poll() {
                return true;
            }
            self.next_poll = (self.next_poll + 1) % self.selections.len();
        }
        false
    }

    /// Wait until one of the events associated with this [`Selector`] has completed. If the `eventual-fairness`
    /// feature flag is enabled, this method is fair and will handle a random event of those that are ready.
    pub fn wait(self) -> T {
        self.wait_inner(None).unwrap()
    }

    /// Wait until one of the events associated with this [`Selector`] has completed or the timeout has expired. If the
    /// `eventual-fairness` feature flag is enabled, this method is fair and will handle a random event of those that
    /// are ready.
    /// If the timeout exceeds the platform clock range, wait for an event.
    pub fn wait_timeout(self, dur: Duration) -> Result<T, SelectError> {
        self.wait_inner(Instant::now().checked_add(dur))
            .ok_or(SelectError::Timeout)
    }

    /// Wait until one of the events associated with this [`Selector`] has completed or the deadline has been reached.
    /// If the `eventual-fairness` feature flag is enabled, this method is fair and will handle a random event of those
    /// that are ready.
    pub fn wait_deadline(self, deadline: Instant) -> Result<T, SelectError> {
        self.wait_inner(Some(deadline)).ok_or(SelectError::Timeout)
    }
}

impl<'a, T> Drop for Selector<'a, T> {
    fn drop(&mut self) {
        self.choice.lock().get_or_insert(CANCELLED);
        drop(self.detach());
    }
}
