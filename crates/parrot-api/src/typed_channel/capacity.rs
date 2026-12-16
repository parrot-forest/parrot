// SPDX-License-Identifier: AGPL-3.0-only
//! A dequeue lets one blocked producer retry. Admission and the actual send
//! still happen together under the mailbox gate, including after a wake.
use super::TypedChannelState;
use crate::owned_input::Input;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    task::{Context, Poll, Waker},
    thread::{self, ThreadId},
};

#[derive(Default)]
pub(super) struct Capacity {
    generation: AtomicU64,
    queue: Mutex<Queue>,
}

#[derive(Default)]
struct Queue {
    next: u64,
    waiting: BTreeMap<u64, Waker>,
    // Poll, cancellation and a failed callback can race for the same
    // handoff. Only the first to remove the ticket may act on it.
    selected: BTreeSet<u64>,
    // Only reentrant calls on the same stack need an iterative drain. An
    // unrelated thread must never depend on a paused callback returning.
    pending: HashMap<ThreadId, usize>,
}

pub(super) struct Wait<'a> {
    capacity: &'a Capacity,
    generation: u64,
    ticket: Option<u64>,
}

impl Capacity {
    pub(super) fn notified(&self) -> Wait<'_> {
        Wait {
            capacity: self,
            generation: self.generation.load(Ordering::Acquire),
            ticket: None,
        }
    }

    pub(super) fn notify_one(&self) {
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        // A sender between Full and its first poll must retry even when
        // there were no registered waiters at the time of this dequeue.
        self.advance();
        if queue.waiting.is_empty() {
            return;
        }
        let thread = thread::current().id();
        let pending = queue.pending.entry(thread).or_default();
        *pending += 1;
        if *pending > 1 {
            return;
        }
        while let Some((id, waker)) = queue.waiting.pop_first() {
            queue.selected.insert(id);
            drop(queue);
            let mut woke = false;
            TypedChannelState::notify(|| {
                waker.wake();
                woke = true;
            });
            queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            // Retry a failed callback only if the sender has not already
            // consumed or forwarded this particular opportunity.
            if woke || !queue.selected.remove(&id) {
                let pending = queue
                    .pending
                    .get_mut(&thread)
                    .expect("active capacity drain");
                *pending -= 1;
                if *pending == 0 {
                    break;
                }
            }
        }
        queue.pending.remove(&thread);
    }

    pub(super) fn notify_all(&self) {
        let waiting = {
            let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            self.advance();
            queue.selected.clear();
            std::mem::take(&mut queue.waiting)
        };
        for waker in waiting.into_values() {
            TypedChannelState::notify(|| waker.wake());
        }
    }

    // Writers hold the queue lock.
    fn advance(&self) {
        let next = self.generation.load(Ordering::Relaxed).wrapping_add(1);
        self.generation.store(next, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        let queue = self.queue.lock().unwrap();
        queue.waiting.is_empty() && queue.selected.is_empty() && queue.pending.is_empty()
    }
}

impl Future for Wait<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if let Some(id) = this.ticket {
            let mut queue = this
                .capacity
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(registered) = queue.waiting.get(&id) else {
                queue.selected.remove(&id);
                this.ticket = None;
                return Poll::Ready(());
            };
            if registered.will_wake(cx.waker()) {
                return Poll::Pending;
            }
        } else if this.capacity.generation.load(Ordering::Acquire) != this.generation {
            return Poll::Ready(());
        }

        // Both cloning and retiring an executor waker may reenter the mailbox.
        let mut next = Input::new(cx.waker().clone());
        let mut queue = this
            .capacity
            .queue
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let previous = if let Some(id) = this.ticket {
            let Some(slot) = queue.waiting.get_mut(&id) else {
                queue.selected.remove(&id);
                this.ticket = None;
                return Poll::Ready(());
            };
            Some(std::mem::replace(slot, next.take()))
        } else {
            if this.capacity.generation.load(Ordering::Relaxed) != this.generation {
                return Poll::Ready(());
            }
            let id = queue.next;
            // Detached tickets can remain live until their futures are dropped.
            queue.next = id
                .checked_add(1)
                .expect("mailbox capacity ticket exhausted");
            this.ticket = Some(id);
            queue.waiting.insert(id, next.take())
        };
        drop(queue);
        drop(previous);
        Poll::Pending
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.ticket {
            let mut queue = self
                .capacity
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let forward = queue.selected.remove(&id);
            let removed = queue.waiting.remove(&id);
            drop(queue);
            drop(removed);
            if forward {
                // Selected but cancelled before polling. Pass the opportunity
                // on even if the receiver never dequeues another message.
                self.capacity.notify_one();
            }
        }
    }
}
