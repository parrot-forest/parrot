// SPDX-License-Identifier: AGPL-3.0-only
//! A dequeue lets one blocked producer retry. Admission and the actual send
//! still happen together under the mailbox gate, including after a wake.
use super::TypedChannelState;
use crate::owned_input::Input;
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    task::{Context, Poll, Waker},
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
    // A wake can synchronously cancel the chosen sender. Drain its handoff
    // iteratively so that a chain of such cancellations cannot grow the stack.
    pending: usize,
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
        queue.pending += 1;
        if queue.pending > 1 {
            return;
        }
        while let Some((_, waker)) = queue.waiting.pop_first() {
            drop(queue);
            let mut woke = false;
            TypedChannelState::notify(|| {
                waker.wake();
                woke = true;
            });
            queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            // A broken callback cannot strand the other producers.
            if woke {
                queue.pending -= 1;
                if queue.pending == 0 {
                    return;
                }
            }
        }
        queue.pending = 0;
    }

    pub(super) fn notify_all(&self) {
        let waiting = {
            let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
            self.advance();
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
        self.queue.lock().unwrap().waiting.is_empty()
    }
}

impl Future for Wait<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if let Some(id) = this.ticket {
            let queue = this
                .capacity
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(registered) = queue.waiting.get(&id) else {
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
            let removed = self
                .capacity
                .queue
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .waiting
                .remove(&id);
            if removed.is_none() {
                // Selected but cancelled before polling. Pass the opportunity
                // on even if the receiver never dequeues another message.
                self.capacity.notify_one();
            }
        }
    }
}
