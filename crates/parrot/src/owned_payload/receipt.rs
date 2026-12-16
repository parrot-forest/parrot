// SPDX-License-Identifier: AGPL-3.0-only
//! Retirement receipts use Tokio's version and cancellation semantics. Isolate
//! each wake before it enters the shared watch fanout, including sender drop.
use super::notification;
use tokio::sync::watch;

pub(crate) struct Sender<T>(watch::Sender<T>);
pub(crate) struct Receiver<T>(watch::Receiver<T>);

pub(crate) fn channel<T>(value: T) -> (Sender<T>, Receiver<T>) {
    let (sender, receiver) = watch::channel(value);
    (Sender(sender), Receiver(receiver))
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> std::ops::Deref for Sender<T> {
    type Target = watch::Sender<T>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> Sender<T> {
    pub(crate) fn subscribe(&self) -> Receiver<T> {
        Receiver(self.0.subscribe())
    }
}

impl<T> Receiver<T> {
    pub(crate) fn borrow(&self) -> watch::Ref<'_, T> {
        self.0.borrow()
    }

    pub(crate) fn borrow_and_update(&mut self) -> watch::Ref<'_, T> {
        self.0.borrow_and_update()
    }

    pub(crate) async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        notification::observe_receipt(self.0.changed()).await
    }

    #[cfg(test)]
    pub(crate) async fn wait_for(
        &mut self,
        condition: impl FnMut(&T) -> bool,
    ) -> Result<watch::Ref<'_, T>, watch::error::RecvError> {
        notification::observe_receipt(self.0.wait_for(condition)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
    };

    struct Probe(AtomicUsize, bool);
    impl Wake for Probe {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
            assert!(!self.1, "hostile receipt observer");
        }
    }

    fn fanout(close: bool) {
        let (sender, _) = channel(0usize);
        let mut observers = Vec::new();
        for index in 0..100 {
            let mut receiver = sender.subscribe();
            let probe = Arc::new(Probe(AtomicUsize::new(0), index % 7 == 0));
            let waker = Waker::from(probe.clone());
            let mut future = Box::pin(async move {
                receiver.changed().await?;
                Ok::<_, watch::error::RecvError>(*receiver.borrow_and_update())
            });
            assert!(
                future
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            // Dropping a pending wait must unlink it from this generation.
            observers.push((probe, waker, (index % 5 != 0).then_some(future)));
        }
        if close {
            drop(sender);
        } else {
            sender.send_replace(42);
        }
        for (probe, waker, future) in observers {
            let Some(mut future) = future else {
                assert_eq!(probe.0.load(Ordering::SeqCst), 0);
                continue;
            };
            assert_eq!(probe.0.load(Ordering::SeqCst), 1);
            let ready = future.as_mut().poll(&mut Context::from_waker(&waker));
            if close {
                assert!(matches!(ready, Poll::Ready(Err(_))));
            } else {
                assert!(matches!(ready, Poll::Ready(Ok(42))));
            }
        }
    }

    #[test]
    fn publication_wakes_all_live_observers_despite_multiple_panics() {
        fanout(false);
    }

    #[test]
    fn last_sender_drop_wakes_all_live_observers_despite_multiple_panics() {
        fanout(true);
    }
}
