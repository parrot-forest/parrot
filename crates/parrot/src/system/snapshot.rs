//! Borrowed callbacks and independently protected registry snapshot owners.
use super::ActorSystemImpl;
use crate::owned_payload::{OwnedPayload, PublicationInput};
use parrot_api::{
    address::ActorPath,
    errors::ActorError,
    types::{ActorResult, BoxedActorRef, BoxedFuture},
};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    task::Poll,
};

pub(super) async fn protected_callback<R, S>(
    future: BoxedFuture<'_, R>,
    protect: impl FnOnce(R) -> S,
) -> (S, ActorResult<()>) {
    let mut future = PublicationInput::new(future);
    let outcome = std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| future.value_mut().as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Err(payload) => Poll::Ready(Err(payload)),
        }
    })
    .await;
    let mut outcome = PublicationInput::new(outcome);
    match outcome.take() {
        Err(payload) => {
            let mut payload = PublicationInput::new(payload);
            let _ = future.retire();
            std::panic::resume_unwind(payload.take())
        }
        Ok(value) => {
            let value = protect(value);
            (value, future.retire())
        }
    }
}

pub(super) async fn callback<R: Send + 'static>(future: BoxedFuture<'_, R>) -> R {
    let (mut value, cleanup) = protected_callback(future, PublicationInput::new).await;
    match cleanup {
        Ok(()) => value.take(),
        Err(error) => {
            let _ = value.retire();
            panic!("lookup future retirement failed: {error}");
        }
    }
}

pub(super) async fn result_callback<R>(future: BoxedFuture<'_, ActorResult<R>>) -> ActorResult<R> {
    let (mut result, cleanup) = protected_callback(future, PublicationInput::new).await;
    match cleanup {
        Err(error) if result.value().is_ok() => {
            let _ = result.retire();
            Err(error)
        }
        _ => result.take(),
    }
}

pub(super) async fn lookup(
    facade: &super::ParrotActorSystem,
    name: &str,
    owner: OwnedPayload<ActorSystemImpl>,
    path: &ActorPath,
) -> Option<BoxedActorRef> {
    let result = owner.value().get_actor(path).await;
    finish_lookup(facade, name, owner, result).await
}

pub(super) async fn finish_lookup(
    facade: &super::ParrotActorSystem,
    name: &str,
    owner: OwnedPayload<ActorSystemImpl>,
    result: Option<BoxedActorRef>,
) -> Option<BoxedActorRef> {
    // The callback has finished. A matching registration pins the identical
    // Arc through the decrement, so this snapshot cannot run engine teardown.
    // A strong-count sample alone would race concurrent unregistration.
    if let ActorSystemImpl::Thread(selected) = owner.value()
        && let Ok(registered) = facade.systems.try_read()
        && let Some(ActorSystemImpl::Thread(current)) = registered.get(name)
        && std::sync::Arc::ptr_eq(selected, current)
    {
        drop(owner.take());
        drop(registered);
        return result;
    }
    super::runtime::finish_selected(owner, Ok::<_, ActorError>(result))
        .await
        .unwrap_or_else(|error| panic!("lookup owner retirement failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::system::{ActorSystemConfig, ParrotActorSystem, ThreadActorSystem};

    #[tokio::test]
    async fn replaced_thread_lookup_retains_disposal_until_its_own_receipt() {
        let facade = ParrotActorSystem::new(ActorSystemConfig::default())
            .await
            .unwrap();
        let old = ThreadActorSystem::shared(Default::default());
        let old_weak = std::sync::Arc::downgrade(&old);
        facade
            .register_thread_system("same".into(), old, true)
            .await
            .unwrap();
        let owner = facade.own(facade.get_system_impl("same").unwrap());
        drop(facade.unregister_system("same").unwrap().unwrap());
        let new = ThreadActorSystem::shared(Default::default());
        facade
            .register_thread_system("same".into(), new.clone(), true)
            .await
            .unwrap();
        let held = facade
            .cleanup_slots
            .try_acquire_many(facade.cleanup_slots.available_permits().try_into().unwrap())
            .unwrap();
        let mut release = Box::pin(finish_lookup(&facade, "same", owner, None));
        assert!(futures::poll!(&mut release).is_pending());
        tokio::task::yield_now().await;
        assert!(old_weak.upgrade().is_some());
        drop(held);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), release)
                .await
                .unwrap()
                .is_none()
        );
        assert!(old_weak.upgrade().is_none());
        assert!(std::sync::Arc::ptr_eq(
            &new,
            &facade.get_thread_system("same").unwrap()
        ));
        facade.internal_shutdown().await.unwrap();
    }
}
