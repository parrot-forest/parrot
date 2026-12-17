// SPDX-License-Identifier: AGPL-3.0-only
use super::{ActorResult, Arc, BoxedFuture, Counter, Duration, Read};
use parrot_api::typed_channel::{TypedActorLifecycle, TypedActorRef, TypedChannelState};

#[derive(Default)]
struct ForeignOwner(TypedChannelState);

impl TypedActorLifecycle for ForeignOwner {
    fn channel(&self) -> &TypedChannelState {
        &self.0
    }

    fn stop(&self) -> BoxedFuture<'_, ActorResult<()>> {
        Box::pin(async {
            self.0.seal();
            Ok(())
        })
    }
}

pub(super) async fn stop(actor: TypedActorRef<Counter, Read>) {
    let other = Arc::new(ForeignOwner::default());
    let view = actor
        .clone()
        .with_lifecycle(other.clone(), Duration::from_secs(2));
    assert_eq!(view.ask(Read).await.unwrap(), 42);
    view.into_dyn().stop().await.unwrap();
    assert!(!other.0.is_sealed(), "stop reached a foreign owner");
    assert!(!actor.is_alive());
    assert!(actor.ask(Read).await.is_err());
}
