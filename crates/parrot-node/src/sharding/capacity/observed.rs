// SPDX-License-Identifier: AGPL-3.0-only
//! Publication can precede init on the thread engine. Only init knows when
//! the child is ready. Preserve every other hook of the application actor.
use super::super::{
    Actor, ActorContext, ActorError, ActorResult, ActorState, Any, Arc, BoxedActorRef, BoxedFuture,
    BoxedMessage, RuntimeActor,
};
use super::{Lifecycle, Phase};

pub(super) struct Observed(pub(super) RuntimeActor, pub(super) Arc<Lifecycle>);

impl Drop for Observed {
    fn drop(&mut self) {
        self.1.set(Some(Phase::Unresolved));
    }
}
impl Actor for Observed {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;

    fn init<'a>(&'a mut self, ctx: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move {
            let result = self.0.init(ctx).await;
            self.1.set(Some(if result.is_ok() {
                Phase::Active
            } else {
                Phase::Unresolved
            }));
            result
        })
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.0.receive_message(msg, ctx)
    }
    fn can_batch_message(&self, msg: &BoxedMessage) -> bool {
        self.0.can_batch_message(msg)
    }
    fn receive_batch<'a>(
        &'a mut self,
        msg: Vec<BoxedMessage>,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, Vec<ActorResult<BoxedMessage>>> {
        self.0.receive_batch(msg, ctx)
    }
    fn use_async_handler(&self) -> bool {
        self.0.use_async_handler()
    }
    fn handle_stream<'a>(
        &'a mut self,
        msg: BoxedMessage,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.0.handle_stream(msg, ctx)
    }
    fn stream_started<'a>(
        &'a mut self,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<()>> {
        self.0.stream_started(ctx)
    }
    fn stream_finished<'a>(
        &'a mut self,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<()>> {
        self.0.stream_finished(ctx)
    }
    fn stream_error<'a>(
        &'a mut self,
        err: ActorError,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<()>> {
        self.0.stream_error(err, ctx)
    }
    fn before_stop<'a>(
        &'a mut self,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<()>> {
        self.0.before_stop(ctx)
    }
    fn handle_child_terminated<'a>(
        &'a mut self,
        child: BoxedActorRef,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<()>> {
        self.0.handle_child_terminated(child, ctx)
    }
    fn state(&self) -> ActorState {
        self.0.state()
    }
}
