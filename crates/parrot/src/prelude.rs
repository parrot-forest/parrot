//! Opt-in application imports. Functions delegate to the original owners so
//! callers can mix existing entry points and these names without method shadowing.
use std::sync::Arc;

pub use parrot_api_derive::ManagedTypedActor;

pub use crate::ParrotActorSystem;
#[cfg(feature = "actor-macros")]
pub use crate::actor;
pub use crate::thread::{ThreadActorSystem, ThreadActorSystemConfig};
pub use crate::typed_context::TypedContextExt;
pub use parrot_api::{
    ActorSystemConfig, Message, MessageDerive, ParrotTypedActor, SystemError, TypedReceive,
    address::{
        ExecutionOutcome, FailureKind, RequestFailure, RequestStage, RetirementStatus, WaitPolicy,
    },
    stable::RequestDeadline,
    typed::TypedLifecycle,
    typed_channel::{StartupReceipt, StartupState, StartupTimeout, first_start},
    typed_context::TypedContext,
    types::{ActorResult, BoxedFuture},
};

/// Start one native Thread system. Its creator must join shutdown.
pub fn start_thread(
    config: ThreadActorSystemConfig,
) -> Result<Arc<ThreadActorSystem>, crate::thread::SystemError> {
    ThreadActorSystem::try_shared(config)
}

/// Join an existing or new Thread shutdown, retaining the original failure.
pub async fn close_thread(system: &ThreadActorSystem) -> Result<(), crate::thread::SystemError> {
    system.shutdown_internal().await
}

/// Start a managed facade with its own default Thread engine.
pub fn start_managed(
    config: ActorSystemConfig,
) -> BoxedFuture<'static, Result<ParrotActorSystem, SystemError>> {
    ParrotActorSystem::start(config)
}

/// Start with an empty registry. Register engines explicitly before use.
pub fn empty_facade(
    config: ActorSystemConfig,
) -> BoxedFuture<'static, Result<ParrotActorSystem, SystemError>> {
    ParrotActorSystem::new(config)
}

/// Join the facade's shared shutdown receipt. A timeout does not imply cleanup.
pub fn close_facade(system: &ParrotActorSystem) -> BoxedFuture<'_, Result<(), SystemError>> {
    system.shutdown_runtime()
}
