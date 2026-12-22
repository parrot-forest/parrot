//! Application-facing facade for the Parrot runtime.
//!
//! This module intentionally exposes only the small set of names needed to
//! define, start, call and close actors. The legacy root and engine modules are
//! unchanged and remain available for existing consumers.

pub use crate::prelude::{close_facade, close_thread, empty_facade, start_managed, start_thread};
pub use crate::typed_context::TypedContextExt;
pub use parrot_api::stable::*;

pub use crate::ParrotActorSystem;
pub use crate::thread::{ThreadActorSystem, ThreadActorSystemConfig};

#[cfg(feature = "actor-macros")]
pub use crate::actor;
pub use parrot_api_derive::{Message, ParrotActor, ParrotTypedActor};

/// Names commonly imported by a new Rust application.
pub mod prelude {
    pub use super::{
        ActorError, ActorPath, ActorRef, ActorRefExt, ActorResult, BoxedFuture, ExecutionOutcome,
        FailureKind, Message, MessageEnvelope, MessageOptions, MessagePriority, ParrotActor,
        ParrotActorSystem, ParrotMsgVariant, ParrotTypedActor, ParrotTypedDispatch, ReplaySafety,
        RequestDeadline, RequestFailure, RequestStage, RetirementStatus, RetryPlan, StartupReceipt,
        StartupState, StartupTimeout, TerminationProtocol, ThreadActorSystem,
        ThreadActorSystemConfig, TypedActorLifecycle, TypedActorRef, TypedAskRef, TypedContext,
        TypedContextExt, TypedLifecycle, TypedReceive, WaitPolicy, WireReplyError, close_facade,
        close_thread, empty_facade, first_start, start_managed, start_thread,
    };
}
