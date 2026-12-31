//! Curated, compatibility-oriented public API.
//!
//! The historical root exports remain available for source compatibility. New
//! applications can import this module to make the supported integration
//! surface explicit and avoid depending on engine implementation modules.

use std::time::{Duration, Instant};

pub use crate::address::{
    ActorPath, ActorRef, ActorRefExt, ExecutionOutcome, FailureKind, ReplaySafety, RequestFailure,
    RequestStage, RetirementStatus, RetryPlan, WaitPolicy,
};
pub use crate::errors::{ActorError, WireReplyError};
pub use crate::message::{Message, MessageEnvelope, MessageOptions, MessagePriority};
pub use crate::typed::{
    ParrotMsgVariant, ParrotTypedDispatch, TerminationProtocol, TypedAskRef, TypedLifecycle,
    TypedReceive,
};
pub use crate::typed_channel::{
    first_start, StartupReceipt, StartupState, StartupTimeout, TypedActorLifecycle, TypedActorRef,
};
pub use crate::typed_context::TypedContext;
pub use crate::types::{ActorResult, BoxedFuture};

/// A deadline that is independent of Tokio's public types.
///
/// Use [`RequestDeadline::after`] for a relative budget or [`RequestDeadline::at`]
/// when a caller already has a monotonic deadline. Convert it to the existing
/// request API with [`RequestDeadline::wait_policy`]. The conversion preserves
/// one absolute deadline across admission, processing and reply decoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestDeadline(Option<Instant>);

impl RequestDeadline {
    /// Create a deadline relative to the instant at which this method runs.
    /// An unrepresentable duration expires immediately. Only `unbounded`
    /// opts out of the caller deadline.
    pub fn after(duration: Duration) -> Self {
        let now = Instant::now();
        Self::at(now.checked_add(duration).unwrap_or(now))
    }

    /// Create an absolute monotonic deadline.
    pub fn at(deadline: Instant) -> Self {
        Self(Some(deadline))
    }

    /// Explicitly opt out of request deadlines.
    pub const fn unbounded() -> Self {
        Self(None)
    }

    pub fn is_unbounded(self) -> bool {
        self.0.is_none()
    }

    /// Return the remaining budget, if any. An expired deadline returns zero.
    pub fn remaining(self) -> Option<Duration> {
        self.0
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    /// Adapt this stable deadline to the legacy request policy.
    pub fn wait_policy(self) -> WaitPolicy {
        match self.0 {
            Some(deadline) => WaitPolicy::Until(tokio::time::Instant::from_std(deadline)),
            None => WaitPolicy::Unbounded,
        }
    }
}

impl From<RequestDeadline> for WaitPolicy {
    fn from(deadline: RequestDeadline) -> Self {
        deadline.wait_policy()
    }
}

/// The stable names intended for `use parrot_api::stable::prelude::*`.
pub mod prelude {
    pub use super::{
        first_start, ActorError, ActorPath, ActorRef, ActorRefExt, ActorResult, BoxedFuture,
        ExecutionOutcome, FailureKind, Message, MessageEnvelope, MessageOptions, MessagePriority,
        ParrotMsgVariant, ParrotTypedDispatch, ReplaySafety, RequestDeadline, RequestFailure,
        RequestStage, RetirementStatus, RetryPlan, StartupReceipt, StartupState, StartupTimeout,
        TerminationProtocol, TypedActorLifecycle, TypedActorRef, TypedAskRef, TypedContext,
        TypedLifecycle, TypedReceive, WaitPolicy, WireReplyError,
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_deadline_preserves_absolute_budget() {
        let deadline = RequestDeadline::after(Duration::from_secs(1));
        assert!(!deadline.is_unbounded());
        assert!(deadline.remaining().is_some());
        assert!(matches!(deadline.wait_policy(), WaitPolicy::Until(_)));
    }

    #[test]
    fn overflow_cannot_disable_a_deadline() {
        let deadline = RequestDeadline::after(Duration::MAX);
        assert_eq!(deadline.remaining(), Some(Duration::ZERO));
        assert!(matches!(deadline.wait_policy(), WaitPolicy::Until(_)));
    }

    #[test]
    fn stable_unbounded_deadline_is_explicit() {
        let deadline = RequestDeadline::unbounded();
        assert!(deadline.is_unbounded());
        assert_eq!(deadline.wait_policy(), WaitPolicy::Unbounded);
    }
}
