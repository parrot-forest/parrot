use super::{
    IsolatedNotify, ParrotMsgVariant, ParrotTypedDispatch, TypedActorRef, TypedChannelState,
};
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;

/// State of the initial physical generation. Recovery never overwrites this result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StartupState {
    Accepted,
    Ready,
    Failed,
    Stopped,
    Replaced,
}

/// Only the observer expired. Other observers and the actor are unaffected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StartupTimeout;

#[derive(Default)]
pub(super) struct First {
    terminal: OnceLock<StartupState>,
    changed: IsolatedNotify,
}

/// A receipt retains no actor, engine, or mailbox. Path reuse creates a new identity.
#[derive(Clone)]
pub struct StartupReceipt {
    path: String,
    first: Arc<First>,
}

/// Obtain the initial generation's receipt from any protocol view of a managed actor.
/// Raw channels without a lifecycle do not support readiness.
pub fn first_start<A: ParrotTypedDispatch, M: ParrotMsgVariant<A>>(
    address: &TypedActorRef<A, M>,
) -> Option<StartupReceipt> {
    Some(StartupReceipt {
        path: address.path.clone(),
        first: address.lifecycle.as_ref()?.channel().first.clone(),
    })
}

impl StartupReceipt {
    pub fn path(&self) -> &str {
        &self.path
    }
    pub fn same_creation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.first, &other.first)
    }
    pub fn state(&self) -> StartupState {
        self.first
            .terminal
            .get()
            .copied()
            .unwrap_or(StartupState::Accepted)
    }
    /// Already committed outcomes can be read even with a zero remaining budget.
    pub async fn wait_until(&self, deadline: Instant) -> Result<StartupState, StartupTimeout> {
        let notified = self.first.changed.notified();
        if let Some(outcome) = self.first.terminal.get() {
            return Ok(*outcome);
        }
        tokio::time::timeout_at(deadline, notified)
            .await
            .map_err(|_| StartupTimeout)?;
        self.first.terminal.get().copied().ok_or(StartupTimeout)
    }
}

impl TypedChannelState {
    /// Engine hook. Commit while ordered with channel shutdown, wake outside locks.
    #[doc(hidden)]
    pub fn publish_startup(&self, outcome: StartupState) {
        if outcome == StartupState::Accepted || self.first.terminal.get().is_some() {
            return;
        }
        let published = {
            let _guard = self.admission.lock().unwrap_or_else(|e| e.into_inner());
            let outcome = if self.is_sealed() {
                StartupState::Stopped
            } else {
                outcome
            };
            self.first.terminal.set(outcome).is_ok()
        };
        if published {
            self.first.changed.notify_waiters();
        }
    }
}
