use crate::{errors::ActorError, owned_input::Input, types::ActorResult};
use std::{future::Future, time::Duration};
use tokio::time::Instant;

/// Waiting policy for one request. Use the same absolute deadline for every
/// hop and retry. A timeout stops observation and cannot undo admitted work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WaitPolicy {
    /// Message declaration, then the reference's configured default.
    #[default]
    Inherit,
    /// Total time from request construction, including unpolled time.
    Within(Duration),
    /// Exclusive deadline in the caller's Tokio clock domain.
    Until(Instant),
    /// Opt out of caller deadlines, including a message declaration.
    Unbounded,
}

impl WaitPolicy {
    pub(crate) fn resolve(
        self,
        start: Instant,
        declared: Option<Duration>,
        default: Duration,
    ) -> ActorResult<Budget> {
        let duration = match self {
            Self::Unbounded => return Ok(Budget(None)),
            Self::Until(at) => return Ok(Budget(Some(at))),
            Self::Within(value) => value,
            Self::Inherit => declared.unwrap_or(default),
        };
        let at = start.checked_add(duration).ok_or_else(|| {
            ActorError::MessageHandlingError("request deadline exceeds clock range".into())
        })?;
        Ok(Budget(Some(at)))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Budget(Option<Instant>);

impl Budget {
    pub(crate) fn remaining(self) -> ActorResult<Option<Duration>> {
        self.0
            .map(|at| {
                at.checked_duration_since(Instant::now())
                    .filter(|time| !time.is_zero())
                    .ok_or(ActorError::Timeout)
            })
            .transpose()
    }

    pub(crate) async fn wait<T>(
        self,
        request: impl Future<Output = ActorResult<T>>,
    ) -> ActorResult<T> {
        let Some(at) = self.0 else {
            return request.await;
        };
        self.remaining()?;
        let reply = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(at) => return Err(ActorError::Timeout),
            value = request => value,
        };
        // A synchronous delegate or decoder can finish after the timer expired.
        let mut reply = Input::new(reply);
        self.remaining()?;
        reply.take()
    }
}
