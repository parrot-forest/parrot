use super::{
    ActorRef, ActorRefExt, ExecutionOutcome, FailureKind, RequestFailure, RequestStage, WaitPolicy,
};
use crate::{
    errors::ActorError,
    message::{BackoffStrategy, Message, RetryPolicy},
    owned_input::{call, Input},
    types::BoxedFuture,
};
use std::{num::NonZeroU32, time::Duration};
use tokio::time::Instant;

/// Explicit assertion about replay safety. A stable key is necessary but
/// the application must also atomically deduplicate the write at its receiver.
#[derive(Default)]
pub enum ReplaySafety<M> {
    #[default]
    Never,
    ReadOnly,
    Deduplicated(fn(&M) -> &str),
}

pub struct RetryPlan<M> {
    /// Includes the original request.
    pub total_attempts: NonZeroU32,
    pub deadline: Instant,
    pub per_attempt: Duration,
    pub retry_interval: Duration,
    pub backoff: BackoffStrategy,
    pub safety: ReplaySafety<M>,
}

fn invalid(reason: &str) -> ActorError {
    ActorError::MessageHandlingError(reason.into())
}

fn prepare(source: ActorError) -> RequestFailure {
    RequestFailure::from_source(RequestStage::Prepare, source)
}

pub(super) fn execute<'a, R, M>(
    actor: &'a R,
    message: M,
    plan: RetryPlan<M>,
) -> BoxedFuture<'a, Result<M::Result, RequestFailure>>
where
    R: ActorRef + ?Sized,
    M: Message + Clone + Sync,
{
    let message = Input::new(message);
    Box::pin(crate::trace::capture(async move {
        let limit = plan.total_attempts.get();
        let backoff = RetryPolicy {
            max_attempts: limit - 1,
            retry_interval: plan.retry_interval,
            backoff_strategy: plan.backoff,
        };
        let delay = backoff.delay((limit - 1).max(1)).map_err(prepare)?;
        if plan.per_attempt.is_zero() || Instant::now().checked_add(delay).is_none() {
            return Err(prepare(invalid("invalid attempt timeout or backoff")));
        }
        let expected = match plan.safety {
            ReplaySafety::Deduplicated(key) => {
                let id = call(|| key(message.value()).to_owned()).map_err(prepare)?;
                if id.is_empty() {
                    return Err(prepare(invalid("missing idempotency key")));
                }
                Some((key, id))
            }
            _ => None,
        };
        let mut prior: Option<RequestFailure> = None;
        for attempt in 1..=limit {
            let now = Instant::now();
            if now >= plan.deadline {
                return Err(prior.unwrap_or_else(|| prepare(ActorError::Timeout)));
            }
            let until = now
                .checked_add(plan.per_attempt)
                .unwrap_or(plan.deadline)
                .min(plan.deadline);
            let payload = call(|| message.value().clone())
                .map_err(|e| prior.take().unwrap_or_else(|| prepare(e)))?;
            let mut payload = Input::new(payload);
            if let Some((key, id)) = &expected {
                let same = call(|| key(payload.value()) == id)
                    .map_err(|e| prior.take().unwrap_or_else(|| prepare(e)))?;
                if !same {
                    return Err(
                        prior.unwrap_or_else(|| prepare(invalid("idempotency key changed")))
                    );
                }
            }
            let failure = match actor
                .ask_diagnosed(payload.take(), WaitPolicy::Until(until))
                .await
            {
                Ok(reply) => {
                    return message
                        .finish(Ok(reply))
                        .map_err(|e| RequestFailure::from_source(RequestStage::Decode, e));
                }
                Err(failure) => failure,
            };
            // A later preflight rejection cannot prove the first attempt never ran.
            if failure.outcome == ExecutionOutcome::NotAdmitted {
                return Err(prior.unwrap_or(failure));
            }
            if attempt == limit
                || matches!(plan.safety, ReplaySafety::Never)
                || failure.stage != RequestStage::Dispatch
                || !matches!(
                    failure.kind,
                    FailureKind::Timeout | FailureKind::Wire(2 | 7 | 8 | 9 | 10)
                )
            {
                return Err(failure);
            }
            let delay = backoff.delay(attempt).map_err(prepare)?;
            let Some(next) = Instant::now()
                .checked_add(delay)
                .filter(|at| *at < plan.deadline)
            else {
                return Err(failure);
            };
            if let Some(trace) = crate::trace::TraceContext::current() {
                tracing::debug!(target: "parrot::request",
                    trace = %uuid::Uuid::from_bytes(trace.trace_id()),
                    request = u64::from_be_bytes(trace.span_id()),
                    stage = "retry", outcome = "scheduled", attempt, kind = ?failure.kind);
            }
            prior = Some(failure);
            if delay.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep_until(next).await;
            }
        }
        unreachable!("nonzero total attempts")
    }))
}
