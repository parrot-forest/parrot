use super::{ActorRef, WaitPolicy};
use crate::{
    errors::{ActorError, WireReplyError},
    message::{Message, MessageOptions},
    owned_input::{call, resolve, Input},
    types::BoxedFuture,
};
use std::future::Future;
use tokio::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestStage {
    Prepare,
    Dispatch,
    Decode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionOutcome {
    /// No request was handed to the transport or local mailbox.
    NotAdmitted,
    /// Some work could already have taken effect.
    Unknown,
}

/// Stable local categories. Wire codes retain all numeric values, including
/// future extensions. No text in an error is used to infer replay safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FailureKind {
    Initialization,
    Message,
    Stopped,
    Timeout,
    Missing,
    Internal,
    Processing,
    ReplyChannel,
    Panic,
    Cancelled,
    Wire(u16),
    Other,
}

#[derive(Debug, thiserror::Error)]
#[error("{stage:?} {kind:?} ({outcome:?}): {source}")]
pub struct RequestFailure {
    pub stage: RequestStage,
    pub kind: FailureKind,
    pub outcome: ExecutionOutcome,
    #[source]
    pub source: ActorError,
}

impl RequestFailure {
    pub fn from_source(stage: RequestStage, source: ActorError) -> Self {
        let kind = match &source {
            ActorError::InitializationError(_) => FailureKind::Initialization,
            ActorError::MessageHandlingError(_) => FailureKind::Message,
            ActorError::Stopped => FailureKind::Stopped,
            ActorError::Timeout | ActorError::TimeoutDetail(_) => FailureKind::Timeout,
            ActorError::ActorNotFound(_) => FailureKind::Missing,
            ActorError::InternalError(_) => FailureKind::Internal,
            ActorError::ProcessMessageError(_) => FailureKind::Processing,
            ActorError::ReplyChannelError(_) => FailureKind::ReplyChannel,
            ActorError::Panic(_) => FailureKind::Panic,
            ActorError::Other(error) => match error.downcast_ref::<WireReplyError>() {
                Some(reply) => FailureKind::Wire(reply.code),
                None => FailureKind::Other,
            },
        };
        let outcome = match stage {
            RequestStage::Prepare => ExecutionOutcome::NotAdmitted,
            RequestStage::Dispatch | RequestStage::Decode => ExecutionOutcome::Unknown,
        };
        Self {
            stage,
            kind,
            outcome,
            source,
        }
    }

    /// The phase in which this request stopped.
    pub fn stage(&self) -> RequestStage {
        self.stage
    }

    /// Machine-readable failure category. Callers should branch on this value
    /// instead of parsing the display string.
    pub fn kind(&self) -> FailureKind {
        self.kind
    }

    /// Whether the request was definitely rejected before admission.
    pub fn outcome(&self) -> ExecutionOutcome {
        self.outcome
    }

    /// The original actor error, retained for logging and source inspection.
    pub fn source_error(&self) -> &ActorError {
        &self.source
    }
}

pub(crate) fn diagnosed_from<'a, R, M>(
    actor: &'a R,
    message: M,
    policy: WaitPolicy,
    cancel: impl Future<Output = ()> + Send + 'a,
    start: Instant,
) -> BoxedFuture<'a, Result<M::Result, RequestFailure>>
where
    R: ActorRef + ?Sized,
    M: Message,
{
    let mut msg = Input::new(message);
    let mut cancel = Input::new(Box::pin(cancel));
    Box::pin(crate::trace::capture(async move {
        let mut stage = RequestStage::Prepare;
        let mut cancelled = false;
        let result = {
            let request = async {
                let mut options = call(|| MessageOptions::for_message(msg.value()))?;
                options.validate_single_attempt()?;
                let default = if policy == WaitPolicy::Inherit && options.timeout.is_none() {
                    call(|| actor.request_default_timeout())?
                } else {
                    std::time::Duration::ZERO
                };
                let budget = policy.resolve(start, options.timeout, default)?;
                budget
                    .wait(async {
                        options.timeout = budget.remaining()?;
                        stage = RequestStage::Dispatch;
                        let future = call(|| actor.send_diagnostic(Box::new(msg.take()), options))?;
                        let reply = resolve(future).await?;
                        stage = RequestStage::Decode;
                        call(|| M::extract_result(reply))?
                    })
                    .await
            };
            tokio::select! {
                biased;
                _ = cancel.value_mut().as_mut() => {
                    cancelled = true;
                    Err(ActorError::InternalError("caller cancelled request".into()))
                }
                result = request => result,
            }
        };
        cancel.finish(msg.finish(result)).map_err(|source| {
            let mut error = RequestFailure::from_source(stage, source);
            if cancelled {
                error.kind = FailureKind::Cancelled;
            }
            error
        })
    }))
}
