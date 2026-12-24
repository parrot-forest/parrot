//! Optional Parrot Actor Runtime integration for orchestration nodes.

use async_trait::async_trait;
use parrot_api::errors::ActorError;
use parrot_api::types::BoxedActorRef;
use parrot_orchestration_core::{
    NodeContext, NodeFailure, NodeOutcome, NodeSpec, OrchestrationValue,
};
use parrot_orchestration_runtime::{NodeError, NodeExecutor};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActorNodeRequest {
    pub application_id: String,
    pub flow_version: u64,
    pub run_id: String,
    pub node_id: String,
    pub step_id: String,
    pub attempt: u32,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub tenant_id: String,
    pub deadline_unix_ms: Option<u64>,
    pub metadata: parrot_orchestration_core::Metadata,
    pub capabilities: parrot_orchestration_core::CapabilitySet,
    pub budget: parrot_orchestration_core::BudgetSnapshot,
    pub input: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActorNodeResponse {
    pub output: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActorNodeStreamResponse {
    pub chunks: Vec<OrchestrationValue>,
    pub final_output: Option<OrchestrationValue>,
}

#[derive(Debug, thiserror::Error)]
pub enum ActorAdapterError {
    #[error("actor request failed: {0}")]
    Request(String),
    #[error("actor mailbox is full or applying backpressure: {0}")]
    MailboxFull(String),
    #[error("actor mailbox is closed: {0}")]
    MailboxClosed(String),
    #[error("actor request timed out")]
    Timeout,
    #[error("actor request was cancelled")]
    Cancelled,
    #[error("actor response type mismatch")]
    ResponseType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorCallMode {
    Ask,
    Tell,
    Stream,
}

pub struct ActorNodeAdapter {
    actor: BoxedActorRef,
    timeout: Option<Duration>,
    mode: ActorCallMode,
}

impl Clone for ActorNodeAdapter {
    fn clone(&self) -> Self {
        Self {
            actor: self.actor.clone_boxed(),
            timeout: self.timeout,
            mode: self.mode,
        }
    }
}

impl ActorNodeAdapter {
    pub fn new(actor: BoxedActorRef) -> Self {
        Self {
            actor,
            timeout: None,
            mode: ActorCallMode::Ask,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn call_mode(&self) -> ActorCallMode {
        self.mode
    }

    pub fn with_tell(mut self) -> Self {
        self.mode = ActorCallMode::Tell;
        self
    }

    pub fn with_stream(mut self) -> Self {
        self.mode = ActorCallMode::Stream;
        self
    }
}

fn map_actor_error(error: ActorError) -> NodeError {
    let raw = error.to_string();
    // Only classify the engine's documented admission error as transient.
    // Application handler text is otherwise terminal and must not silently
    // turn into a workflow retry because it happens to mention "full".
    if matches!(
        &error,
        ActorError::MessageHandlingError(message)
            if message.eq_ignore_ascii_case("Actix mailbox is full")
                || message.eq_ignore_ascii_case("mailbox is full")
                || message.eq_ignore_ascii_case("mailbox capacity exhausted")
    ) {
        return NodeError::Failed(ActorAdapterError::MailboxFull(raw).to_string());
    }
    match error {
        ActorError::Timeout | ActorError::TimeoutDetail(_) => {
            NodeError::Failed(ActorAdapterError::Timeout.to_string())
        }
        ActorError::Stopped => {
            NodeError::NonRetryable(ActorAdapterError::MailboxClosed(raw).to_string())
        }
        ActorError::ActorNotFound(_)
        | ActorError::MessageHandlingError(_)
        | ActorError::Panic(_)
        | ActorError::InitializationError(_)
        | ActorError::InternalError(_)
        | ActorError::ProcessMessageError(_)
        | ActorError::ReplyChannelError(_)
        | ActorError::Other(_) => {
            NodeError::NonRetryable(ActorAdapterError::Request(raw).to_string())
        }
    }
}

#[async_trait]
impl NodeExecutor for ActorNodeAdapter {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let deadline_unix_ms = context.deadline_unix_ms;
        let request = ActorNodeRequest {
            application_id: context.application_id,
            flow_version: context.flow_version,
            run_id: context.run_id,
            node_id: node.id.clone(),
            step_id: context.step_id,
            attempt: context.attempt,
            trace_id: context.trace.trace_id,
            span_id: context.trace.span_id,
            parent_span_id: context.trace.parent_span_id,
            tenant_id: context.tenant_id,
            deadline_unix_ms,
            metadata: context.metadata,
            capabilities: context.capabilities,
            budget: context.budget,
            input: context.input,
        };
        let timeout = self.timeout.or_else(|| {
            deadline_unix_ms
                .map(|deadline| Duration::from_millis(deadline.saturating_sub(now_unix_ms())))
        });
        if self.mode == ActorCallMode::Tell {
            let delivery = self.actor.deliver(Box::new(request));
            if let Some(timeout) = timeout {
                tokio::time::timeout(timeout, delivery)
                    .await
                    .map_err(|_| NodeError::Failed("actor tell timed out".into()))?
                    .map_err(map_actor_error)?;
            } else {
                delivery.await.map_err(map_actor_error)?;
            }
            return Ok(NodeOutcome::Completed {
                output: OrchestrationValue::Null,
                state_patch: None,
            });
        }
        let reply = self
            .actor
            .send_with_timeout(Box::new(request), timeout)
            .await
            .map_err(map_actor_error)?;
        if self.mode == ActorCallMode::Stream {
            let response = reply.downcast::<ActorNodeStreamResponse>().map_err(|_| {
                NodeError::NonRetryable(ActorAdapterError::ResponseType.to_string())
            })?;
            let ActorNodeStreamResponse {
                chunks,
                final_output,
            } = *response;
            let output = final_output.unwrap_or(OrchestrationValue::List(chunks));
            return Ok(NodeOutcome::Completed {
                output,
                state_patch: None,
            });
        }
        let response = reply
            .downcast::<ActorNodeResponse>()
            .map_err(|_| NodeError::NonRetryable(ActorAdapterError::ResponseType.to_string()))?;
        Ok(NodeOutcome::Completed {
            output: response.output,
            state_patch: None,
        })
    }
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub struct ActorNodeBinding {
    pub runtime_id: String,
    pub actor: Arc<ActorNodeAdapter>,
}

impl ActorNodeBinding {
    pub fn new(runtime_id: impl Into<String>, actor: Arc<ActorNodeAdapter>) -> Self {
        Self {
            runtime_id: runtime_id.into(),
            actor,
        }
    }
}

/// A small helper actor response adapter for hosts that need to convert a
/// domain rejection into a structured orchestration failure.
pub fn failed_outcome(code: impl Into<String>, message: impl Into<String>) -> NodeOutcome {
    NodeOutcome::Failed(NodeFailure {
        code: code.into(),
        message: message.into(),
        retryable: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn application_handler_failure_is_not_retryable() {
        let error = map_actor_error(ActorError::MessageHandlingError(
            "application handler failed: mailbox full business state".into(),
        ));
        assert!(matches!(error, NodeError::NonRetryable(_)));
    }

    #[test]
    fn only_documented_mailbox_admission_error_is_retryable() {
        let error = map_actor_error(ActorError::MessageHandlingError(
            "Actix mailbox is full".into(),
        ));
        assert!(matches!(error, NodeError::Failed(message) if message.contains("mailbox is full")));
    }

    #[test]
    fn business_timeout_text_is_not_retryable() {
        let error = map_actor_error(ActorError::MessageHandlingError(
            "handler timeout while validating business input".into(),
        ));
        assert!(matches!(error, NodeError::NonRetryable(_)));
    }

    #[test]
    fn concrete_actor_timeout_is_retryable() {
        let error = map_actor_error(ActorError::TimeoutDetail("deadline elapsed".into()));
        assert!(
            matches!(error, NodeError::Failed(message) if message == "actor request timed out")
        );
    }

    #[test]
    fn stopped_actor_is_not_retryable() {
        let error = map_actor_error(ActorError::Stopped);
        assert!(
            matches!(error, NodeError::NonRetryable(message) if message.contains("mailbox is closed"))
        );
    }
}
