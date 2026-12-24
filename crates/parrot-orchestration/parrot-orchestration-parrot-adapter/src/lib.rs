//! Optional Parrot Actor Runtime integration for orchestration nodes.

use async_trait::async_trait;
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
    pub run_id: String,
    pub node_id: String,
    pub step_id: String,
    pub attempt: u32,
    pub trace_id: String,
    pub span_id: String,
    pub input: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActorNodeResponse {
    pub output: OrchestrationValue,
}

#[derive(Debug, thiserror::Error)]
pub enum ActorAdapterError {
    #[error("actor request failed: {0}")]
    Request(String),
    #[error("actor response type mismatch")]
    ResponseType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorCallMode {
    Ask,
    Tell,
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
}

#[async_trait]
impl NodeExecutor for ActorNodeAdapter {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let request = ActorNodeRequest {
            application_id: context.application_id,
            run_id: context.run_id,
            node_id: node.id.clone(),
            step_id: context.step_id,
            attempt: context.attempt,
            trace_id: context.trace.trace_id,
            span_id: context.trace.span_id,
            input: context.input,
        };
        if self.mode == ActorCallMode::Tell {
            self.actor
                .deliver(Box::new(request))
                .await
                .map_err(|error| {
                    NodeError::Failed(ActorAdapterError::Request(error.to_string()).to_string())
                })?;
            return Ok(NodeOutcome::Completed {
                output: OrchestrationValue::Null,
                state_patch: None,
            });
        }
        let reply = self
            .actor
            .send_with_timeout(Box::new(request), self.timeout)
            .await
            .map_err(|error| {
                NodeError::Failed(ActorAdapterError::Request(error.to_string()).to_string())
            })?;
        let response = reply
            .downcast::<ActorNodeResponse>()
            .map_err(|_| NodeError::Failed(ActorAdapterError::ResponseType.to_string()))?;
        Ok(NodeOutcome::Completed {
            output: response.output,
            state_patch: None,
        })
    }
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
