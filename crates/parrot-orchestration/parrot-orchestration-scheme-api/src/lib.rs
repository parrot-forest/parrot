//! Stable, VM-neutral boundary for `parrot-scheme-rust`.
//!
//! The Scheme VM remains an external host. This crate defines the bytes,
//! lifecycle, cancellation and capability semantics that both hosts share.

use async_trait::async_trait;
use parrot_orchestration_core::{
    NodeContext, NodeOutcome, NodeSpec, OrchestrationEvent, OrchestrationValue,
};
use parrot_orchestration_runtime::{NodeError, NodeExecutor};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemeDatum {
    pub encoding: String,
    pub bytes: Vec<u8>,
}

impl SchemeDatum {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            encoding: "parrot-scheme-datum-v1".into(),
            bytes,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeCall {
    pub call_id: String,
    pub procedure: String,
    pub context: NodeContext,
    pub input_datum: SchemeDatum,
    pub deadline_unix_ms: Option<u64>,
    pub capability: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeReply {
    pub call_id: String,
    pub output: Option<OrchestrationValue>,
    pub output_datum: Option<SchemeDatum>,
    pub error: Option<SchemeError>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemeError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SchemeHostEvent {
    Orchestration(OrchestrationEvent),
    CallStarted { call_id: String },
    CallCompleted { call_id: String },
    CallCancelled { call_id: String },
}

#[derive(Debug, thiserror::Error)]
pub enum SchemeApiError {
    #[error("scheme procedure rejected call: {0}")]
    Rejected(String),
    #[error("scheme wire decode failed: {0}")]
    Decode(String),
    #[error("scheme capability denied: {0}")]
    CapabilityDenied(String),
    #[error("scheme call cancelled")]
    Cancelled,
}

#[async_trait]
pub trait SchemeProcedure: Send + Sync {
    async fn call(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError>;
}

#[async_trait]
pub trait SchemeHost: Send + Sync {
    async fn invoke(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError>;
    async fn cancel(&self, call_id: &str) -> Result<(), SchemeApiError>;
    async fn publish(&self, event: SchemeHostEvent) -> Result<(), SchemeApiError>;
}

/// Turns a Rust registered procedure into a normal orchestration node.
pub struct SchemeNode {
    procedure: Arc<dyn SchemeProcedure>,
    procedure_name: String,
    capability: String,
}

impl SchemeNode {
    pub fn new(
        procedure_name: impl Into<String>,
        capability: impl Into<String>,
        procedure: Arc<dyn SchemeProcedure>,
    ) -> Self {
        Self {
            procedure,
            procedure_name: procedure_name.into(),
            capability: capability.into(),
        }
    }
}

#[async_trait]
impl NodeExecutor for SchemeNode {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let input_datum = SchemeDatum::new(
            serde_json::to_vec(&context.input).map_err(|e| NodeError::Failed(e.to_string()))?,
        );
        let call_id = format!("{}:{}", context.run_id, context.step_id);
        let reply = self
            .procedure
            .call(SchemeCall {
                call_id,
                procedure: self.procedure_name.clone(),
                context,
                input_datum,
                deadline_unix_ms: None,
                capability: self.capability.clone(),
            })
            .await
            .map_err(|e| NodeError::Failed(e.to_string()))?;
        if let Some(error) = reply.error {
            return Ok(NodeOutcome::Failed(
                parrot_orchestration_core::NodeFailure {
                    code: error.code,
                    message: error.message,
                    retryable: error.retryable,
                },
            ));
        }
        let output = reply
            .output
            .or_else(|| {
                reply
                    .output_datum
                    .and_then(|datum| serde_json::from_slice(&datum.bytes).ok())
            })
            .ok_or_else(|| NodeError::Failed("scheme reply has no output".into()))?;
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Echo;
    #[async_trait]
    impl SchemeProcedure for Echo {
        async fn call(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError> {
            Ok(SchemeReply {
                call_id: call.call_id,
                output: Some(call.context.input),
                output_datum: None,
                error: None,
            })
        }
    }
    #[tokio::test]
    async fn datum_and_procedure_round_trip() {
        let datum = SchemeDatum::new(vec![1, 2, 3]);
        assert_eq!(datum.encoding, "parrot-scheme-datum-v1");
        let node = SchemeNode::new("echo", "test", Arc::new(Echo));
        let context = NodeContext {
            application_id: "a".into(),
            runtime_id: "r".into(),
            tenant_id: "t".into(),
            run_id: "run".into(),
            node_id: "n".into(),
            step_id: "s".into(),
            attempt: 1,
            input: OrchestrationValue::text("ok"),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::text("ok")),
            metadata: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let outcome = node
            .execute(
                &NodeSpec {
                    id: "n".into(),
                    kind: "scheme".into(),
                    version: "1".into(),
                    input_schema: parrot_orchestration_core::SchemaDescriptor::any("i").unwrap(),
                    output_schema: parrot_orchestration_core::SchemaDescriptor::any("o").unwrap(),
                    config: OrchestrationValue::Null,
                    execution: parrot_orchestration_core::ExecutionProfile::Inline,
                    timeout_ms: None,
                    max_attempts: 1,
                    metadata: Default::default(),
                },
                context,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, NodeOutcome::Completed { .. }));
    }
}
