use crate::{AgentSchema, AgentValue, ChatMessage, Metadata};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectClass {
    ReadOnly,
    IdempotentWrite,
    NonIdempotentWrite,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApprovalPolicy {
    Never,
    BeforeCall,
    BeforeSideEffect,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCapabilities {
    pub network: bool,
    pub filesystem: bool,
    pub media: bool,
    pub streaming: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub version: String,
    pub description: String,
    pub input_schema: AgentSchema,
    pub output_schema: Option<AgentSchema>,
    pub capabilities: ToolCapabilities,
    pub timeout_ms: Option<u64>,
    pub approval_policy: ApprovalPolicy,
    pub effect_class: EffectClass,
}
impl ToolDefinition {
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout_ms.map(Duration::from_millis)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolCall {
    pub call_id: String,
    pub tool: ToolDefinition,
    pub input: AgentValue,
    pub messages: Vec<ChatMessage>,
    pub metadata: Metadata,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ToolError {
    #[error("tool name is empty")]
    EmptyName,
    #[error("tool input failed schema validation: {0}")]
    InvalidInput(String),
    #[error("tool output failed schema validation: {0}")]
    InvalidOutput(String),
    #[error("tool permission denied")]
    PermissionDenied,
    #[error("tool call cancelled")]
    Cancelled,
    #[error("tool call timed out")]
    TimedOut,
}

impl ToolDefinition {
    pub fn idempotency_required(&self) -> bool {
        matches!(self.effect_class, EffectClass::NonIdempotentWrite)
    }

    pub fn validate_input(&self, input: &AgentValue) -> Result<(), ToolError> {
        if self.name.trim().is_empty() {
            return Err(ToolError::EmptyName);
        }
        self.input_schema
            .validate(input)
            .map_err(|error| ToolError::InvalidInput(error.to_string()))
    }
    pub fn validate_output(&self, output: &AgentValue) -> Result<(), ToolError> {
        self.output_schema.as_ref().map_or(Ok(()), |schema| {
            schema
                .validate(output)
                .map_err(|error| ToolError::InvalidOutput(error.to_string()))
        })
    }
}
