//! Provider SPI. Concrete vendor SDKs and company gateway clients belong in
//! separate implementations and are intentionally absent from this crate.

use async_trait::async_trait;
use parrot_agent_core::{
    AgentSchema, AgentValue, BudgetError, ChatMessage, ContentPart, Metadata, ToolDefinition,
    UsageBudget, UsageTotals,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

pub type ProviderId = String;
pub type RequestId = String;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderCapabilities {
    pub text_input: bool,
    pub text_output: bool,
    pub image_input: bool,
    pub audio_input: bool,
    pub video_input: bool,
    pub file_input: bool,
    pub structured_output: bool,
    pub tool_calling: bool,
    pub streaming: bool,
}

impl ProviderCapabilities {
    pub fn supports_parts(&self, messages: &[ChatMessage]) -> bool {
        messages
            .iter()
            .flat_map(|message| message.parts.iter())
            .all(|part| match part {
                ContentPart::Text { .. } | ContentPart::Data { .. } => self.text_input,
                ContentPart::Image { .. } => self.image_input,
                ContentPart::Audio { .. } => self.audio_input,
                ContentPart::Video { .. } => self.video_input,
                ContentPart::File { .. } => self.file_input,
            })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelRequest {
    pub request_id: RequestId,
    pub model: String,
    pub messages: Vec<ChatMessage>,
    pub tools: Vec<ToolDefinition>,
    pub output_schema: Option<AgentSchema>,
    pub max_tokens: Option<u32>,
    pub temperature: Option<f32>,
    pub metadata: Metadata,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub estimated_cost_micros: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelResponse {
    pub request_id: RequestId,
    pub provider_id: ProviderId,
    pub message: ChatMessage,
    pub structured: Option<AgentValue>,
    pub finish_reason: FinishReason,
    pub usage: Usage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FinishReason {
    Stop,
    Length,
    ToolCall,
    ContentFilter,
    Other,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ProviderEvent {
    Delta {
        request_id: RequestId,
        content: ContentPart,
    },
    Completed(ModelResponse),
    Usage(Usage),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProviderError {
    #[error("invalid provider request: {0}")]
    InvalidRequest(String),
    #[error("provider capability is unavailable: {0}")]
    UnsupportedCapability(String),
    #[error("provider is rate limited, retry_after_ms={retry_after_ms:?}")]
    RateLimited { retry_after_ms: Option<u64> },
    #[error("provider request timed out")]
    Timeout,
    #[error("provider request cancelled")]
    Cancelled,
    #[error("provider is unavailable: {0}")]
    Unavailable(String),
    #[error("provider protocol error: {0}")]
    Protocol(String),
    #[error("provider internal error: {0}")]
    Internal(String),
    #[error("provider usage budget exceeded: {0}")]
    BudgetExceeded(String),
}

impl ProviderError {
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::RateLimited { .. } | Self::Timeout | Self::Unavailable(_)
        )
    }
}

#[async_trait]
pub trait Provider: Send + Sync {
    /// Deliver events with backpressure. Dropping the receiver cancels delivery.
    async fn stream_into(
        &self,
        request: ModelRequest,
        tx: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        for event in self.stream(request).await? {
            tx.send(event).await.map_err(|_| ProviderError::Cancelled)?;
        }
        Ok(())
    }
    fn id(&self) -> &str;
    fn capabilities(&self) -> &ProviderCapabilities;
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError>;
    async fn stream(&self, request: ModelRequest) -> Result<Vec<ProviderEvent>, ProviderError> {
        Ok(vec![ProviderEvent::Completed(
            self.complete(request).await?,
        )])
    }
    fn default_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(120))
    }
}

pub fn charge_usage(
    totals: &mut UsageTotals,
    budget: UsageBudget,
    usage: &Usage,
) -> Result<(), ProviderError> {
    totals
        .charge(
            budget,
            usage.input_tokens,
            usage.output_tokens,
            usage.input_bytes.saturating_add(usage.output_bytes),
            usage.estimated_cost_micros,
        )
        .map_err(|error: BudgetError| ProviderError::BudgetExceeded(error.to_string()))
}
