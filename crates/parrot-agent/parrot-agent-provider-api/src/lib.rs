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
mod tool_delta;
pub use tool_delta::ToolCallDelta;

tokio::task_local! {
    static RUN_USAGE: RunUsage;
}

/// One invocation's usage, shared by its provider, routing and MCP futures.
/// A task spawned by an adapter must explicitly propagate the current meter.
#[derive(Clone)]
pub struct RunUsage {
    state: std::sync::Arc<std::sync::Mutex<UsageState>>,
    provider_tokens: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
}

#[derive(Default)]
struct UsageState {
    limit: UsageBudget,
    totals: UsageTotals,
    pending: UsageTotals,
    failure: Option<BudgetError>,
    sealed: bool,
}

/// Holds capacity during durable claim acquisition. Dropping an uncommitted
/// reservation (including a cancelled wait) does not bill the invocation.
#[must_use]
pub struct CallReservation {
    owner: Option<RunUsage>,
    delta: UsageTotals,
}

impl CallReservation {
    fn release(&mut self, commit: bool) -> Result<(), BudgetError> {
        let Some(owner) = self.owner.take() else {
            return Ok(());
        };
        let mut state = owner.state.lock().unwrap();
        state.pending.calls -= 1;
        state.pending.bytes -= self.delta.bytes;
        if commit {
            if state.sealed {
                return Err(BudgetError::Exceeded("closed usage meter"));
            }
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            let limit = state.limit;
            state.totals.accumulate(limit, self.delta)?;
        }
        Ok(())
    }

    pub fn commit(mut self) -> Result<(), BudgetError> {
        self.release(true)
    }
}

impl Drop for CallReservation {
    fn drop(&mut self) {
        let _ = self.release(false);
    }
}

impl RunUsage {
    pub fn new(limit: UsageBudget) -> Self {
        Self {
            state: std::sync::Arc::new(std::sync::Mutex::new(UsageState {
                limit,
                ..Default::default()
            })),
            provider_tokens: None,
        }
    }

    /// Attach a deployment counter before sharing the meter. Only new
    /// admitted provider response deltas are added, never resumed totals.
    pub fn with_provider_token_counter(
        mut self,
        counter: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        self.provider_tokens = Some(counter);
        self
    }

    pub async fn scope<F: std::future::Future>(&self, future: F) -> F::Output {
        RUN_USAGE.scope(self.clone(), future).await
    }

    pub fn current() -> Option<Self> {
        RUN_USAGE.try_with(Clone::clone).ok()
    }

    pub fn totals(&self) -> UsageTotals {
        self.state.lock().unwrap().totals
    }

    pub fn limit(&self) -> UsageBudget {
        self.state.lock().unwrap().limit
    }

    /// Reattach a persisted run to a fresh or identical invocation meter.
    /// A smaller host quota must still cover every previously committed charge.
    /// The effective quota only tightens, including for pre-existing clones.
    pub fn resume(&self, saved: UsageBudget, totals: UsageTotals) -> Result<Self, BudgetError> {
        let mut state = self.state.lock().unwrap();
        let limit = UsageBudget {
            max_calls: state.limit.max_calls.min(saved.max_calls),
            max_input_tokens: state.limit.max_input_tokens.min(saved.max_input_tokens),
            max_output_tokens: state.limit.max_output_tokens.min(saved.max_output_tokens),
            max_bytes: state.limit.max_bytes.min(saved.max_bytes),
            max_cost_micros: state.limit.max_cost_micros.min(saved.max_cost_micros),
        };
        if state.sealed {
            return Err(BudgetError::Exceeded("closed usage meter"));
        }
        if let Some(error) = state.failure.clone() {
            return Err(error);
        }
        if state.pending.calls != 0
            || (state.totals != UsageTotals::default() && state.totals != totals)
        {
            return Err(BudgetError::Exceeded("conflicting invocation meter"));
        }
        UsageTotals::default().accumulate(limit, totals)?;
        state.limit = limit;
        state.totals = totals;
        Ok(self.clone())
    }

    pub fn failure(&self) -> Option<BudgetError> {
        self.state.lock().unwrap().failure.clone()
    }

    /// Freeze all clones before publishing a final durable settlement.
    pub fn seal(&self) -> (UsageTotals, Option<BudgetError>) {
        let mut state = self.state.lock().unwrap();
        state.sealed = true;
        (state.totals, state.failure.clone())
    }

    pub fn charge(delta: UsageTotals) -> Result<(), BudgetError> {
        Self::apply(Ok(delta))
    }

    fn apply(delta: Result<UsageTotals, BudgetError>) -> Result<(), BudgetError> {
        RUN_USAGE
            .try_with(|meter| meter.record(delta))
            .unwrap_or(Ok(()))
    }

    /// Charge a specific owner from a multiplexed transport. A failed price
    /// calculation latches the same failure as exceeding the owner's budget.
    pub fn record(&self, delta: Result<UsageTotals, BudgetError>) -> Result<(), BudgetError> {
        let mut state = self.state.lock().unwrap();
        if state.sealed {
            return Err(BudgetError::Exceeded("closed usage meter"));
        }
        if let Some(error) = &state.failure {
            return Err(error.clone());
        }
        let limit = state.limit;
        let result = delta.and_then(|delta| {
            let mut used = state.totals;
            used.accumulate(limit, state.pending)?;
            used.accumulate(limit, delta)?;
            state.totals.accumulate(limit, delta)
        });
        if let Err(error) = &result {
            state.failure = Some(error.clone());
        }
        result
    }

    pub fn reserve_call() -> Result<(), BudgetError> {
        Self::reserve_call_with_input(0)
    }

    pub fn hold_call_with_input(bytes: u64) -> Result<CallReservation, BudgetError> {
        let owner = Self::current();
        let delta = UsageTotals {
            calls: 1,
            bytes,
            ..Default::default()
        };
        if let Some(meter) = &owner {
            let mut state = meter.state.lock().unwrap();
            if state.sealed {
                return Err(BudgetError::Exceeded("closed usage meter"));
            }
            if let Some(error) = &state.failure {
                return Err(error.clone());
            }
            let limit = state.limit;
            let mut used = state.totals;
            used.accumulate(limit, state.pending)?;
            if let Err(error) = used.accumulate(limit, delta) {
                state.failure = Some(error.clone());
                return Err(error);
            }
            state.pending.accumulate(limit, delta)?;
        }
        Ok(CallReservation { owner, delta })
    }

    pub fn reserve_call_with_input(bytes: u64) -> Result<(), BudgetError> {
        Self::charge(UsageTotals {
            calls: 1,
            bytes,
            ..Default::default()
        })
    }

    pub fn account_response(usage: &Usage) -> Result<(), BudgetError> {
        let Some(bytes) = usage.input_bytes.checked_add(usage.output_bytes) else {
            return Self::apply(Err(BudgetError::Exceeded("bytes")));
        };
        let delta = UsageTotals {
            calls: 0,
            bytes,
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cost_micros: usage.estimated_cost_micros,
        };
        RUN_USAGE
            .try_with(|meter| {
                meter.record(Ok(delta))?;
                if let Some(counter) = &meter.provider_tokens {
                    use std::sync::atomic::Ordering::Relaxed;
                    let n = delta.input_tokens.saturating_add(delta.output_tokens);
                    let _ = counter.fetch_update(Relaxed, Relaxed, |v| Some(v.saturating_add(n)));
                }
                Ok(())
            })
            .unwrap_or(Ok(()))
    }
}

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
    /// The adapter guarantees no request was sent and no effect is possible.
    #[error("provider request not dispatched: {0}")]
    NotDispatched(String),
    #[error("outcome unknown for provider {provider_id} request {request_id}")]
    OutcomeUnknown {
        provider_id: ProviderId,
        request_id: RequestId,
    },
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
        matches!(self, Self::NotDispatched(_))
    }

    /// Bind ambiguous transport failures to the caller's original identity.
    /// Once output has begun, even a claimed pre-dispatch failure is ambiguous.
    pub fn for_attempt(self, provider: &str, request: &str, observed_output: bool) -> Self {
        if matches!(self, Self::BudgetExceeded(_))
            || (!observed_output
                && matches!(
                    self,
                    Self::InvalidRequest(_)
                        | Self::UnsupportedCapability(_)
                        | Self::NotDispatched(_)
                        | Self::RateLimited { .. }
                ))
        {
            return self;
        }
        Self::OutcomeUnknown {
            provider_id: provider.into(),
            request_id: request.into(),
        }
    }
}

#[async_trait]
pub trait Provider: Send + Sync {
    /// Deliver events with backpressure. Dropping the receiver cancels delivery.
    async fn stream_into(
        &self,
        _request: ModelRequest,
        _tx: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        Err(ProviderError::UnsupportedCapability("streaming".into()))
    }
    fn id(&self) -> &str;
    fn capabilities(&self) -> &ProviderCapabilities;
    /// Known input bytes to charge atomically with this attempt, before I/O.
    /// Usage reports remain cumulative, including any reserved bytes.
    fn input_byte_reservation(&self, _request: &ModelRequest) -> Result<u64, ProviderError> {
        Ok(0)
    }
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError>;
    async fn stream(&self, request: ModelRequest) -> Result<Vec<ProviderEvent>, ProviderError> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let (sent, events) = tokio::join!(self.stream_into(request, tx), async {
            let mut events = Vec::new();
            while let Some(event) = rx.recv().await {
                events.push(event);
            }
            events
        });
        sent?;
        Ok(events)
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
