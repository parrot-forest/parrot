//! Provider implementations that compose the abstract Provider SPI.

use async_trait::async_trait;
mod adapters;
pub use adapters::{GatewayCodec, HttpProvider, JsonGateway, RemoteProvider};
use parrot_agent_core::{ChatMessage, ContentPart, MessageRole};
use parrot_agent_provider_api::{
    FinishReason, ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError,
    ProviderEvent, ProviderId, Usage,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;
use tokio::time::{sleep, timeout};

pub type SharedProvider = Arc<dyn Provider>;

#[derive(Default, Clone)]
pub struct ProviderRegistry {
    providers: Arc<Mutex<HashMap<ProviderId, SharedProvider>>>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RegistryError {
    #[error("provider id is empty")]
    EmptyId,
    #[error("provider {0} is not registered")]
    NotFound(String),
    #[error("provider {0} is already registered")]
    Duplicate(String),
}

impl ProviderRegistry {
    pub fn register(&self, provider: SharedProvider) -> Result<(), RegistryError> {
        if provider.id().trim().is_empty() {
            return Err(RegistryError::EmptyId);
        }
        let mut providers = self
            .providers
            .lock()
            .expect("provider registry mutex poisoned");
        if providers.contains_key(provider.id()) {
            return Err(RegistryError::Duplicate(provider.id().into()));
        }
        providers.insert(provider.id().into(), provider);
        Ok(())
    }
    pub fn get(&self, id: &str) -> Result<SharedProvider, RegistryError> {
        self.providers
            .lock()
            .expect("provider registry mutex poisoned")
            .get(id)
            .cloned()
            .ok_or_else(|| RegistryError::NotFound(id.into()))
    }
    pub fn ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self
            .providers
            .lock()
            .expect("provider registry mutex poisoned")
            .keys()
            .cloned()
            .collect();
        ids.sort();
        ids
    }
}

#[derive(Clone, Debug)]
pub struct RoutePolicy {
    pub preferred: Vec<String>,
    pub max_attempts: u32,
    pub backoff: Duration,
    pub request_timeout: Option<Duration>,
    pub budget: parrot_agent_core::UsageBudget,
    pub allowed_providers: std::collections::BTreeSet<String>,
}
impl Default for RoutePolicy {
    fn default() -> Self {
        Self {
            preferred: Vec::new(),
            max_attempts: 2,
            backoff: Duration::from_millis(10),
            request_timeout: Some(Duration::from_secs(120)),
            budget: Default::default(),
            allowed_providers: Default::default(),
        }
    }
}

#[derive(Debug, Error)]
pub enum RouteError {
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error("no provider supports requested input")]
    NoProvider,
    #[error(transparent)]
    Provider(#[from] ProviderError),
}

#[derive(Clone)]
pub struct ProviderRouter {
    registry: ProviderRegistry,
    policy: RoutePolicy,
    totals: Arc<Mutex<parrot_agent_core::UsageTotals>>,
}
impl ProviderRouter {
    pub fn new(registry: ProviderRegistry, policy: RoutePolicy) -> Self {
        Self {
            registry,
            policy,
            totals: Default::default(),
        }
    }
    pub fn usage(&self) -> parrot_agent_core::UsageTotals {
        *self.totals.lock().unwrap()
    }
    fn reserve(&self) -> Result<(), ProviderError> {
        let mut totals = self.totals.lock().unwrap();
        let mut candidate = *totals;
        candidate
            .charge(self.policy.budget, 0, 0, 0, 0)
            .and_then(|_| parrot_agent_provider_api::RunUsage::reserve_call())
            .map_err(|e| ProviderError::BudgetExceeded(e.to_string()))?;
        *totals = candidate;
        Ok(())
    }
    fn account(&self, usage: &Usage) -> Result<(), ProviderError> {
        parrot_agent_provider_api::RunUsage::account_response(usage)
            .map_err(|e| ProviderError::BudgetExceeded(e.to_string()))?;
        let delta = parrot_agent_core::UsageTotals {
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            bytes: usage
                .input_bytes
                .checked_add(usage.output_bytes)
                .ok_or_else(|| ProviderError::BudgetExceeded("bytes".into()))?,
            cost_micros: usage.estimated_cost_micros,
            calls: 0,
        };
        self.totals
            .lock()
            .unwrap()
            .accumulate(self.policy.budget, delta)
            .map_err(|e| ProviderError::BudgetExceeded(e.to_string()))
    }
    pub async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, RouteError> {
        let mut candidates = Vec::new();
        for id in &self.policy.preferred {
            if let Ok(provider) = self.registry.get(id) {
                candidates.push(provider);
            }
        }
        for id in self.registry.ids() {
            if !self.policy.preferred.contains(&id) {
                candidates.push(self.registry.get(&id)?);
            }
        }
        candidates.retain(|provider| provider.capabilities().supports_parts(&request.messages));
        candidates.retain(|provider| {
            self.policy.allowed_providers.is_empty()
                || self.policy.allowed_providers.contains(provider.id())
        });
        if request.output_schema.is_some() {
            candidates.retain(|provider| provider.capabilities().structured_output);
        }
        if !request.tools.is_empty() {
            candidates.retain(|provider| provider.capabilities().tool_calling);
        }
        if candidates.is_empty() {
            return Err(RouteError::NoProvider);
        }
        let attempts = self.policy.max_attempts.max(1);
        let mut last = None;

        for attempt in 0..attempts {
            for provider in &candidates {
                self.reserve()?;
                let request = request.clone();
                let result = match self
                    .policy
                    .request_timeout
                    .or_else(|| provider.default_timeout())
                {
                    Some(limit) => match timeout(limit, provider.complete(request)).await {
                        Ok(result) => result,
                        Err(_) => Err(ProviderError::Timeout),
                    },
                    None => provider.complete(request).await,
                };
                match result {
                    Ok(response) => {
                        self.account(&response.usage)?;
                        if response.provider_id != provider.id() {
                            return Err(ProviderError::Protocol("wrong provider id".into()).into());
                        }
                        return Ok(response);
                    }
                    Err(error) if error.retryable() => {
                        last = Some(error);
                    }
                    Err(error) => return Err(RouteError::Provider(error)),
                }
            }
            if attempt + 1 < attempts {
                sleep(self.policy.backoff.saturating_mul(attempt + 1)).await;
            }
        }
        Err(RouteError::Provider(last.unwrap_or(
            ProviderError::Unavailable("all providers failed".into()),
        )))
    }

    pub async fn stream(&self, request: ModelRequest) -> Result<Vec<ProviderEvent>, RouteError> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let (sent, events) = tokio::join!(self.stream_into(request, tx), async move {
            let mut events = vec![];
            while let Some(event) = rx.recv().await {
                events.push(event)
            }
            events
        });
        sent?;
        Ok(events)
    }

    pub async fn stream_into(
        &self,
        request: ModelRequest,
        out: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), RouteError> {
        let mut candidates = Vec::new();
        for id in &self.policy.preferred {
            if let Ok(provider) = self.registry.get(id) {
                candidates.push(provider);
            }
        }
        for id in self.registry.ids() {
            if !self.policy.preferred.contains(&id) {
                candidates.push(self.registry.get(&id)?);
            }
        }
        candidates.retain(|provider| {
            provider.capabilities().supports_parts(&request.messages)
                && provider.capabilities().streaming
                && (request.tools.is_empty() || provider.capabilities().tool_calling)
                && (request.output_schema.is_none() || provider.capabilities().structured_output)
                && (self.policy.allowed_providers.is_empty()
                    || self.policy.allowed_providers.contains(provider.id()))
        });
        if candidates.is_empty() {
            return Err(RouteError::NoProvider);
        }
        let provider = &candidates[0];
        self.reserve()?;
        let limit = self
            .policy
            .request_timeout
            .or_else(|| provider.default_timeout())
            .unwrap_or(Duration::from_secs(120));
        let request_id = request.request_id.clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let forward = async {
            let mut used = Usage::default();
            let mut completed = false;
            while let Some(event) = rx.recv().await {
                if completed {
                    return Err(ProviderError::Protocol("event after completion".into()));
                }
                let current = match &event {
                    ProviderEvent::Completed(r)
                        if r.request_id == request_id && r.provider_id == provider.id() =>
                    {
                        completed = true;
                        Some(&r.usage)
                    }
                    ProviderEvent::Usage(u) => Some(u),
                    ProviderEvent::Delta {
                        request_id: id,
                        content,
                    } if *id == request_id => {
                        content
                            .validate(Default::default())
                            .map_err(|e| ProviderError::Protocol(e.to_string()))?;
                        None
                    }
                    _ => {
                        return Err(ProviderError::Protocol(
                            "unexpected response identity".into(),
                        ))
                    }
                };
                if let Some(u) = current {
                    let mut delta = Usage::default();
                    macro_rules! charge {
                        ($field:ident) => {
                            delta.$field = u.$field.saturating_sub(used.$field);
                            used.$field = used.$field.max(u.$field);
                        };
                    }
                    charge!(input_tokens);
                    charge!(output_tokens);
                    charge!(estimated_cost_micros);
                    charge!(input_bytes);
                    charge!(output_bytes);
                    self.account(&delta)?;
                }
                out.send(event)
                    .await
                    .map_err(|_| ProviderError::Cancelled)?;
            }
            if !completed {
                return Err(ProviderError::Protocol("missing completion".into()));
            }
            Ok(())
        };
        let deliver = async { tokio::try_join!(provider.stream_into(request, tx), forward) };
        tokio::select! {
            biased;
            _=out.closed()=>return Err(ProviderError::Cancelled.into()),
            result=timeout(limit,deliver)=>{result.map_err(|_|ProviderError::Timeout)??;}
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct MockProvider {
    id: String,
    capabilities: ProviderCapabilities,
    responses: Arc<Mutex<Vec<Result<ModelResponse, ProviderError>>>>,
    calls: Arc<Mutex<usize>>,
}
impl MockProvider {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            capabilities: ProviderCapabilities {
                text_input: true,
                text_output: true,
                structured_output: true,
                tool_calling: true,
                streaming: true,
                ..Default::default()
            },
            responses: Arc::new(Mutex::new(Vec::new())),
            calls: Arc::new(Mutex::new(0)),
        }
    }
    pub fn with_capabilities(mut self, capabilities: ProviderCapabilities) -> Self {
        self.capabilities = capabilities;
        self
    }
    pub fn push_response(&self, response: Result<ModelResponse, ProviderError>) {
        self.responses
            .lock()
            .expect("mock provider mutex poisoned")
            .push(response);
    }
    pub fn call_count(&self) -> usize {
        *self.calls.lock().expect("mock provider mutex poisoned")
    }
    pub fn response(
        request: &ModelRequest,
        text: impl Into<String>,
        provider_id: impl Into<String>,
    ) -> ModelResponse {
        ModelResponse {
            request_id: request.request_id.clone(),
            provider_id: provider_id.into(),
            message: ChatMessage::text(MessageRole::Assistant, text),
            structured: None,
            finish_reason: FinishReason::Stop,
            usage: Usage::default(),
        }
    }
}

#[async_trait]
impl Provider for MockProvider {
    fn id(&self) -> &str {
        &self.id
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.capabilities
    }
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError> {
        *self.calls.lock().expect("mock provider mutex poisoned") += 1;
        if let Some(result) = self
            .responses
            .lock()
            .expect("mock provider mutex poisoned")
            .pop()
        {
            return result;
        }
        Ok(Self::response(&request, "mock", self.id.clone()))
    }
}

pub fn text_request(request_id: impl Into<String>, text: impl Into<String>) -> ModelRequest {
    ModelRequest {
        request_id: request_id.into(),
        model: "mock".into(),
        messages: vec![ChatMessage::text(MessageRole::User, text)],
        tools: Vec::new(),
        output_schema: None,
        max_tokens: None,
        temperature: None,
        metadata: Default::default(),
    }
}

pub fn has_media(message: &ChatMessage) -> bool {
    message
        .parts
        .iter()
        .any(|part| !matches!(part, ContentPart::Text { .. }))
}
