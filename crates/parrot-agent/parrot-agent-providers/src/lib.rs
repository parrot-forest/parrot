//! Provider implementations that compose the abstract Provider SPI.

use async_trait::async_trait;
mod adapters;
mod gateway;
#[cfg(feature = "native-media")]
mod media;
mod native_tools;
#[cfg(feature = "native-media")]
pub use media::{NativeMedia, NativeMediaFormat};
mod remote_stream;
mod usage;
pub use adapters::{GatewayCodec, HttpProvider, JsonGateway, RemoteProvider};
pub use gateway::{GatewayFrame, GatewayStreamCodec, JsonLinesGateway};
use parrot_agent_core::{ChatMessage, ContentPart, MessageRole};
use parrot_agent_provider_api::{
    FinishReason, ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError,
    ProviderEvent, ProviderId, Usage,
};
#[cfg(feature = "postgres")]
pub use remote_stream::durable::{
    DurableProviderReader, DurableStreamCommand, DurableStreamReply, PostgresProviderStreamServer,
    ProviderStreamArchive, StreamArchiveError, StreamArchiveReport, PROVIDER_STREAM_SCHEMA,
};
pub use remote_stream::{ProviderStreamCommand, ProviderStreamReply, ProviderStreamServer};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;
use tokio::time::{sleep, timeout, timeout_at, Instant};
#[cfg(feature = "postgres")]
pub use usage::postgres::{
    ProviderAttempt, ProviderAttemptKey, ProviderBill, ProviderBillingAuthority,
    ProviderBillingState, PROVIDER_USAGE_SCHEMA,
};
use usage::{Account, Ledger, Run};

struct Attempt<'a> {
    key: Option<&'a Account>,
    deadline: Option<Instant>,
    #[cfg(feature = "postgres")]
    ticket: Option<ProviderAttempt>,
}

async fn before<T>(
    deadline: Option<Instant>,
    work: impl std::future::Future<Output = Result<T, ProviderError>>,
) -> Result<T, ProviderError> {
    let Some(at) = deadline else {
        return work.await;
    };
    // Tokio polls the inner future before its timer. A delayed wakeup must
    // not restart work, and a blocking poll can finish after the deadline.
    tokio::pin!(work);
    let guarded = std::future::poll_fn(|cx| {
        if Instant::now() >= at {
            return std::task::Poll::Ready(Err(ProviderError::Timeout));
        }
        work.as_mut().poll(cx)
    });
    let result = timeout_at(at, guarded)
        .await
        .map_err(|_| ProviderError::Timeout)?;
    if Instant::now() >= at {
        return Err(ProviderError::Timeout);
    }
    result
}

pub type SharedProvider = Arc<dyn Provider>;

#[derive(Clone)]
struct Registration {
    provider: SharedProvider,
    #[cfg(feature = "postgres")]
    billing: Option<Arc<HttpProvider>>,
}

#[derive(Default, Clone)]
pub struct ProviderRegistry {
    providers: Arc<Mutex<HashMap<ProviderId, Registration>>>,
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
        self.insert(Registration {
            provider,
            #[cfg(feature = "postgres")]
            billing: None,
        })
    }

    /// Require a durable attempt for this gateway. Ordinary registrations
    /// never receive a billing header, including native vendor endpoints.
    /// A successful inference still holds its reservation until reconciliation.
    #[cfg(feature = "postgres")]
    pub fn register_billing_gateway(&self, gateway: HttpProvider) -> Result<(), RouteError> {
        let provider = Arc::new(gateway.require_receipt()?);
        self.insert(Registration {
            provider: provider.clone(),
            billing: Some(provider),
        })?;
        Ok(())
    }

    fn insert(&self, entry: Registration) -> Result<(), RegistryError> {
        let id = entry.provider.id();
        if id.trim().is_empty() {
            return Err(RegistryError::EmptyId);
        }
        let mut providers = self
            .providers
            .lock()
            .expect("provider registry mutex poisoned");
        if providers.contains_key(id) {
            return Err(RegistryError::Duplicate(id.into()));
        }
        providers.insert(id.into(), entry);
        Ok(())
    }
    pub fn get(&self, id: &str) -> Result<SharedProvider, RegistryError> {
        Ok(self.entry(id)?.provider)
    }
    fn entry(&self, id: &str) -> Result<Registration, RegistryError> {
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
    ledger: Arc<Mutex<Ledger>>,
    run: Option<Arc<Run>>,
    #[cfg(feature = "postgres")]
    durable: Option<Arc<usage::postgres::Store>>,
}
impl ProviderRouter {
    pub fn new(registry: ProviderRegistry, policy: RoutePolicy) -> Self {
        Self {
            registry,
            policy,
            ledger: Default::default(),
            run: None,
            #[cfg(feature = "postgres")]
            durable: None,
        }
    }
    fn account(&self, key: Option<&Account>, usage: &Usage) -> Result<(), ProviderError> {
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
        self.charge(key, delta)
    }
    pub async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, RouteError> {
        self.route(request, None).await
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
        self.route(request, Some(&out)).await.map(|_| ())
    }

    async fn route(
        &self,
        mut request: ModelRequest,
        out: Option<&tokio::sync::mpsc::Sender<ProviderEvent>>,
    ) -> Result<ModelResponse, RouteError> {
        if request.request_id.trim().is_empty() {
            return Err(ProviderError::InvalidRequest("empty request id".into()).into());
        }
        if let Some(run) = &self.run {
            run.bind(&mut request)?;
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut candidates = Vec::new();
        for id in self
            .policy
            .preferred
            .iter()
            .chain(self.registry.ids().iter())
        {
            if !ids.insert(id.clone())
                || (!self.policy.allowed_providers.is_empty()
                    && !self.policy.allowed_providers.contains(id))
            {
                continue;
            }
            let Ok(entry) = self.registry.entry(id) else {
                continue;
            };
            let caps = entry.provider.capabilities();
            if caps.supports_parts(&request.messages)
                && (request.tools.is_empty() || caps.tool_calling)
                && (request.output_schema.is_none() || caps.structured_output)
            {
                candidates.push(entry);
            }
        }
        if candidates.is_empty() {
            return Err(RouteError::NoProvider);
        }
        if out.is_some() {
            candidates.retain(|p| p.provider.capabilities().streaming);
            if candidates.is_empty() {
                return Err(ProviderError::UnsupportedCapability("streaming".into()).into());
            }
        }
        let mut last = None;
        #[cfg(feature = "postgres")]
        let mut previous = None;
        for attempt in 0..self.policy.max_attempts.max(1) {
            if attempt != 0 {
                let delay = sleep(self.policy.backoff.saturating_mul(attempt));
                if let Some(out) = out {
                    tokio::select! {
                        _ = out.closed() => return Err(ProviderError::Cancelled.into()),
                        _ = delay => {}
                    }
                } else {
                    delay.await;
                }
            }
            for entry in &candidates {
                let provider = &entry.provider;
                #[cfg(feature = "postgres")]
                if entry.billing.is_some() && self.durable.is_none() {
                    return Err(ProviderError::InvalidRequest(
                        "durable billing router required".into(),
                    )
                    .into());
                }
                if out.is_some_and(|tx| tx.is_closed()) {
                    return Err(ProviderError::Cancelled.into());
                }
                let limit = match (self.policy.request_timeout, provider.default_timeout()) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                if limit.is_some_and(|l| l.is_zero()) {
                    return Err(
                        ProviderError::NotDispatched("timeout before dispatch".into()).into(),
                    );
                }
                let deadline = limit.and_then(|d| Instant::now().checked_add(d));
                let unknown = || ProviderError::OutcomeUnknown {
                    provider_id: provider.id().into(),
                    request_id: request.request_id.clone(),
                };
                let key = self
                    .run
                    .as_ref()
                    .map(|run| run.account(provider.id(), &request.model))
                    .transpose()?;
                let input_bytes = provider.input_byte_reservation(&request)?;
                if deadline.is_some_and(|at| Instant::now() >= at) {
                    return Err(
                        ProviderError::NotDispatched("timeout before reservation".into()).into(),
                    );
                }
                let reservation = parrot_agent_core::UsageTotals {
                    calls: 1,
                    bytes: input_bytes,
                    ..Default::default()
                };
                #[cfg(feature = "postgres")]
                let ticket = match &self.durable {
                    Some(store) => Some(
                        before(
                            deadline,
                            store.reserve(
                                self,
                                key.as_ref(),
                                &request,
                                out.is_some(),
                                reservation,
                                previous.take(),
                            ),
                        )
                        .await
                        .map_err(|e| {
                            if e == ProviderError::Timeout {
                                unknown()
                            } else {
                                e
                            }
                        })?,
                    ),
                    None => None,
                };
                #[cfg(feature = "postgres")]
                let bound: SharedProvider;
                #[cfg(feature = "postgres")]
                let provider = if let Some(gateway) = &entry.billing {
                    let key = &ticket
                        .as_ref()
                        .ok_or_else(|| ProviderError::InvalidRequest("missing reservation".into()))?
                        .key;
                    bound = Arc::new(gateway.bind_receipt(key.lookup_id()?));
                    &bound
                } else {
                    provider
                };
                let mut attempt = Attempt {
                    key: key.as_ref(),
                    deadline,
                    #[cfg(feature = "postgres")]
                    ticket,
                };
                #[cfg(feature = "postgres")]
                let in_memory = self.durable.is_none();
                #[cfg(not(feature = "postgres"))]
                let in_memory = true;
                if in_memory {
                    self.charge(attempt.key, reservation)?;
                }
                let mut used = Usage {
                    input_bytes,
                    ..Default::default()
                };
                let send = async {
                    if let Some(out) = out {
                        tokio::select! {
                            biased;
                            _ = out.closed() => Err(ProviderError::Cancelled),
                            result = self.stream_attempt(provider.as_ref(), &request, out, used, &mut attempt) => result,
                        }
                    } else {
                        let response = provider.complete(request.clone()).await?;
                        if response.provider_id != provider.id()
                            || response.request_id != request.request_id
                        {
                            return Err(ProviderError::Protocol(
                                "unexpected response identity".into(),
                            ));
                        }
                        self.account_increment(&mut attempt, &mut used, &response.usage)
                            .await?;
                        Ok(response)
                    }
                };
                let result = before(deadline, send).await;
                match result {
                    Ok(response) => {
                        #[cfg(feature = "postgres")]
                        // A gateway response reports usage but cannot release
                        // the reservation owned by an independent billing service.
                        if let (Some(store), Some(key), None) =
                            (&self.durable, &mut attempt.ticket, &entry.billing)
                        {
                            before(deadline, store.finish(key, true))
                                .await
                                .map_err(|_| unknown())?;
                            key.state = ProviderBillingState::Reported;
                        }
                        if let Some(out) = out {
                            before(
                                deadline,
                                self.emit(
                                    &attempt,
                                    out,
                                    ProviderEvent::Completed(response.clone()),
                                ),
                            )
                            .await
                            .map_err(|_| unknown())?;
                        }
                        return Ok(response);
                    }
                    Err(error) if error.retryable() => {
                        #[cfg(feature = "postgres")]
                        if let (Some(store), Some(key)) = (&self.durable, attempt.ticket) {
                            before(deadline, store.finish(&key, false))
                                .await
                                .map_err(|_| unknown())?;
                            previous = Some(key.key);
                        }
                        last = Some(error);
                    }
                    Err(error) => {
                        return Err(error
                            .for_attempt(provider.id(), &request.request_id, false)
                            .into())
                    }
                }
            }
        }
        Err(last
            .map(RouteError::Provider)
            .unwrap_or(RouteError::NoProvider))
    }

    async fn emit(
        &self,
        attempt: &Attempt<'_>,
        out: &tokio::sync::mpsc::Sender<ProviderEvent>,
        event: ProviderEvent,
    ) -> Result<(), ProviderError> {
        // Never hold a billing lock across downstream backpressure. Once a
        // slot is reserved, enqueue synchronously under the attempt row lock.
        let permit = out.reserve().await.map_err(|_| ProviderError::Cancelled)?;
        #[cfg(feature = "postgres")]
        let _guard = match (&self.durable, &attempt.ticket) {
            (Some(store), Some(ticket)) => Some(store.lock_frame(ticket).await?),
            (Some(_), None) => return Err(ProviderError::Protocol("missing stream ticket".into())),
            (None, _) => None,
        };
        if out.is_closed() {
            return Err(ProviderError::Cancelled);
        }
        if attempt.deadline.is_some_and(|at| Instant::now() >= at) {
            return Err(ProviderError::Timeout);
        }
        permit.send(event);
        Ok(())
    }

    async fn stream_attempt(
        &self,
        provider: &dyn Provider,
        request: &ModelRequest,
        out: &tokio::sync::mpsc::Sender<ProviderEvent>,
        mut used: Usage,
        attempt: &mut Attempt<'_>,
    ) -> Result<ModelResponse, ProviderError> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let mut delivery = provider.stream_into(request.clone(), tx);
        let mut result = None;
        let mut observed = false;
        let mut terminal = None;
        // Drain already queued frames even when the provider immediately
        // returns an error. A queued delta invalidates a non-dispatch claim.
        loop {
            if attempt.deadline.is_some_and(|at| Instant::now() >= at) {
                return Err(ProviderError::Timeout);
            }
            let event = tokio::select! {
                done = &mut delivery, if result.is_none() => {
                    result = Some(done);
                    rx.close();
                    continue;
                }
                event = rx.recv() => match event {
                    Some(event) => event,
                    None => break,
                }
            };
            observed = true;
            if terminal.is_some() {
                return Err(ProviderError::Protocol("event after completion".into()));
            }
            match event {
                ProviderEvent::Completed(response)
                    if response.request_id == request.request_id
                        && response.provider_id == provider.id() =>
                {
                    self.account_increment(attempt, &mut used, &response.usage)
                        .await?;
                    terminal = Some(response);
                }
                ProviderEvent::Usage(usage) => {
                    self.account_increment(attempt, &mut used, &usage).await?;
                    self.emit(attempt, out, ProviderEvent::Usage(usage)).await?;
                }
                ProviderEvent::Delta {
                    request_id,
                    content,
                } if request_id == request.request_id => {
                    content
                        .validate(Default::default())
                        .map_err(|e| ProviderError::Protocol(e.to_string()))?;
                    self.emit(
                        attempt,
                        out,
                        ProviderEvent::Delta {
                            request_id,
                            content,
                        },
                    )
                    .await?;
                }
                _ => {
                    return Err(ProviderError::Protocol(
                        "unexpected response identity".into(),
                    ))
                }
            }
        }
        let status = match result {
            Some(status) => status,
            None => delivery.await,
        };
        status.map_err(|e| e.for_attempt(provider.id(), &request.request_id, observed))?;
        terminal.ok_or_else(|| ProviderError::Protocol("missing completion".into()))
    }

    async fn account_increment(
        &self,
        attempt: &mut Attempt<'_>,
        used: &mut Usage,
        current: &Usage,
    ) -> Result<(), ProviderError> {
        let mut delta = Usage::default();
        macro_rules! charge {
            ($field:ident) => {
                delta.$field = current.$field.saturating_sub(used.$field);
                used.$field = used.$field.max(current.$field);
            };
        }
        charge!(input_tokens);
        charge!(output_tokens);
        charge!(estimated_cost_micros);
        charge!(input_bytes);
        charge!(output_bytes);
        #[cfg(feature = "postgres")]
        if let (Some(store), Some(record)) = (&self.durable, &mut attempt.ticket) {
            store.record(record, current).await?;
        }
        self.account(attempt.key, &delta)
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
    async fn stream_into(
        &self,
        request: ModelRequest,
        tx: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        if !self.capabilities.streaming {
            return Err(ProviderError::UnsupportedCapability("streaming".into()));
        }
        let response = self.complete(request).await?;
        for content in &response.message.parts {
            tx.send(ProviderEvent::Delta {
                request_id: response.request_id.clone(),
                content: content.clone(),
            })
            .await
            .map_err(|_| ProviderError::Cancelled)?;
        }
        tx.send(ProviderEvent::Completed(response))
            .await
            .map_err(|_| ProviderError::Cancelled)
    }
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
