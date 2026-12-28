use super::*;
use parrot_agent_core::AgentValue;
use parrot_api::types::BoxedActorRef;
use serde_json::{json, Value};
use tokio::sync::mpsc::Sender;

pub trait GatewayCodec: Send + Sync {
    /// Opt in only if the endpoint supports a real incremental response.
    fn stream_codec(&self) -> Option<&dyn GatewayStreamCodec> {
        None
    }
    fn encode(&self, tenant: &str, request: &ModelRequest) -> Result<Value, ProviderError>;
    fn decode(&self, body: Value) -> Result<ModelResponse, ProviderError>;
}
pub struct JsonGateway;
impl GatewayCodec for JsonGateway {
    fn encode(&self, tenant: &str, request: &ModelRequest) -> Result<Value, ProviderError> {
        Ok(json!({"tenant":tenant,"request":request}))
    }
    fn decode(&self, body: Value) -> Result<ModelResponse, ProviderError> {
        serde_json::from_value(body).map_err(|e| ProviderError::Protocol(e.to_string()))
    }
}

pub struct HttpProvider {
    id: String,
    client: reqwest::Client,
    url: reqwest::Url,
    token: String,
    gateway: Option<(String, Arc<dyn GatewayCodec>)>,
    caps: ProviderCapabilities,
}
fn protocol() -> ProviderError {
    ProviderError::Protocol("invalid provider response".into())
}
impl HttpProvider {
    /// Text chat completions endpoint. The endpoint includes the full API path.
    pub fn native(id: &str, url: &str, token: &str) -> Result<Self, ProviderError> {
        let url = reqwest::Url::parse(url)
            .map_err(|_| ProviderError::InvalidRequest("invalid endpoint".into()))?;
        if url.scheme() != "https"
            && !(url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]")))
        {
            return Err(ProviderError::InvalidRequest("HTTPS required".into()));
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|_| ProviderError::Internal("client initialization failed".into()))?;
        Ok(Self {
            id: id.into(),
            url,
            client,
            token: token.into(),
            gateway: None,
            caps: ProviderCapabilities {
                text_input: true,
                text_output: true,
                streaming: true,
                ..Default::default()
            },
        })
    }
    pub fn gateway(
        mut self,
        tenant: &str,
        codec: Arc<dyn GatewayCodec>,
        mut caps: ProviderCapabilities,
    ) -> Result<Self, ProviderError> {
        if tenant.trim().is_empty() {
            return Err(ProviderError::InvalidRequest("empty tenant".into()));
        }
        caps.streaming &= codec.stream_codec().is_some();
        self.caps = caps;
        self.gateway = Some((tenant.to_owned(), codec));
        Ok(self)
    }
    async fn send(
        &self,
        request: &ModelRequest,
        stream: bool,
    ) -> Result<reqwest::Response, ProviderError> {
        if !self.caps.supports_parts(&request.messages)
            || (!request.tools.is_empty() && !self.caps.tool_calling)
        {
            return Err(ProviderError::UnsupportedCapability("input".into()));
        }
        let body = if let Some((tenant, codec)) = &self.gateway {
            if request
                .metadata
                .get("tenant")
                .is_some_and(|v| v != &AgentValue::Text(tenant.clone()))
            {
                return Err(ProviderError::InvalidRequest("tenant mismatch".into()));
            }
            if stream {
                codec
                    .stream_codec()
                    .ok_or_else(protocol)?
                    .encode_stream(tenant, request)?
            } else {
                codec.encode(tenant, request)?
            }
        } else {
            let mut messages = vec![];
            for m in &request.messages {
                let mut content = String::new();
                for p in &m.parts {
                    match p {
                        ContentPart::Text { text } => content.push_str(text),
                        ContentPart::Data { value, .. } => content
                            .push_str(&value.to_tagged_json().map_err(|_| protocol())?.to_string()),
                        _ => return Err(ProviderError::UnsupportedCapability("text only".into())),
                    }
                }
                messages
                    .push(json!({"role":format!("{:?}",m.role).to_lowercase(),"content":content}));
            }
            let mut body = json!({"model":request.model,"messages":messages,"stream":stream});
            if let Some(max) = request.max_tokens {
                body["max_tokens"] = max.into();
            }
            if let Some(temp) = request.temperature {
                body["temperature"] = temp.into();
            }
            if stream {
                body["stream_options"] = json!({"include_usage":true});
            }
            body
        };
        let mut post = self
            .client
            .post(self.url.clone())
            .header("Content-Type", "application/json")
            .body(body.to_string());
        if !self.token.is_empty() {
            post = post.bearer_auth(&self.token);
        }
        if stream && self.gateway.is_some() {
            post = post.header("Accept", gateway::MIME);
        }
        let response = post.send().await.map_err(|e| {
            if e.is_connect() {
                ProviderError::NotDispatched("connection failed".into())
            } else if e.is_timeout() {
                ProviderError::Timeout
            } else {
                ProviderError::Unavailable("HTTP transport failed".into())
            }
        })?;
        match response.status().as_u16() {
            200..=299 => Ok(response),
            408 => Err(ProviderError::Timeout),
            429 => Err(ProviderError::RateLimited {
                retry_after_ms: response
                    .headers()
                    .get("retry-after")
                    .and_then(|s| s.to_str().ok()?.parse::<u64>().ok()?.checked_mul(1000)),
            }),
            500..=599 => Err(ProviderError::Unavailable("upstream unavailable".into())),
            status => Err(ProviderError::InvalidRequest(format!("HTTP {status}"))),
        }
    }
    fn response(&self, r: &ModelRequest, text: &str, usage: Usage) -> ModelResponse {
        ModelResponse {
            request_id: r.request_id.clone(),
            provider_id: self.id.clone(),
            message: ChatMessage::text(MessageRole::Assistant, text),
            structured: None,
            finish_reason: FinishReason::Stop,
            usage,
        }
    }
}
fn usage(value: &Value) -> Usage {
    Usage {
        input_tokens: value["usage"]["prompt_tokens"].as_u64().unwrap_or_default(),
        output_tokens: value["usage"]["completion_tokens"]
            .as_u64()
            .unwrap_or_default(),
        ..Default::default()
    }
}
#[async_trait]
impl Provider for HttpProvider {
    fn id(&self) -> &str {
        &self.id
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.caps
    }
    async fn complete(&self, r: ModelRequest) -> Result<ModelResponse, ProviderError> {
        let mut response = self.send(&r, false).await?;
        let mut bytes = vec![];
        while let Some(chunk) = response.chunk().await.map_err(|_| protocol())? {
            if bytes.len() + chunk.len() > 8 * 1024 * 1024 {
                return Err(protocol());
            }
            bytes.extend_from_slice(&chunk);
        }
        let v: Value = serde_json::from_slice(&bytes).map_err(|_| protocol())?;
        if let Some((_, codec)) = &self.gateway {
            // A codec cannot certify non-dispatch after an HTTP response.
            let reply = codec.decode(v).map_err(|_| protocol())?;
            if reply.request_id != r.request_id || reply.provider_id != self.id {
                return Err(protocol());
            }
            return Ok(reply);
        }
        let text = v["choices"][0]["message"]["content"]
            .as_str()
            .ok_or_else(protocol)?;
        Ok(self.response(&r, text, usage(&v)))
    }
    async fn stream_into(
        &self,
        r: ModelRequest,
        tx: Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        if !self.caps.streaming {
            return Err(ProviderError::UnsupportedCapability("streaming".into()));
        }
        let mut response = tokio::select! {
            biased;
            _ = tx.closed() => return Err(ProviderError::Cancelled),
            response = self.send(&r, true) => response?,
        };
        if let Some((tenant, codec)) = &self.gateway {
            return gateway::receive(
                response,
                codec.stream_codec().ok_or_else(protocol)?,
                tenant,
                &self.id,
                &r.request_id,
                tx,
            )
            .await;
        }
        let mut buf = vec![];
        let mut all = String::new();
        let mut total = Usage::default();
        loop {
            let chunk = tokio::select! {_=tx.closed()=>return Err(ProviderError::Cancelled),chunk=response.chunk()=>chunk.map_err(|_|protocol())?.ok_or_else(protocol)?};
            if buf.len() + all.len() + chunk.len() > 8 * 1024 * 1024 {
                return Err(protocol());
            }
            buf.extend_from_slice(&chunk);
            while let Some(end) = buf.iter().position(|c| *c == b'\n') {
                let line = buf.drain(..=end).collect::<Vec<_>>();
                let Some(data) = std::str::from_utf8(&line)
                    .map_err(|_| protocol())?
                    .trim()
                    .strip_prefix("data:")
                else {
                    continue;
                };
                if data.trim() == "[DONE]" {
                    return tx
                        .send(ProviderEvent::Completed(self.response(&r, &all, total)))
                        .await
                        .map_err(|_| ProviderError::Cancelled);
                }
                let v: Value = serde_json::from_str(data).map_err(|_| protocol())?;
                if v.get("error").is_some() {
                    return Err(protocol());
                }
                if v["usage"].is_object() {
                    total = usage(&v);
                }
                if let Some(text) = v["choices"][0]["delta"]["content"].as_str() {
                    all.push_str(text);
                    tx.send(ProviderEvent::Delta {
                        request_id: r.request_id.clone(),
                        content: ContentPart::Text { text: text.into() },
                    })
                    .await
                    .map_err(|_| ProviderError::Cancelled)?;
                }
            }
        }
    }
}
pub struct RemoteProvider {
    pub id: String,
    pub actor: BoxedActorRef,
    pub capabilities: ProviderCapabilities,
    pub timeout: Duration,
}
#[async_trait]
impl Provider for RemoteProvider {
    fn default_timeout(&self) -> Option<Duration> {
        Some(self.timeout)
    }
    async fn stream_into(
        &self,
        request: ModelRequest,
        tx: Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        remote_stream::receive(self, request, tx).await
    }
    fn id(&self) -> &str {
        &self.id
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.capabilities
    }
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError> {
        let id = request.request_id.clone();
        let response = self
            .actor
            .send_with_timeout(Box::new(request), Some(self.timeout))
            .await
            .map_err(|_| ProviderError::OutcomeUnknown {
                provider_id: self.id.clone(),
                request_id: id.clone(),
            })?;
        let reply = *response
            .downcast::<ModelResponse>()
            .map_err(|_| protocol())?;
        if reply.request_id != id || reply.provider_id != self.id {
            return Err(protocol());
        }
        Ok(reply)
    }
}
