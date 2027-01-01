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
    #[cfg(feature = "postgres")]
    receipt: ReceiptBinding,
    #[cfg(feature = "native-media")]
    media: Option<NativeMedia>,
    caps: ProviderCapabilities,
}

#[cfg(feature = "postgres")]
enum ReceiptBinding {
    Disabled,
    Required,
    Bound(String),
}
pub(super) fn protocol() -> ProviderError {
    ProviderError::Protocol("invalid provider response".into())
}
// Untyped values bypass the content-part capability and media-store checks.
fn check_data(value: &AgentValue, depth: usize) -> Result<(), ProviderError> {
    if depth > parrot_agent_core::ValueLimits::default().max_depth {
        return Err(ProviderError::InvalidRequest("nested data too deep".into()));
    }
    match value {
        AgentValue::Media(_) => Err(ProviderError::UnsupportedCapability(
            "media must be a typed content part".into(),
        )),
        AgentValue::List(items) => items.iter().try_for_each(|v| check_data(v, depth + 1)),
        AgentValue::Map(items) => items.values().try_for_each(|v| check_data(v, depth + 1)),
        _ => Ok(()),
    }
}

fn check_request(request: &ModelRequest, tenant: Option<&str>) -> Result<(), ProviderError> {
    for metadata in
        std::iter::once(&request.metadata).chain(request.messages.iter().map(|m| &m.metadata))
    {
        if let Some(tenant) = tenant {
            for key in ["tenant", "parrot.tenant_id"] {
                if metadata
                    .get(key)
                    .is_some_and(|v| !matches!(v,AgentValue::Text(t) if t==tenant))
                {
                    return Err(ProviderError::InvalidRequest("tenant mismatch".into()));
                }
            }
        }
        metadata.values().try_for_each(|v| check_data(v, 0))?;
    }
    for part in request.messages.iter().flat_map(|m| &m.parts) {
        if let ContentPart::Data { value, .. } = part {
            check_data(value, 0)?;
        }
    }
    Ok(())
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
            #[cfg(feature = "postgres")]
            receipt: ReceiptBinding::Disabled,
            #[cfg(feature = "native-media")]
            media: None,
            caps: ProviderCapabilities {
                text_input: true,
                text_output: true,
                streaming: true,
                ..Default::default()
            },
        })
    }
    /// Enable Chat Completions function tools for an endpoint known to support them.
    /// The native codec never grants permission to run a tool.
    pub fn with_native_tools(mut self) -> Result<Self, ProviderError> {
        if self.gateway.is_some() {
            return Err(ProviderError::InvalidRequest(
                "gateway already configured".into(),
            ));
        }
        self.caps.tool_calling = true;
        Ok(self)
    }
    #[cfg(feature = "native-media")]
    pub fn with_native_media(mut self, media: NativeMedia) -> Result<Self, ProviderError> {
        if self.gateway.is_some() {
            return Err(ProviderError::InvalidRequest(
                "gateway already configured".into(),
            ));
        }
        media.configure(&mut self.caps);
        self.media = Some(media);
        Ok(self)
    }
    pub fn gateway(
        mut self,
        tenant: &str,
        codec: Arc<dyn GatewayCodec>,
        mut caps: ProviderCapabilities,
    ) -> Result<Self, ProviderError> {
        #[cfg(feature = "native-media")]
        if self.media.is_some() {
            return Err(ProviderError::InvalidRequest(
                "native media already configured".into(),
            ));
        }
        if tenant.trim().is_empty() {
            return Err(ProviderError::InvalidRequest("empty tenant".into()));
        }
        caps.streaming &= codec.stream_codec().is_some();
        self.caps = caps;
        self.gateway = Some((tenant.to_owned(), codec));
        Ok(self)
    }
    #[cfg(feature = "postgres")]
    pub(super) fn require_receipt(mut self) -> Result<Self, ProviderError> {
        if self.gateway.is_none()
            || self.token.is_empty()
            || !self.token.bytes().all(|b| b.is_ascii_graphic())
            || self.url.query().is_some()
            || self.url.fragment().is_some()
            || !self.url.username().is_empty()
            || self.url.password().is_some()
        {
            return Err(ProviderError::InvalidRequest(
                "authenticated gateway required".into(),
            ));
        }
        self.receipt = ReceiptBinding::Required;
        Ok(self)
    }

    #[cfg(feature = "postgres")]
    pub(super) fn bind_receipt(&self, id: String) -> Self {
        Self {
            id: self.id.clone(),
            client: self.client.clone(),
            url: self.url.clone(),
            token: self.token.clone(),
            gateway: self.gateway.clone(),
            caps: self.caps.clone(),
            receipt: ReceiptBinding::Bound(id),
            #[cfg(feature = "native-media")]
            media: None,
        }
    }

    async fn send(
        &self,
        request: &ModelRequest,
        stream: bool,
    ) -> Result<(reqwest::Response, u64), ProviderError> {
        if !self.caps.supports_parts(&request.messages)
            || (!request.tools.is_empty() && !self.caps.tool_calling)
        {
            return Err(ProviderError::UnsupportedCapability("input".into()));
        }
        let bytes = self.input_byte_reservation(request)?;
        let body = if let Some((tenant, codec)) = &self.gateway {
            if stream {
                codec
                    .stream_codec()
                    .ok_or_else(protocol)?
                    .encode_stream(tenant, request)?
            } else {
                codec.encode(tenant, request)?
            }
        } else {
            let mut tools = native_tools::History::new(&request.tools)?;
            let mut messages = vec![];
            for m in &request.messages {
                let mut message = tools.message(m)?;
                #[cfg(feature = "native-media")]
                if let Some(media) = &self.media {
                    if m.parts
                        .iter()
                        .any(|p| !matches!(p, ContentPart::Text { .. } | ContentPart::Data { .. }))
                    {
                        message["content"] = media.encode(m).await?.into();
                        messages.push(message);
                        continue;
                    }
                }
                let mut content = String::new();
                for p in &m.parts {
                    match p {
                        ContentPart::Text { text } => content.push_str(text),
                        ContentPart::Data { value, .. } => content
                            .push_str(&value.to_tagged_json().map_err(|_| protocol())?.to_string()),
                        _ => return Err(ProviderError::UnsupportedCapability("text only".into())),
                    }
                }
                message["content"] = content.into();
                messages.push(message);
            }
            let mut body = json!({"model":request.model,"messages":messages,"stream":stream});
            tools.finish(&mut body)?;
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
        #[cfg(feature = "postgres")]
        match &self.receipt {
            ReceiptBinding::Disabled => {}
            ReceiptBinding::Required => {
                return Err(ProviderError::InvalidRequest(
                    "missing durable reservation".into(),
                ))
            }
            ReceiptBinding::Bound(id) => post = post.header("parrot-receipt-id", id),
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
            200..=299 => Ok((response, bytes)),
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
    fn input_byte_reservation(&self, r: &ModelRequest) -> Result<u64, ProviderError> {
        #[cfg(feature = "native-media")]
        if let Some(media) = &self.media {
            check_request(r, Some(&media.tenant))?;
            return media.admit(r);
        }
        check_request(r, self.gateway.as_ref().map(|(tenant, _)| tenant.as_str()))?;
        Ok(0)
    }
    async fn complete(&self, r: ModelRequest) -> Result<ModelResponse, ProviderError> {
        let (mut response, input_bytes) = self.send(&r, false).await?;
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
        let mut calls = native_tools::Calls::default();
        let text = calls
            .read(&v, false, !r.tools.is_empty())?
            .ok_or_else(protocol)?;
        let mut result = self.response(
            &r,
            text,
            Usage {
                input_bytes,
                ..usage(&v)
            },
        );
        calls.finish(&r, &mut result)?;
        Ok(result)
    }
    async fn stream_into(
        &self,
        r: ModelRequest,
        tx: Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        if !self.caps.streaming {
            return Err(ProviderError::UnsupportedCapability("streaming".into()));
        }
        let (mut response, input_bytes) = tokio::select! {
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
        let mut calls = native_tools::Calls::default();
        let mut received = 0;
        loop {
            let chunk = tokio::select! {_=tx.closed()=>return Err(ProviderError::Cancelled),chunk=response.chunk()=>chunk.map_err(|_|protocol())?.ok_or_else(protocol)?};
            received += chunk.len();
            if received > gateway::MAX_BYTES {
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
                    total.input_bytes = input_bytes;
                    let mut result = self.response(&r, &all, total);
                    for part in calls.finish(&r, &mut result)? {
                        tx.send(ProviderEvent::Delta {
                            request_id: r.request_id.clone(),
                            content: part.into_part(),
                        })
                        .await
                        .map_err(|_| ProviderError::Cancelled)?;
                    }
                    return tx
                        .send(ProviderEvent::Completed(result))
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
                if let Some(text) = calls.read(&v, true, !r.tools.is_empty())? {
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
