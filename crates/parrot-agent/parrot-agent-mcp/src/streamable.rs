//! JSON-RPC transports share one set of codecs and peer admission rules.
mod codec;
mod rpc;
mod sse;
mod stdio;
pub use stdio::JsonRpcStdioTransport;

use crate::{
    discard_body, metering::Owner, read_body_for, HttpTransport, McpCapabilities, McpError,
    McpNotification, McpRequest, McpResponse, McpSessionMeter, McpTransport,
};
use async_trait::async_trait;
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use rpc::{Call, Frame, Peer};
pub use rpc::{McpPeerHandler, McpSessionGuard};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::{sync::RwLock, time::timeout};

pub(super) const MAX_BODY: usize = 8 * 1024 * 1024;
const SESSION: &str = "Mcp-Session-Id";
const VERSION: &str = "MCP-Protocol-Version";

fn protocol(msg: &str) -> McpError {
    McpError::Protocol(msg.to_owned())
}
fn visible(s: &str) -> bool {
    !s.is_empty() && s.len() <= 1024 && s.bytes().all(|b| b.is_ascii_graphic())
}

struct Binding {
    version: String,
    id: Option<String>,
    caps: Option<McpCapabilities>,
    completions: bool,
}

/// JSON-RPC MCP over HTTP. Each POST consumes its own response stream.
/// A broken stream with a cursor can be resumed once by GET, never by
/// reissuing the original operation. Use one transport per logical session.
pub struct StreamableHttpTransport {
    http: HttpTransport,
    receipt_id: Option<String>,
    peer: Peer,
    session: RwLock<Option<Binding>>,
    meter: Option<McpSessionMeter>,
    limit: Duration,
}

impl StreamableHttpTransport {
    pub fn new(endpoint: &str, token: Option<String>) -> Result<Self, McpError> {
        if token
            .as_deref()
            .is_some_and(|t| t.is_empty() || !t.bytes().all(|b| b.is_ascii_graphic()))
        {
            return Err(protocol("invalid bearer credential"));
        }
        Ok(Self {
            http: HttpTransport::new(endpoint, token)?,
            receipt_id: None,
            peer: Peer::default(),
            session: RwLock::new(None),
            meter: None,
            limit: Duration::from_secs(30),
        })
    }

    pub fn with_handler(mut self, handler: Arc<dyn McpPeerHandler>) -> Self {
        self.peer.handler = Some(handler);
        self
    }

    /// Recheck authority for each outgoing exchange and inbound callback.
    pub fn with_session_guard(mut self, guard: Arc<dyn McpSessionGuard>) -> Self {
        self.peer.guard = Some(guard);
        self
    }

    /// Use only for a trusted billing gateway. The identifier is scoped to a
    /// single logical connection, not an individual JSON-RPC method.
    pub fn with_receipt_id(mut self, id: String) -> Result<Self, McpError> {
        if self.receipt_id.is_some()
            || self.http.token.is_none()
            || self.http.endpoint.query().is_some()
            || self.session.get_mut().is_some()
            || id.len() != 64
            || !id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(protocol("invalid MCP receipt binding"));
        }
        self.receipt_id = Some(id);
        Ok(self)
    }

    /// Bill unsolicited server traffic and unscoped requests to this session.
    pub fn with_session_meter(mut self, meter: McpSessionMeter) -> Self {
        self.meter = Some(meter);
        self
    }

    fn owner(&self) -> Result<Owner, McpError> {
        Owner::session(&self.meter).charge(0, false)?;
        Ok(Owner::current(&self.meter))
    }

    pub fn with_timeout(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    fn builder(&self, method: Method, binding: Option<&Binding>) -> RequestBuilder {
        let accept = if method == Method::GET {
            "text/event-stream"
        } else {
            "application/json, text/event-stream"
        };
        let mut builder = self
            .http
            .client
            .request(method, self.http.endpoint.clone())
            .header("Accept", accept);
        if let Some(token) = &self.http.token {
            builder = builder.bearer_auth(token);
        }
        if let Some(id) = &self.receipt_id {
            builder = builder.header("parrot-receipt-id", id);
        }
        if let Some(binding) = binding {
            builder = builder.header(VERSION, &binding.version);
            if let Some(id) = &binding.id {
                builder = builder.header(SESSION, id);
            }
        }
        builder
    }

    async fn before_send(&self, owner: &Owner) -> Result<(), McpError> {
        self.peer.check().await?;
        owner.check_active(&self.meter)
    }

    async fn post_reserved(
        &self,
        binding: Option<&Binding>,
        body: Vec<u8>,
    ) -> Result<Response, McpError> {
        self.builder(Method::POST, binding)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await
            .map_err(|_| McpError::Disconnected)
    }

    async fn one_way(
        &self,
        binding: &Binding,
        value: Value,
        owner: &Owner,
        first: bool,
    ) -> Result<(), McpError> {
        let body = rpc::encode(&value)?;
        owner.charge(body.len(), first)?;
        self.before_send(owner).await?;
        let response = self.post_reserved(Some(binding), body).await?;
        let status = response.status();
        discard_body(response, owner).await?;
        if status != StatusCode::ACCEPTED {
            return Err(protocol("MCP POST not acknowledged"));
        }
        Ok(())
    }

    async fn read(
        &self,
        mut response: Response,
        binding: &Binding,
        call: &Call,
        owner: &Owner,
    ) -> Result<Frame, McpError> {
        let mut cursor = None;
        let mut total = 0;
        for attempt in 0..=1 {
            if response.status() != StatusCode::OK {
                discard_body(response, owner).await?;
                return Err(protocol("unexpected MCP HTTP status"));
            }
            match session_id(&response) {
                Err(error) => {
                    discard_body(response, owner).await?;
                    return Err(error);
                }
                Ok(Some(id)) if Some(&id) != binding.id.as_ref() => {
                    discard_body(response, owner).await?;
                    return Err(protocol("session changed during request"));
                }
                _ => {}
            }
            let mime = response
                .headers()
                .get("Content-Type")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.split(';').next())
                .unwrap_or("")
                .trim();
            if attempt == 0 && mime.eq_ignore_ascii_case("application/json") {
                return rpc::parse(&read_body_for(response, owner).await?);
            }
            if !mime.eq_ignore_ascii_case("text/event-stream") {
                discard_body(response, owner).await?;
                return Err(protocol("unsupported MCP content type"));
            }
            let mut decoder = sse::Decoder::default();
            let mut charges = sse::Accounting::new(owner, self.meter.is_some());
            while let Ok(Some(chunk)) = response.chunk().await {
                charges.received(chunk.len())?;
                for &byte in &chunk {
                    charges.advance(byte)?;
                    total += 1;
                    if total > MAX_BODY {
                        return Err(protocol("MCP response stream too large"));
                    }
                    let Some(event) = decoder.push(byte)? else {
                        continue;
                    };
                    if let Some(id) = event.id {
                        cursor = Some(id).filter(|s| !s.is_empty());
                    }
                    if event.data.is_empty() {
                        charges.assign(owner, false, byte)?;
                        continue;
                    }
                    let frame = rpc::parse(event.data.as_bytes())?;
                    if matches!(frame, Frame::Reply { .. }) {
                        charges.finish()?;
                        return Ok(frame);
                    }
                    let issued_progress_token =
                        self.peer.handler.is_some() && call.method != "initialize";
                    let shared = self.meter.is_some()
                        && frame.notification_owner(issued_progress_token) != Some(&call.id);
                    let target = if shared {
                        Owner::session(&self.meter)
                    } else {
                        owner.clone()
                    };
                    charges.assign(&target, shared, byte)?;
                    self.before_send(&target).await?;
                    if let Some(reply) = target
                        .scope(self.peer.incoming(frame, binding.caps.as_ref()))
                        .await?
                    {
                        self.one_way(binding, reply, &target, false).await?;
                    }
                }
            }
            charges.finish()?;
            let Some(id) = cursor.as_ref().filter(|id| attempt == 0 && visible(id)) else {
                return Err(McpError::Disconnected);
            };
            if matches!(owner, Owner::Run(_)) {
                crate::reserve_request()?;
            } else {
                owner.charge(0, true)?;
            }
            self.before_send(owner).await?;
            response = self
                .builder(Method::GET, Some(binding))
                .header("Last-Event-ID", id)
                .send()
                .await
                .map_err(|_| McpError::Disconnected)?;
        }
        Err(McpError::Disconnected)
    }

    async fn initialize(
        &self,
        request: &McpRequest,
        call: Call,
        version: &str,
    ) -> Result<McpResponse, McpError> {
        if !visible(version) {
            return Err(protocol("invalid protocol version"));
        }
        let mut guard = self.session.write().await;
        let owner = self.owner()?;
        owner.charge(call.body.len(), true)?;
        *guard = None;
        self.peer.reset();
        self.peer.started(&call);
        self.before_send(&owner).await?;
        let response = self.post_reserved(None, call.body.clone()).await?;
        let id = match session_id(&response) {
            Ok(id) => id,
            Err(error) => {
                discard_body(response, &owner).await?;
                return Err(error);
            }
        };
        let mut binding = Binding {
            version: version.into(),
            id,
            caps: None,
            completions: false,
        };
        let frame = self.read(response, &binding, &call, &owner).await?;
        if let Frame::Reply { result: Ok(v), .. } = &frame {
            binding.completions = v["capabilities"]["completions"].is_object();
        }
        let result = call.finish(request, frame)?;
        if let McpResponse::Initialized { capabilities, .. } = &result {
            binding.caps = Some(capabilities.clone());
        }
        self.one_way(
            &binding,
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            &owner,
            false,
        )
        .await?;
        *guard = Some(binding);
        Ok(result)
    }
}

fn session_id(response: &Response) -> Result<Option<String>, McpError> {
    let mut values = response.headers().get_all(SESSION).iter();
    let Some(id) = values.next() else {
        return Ok(None);
    };
    let id = id.to_str().map_err(|_| protocol("invalid session id"))?;
    if values.next().is_some() || !visible(id) {
        return Err(protocol("invalid session id"));
    }
    Ok(Some(id.into()))
}

#[async_trait]
impl McpTransport for StreamableHttpTransport {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        let mut call = self.peer.prepare(&request)?;
        if let McpRequest::Initialize {
            protocol_version, ..
        } = &request
        {
            return timeout(
                self.limit,
                self.initialize(&request, call, protocol_version),
            )
            .await
            .map_err(|_| McpError::Disconnected)?;
        }
        let guard = self.session.read().await;
        let binding = guard.as_ref().ok_or(McpError::NotInitialized)?;
        rpc::admit(&request, binding.caps.as_ref(), binding.completions)?;
        let owner = self.owner()?;
        owner.charge(call.body.len(), true)?;
        self.peer.started(&call);
        let body = std::mem::take(&mut call.body);
        let frame = timeout(self.limit, async {
            self.before_send(&owner).await?;
            let response = self
                .post_reserved(Some(binding), body)
                .await
                .map_err(|e| call.lost(e))?;
            self.read(response, binding, &call, &owner)
                .await
                .map_err(|e| call.lost(e))
        })
        .await
        .unwrap_or_else(|_| Err(call.lost(McpError::Disconnected)))?;
        call.finish(&request, frame)
    }

    async fn notify(&self, n: McpNotification) -> Result<(), McpError> {
        let guard = self.session.read().await;
        let binding = guard.as_ref().ok_or(McpError::NotInitialized)?;
        timeout(
            self.limit,
            self.one_way(binding, codec::notification(n)?, &self.owner()?, true),
        )
        .await
        .map_err(|_| McpError::Disconnected)?
    }

    async fn reconnect(&self) -> Result<(), McpError> {
        // reqwest opens a fresh connection on demand. Retain the session for
        // bounded read retries. Explicit initialize replaces it atomically.
        Ok(())
    }

    async fn close(&self) -> Result<(), McpError> {
        let Some(binding) = self.session.write().await.take() else {
            return Ok(());
        };
        if binding.id.is_some() {
            let owner = Owner::current(&self.meter);
            let status = timeout(self.limit, async {
                self.before_send(&owner).await?;
                let response = self
                    .builder(Method::DELETE, Some(&binding))
                    .send()
                    .await
                    .map_err(|_| McpError::Disconnected)?;
                let status = response.status();
                discard_body(response, &owner).await?;
                Ok::<_, McpError>(status)
            })
            .await
            .map_err(|_| McpError::Disconnected)??;
            if !status.is_success() && status != StatusCode::METHOD_NOT_ALLOWED {
                return Err(protocol("MCP session termination failed"));
            }
        }
        Ok(())
    }
}
