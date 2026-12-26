//! JSON-RPC transports share one set of codecs and peer admission rules.
mod codec;
mod rpc;
mod sse;
mod stdio;
pub use stdio::JsonRpcStdioTransport;

use crate::{
    HttpTransport, McpCapabilities, McpError, McpNotification, McpRequest, McpResponse,
    McpTransport,
};
use async_trait::async_trait;
use reqwest::{Method, RequestBuilder, Response, StatusCode};
pub use rpc::McpPeerHandler;
use rpc::{Call, Frame, Peer};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::{sync::RwLock, time::timeout};

const MAX_BODY: usize = 8 * 1024 * 1024;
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
    peer: Peer,
    session: RwLock<Option<Binding>>,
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
            peer: Peer::default(),
            session: RwLock::new(None),
            limit: Duration::from_secs(30),
        })
    }

    pub fn with_handler(mut self, handler: Arc<dyn McpPeerHandler>) -> Self {
        self.peer.handler = Some(handler);
        self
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
        if let Some(binding) = binding {
            builder = builder.header(VERSION, &binding.version);
            if let Some(id) = &binding.id {
                builder = builder.header(SESSION, id);
            }
        }
        builder
    }

    async fn post(&self, binding: Option<&Binding>, body: Vec<u8>) -> Result<Response, McpError> {
        self.builder(Method::POST, binding)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await
            .map_err(|_| McpError::Disconnected)
    }

    async fn one_way(&self, binding: &Binding, value: Value) -> Result<(), McpError> {
        let response = self.post(Some(binding), rpc::encode(&value)?).await?;
        if response.status() != StatusCode::ACCEPTED {
            return Err(protocol("MCP POST not acknowledged"));
        }
        Ok(())
    }

    async fn read(&self, mut response: Response, binding: &Binding) -> Result<Frame, McpError> {
        let mut cursor = None;
        let mut total = 0;
        for attempt in 0..=1 {
            if response.status() != StatusCode::OK {
                return Err(protocol("unexpected MCP HTTP status"));
            }
            if let Some(id) = session_id(&response)? {
                if Some(&id) != binding.id.as_ref() {
                    return Err(protocol("session changed during request"));
                }
            }
            let mime = response
                .headers()
                .get("Content-Type")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.split(';').next())
                .unwrap_or("")
                .trim();
            if attempt == 0 && mime.eq_ignore_ascii_case("application/json") {
                let mut body = Vec::new();
                while let Some(chunk) =
                    response.chunk().await.map_err(|_| McpError::Disconnected)?
                {
                    if chunk.len() > MAX_BODY - body.len() {
                        return Err(protocol("MCP response too large"));
                    }
                    body.extend_from_slice(&chunk);
                }
                return rpc::parse(&body);
            }
            if !mime.eq_ignore_ascii_case("text/event-stream") {
                return Err(protocol("unsupported MCP content type"));
            }
            let mut decoder = sse::Decoder::default();
            while let Ok(Some(chunk)) = response.chunk().await {
                for &byte in &chunk {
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
                        continue;
                    }
                    let frame = rpc::parse(event.data.as_bytes())?;
                    if matches!(frame, Frame::Reply { .. }) {
                        return Ok(frame);
                    }
                    if let Some(reply) = self.peer.incoming(frame, binding.caps.as_ref()).await? {
                        self.one_way(binding, reply).await?;
                    }
                }
            }
            let Some(id) = cursor.as_ref().filter(|id| attempt == 0 && visible(id)) else {
                return Err(McpError::Disconnected);
            };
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
        *guard = None;
        self.peer.reset();
        self.peer.started(&call);
        let response = self.post(None, call.body.clone()).await?;
        let mut binding = Binding {
            version: version.into(),
            id: session_id(&response)?,
            caps: None,
            completions: false,
        };
        let frame = self.read(response, &binding).await?;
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
        self.peer.started(&call);
        let body = std::mem::take(&mut call.body);
        let frame = timeout(self.limit, async {
            let response = self.post(Some(binding), body).await?;
            self.read(response, binding).await
        })
        .await
        .unwrap_or(Err(McpError::Disconnected))
        .map_err(|e| call.lost(e))?;
        call.finish(&request, frame)
    }

    async fn notify(&self, n: McpNotification) -> Result<(), McpError> {
        let guard = self.session.read().await;
        let binding = guard.as_ref().ok_or(McpError::NotInitialized)?;
        timeout(self.limit, self.one_way(binding, codec::notification(n)?))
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
            let response = timeout(
                self.limit,
                self.builder(Method::DELETE, Some(&binding)).send(),
            )
            .await
            .map_err(|_| McpError::Disconnected)?
            .map_err(|_| McpError::Disconnected)?;
            if !response.status().is_success()
                && response.status() != StatusCode::METHOD_NOT_ALLOWED
            {
                return Err(protocol("MCP session termination failed"));
            }
        }
        Ok(())
    }
}
