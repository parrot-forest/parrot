use super::{codec, protocol, MAX_BODY};
use crate::{McpCapabilities, McpError, McpRequest, McpResponse};
use async_trait::async_trait;
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};

/// Callbacks for untrusted peer messages. Implementations must authorize any
/// sampling or elicitation and respect user consent before returning a result.
#[async_trait]
pub trait McpPeerHandler: Send + Sync {
    /// This ID is also the progress token and may be used to request cancellation.
    fn request_started(&self, _id: &str, _method: &str) {}
    async fn notification(&self, _method: &str, _params: Value) {}
    async fn request(&self, _method: &str, _params: Value) -> Result<Value, McpError> {
        Err(McpError::Unsupported("server request".into()))
    }
}

/// Check authority before each protocol write and peer callback, including
/// work triggered by a prior request. The gateway must also fence the writer
/// at the point of effect. This check cannot revoke bytes already in flight.
#[async_trait]
pub trait McpSessionGuard: Send + Sync {
    async fn check(&self) -> Result<(), McpError>;
}

#[derive(Default)]
pub(super) struct Peer {
    pub handler: Option<Arc<dyn McpPeerHandler>>,
    pub guard: Option<Arc<dyn McpSessionGuard>>,
    next: AtomicU64,
    seen: Mutex<HashSet<String>>,
}

pub(super) struct Call {
    pub id: String,
    pub method: &'static str,
    pub body: Vec<u8>,
    effect: bool,
}

impl Call {
    pub fn lost(&self, error: McpError) -> McpError {
        if self.effect {
            McpError::OutcomeUnknown
        } else {
            error
        }
    }

    pub fn finish(&self, request: &McpRequest, frame: Frame) -> Result<McpResponse, McpError> {
        match frame {
            Frame::Reply { id, result } if id == self.id => match result {
                Ok(value) => codec::decode(request, value).map_err(|e| self.lost(e)),
                // Parse/method/parameter rejection is conclusive. A server failure
                // after starting a write does not prove the write was rolled back.
                Err(code @ (-32700 | -32600 | -32601 | -32602)) => {
                    Err(protocol(&format!("JSON-RPC rejection {code}")))
                }
                Err(code) => Err(self.lost(protocol(&format!("JSON-RPC error {code}")))),
            },
            _ => Err(self.lost(protocol("mismatched response id"))),
        }
    }
}

pub(super) fn encode(value: &Value) -> Result<Vec<u8>, McpError> {
    let bytes = serde_json::to_vec(value).map_err(|_| protocol("invalid JSON-RPC value"))?;
    if bytes.len() > MAX_BODY {
        return Err(protocol("JSON-RPC message too large"));
    }
    Ok(bytes)
}

pub(super) enum Frame {
    Reply {
        id: String,
        result: Result<Value, i64>,
    },
    Incoming {
        id: Option<Value>,
        method: String,
        params: Value,
    },
}

impl Frame {
    /// Server request IDs are independent of the client ID space.
    pub(super) fn notification_owner(&self, issued_progress_token: bool) -> Option<&str> {
        let Self::Incoming {
            id: None,
            method,
            params,
        } = self
        else {
            return None;
        };
        match method.as_str() {
            "notifications/progress" if issued_progress_token => params["progressToken"].as_str(),
            "notifications/cancelled" => params["requestId"].as_str(),
            _ => None,
        }
    }
}

// Preserve absent vs explicit null. Derive rejects duplicate envelope fields.
fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

#[derive(Deserialize)]
struct Envelope {
    jsonrpc: String,
    #[serde(default, deserialize_with = "present")]
    id: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    method: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    params: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    result: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    error: Option<Value>,
}

pub(super) fn parse(bytes: &[u8]) -> Result<Frame, McpError> {
    let msg: Envelope =
        serde_json::from_slice(bytes).map_err(|_| protocol("invalid JSON-RPC envelope"))?;
    if msg.jsonrpc != "2.0" {
        return Err(protocol("invalid JSON-RPC version"));
    }
    match (msg.id, msg.method, msg.params, msg.result, msg.error) {
        (Some(Value::String(id)), None, None, Some(value), None) => Ok(Frame::Reply {
            id,
            result: Ok(value),
        }),
        (Some(Value::String(id)), None, None, None, Some(e))
            if e["message"].is_string() && e["code"].is_i64() =>
        {
            Ok(Frame::Reply {
                id,
                result: Err(e["code"].as_i64().unwrap()),
            })
        }
        (id, Some(Value::String(method)), params, None, None)
            if !method.is_empty()
                && params.as_ref().is_none_or(Value::is_object)
                && id
                    .as_ref()
                    .is_none_or(|i| i.is_i64() || i.as_str().is_some_and(|s| s.len() <= 256)) =>
        {
            Ok(Frame::Incoming {
                id,
                method,
                params: params.unwrap_or_else(|| json!({})),
            })
        }
        _ => Err(protocol("invalid JSON-RPC message")),
    }
}

pub(super) fn admit(
    request: &McpRequest,
    caps: Option<&McpCapabilities>,
    completions: bool,
) -> Result<(), McpError> {
    use McpRequest as Q;
    let caps = caps.ok_or(McpError::NotInitialized)?;
    let supported = match request {
        Q::ToolsList { .. } | Q::ToolsCall { .. } => caps.tools,
        Q::ResourcesList { .. } | Q::ResourcesRead { .. } => caps.resources,
        Q::PromptsList { .. } | Q::PromptsGet { .. } => caps.prompts,
        Q::TasksGet { .. } | Q::TasksCancel { .. } => caps.tasks,
        Q::CompletionComplete { .. } => completions,
        _ => false,
    };
    if !supported {
        return Err(McpError::Unsupported("unnegotiated MCP capability".into()));
    }
    Ok(())
}

impl Peer {
    pub async fn check(&self) -> Result<(), McpError> {
        if let Some(guard) = &self.guard {
            guard.check().await?;
        }
        Ok(())
    }

    pub fn reset(&self) {
        self.seen.lock().unwrap().clear();
    }

    pub fn prepare(&self, request: &McpRequest) -> Result<Call, McpError> {
        if let McpRequest::Initialize { capabilities, .. } = request {
            if (capabilities.sampling || capabilities.elicitation) && self.handler.is_none() {
                return Err(protocol("client capabilities require a peer handler"));
            }
        }
        let (method, mut params) = codec::params(request)?;
        let id = self
            .next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| protocol("request id exhausted"))?
            .to_string();
        if self.handler.is_some() && method != "initialize" {
            params["_meta"] = json!({"progressToken":id});
        }
        let body = encode(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))?;
        Ok(Call {
            id,
            method,
            body,
            effect: request.has_effect(),
        })
    }

    pub fn started(&self, call: &Call) {
        if let Some(handler) = &self.handler {
            handler.request_started(&call.id, call.method);
        }
    }

    pub async fn incoming(
        &self,
        frame: Frame,
        caps: Option<&McpCapabilities>,
    ) -> Result<Option<Value>, McpError> {
        let Frame::Incoming { id, method, params } = frame else {
            return Err(protocol("unexpected reply"));
        };
        self.check().await?;
        let Some(id) = id else {
            if !method.starts_with("notifications/") {
                return Err(protocol("invalid MCP notification"));
            }
            if let Some(handler) = &self.handler {
                handler.notification(&method, params).await;
            }
            return Ok(None);
        };
        {
            let mut seen = self.seen.lock().unwrap();
            if seen.len() >= 16384 || !seen.insert(id.to_string()) {
                return Err(protocol("duplicate or excessive server request id"));
            }
        }
        let allowed = match method.as_str() {
            "sampling/createMessage" => caps.is_some_and(|c| c.sampling),
            "elicitation/create" => caps.is_some_and(|c| c.elicitation),
            _ => false,
        };
        let reply = match (&self.handler, method.as_str()) {
            (_, "ping") => Ok(json!({})),
            (Some(h), _) if allowed => h.request(&method, params).await,
            _ => Err(McpError::Unsupported(method)),
        };
        let mut msg = json!({"jsonrpc":"2.0","id":id});
        match reply {
            Ok(value) if value.is_object() => msg["result"] = value,
            Err(McpError::Unsupported(_)) => {
                msg["error"] = json!({"code":-32601,"message":"Method not found"})
            }
            _ => msg["error"] = json!({"code":-32603,"message":"Client request failed"}),
        }
        Ok(Some(msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ambiguous_frames_and_invalid_projections_are_rejected() {
        for msg in [
            r#"{"jsonrpc":"2.0","id":"1","id":"2","result":{}}"#,
            r#"{"jsonrpc":"2.0","id":"1","result":{},"error":null}"#,
            r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","id":"1","error":{"code":"bad","message":"x"}}"#,
        ] {
            assert!(parse(msg.as_bytes()).is_err());
        }
        let peer = Peer::default();
        assert!(peer
            .prepare(&McpRequest::Initialize {
                protocol_version: "1".into(),
                capabilities: McpCapabilities {
                    sampling: true,
                    ..Default::default()
                }
            })
            .is_err());
        let call = McpRequest::ToolsCall {
            name: "tool".into(),
            arguments: parrot_agent_core::AgentValue::Bytes(vec![1]),
        };
        assert!(peer.prepare(&call).is_err());
        for result in [
            json!({"content":[],"structuredContent":[]}),
            json!({"content":[{"type":"image","mimeType":"audio/wav","data":"AQ=="}]}),
            json!({"content":[{"type":"resource","resource":{"uri":"x","blob":"AQ==","text":"bad"}}]}),
        ] {
            assert!(codec::decode(&call, result).is_err());
        }
        let request = McpRequest::TasksCancel {
            task_id: "1".into(),
        };
        let call = peer.prepare(&request).unwrap();
        let frame = Frame::Reply {
            id: call.id.clone(),
            result: Ok(json!({"taskId":"2","status":"cancelled"})),
        };
        assert_eq!(call.finish(&request, frame), Err(McpError::OutcomeUnknown));
    }

    #[tokio::test]
    async fn duplicate_server_request_does_not_reenter_handler() {
        let peer = Peer::default();
        let frame = || parse(br#"{"jsonrpc":"2.0","method":"ping","id":7}"#).unwrap();
        assert!(peer.incoming(frame(), None).await.unwrap().is_some());
        assert!(peer.incoming(frame(), None).await.is_err());
    }
}
