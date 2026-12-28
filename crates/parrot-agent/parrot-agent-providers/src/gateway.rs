use super::*;
use serde_json::{json, Value};
use tokio::sync::mpsc::Sender;

pub(super) const MIME: &str = "application/x-ndjson";
pub(super) const MAX_BYTES: usize = 8 * 1024 * 1024;

/// One NDJSON record. Sequence numbers start at zero and include usage records.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayFrame {
    pub tenant: String,
    pub provider_id: String,
    pub request_id: String,
    pub sequence: u64,
    pub event: ProviderEvent,
}

/// An optional NDJSON codec. Do not reconstruct identity from caller input.
pub trait GatewayStreamCodec: Send + Sync {
    fn encode_stream(&self, tenant: &str, request: &ModelRequest) -> Result<Value, ProviderError>;
    fn decode_line(&self, bytes: &[u8]) -> Result<GatewayFrame, ProviderError>;
}

/// Explicitly enables the reference NDJSON protocol alongside unary JSON.
pub struct JsonLinesGateway;

impl GatewayCodec for JsonLinesGateway {
    fn stream_codec(&self) -> Option<&dyn GatewayStreamCodec> {
        Some(self)
    }

    fn encode(&self, tenant: &str, request: &ModelRequest) -> Result<Value, ProviderError> {
        JsonGateway.encode(tenant, request)
    }

    fn decode(&self, body: Value) -> Result<ModelResponse, ProviderError> {
        JsonGateway.decode(body)
    }
}

impl GatewayStreamCodec for JsonLinesGateway {
    fn encode_stream(&self, tenant: &str, request: &ModelRequest) -> Result<Value, ProviderError> {
        Ok(json!({"tenant": tenant, "request": request, "stream": true}))
    }

    fn decode_line(&self, bytes: &[u8]) -> Result<GatewayFrame, ProviderError> {
        serde_json::from_slice(bytes).map_err(|_| invalid())
    }
}

fn invalid() -> ProviderError {
    ProviderError::Protocol("invalid gateway stream".into())
}

fn advance(used: &mut Usage, next: &Usage) -> Result<(), ProviderError> {
    if next.input_tokens < used.input_tokens
        || next.output_tokens < used.output_tokens
        || next.input_bytes < used.input_bytes
        || next.output_bytes < used.output_bytes
        || next.estimated_cost_micros < used.estimated_cost_micros
    {
        return Err(invalid());
    }
    *used = next.clone();
    Ok(())
}

pub(super) fn validate_event(
    event: &ProviderEvent,
    provider: &str,
    request: &str,
    used: &mut Usage,
) -> Result<(), ProviderError> {
    match event {
        ProviderEvent::Delta {
            request_id,
            content,
        } if request_id == request => content
            .validate(Default::default())
            .map_err(|_| invalid())?,
        ProviderEvent::Usage(usage) => advance(used, usage)?,
        ProviderEvent::Completed(reply)
            if reply.request_id == request && reply.provider_id == provider =>
        {
            reply
                .message
                .validate(Default::default())
                .map_err(|_| invalid())?;
            if let Some(value) = &reply.structured {
                value.validate(Default::default()).map_err(|_| invalid())?;
            }
            advance(used, &reply.usage)?;
        }
        _ => return Err(invalid()),
    }
    Ok(())
}

pub(super) async fn receive(
    mut response: reqwest::Response,
    codec: &dyn GatewayStreamCodec,
    tenant: &str,
    provider: &str,
    request: &str,
    tx: Sender<ProviderEvent>,
) -> Result<(), ProviderError> {
    let mut types = response.headers().get_all("content-type").iter();
    let mime = types
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(';').next())
        .map(str::trim);
    if !mime.is_some_and(|s| s.eq_ignore_ascii_case(MIME))
        || types.next().is_some()
        || response
            .content_length()
            .is_some_and(|n| n > MAX_BYTES as u64)
    {
        return Err(invalid());
    }
    let mut remaining = MAX_BYTES;
    let mut line = Vec::new();
    let mut sequence = 0;
    let mut used = Usage::default();
    let mut terminal = None;
    loop {
        let chunk = tokio::select! {
            biased;
            _ = tx.closed() => return Err(ProviderError::Cancelled),
            chunk = response.chunk() => chunk.map_err(|_| invalid())?,
        };
        let Some(chunk) = chunk else { break };
        remaining = remaining.checked_sub(chunk.len()).ok_or_else(invalid)?;
        for bytes in chunk.split_inclusive(|b| *b == b'\n') {
            if terminal.is_some() {
                return Err(invalid());
            }
            line.extend_from_slice(bytes);
            let Some(record) = line.strip_suffix(b"\n") else {
                continue;
            };
            let record = record.strip_suffix(b"\r").unwrap_or(record);
            // A decoder cannot certify non-dispatch after the HTTP response.
            let frame = codec.decode_line(record).map_err(|_| invalid())?;
            line.clear();
            if frame.tenant != tenant
                || frame.request_id != request
                || frame.provider_id != provider
                || frame.sequence != sequence
            {
                return Err(invalid());
            }
            sequence += 1;
            validate_event(&frame.event, provider, request, &mut used)?;
            if matches!(frame.event, ProviderEvent::Completed(_)) {
                // Do not expose a terminal response before a clean HTTP end.
                terminal = Some(frame.event);
                continue;
            }
            tx.send(frame.event)
                .await
                .map_err(|_| ProviderError::Cancelled)?;
        }
    }
    if !line.is_empty() {
        return Err(invalid());
    }
    tx.send(terminal.ok_or_else(invalid)?)
        .await
        .map_err(|_| ProviderError::Cancelled)
}
