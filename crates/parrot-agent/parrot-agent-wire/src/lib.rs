use parrot_agent_core::{AgentEvent, AgentValue};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const WIRE_VERSION: u16 = 1;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireEnvelope<T> {
    pub version: u16,
    pub request_id: String,
    pub run_id: Option<String>,
    pub kind: String,
    pub payload: T,
    pub metadata: std::collections::BTreeMap<String, AgentValue>,
}

#[derive(Debug, Error)]
pub enum WireError {
    #[error("unsupported wire version {0}")]
    UnsupportedVersion(u16),
    #[error("wire codec error: {0}")]
    Codec(String),
    #[error("wire request id is empty")]
    EmptyRequestId,
    #[error("payload size limit exceeded")]
    TooLarge,
    #[error("wire kind denied")]
    Denied,
}

impl<T: Serialize> WireEnvelope<T> {
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        if self.version != WIRE_VERSION {
            return Err(WireError::UnsupportedVersion(self.version));
        }
        if self.request_id.trim().is_empty() {
            return Err(WireError::EmptyRequestId);
        }
        let bytes =
            serde_json::to_vec(self).map_err(|error| WireError::Codec(error.to_string()))?;
        if bytes.len() > MAX_PAYLOAD {
            return Err(WireError::TooLarge);
        }
        Ok(bytes)
    }
}
impl<'de, T: Deserialize<'de>> WireEnvelope<T> {
    pub fn decode(bytes: &'de [u8]) -> Result<Self, WireError> {
        if bytes.len() > MAX_PAYLOAD {
            return Err(WireError::TooLarge);
        }
        let envelope: Self =
            serde_json::from_slice(bytes).map_err(|error| WireError::Codec(error.to_string()))?;
        if envelope.version != WIRE_VERSION {
            return Err(WireError::UnsupportedVersion(envelope.version));
        }
        if envelope.request_id.trim().is_empty() {
            return Err(WireError::EmptyRequestId);
        }
        Ok(envelope)
    }
}

pub type EventEnvelope = WireEnvelope<AgentEvent>;
pub type ValueEnvelope = WireEnvelope<AgentValue>;

pub const MAX_PAYLOAD: usize = 8 * 1024 * 1024;
pub fn negotiate(versions: &[u16]) -> Result<u16, WireError> {
    versions
        .iter()
        .copied()
        .find(|v| *v == WIRE_VERSION)
        .ok_or(WireError::UnsupportedVersion(
            versions.first().copied().unwrap_or_default(),
        ))
}

/// The authenticated transport supplies this policy. Envelope metadata does not grant rights.
pub struct WirePolicy {
    pub allowed_kinds: std::collections::BTreeSet<String>,
    pub max_bytes: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Incoming {
    Value(ValueEnvelope),
    Event(EventEnvelope),
    Message(WireEnvelope<parrot_agent_core::ChatMessage>),
}

impl WirePolicy {
    pub fn decode(&self, bytes: &[u8]) -> Result<Incoming, WireError> {
        if bytes.len() > self.max_bytes.min(MAX_PAYLOAD) {
            return Err(WireError::TooLarge);
        }
        let e = WireEnvelope::<serde_json::Value>::decode(bytes)?;
        if !self.allowed_kinds.contains(&e.kind) {
            return Err(WireError::Denied);
        }
        for v in e.metadata.values() {
            v.validate(Default::default())
                .map_err(|e| WireError::Codec(e.to_string()))?;
        }
        match e.kind.as_str() {
            "value" => {
                let decoded = ValueEnvelope::decode(bytes)?;
                decoded
                    .payload
                    .validate(Default::default())
                    .map_err(|e| WireError::Codec(e.to_string()))?;
                Ok(Incoming::Value(decoded))
            }
            "event" => {
                let event = EventEnvelope::decode(bytes)?;
                if event.run_id.as_deref() != Some(event.payload.identity().0) {
                    return Err(WireError::Denied);
                }
                Ok(Incoming::Event(event))
            }
            "message" => {
                let message = WireEnvelope::<parrot_agent_core::ChatMessage>::decode(bytes)?;
                message
                    .payload
                    .validate(Default::default())
                    .map_err(|e| WireError::Codec(e.to_string()))?;
                Ok(Incoming::Message(message))
            }
            _ => Err(WireError::Denied),
        }
    }
}
