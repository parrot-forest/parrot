use parrot_agent_core::{AgentEvent, AgentValue};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const WIRE_VERSION: u16 = 1;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
}

impl<T: Serialize> WireEnvelope<T> {
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        if self.version != WIRE_VERSION {
            return Err(WireError::UnsupportedVersion(self.version));
        }
        if self.request_id.trim().is_empty() {
            return Err(WireError::EmptyRequestId);
        }
        serde_json::to_vec(self).map_err(|error| WireError::Codec(error.to_string()))
    }
}
impl<'de, T: Deserialize<'de>> WireEnvelope<T> {
    pub fn decode(bytes: &'de [u8]) -> Result<Self, WireError> {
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
