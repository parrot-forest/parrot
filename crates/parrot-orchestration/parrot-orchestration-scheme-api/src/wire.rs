//! Bounded binary framing. Metadata is untrusted until checked against
//! authenticated host policy. The payload digest detects corruption only.

use parrot_orchestration_core::{BudgetSnapshot, CapabilitySet, TraceContext};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const SCHEME_PROTOCOL_VERSION: u16 = 2;
pub const ENCODING: &str = "parrot-sexpr-1.0+datum";
pub const MAX_PAYLOAD: usize = (1 << 20) - 28;
pub const MAX_HEADER: usize = 64 * 1024;
const PREFIX: usize = 6;
const DIGEST: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SchemeMessageKind {
    Invoke,
    Run,
    Cancel,
    Observe,
    Event,
    Pause,
    Resume,
    Resolve,
    Reply,
    OutcomeUnknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemeHeader {
    pub encoding: String,
    pub request_id: String,
    pub message_type: SchemeMessageKind,
    pub application_id: String,
    pub tenant_id: String,
    pub run_id: Option<String>,
    pub node_id: Option<String>,
    pub flow_version: u64,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    pub capabilities: CapabilitySet,
    pub budget: BudgetSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemeWireEnvelope {
    pub protocol_version: u16,
    pub header: SchemeHeader,
    pub payload_digest: [u8; DIGEST],
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    #[error("unsupported Scheme protocol version")]
    ProtocolVersion,
    #[error("unsupported Scheme encoding")]
    Encoding,
    #[error("invalid Scheme envelope identity")]
    Identity,
    #[error("unexpected flow version")]
    FlowVersion,
    #[error("invalid Scheme budget")]
    Budget,
    #[error("malformed or oversized Scheme frame header")]
    Header,
    #[error("empty or oversized Scheme payload")]
    PayloadSize,
    #[error("Scheme payload digest mismatch")]
    Digest,
}

impl SchemeHeader {
    fn validate(&self, expected_flow: u64, len: usize) -> Result<(), WireError> {
        if self.encoding != ENCODING {
            return Err(WireError::Encoding);
        }
        if self.flow_version == 0 || self.flow_version != expected_flow {
            return Err(WireError::FlowVersion);
        }
        if [&self.request_id, &self.tenant_id, &self.application_id]
            .into_iter()
            .chain(self.run_id.iter())
            .chain(self.node_id.iter())
            .chain(self.capabilities.names.iter())
            .any(|id| id.trim().is_empty())
            || (self.run_id.is_none()
                && !matches!(
                    self.message_type,
                    SchemeMessageKind::Invoke | SchemeMessageKind::Run
                ))
        {
            return Err(WireError::Identity);
        }
        if !(1..=MAX_PAYLOAD).contains(&len) {
            return Err(WireError::PayloadSize);
        }
        let b = &self.budget;
        if b.max_steps == 0
            || b.consumed_steps > b.max_steps
            || b.max_wall_time_ms == 0
            || b.consumed_wall_time_ms > b.max_wall_time_ms
            || b.max_concurrency == 0
            || b.active_concurrency > b.max_concurrency
            || b.consumed_bytes > b.max_bytes
            || len as u64 > b.max_bytes - b.consumed_bytes
            || b.consumed_external_calls > b.max_external_calls
            || b.consumed_cost_micros > b.max_cost_micros
        {
            return Err(WireError::Budget);
        }
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut header = Vec::new();
        let mut writer = LimitedHeader(&mut header);
        bincode::serde::encode_into_std_write(self, &mut writer, bincode::config::standard())
            .map_err(|_| WireError::Header)?;
        Ok(header)
    }
}

struct LimitedHeader<'a>(&'a mut Vec<u8>);

impl std::io::Write for LimitedHeader<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_HEADER - self.0.len() {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SchemeWireEnvelope {
    pub fn new(header: SchemeHeader, payload: Vec<u8>) -> Result<Self, WireError> {
        header.validate(header.flow_version, payload.len())?;
        header.encode()?;
        Ok(Self {
            protocol_version: SCHEME_PROTOCOL_VERSION,
            header,
            payload_digest: Sha256::digest(&payload).into(),
            payload,
        })
    }

    /// Layout: big-endian protocol u16, big-endian header length u32,
    /// standard bincode metadata, SHA-256, then exactly one opaque payload.
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        if self.protocol_version != SCHEME_PROTOCOL_VERSION {
            return Err(WireError::ProtocolVersion);
        }
        self.header
            .validate(self.header.flow_version, self.payload.len())?;
        if self.payload_digest != <[u8; DIGEST]>::from(Sha256::digest(&self.payload)) {
            return Err(WireError::Digest);
        }
        let header = self.header.encode()?;
        let mut frame = Vec::with_capacity(PREFIX + header.len() + DIGEST + self.payload.len());
        frame.extend_from_slice(&self.protocol_version.to_be_bytes());
        frame.extend_from_slice(&(header.len() as u32).to_be_bytes());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&self.payload_digest);
        frame.extend_from_slice(&self.payload);
        Ok(frame)
    }

    /// Use the version from the admitted deployment, never from the sender.
    pub fn decode(frame: &[u8], expected_flow: u64) -> Result<Self, WireError> {
        let [a, b, c, d, e, f, rest @ ..] = frame else {
            return Err(WireError::Header);
        };
        let protocol_version = u16::from_be_bytes([*a, *b]);
        if protocol_version != SCHEME_PROTOCOL_VERSION {
            return Err(WireError::ProtocolVersion);
        }
        let size = u32::from_be_bytes([*c, *d, *e, *f]) as usize;
        if size > MAX_HEADER || rest.len() < size + DIGEST {
            return Err(WireError::Header);
        }
        let (metadata, body) = rest.split_at(size);
        let (digest, payload) = body.split_at(DIGEST);
        if !(1..=MAX_PAYLOAD).contains(&payload.len()) {
            return Err(WireError::PayloadSize);
        }
        let (header, used): (SchemeHeader, _) = bincode::serde::decode_from_slice(
            metadata,
            bincode::config::standard().with_limit::<MAX_HEADER>(),
        )
        .map_err(|_| WireError::Header)?;
        if used != size || header.encode()? != metadata {
            return Err(WireError::Header);
        }
        header.validate(expected_flow, payload.len())?;
        let payload_digest: [u8; DIGEST] = Sha256::digest(payload).into();
        if digest != payload_digest {
            return Err(WireError::Digest);
        }
        Ok(Self {
            protocol_version,
            header,
            payload_digest,
            payload: payload.to_vec(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header() -> SchemeHeader {
        SchemeHeader {
            encoding: ENCODING.into(),
            request_id: "req".into(),
            message_type: SchemeMessageKind::Invoke,
            application_id: "orders".into(),
            tenant_id: "acme".into(),
            run_id: Some("run".into()),
            node_id: Some("node".into()),
            flow_version: 7,
            trace: TraceContext::default(),
            deadline_unix_ms: Some(123),
            capabilities: CapabilitySet::default().grant("read"),
            budget: BudgetSnapshot::new(4, 500),
        }
    }

    #[test]
    fn capability_binary_preserves_legacy_layout_and_prevents_policy_downgrade() {
        use parrot_orchestration_core::{CapabilityGrant, CapabilityPolicy};
        #[derive(Serialize, Deserialize)]
        struct Old {
            names: std::collections::BTreeSet<String>,
        }
        let mut h = header();
        let legacy = Old {
            names: h.capabilities.names.clone(),
        };
        let config = bincode::config::standard();
        let bytes = bincode::serde::encode_to_vec(&legacy, config).unwrap();
        assert_eq!(
            bytes,
            bincode::serde::encode_to_vec(&h.capabilities, config).unwrap()
        );
        assert_eq!(
            bincode::serde::decode_from_slice::<CapabilitySet, _>(&bytes, config).unwrap(),
            (h.capabilities.clone(), bytes.len())
        );
        h.capabilities = CapabilitySet::scoped(CapabilityPolicy {
            policy_version: "2026".into(),
            delegations_used: 0,
            denies: vec![],
            grants: vec![CapabilityGrant {
                name: "read".into(),
                tenant_id: "acme".into(),
                resource: Some("order".into()),
                operations: ["lookup".into()].into(),
                expires_unix_ms: Some(300),
                delegation_depth: 1,
            }],
        })
        .unwrap();
        let scoped = bincode::serde::encode_to_vec(&h.capabilities, config).unwrap();
        assert!(bincode::serde::decode_from_slice::<Old, _>(&scoped, config).is_err());
        let envelope = SchemeWireEnvelope::new(h, b"1/3".to_vec()).unwrap();
        assert_eq!(
            SchemeWireEnvelope::decode(&envelope.encode().unwrap(), 7).unwrap(),
            envelope
        );
    }

    #[test]
    fn round_trip_rejects_every_truncation_or_payload_change() {
        let mut envelope = SchemeWireEnvelope::new(header(), b"1/3".to_vec()).unwrap();
        let mut frame = envelope.encode().unwrap();
        assert_eq!(SchemeWireEnvelope::decode(&frame, 7).unwrap(), envelope);
        for end in 0..frame.len() {
            assert!(SchemeWireEnvelope::decode(&frame[..end], 7).is_err());
        }
        for byte in frame.len() - DIGEST - 3..frame.len() {
            frame[byte] ^= 1;
            assert_eq!(
                SchemeWireEnvelope::decode(&frame, 7),
                Err(WireError::Digest)
            );
            frame[byte] ^= 1;
        }
        envelope.payload[0] = b'2';
        assert_eq!(envelope.encode(), Err(WireError::Digest));
        frame.push(0);
        assert_eq!(
            SchemeWireEnvelope::decode(&frame, 7),
            Err(WireError::Digest)
        );
    }

    #[test]
    fn rejects_protocol_flow_and_malformed_metadata() {
        let mut frame = SchemeWireEnvelope::new(header(), vec![1])
            .unwrap()
            .encode()
            .unwrap();
        assert_eq!(
            SchemeWireEnvelope::decode(&frame, 8),
            Err(WireError::FlowVersion)
        );
        frame[1] = 1;
        assert_eq!(
            SchemeWireEnvelope::decode(&frame, 7),
            Err(WireError::ProtocolVersion)
        );
        frame[1] = 2;
        frame[2..6].fill(255);
        assert_eq!(
            SchemeWireEnvelope::decode(&frame, 7),
            Err(WireError::Header)
        );
        for (field, reason) in [
            (
                SchemeHeader {
                    encoding: "json".into(),
                    ..header()
                },
                WireError::Encoding,
            ),
            (
                SchemeHeader {
                    tenant_id: " ".into(),
                    ..header()
                },
                WireError::Identity,
            ),
            (
                SchemeHeader {
                    request_id: "a".repeat(MAX_HEADER),
                    ..header()
                },
                WireError::Header,
            ),
            (
                SchemeHeader {
                    message_type: SchemeMessageKind::Resolve,
                    run_id: None,
                    ..header()
                },
                WireError::Identity,
            ),
        ] {
            assert_eq!(SchemeWireEnvelope::new(field, vec![1]), Err(reason));
        }
    }

    #[test]
    fn enforces_size_before_copying_and_respects_consumption() {
        let mut envelope = SchemeWireEnvelope::new(header(), vec![1; MAX_PAYLOAD]).unwrap();
        let mut frame = envelope.encode().unwrap();
        assert_eq!(SchemeWireEnvelope::decode(&frame, 7).unwrap(), envelope);
        frame.push(0);
        assert_eq!(
            SchemeWireEnvelope::decode(&frame, 7),
            Err(WireError::PayloadSize)
        );
        envelope.header.budget.max_bytes = MAX_PAYLOAD as u64;
        envelope.header.budget.consumed_bytes = 1;
        assert_eq!(envelope.encode(), Err(WireError::Budget));
        envelope.header.budget.consumed_bytes = u64::MAX;
        assert_eq!(envelope.encode(), Err(WireError::Budget));
        envelope.header.budget = BudgetSnapshot::new(1, 1);
        envelope.header.budget.active_concurrency = 2;
        assert_eq!(envelope.encode(), Err(WireError::Budget));
    }
}
