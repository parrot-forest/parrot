//! A redacted lifecycle feed with lossless replay and explicit monitor snapshots.
use super::{CancellationHandle, DurableError, DurableNamespace};
use async_trait::async_trait;
use parrot_orchestration_core::{EventEnvelope, EventType};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tokio_orchestration as tokio;
mod local;
pub use local::{check_scope, LocalFeed};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FeedSnapshot {
    pub schema_version: u32,
    pub through: u64,
    pub counts: BTreeMap<EventType, u64>,
    pub latest: BTreeMap<EventType, EventEnvelope>,
    pub prefix_digest: [u8; 32],
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FeedPage {
    Events(Vec<EventEnvelope>),
    CursorExpired(Box<FeedSnapshot>),
}

impl Default for FeedSnapshot {
    fn default() -> Self {
        Self {
            schema_version: 1,
            through: 0,
            counts: BTreeMap::new(),
            latest: BTreeMap::new(),
            prefix_digest: [0; 32],
        }
    }
}

pub fn validate_envelope(
    ns: &DurableNamespace,
    run: &str,
    e: &EventEnvelope,
    n: u64,
) -> Result<(), DurableError> {
    if e.schema_version != 1
        || e.application_id != ns.application_id
        || e.runtime_id != ns.runtime_id
        || e.tenant_id != ns.tenant_id
        || e.run_id != run
        || e.sequence != n
        || n == 0
        || e.payload.is_some()
        || uuid::Uuid::parse_str(&e.event_id).is_err()
    {
        return Err(DurableError::Conflict);
    }
    Ok(())
}

impl FeedSnapshot {
    pub fn extend(&mut self, event: EventEnvelope) -> Result<(), DurableError> {
        if self.through.checked_add(1) != Some(event.sequence) || event.payload.is_some() {
            return Err(DurableError::Conflict);
        }
        let count = self
            .counts
            .get(&event.event_type)
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(DurableError::Conflict)?;
        self.through = event.sequence;
        self.prefix_digest = Sha256::new()
            .chain_update(self.prefix_digest)
            .chain_update(serde_json::to_vec(&event).map_err(|_| DurableError::Conflict)?)
            .finalize()
            .into();
        self.counts.insert(event.event_type, count);
        self.latest.insert(event.event_type, event);
        Ok(())
    }
}

pub fn consumer_id(name: &str) -> Result<(), DurableError> {
    if name.trim().is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
        return Err(DurableError::Conflict);
    }
    Ok(())
}

/// Scoped by the authenticated store. Positions count lifecycle events, not
/// recovery records. Only monitors may accept a snapshot in place of events.
#[async_trait]
pub trait EventFeed: Send + Sync {
    /// Trusted scope for serving a remote reader. Unbound stores cannot be
    /// exposed by the subscription service.
    fn feed_namespace(&self) -> Option<&DurableNamespace> {
        None
    }
    /// Replay every event, including retained prefixes. Fail on unavailable history.
    async fn read_feed(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError>;
    /// A monitor must explicitly install and acknowledge a returned prefix.
    async fn read_feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<FeedPage, DurableError>;
    async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError>;
    /// Acknowledge one contiguous event by sequence and stable event identity.
    async fn ack_feed(
        &self,
        run: &str,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError>;
    /// Compare the previously observed cursor and the exact current snapshot.
    async fn ack_feed_snapshot(
        &self,
        run: &str,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError>;

    /// Follow one consumer with at most one unacknowledged delivery per stream.
    /// Reconnecting before ack redelivers the same identity. Each logical
    /// consumer should use one stream or deduplicate by event id.
    async fn stream_feed(
        &self,
        run: &str,
        consumer: &str,
        output: tokio::sync::mpsc::Sender<EventEnvelope>,
        stop: &CancellationHandle,
    ) -> Result<(), DurableError> {
        consumer_id(consumer)?;
        let follow = async {
            let mut sent = 0;
            loop {
                let cursor = self.feed_cursor(run, consumer).await?;
                if cursor >= sent {
                    if let Some(event) = self.read_feed(run, cursor, 1).await?.pop() {
                        sent = event.sequence;
                        let occurred = event.occurred_unix_ms;
                        if output.send(event).await.is_err() {
                            return Ok(());
                        }
                        if let Some(m) = crate::metrics::Metrics::current() {
                            m.event_published(std::time::Duration::from_millis(
                                crate::now_unix_ms().saturating_sub(occurred),
                            ));
                        }
                        continue;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            biased;
            _=stop.cancelled()=>Ok(()),
            _=output.closed()=>Ok(()),
            result=follow=>result,
        }
    }
}
