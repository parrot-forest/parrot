//! In-process and single-file subscription state. All writes are performed
//! while the owner holds its existing atomic run lock.
use super::*;
use crate::MemoryAtomicDurableStore;
use crate::{CheckpointStatus, OrchestrationEvent, RunCheckpoint};

impl MemoryAtomicDurableStore {
    /// Create a tenant-bound in-memory feed. Clones share all cursors.
    pub fn new_scoped(namespace: &DurableNamespace) -> Self {
        Self {
            namespace: Some(namespace.clone()),
            ..Self::default()
        }
    }
    fn feed_scope(&self, run: &str) -> Result<(), DurableError> {
        check_scope(self.namespace.as_ref().ok_or(DurableError::Conflict)?, run)
    }
    /// Move the live monitor boundary without dropping recovery events.
    pub async fn advance_feed_snapshot(
        &self,
        run: &str,
        expected: u64,
        through: u64,
    ) -> Result<(), DurableError> {
        self.feed_scope(run)?;
        self.state
            .write()
            .await
            .feeds
            .get_mut(run)
            .ok_or(DurableError::Conflict)?
            .advance(expected, through)
    }
}
#[async_trait]
impl EventFeed for MemoryAtomicDurableStore {
    fn feed_namespace(&self) -> Option<&DurableNamespace> {
        self.namespace.as_ref()
    }
    async fn read_feed(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        self.feed_scope(run)?;
        let state = self.state.read().await;
        state
            .feeds
            .get(run)
            .unwrap_or(&LocalFeed::default())
            .replay(after, limit)
    }
    async fn read_feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<FeedPage, DurableError> {
        self.feed_scope(run)?;
        let state = self.state.read().await;
        state
            .feeds
            .get(run)
            .unwrap_or(&LocalFeed::default())
            .page(after, limit)
    }
    async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError> {
        self.feed_scope(run)?;
        let state = self.state.read().await;
        state
            .feeds
            .get(run)
            .unwrap_or(&LocalFeed::default())
            .cursor(consumer)
    }
    async fn ack_feed(
        &self,
        run: &str,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError> {
        self.feed_scope(run)?;
        let mut state = self.state.write().await;
        state
            .feeds
            .get_mut(run)
            .ok_or(DurableError::Conflict)?
            .ack(consumer, sequence, event_id)
    }
    async fn ack_feed_snapshot(
        &self,
        run: &str,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        self.feed_scope(run)?;
        let mut state = self.state.write().await;
        state
            .feeds
            .get_mut(run)
            .ok_or(DurableError::Conflict)?
            .ack_snapshot(consumer, expected, snapshot)
    }
}

/// Local stores keep the source events available for lossless consumers.
/// The snapshot waterline only affects the live monitor view.
#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct LocalFeed {
    events: Vec<EventEnvelope>,
    snapshot: FeedSnapshot,
    cursors: BTreeMap<String, u64>,
}

pub fn check_scope(ns: &DurableNamespace, run: &str) -> Result<(), DurableError> {
    if (!ns.run_id.is_empty() && ns.run_id != run)
        || [
            ns.application_id.as_str(),
            &ns.runtime_id,
            &ns.tenant_id,
            run,
        ]
        .iter()
        .any(|s| s.trim().is_empty() || s.chars().any(char::is_control))
    {
        return Err(DurableError::Conflict);
    }
    Ok(())
}

impl LocalFeed {
    pub fn validate(&self, ns: &DurableNamespace, run: &str) -> Result<(), DurableError> {
        check_scope(ns, run)?;
        let mut rebuilt = FeedSnapshot::default();
        for (i, e) in self.events.iter().enumerate() {
            validate_envelope(ns, run, e, i as u64 + 1)?;
            if e.sequence <= self.snapshot.through {
                rebuilt.extend(e.clone())?;
            }
        }
        if rebuilt != self.snapshot {
            return Err(DurableError::Conflict);
        }
        for (consumer, n) in &self.cursors {
            consumer_id(consumer)?;
            if *n == 0 || *n > self.events.len() as u64 {
                return Err(DurableError::Conflict);
            }
        }
        Ok(())
    }

    /// Stage a complete batch before changing this log. Only pass newly
    /// committed source events, never the replayed part of the checkpoint.
    pub fn publish(
        &mut self,
        ns: &DurableNamespace,
        run: &str,
        cp: Option<&RunCheckpoint>,
        events: &[OrchestrationEvent],
    ) -> Result<(), DurableError> {
        check_scope(ns, run)?;
        let admission = cp.and_then(|c| c.admission.as_ref());
        if cp.is_some_and(|c| c.run_id != run)
            || admission.is_some_and(|a| a.context.tenant_id != ns.tenant_id)
        {
            return Err(DurableError::Conflict);
        }
        let now = crate::now_unix_ms();
        let make = |kind, key: &str| EventEnvelope {
            schema_version: 1,
            event_id: uuid::Uuid::new_v4().to_string(),
            application_id: ns.application_id.clone(),
            runtime_id: ns.runtime_id.clone(),
            tenant_id: ns.tenant_id.clone(),
            run_id: run.into(),
            sequence: 0,
            occurred_unix_ms: now,
            event_type: kind,
            step_id: None,
            node_id: None,
            attempt: None,
            worker_id: None,
            fencing_token: cp.map(|c| c.fencing_token).filter(|n| *n != 0),
            checkpoint_version: cp.map(|c| c.checkpoint_version),
            trace: admission
                .map(|a| a.context.trace.clone())
                .unwrap_or_default(),
            payload: None,
            payload_digest: Sha256::digest(b"null").into(),
            correlation_digest: Sha256::digest(
                serde_json::json!([&ns.application_id, &ns.runtime_id, &ns.tenant_id, run, key])
                    .to_string(),
            )
            .into(),
        };
        let mut batch = Vec::with_capacity(events.len() + 4);
        if admission.is_some() && cp.is_some_and(|c| c.checkpoint_version == 1) {
            batch.push(make(EventType::RunAdmitted, run));
            batch.push(make(EventType::RunStarted, run));
        }
        for source in events {
            if source.run_id != run {
                return Err(DurableError::Conflict);
            }
            let mut e = make((&source.kind).into(), &source.event_id);
            e.payload_digest = Sha256::digest(
                serde_json::to_vec(&source.payload).map_err(|_| DurableError::Conflict)?,
            )
            .into();
            e.step_id = source.step_id.clone();
            e.node_id = source.node_id.clone();
            if let Some(step) = &e.step_id {
                e.attempt = source
                    .event_id
                    .strip_prefix(step)
                    .and_then(|s| s.strip_prefix(":attempt:"))
                    .and_then(|s| s.split_once(':'))
                    .and_then(|(n, _)| n.parse().ok());
                if let Some(active) =
                    cp.and_then(|c| c.active_nodes.iter().find(|a| a.context.step_id == *step))
                {
                    e.attempt = e.attempt.or(Some(active.context.attempt));
                    e.trace = active.context.trace.clone();
                }
            }
            batch.push(e);
        }
        if let Some(c) = cp {
            let terminal = match &c.status {
                CheckpointStatus::Failed { node_id, .. } => {
                    Some((EventType::RunFailed, node_id, run))
                }
                CheckpointStatus::Unknown {
                    node_id,
                    operation_id,
                    ..
                } => Some((EventType::RunUnknown, node_id, operation_id.as_str())),
                _ => None,
            };
            if let Some((kind, node, key)) = terminal {
                let mut e = make(kind, key);
                e.node_id = Some(node.clone());
                batch.push(e);
            }
            batch.push(make(EventType::CheckpointWritten, run));
        }
        for e in batch {
            let mut e = e;
            e.sequence = self.events.len() as u64 + 1;
            self.events.push(e);
        }
        Ok(())
    }

    /// Advance the live waterline with compare-and-set. No source data is deleted.
    pub fn advance(&mut self, expected: u64, through: u64) -> Result<(), DurableError> {
        if expected != self.snapshot.through
            || through <= expected
            || through > self.events.len() as u64
        {
            return Err(DurableError::Conflict);
        }
        let mut next = self.snapshot.clone();
        for event in &self.events[expected as usize..through as usize] {
            next.extend(event.clone())?;
        }
        self.snapshot = next;
        Ok(())
    }

    pub fn replay(&self, after: u64, limit: usize) -> Result<Vec<EventEnvelope>, DurableError> {
        self.bounds(after, limit)?;
        let start = after as usize;
        Ok(self.events[start..self.events.len().min(start.saturating_add(limit))].to_vec())
    }

    fn bounds(&self, after: u64, limit: usize) -> Result<(), DurableError> {
        if !(1..=1024).contains(&limit) || after > self.events.len() as u64 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    pub fn page(&self, after: u64, limit: usize) -> Result<FeedPage, DurableError> {
        self.bounds(after, limit)?;
        if after < self.snapshot.through {
            return Ok(FeedPage::CursorExpired(Box::new(self.snapshot.clone())));
        }
        Ok(FeedPage::Events(self.replay(after, limit)?))
    }
    pub fn cursor(&self, consumer: &str) -> Result<u64, DurableError> {
        consumer_id(consumer)?;
        Ok(self.cursors.get(consumer).copied().unwrap_or_default())
    }
    pub fn ack(
        &mut self,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError> {
        let current = self.cursor(consumer)?;
        if sequence == 0
            || sequence > self.events.len() as u64
            || (sequence != current && current.checked_add(1) != Some(sequence))
            || self.events[sequence as usize - 1].event_id != event_id
        {
            return Err(DurableError::Conflict);
        }
        self.cursors.insert(consumer.into(), sequence);
        Ok(())
    }
    pub fn ack_snapshot(
        &mut self,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        let current = self.cursor(consumer)?;
        if snapshot != &self.snapshot
            || expected >= snapshot.through
            || (current != expected && current != snapshot.through)
        {
            return Err(DurableError::Conflict);
        }
        self.cursors.insert(consumer.into(), snapshot.through);
        Ok(())
    }
}
