use super::{malformed, ArchiveReceipt, DecisionAuditArchiver, DecisionAuditCursorSnapshot, Error};
use crate::durable_audit::{state_checkpoint, storage_key};
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, EventCursor, EventStore,
};
use std::sync::Arc;

const FLOW: &str = "decision-archive-ack";

/// A dedicated subscription that commits one immutable receipt per cursor
/// revision. Its stream must support conditional writes with a validity window.
/// Use a new consumer ID for independent replay. Never truncate the stream.
pub struct DurableArchiveSubscription<'a, S> {
    worker: &'a DecisionAuditArchiver,
    store: Arc<S>,
}

impl DecisionAuditArchiver {
    /// The store must be scoped to the same application, runtime and tenant
    /// as the source, with dedicated run IDs permitted for the receipt log.
    pub fn subscription<S: CheckpointStore + AtomicDurableStore + EventStore>(
        &self,
        store: Arc<S>,
    ) -> DurableArchiveSubscription<'_, S> {
        DurableArchiveSubscription {
            worker: self,
            store,
        }
    }
}

impl<S: CheckpointStore + AtomicDurableStore + EventStore> DurableArchiveSubscription<'_, S> {
    fn key(&self, run: &str) -> Result<String, Error> {
        if !super::valid(run) {
            return Err(malformed());
        }
        let scope = &self.worker.scope;
        storage_key(FLOW, &[&scope.source, &scope.tenant, &scope.consumer, run])
    }

    fn revision(key: &str, start: &DecisionAuditCursorSnapshot) -> Result<u64, Error> {
        let version = start.version.as_deref().ok_or_else(malformed)?;
        let (_, number) = version.rsplit_once(':').ok_or_else(malformed)?;
        let revision = number.parse::<u64>().map_err(|_| malformed())?;
        if version != format!("{key}:{revision}")
            || revision >= i64::MAX as u64
            || (revision == 0) != start.position.is_none()
            || start.position.as_ref().is_some_and(|p| p.offset == 0)
        {
            return Err(malformed());
        }
        Ok(revision)
    }

    fn event(&self, key: &str, receipt: &ArchiveReceipt) -> Result<OrchestrationEvent, Error> {
        let payload = serde_json::to_string(receipt).map_err(|_| malformed())?;
        Ok(OrchestrationEvent {
            event_id: crate::archive_digest(payload.as_bytes()),
            run_id: key.into(),
            step_id: None,
            node_id: None,
            kind: EventKind::ExternalEventAccepted,
            payload: Some(OrchestrationValue::Text(payload)),
        })
    }

    fn check(
        &self,
        run: &str,
        key: &str,
        receipt: &ArchiveReceipt,
        revision: u64,
    ) -> Result<(), Error> {
        let offset = receipt.start.position.as_ref().map_or(0, |c| c.offset);
        if receipt.scope != self.worker.scope
            || receipt.end.run_id != run
            || !super::valid(&receipt.version)
            || !crate::valid_archive_digest(&receipt.object_sha256)
            || receipt.retain_until_ms == 0
            || receipt.operation_id != self.worker.operation_id(run, &receipt.start)?
            || Self::revision(key, &receipt.start)? != revision
            || receipt.end.offset <= offset
            || receipt.end.offset - offset > super::MAX_ARCHIVE_EVENTS
        {
            return Err(malformed());
        }
        Ok(())
    }

    async fn head(&self, run: &str, key: &str) -> Result<(u64, Option<ArchiveReceipt>), Error> {
        let Some(row) = self.store.load(key).await? else {
            let first = self.store.read_from(key, None, 1).await?;
            if !first.events.is_empty() || first.next.is_some() {
                // A concurrent commit between reads or an orphaned event.
                return Err(Error::Store("archive head changed or is missing".into()));
            }
            return Ok((0, None));
        };
        let revision = row.checkpoint_version;
        let OrchestrationValue::Text(payload) = &row.state.value else {
            return Err(malformed());
        };
        let receipt: ArchiveReceipt = serde_json::from_str(payload).map_err(|_| malformed())?;
        self.check(
            run,
            key,
            &receipt,
            revision.checked_sub(1).ok_or_else(malformed)?,
        )?;
        let canonical = serde_json::to_string(&receipt).map_err(|_| malformed())?;
        if row != state_checkpoint(FLOW, key, revision, canonical) {
            return Err(malformed());
        }
        let cursor = EventCursor {
            run_id: key.into(),
            offset: usize::try_from(revision - 1).map_err(|_| malformed())?,
        };
        let last = self.store.read_from(key, Some(&cursor), 1).await?;
        if last.events.as_slice() != [self.event(key, &receipt)?] {
            return Err(malformed());
        }
        if last.next.is_some() {
            return Err(Error::Store("archive head changed or is stale".into()));
        }
        Ok((revision, Some(receipt)))
    }

    /// Return an opaque revision bound to this exact source, tenant and consumer.
    pub async fn snapshot(&self, run: &str) -> Result<DecisionAuditCursorSnapshot, Error> {
        let key = self.key(run)?;
        let (revision, prior) = self.head(run, &key).await?;
        Ok(DecisionAuditCursorSnapshot {
            position: prior.map(|r| r.end),
            version: Some(format!("{key}:{revision}")),
        })
    }

    /// Verify the original receipt, then atomically advance the checkpoint and
    /// append the receipt. A lost commit response is never converted to success.
    pub async fn acknowledge(&self, receipt: &ArchiveReceipt) -> Result<(), Error> {
        let run = &receipt.end.run_id;
        let key = self.key(run)?;
        let revision = Self::revision(&key, &receipt.start)?;
        self.check(run, &key, receipt, revision)?;
        if self.snapshot(run).await? != receipt.start {
            return Err(Error::Store(
                "archive cursor compare-and-set conflict".into(),
            ));
        }
        if self.worker.reconcile(run, &receipt.start).await?.as_ref() != Some(receipt) {
            return Err(malformed());
        }
        let next = revision + 1;
        let payload = serde_json::to_string(receipt).map_err(|_| malformed())?;
        self.store
            .commit_with_validity(
                DurableCommitRequest {
                    checkpoint: state_checkpoint(FLOW, &key, next, payload),
                    expected_checkpoint_version: revision,
                    expected_event_sequence: revision,
                    events: vec![self.event(&key, receipt)?],
                    effects: Vec::new(),
                    fencing_token: next,
                },
                Some(0..receipt.retain_until_ms),
            )
            .await?;
        Ok(())
    }

    /// Resolve an uncertain cursor commit without writing. None means no
    /// acknowledgement observed at this snapshot. It does not rule out a
    /// concurrent commit. Compare the full receipt, not only its end offset.
    pub async fn confirmed(
        &self,
        run: &str,
        start: &DecisionAuditCursorSnapshot,
    ) -> Result<Option<ArchiveReceipt>, Error> {
        let key = self.key(run)?;
        let revision = Self::revision(&key, start)?;
        let (current, latest) = self.head(run, &key).await?;
        if current < revision {
            return Err(malformed());
        }
        if current == revision {
            if latest.map(|r| r.end) != start.position {
                return Err(malformed());
            }
            return Ok(None);
        }
        if revision + 1 == current {
            return latest
                .filter(|receipt| receipt.start == *start)
                .map(Some)
                .ok_or_else(malformed);
        }
        let cursor = EventCursor {
            run_id: key.clone(),
            offset: usize::try_from(revision).map_err(|_| malformed())?,
        };
        let page = self.store.read_from(&key, Some(&cursor), 1).await?;
        let [event] = page.events.as_slice() else {
            return Err(malformed());
        };
        let Some(OrchestrationValue::Text(payload)) = &event.payload else {
            return Err(malformed());
        };
        let receipt: ArchiveReceipt = serde_json::from_str(payload).map_err(|_| malformed())?;
        self.check(run, &key, &receipt, revision)?;
        if receipt.start != *start || self.event(&key, &receipt)? != *event {
            return Err(malformed());
        }
        Ok(Some(receipt))
    }
}
