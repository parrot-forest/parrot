use super::{
    DecisionAuditCursorSnapshot, DecisionAuditCursorStore, DecisionAuditError as Error,
    DecisionAuditRecord, DecisionAuditSignature, HmacSha256DecisionAuditSigner, SignedAuditRecord,
    SignedDecisionAuditPublisher,
};
use async_trait::async_trait;
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue, RunState};
use parrot_orchestration_runtime::{
    AtomicDurableStore, AtomicEventStore, CheckpointStatus, CheckpointStore, DurableCommitRequest,
    DurableError, EventCursor, RunCheckpoint,
};
use ring::digest::{digest, SHA256};
use std::{collections::BTreeMap, sync::Arc};

impl From<DurableError> for Error {
    fn from(error: DurableError) -> Self {
        match error {
            DurableError::Unknown {
                operation_id,
                reason,
            } => Self::Unknown {
                operation_id,
                reason,
            },
            error => Self::Store(error.to_string()),
        }
    }
}

/// Verify against trusted keys selected by the host, never a key supplied by the record.
pub trait DecisionAuditVerifier: Send + Sync {
    fn verify(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
        signature: &DecisionAuditSignature,
    ) -> Result<bool, Error>;
}

impl DecisionAuditVerifier for HmacSha256DecisionAuditSigner {
    fn verify(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
        signature: &DecisionAuditSignature,
    ) -> Result<bool, Error> {
        Self::verify(self, event_id, record, signature)
    }
}

impl<V: DecisionAuditVerifier> DecisionAuditVerifier for BTreeMap<String, V> {
    fn verify(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
        signature: &DecisionAuditSignature,
    ) -> Result<bool, Error> {
        match self.get(&signature.key_id) {
            Some(verifier) => verifier.verify(event_id, record, signature),
            None => Ok(false),
        }
    }
}

pub(super) fn storage_key(prefix: &str, fields: &[&str]) -> Result<String, Error> {
    let key = serde_json::to_vec(fields).map_err(|e| Error::Decode(e.to_string()))?;
    let hash: String = digest(&SHA256, &key)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    Ok(format!("{prefix}:v1:{hash}"))
}

const CURSOR_FLOW: &str = "decision-audit-cursor";

pub(super) fn state_checkpoint(
    flow: &str,
    key: &str,
    revision: u64,
    payload: String,
) -> RunCheckpoint {
    RunCheckpoint {
        admission: None,
        run_id: key.into(),
        flow_id: flow.into(),
        flow_version: 1,
        state: RunState::new(OrchestrationValue::Text(payload)),
        checkpoint_version: revision,
        fencing_token: revision,
        output: None,
        steps: 0,
        completed: false,
        input: None,
        pending: Default::default(),
        completed_nodes: Default::default(),
        terminal: Vec::new(),
        events: Vec::new(),
        active_nodes: Vec::new(),
        status: CheckpointStatus::Paused,
    }
}

/// A bounded, versioned checkpoint per (tenant, consumer, source run).
/// Use a tenant-scoped store accepting multiple run ids. Consumers sharing
/// a subscription must use the same id. Use a new id for independent replay.
pub struct DurableDecisionAuditCursorStore<S> {
    store: Arc<S>,
    tenant: String,
    consumer: String,
}

impl<S: CheckpointStore + AtomicDurableStore> DurableDecisionAuditCursorStore<S> {
    pub fn new(
        store: Arc<S>,
        tenant: impl Into<String>,
        consumer: impl Into<String>,
    ) -> Result<Self, Error> {
        let tenant = tenant.into();
        let consumer = consumer.into();
        for id in [&tenant, &consumer] {
            if id.trim().is_empty() || id.contains('\0') {
                return Err(Error::Store("invalid cursor subscription".into()));
            }
        }
        Ok(Self {
            store,
            tenant,
            consumer,
        })
    }

    fn key(&self, run: &str) -> Result<String, Error> {
        if run.trim().is_empty() || run.contains('\0') {
            return Err(Error::Store("invalid audit run".into()));
        }
        storage_key(CURSOR_FLOW, &[&self.tenant, &self.consumer, run])
    }

    fn checkpoint(
        key: &str,
        revision: u64,
        position: &Option<EventCursor>,
    ) -> Result<RunCheckpoint, Error> {
        let payload = serde_json::to_string(position).map_err(|e| Error::Decode(e.to_string()))?;
        Ok(state_checkpoint(CURSOR_FLOW, key, revision, payload))
    }

    async fn snapshot(&self, key: &str, run: &str) -> Result<(u64, Option<EventCursor>), Error> {
        let Some(row) = self.store.load(key).await? else {
            return Ok((0, None));
        };
        let OrchestrationValue::Text(payload) = &row.state.value else {
            return Err(Error::Decode("invalid audit cursor payload".into()));
        };
        let position: Option<EventCursor> =
            serde_json::from_str(payload).map_err(|e| Error::Decode(e.to_string()))?;
        let revision = row.checkpoint_version;
        if revision == 0
            || position.as_ref().is_some_and(|cursor| cursor.run_id != run)
            || row != Self::checkpoint(key, revision, &position)?
        {
            return Err(Error::Decode("invalid audit cursor checkpoint".into()));
        }
        Ok((revision, position))
    }
}

#[async_trait]
impl<S: CheckpointStore + AtomicDurableStore> DecisionAuditCursorStore
    for DurableDecisionAuditCursorStore<S>
{
    async fn load(&self, run_id: &str) -> Result<Option<EventCursor>, Error> {
        Ok(self.snapshot(&self.key(run_id)?, run_id).await?.1)
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected: Option<EventCursor>,
        next: Option<EventCursor>,
    ) -> Result<(), Error> {
        self.advance(run_id, expected, None, next).await
    }

    async fn load_snapshot(&self, run_id: &str) -> Result<DecisionAuditCursorSnapshot, Error> {
        let key = self.key(run_id)?;
        let (revision, position) = self.snapshot(&key, run_id).await?;
        Ok(DecisionAuditCursorSnapshot {
            position,
            version: Some(format!("{key}:{revision}")),
        })
    }

    async fn compare_and_set_snapshot(
        &self,
        run_id: &str,
        expected: DecisionAuditCursorSnapshot,
        next: Option<EventCursor>,
    ) -> Result<(), Error> {
        let version = expected
            .version
            .ok_or_else(|| Error::Store("missing audit cursor revision".into()))?;
        self.advance(run_id, expected.position, Some(version), next)
            .await
    }
}

impl<S: CheckpointStore + AtomicDurableStore> DurableDecisionAuditCursorStore<S> {
    async fn advance(
        &self,
        run_id: &str,
        expected: Option<EventCursor>,
        version: Option<String>,
        next: Option<EventCursor>,
    ) -> Result<(), Error> {
        let key = self.key(run_id)?;
        if expected.iter().chain(&next).any(|c| c.run_id != run_id)
            || matches!((&expected, &next), (Some(a), Some(b)) if b.offset <= a.offset)
        {
            return Err(Error::Store("invalid audit cursor transition".into()));
        }
        let (revision, current) = self.snapshot(&key, run_id).await?;
        if current != expected || version.is_some_and(|v| v != format!("{key}:{revision}")) {
            return Err(Error::Store("audit cursor compare-and-set conflict".into()));
        }
        let successor = revision
            .checked_add(1)
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or_else(|| Error::Store("audit cursor revision exhausted".into()))?;
        // Keep a versioned tombstone on reset. A delayed commit against the
        // old revision must never match a newly initialized subscription.
        self.store
            .commit(DurableCommitRequest {
                checkpoint: Self::checkpoint(&key, successor, &next)?,
                expected_checkpoint_version: revision,
                expected_event_sequence: 0,
                events: Vec::new(),
                effects: Vec::new(),
                fencing_token: successor,
            })
            .await?;
        Ok(())
    }
}

/// An immutable, signed publication per tenant and event id. Bind the backing
/// store to the application's runtime and tenant, allowing dedicated streams.
pub struct DurableDecisionAuditPublisher {
    events: Arc<dyn AtomicEventStore>,
    tenant: String,
    verifier: Arc<dyn DecisionAuditVerifier>,
}

impl DurableDecisionAuditPublisher {
    pub fn new(
        events: Arc<dyn AtomicEventStore>,
        tenant: impl Into<String>,
        verifier: Arc<dyn DecisionAuditVerifier>,
    ) -> Result<Self, Error> {
        let tenant = tenant.into();
        if tenant.trim().is_empty() {
            return Err(Error::Store("empty audit tenant".into()));
        }
        Ok(Self {
            events,
            tenant,
            verifier,
        })
    }

    fn stream(&self, event_id: &str) -> Result<String, Error> {
        if event_id.trim().is_empty() || event_id.contains('\0') {
            return Err(Error::Decode("invalid audit event id".into()));
        }
        storage_key("decision-audit", &[&self.tenant, event_id])
    }

    fn check(&self, event_id: &str, item: &SignedAuditRecord) -> Result<(), Error> {
        if item.event_id != event_id
            || item.record.tenant_id != self.tenant
            || !self
                .verifier
                .verify(event_id, &item.record, &item.signature)?
        {
            return Err(Error::Decode("audit identity or signature mismatch".into()));
        }
        Ok(())
    }

    /// Reconcile uncertain publication by business id. A missing or revoked
    /// verification key must fail closed, not appear as an absent publication.
    pub async fn load(
        &self,
        event_id: &str,
    ) -> Result<Option<(DecisionAuditRecord, DecisionAuditSignature)>, Error> {
        let stream = self.stream(event_id)?;
        let page = self.events.read_from(&stream, None, 1).await?;
        if page.next.is_some() || page.events.len() > 1 {
            return Err(Error::Decode("multiple audit publications".into()));
        }
        let Some(event) = page.events.into_iter().next() else {
            return Ok(None);
        };
        if event.run_id != stream
            || event.event_id != stream
            || event.kind != EventKind::ExternalEventAccepted
            || event.step_id.is_some()
            || event.node_id.is_some()
        {
            return Err(Error::Decode("invalid audit publication envelope".into()));
        }
        let Some(OrchestrationValue::Text(payload)) = event.payload else {
            return Err(Error::Decode("missing signed audit payload".into()));
        };
        let item: SignedAuditRecord =
            serde_json::from_str(&payload).map_err(|e| Error::Decode(e.to_string()))?;
        self.check(event_id, &item)?;
        Ok(Some((item.record, item.signature)))
    }
}

#[async_trait]
impl SignedDecisionAuditPublisher for DurableDecisionAuditPublisher {
    async fn publish_signed(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
        signature: DecisionAuditSignature,
    ) -> Result<(), Error> {
        let stream = self.stream(event_id)?;
        let item = SignedAuditRecord {
            event_id: event_id.to_owned(),
            record,
            signature,
        };
        self.check(event_id, &item)?;
        let payload = serde_json::to_string(&item).map_err(|e| Error::Decode(e.to_string()))?;
        let event = OrchestrationEvent {
            event_id: stream.clone(),
            run_id: stream.clone(),
            node_id: None,
            step_id: None,
            kind: EventKind::ExternalEventAccepted,
            payload: Some(OrchestrationValue::Text(payload)),
        };
        match self.events.append_batch_if(&stream, 0, vec![event]).await {
            Ok(()) => Ok(()),
            // A backend may reject even an identical replay at a stale sequence.
            Err(DurableError::Conflict) => {
                if self.load(event_id).await? == Some((item.record, item.signature)) {
                    Ok(())
                } else {
                    Err(Error::Store("conflicting audit publication".into()))
                }
            }
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::*;
    use parrot_orchestration_runtime::MemoryAtomicDurableStore;

    fn at(run: &str, offset: usize) -> Option<EventCursor> {
        Some(EventCursor {
            run_id: run.into(),
            offset,
        })
    }

    #[tokio::test]
    async fn cursor_isolates_subscriptions_and_preserves_revision_on_reset() {
        let db = Arc::new(MemoryAtomicDurableStore::default());
        let open = |tenant: &str, consumer: &str| {
            DurableDecisionAuditCursorStore::new(db.clone(), tenant, consumer)
        };
        assert!(open(" ", "c").is_err());
        assert!(open("a", "c\0").is_err());
        let store = open("a", "b:c").unwrap();
        assert!(store.load(" ").await.is_err());
        assert!(store
            .compare_and_set("r", None, at("other", 1))
            .await
            .is_err());
        store.compare_and_set("r", None, at("r", 2)).await.unwrap();
        assert_eq!(open("a:b", "c").unwrap().load("r").await.unwrap(), None);
        assert_eq!(open("a", "c").unwrap().load("r").await.unwrap(), None);
        assert_eq!(open("b", "b:c").unwrap().load("r").await.unwrap(), None);
        assert_eq!(store.load("other").await.unwrap(), None);
        assert!(store
            .compare_and_set("r", at("other", 2), None)
            .await
            .is_err());
        assert!(store
            .compare_and_set("r", at("r", 2), at("r", 1))
            .await
            .is_err());
        let key = store.key("r").unwrap();
        store.compare_and_set("r", at("r", 2), None).await.unwrap();
        assert_eq!(store.snapshot(&key, "r").await.unwrap(), (2, None));
        store.compare_and_set("r", None, at("r", 3)).await.unwrap();
        assert_eq!(store.snapshot(&key, "r").await.unwrap(), (3, at("r", 3)));
    }

    #[tokio::test]
    async fn snapshot_is_bound_to_subscription_and_fences_position_reuse() {
        let db = Arc::new(MemoryAtomicDurableStore::default());
        let open = |id: &str| DurableDecisionAuditCursorStore::new(db.clone(), "a", id).unwrap();
        let a = open("subscriber");
        let b = open("other");
        let stale = a.load_snapshot("r").await.unwrap();
        for (store, run) in [(&b, "r"), (&a, "other")] {
            assert!(store
                .compare_and_set_snapshot(run, stale.clone(), at(run, 1))
                .await
                .is_err());
        }
        let mut missing = stale.clone();
        missing.version = None;
        assert!(a
            .compare_and_set_snapshot("r", missing, at("r", 1))
            .await
            .is_err());
        a.compare_and_set_snapshot("r", stale.clone(), at("r", 1))
            .await
            .unwrap();
        let first = a.load_snapshot("r").await.unwrap();
        a.compare_and_set_snapshot("r", first.clone(), None)
            .await
            .unwrap();
        assert!(a
            .compare_and_set_snapshot("r", stale, at("r", 2))
            .await
            .is_err());
        a.compare_and_set("r", None, at("r", 1)).await.unwrap();
        assert!(a
            .compare_and_set_snapshot("r", first, at("r", 2))
            .await
            .is_err());
        let fresh = a.load_snapshot("r").await.unwrap();
        assert_eq!(fresh.position, at("r", 1));
        a.compare_and_set_snapshot("r", fresh, at("r", 2))
            .await
            .unwrap();
        assert_eq!(a.load("r").await.unwrap(), at("r", 2));
    }

    #[tokio::test]
    async fn corrupted_cursor_cannot_be_replaced_or_mistaken_for_a_fresh_subscription() {
        let db = Arc::new(MemoryAtomicDurableStore::default());
        let store = DurableDecisionAuditCursorStore::new(db.clone(), "a", "b").unwrap();
        let key = store.key("r").unwrap();
        type Cursor = DurableDecisionAuditCursorStore<MemoryAtomicDurableStore>;
        let mut foreign = Cursor::checkpoint(&key, 1, &at("r", 1)).unwrap();
        foreign.flow_version = 2;
        let mut corrupt = Cursor::checkpoint(&key, 1, &None).unwrap();
        corrupt.state.value = OrchestrationValue::text("truncated");
        for bad in [
            foreign,
            corrupt,
            Cursor::checkpoint(&key, 1, &at("wrong", 1)).unwrap(),
        ] {
            db.save(bad).await.unwrap();
            assert!(matches!(store.load("r").await, Err(Error::Decode(_))));
            assert!(matches!(
                store.compare_and_set("r", None, at("r", 1)).await,
                Err(Error::Decode(_))
            ));
        }
        let exhausted = Cursor::checkpoint(&key, i64::MAX as u64, &None).unwrap();
        db.save(exhausted.clone()).await.unwrap();
        assert!(store.compare_and_set("r", None, at("r", 1)).await.is_err());
        assert_eq!(db.load(&key).await.unwrap(), Some(exhausted));
    }
}
