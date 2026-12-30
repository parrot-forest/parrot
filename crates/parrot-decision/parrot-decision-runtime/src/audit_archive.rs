//! Versioned audit archive. Persist the original snapshot before submitting.
//! On an unknown outcome reconcile that snapshot and only then acknowledge.
//! Acknowledgement never deletes events or authorizes a retention purge.
//!
//! ```no_run
//! use parrot_decision_runtime::{DecisionAuditCursorStore, DecisionAuditError};
//! use parrot_decision_runtime::audit_archive::{ArchiveReceipt, DecisionAuditArchiver};
//!
//! async fn archive(
//!     worker: &DecisionAuditArchiver, cursors: &dyn DecisionAuditCursorStore,
//!     run: &str, persist: impl Fn(&ArchiveReceipt) -> Result<(), DecisionAuditError>,
//! ) -> Result<(), DecisionAuditError> {
//!     let start = cursors.load_snapshot(run).await?;
//!     let receipt = match worker.archive_page(run, &start, 256).await {
//!         Err(e @ DecisionAuditError::Unknown { .. }) => {
//!             Some(worker.reconcile(run, &start).await?.ok_or(e)?)
//!         }
//!         result => result?,
//!     };
//!     if let Some(receipt) = receipt {
//!         persist(&receipt)?;
//!         worker.acknowledge(&receipt, cursors).await?;
//!     }
//!     Ok(())
//! }
//! ```

use super::{
    archive_digest, audit_record_from_payload, now_unix_ms, read_audit_page,
    DecisionAuditArchiveEnvelope, DecisionAuditArchiveError, DecisionAuditArchiveManifest,
    DecisionAuditArchiveRecord, DecisionAuditCursorSnapshot, DecisionAuditCursorStore,
    DecisionAuditError as Error, DecisionAuditSigner, DecisionAuditVerifier,
};
use async_trait::async_trait;
use parrot_orchestration_core::EventKind;
use parrot_orchestration_runtime::{EventCursor, EventPage, EventStore};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

mod subscription;
#[cfg(test)]
mod tests;
pub use subscription::DurableArchiveSubscription;

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "postgres")]
pub use postgres::{PostgresArchiveStore, ARCHIVE_SCHEMA};

/// Bound on the number of source events, including skipped non-Decision events.
pub const MAX_ARCHIVE_EVENTS: usize = 4096;
const MAX_BYTES: usize = 16 * 1024 * 1024;

/// The host binds the source to an application/runtime and tenant. A named
/// consumer must have its own cursor store scoped to the same subscription.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveScope {
    pub source: String,
    pub tenant: String,
    pub consumer: String,
}

/// Immutable bytes and storage-issued metadata returned by a strongly
/// consistent read. The retention deadline is an absolute Unix timestamp.
#[derive(Clone, Debug)]
pub struct ArchiveObject {
    pub version: String,
    pub retain_until_ms: u64,
    pub bytes: Vec<u8>,
}

#[async_trait]
pub trait ArchiveStore: Send + Sync {
    /// Atomically install once. An existing key must keep its original bytes,
    /// version and retention. Return Unknown if the commit cannot be established.
    async fn create_if_absent(
        &self,
        key: &str,
        bytes: &[u8],
        retain_until_ms: u64,
    ) -> Result<(), Error>;
    /// Resolve the immutable key. Never create, repair or replace during lookup.
    async fn read(&self, key: &str) -> Result<Option<ArchiveObject>, Error>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveReceipt {
    pub operation_id: String,
    pub version: String,
    pub object_sha256: String,
    pub retain_until_ms: u64,
    pub scope: ArchiveScope,
    pub start: DecisionAuditCursorSnapshot,
    pub end: EventCursor,
    /// None for a consumed page containing only non-Decision events.
    pub manifest: Option<DecisionAuditArchiveManifest>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    scope: ArchiveScope,
    start: DecisionAuditCursorSnapshot,
    end: EventCursor,
    event_sequence_sha256: String,
    segment: Option<DecisionAuditArchiveEnvelope>,
}

pub struct DecisionAuditArchiver {
    scope: ArchiveScope,
    source: Arc<dyn EventStore>,
    store: Arc<dyn ArchiveStore>,
    signer: Arc<dyn DecisionAuditSigner>,
    verifier: Arc<dyn DecisionAuditVerifier>,
    retain_until_ms: u64,
}

fn malformed() -> Error {
    Error::Decode("invalid audit archive page or receipt".into())
}

fn valid(s: &str) -> bool {
    !s.trim().is_empty() && !s.contains('\0')
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|_| malformed())
}

fn archive_error(err: DecisionAuditArchiveError) -> Error {
    match err {
        DecisionAuditArchiveError::Store(message) => Error::Store(message),
        _ => malformed(),
    }
}

fn sequence_digest(page: &EventPage) -> Result<String, Error> {
    let ids: Vec<_> = page.events.iter().map(|e| (&e.event_id, &e.kind)).collect();
    Ok(archive_digest(&encode(&ids)?))
}

impl DecisionAuditArchiver {
    pub fn new(
        scope: ArchiveScope,
        source: Arc<dyn EventStore>,
        store: Arc<dyn ArchiveStore>,
        signer: Arc<dyn DecisionAuditSigner>,
        verifier: Arc<dyn DecisionAuditVerifier>,
        retain_until_ms: u64,
    ) -> Result<Self, Error> {
        if !valid(&scope.source)
            || !valid(&scope.tenant)
            || !valid(&scope.consumer)
            || retain_until_ms <= now_unix_ms()
            || retain_until_ms > i64::MAX as u64
        {
            return Err(malformed());
        }
        Ok(Self {
            scope,
            source,
            store,
            signer,
            verifier,
            retain_until_ms,
        })
    }

    /// The key deliberately excludes page size and the current tail. A retry
    /// following a concurrent append must recover exactly the first writer's page.
    pub fn operation_id(
        &self,
        run: &str,
        start: &DecisionAuditCursorSnapshot,
    ) -> Result<String, Error> {
        if !valid(run)
            || start.position.as_ref().is_some_and(|c| c.run_id != run)
            || start.version.as_ref().is_some_and(|s| !valid(s))
        {
            return Err(malformed());
        }
        Ok(archive_digest(&encode(&(
            "decision-archive-v1",
            &self.scope,
            run,
            start,
        ))?))
    }

    /// Stage one immutable page. No cursor or source events are changed.
    pub async fn archive_page(
        &self,
        run: &str,
        start: &DecisionAuditCursorSnapshot,
        limit: usize,
    ) -> Result<Option<ArchiveReceipt>, Error> {
        if !(1..=MAX_ARCHIVE_EVENTS).contains(&limit) || self.retain_until_ms <= now_unix_ms() {
            return Err(malformed());
        }
        if let Some(receipt) = self.reconcile(run, start).await? {
            return Ok(Some(receipt));
        }
        let key = self.operation_id(run, start)?;
        let (events, end) =
            read_audit_page(self.source.as_ref(), run, start.position.as_ref(), limit).await?;
        if events.events.is_empty() {
            return Ok(None);
        }
        let mut records = Vec::new();
        for event in events
            .events
            .iter()
            .filter(|e| e.kind == EventKind::DecisionEvaluated)
        {
            let record = audit_record_from_payload(event.payload.as_ref().ok_or_else(malformed)?)?;
            if record.tenant_id != self.scope.tenant || !valid(&event.event_id) {
                return Err(malformed());
            }
            let signature = self.signer.sign(&event.event_id, &record)?;
            records.push(DecisionAuditArchiveRecord {
                event_id: event.event_id.clone(),
                record,
                signature,
            });
        }
        let segment = if records.is_empty() {
            None
        } else {
            Some(
                DecisionAuditArchiveEnvelope::new(
                    &self.scope.tenant,
                    &self.scope.consumer,
                    records,
                    Some(self.verifier.as_ref()),
                )
                .map_err(archive_error)?,
            )
        };
        let bytes = encode(&Page {
            scope: self.scope.clone(),
            start: start.clone(),
            end: end.ok_or_else(malformed)?,
            event_sequence_sha256: sequence_digest(&events)?,
            segment,
        })?;
        if bytes.len() > MAX_BYTES {
            return Err(Error::Store("audit archive page exceeds 16 MiB".into()));
        }
        self.store
            .create_if_absent(&key, &bytes, self.retain_until_ms)
            .await?;
        match self.reconcile(run, start).await {
            Ok(Some(receipt)) => Ok(Some(receipt)),
            Err(e @ Error::Decode(_)) => Err(e),
            _ => Err(Error::Unknown {
                operation_id: key,
                reason: "archive receipt unavailable".into(),
            }),
        }
    }

    /// Read the winning version and revalidate the original event range. No
    /// signing, publishing, cursor mutation or archive write occurs here.
    pub async fn reconcile(
        &self,
        run: &str,
        start: &DecisionAuditCursorSnapshot,
    ) -> Result<Option<ArchiveReceipt>, Error> {
        let key = self.operation_id(run, start)?;
        let Some(object) = self.store.read(&key).await? else {
            return Ok(None);
        };
        if object.retain_until_ms < self.retain_until_ms {
            return Err(malformed());
        }
        let page = self.decode(run, start, &object)?;
        let offset = start.position.as_ref().map_or(0, |p| p.offset);
        let count = page.end.offset.checked_sub(offset).ok_or_else(malformed)?;
        if !(1..=MAX_ARCHIVE_EVENTS).contains(&count) {
            return Err(malformed());
        }
        let (source, end) =
            read_audit_page(self.source.as_ref(), run, start.position.as_ref(), count).await?;
        if end.as_ref() != Some(&page.end)
            || sequence_digest(&source)? != page.event_sequence_sha256
        {
            return Err(malformed());
        }
        let mut records = page.segment.iter().flat_map(|s| &s.records);
        for event in source
            .events
            .iter()
            .filter(|e| e.kind == EventKind::DecisionEvaluated)
        {
            let item = records.next().ok_or_else(malformed)?;
            if item.event_id != event.event_id
                || audit_record_from_payload(event.payload.as_ref().ok_or_else(malformed)?)?
                    != item.record
            {
                return Err(malformed());
            }
        }
        if records.next().is_some() {
            return Err(malformed());
        }
        if let Some(segment) = &page.segment {
            segment
                .validate(Some(self.verifier.as_ref()))
                .map_err(archive_error)?;
        }
        if object.retain_until_ms <= now_unix_ms() {
            return Err(malformed());
        }
        Ok(Some(ArchiveReceipt {
            operation_id: key,
            version: object.version,
            object_sha256: archive_digest(&object.bytes),
            retain_until_ms: object.retain_until_ms,
            scope: page.scope,
            start: page.start,
            end: page.end,
            manifest: page.segment.map(|s| s.manifest),
        }))
    }

    fn decode(
        &self,
        run: &str,
        start: &DecisionAuditCursorSnapshot,
        object: &ArchiveObject,
    ) -> Result<Page, Error> {
        if !valid(&object.version) || object.bytes.len() > MAX_BYTES {
            return Err(malformed());
        }
        let page: Page = serde_json::from_slice(&object.bytes).map_err(|_| malformed())?;
        if page.scope != self.scope
            || page.start != *start
            || page.end.run_id != run
            || encode(&page)? != object.bytes
        {
            return Err(malformed());
        }
        if let Some(s) = &page.segment {
            if s.manifest.tenant_id != self.scope.tenant
                || s.manifest.consumer_id != self.scope.consumer
            {
                return Err(malformed());
            }
        }
        Ok(page)
    }

    /// Read using an independently preserved receipt even after source cleanup.
    pub async fn load(
        &self,
        receipt: &ArchiveReceipt,
    ) -> Result<Vec<DecisionAuditArchiveRecord>, Error> {
        let run = &receipt.end.run_id;
        let key = self.operation_id(run, &receipt.start)?;
        if receipt.scope != self.scope || key != receipt.operation_id {
            return Err(malformed());
        }
        let object = self.store.read(&key).await?.ok_or_else(malformed)?;
        if object.version != receipt.version
            || object.retain_until_ms != receipt.retain_until_ms
            || archive_digest(&object.bytes) != receipt.object_sha256
        {
            return Err(malformed());
        }
        let page = self.decode(run, &receipt.start, &object)?;
        if page.end != receipt.end
            || page.segment.as_ref().map(|s| &s.manifest) != receipt.manifest.as_ref()
        {
            return Err(malformed());
        }
        if let Some(segment) = page.segment {
            segment
                .validate(Some(self.verifier.as_ref()))
                .map_err(archive_error)?;
            Ok(segment.records)
        } else {
            Ok(Vec::new())
        }
    }

    /// Recheck storage, signatures and source before the subscription CAS.
    pub async fn acknowledge(
        &self,
        receipt: &ArchiveReceipt,
        cursors: &dyn DecisionAuditCursorStore,
    ) -> Result<(), Error> {
        let run = &receipt.end.run_id;
        if receipt.scope != self.scope
            || self.reconcile(run, &receipt.start).await?.as_ref() != Some(receipt)
        {
            return Err(malformed());
        }
        cursors
            .compare_and_set_snapshot(run, receipt.start.clone(), Some(receipt.end.clone()))
            .await
    }
}
