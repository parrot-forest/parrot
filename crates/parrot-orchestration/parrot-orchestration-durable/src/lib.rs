//! Portable file-backed implementations of the orchestration durable stores.
//!
//! The runtime only depends on the store traits. This crate provides a small
//! JSON-on-disk adapter suitable for local development, deterministic tests and
//! single-process deployments. Writes use a temporary file followed by rename,
//! so a completed record is never observed partially written.
//!
//! Disable default features for the standalone file stores and service protocol.
//! The default `workflow` feature retains the workflow files and inbox proof
//! checks. Enable `postgres-core` without defaults for the generic PostgreSQL
//! store, supervisor, operation receipts and worker queue. Use `postgres` for
//! Workflow deployments, including mixed graphs and their recovery.
//! For read-only operation receipt lookup use `receipt-http-core` without
//! defaults. The `receipt-http` feature also includes Workflow subflow lookup.
//!
//! # Recover a local lease without giving the previous owner write access
//!
//! Open the same directory and namespace after a restart. An active lease
//! excludes a second owner. Release it only when no operation is in flight.
//! If an external outcome is unknown, reconcile it before retrying.
//!
//! ```rust
//! use parrot_orchestration_durable::FileIdempotencyStore;
//! use parrot_orchestration_runtime::{DurableError, DurableNamespace, IdempotencyStore};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let directory = tempfile::tempdir()?;
//! let scope = DurableNamespace::new("catalog", "worker", "tenant", "run-1");
//! let first = FileIdempotencyStore::new_scoped(directory.path(), &scope);
//! let lease = first.claim_lease("refresh").await?.unwrap();
//! let reopened = FileIdempotencyStore::new_scoped(directory.path(), &scope);
//! assert!(reopened.claim_lease("refresh").await?.is_none());
//! first.release_lease(&lease).await?;
//! let replacement = reopened.claim_lease("refresh").await?.unwrap();
//! assert!(matches!(first.release_lease(&lease).await, Err(DurableError::Fenced)));
//! assert!(first.claim_lease("refresh").await?.is_none());
//! reopened.release_lease(&replacement).await?;
//! # Ok(())
//! # }
//! ```

use async_trait::async_trait;
use parrot_orchestration_core::OrchestrationEvent;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, DurableError, DurableNamespace,
    EventStore, IdempotencyLease, IdempotencyStore, Lease, LeaseStore, OutboxRecord, OutboxStore,
    RunCheckpoint, RunResult, TimerClaim, TimerRecord, TimerStore,
};
#[cfg(feature = "workflow")]
use parrot_workflow_core::compensation::{
    CompensationClaim, CompensationLedger, CompensationProgress, CompensationReceipt,
    CompensationScope,
};
#[cfg(feature = "workflow")]
use parrot_workflow_core::{
    activity::ActivityKey, CompensationEntry, CompensationRegistration, CompensationRunRecord,
    CompensationStack, CompensationStateStore, ExternalEvent, ExternalEventClaim,
    ExternalEventInbox, HumanTaskDecision, HumanTaskRecord, HumanTaskStore, SubflowRecord,
    SubflowStatus, SubflowStore,
};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

#[cfg(feature = "workflow")]
mod activity;
#[cfg(feature = "workflow")]
mod workflow_files;
#[cfg(any(feature = "workflow", feature = "postgres-core"))]
#[derive(Clone, PartialEq, Serialize, serde::Deserialize)]
struct EventConsumer {
    application: String,
    runtime: String,
    run: String,
    version: u64,
    node: String,
    step: String,
    attempt: u32,
}

#[cfg(any(feature = "workflow", feature = "postgres-core"))]
impl From<&parrot_orchestration_core::NodeContext> for EventConsumer {
    fn from(ctx: &parrot_orchestration_core::NodeContext) -> Self {
        Self {
            application: ctx.application_id.clone(),
            runtime: ctx.runtime_id.clone(),
            run: ctx.run_id.clone(),
            version: ctx.flow_version,
            node: ctx.node_id.clone(),
            step: ctx.step_id.clone(),
            attempt: ctx.attempt,
        }
    }
}
#[cfg(feature = "workflow")]
use workflow_files::{event_digest, StoredEventClaim};
#[cfg(feature = "workflow")]
pub use workflow_files::{
    FileCompensationStack, FileCompensationStateStore, FileExternalEventInbox, FileHumanTaskStore,
    FileSubflowStore,
};
mod feed;
mod profile;
pub use profile::{SingleProcessRuntime, SingleProcessTestConfig};
#[cfg(feature = "postgres-core")]
pub mod postgres;
#[cfg(feature = "workflow")]
pub use activity::FileActivityStore;
pub mod service;

const RUN_LEASE_PREFIX: &str = "parrot:run-lease:v1:";

fn increment_outbox_attempts(record: &mut OutboxRecord) -> Result<(), DurableError> {
    record.attempts = record
        .attempts
        .checked_add(1)
        .ok_or(DurableError::Conflict)?;
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum FileStoreError {
    #[error("file store IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("file store JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<FileStoreError> for DurableError {
    fn from(error: FileStoreError) -> Self {
        DurableError::Store(error.to_string())
    }
}

#[derive(Clone)]
struct FileStore {
    root: Arc<PathBuf>,
    #[cfg(test)]
    publish_unix_ms: Option<u64>,
    fail_write: Option<Arc<std::sync::atomic::AtomicBool>>,
    ambiguous_legacy_root: Option<Arc<PathBuf>>,
    lock: Arc<Mutex<()>>,
}

use parrot_orchestration_runtime::EventRetention;

#[derive(Clone, Debug, Default, Serialize, serde::Deserialize)]
struct FileAtomicRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention: Option<EventRetention>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    feed_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    feed: Option<feed::StoredFeed>,
    checkpoint: Option<RunCheckpoint>,
    events: Vec<parrot_orchestration_core::OrchestrationEvent>,
    effects: std::collections::BTreeMap<String, OutboxRecord>,
}

impl FileAtomicRecord {
    fn set_checkpoint(&mut self, cp: RunCheckpoint) -> Result<(), DurableError> {
        if self.retention.is_some() {
            return Err(DurableError::Fenced);
        }
        // A bound inbox consults the standalone checkpoint file, never this
        // aggregate. Preserve historical proofs but cannot issue new ones.
        if checkpoint_delta(self.checkpoint.as_ref(), &cp)?
            .iter()
            .any(is_workflow_input)
        {
            return Err(DurableError::Conflict);
        }
        self.checkpoint = Some(cp);
        Ok(())
    }
}

/// A single-file local implementation of the runtime's atomic commit
/// contract. The aggregate is replaced with fsync+rename under one lease, so
/// local recovery never observes a checkpoint without its event/effect batch.
#[derive(Clone)]
pub struct FileAtomicDurableStore {
    store: FileStore,
    namespace: Option<DurableNamespace>,
}

impl FileAtomicDurableStore {
    // Direct enqueues do not carry a run ID. Existing records in older
    // checkpoint aggregates are still discoverable by outbox ID.
    const DIRECT: &'static str = "service-outbox";

    async fn lock_effects(&self) -> Result<FileLockGuard, DurableError> {
        self.store
            .acquire_file_lock("atomic-outbox", "namespace")
            .await
            .map_err(DurableError::from)
    }

    async fn effect_owner(&self, id: &str) -> Result<Option<(String, OutboxRecord)>, DurableError> {
        let mut found = None;
        self.scan_effects(|owner, effect| {
            if effect.outbox_id == id {
                found = Some((owner.into(), effect));
            }
            Ok(())
        })
        .await?;
        Ok(found)
    }

    // One pass per batch. Legacy ambiguous IDs must not reach a dispatcher.
    async fn scan_effects(
        &self,
        mut visit: impl FnMut(&str, OutboxRecord) -> Result<(), DurableError> + Send,
    ) -> Result<(), DurableError> {
        let mut seen = std::collections::BTreeSet::new();
        for path in self
            .store
            .read_dir_files("atomic")
            .await
            .map_err(DurableError::from)?
        {
            let Some(row) = self
                .store
                .read::<FileAtomicRecord>(&path)
                .await
                .map_err(DurableError::from)?
            else {
                continue;
            };
            if row.effects.is_empty() {
                continue;
            }
            let owner = row
                .checkpoint
                .as_ref()
                .map_or(Self::DIRECT, |cp| cp.run_id.as_str());
            if self.store.path("atomic", owner) != path {
                return Err(DurableError::Conflict);
            }
            for (id, effect) in row.effects {
                if effect.outbox_id != id || !seen.insert(id) {
                    return Err(DurableError::Conflict);
                }
                visit(owner, effect)?;
            }
        }
        Ok(())
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            namespace: None,
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            namespace: Some(namespace.clone()),
        }
    }

    async fn load_record(&self, run_id: &str) -> Result<FileAtomicRecord, DurableError> {
        self.store
            .read(&self.store.path("atomic", run_id))
            .await
            .map_err(|error| DurableError::Store(error.to_string()))
            .map(|record| record.unwrap_or_default())
    }
}

/// Reference multi-store backend used by the company Durable Service fixture.
/// The atomic aggregate owns checkpoint, event and outbox records. Lease,
/// idempotency and timer records use their own namespace-scoped files while
/// preserving the same runtime traits and error semantics.
#[derive(Clone)]
pub struct FileDurableServiceStore {
    atomic: FileAtomicDurableStore,
    idempotency: FileIdempotencyStore,
    lease: FileLeaseStore,
    timer: FileTimerStore,
}

impl FileDurableServiceStore {
    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        let root = root.into();
        Self {
            atomic: FileAtomicDurableStore::new_scoped(root.clone(), namespace),
            idempotency: FileIdempotencyStore::new_scoped(root.clone(), namespace),
            lease: FileLeaseStore::new_scoped(root.clone(), namespace),
            timer: FileTimerStore::new_scoped(root, namespace),
        }
    }
}

#[async_trait]
impl AtomicDurableStore for FileDurableServiceStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        self.atomic.commit(request).await
    }

    async fn commit_with_validity(
        &self,
        request: DurableCommitRequest,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        self.atomic.commit_with_validity(request, validity).await
    }
}

#[async_trait]
impl CheckpointStore for FileDurableServiceStore {
    fn atomic_store(&self) -> Option<&dyn parrot_orchestration_runtime::RuntimeAtomicStore> {
        Some(self)
    }
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.atomic.load(run_id).await
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        self.atomic.save(checkpoint).await
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        self.atomic.bind_run_tenant(run_id, tenant_id).await
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        self.atomic.run_tenant(run_id).await
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        self.atomic
            .compare_and_set(run_id, expected_version, checkpoint)
            .await
    }

    async fn compare_and_set_fenced(
        &self,
        run_id: &str,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        self.atomic
            .compare_and_set_fenced(run_id, expected_version, fencing_token, checkpoint)
            .await
    }
}

impl parrot_orchestration_runtime::AtomicEventStore for FileDurableServiceStore {}
impl parrot_orchestration_runtime::AtomicEventStore for FileAtomicDurableStore {}
impl parrot_orchestration_runtime::AtomicEventStore for FileEventStore {}

#[async_trait]
impl EventStore for FileDurableServiceStore {
    async fn append(
        &self,
        event: parrot_orchestration_core::OrchestrationEvent,
    ) -> Result<(), DurableError> {
        self.atomic.append(event).await
    }

    async fn read(
        &self,
        run_id: &str,
    ) -> Result<Vec<parrot_orchestration_core::OrchestrationEvent>, DurableError> {
        self.atomic.read(run_id).await
    }

    async fn append_batch(
        &self,
        events: Vec<parrot_orchestration_core::OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        self.atomic.append_batch(events).await
    }

    async fn append_batch_if(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<parrot_orchestration_core::OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        self.atomic
            .append_batch_if(run_id, expected_sequence, events)
            .await
    }

    async fn read_from(
        &self,
        run_id: &str,
        cursor: Option<&parrot_orchestration_runtime::EventCursor>,
        limit: usize,
    ) -> Result<parrot_orchestration_runtime::EventPage, DurableError> {
        self.atomic.read_from(run_id, cursor, limit).await
    }
}

#[async_trait]
impl OutboxStore for FileDurableServiceStore {
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        self.atomic.enqueue(record).await
    }

    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError> {
        self.atomic.pending(tenant_id, limit).await
    }

    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError> {
        self.atomic.ack(outbox_id).await
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        self.atomic.nack(outbox_id).await
    }

    async fn ack_for_tenant(&self, tenant: &str, id: &str) -> Result<(), DurableError> {
        self.atomic.ack_for_tenant(tenant, id).await
    }

    async fn nack_for_tenant(&self, tenant: &str, id: &str) -> Result<(), DurableError> {
        self.atomic.nack_for_tenant(tenant, id).await
    }
}

#[async_trait]
impl IdempotencyStore for FileDurableServiceStore {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        self.idempotency.get(key).await
    }

    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError> {
        self.idempotency.put(key, result).await
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        self.idempotency.claim_lease(key).await
    }

    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), DurableError> {
        self.idempotency.put_lease(lease, result).await
    }

    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        self.idempotency.renew_lease(lease, ttl_ms).await
    }

    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        self.idempotency.release_lease(lease).await
    }

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        self.idempotency.claim(key).await
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        self.idempotency.release(key).await
    }
}

#[async_trait]
impl LeaseStore for FileDurableServiceStore {
    async fn acquire(
        &self,
        key: String,
        owner: String,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        self.lease.acquire(key, owner, now_unix_ms, ttl_ms).await
    }

    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        self.lease
            .renew(key, owner, fencing_token, now_unix_ms, ttl_ms)
            .await
    }

    async fn release_fenced(&self, lease: &Lease) -> Result<(), DurableError> {
        self.lease.release_fenced(lease).await
    }
}

#[async_trait]
impl TimerStore for FileDurableServiceStore {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        self.timer.schedule(timer).await
    }

    #[allow(deprecated)]
    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError> {
        self.timer.due(now_unix_ms).await
    }

    async fn claim_due(
        &self,
        now_unix_ms: u64,
        owner: String,
        ttl_ms: u64,
    ) -> Result<Vec<TimerClaim>, DurableError> {
        self.timer.claim_due(now_unix_ms, owner, ttl_ms).await
    }

    async fn ack(&self, claim: &TimerClaim) -> Result<(), DurableError> {
        self.timer.ack(claim).await
    }

    async fn nack(&self, claim: &TimerClaim, retry_at_unix_ms: u64) -> Result<(), DurableError> {
        self.timer.nack(claim, retry_at_unix_ms).await
    }
}

#[async_trait]
impl AtomicDurableStore for FileAtomicDurableStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        self.commit_with_validity(request, None).await
    }

    async fn commit_with_validity(
        &self,
        request: DurableCommitRequest,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| DurableError::Store(error.to_string()))?;
        let run_id = request.checkpoint.run_id.clone();
        // Always reserve the outbox namespace before taking the run lock.
        let _effects = if request.effects.is_empty() {
            None
        } else {
            Some(self.lock_effects().await?)
        };
        let _file_guard = self
            .store
            .acquire_file_lock("atomic", &run_id)
            .await
            .map_err(|error| DurableError::Store(error.to_string()))?;
        let mut record = self.load_record(&run_id).await?;
        if record
            .checkpoint
            .as_ref()
            .is_some_and(|checkpoint| checkpoint.fencing_token > request.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        if record
            .checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.checkpoint_version)
            .unwrap_or(0)
            != request.expected_checkpoint_version
        {
            return Err(DurableError::Conflict);
        }
        let request = request.prepare()?;
        let mut new_events = Vec::new();
        let mut seen_events = std::collections::BTreeMap::new();
        for event in &request.events {
            if event.run_id != run_id {
                return Err(DurableError::Conflict);
            }
            if let Some(existing) = record
                .events
                .iter()
                .find(|value| value.event_id == event.event_id)
            {
                if existing != event {
                    return Err(DurableError::Conflict);
                }
                continue;
            }
            if let Some(existing) = seen_events.get(&event.event_id) {
                if existing != event {
                    return Err(DurableError::Conflict);
                }
            } else {
                seen_events.insert(event.event_id.clone(), event.clone());
                new_events.push(event.clone());
            }
        }
        if record.events.len() as u64 != request.expected_event_sequence && !new_events.is_empty() {
            return Err(DurableError::Conflict);
        }
        self.stage(&run_id, &mut record, Some(&request.checkpoint), new_events)?;
        record.set_checkpoint(request.checkpoint)?;
        if !request.effects.is_empty() {
            let mut added: BTreeMap<_, _> = request
                .effects
                .into_iter()
                .map(|effect| (effect.outbox_id.clone(), effect))
                .collect();
            self.scan_effects(|_, existing| {
                if let Some(candidate) = added.remove(&existing.outbox_id) {
                    if !existing.same_effect(&candidate) {
                        return Err(DurableError::Conflict);
                    }
                }
                Ok(())
            })
            .await?;
            record.effects.append(&mut added);
        }
        let published = self
            .store
            .write_with_validity(&self.store.path("atomic", &run_id), &record, validity)
            .await?;
        if !published {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }
}

impl FileAtomicDurableStore {
    pub async fn checkpoint(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        Ok(self.load_record(run_id).await?.checkpoint)
    }

    pub async fn events(
        &self,
        run_id: &str,
    ) -> Result<Vec<parrot_orchestration_core::OrchestrationEvent>, DurableError> {
        Ok(self.load_record(run_id).await?.events)
    }

    pub async fn pending_effects(&self, run_id: &str) -> Result<Vec<OutboxRecord>, DurableError> {
        Ok(self
            .load_record(run_id)
            .await?
            .effects
            .into_values()
            .filter(|effect| !effect.delivered)
            .collect())
    }
}

#[async_trait]
impl CheckpointStore for FileAtomicDurableStore {
    fn atomic_store(&self) -> Option<&dyn parrot_orchestration_runtime::RuntimeAtomicStore> {
        Some(self)
    }
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.checkpoint(run_id).await
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let run_id = checkpoint.run_id.clone();
        let _file_guard = self
            .store
            .acquire_file_lock("atomic", &run_id)
            .await
            .map_err(DurableError::from)?;
        let mut record = self.load_record(&run_id).await?;
        if record
            .checkpoint
            .as_ref()
            .is_some_and(|current| current.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        record.set_checkpoint(checkpoint)?;
        self.store
            .write(&self.store.path("atomic", &run_id), &record)
            .await
            .map_err(DurableError::from)
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        if run_id.trim().is_empty() || tenant_id.trim().is_empty() {
            return Err(DurableError::Store(
                "run and tenant ids must be non-empty".into(),
            ));
        }
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("tenants", run_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("tenants", run_id);
        if let Some(existing) = self
            .store
            .read::<String>(&path)
            .await
            .map_err(DurableError::from)?
        {
            if existing != tenant_id {
                return Err(DurableError::Conflict);
            }
            return Ok(());
        }
        self.store
            .write(&path, &tenant_id.to_owned())
            .await
            .map_err(DurableError::from)
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        self.store
            .read(&self.store.path("tenants", run_id))
            .await
            .map_err(DurableError::from)
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("atomic", run_id)
            .await
            .map_err(DurableError::from)?;
        let mut record = self.load_record(run_id).await?;
        if record
            .checkpoint
            .as_ref()
            .map(|current| current.checkpoint_version)
            .unwrap_or(0)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        if record
            .checkpoint
            .as_ref()
            .is_some_and(|current| current.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        record.set_checkpoint(checkpoint.for_cas(run_id, expected_version)?)?;
        self.store
            .write(&self.store.path("atomic", run_id), &record)
            .await
            .map_err(DurableError::from)
    }

    async fn compare_and_set_fenced(
        &self,
        run_id: &str,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        if checkpoint.fencing_token != fencing_token {
            return Err(DurableError::Fenced);
        }
        self.compare_and_set(run_id, expected_version, checkpoint)
            .await
    }
}

#[async_trait]
impl EventStore for FileAtomicDurableStore {
    async fn retention(&self, run_id: &str) -> Result<Option<EventRetention>, DurableError> {
        Ok(self.load_record(run_id).await?.retention)
    }

    async fn trim_completed_prefix(
        &self,
        checkpoint: &RunCheckpoint,
        expected: EventRetention,
        total: usize,
        prefix: &[parrot_orchestration_core::OrchestrationEvent],
    ) -> Result<(), DurableError> {
        let key = &checkpoint.run_id;
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _lease = self
            .store
            .acquire_file_lock("atomic", key)
            .await
            .map_err(DurableError::from)?;
        let mut record = self.load_record(key).await?;
        if record.checkpoint.as_ref() != Some(checkpoint) {
            return Err(DurableError::Conflict);
        }
        record.retention = Some(expected.trim(
            record.retention,
            checkpoint,
            total,
            &mut record.events,
            prefix,
        )?);
        self.store
            .write(&self.store.path("atomic", key), &record)
            .await
            .map_err(DurableError::from)
    }

    async fn read_from(
        &self,
        run_id: &str,
        cursor: Option<&parrot_orchestration_runtime::EventCursor>,
        limit: usize,
    ) -> Result<parrot_orchestration_runtime::EventPage, DurableError> {
        let record = self.load_record(run_id).await?;
        record
            .retention
            .unwrap_or(EventRetention {
                first: 0,
                binding: [0; 32],
            })
            .page(run_id, cursor, limit, &record.events)
    }

    async fn append(
        &self,
        event: parrot_orchestration_core::OrchestrationEvent,
    ) -> Result<(), DurableError> {
        let run_id = event.run_id.clone();
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("atomic", &run_id)
            .await
            .map_err(DurableError::from)?;
        let mut record = self.load_record(&run_id).await?;
        if record.retention.is_some() {
            return Err(DurableError::Fenced);
        }
        validate_event_batch(&run_id, &record.events, std::slice::from_ref(&event))?;
        if record.events.iter().any(|e| e.event_id == event.event_id) {
            return Ok(());
        }
        self.stage(&run_id, &mut record, None, vec![event])?;
        self.store
            .write(&self.store.path("atomic", &run_id), &record)
            .await
            .map_err(DurableError::from)
    }

    async fn read(
        &self,
        run_id: &str,
    ) -> Result<Vec<parrot_orchestration_core::OrchestrationEvent>, DurableError> {
        self.events(run_id).await
    }

    async fn append_batch_if(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<parrot_orchestration_core::OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("atomic", run_id)
            .await
            .map_err(DurableError::from)?;
        let mut record = self.load_record(run_id).await?;
        if record.retention.is_some() {
            return Err(DurableError::Fenced);
        }
        validate_event_batch(run_id, &record.events, &events)?;
        let replay = events.iter().all(|event| {
            record
                .events
                .iter()
                .find(|existing| existing.event_id == event.event_id)
                .is_some_and(|existing| existing == event)
        });
        if record.events.len() as u64 != expected_sequence && !replay {
            return Err(DurableError::Conflict);
        }
        let mut added = Vec::new();
        for event in events {
            if !record
                .events
                .iter()
                .any(|existing| existing.event_id == event.event_id)
            {
                append_event_checked(&mut added, event)?;
            }
        }
        self.stage(run_id, &mut record, None, added)?;
        self.store
            .write(&self.store.path("atomic", run_id), &record)
            .await
            .map_err(DurableError::from)
    }
}

#[async_trait]
impl OutboxStore for FileAtomicDurableStore {
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _effects = self.lock_effects().await?;
        if let Some((_, existing)) = self.effect_owner(&record.outbox_id).await? {
            return if existing.same_effect(&record) {
                Ok(())
            } else {
                Err(DurableError::Conflict)
            };
        }
        let run_id = Self::DIRECT;
        let _file_guard = self
            .store
            .acquire_file_lock("atomic", run_id)
            .await
            .map_err(DurableError::from)?;
        let mut current = self.load_record(run_id).await?;
        current.effects.insert(record.outbox_id.clone(), record);
        self.store
            .write(&self.store.path("atomic", run_id), &current)
            .await
            .map_err(DurableError::from)
    }

    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut pending = Vec::new();
        self.scan_effects(|_, effect| {
            if pending.len() < limit && effect.tenant_id == tenant_id && !effect.delivered {
                pending.push(effect);
            }
            Ok(())
        })
        .await?;
        Ok(pending)
    }

    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError> {
        self.mutate_effect(outbox_id, None, true).await
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        self.mutate_effect(outbox_id, None, false).await
    }

    async fn ack_for_tenant(&self, tenant: &str, id: &str) -> Result<(), DurableError> {
        self.mutate_effect(id, Some(tenant), true).await
    }

    async fn nack_for_tenant(&self, tenant: &str, id: &str) -> Result<(), DurableError> {
        self.mutate_effect(id, Some(tenant), false).await
    }
}

impl FileAtomicDurableStore {
    async fn mutate_effect(
        &self,
        outbox_id: &str,
        tenant: Option<&str>,
        delivered: bool,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        let _effects = self.lock_effects().await?;
        let (run, original) = self
            .effect_owner(outbox_id)
            .await?
            .ok_or(DurableError::Conflict)?;
        let _file_guard = self
            .store
            .acquire_file_lock("atomic", &run)
            .await
            .map_err(DurableError::from)?;
        let mut record = self.load_record(&run).await?;
        let effect = record
            .effects
            .get_mut(outbox_id)
            .ok_or(DurableError::Conflict)?;
        if !effect.same_effect(&original)
            || tenant.is_some_and(|t| t.trim().is_empty() || effect.tenant_id != t)
        {
            return Err(DurableError::Conflict);
        }
        if delivered {
            effect.delivered = true;
        } else if !effect.delivered {
            increment_outbox_attempts(effect)?;
        }
        self.store
            .write(&self.store.path("atomic", &run), &record)
            .await
            .map_err(DurableError::from)
    }
}

struct FileLockGuard {
    // A stable inode is shared by all contenders. Closing the handle releases
    // ownership even if the process exited without running destructors.
    _file: std::fs::File,
}

#[derive(Clone, Debug, Serialize, serde::Deserialize)]
struct LockRecord {
    owner_pid: u32,
    token: String,
    created_unix_ms: u64,
    expires_unix_ms: u64,
}

const FILE_LOCK_GRACE_MS: u64 = 5_000;
const INPUT_PREFIX: &str = "parrot.workflow.receipt.v1:";

fn is_workflow_input(event: &OrchestrationEvent) -> bool {
    event.kind == parrot_orchestration_core::EventKind::ExternalEventAccepted
        && event.event_id.starts_with(INPUT_PREFIX)
}

fn checkpoint_delta<'a>(
    current: Option<&RunCheckpoint>,
    next: &'a RunCheckpoint,
) -> Result<&'a [OrchestrationEvent], DurableError> {
    let previous = current.map_or(&[][..], |old| old.events.as_slice());
    match next.events.strip_prefix(previous) {
        Some(added) => Ok(added),
        None if previous.iter().any(is_workflow_input) => Err(DurableError::Conflict),
        None => Ok(&next.events),
    }
}

impl FileStore {
    fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Arc::new(root.into()),
            #[cfg(test)]
            publish_unix_ms: None,
            fail_write: None,
            ambiguous_legacy_root: None,
            lock: Arc::new(Mutex::new(())),
        }
    }

    fn namespaced(root: impl Into<PathBuf>, namespace: &str) -> Self {
        let root = root.into().join("namespaces").join(encode_key(namespace));
        Self::new(root)
    }

    fn scoped(root: impl Into<PathBuf>, scope: &DurableNamespace) -> Self {
        let root = root.into();
        let key = scope.key();
        let mut store = Self::namespaced(&root, &key);
        if !key.contains('/') {
            let legacy = [
                scope.application_id.as_str(),
                scope.runtime_id.as_str(),
                scope.tenant_id.as_str(),
                scope.run_id.as_str(),
            ]
            .join("/");
            // v1 hex names longer than 255 bytes could never be created on
            // supported filesystems. Never read or adopt an ambiguous ledger.
            if legacy.len() <= 127 {
                store.ambiguous_legacy_root =
                    Some(Arc::new(root.join("namespaces").join(encode_key(&legacy))));
            }
        }
        store
    }

    async fn check_legacy(&self) -> Result<(), FileStoreError> {
        if let Some(path) = &self.ambiguous_legacy_root {
            match tokio::fs::symlink_metadata(path.as_path()).await {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "ambiguous legacy namespace requires offline reconciliation",
                    )
                    .into())
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    async fn ensure_root(&self) -> Result<(), FileStoreError> {
        self.check_legacy().await?;
        tokio::fs::create_dir_all(self.root.as_path()).await?;
        Ok(())
    }

    async fn acquire_file_lock(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<FileLockGuard, FileStoreError> {
        self.check_legacy().await?;
        let lock_dir = self.root.join(".locks");
        tokio::fs::create_dir_all(&lock_dir).await?;
        let name = encode_key(&format!("{namespace}:{key}"));
        let path = lock_dir.join(format!("{name}.lck"));
        let legacy = lock_dir.join(format!("{name}.lock"));
        let file = tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .await?
            .into_std()
            .await;
        for _ in 0..200 {
            match file.try_lock() {
                Ok(()) => {
                    // Old writers must be drained before migration. Never ignore
                    // an invalid or live legacy marker, even with an OS lock.
                    match tokio::fs::read(&legacy).await {
                        Ok(bytes) => {
                            let record: LockRecord = serde_json::from_slice(&bytes)?;
                            if record.expires_unix_ms.saturating_add(FILE_LOCK_GRACE_MS)
                                > now_unix_ms()
                                || process_exists(record.owner_pid)
                            {
                                return Err(FileStoreError::Io(std::io::Error::new(
                                    std::io::ErrorKind::WouldBlock,
                                    "legacy writer lock present",
                                )));
                            }
                            tokio::fs::remove_file(&legacy).await?;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                    return Ok(FileLockGuard { _file: file });
                }
                Err(std::fs::TryLockError::WouldBlock) => {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
                Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
            }
        }
        Err(FileStoreError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "file store lock acquisition timed out",
        )))
    }

    fn path(&self, namespace: &str, key: &str) -> PathBuf {
        self.root
            .join(namespace)
            .join(format!("{}.json", encode_key(key)))
    }

    async fn read<T: DeserializeOwned>(&self, path: &Path) -> Result<Option<T>, FileStoreError> {
        self.check_legacy().await?;
        match tokio::fs::read(path).await {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn write<T: Serialize>(&self, path: &Path, value: &T) -> Result<(), FileStoreError> {
        self.write_with_validity(path, value, None)
            .await
            .map(|_| ())
    }

    async fn write_before<T: Serialize>(
        &self,
        path: &Path,
        value: &T,
        expires_unix_ms: u64,
    ) -> Result<(), DurableError> {
        if !self
            .write_with_validity(path, value, Some(0..expires_unix_ms))
            .await?
        {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }

    async fn write_with_validity<T: Serialize>(
        &self,
        path: &Path,
        value: &T,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<bool, FileStoreError> {
        self.check_legacy().await?;
        if self
            .fail_write
            .as_ref()
            .is_some_and(|f| f.swap(false, std::sync::atomic::Ordering::AcqRel))
        {
            return Err(std::io::Error::other("injected checkpoint write failure").into());
        }
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let bytes = serde_json::to_vec_pretty(value)?;
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let temp = path.with_extension(format!("json.tmp-{}-{nonce}", std::process::id()));
        let mut file = tokio::fs::File::create_new(&temp).await?;
        file.write_all(&bytes).await?;
        file.sync_all().await?;
        drop(file);
        #[cfg(not(test))]
        let now = now_unix_ms;
        #[cfg(test)]
        let now = {
            let at_publish = self.publish_unix_ms;
            move || at_publish.unwrap_or_else(now_unix_ms)
        };
        // Check the lease inside the worker. Waiting for a blocking thread
        // after checking the deadline can publish an expired owner's write.
        let dest = path.to_owned();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            #[cfg(windows)]
            let result = replace_windows(&temp, &dest, validity, now, || tx.is_closed());
            #[cfg(not(windows))]
            let result = (|| -> std::io::Result<bool> {
                if tx.is_closed() || validity.is_some_and(|window| !window.contains(&now())) {
                    return Ok(false);
                }
                std::fs::rename(&temp, &dest)?;
                if let Some(parent) = dest.parent() {
                    std::fs::File::open(parent)?.sync_all()?;
                }
                Ok(true)
            })();
            if !matches!(result, Ok(true)) {
                // Only this writer's unpublished temporary file is ours.
                let _ = std::fs::remove_file(temp);
            }
            let _ = tx.send(result);
        });
        Ok(rx.await.map_err(std::io::Error::other)??)
    }

    async fn remove(&self, path: &Path) -> Result<(), FileStoreError> {
        self.check_legacy().await?;
        match tokio::fs::remove_file(path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    async fn read_dir_files(&self, kind: &str) -> Result<Vec<PathBuf>, FileStoreError> {
        self.check_legacy().await?;
        let directory = self.root.join(kind);
        let mut entries = match tokio::fs::read_dir(directory).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut paths = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            // A crash may leave a complete JSON document in an unpublished
            // .json.tmp-* file. Never infer commitment from parseability.
            if entry.path().extension().is_some_and(|ext| ext == "json")
                && entry.file_type().await?.is_file()
            {
                paths.push(entry.path());
            }
        }
        paths.sort();
        Ok(paths)
    }
}

// A reader may briefly keep a Windows handle without FILE_SHARE_DELETE.
// Bound the retry window and check admission again after every wait.
#[cfg(any(windows, test))]
fn retry_windows_replace(
    validity: Option<std::ops::Range<u64>>,
    now: impl Fn() -> u64,
    cancelled: impl Fn() -> bool,
    mut publish: impl FnMut() -> std::io::Result<()>,
    mut wait: impl FnMut(std::time::Duration),
) -> std::io::Result<bool> {
    let mut delays = [2, 4, 8, 16, 32, 64].into_iter();
    loop {
        if cancelled()
            || validity
                .as_ref()
                .is_some_and(|window| !window.contains(&now()))
        {
            return Ok(false);
        }
        match publish() {
            Ok(()) => return Ok(true),
            // ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION.
            Err(err) if matches!(err.raw_os_error(), Some(5 | 32 | 33)) => {
                let Some(ms) = delays.next() else {
                    return Err(err);
                };
                wait(std::time::Duration::from_millis(ms));
            }
            Err(err) => return Err(err),
        }
    }
}

#[cfg(windows)]
fn replace_windows(
    temp: &Path,
    dest: &Path,
    validity: Option<std::ops::Range<u64>>,
    now: impl Fn() -> u64,
    cancelled: impl Fn() -> bool,
) -> std::io::Result<bool> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    };
    // Both names share the same directory. Canonicalize the parent to support
    // long Windows paths even when the destination does not exist yet.
    let parent = temp
        .parent()
        .ok_or(std::io::ErrorKind::InvalidInput)?
        .canonicalize()?;
    let wide = |path: &Path| -> std::io::Result<Vec<u16>> {
        let name = path.file_name().ok_or(std::io::ErrorKind::InvalidInput)?;
        Ok(parent
            .join(name)
            .as_os_str()
            .encode_wide()
            .chain([0])
            .collect())
    };
    let from = wide(temp)?;
    let to = wide(dest)?;
    retry_windows_replace(
        validity,
        now,
        cancelled,
        || {
            // SAFETY: both NUL-terminated buffers live through the synchronous call.
            if unsafe {
                MoveFileExW(
                    from.as_ptr(),
                    to.as_ptr(),
                    MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
                )
            } == 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        },
        std::thread::sleep,
    )
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn unique_nonce() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

fn process_exists(pid: u32) -> bool {
    if pid == std::process::id() {
        return true;
    }
    #[cfg(unix)]
    {
        // kill(pid, 0) checks process existence without sending a signal. EPERM
        // still means that the process exists but is not inspectable by us.
        let result = unsafe { libc::kill(pid as libc::pid_t, 0) };
        result == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{
            CloseHandle, GetLastError, ERROR_INVALID_PARAMETER, WAIT_OBJECT_0,
        };
        use windows_sys::Win32::System::Threading::{
            OpenProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE,
        };
        // Only a missing PID or a signalled process permits reclamation.
        // Access denied must preserve the lock.
        unsafe {
            let handle = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
            if handle.is_null() {
                return GetLastError() != ERROR_INVALID_PARAMETER;
            }
            let status = WaitForSingleObject(handle, 0);
            CloseHandle(handle);
            status != WAIT_OBJECT_0
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        true
    }
}

fn encode_key(key: &str) -> String {
    encode_bytes(key.as_bytes())
}

fn encode_bytes(key: &[u8]) -> String {
    let mut encoded = String::with_capacity(key.len() * 2);
    for byte in key {
        use std::fmt::Write;
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

fn validate_event_batch(
    run_id: &str,
    current: &[parrot_orchestration_core::OrchestrationEvent],
    batch: &[parrot_orchestration_core::OrchestrationEvent],
) -> Result<(), DurableError> {
    let mut seen = std::collections::HashMap::new();
    for event in batch {
        if batch.len() > 1
            && seen
                .insert(&event.event_id, event)
                .is_some_and(|previous| previous != event)
        {
            return Err(DurableError::Conflict);
        }
        if event.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        if let Some(existing) = current
            .iter()
            .find(|existing| existing.event_id == event.event_id)
        {
            if existing != event {
                return Err(DurableError::Conflict);
            }
        }
    }
    Ok(())
}

fn append_event_checked(
    current: &mut Vec<parrot_orchestration_core::OrchestrationEvent>,
    event: parrot_orchestration_core::OrchestrationEvent,
) -> Result<(), DurableError> {
    if let Some(existing) = current
        .iter()
        .find(|existing| existing.event_id == event.event_id)
    {
        if existing == &event {
            return Ok(());
        }
        return Err(DurableError::Conflict);
    }
    current.push(event);
    Ok(())
}

#[derive(Clone)]
pub struct FileCheckpointStore {
    store: FileStore,
}

impl FileCheckpointStore {
    // The checkpoint lock is already held. Inbox recovery reads the atomically
    // replaced checkpoint without taking that lock, so the reverse order is
    // never needed. Hold the inbox lock until the new proof is durable.
    async fn write_with_inputs(
        &self,
        path: &Path,
        current: Option<&RunCheckpoint>,
        cp: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        let added = checkpoint_delta(current, cp)?;
        if !added.iter().any(is_workflow_input) {
            self.store.write(path, cp).await?;
            return Ok(());
        }
        // A lean host must never acknowledge an input it cannot authenticate.
        #[cfg(not(feature = "workflow"))]
        return Err(DurableError::Conflict);
        #[cfg(feature = "workflow")]
        self.commit_inputs(path, current, cp, added).await
    }

    #[cfg(feature = "workflow")]
    async fn commit_inputs(
        &self,
        path: &Path,
        current: Option<&RunCheckpoint>,
        cp: &RunCheckpoint,
        added: &[OrchestrationEvent],
    ) -> Result<(), DurableError> {
        let old = current.ok_or(DurableError::Conflict)?;
        let admission = cp.admission.as_ref().ok_or(DurableError::Conflict)?;
        let tenant = &admission.context.tenant_id;
        if old.flow_id != cp.flow_id
            || !cp.events.starts_with(&old.events)
            || old.checkpoint_version.checked_add(1) != Some(cp.checkpoint_version)
        {
            return Err(DurableError::Conflict);
        }
        let _inbox = self
            .store
            .acquire_file_lock("workflow-events", tenant)
            .await?;
        let mut steps = std::collections::BTreeSet::new();
        for event in added.iter().filter(|e| is_workflow_input(e)) {
            let id = &event.event_id;
            let record = self
                .store
                .read::<StoredEventClaim>(&self.store.path("workflow-event-claims", id))
                .await?
                .ok_or(DurableError::Conflict)?;
            if record.claim.claim_id != *id
                || record.claim.event.tenant_id != *tenant
                || !record.matches_step(old)
                || !record.committed(cp)
                || record.claim.expires_unix_ms <= now_unix_ms()
                || !steps.insert(event.step_id.as_ref().ok_or(DurableError::Conflict)?)
                || cp.events.iter().filter(|e| e.event_id == *id).count() != 1
            {
                return Err(DurableError::Conflict);
            }
        }
        self.store.write(path, cp).await?;
        Ok(())
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            store: FileStore::namespaced(root, namespace),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }
}

#[async_trait]
impl CheckpointStore for FileCheckpointStore {
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.store
            .read(&self.store.path("checkpoints", run_id))
            .await
            .map_err(Into::into)
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("checkpoints", &checkpoint.run_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("checkpoints", &checkpoint.run_id);
        let current = self
            .store
            .read::<RunCheckpoint>(&path)
            .await
            .map_err(DurableError::from)?;
        if current
            .as_ref()
            .is_some_and(|current| current.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        self.write_with_inputs(&path, current.as_ref(), &checkpoint)
            .await
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        if run_id.trim().is_empty() || tenant_id.trim().is_empty() {
            return Err(DurableError::Store(
                "run and tenant ids must be non-empty".into(),
            ));
        }
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("tenants", run_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("tenants", run_id);
        if let Some(existing) = self
            .store
            .read::<String>(&path)
            .await
            .map_err(DurableError::from)?
        {
            if existing != tenant_id {
                return Err(DurableError::Conflict);
            }
            return Ok(());
        }
        self.store
            .write(&path, &tenant_id.to_owned())
            .await
            .map_err(DurableError::from)
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        self.store
            .read(&self.store.path("tenants", run_id))
            .await
            .map_err(DurableError::from)
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("checkpoints", run_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("checkpoints", run_id);
        let current = self
            .store
            .read::<RunCheckpoint>(&path)
            .await
            .map_err(DurableError::from)?;
        if checkpoint.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        if current
            .as_ref()
            .map(|value| value.checkpoint_version)
            .unwrap_or(0)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        if current
            .as_ref()
            .is_some_and(|value| value.fencing_token > checkpoint.fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        let checkpoint = checkpoint.for_cas(run_id, expected_version)?;
        self.write_with_inputs(&path, current.as_ref(), &checkpoint)
            .await
    }

    async fn compare_and_set_fenced(
        &self,
        run_id: &str,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        if checkpoint.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        if checkpoint.fencing_token != fencing_token {
            return Err(DurableError::Fenced);
        }
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("checkpoints", run_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("checkpoints", run_id);
        let current = self
            .store
            .read::<RunCheckpoint>(&path)
            .await
            .map_err(DurableError::from)?;
        if current
            .as_ref()
            .is_some_and(|value| value.fencing_token > fencing_token)
        {
            return Err(DurableError::Fenced);
        }
        if current
            .as_ref()
            .map(|value| value.checkpoint_version)
            .unwrap_or(0)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        let checkpoint = checkpoint.for_cas(run_id, expected_version)?;
        self.write_with_inputs(&path, current.as_ref(), &checkpoint)
            .await
    }
}

#[derive(Clone)]
pub struct FileEventStore {
    store: FileStore,
}

impl FileEventStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            store: FileStore::namespaced(root, namespace),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }
}

#[async_trait]
impl EventStore for FileEventStore {
    async fn append(
        &self,
        event: parrot_orchestration_core::OrchestrationEvent,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("events", &event.run_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("events", &event.run_id);
        let mut events = self
            .store
            .read::<Vec<parrot_orchestration_core::OrchestrationEvent>>(&path)
            .await
            .map_err(DurableError::from)?
            .unwrap_or_default();
        if let Some(existing) = events
            .iter()
            .find(|existing| existing.event_id == event.event_id)
        {
            if existing != &event {
                return Err(DurableError::Conflict);
            }
        } else {
            events.push(event);
        }
        self.store
            .write(&path, &events)
            .await
            .map_err(DurableError::from)
    }

    async fn read(
        &self,
        run_id: &str,
    ) -> Result<Vec<parrot_orchestration_core::OrchestrationEvent>, DurableError> {
        self.store
            .read(&self.store.path("events", run_id))
            .await
            .map(|events| events.unwrap_or_default())
            .map_err(DurableError::from)
    }

    async fn append_batch_if(
        &self,
        run_id: &str,
        expected_sequence: u64,
        batch: Vec<parrot_orchestration_core::OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("events", run_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("events", run_id);
        let mut events = self
            .store
            .read::<Vec<parrot_orchestration_core::OrchestrationEvent>>(&path)
            .await
            .map_err(DurableError::from)?
            .unwrap_or_default();
        validate_event_batch(run_id, &events, &batch)?;
        let replay = batch.iter().all(|event| {
            events
                .iter()
                .find(|existing| existing.event_id == event.event_id)
                .is_some_and(|existing| existing == event)
        });
        if events.len() as u64 != expected_sequence && !replay {
            return Err(DurableError::Conflict);
        }
        for event in batch {
            if !events
                .iter()
                .any(|existing| existing.event_id == event.event_id)
            {
                events.push(event);
            }
        }
        self.store.write(&path, &events).await.map_err(Into::into)
    }
}

#[derive(Clone)]
pub struct FileIdempotencyStore {
    store: FileStore,
    lease_ttl_ms: u64,
}

#[derive(Clone, Debug, Serialize, serde::Deserialize)]
struct IdempotencyClaim {
    owner_pid: u32,
    token: String,
    created_unix_ms: u64,
    expires_unix_ms: u64,
}

const IDEMPOTENCY_CLAIM_TTL_MS: u64 = 60_000;

impl FileIdempotencyStore {
    // A crash after publishing the immutable result can leave the claim file.
    // Only repair it under the same per-key lock used to publish the result.
    async fn completed_locked(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        let result = self.get(key).await?;
        if result.is_some() {
            self.store.remove(&self.store.path("claims", key)).await?;
        }
        Ok(result)
    }

    async fn claim_idempotency(
        &self,
        key: &str,
        legacy: bool,
    ) -> Result<Option<IdempotencyLease>, DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", key)
            .await
            .map_err(DurableError::from)?;
        if self.completed_locked(key).await?.is_some() {
            return Ok(None);
        }
        let path = self.store.path("claims", key);
        if let Some(existing) = self
            .store
            .read::<IdempotencyClaim>(&path)
            .await
            .map_err(DurableError::from)?
        {
            if existing.expires_unix_ms > now_unix_ms() {
                return Ok(None);
            }
            self.store.remove(&path).await.map_err(DurableError::from)?;
        }
        let now = now_unix_ms();
        let prefix = if legacy { "legacy:" } else { "" };
        let token = format!("{prefix}{}-{now}-{}", std::process::id(), unique_nonce());
        let claim = IdempotencyClaim {
            owner_pid: std::process::id(),
            token: token.clone(),
            created_unix_ms: now,
            expires_unix_ms: now.saturating_add(self.lease_ttl_ms),
        };
        self.store
            .write_before(&path, &claim, claim.expires_unix_ms)
            .await?;
        Ok(Some(IdempotencyLease {
            key: key.to_owned(),
            token,
            expires_unix_ms: claim.expires_unix_ms,
        }))
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            lease_ttl_ms: IDEMPOTENCY_CLAIM_TTL_MS,
        }
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            store: FileStore::namespaced(root, namespace),
            lease_ttl_ms: IDEMPOTENCY_CLAIM_TTL_MS,
        }
    }

    /// Initial duration for new claims, in milliseconds (default 60 seconds).
    /// Existing owners keep their stored expiry and must renew explicitly.
    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = ttl_ms.max(1);
        self
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            lease_ttl_ms: IDEMPOTENCY_CLAIM_TTL_MS,
        }
    }
}

#[async_trait]
impl IdempotencyStore for FileIdempotencyStore {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        self.store
            .read(&self.store.path("idempotency", key))
            .await
            .map_err(Into::into)
    }

    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", &key)
            .await
            .map_err(DurableError::from)?;
        if let Some(previous) = self.completed_locked(&key).await? {
            return if previous == result {
                Ok(())
            } else {
                Err(DurableError::Conflict)
            };
        }
        let claim_path = self.store.path("claims", &key);
        let claim = self.store.read::<IdempotencyClaim>(&claim_path).await?;
        if let Some(held) = &claim {
            if !held.token.starts_with("legacy:") || held.expires_unix_ms <= now_unix_ms() {
                return Err(DurableError::Fenced);
            }
        }
        let path = self.store.path("idempotency", &key);
        if let Some(held) = &claim {
            self.store
                .write_before(&path, &result, held.expires_unix_ms)
                .await?;
        } else {
            self.store.write(&path, &result).await?;
        }
        if claim.is_some() {
            self.store.remove(&claim_path).await?;
        }
        Ok(())
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        self.claim_idempotency(key, false).await
    }

    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", &lease.key)
            .await
            .map_err(DurableError::from)?;
        if self.completed_locked(&lease.key).await?.is_some() {
            return Err(DurableError::Fenced);
        }
        let claim_path = self.store.path("claims", &lease.key);
        let claim = self
            .store
            .read::<IdempotencyClaim>(&claim_path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Fenced)?;
        if claim.token != lease.token || claim.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        let result_path = self.store.path("idempotency", &lease.key);
        self.store
            .write_before(&result_path, &result, claim.expires_unix_ms)
            .await?;
        self.store
            .remove(&claim_path)
            .await
            .map_err(DurableError::from)
    }

    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", &lease.key)
            .await
            .map_err(DurableError::from)?;
        if self.completed_locked(&lease.key).await?.is_some() {
            return Err(DurableError::Fenced);
        }
        let path = self.store.path("claims", &lease.key);
        let mut claim = self
            .store
            .read::<IdempotencyClaim>(&path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Fenced)?;
        let now = now_unix_ms();
        if claim.token != lease.token || claim.expires_unix_ms <= now {
            return Err(DurableError::Fenced);
        }
        let old_expiry = claim.expires_unix_ms;
        claim.expires_unix_ms = now.saturating_add(ttl_ms.max(1));
        self.store
            .write_before(&path, &claim, old_expiry.min(claim.expires_unix_ms))
            .await?;
        Ok(IdempotencyLease {
            key: lease.key.clone(),
            token: claim.token,
            expires_unix_ms: claim.expires_unix_ms,
        })
    }

    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", &lease.key)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("claims", &lease.key);
        let Some(existing) = self
            .store
            .read::<IdempotencyClaim>(&path)
            .await
            .map_err(DurableError::from)?
        else {
            return Ok(());
        };
        if existing.token != lease.token || existing.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        self.store.remove(&path).await.map_err(DurableError::from)
    }

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        Ok(self.claim_idempotency(key, true).await?.is_some())
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", key)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("claims", key);
        if let Some(held) = self.store.read::<IdempotencyClaim>(&path).await? {
            if !held.token.starts_with("legacy:") {
                return Err(DurableError::Fenced);
            }
            self.store.remove(&path).await?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct FileLeaseStore {
    store: FileStore,
}

impl FileLeaseStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            store: FileStore::namespaced(root, namespace),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }
}

#[async_trait]
impl LeaseStore for FileLeaseStore {
    async fn acquire(
        &self,
        key: String,
        owner: String,
        _now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("leases", &key)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("leases", &key);
        let previous = self
            .store
            .read::<Lease>(&path)
            .await
            .map_err(DurableError::from)?;
        let lease = Lease::issue(key, owner, ttl_ms, previous.as_ref())?;
        self.store
            .write(&path, &lease)
            .await
            .map_err(DurableError::from)?;
        if lease.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        Ok(lease)
    }

    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        _now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("leases", key)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("leases", key);
        let mut lease = self
            .store
            .read::<Lease>(&path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Fenced)?;
        lease.extend(key, owner, fencing_token, ttl_ms)?;
        self.store
            .write(&path, &lease)
            .await
            .map_err(DurableError::from)?;
        if lease.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        Ok(lease)
    }

    async fn release_fenced(&self, grant: &Lease) -> Result<(), DurableError> {
        let key = &grant.key;
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("leases", key)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("leases", key);
        let mut existing = self
            .store
            .read::<Lease>(&path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Fenced)?;
        existing.retire(grant)?;
        self.store
            .write(&path, &existing)
            .await
            .map_err(DurableError::from)
    }
}

#[derive(Clone)]
pub struct FileOutboxStore {
    store: FileStore,
}

impl FileOutboxStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            store: FileStore::namespaced(root, namespace),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }
}

#[async_trait]
impl OutboxStore for FileOutboxStore {
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("outbox", &record.outbox_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("outbox", &record.outbox_id);
        if let Some(existing) = self
            .store
            .read::<OutboxRecord>(&path)
            .await
            .map_err(DurableError::from)?
        {
            if !existing.same_effect(&record) {
                return Err(DurableError::Conflict);
            }
            return Ok(());
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(DurableError::from)
    }

    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError> {
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let mut records = Vec::new();
        for path in self
            .store
            .read_dir_files("outbox")
            .await
            .map_err(DurableError::from)?
        {
            if records.len() >= limit {
                break;
            }
            if let Some(record) = self
                .store
                .read::<OutboxRecord>(&path)
                .await
                .map_err(DurableError::from)?
            {
                if self.store.path("outbox", &record.outbox_id) != path {
                    return Err(DurableError::Conflict);
                }
                if record.tenant_id == tenant_id && !record.delivered {
                    records.push(record);
                }
            }
        }
        records.sort_by(|left, right| left.outbox_id.cmp(&right.outbox_id));
        Ok(records)
    }

    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        let _file_guard = self
            .store
            .acquire_file_lock("outbox", outbox_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("outbox", outbox_id);
        let mut record = self
            .store
            .read::<OutboxRecord>(&path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Conflict)?;
        record.delivered = true;
        self.store
            .write(&path, &record)
            .await
            .map_err(DurableError::from)
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("outbox", outbox_id)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("outbox", outbox_id);
        let mut record = self
            .store
            .read::<OutboxRecord>(&path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Conflict)?;
        if !record.delivered {
            increment_outbox_attempts(&mut record)?;
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(DurableError::from)
    }
}

#[derive(Clone)]
pub struct FileTimerStore {
    store: FileStore,
}

impl FileTimerStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            store: FileStore::namespaced(root, namespace),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }
}

#[async_trait]
impl TimerStore for FileTimerStore {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("timers", "all")
            .await
            .map_err(DurableError::from)?;
        let path = self.store.root.join("timers.json");
        let mut timers = self
            .store
            .read::<Vec<TimerRecord>>(&path)
            .await
            .map_err(DurableError::from)?
            .unwrap_or_default();
        if timers
            .iter()
            .any(|existing| existing.timer_id == timer.timer_id)
        {
            return Err(DurableError::Conflict);
        }
        // A previous ack may have committed the list but not removed its
        // claim. Clear that orphan before publishing another use of this id.
        let orphan = self.store.path("timer-claims", &timer.timer_id);
        if tokio::fs::try_exists(&orphan)
            .await
            .map_err(FileStoreError::from)?
        {
            self.store.remove(&orphan).await?;
            #[cfg(unix)]
            if let Some(parent) = orphan.parent() {
                tokio::fs::File::open(parent)
                    .await
                    .map_err(FileStoreError::from)?
                    .sync_all()
                    .await
                    .map_err(FileStoreError::from)?;
            }
        }
        timers.push(timer);
        self.store.write(&path, &timers).await.map_err(Into::into)
    }

    async fn claim_due(
        &self,
        cutoff: u64,
        owner: String,
        ttl_ms: u64,
    ) -> Result<Vec<TimerClaim>, DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("timers", "all")
            .await
            .map_err(DurableError::from)?;
        let path = self.store.root.join("timers.json");
        let timers = self
            .store
            .read::<Vec<TimerRecord>>(&path)
            .await
            .map_err(DurableError::from)?
            .unwrap_or_default();
        let mut claims = Vec::new();
        TimerClaim::expiration(&owner, ttl_ms, now_unix_ms())?;
        for timer in timers
            .into_iter()
            .filter(|timer| timer.due_unix_ms <= cutoff)
        {
            let claim_path = self.store.path("timer-claims", &timer.timer_id);
            if let Some(existing) = self
                .store
                .read::<TimerClaim>(&claim_path)
                .await
                .map_err(DurableError::from)?
            {
                // A committed reschedule supersedes the old delivery even if
                // the process stopped before deleting its claim file.
                if existing.timer == timer && existing.expires_unix_ms > now_unix_ms() {
                    continue;
                }
            }
            let now = now_unix_ms();
            let claim = TimerClaim {
                timer,
                claim_id: format!("{}-{now}-{}", std::process::id(), unique_nonce()),
                owner: owner.clone(),
                expires_unix_ms: TimerClaim::expiration(&owner, ttl_ms, now)?,
                fencing_token: unique_nonce() as u64,
            };
            self.store
                .write_before(&claim_path, &claim, claim.expires_unix_ms)
                .await?;
            claims.push(claim);
        }
        Ok(claims)
    }

    async fn ack(&self, claim: &TimerClaim) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("timers", "all")
            .await
            .map_err(DurableError::from)?;
        let claim_path = self.store.path("timer-claims", &claim.timer.timer_id);
        let current = self
            .store
            .read::<TimerClaim>(&claim_path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Fenced)?;
        if current.claim_id != claim.claim_id || current.owner != claim.owner {
            return Err(DurableError::Conflict);
        }
        if current != *claim {
            return Err(DurableError::Fenced);
        }
        if current.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        let path = self.store.root.join("timers.json");
        let timers = self
            .store
            .read::<Vec<TimerRecord>>(&path)
            .await
            .map_err(DurableError::from)?
            .unwrap_or_default();
        let mut remaining = timers;
        let index = remaining
            .iter()
            .position(|timer| timer == &claim.timer)
            .ok_or(DurableError::Fenced)?;
        remaining.remove(index);
        self.store
            .write_before(&path, &remaining, current.expires_unix_ms)
            .await?;
        self.store
            .remove(&claim_path)
            .await
            .map_err(DurableError::from)?;
        if let Some(m) = parrot_orchestration_runtime::metrics::Metrics::current() {
            m.timer_delivered(std::time::Duration::from_millis(
                now_unix_ms().saturating_sub(current.timer.due_unix_ms),
            ));
        }
        Ok(())
    }

    async fn nack(&self, claim: &TimerClaim, retry_at_unix_ms: u64) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("timers", "all")
            .await
            .map_err(DurableError::from)?;
        let claim_path = self.store.path("timer-claims", &claim.timer.timer_id);
        let current = self
            .store
            .read::<TimerClaim>(&claim_path)
            .await
            .map_err(DurableError::from)?
            .ok_or(DurableError::Fenced)?;
        if current.claim_id != claim.claim_id || current.owner != claim.owner {
            return Err(DurableError::Conflict);
        }
        if current != *claim {
            return Err(DurableError::Fenced);
        }
        if current.expires_unix_ms <= now_unix_ms() {
            return Err(DurableError::Fenced);
        }
        let path = self.store.root.join("timers.json");
        let mut timers = self
            .store
            .read::<Vec<TimerRecord>>(&path)
            .await
            .map_err(DurableError::from)?
            .unwrap_or_default();
        let timer = timers
            .iter_mut()
            .find(|timer| **timer == claim.timer)
            .ok_or(DurableError::Fenced)?;
        timer.due_unix_ms = retry_at_unix_ms;
        self.store
            .write_before(&path, &timers, current.expires_unix_ms)
            .await?;
        self.store
            .remove(&claim_path)
            .await
            .map_err(DurableError::from)
    }

    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError> {
        let claims = self
            .claim_due(now_unix_ms, format!("legacy-{}", std::process::id()), 1_000)
            .await?;
        let mut timers = Vec::with_capacity(claims.len());
        for claim in claims {
            timers.push(claim.timer.clone());
            self.ack(&claim).await?;
        }
        Ok(timers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{OrchestrationEvent, OrchestrationValue, RunState};
    use parrot_orchestration_runtime::{CheckpointStatus, EventStore, OutboxStore, RunCheckpoint};
    #[cfg(feature = "workflow")]
    use parrot_workflow_core::{
        CompensationRunStatus, HumanTaskStatus, SubflowCompletionCommand, SubflowStatus,
    };
    use tempfile::tempdir;

    #[test]
    fn windows_replace_retries_only_bounded_contention() {
        for code in [5, 32, 33, 87] {
            for recover in [false, true] {
                let mut attempts = 0;
                let mut waits = Vec::new();
                let result = retry_windows_replace(
                    None,
                    || 0,
                    || false,
                    || {
                        attempts += 1;
                        if recover && attempts == 2 {
                            Ok(())
                        } else {
                            Err(std::io::Error::from_raw_os_error(code))
                        }
                    },
                    |d| waits.push(d.as_millis()),
                );
                if code == 87 {
                    assert_eq!(result.unwrap_err().raw_os_error(), Some(code));
                    assert!(waits.is_empty());
                } else if recover {
                    assert!(result.unwrap());
                    assert_eq!(waits, [2]);
                } else {
                    assert_eq!(result.unwrap_err().raw_os_error(), Some(code));
                    assert_eq!(waits, [2, 4, 8, 16, 32, 64]);
                }
                assert_eq!(attempts, waits.len() + 1);
            }
        }
    }

    #[test]
    fn windows_replace_never_retries_after_expiry_or_cancellation() {
        for cancel in [false, true] {
            let waited = std::cell::Cell::new(false);
            let mut attempts = 0;
            let published = retry_windows_replace(
                Some(10..12),
                || if waited.get() && !cancel { 12 } else { 10 },
                || waited.get() && cancel,
                || {
                    attempts += 1;
                    Err(std::io::Error::from_raw_os_error(5))
                },
                |_| waited.set(true),
            )
            .unwrap();
            assert!(!published);
            assert_eq!(attempts, 1);
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_reader_without_delete_sharing_preserves_previous_checkpoint() {
        use std::os::windows::fs::OpenOptionsExt;
        let dir = tempdir().unwrap();
        let store = FileStore::new(dir.path());
        let dest = store.path("checkpoints", "held");
        store.write(&dest, &1).await.unwrap();
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ)
            .open(&dest)
            .unwrap();
        assert!(store.write(&dest, &2).await.is_err());
        assert_eq!(store.read::<u32>(&dest).await.unwrap(), Some(1));
        assert_eq!(
            std::fs::read_dir(dest.parent().unwrap()).unwrap().count(),
            1
        );
        drop(reader);
        store.write(&dest, &2).await.unwrap();
        assert_eq!(store.read::<u32>(&dest).await.unwrap(), Some(2));
    }

    #[test]
    fn file_lock_probe_preserves_another_live_owner_until_exit() {
        assert!(process_exists(std::process::id()));
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::file_lock_child", "--nocapture"])
            .env("PARROT_FILE_LOCK_TEST_CHILD", "1")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        let alive = process_exists(pid);
        drop(child.stdin.take());
        assert!(child.wait().unwrap().success());
        assert!(alive);
        #[cfg(any(unix, windows))]
        assert!(!process_exists(pid));
    }

    #[test]
    fn file_lock_child() {
        if std::env::var_os("PARROT_FILE_LOCK_TEST_CHILD").is_some() {
            let mut line = String::new();
            assert_eq!(std::io::stdin().read_line(&mut line).unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn file_stores_round_trip_and_claim_atomically() {
        let dir = tempdir().unwrap();
        let events = FileEventStore::new(dir.path());
        events
            .append(OrchestrationEvent {
                event_id: "e1".into(),
                run_id: "r".into(),
                step_id: None,
                node_id: None,
                kind: parrot_orchestration_core::EventKind::RunCreated,
                payload: Some(OrchestrationValue::text("ok")),
            })
            .await
            .unwrap();
        assert_eq!(events.read("r").await.unwrap().len(), 1);
        let idempotency = FileIdempotencyStore::new(dir.path());
        assert!(idempotency.claim("key").await.unwrap());
        assert!(!idempotency.claim("key").await.unwrap());
        idempotency.release("key").await.unwrap();
        assert!(idempotency.claim("key").await.unwrap());
    }

    #[tokio::test]
    async fn file_lock_is_released_on_process_exit_without_drop() {
        const DIR: &str = "PARROT_LOCK_CRASH_DIR";
        if let Some(path) = std::env::var_os(DIR) {
            let store = FileStore::new(path);
            let _held = store.acquire_file_lock("run", "key").await.unwrap();
            std::process::exit(77);
        }
        let dir = tempdir().unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::file_lock_is_released_on_process_exit_without_drop",
            ])
            .env(DIR, dir.path())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(77));
        FileStore::new(dir.path())
            .acquire_file_lock("run", "key")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn stale_file_lock_is_reclaimed_without_losing_new_owner() {
        let dir = tempdir().unwrap();
        let store = FileStore::new(dir.path());
        store.ensure_root().await.unwrap();
        let lock_dir = dir.path().join(".locks");
        tokio::fs::create_dir_all(&lock_dir).await.unwrap();
        let path = lock_dir.join(format!("{}.lock", encode_key("workflow-events:tenant")));
        let stale = LockRecord {
            owner_pid: std::process::id().saturating_add(1_000_000),
            token: "stale".into(),
            created_unix_ms: now_unix_ms().saturating_sub(120_000),
            expires_unix_ms: now_unix_ms().saturating_sub(60_000),
        };
        let mut live = stale.clone();
        live.owner_pid = std::process::id();
        tokio::fs::write(&path, serde_json::to_vec(&live).unwrap())
            .await
            .unwrap();
        assert!(store
            .acquire_file_lock("workflow-events", "tenant")
            .await
            .is_err());
        assert!(path.exists());
        tokio::fs::write(&path, b"{").await.unwrap();
        assert!(store
            .acquire_file_lock("workflow-events", "tenant")
            .await
            .is_err());
        assert!(path.exists());
        tokio::fs::write(&path, serde_json::to_vec(&stale).unwrap())
            .await
            .unwrap();

        let guard = store
            .acquire_file_lock("workflow-events", "tenant")
            .await
            .unwrap();
        assert!(!path.exists());
        let contender = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path.with_extension("lck"))
            .unwrap();
        assert!(matches!(
            contender.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(guard);
        contender.try_lock().unwrap();
        assert!(!path.exists());
    }

    fn cas_checkpoint() -> RunCheckpoint {
        RunCheckpoint {
            admission: None,
            run_id: "cas".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::Null),
            checkpoint_version: 0,
            fencing_token: 7,
            output: None,
            steps: 0,
            completed: false,
            input: None,
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        }
    }

    fn receipt_event() -> OrchestrationEvent {
        OrchestrationEvent {
            event_id: format!("{INPUT_PREFIX}unverified"),
            run_id: "cas".into(),
            step_id: Some("step".into()),
            node_id: Some("wait".into()),
            kind: parrot_orchestration_core::EventKind::ExternalEventAccepted,
            payload: None,
        }
    }

    #[tokio::test]
    async fn file_retention_reopens_with_absolute_offsets_and_rejects_stale_trim() {
        use parrot_orchestration_runtime::EventCursor;
        let dir = tempdir().unwrap();
        let store = FileAtomicDurableStore::new(dir.path());
        let mut cp = cas_checkpoint();
        cp.completed = true;
        cp.status = CheckpointStatus::Completed;
        cp.checkpoint_version = 4;
        cp.output = Some(OrchestrationValue::Null);
        let events: Vec<_> = (0..3)
            .map(|n| OrchestrationEvent {
                event_id: format!("frame-{n}"),
                kind: if n == 2 {
                    parrot_orchestration_core::EventKind::NodeCompleted
                } else {
                    parrot_orchestration_core::EventKind::ExternalEventAccepted
                },
                payload: Some(OrchestrationValue::Null),
                ..receipt_event()
            })
            .collect();
        store
            .append_batch_if("cas", 0, events.clone())
            .await
            .unwrap();
        store.save(cp.clone()).await.unwrap();
        let expected = EventRetention {
            first: 0,
            binding: [7; 32],
        };
        assert!(store
            .trim_completed_prefix(&cp, expected, 3, &events)
            .await
            .is_err());
        assert!(store
            .trim_completed_prefix(&cp, expected, 3, &events[1..])
            .await
            .is_err());
        store
            .trim_completed_prefix(&cp, expected, 3, &events[..1])
            .await
            .unwrap();
        drop(store);
        let reopened = FileAtomicDurableStore::new(dir.path());
        let current = reopened.retention("cas").await.unwrap().unwrap();
        assert_eq!(
            current,
            EventRetention {
                first: 1,
                ..expected
            }
        );
        assert!(reopened
            .trim_completed_prefix(&cp, expected, 3, &events[..1])
            .await
            .is_err());
        assert!(reopened.read_from("cas", None, 1).await.is_err());
        let cursor = EventCursor {
            run_id: "cas".into(),
            offset: 1,
        };
        let page = reopened.read_from("cas", Some(&cursor), 1).await.unwrap();
        assert_eq!(page.events, events[1..2]);
        assert_eq!(page.next.unwrap().offset, 2);
        reopened
            .trim_completed_prefix(&cp, current, 3, &events[1..2])
            .await
            .unwrap();
        assert_eq!(reopened.events("cas").await.unwrap(), events[2..]);
        assert!(reopened.save(cp).await.is_err());
        assert!(reopened.append(events[0].clone()).await.is_err());
    }

    #[tokio::test]
    async fn file_receipt_requires_proof_across_all_checkpoint_writes() {
        let dir = tempdir().unwrap();
        let plain = FileCheckpointStore::new(dir.path());
        let atomic = FileAtomicDurableStore::new(dir.path());
        for store in [&atomic as &dyn CheckpointStore, &plain] {
            let mut cp = cas_checkpoint();
            cp.events.push(receipt_event());
            assert!(matches!(
                store.save(cp.clone()).await,
                Err(DurableError::Conflict)
            ));
            assert!(store.load("cas").await.unwrap().is_none());
            store
                .compare_and_set("cas", 0, cas_checkpoint())
                .await
                .unwrap();
            assert!(matches!(
                store
                    .compare_and_set_fenced(
                        "cas",
                        1,
                        7,
                        RunCheckpoint {
                            checkpoint_version: 1,
                            ..cp.clone()
                        }
                    )
                    .await,
                Err(DurableError::Conflict)
            ));
            let saved = store.load("cas").await.unwrap().unwrap();
            assert_eq!(saved.checkpoint_version, 1);
            assert!(saved.events.is_empty());
            cp.events[0].event_id = "other-application".into();
            cp.checkpoint_version = 1;
            store.compare_and_set("cas", 1, cp).await.unwrap();
        }
    }

    #[tokio::test]
    async fn file_receipt_history_survives_feature_changes_without_rewrite() {
        let dir = tempdir().unwrap();
        let plain = FileCheckpointStore::new(dir.path());
        let atomic = FileAtomicDurableStore::new(dir.path());
        let mut old = cas_checkpoint();
        old.events.push(receipt_event());
        // Simulate an existing checkpoint from a previous binary.
        plain
            .store
            .write(&plain.store.path("checkpoints", "cas"), &old)
            .await
            .unwrap();
        atomic
            .store
            .write(
                &atomic.store.path("atomic", "cas"),
                &FileAtomicRecord {
                    checkpoint: Some(old.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for store in [&atomic as &dyn CheckpointStore, &plain] {
            store.compare_and_set("cas", 0, old.clone()).await.unwrap();
            let mut changed = old.clone();
            changed.events[0].step_id = None;
            for invalid in [changed, cas_checkpoint()] {
                assert!(matches!(
                    store.save(invalid).await,
                    Err(DurableError::Conflict)
                ));
            }
            let saved = store.load("cas").await.unwrap().unwrap();
            assert_eq!(saved.checkpoint_version, 1);
            assert_eq!(saved.events, old.events);
        }
    }

    #[tokio::test]
    async fn file_receipt_rejection_is_atomic_for_events_and_effects() {
        let dir = tempdir().unwrap();
        let store = FileAtomicDurableStore::new(dir.path());
        let mut request = DurableCommitRequest {
            checkpoint: cas_checkpoint(),
            expected_checkpoint_version: 0,
            expected_event_sequence: 0,
            events: vec![receipt_event()],
            effects: vec![sample_effect()],
            fencing_token: 7,
        };
        assert!(matches!(
            store.commit(request.clone()).await,
            Err(DurableError::Conflict)
        ));
        request.checkpoint.events = std::mem::take(&mut request.events);
        assert!(matches!(
            store.commit(request).await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            store.append(receipt_event()).await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            store.append_batch_if("cas", 0, vec![receipt_event()]).await,
            Err(DurableError::Conflict)
        ));
        assert!(store.checkpoint("cas").await.unwrap().is_none());
        assert!(store.events("cas").await.unwrap().is_empty());
        assert!(store.pending_effects("cas").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn checkpoint_stores_advance_loaded_versions_and_reject_invalid_cas() {
        use parrot_orchestration_runtime::{MemoryAtomicDurableStore, MemoryCheckpointStore};
        let dir = tempdir().unwrap();
        let stores: Vec<Box<dyn CheckpointStore>> = vec![
            Box::<MemoryAtomicDurableStore>::default(),
            Box::<MemoryCheckpointStore>::default(),
            Box::new(FileAtomicDurableStore::new(dir.path())),
            Box::new(FileCheckpointStore::new(dir.path())),
        ];
        let checkpoint = cas_checkpoint();
        for store in stores {
            for (key, expected, version) in [
                ("other", 0, 0),
                ("cas", 1, 1),
                ("cas", 0, 2),
                ("cas", u64::MAX, u64::MAX),
            ] {
                let mut invalid = checkpoint.clone();
                invalid.checkpoint_version = version;
                assert!(matches!(
                    store.compare_and_set(key, expected, invalid).await,
                    Err(DurableError::Conflict)
                ));
            }
            assert!(store.load("cas").await.unwrap().is_none());
            store
                .compare_and_set("cas", 0, checkpoint.clone())
                .await
                .unwrap();
            let current = store.load("cas").await.unwrap().unwrap();
            assert_eq!(current.checkpoint_version, 1);
            store
                .compare_and_set_fenced("cas", 1, 7, current.clone())
                .await
                .unwrap();
            assert!(matches!(
                store.compare_and_set("cas", 1, current).await,
                Err(DurableError::Conflict)
            ));
            assert_eq!(
                store.load("cas").await.unwrap().unwrap().checkpoint_version,
                2
            );
        }
    }

    #[tokio::test]
    async fn file_checkpoint_cas_is_serialized_across_store_instances() {
        let dir = tempdir().unwrap();
        let first = FileCheckpointStore::new(dir.path());
        let second = FileCheckpointStore::new(dir.path());
        first.bind_run_tenant("cas", "tenant-a").await.unwrap();
        assert_eq!(
            second.run_tenant("cas").await.unwrap().as_deref(),
            Some("tenant-a")
        );
        assert!(matches!(
            second.bind_run_tenant("cas", "tenant-b").await,
            Err(DurableError::Conflict)
        ));
        first
            .save(RunCheckpoint {
                admission: None,
                run_id: "cas".into(),
                flow_id: "flow".into(),
                flow_version: 1,
                state: RunState::new(OrchestrationValue::text("before")),
                checkpoint_version: 0,
                fencing_token: 0,
                output: None,
                steps: 0,
                completed: false,
                input: Some(OrchestrationValue::text("before")),
                pending: Default::default(),
                completed_nodes: Default::default(),
                terminal: Vec::new(),
                events: Vec::new(),
                active_nodes: Vec::new(),
                status: CheckpointStatus::InProgress,
            })
            .await
            .unwrap();
        let make_next = || RunCheckpoint {
            admission: None,
            run_id: "cas".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState {
                value: OrchestrationValue::text("after"),
                version: 1,
                updated_by: None,
            },
            checkpoint_version: 1,
            fencing_token: 0,
            output: None,
            steps: 1,
            completed: false,
            input: Some(OrchestrationValue::text("before")),
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        };
        let (left, right) = tokio::join!(
            first.compare_and_set("cas", 0, make_next()),
            second.compare_and_set("cas", 0, make_next()),
        );
        assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
        assert_eq!(
            usize::from(matches!(left, Err(DurableError::Conflict)))
                + usize::from(matches!(right, Err(DurableError::Conflict))),
            1
        );

        let mut new_owner = make_next();
        new_owner.checkpoint_version = 2;
        new_owner.fencing_token = 7;
        first
            .compare_and_set_fenced("cas", 1, 7, new_owner)
            .await
            .unwrap();

        let mut stale_save = make_next();
        stale_save.checkpoint_version = 3;
        stale_save.fencing_token = 6;
        assert!(matches!(
            second.save(stale_save.clone()).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            second.compare_and_set("cas", 2, stale_save).await,
            Err(DurableError::Fenced)
        ));
    }

    #[tokio::test]
    async fn file_stores_preserve_unknown_recovery_lease_expiry_and_timer_delivery() {
        let dir = tempdir().unwrap();
        let checkpoint = FileCheckpointStore::new(dir.path());
        let unknown = RunCheckpoint {
            admission: None,
            run_id: "unknown-run".into(),
            flow_id: "flow".into(),
            flow_version: 7,
            state: RunState::new(OrchestrationValue::text("before")),
            checkpoint_version: 0,
            fencing_token: 0,
            output: None,
            steps: 2,
            completed: false,
            input: Some(OrchestrationValue::text("before")),
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::Unknown {
                node_id: "charge".into(),
                operation_id: "charge-42".into(),
                reason: "reply lost after admission".into(),
            },
        };
        checkpoint.save(unknown.clone()).await.unwrap();
        let fresh_checkpoint = FileCheckpointStore::new(dir.path())
            .load("unknown-run")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fresh_checkpoint, unknown);

        let leases = FileLeaseStore::new(dir.path());
        let mut initial = leases
            .acquire("worker".into(), "owner-a".into(), 100, 30_000)
            .await
            .unwrap();
        assert!(matches!(
            FileLeaseStore::new(dir.path())
                .acquire("worker".into(), "owner-b".into(), 105, 10)
                .await,
            Err(DurableError::Conflict)
        ));
        let path = leases.store.path("leases", "worker");
        initial.expires_unix_ms = now_unix_ms();
        leases.store.write(&path, &initial).await.unwrap();
        let renewed = FileLeaseStore::new(dir.path())
            .acquire("worker".into(), "owner-b".into(), 110, 30_000)
            .await
            .unwrap();
        assert_eq!(renewed.owner, "owner-b");
        assert!(renewed.fencing_token > initial.fencing_token);
        let mut extended = FileLeaseStore::new(dir.path())
            .renew("worker", "owner-b", renewed.fencing_token, 111, 60_000)
            .await
            .unwrap();
        assert_eq!(extended.fencing_token, renewed.fencing_token);
        assert!(extended.expires_unix_ms >= renewed.expires_unix_ms + 30_000);
        assert!(matches!(
            FileLeaseStore::new(dir.path())
                .renew("worker", "owner-a", renewed.fencing_token, 112, 20)
                .await,
            Err(DurableError::Fenced)
        ));
        extended.expires_unix_ms = now_unix_ms();
        leases.store.write(&path, &extended).await.unwrap();
        assert!(matches!(
            FileLeaseStore::new(dir.path())
                .renew("worker", "owner-b", renewed.fencing_token, 0, 20)
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            leases.release_fenced(&renewed).await,
            Err(DurableError::Fenced)
        ));

        let timers = FileTimerStore::new(dir.path());
        let timer_now = now_unix_ms();
        // The due-time cutoffs are logical, but ack/nack use the system clock.
        // Leave room for slow fsyncs. Expiry is tested separately at publication.
        let ttl = 60_000;
        timers
            .schedule(TimerRecord {
                timer_id: "timer-1".into(),
                run_id: "unknown-run".into(),
                due_unix_ms: timer_now,
            })
            .await
            .unwrap();
        assert!(FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_sub(1), "owner-a".into(), ttl)
            .await
            .unwrap()
            .is_empty());
        let claims = FileTimerStore::new(dir.path())
            .claim_due(timer_now, "owner-a".into(), ttl)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert!(FileTimerStore::new(dir.path())
            .claim_due(timer_now, "owner-b".into(), ttl)
            .await
            .unwrap()
            .is_empty());
        FileTimerStore::new(dir.path())
            .nack(&claims[0], timer_now.saturating_add(100))
            .await
            .unwrap();
        let retry = FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_add(99), "owner-b".into(), ttl)
            .await
            .unwrap();
        assert!(retry.is_empty());
        let retry = FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_add(100), "owner-b".into(), ttl)
            .await
            .unwrap();
        assert_eq!(retry.len(), 1);
        FileTimerStore::new(dir.path())
            .ack(&retry[0])
            .await
            .unwrap();
        assert!(FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_add(100), "owner-b".into(), ttl)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn idempotency_memory_protects_leases_from_legacy_writes() {
        let store = parrot_orchestration_runtime::MemoryIdempotencyStore::default();
        mixed_idempotency_contract(&store, &store).await;
    }

    #[tokio::test]
    async fn idempotency_files_protect_leases_from_legacy_writes() {
        let dir = tempdir().unwrap();
        let first = FileIdempotencyStore::new(dir.path());
        let second = FileIdempotencyStore::new(dir.path());
        mixed_idempotency_contract(&first, &second).await;
    }

    async fn mixed_idempotency_contract(owner: &dyn IdempotencyStore, peer: &dyn IdempotencyStore) {
        let result = RunResult {
            run_id: "current".into(),
            output: OrchestrationValue::text("done"),
            state: RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: vec![],
        };
        let lease = owner.claim_lease("key").await.unwrap().unwrap();
        let release = peer.release("key").await;
        let put = peer.put("key".into(), result.clone()).await;
        assert!(
            matches!(release, Err(DurableError::Fenced)),
            "{release:?}, {put:?}"
        );
        assert!(matches!(put, Err(DurableError::Fenced)));
        assert!(peer.get("key").await.unwrap().is_none());
        assert!(!peer.claim("key").await.unwrap());
        owner.put_lease(&lease, result.clone()).await.unwrap();
        for key in ["key", "legacy", "direct"] {
            if key == "legacy" {
                assert!(owner.claim(key).await.unwrap());
                assert!(peer.claim_lease(key).await.unwrap().is_none());
                peer.release(key).await.unwrap();
                assert!(owner.claim(key).await.unwrap());
            }
            peer.put(key.into(), result.clone()).await.unwrap();
            owner.put(key.into(), result.clone()).await.unwrap();
            let mut changed = result.clone();
            changed.steps += 1;
            assert!(matches!(
                peer.put(key.into(), changed).await,
                Err(DurableError::Conflict)
            ));
            assert_eq!(owner.get(key).await.unwrap(), Some(result.clone()));
            assert!(!peer.claim(key).await.unwrap());
        }
    }

    #[tokio::test]
    async fn file_event_and_idempotency_records_are_deduplicated_across_instances() {
        let dir = tempdir().unwrap();
        let events_a = FileEventStore::new(dir.path());
        let events_b = FileEventStore::new(dir.path());
        let event = OrchestrationEvent {
            event_id: "event-1".into(),
            run_id: "run-1".into(),
            step_id: None,
            node_id: None,
            kind: parrot_orchestration_core::EventKind::RunCreated,
            payload: Some(OrchestrationValue::text("ok")),
        };
        events_a.append(event.clone()).await.unwrap();
        events_b.append(event).await.unwrap();
        assert_eq!(events_a.read("run-1").await.unwrap().len(), 1);
        let conflicting = OrchestrationEvent {
            event_id: "event-1".into(),
            run_id: "run-1".into(),
            step_id: None,
            node_id: None,
            kind: parrot_orchestration_core::EventKind::RunCreated,
            payload: Some(OrchestrationValue::text("different")),
        };
        assert!(matches!(
            events_b.append(conflicting).await,
            Err(DurableError::Conflict)
        ));

        let first = FileIdempotencyStore::new(dir.path());
        let second = FileIdempotencyStore::new(dir.path());
        let (left, right) = tokio::join!(first.claim("same"), second.claim("same"));
        assert_eq!(usize::from(left.unwrap()) + usize::from(right.unwrap()), 1);
        let result = RunResult {
            run_id: "run-1".into(),
            output: OrchestrationValue::text("done"),
            state: RunState::new(OrchestrationValue::text("done")),
            steps: 1,
            events: Vec::new(),
        };
        first.put("same".into(), result.clone()).await.unwrap();
        assert_eq!(second.get("same").await.unwrap(), Some(result));
        assert!(!second.claim("same").await.unwrap());
    }

    #[tokio::test]
    async fn file_event_batch_retry_is_idempotent_but_conflicting_replay_is_rejected() {
        let dir = tempdir().unwrap();
        let store = FileEventStore::new(dir.path());
        let event = OrchestrationEvent {
            event_id: "batch-event-1".into(),
            run_id: "batch-run".into(),
            step_id: Some("step-1".into()),
            node_id: Some("node-1".into()),
            kind: parrot_orchestration_core::EventKind::NodeCompleted,
            payload: Some(OrchestrationValue::text("ok")),
        };
        store
            .append_batch_if("batch-run", 0, vec![event.clone()])
            .await
            .unwrap();
        store
            .append_batch_if("batch-run", 0, vec![event.clone()])
            .await
            .unwrap();
        assert_eq!(store.read("batch-run").await.unwrap().len(), 1);
        let mut conflicting = event;
        conflicting.payload = Some(OrchestrationValue::text("different"));
        assert!(matches!(
            store
                .append_batch_if("batch-run", 0, vec![conflicting])
                .await,
            Err(DurableError::Conflict)
        ));
    }

    #[tokio::test]
    async fn timer_cutoff_cannot_revoke_live_file_or_memory_claims() {
        let dir = tempdir().unwrap();
        let file = FileTimerStore::new(dir.path());
        let memory = parrot_orchestration_runtime::MemoryTimerStore::default();
        for store in [&file as &dyn TimerStore, &memory] {
            store
                .schedule(TimerRecord {
                    timer_id: "cutoff".into(),
                    run_id: "run".into(),
                    due_unix_ms: 1,
                })
                .await
                .unwrap();
            let before = now_unix_ms();
            let claim = store
                .claim_due(1, "first".into(), 60_000)
                .await
                .unwrap()
                .pop()
                .unwrap();
            assert!(claim.expires_unix_ms >= before + 60_000);
            assert!(store
                .claim_due(u64::MAX, "other".into(), 60_000)
                .await
                .unwrap()
                .is_empty());
            #[allow(deprecated)]
            let legacy = store.due(u64::MAX).await.unwrap();
            assert!(legacy.is_empty());
            store.nack(&claim, 2).await.unwrap();
            let next = store
                .claim_due(u64::MAX, "other".into(), 60_000)
                .await
                .unwrap()
                .pop()
                .unwrap();
            assert!(next.expires_unix_ms <= now_unix_ms() + 60_000);
            assert_ne!(next.claim_id, claim.claim_id);
            assert!(store.ack(&claim).await.is_err());
            store.ack(&next).await.unwrap();
        }
    }

    #[tokio::test]
    async fn timer_bad_lease_parameters_do_not_consume_a_delivery() {
        let dir = tempdir().unwrap();
        let file = FileTimerStore::new(dir.path());
        let memory = parrot_orchestration_runtime::MemoryTimerStore::default();
        for store in [&memory as &dyn TimerStore, &file] {
            store
                .schedule(TimerRecord {
                    timer_id: "bad".into(),
                    run_id: "run".into(),
                    due_unix_ms: 0,
                })
                .await
                .unwrap();
            for (owner, ttl) in [(" ", 60_000), ("first", 0), ("first", u64::MAX)] {
                assert!(store.claim_due(0, owner.into(), ttl).await.is_err());
            }
            let claim = store
                .claim_due(0, "owner".into(), 60_000)
                .await
                .unwrap()
                .pop()
                .unwrap();
            store.ack(&claim).await.unwrap();
        }
    }

    #[tokio::test]
    async fn timer_reuse_after_interrupted_cleanup_fences_old_receipt() {
        for retry in [false, true] {
            let dir = tempdir().unwrap();
            let open = || FileTimerStore::new(dir.path());
            let store = open();
            let timer = TimerRecord {
                timer_id: "same".into(),
                run_id: "run".into(),
                due_unix_ms: 1,
            };
            store.schedule(timer.clone()).await.unwrap();
            let stale = store
                .claim_due(now_unix_ms(), "old".into(), 60_000)
                .await
                .unwrap()
                .pop()
                .unwrap();
            let mut next = timer.clone();
            // Simulate a committed list update followed by exit before claim removal.
            if retry {
                next.due_unix_ms += 1;
                store
                    .store
                    .write(&dir.path().join("timers.json"), &vec![next.clone()])
                    .await
                    .unwrap();
            } else {
                store
                    .store
                    .write(&dir.path().join("timers.json"), &Vec::<TimerRecord>::new())
                    .await
                    .unwrap();
                open().schedule(next.clone()).await.unwrap();
            }
            assert!(open().ack(&stale).await.is_err());
            assert!(open().nack(&stale, 3).await.is_err());
            let claim = open()
                .claim_due(2, "next".into(), 60_000)
                .await
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(claim.timer, next);
            open().ack(&claim).await.unwrap();
        }
    }

    #[tokio::test]
    async fn timer_expiry_at_publish_preserves_schedule_and_claim() {
        for acknowledge in [true, false] {
            let dir = tempdir().unwrap();
            let mut timers = FileTimerStore::new(dir.path());
            let now = now_unix_ms();
            let timer = TimerRecord {
                timer_id: "redelivery".into(),
                run_id: "run".into(),
                due_unix_ms: now,
            };
            timers.schedule(timer.clone()).await.unwrap();
            let claim = timers
                .claim_due(now, "first".into(), 60_000)
                .await
                .unwrap()
                .pop()
                .unwrap();
            timers.store.publish_unix_ms = Some(claim.expires_unix_ms);
            let result = if acknowledge {
                timers.ack(&claim).await
            } else {
                timers.nack(&claim, claim.expires_unix_ms + 100).await
            };
            assert!(
                matches!(result, Err(DurableError::Fenced)),
                "ack={acknowledge} {result:?}"
            );
            let reopened = FileTimerStore::new(dir.path());
            assert!(reopened
                .claim_due(claim.expires_unix_ms - 1, "second".into(), 60_000)
                .await
                .unwrap()
                .is_empty());
            let mut expired = claim.clone();
            expired.expires_unix_ms = now_unix_ms();
            reopened
                .store
                .write(
                    &reopened.store.path("timer-claims", &timer.timer_id),
                    &expired,
                )
                .await
                .unwrap();
            let recovered = reopened
                .claim_due(claim.expires_unix_ms, "second".into(), 60_000)
                .await
                .unwrap();
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].timer, timer);
            assert_ne!(recovered[0].claim_id, claim.claim_id);
            reopened.ack(&recovered[0]).await.unwrap();
        }
    }

    #[tokio::test]
    async fn expired_file_timer_claim_cannot_ack_or_nack() {
        let dir = tempdir().unwrap();
        let timers = FileTimerStore::new(dir.path());
        timers
            .schedule(TimerRecord {
                timer_id: "expired".into(),
                run_id: "run".into(),
                due_unix_ms: 0,
            })
            .await
            .unwrap();
        let mut claim = timers
            .claim_due(0, "owner".into(), 60_000)
            .await
            .unwrap()
            .pop()
            .unwrap();
        claim.expires_unix_ms = now_unix_ms();
        timers
            .store
            .write(&timers.store.path("timer-claims", "expired"), &claim)
            .await
            .unwrap();
        assert!(matches!(
            timers.ack(&claim).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            timers.nack(&claim, 10).await,
            Err(DurableError::Fenced)
        ));
        let recovered = timers.claim_due(0, "new-owner".into(), 100).await.unwrap();
        assert_eq!(recovered.len(), 1);
    }

    #[tokio::test]
    async fn file_timer_claim_fencing_token_is_required_for_ack_and_nack() {
        let dir = tempdir().unwrap();
        let timers = FileTimerStore::new(dir.path());
        let now = now_unix_ms();
        timers
            .schedule(TimerRecord {
                timer_id: "token-fenced".into(),
                run_id: "run".into(),
                due_unix_ms: now,
            })
            .await
            .unwrap();
        let claim = timers
            .claim_due(now, "owner".into(), 10_000)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let mut stale = claim.clone();
        stale.fencing_token = stale.fencing_token.saturating_add(1);
        assert!(matches!(
            timers.ack(&stale).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            timers.nack(&stale, 10).await,
            Err(DurableError::Fenced)
        ));
        timers.ack(&claim).await.unwrap();
    }

    #[tokio::test]
    async fn namespace_cursor_outbox_and_lease_fencing_are_enforced() {
        let dir = tempdir().unwrap();
        let first = FileEventStore::new_in_namespace(dir.path(), "tenant-a");
        let second = FileEventStore::new_in_namespace(dir.path(), "tenant-b");
        for id in ["e1", "e2"] {
            first
                .append(OrchestrationEvent {
                    event_id: id.into(),
                    run_id: "run".into(),
                    step_id: None,
                    node_id: None,
                    kind: parrot_orchestration_core::EventKind::RunCreated,
                    payload: None,
                })
                .await
                .unwrap();
        }
        assert!(second.read("run").await.unwrap().is_empty());
        let page = first.read_from("run", None, 1).await.unwrap();
        assert_eq!(page.events.len(), 1);
        assert!(page.next.is_some());
        let empty_page = first.read_from("run", None, 0).await.unwrap();
        assert!(empty_page.events.is_empty());
        assert!(empty_page.next.is_some());
        let page2 = first.read_from("run", page.next.as_ref(), 2).await.unwrap();
        assert_eq!(page2.events.len(), 1);

        let outbox = FileOutboxStore::new_in_namespace(dir.path(), "tenant-a");
        outbox
            .enqueue(OutboxRecord {
                outbox_id: "o1".into(),
                tenant_id: "tenant-a".into(),
                operation_id: "op1".into(),
                payload: OrchestrationValue::text("payload"),
                attempts: 0,
                delivered: false,
            })
            .await
            .unwrap();
        assert_eq!(outbox.pending("tenant-a", 10).await.unwrap().len(), 1);
        assert!(outbox.pending("tenant-a", 0).await.unwrap().is_empty());
        outbox.nack("o1").await.unwrap();
        assert_eq!(outbox.pending("tenant-a", 10).await.unwrap()[0].attempts, 1);
        outbox.ack("o1").await.unwrap();
        assert!(outbox.pending("tenant-a", 10).await.unwrap().is_empty());

        let leases = FileLeaseStore::new_in_namespace(dir.path(), "tenant-a");
        let first = leases
            .acquire("worker".into(), "a".into(), 0, 30_000)
            .await
            .unwrap();
        leases.release_fenced(&first).await.unwrap();
        let second = leases
            .acquire("worker".into(), "b".into(), 2, 30_000)
            .await
            .unwrap();
        assert!(second.fencing_token > first.fencing_token);
        assert_eq!(first.fencing_token, 1);
    }

    #[tokio::test]
    async fn outbox_deduplication_cannot_cross_tenants() {
        async fn check(store: impl OutboxStore) {
            let row = sample_effect();
            store.enqueue(row.clone()).await.unwrap();
            store.ack(&row.outbox_id).await.unwrap();
            store.enqueue(row.clone()).await.unwrap();
            assert!(store.pending("shop", 1).await.unwrap().is_empty());
            let other = OutboxRecord {
                tenant_id: "other".into(),
                ..row
            };
            assert!(matches!(
                store.enqueue(other).await,
                Err(DurableError::Conflict)
            ));
        }
        let root = tempdir().unwrap();
        check(FileAtomicDurableStore::new(root.path())).await;
        check(FileOutboxStore::new(root.path())).await;
        check(parrot_orchestration_runtime::MemoryAtomicDurableStore::default()).await;
        check(parrot_orchestration_runtime::MemoryOutboxStore::default()).await;
    }

    fn sample_effect() -> OutboxRecord {
        OutboxRecord {
            outbox_id: "order".into(),
            tenant_id: "shop".into(),
            operation_id: "settle".into(),
            payload: OrchestrationValue::text("paid"),
            attempts: 0,
            delivered: false,
        }
    }

    #[tokio::test]
    async fn outbox_never_dispatches_synced_but_unpublished_files() {
        let root = tempdir().unwrap();
        let atomic = FileAtomicDurableStore::new(root.path());
        let plain = FileOutboxStore::new(root.path());
        atomic.enqueue(sample_effect()).await.unwrap();
        plain.enqueue(sample_effect()).await.unwrap();
        for (kind, key, store) in [
            ("atomic", "service-outbox", &atomic as &dyn OutboxStore),
            ("outbox", "order", &plain as &dyn OutboxStore),
        ] {
            let published = atomic.store.path(kind, key);
            let staged = published.with_extension("json.tmp-42-99");
            std::fs::rename(&published, &staged).unwrap();
            assert!(store.pending("shop", 10).await.unwrap().is_empty());
            std::fs::write(&staged, b"{").unwrap();
            assert!(store.pending("shop", 10).await.unwrap().is_empty());
            store.enqueue(sample_effect()).await.unwrap();
            assert_eq!(
                store.pending("shop", 10).await.unwrap(),
                vec![sample_effect()]
            );
            std::fs::write(&published, b"{").unwrap();
            assert!(store.pending("shop", 10).await.is_err());
        }
    }

    #[tokio::test]
    async fn outbox_batch_conflict_rolls_back_and_ambiguous_history_fails_closed() {
        let dir = tempdir().unwrap();
        let store = FileAtomicDurableStore::new(dir.path());
        store.enqueue(sample_effect()).await.unwrap();
        store.ack("order").await.unwrap();
        let second = OutboxRecord {
            outbox_id: "next".into(),
            ..sample_effect()
        };
        let mut request = DurableCommitRequest {
            checkpoint: RunCheckpoint {
                admission: None,
                run_id: "new-run".into(),
                flow_id: "orders".into(),
                flow_version: 1,
                state: RunState::new(OrchestrationValue::Null),
                checkpoint_version: 0,
                fencing_token: 0,
                output: None,
                steps: 0,
                completed: false,
                input: None,
                pending: Default::default(),
                completed_nodes: Default::default(),
                terminal: vec![],
                events: vec![],
                active_nodes: vec![],
                status: CheckpointStatus::InProgress,
            },
            expected_checkpoint_version: 0,
            expected_event_sequence: 0,
            events: vec![],
            effects: vec![second.clone(), sample_effect()],
            fencing_token: 1,
        };
        request.effects[1].tenant_id = "other".into();
        assert!(matches!(
            store.commit(request.clone()).await,
            Err(DurableError::Conflict)
        ));
        assert!(store.checkpoint("new-run").await.unwrap().is_none());
        assert!(store.pending("shop", 10).await.unwrap().is_empty());
        request.effects[1] = sample_effect();
        store.commit(request).await.unwrap();
        assert_eq!(store.pending("shop", 10).await.unwrap(), vec![second]);
        let mut row = store.load_record("new-run").await.unwrap();
        row.effects.insert("order".into(), sample_effect());
        store
            .store
            .write(&store.store.path("atomic", "new-run"), &row)
            .await
            .unwrap();
        assert!(matches!(
            store.pending("shop", 1).await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            store.ack("order").await,
            Err(DurableError::Conflict)
        ));
    }

    #[tokio::test]
    async fn outbox_receipt_waits_for_the_atomic_writer_and_reloads() {
        let root = tempdir().unwrap();
        let writer = FileAtomicDurableStore::new(root.path());
        let reader = FileAtomicDurableStore::new(root.path());
        writer.enqueue(sample_effect()).await.unwrap();
        let guard = writer
            .store
            .acquire_file_lock("atomic", "service-outbox")
            .await
            .unwrap();
        let pending = reader.ack("order");
        tokio::pin!(pending);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), &mut pending)
                .await
                .is_err()
        );
        let mut record = writer.load_record("service-outbox").await.unwrap();
        record.effects.get_mut("order").unwrap().attempts = 7;
        writer
            .store
            .write(&writer.store.path("atomic", "service-outbox"), &record)
            .await
            .unwrap();
        drop(guard);
        pending.await.unwrap();
        let latest = writer.load_record("service-outbox").await.unwrap();
        assert!(latest.effects["order"].delivered);
        assert_eq!(latest.effects["order"].attempts, 7);
    }

    #[tokio::test]
    async fn file_outbox_attempt_counter_overflow_is_rejected() {
        let dir = tempdir().unwrap();
        let record = OutboxRecord {
            outbox_id: "overflow-effect".into(),
            tenant_id: "tenant-a".into(),
            operation_id: "operation".into(),
            payload: OrchestrationValue::Null,
            attempts: u32::MAX,
            delivered: false,
        };
        let outbox = FileOutboxStore::new_in_namespace(dir.path(), "tenant-a");
        outbox.enqueue(record.clone()).await.unwrap();
        assert!(matches!(
            outbox.nack("overflow-effect").await,
            Err(DurableError::Conflict)
        ));
        assert_eq!(
            outbox.pending("tenant-a", 1).await.unwrap()[0].attempts,
            u32::MAX
        );

        let atomic = FileAtomicDurableStore::new(dir.path());
        atomic.enqueue(record).await.unwrap();
        assert!(matches!(
            atomic.nack("overflow-effect").await,
            Err(DurableError::Conflict)
        ));
        assert_eq!(
            atomic.pending("tenant-a", 1).await.unwrap()[0].attempts,
            u32::MAX
        );
    }

    #[tokio::test]
    async fn idempotency_claim_must_still_be_live_at_file_publication() {
        let dir = tempdir().unwrap();
        let mut store = FileIdempotencyStore::new(dir.path());
        store.store.publish_unix_ms = Some(u64::MAX);
        assert!(matches!(
            store.claim_lease("order").await,
            Err(DurableError::Fenced)
        ));
        assert!(!store.store.path("claims", "order").exists());
        let reopened = FileIdempotencyStore::new(dir.path());
        assert!(reopened.claim_lease("order").await.unwrap().is_some());
    }

    async fn interrupted_claim_cleanup(root: &Path) -> (IdempotencyLease, RunResult) {
        let store = FileIdempotencyStore::new(root);
        let lease = store.claim_lease("order").await.unwrap().unwrap();
        let result = RunResult {
            run_id: "paid".into(),
            output: OrchestrationValue::text("receipt"),
            state: RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: Vec::new(),
        };
        // Crash boundary: result rename and sync succeeded, claim unlink did not.
        store
            .store
            .write(&store.store.path("idempotency", "order"), &result)
            .await
            .unwrap();
        (lease, result)
    }

    #[tokio::test]
    async fn idempotency_terminal_result_fences_interrupted_claim_renewal() {
        let dir = tempdir().unwrap();
        let (lease, result) = interrupted_claim_cleanup(dir.path()).await;
        let store = FileIdempotencyStore::new(dir.path());
        assert!(matches!(
            store.renew_lease(&lease, 120_000).await,
            Err(DurableError::Fenced)
        ));
        assert!(!store.store.path("claims", "order").exists());
        assert_eq!(store.get("order").await.unwrap(), Some(result));
    }

    #[tokio::test]
    async fn idempotency_terminal_result_fences_interrupted_lease_commit() {
        let dir = tempdir().unwrap();
        let (lease, result) = interrupted_claim_cleanup(dir.path()).await;
        let store = FileIdempotencyStore::new(dir.path());
        assert!(matches!(
            store.put_lease(&lease, result.clone()).await,
            Err(DurableError::Fenced)
        ));
        assert!(!store.store.path("claims", "order").exists());
        assert_eq!(store.get("order").await.unwrap(), Some(result));
    }

    #[tokio::test]
    async fn idempotency_terminal_result_repairs_interrupted_claim_cleanup() {
        for action in ["acquire", "replay", "conflict"] {
            let dir = tempdir().unwrap();
            let (_, result) = interrupted_claim_cleanup(dir.path()).await;
            let store = FileIdempotencyStore::new(dir.path());
            match action {
                "acquire" => assert!(store.claim_lease("order").await.unwrap().is_none()),
                "replay" => store.put("order".into(), result.clone()).await.unwrap(),
                _ => {
                    let mut other = result.clone();
                    other.run_id = "different".into();
                    assert!(matches!(
                        store.put("order".into(), other).await,
                        Err(DurableError::Conflict)
                    ));
                }
            }
            assert!(!store.store.path("claims", "order").exists());
            assert_eq!(store.get("order").await.unwrap(), Some(result));
        }
    }

    #[tokio::test]
    async fn idempotency_terminal_result_survives_child_exit_before_cleanup() {
        const ROOT: &str = "PARROT_IDEMPOTENCY_TERMINAL_CRASH_ROOT";
        if let Some(path) = std::env::var_os(ROOT) {
            let store = FileIdempotencyStore::new(path);
            let lease = store.claim_lease("order").await.unwrap().unwrap();
            let _lock = store
                .store
                .acquire_file_lock("idempotency", "order")
                .await
                .unwrap();
            let result = RunResult {
                run_id: "confirmed".into(),
                output: OrchestrationValue::text("paid"),
                state: RunState::new(OrchestrationValue::Null),
                steps: 1,
                events: Vec::new(),
            };
            store
                .store
                .write_before(
                    &store.store.path("idempotency", "order"),
                    &result,
                    lease.expires_unix_ms,
                )
                .await
                .unwrap();
            std::process::exit(77);
        }
        let dir = tempdir().unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::idempotency_terminal_result_survives_child_exit_before_cleanup",
            ])
            .env(ROOT, dir.path())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(77), "{child:?}");
        let store = FileIdempotencyStore::new(dir.path());
        let path = store.store.path("claims", "order");
        assert!(path.exists());
        assert!(store.claim_lease("order").await.unwrap().is_none());
        assert!(!path.exists());
        let reopened = FileIdempotencyStore::new(dir.path());
        assert_eq!(
            reopened.get("order").await.unwrap().unwrap().run_id,
            "confirmed"
        );
    }

    #[tokio::test]
    async fn idempotency_terminal_result_decode_error_preserves_claim() {
        let dir = tempdir().unwrap();
        let (lease, _) = interrupted_claim_cleanup(dir.path()).await;
        let store = FileIdempotencyStore::new(dir.path());
        let claim = store.store.path("claims", "order");
        let bytes = tokio::fs::read(&claim).await.unwrap();
        tokio::fs::write(store.store.path("idempotency", "order"), b"{")
            .await
            .unwrap();
        assert!(store.claim_lease("order").await.is_err());
        assert!(store.renew_lease(&lease, 120_000).await.is_err());
        assert_eq!(tokio::fs::read(claim).await.unwrap(), bytes);
    }

    #[tokio::test]
    async fn idempotency_expiry_at_publish_preserves_owner_and_rejects_result() {
        let dir = tempdir().unwrap();
        let mut store = FileIdempotencyStore::new(dir.path());
        let lease = store.claim_lease("order").await.unwrap().unwrap();
        store.store.publish_unix_ms = Some(lease.expires_unix_ms);
        let result = RunResult {
            run_id: "order".into(),
            output: OrchestrationValue::Null,
            state: RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: Vec::new(),
        };
        assert!(matches!(
            store.put_lease(&lease, result).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            store.renew_lease(&lease, 120_000).await,
            Err(DurableError::Fenced)
        ));
        let reopened = FileIdempotencyStore::new(dir.path());
        assert!(reopened.get("order").await.unwrap().is_none());
        let claim = reopened
            .store
            .read::<IdempotencyClaim>(&reopened.store.path("claims", "order"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.token, lease.token);
        assert_eq!(claim.expires_unix_ms, lease.expires_unix_ms);
    }

    #[tokio::test]
    async fn file_claim_expiry_fences_a_reopened_worker_without_rewriting_its_record() {
        let dir = tempdir().unwrap();
        let first =
            FileIdempotencyStore::new_in_namespace(dir.path(), "tenant").with_lease_ttl_ms(80);
        let old = first.claim_lease("payment").await.unwrap().unwrap();
        let second = FileIdempotencyStore::new_in_namespace(dir.path(), "tenant");
        let remaining = old.expires_unix_ms.saturating_sub(now_unix_ms());
        assert!(remaining <= 80);
        tokio::time::sleep(std::time::Duration::from_millis(remaining + 5)).await;
        let current = second.claim_lease("payment").await.unwrap().unwrap();
        assert_ne!(current.token, old.token);
        assert!(matches!(
            first.renew_lease(&old, 120_000).await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            first.release_lease(&old).await,
            Err(DurableError::Fenced)
        ));
        assert!(first.claim_lease("payment").await.unwrap().is_none());
        second.release_lease(&current).await.unwrap();
    }

    #[tokio::test]
    async fn stale_idempotency_claim_is_recovered_after_lease_expiry() {
        let dir = tempdir().unwrap();
        let store = FileIdempotencyStore::new(dir.path());
        assert!(store.claim("stale").await.unwrap());
        let claim_path = dir
            .path()
            .join("claims")
            .join(encode_key("stale") + ".json");
        let mut claim: IdempotencyClaim =
            serde_json::from_slice(&tokio::fs::read(&claim_path).await.unwrap()).unwrap();
        claim.expires_unix_ms = 0;
        tokio::fs::write(&claim_path, serde_json::to_vec(&claim).unwrap())
            .await
            .unwrap();
        assert!(store.claim("stale").await.unwrap());
    }

    #[tokio::test]
    async fn stale_idempotency_lease_cannot_release_or_overwrite_new_owner() {
        let dir = tempdir().unwrap();
        let store = FileIdempotencyStore::new(dir.path());
        let first = store.claim_lease("fenced").await.unwrap().unwrap();
        let claim_path = dir
            .path()
            .join("claims")
            .join(encode_key("fenced") + ".json");
        let mut claim: IdempotencyClaim =
            serde_json::from_slice(&tokio::fs::read(&claim_path).await.unwrap()).unwrap();
        claim.expires_unix_ms = 0;
        tokio::fs::write(&claim_path, serde_json::to_vec(&claim).unwrap())
            .await
            .unwrap();
        let second = store.claim_lease("fenced").await.unwrap().unwrap();
        assert_ne!(first.token, second.token);
        assert!(matches!(
            store.release_lease(&first).await,
            Err(DurableError::Fenced)
        ));
        let stale_result = RunResult {
            run_id: "stale".into(),
            output: OrchestrationValue::text("stale"),
            state: RunState::new(OrchestrationValue::text("stale")),
            steps: 1,
            events: Vec::new(),
        };
        assert!(matches!(
            store.put_lease(&first, stale_result).await,
            Err(DurableError::Fenced)
        ));
        let current_result = RunResult {
            run_id: "current".into(),
            output: OrchestrationValue::text("current"),
            state: RunState::new(OrchestrationValue::text("current")),
            steps: 1,
            events: Vec::new(),
        };
        store
            .put_lease(&second, current_result.clone())
            .await
            .unwrap();
        assert_eq!(store.get("fenced").await.unwrap(), Some(current_result));
    }

    #[tokio::test]
    async fn idempotency_lease_renew_preserves_token_and_fences_stale_owner() {
        let dir = tempdir().unwrap();
        let store = FileIdempotencyStore::new(dir.path());
        let lease = store.claim_lease("renew").await.unwrap().unwrap();
        let renewed = store.renew_lease(&lease, 120_000).await.unwrap();
        assert_eq!(renewed.key, lease.key);
        assert_eq!(renewed.token, lease.token);
        assert!(renewed.expires_unix_ms > lease.expires_unix_ms);

        let claim_path = dir
            .path()
            .join("claims")
            .join(encode_key("renew") + ".json");
        let mut claim: IdempotencyClaim =
            serde_json::from_slice(&tokio::fs::read(&claim_path).await.unwrap()).unwrap();
        claim.expires_unix_ms = 0;
        tokio::fs::write(&claim_path, serde_json::to_vec(&claim).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            store.renew_lease(&renewed, 120_000).await,
            Err(DurableError::Fenced)
        ));
    }

    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn subflow_start_has_one_owner_and_reopens_with_the_same_charge() {
        let dir = tempdir().unwrap();
        let mut record = SubflowRecord {
            child_steps: None,
            usage: None,
            parent_run_id: "parent".into(),
            parent_node_id: "node".into(),
            child_run_id: "child".into(),
            parent_budget_version: 7,
            status: SubflowStatus::Running,
            error: None,
            result: None,
        };
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(8));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let store = FileSubflowStore::new(dir.path());
            let child = record.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                store.claim_start(child).await.unwrap().1
            }));
        }
        let mut owners = 0;
        for task in tasks {
            owners += usize::from(task.await.unwrap());
        }
        assert_eq!(owners, 1);
        let initial = record.clone();
        record.status = SubflowStatus::Completed;
        record.result = Some(OrchestrationValue::text("receipt"));
        record.child_steps = Some(4);
        record.usage = Some(parrot_orchestration_core::ResourceCost {
            external_calls: 1,
            bytes: 10,
            cost_micros: 20,
        });
        let mut legacy = serde_json::to_value(&record).unwrap();
        legacy.as_object_mut().unwrap().remove("child_steps");
        let legacy: SubflowRecord = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy.child_steps, None);
        assert_eq!(legacy.usage, record.usage);
        FileSubflowStore::new(dir.path())
            .update(record.clone())
            .await
            .unwrap();
        let reopened = FileSubflowStore::new(dir.path());
        assert_eq!(
            reopened.claim_start(initial.clone()).await.unwrap(),
            (record.clone(), false)
        );
        let mut stale = initial;
        stale.parent_budget_version -= 1;
        assert!(reopened.claim_start(stale).await.is_err());
        let mut changed = record.clone();
        changed.child_steps = Some(1);
        assert!(reopened.update(changed).await.is_err());
        record.usage = None;
        assert!(reopened.update(record).await.is_err());
    }

    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn workflow_file_stores_preserve_acl_completion_and_compensation_state() {
        let dir = tempdir().unwrap();
        let inbox = FileExternalEventInbox::new(dir.path());
        inbox
            .publish(ExternalEvent {
                event_id: "evt-1".into(),
                tenant_id: "tenant".into(),
                event_type: "order.paid".into(),
                correlation_key: "order-1".into(),
                payload: OrchestrationValue::text("paid"),
                occurred_unix_ms: 1,
                source: "test".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            inbox
                .take("tenant", "order.paid", "order-1")
                .await
                .unwrap()
                .unwrap()
                .event_id,
            "evt-1"
        );

        let tasks = FileHumanTaskStore::new(dir.path());
        let task = HumanTaskRecord {
            task_id: "task-1".into(),
            run_id: "run".into(),
            tenant_id: "tenant".into(),
            assignee: "alice".into(),
            candidate_groups: Vec::new(),
            title: "Approve".into(),
            input: OrchestrationValue::Null,
            status: HumanTaskStatus::Created,
            due_unix_ms: None,
            version: 0,
            result: None,
        };
        tasks.create(task).await.unwrap();
        assert!(tasks
            .complete("task-1", "tenant", "mallory", 0, HumanTaskDecision::Cancel,)
            .await
            .is_err());
        let done = tasks
            .complete(
                "task-1",
                "tenant",
                "alice",
                0,
                HumanTaskDecision::Approve {
                    output: OrchestrationValue::text("yes"),
                },
            )
            .await
            .unwrap();
        assert_eq!(done.status, HumanTaskStatus::Approved);

        let subflows = FileSubflowStore::new(dir.path());
        let record = SubflowRecord {
            child_steps: None,
            usage: None,
            parent_run_id: "parent".into(),
            parent_node_id: "child".into(),
            child_run_id: "child-run".into(),
            parent_budget_version: 2,
            status: SubflowStatus::Running,
            error: None,
            result: None,
        };
        subflows.admit(record).await.unwrap();
        subflows
            .apply_completion(SubflowCompletionCommand::Completed {
                child_run_id: "child-run".into(),
                result: OrchestrationValue::text("done"),
            })
            .await
            .unwrap();
        assert_eq!(
            subflows.get("child-run").await.unwrap().unwrap().status,
            SubflowStatus::Completed
        );
        let mut regressed = subflows.get("child-run").await.unwrap().unwrap();
        regressed.status = SubflowStatus::Running;
        regressed.result = None;
        assert!(subflows.update(regressed).await.is_err());

        let stack = FileCompensationStack::new(dir.path());
        stack
            .push(
                "run",
                CompensationEntry {
                    source_activity_id: "activity".into(),
                    compensation_node_id: "undo".into(),
                    input: OrchestrationValue::Null,
                    completed_sequence: 1,
                },
            )
            .await
            .unwrap();
        assert!(stack.pop("run").await.unwrap().is_some());
        let state = FileCompensationStateStore::new(dir.path());
        state
            .save(CompensationRunRecord {
                run_id: "run".into(),
                status: CompensationRunStatus::ManualIntervention,
                original_error: Some("undo failed".into()),
                attempted: 1,
                failures: vec!["undo failed".into()],
                updated_unix_ms: 1,
            })
            .await
            .unwrap();
        assert_eq!(
            state.get("run").await.unwrap().unwrap().status,
            CompensationRunStatus::ManualIntervention
        );
    }

    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn external_event_claim_worker() {
        let Some(root) = std::env::var_os("PARROT_TEST_EVENT_CLAIM_DIR") else {
            return;
        };
        let inbox = FileExternalEventInbox::new(&root);
        let claim = inbox
            .claim("tenant", "order.paid", "order")
            .await
            .unwrap()
            .unwrap();
        std::fs::write(
            PathBuf::from(root).join("receipt"),
            serde_json::to_vec(&claim).unwrap(),
        )
        .unwrap();
        // Exit without acknowledging or releasing the reservation.
    }

    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn external_event_claim_fences_previous_process_after_recovery() {
        let dir = tempdir().unwrap();
        let inbox = FileExternalEventInbox::new(dir.path());
        let event = ExternalEvent {
            event_id: "id".into(),
            tenant_id: "tenant".into(),
            event_type: "order.paid".into(),
            correlation_key: "order".into(),
            payload: OrchestrationValue::text("paid"),
            occurred_unix_ms: 1,
            source: "test".into(),
        };
        inbox.publish(event.clone()).await.unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::external_event_claim_worker"])
            .env("PARROT_TEST_EVENT_CLAIM_DIR", dir.path())
            .status()
            .unwrap();
        assert!(status.success());
        let old: ExternalEventClaim =
            serde_json::from_slice(&std::fs::read(dir.path().join("receipt")).unwrap()).unwrap();
        let mut expired = old.clone();
        expired.expires_unix_ms = 0;
        inbox
            .store
            .write(&inbox.claim_path(&old.claim_id), &expired)
            .await
            .unwrap();
        let current = inbox
            .claim("tenant", "order.paid", "order")
            .await
            .unwrap()
            .unwrap();
        assert_ne!(old.claim_id, current.claim_id);
        let _ = inbox.ack(&old).await;
        let _ = inbox.nack(&old).await;
        inbox.publish(event.clone()).await.unwrap();
        assert!(inbox
            .take("tenant", "order.paid", "order")
            .await
            .unwrap()
            .is_none());
        let mut forged = current.clone();
        forged.event.payload = OrchestrationValue::text("forged");
        assert!(inbox.nack(&forged).await.is_err());
        assert!(inbox.ack(&forged).await.is_err());
        inbox.nack(&current).await.unwrap();
        assert_eq!(
            inbox.take("tenant", "order.paid", "order").await.unwrap(),
            Some(event)
        );
        assert!(inbox
            .take("tenant", "order.paid", "order")
            .await
            .unwrap()
            .is_none());
    }

    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn file_external_event_claim_ack_nack_and_expiry_are_recoverable() {
        let dir = tempdir().unwrap();
        let inbox = FileExternalEventInbox::new(dir.path()).with_claim_ttl_ms(60_000);
        let event = ExternalEvent {
            event_id: "claim-event".into(),
            tenant_id: "tenant".into(),
            event_type: "order.paid".into(),
            correlation_key: "order-claim".into(),
            payload: OrchestrationValue::text("paid"),
            occurred_unix_ms: 1,
            source: "test".into(),
        };
        inbox.publish(event.clone()).await.unwrap();
        let claim = inbox
            .claim("tenant", "order.paid", "order-claim")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.event, event);
        assert!(inbox
            .claim("tenant", "order.paid", "order-claim")
            .await
            .unwrap()
            .is_none());
        inbox.nack(&claim).await.unwrap();
        let retry = inbox
            .claim("tenant", "order.paid", "order-claim")
            .await
            .unwrap()
            .unwrap();
        inbox.ack(&retry).await.unwrap();
        inbox.ack(&retry).await.unwrap();
        assert!(inbox
            .claim("tenant", "order.paid", "order-claim")
            .await
            .unwrap()
            .is_none());

        inbox.publish(event.clone()).await.unwrap();
        assert!(
            FileExternalEventInbox::new(dir.path())
                .claim("tenant", "order.paid", "order-claim")
                .await
                .unwrap()
                .is_none(),
            "acknowledged event was delivered twice"
        );
        let mut conflicting = event.clone();
        conflicting.source = "different".into();
        assert!(inbox.publish(conflicting).await.is_err());
        let mut forged = retry.clone();
        forged.event.payload = OrchestrationValue::Null;
        assert!(inbox.ack(&forged).await.is_err());
        assert!(inbox.nack(&retry).await.is_err());
        let mut other = event.clone();
        other.tenant_id = "other".into();
        inbox.publish(other.clone()).await.unwrap();
        assert_eq!(
            inbox
                .take("other", "order.paid", "order-claim")
                .await
                .unwrap(),
            Some(other)
        );
        let mut next = event;
        next.event_id = "next-event".into();
        inbox.publish(next).await.unwrap();
        let stale = inbox
            .claim("tenant", "order.paid", "order-claim")
            .await
            .unwrap()
            .unwrap();
        let stale_path = inbox.claim_path(&stale.claim_id);
        let mut expired = stale.clone();
        expired.expires_unix_ms = 0;
        tokio::fs::write(&stale_path, serde_json::to_vec(&expired).unwrap())
            .await
            .unwrap();
        let recovered = FileExternalEventInbox::new(dir.path())
            .claim("tenant", "order.paid", "order-claim")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.event.event_id, "next-event");
        assert_eq!(recovered.event.tenant_id, "tenant");
        inbox.ack(&recovered).await.unwrap();
    }

    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn external_event_consumption_survives_interrupted_cleanup_and_rejects_corruption() {
        let dir = tempdir().unwrap();
        let inbox = FileExternalEventInbox::new(dir.path());
        let event = ExternalEvent {
            event_id: "payment".into(),
            tenant_id: "tenant".into(),
            event_type: "paid".into(),
            correlation_key: "order".into(),
            payload: OrchestrationValue::text("private payment details"),
            occurred_unix_ms: 1,
            source: "billing".into(),
        };
        inbox.publish(event.clone()).await.unwrap();
        let claim = inbox
            .claim("tenant", "paid", "order")
            .await
            .unwrap()
            .unwrap();
        inbox
            .store
            .write(
                &inbox.store.path("workflow-events", "tenant"),
                &vec![event.clone()],
            )
            .await
            .unwrap();
        inbox.mark_consumed(&claim).await.unwrap();
        let marker = inbox.consumed_path(&event).unwrap();
        assert!(!std::fs::read_to_string(&marker)
            .unwrap()
            .contains("private payment details"));
        let restarted = FileExternalEventInbox::new(dir.path());
        assert!(restarted
            .take("tenant", "paid", "order")
            .await
            .unwrap()
            .is_none());
        assert!(!inbox.claim_path(&claim.claim_id).exists());
        restarted.ack(&claim).await.unwrap();
        std::fs::write(marker, b"{").unwrap();
        assert!(restarted.publish(event).await.is_err());
        assert!(restarted.ack(&claim).await.is_err());
    }

    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn active_external_claim_blocks_crash_window_reclaim_until_expiry() {
        let dir = tempdir().unwrap();
        let inbox = FileExternalEventInbox::new(dir.path()).with_claim_ttl_ms(60_000);
        let event = ExternalEvent {
            event_id: "crash-window-event".into(),
            tenant_id: "tenant".into(),
            event_type: "order.paid".into(),
            correlation_key: "order-crash-window".into(),
            payload: OrchestrationValue::text("paid"),
            occurred_unix_ms: 1,
            source: "test".into(),
        };
        inbox.publish(event.clone()).await.unwrap();
        let claim = ExternalEventClaim {
            claim_id: "tenant:crash-window-event".into(),
            event: event.clone(),
            expires_unix_ms: now_unix_ms().saturating_add(60_000),
        };
        inbox.store.ensure_root().await.unwrap();
        inbox
            .store
            .write(&inbox.claim_path(&claim.claim_id), &claim)
            .await
            .unwrap();

        let restarted = FileExternalEventInbox::new(dir.path());
        assert!(restarted
            .claim("tenant", "order.paid", "order-crash-window")
            .await
            .unwrap()
            .is_none());

        let mut expired = claim;
        expired.expires_unix_ms = 0;
        restarted
            .store
            .write(&restarted.claim_path(&expired.claim_id), &expired)
            .await
            .unwrap();
        let recovered = restarted
            .claim("tenant", "order.paid", "order-crash-window")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.event.event_id, "crash-window-event");
    }

    fn admission_request() -> DurableCommitRequest {
        let run = "atomic-run";
        let checkpoint = RunCheckpoint {
            admission: None,
            run_id: run.into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::Null),
            checkpoint_version: 0,
            fencing_token: 0,
            output: None,
            steps: 0,
            completed: false,
            input: None,
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: vec![],
            events: vec![],
            active_nodes: vec![],
            status: CheckpointStatus::InProgress,
        };
        let effect = OutboxRecord {
            outbox_id: "out".into(),
            tenant_id: "t".into(),
            operation_id: "op".into(),
            payload: OrchestrationValue::Null,
            attempts: 0,
            delivered: false,
        };
        DurableCommitRequest {
            checkpoint,
            expected_checkpoint_version: 0,
            expected_event_sequence: 0,
            events: vec![OrchestrationEvent {
                event_id: "event".into(),
                run_id: run.into(),
                step_id: None,
                node_id: None,
                kind: parrot_orchestration_core::EventKind::RunCreated,
                payload: None,
            }],
            effects: vec![effect],
            fencing_token: 7,
        }
    }

    #[tokio::test]
    async fn remote_commit_keeps_validity_and_namespace() {
        use crate::service::{
            serve_tcp, DurableServiceClient, StoreBackedDurableService, TcpDurableServiceTransport,
        };
        let root = tempdir().unwrap();
        let ns = DurableNamespace::new("app", "runtime", "t", "atomic-run");
        let db = Arc::new(FileDurableServiceStore::new_scoped(root.path(), &ns));
        let service = Arc::new(StoreBackedDurableService::new(db.clone(), ns.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = DurableServiceClient::new(
            Arc::new(TcpDurableServiceTransport::new(
                listener.local_addr().unwrap().to_string(),
            )),
            ns,
        );
        let server = tokio::spawn(serve_tcp(listener, service));
        let mut foreign = admission_request();
        foreign.effects[0].tenant_id = "another".into();
        assert!(matches!(
            client
                .commit_with_validity(foreign, Some(0..u64::MAX))
                .await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            client
                .commit_with_validity(admission_request(), Some(0..1))
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(db.load("atomic-run").await.unwrap().is_none());
        assert!(db.read("atomic-run").await.unwrap().is_empty());
        assert!(db.pending("t", 10).await.unwrap().is_empty());
        client
            .commit_with_validity(admission_request(), Some(0..u64::MAX))
            .await
            .unwrap();
        assert_eq!(
            db.load("atomic-run")
                .await
                .unwrap()
                .unwrap()
                .checkpoint_version,
            1
        );
        assert_eq!(db.read("atomic-run").await.unwrap().len(), 1);
        assert_eq!(db.pending("t", 10).await.unwrap().len(), 1);
        server.abort();
    }

    #[tokio::test]
    async fn atomic_admission_is_all_or_nothing_for_memory_and_file() {
        use parrot_orchestration_runtime::MemoryAtomicDurableStore;
        async fn check(
            store: impl AtomicDurableStore + CheckpointStore + EventStore + OutboxStore,
        ) {
            let run = "atomic-run";
            let request = admission_request();
            let effect = request.effects[0].clone();
            for window in [0..1, u64::MAX - 1..u64::MAX, 1..1] {
                assert!(matches!(
                    store
                        .commit_with_validity(request.clone(), Some(window))
                        .await,
                    Err(DurableError::Fenced)
                ));
                assert!(store.load(run).await.unwrap().is_none());
                assert!(store.read(run).await.unwrap().is_empty());
                assert!(store.pending("t", 10).await.unwrap().is_empty());
            }
            let mut wrong_revision = request.clone();
            wrong_revision.checkpoint.checkpoint_version = 4;
            let mut wrong_run = request.clone();
            let mut event = wrong_run.events[0].clone();
            event.run_id = "other".into();
            wrong_run.checkpoint.events.push(event);
            let mut collision = request.clone();
            collision.effects.push(OutboxRecord {
                operation_id: "other".into(),
                ..effect.clone()
            });
            for invalid in [wrong_revision, wrong_run, collision] {
                assert!(matches!(
                    store.commit(invalid).await,
                    Err(DurableError::Conflict)
                ));
            }
            let mut wrong_fence = request.clone();
            wrong_fence.checkpoint.fencing_token = 6;
            assert!(matches!(
                store.commit(wrong_fence).await,
                Err(DurableError::Fenced)
            ));
            assert!(store.load(run).await.unwrap().is_none());
            assert!(store.read(run).await.unwrap().is_empty());
            assert!(store.pending("t", 10).await.unwrap().is_empty());

            let mut valid = request.clone();
            valid.effects.push(effect.clone());
            store
                .commit_with_validity(valid, Some(0..u64::MAX))
                .await
                .unwrap();
            let mut last = store.load(run).await.unwrap().unwrap();
            assert_eq!((last.checkpoint_version, last.fencing_token), (1, 7));
            let mut takeover = request.clone();
            takeover.expected_checkpoint_version = 1;
            takeover.checkpoint = last.clone();
            takeover.effects[0].tenant_id = "other".into();
            assert!(matches!(
                store.commit(takeover).await,
                Err(DurableError::Conflict)
            ));
            last.checkpoint_version = u64::MAX;
            store.save(last.clone()).await.unwrap();
            let exhausted = DurableCommitRequest {
                checkpoint: last.clone(),
                expected_checkpoint_version: u64::MAX,
                ..request
            };
            assert!(matches!(
                store.commit(exhausted).await,
                Err(DurableError::Conflict)
            ));
            assert_eq!(store.load(run).await.unwrap(), Some(last));
            assert_eq!(store.pending("t", 10).await.unwrap(), vec![effect]);
            assert_eq!(store.read(run).await.unwrap().len(), 1);
        }
        check(MemoryAtomicDurableStore::default()).await;
        let root = tempdir().unwrap();
        check(FileAtomicDurableStore::new(root.path())).await;
    }

    #[tokio::test]
    async fn file_atomic_store_commits_checkpoint_events_and_effects_together() {
        let dir = tempdir().unwrap();
        let store = FileAtomicDurableStore::new(dir.path());
        let event = OrchestrationEvent {
            event_id: "event-1".into(),
            run_id: "atomic-run".into(),
            step_id: None,
            node_id: None,
            kind: parrot_orchestration_core::EventKind::RunCreated,
            payload: None,
        };
        let checkpoint = RunCheckpoint {
            admission: None,
            run_id: "atomic-run".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState::new(OrchestrationValue::text("done")),
            checkpoint_version: 0,
            fencing_token: 0,
            output: None,
            steps: 1,
            completed: false,
            input: Some(OrchestrationValue::text("input")),
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        };
        store
            .commit(DurableCommitRequest {
                checkpoint,
                expected_checkpoint_version: 0,
                expected_event_sequence: 0,
                events: vec![event.clone(), event],
                effects: vec![OutboxRecord {
                    outbox_id: "effect-1".into(),
                    tenant_id: "tenant".into(),
                    operation_id: "op-1".into(),
                    payload: OrchestrationValue::text("effect"),
                    attempts: 0,
                    delivered: false,
                }],
                fencing_token: 1,
            })
            .await
            .unwrap();
        assert_eq!(store.events("atomic-run").await.unwrap().len(), 1);
        assert_eq!(store.pending_effects("atomic-run").await.unwrap().len(), 1);
        assert_eq!(
            store
                .checkpoint("atomic-run")
                .await
                .unwrap()
                .unwrap()
                .checkpoint_version,
            1
        );
    }
}
