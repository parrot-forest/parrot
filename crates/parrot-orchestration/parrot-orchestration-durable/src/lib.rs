//! Portable file-backed implementations of the orchestration durable stores.
//!
//! The runtime only depends on the store traits. This crate provides a small
//! JSON-on-disk adapter suitable for local development, deterministic tests and
//! single-process deployments. Writes use a temporary file followed by rename,
//! so a completed record is never observed partially written.

use async_trait::async_trait;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, DurableError, DurableNamespace,
    EventStore, IdempotencyLease, IdempotencyStore, Lease, LeaseStore, OutboxRecord, OutboxStore,
    RunCheckpoint, RunResult, TimerClaim, TimerRecord, TimerStore,
};
use parrot_workflow_core::compensation::{
    CompensationClaim, CompensationLedger, CompensationProgress, CompensationReceipt,
    CompensationScope,
};
use parrot_workflow_core::{
    activity::ActivityKey, CompensationEntry, CompensationRegistration, CompensationRunRecord,
    CompensationRunStatus, CompensationStack, CompensationStateStore, ExternalEvent,
    ExternalEventClaim, ExternalEventInbox, HumanTaskDecision, HumanTaskRecord, HumanTaskStatus,
    HumanTaskStore, SubflowRecord, SubflowStatus, SubflowStore,
};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

mod activity;
mod feed;
mod profile;
pub use profile::{SingleProcessRuntime, SingleProcessTestConfig};
#[cfg(feature = "postgres")]
pub mod postgres;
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
    fail_write: Option<Arc<std::sync::atomic::AtomicBool>>,
    ambiguous_legacy_root: Option<Arc<PathBuf>>,
    lock: Arc<Mutex<()>>,
}

#[derive(Clone, Debug, Default, Serialize, serde::Deserialize)]
struct FileAtomicRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    feed_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    feed: Option<feed::StoredFeed>,
    checkpoint: Option<RunCheckpoint>,
    events: Vec<parrot_orchestration_core::OrchestrationEvent>,
    effects: std::collections::BTreeMap<String, OutboxRecord>,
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

    async fn release(&self, key: &str, owner: &str) -> Result<(), DurableError> {
        self.lease.release(key, owner).await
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
        record.checkpoint = Some(request.checkpoint);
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
        self.store
            .write(&self.store.path("atomic", &run_id), &record)
            .await
            .map_err(|error| DurableError::Store(error.to_string()))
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
        record.checkpoint = Some(checkpoint);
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
        record.checkpoint = Some(checkpoint.for_cas(run_id, expected_version)?);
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
        self.mutate_effect(outbox_id, |effect| {
            effect.delivered = true;
            Ok(())
        })
        .await
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        self.mutate_effect(outbox_id, |effect| {
            if !effect.delivered {
                increment_outbox_attempts(effect)?;
            }
            Ok(())
        })
        .await
    }
}

impl FileAtomicDurableStore {
    async fn mutate_effect<F>(&self, outbox_id: &str, mutator: F) -> Result<(), DurableError>
    where
        F: FnOnce(&mut OutboxRecord) -> Result<(), DurableError>,
    {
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
        if !effect.same_effect(&original) {
            return Err(DurableError::Conflict);
        }
        mutator(effect)?;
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
const EVENT_CLAIM_TTL_MS: u64 = 60_000;

impl FileStore {
    fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Arc::new(root.into()),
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
        let mut file = tokio::fs::File::create(&temp).await?;
        file.write_all(&bytes).await?;
        file.sync_all().await?;
        drop(file);
        #[cfg(windows)]
        {
            let dest = path.to_owned();
            tokio::task::spawn_blocking(move || replace_windows(&temp, &dest))
                .await
                .map_err(std::io::Error::other)??;
        }
        #[cfg(not(windows))]
        {
            tokio::fs::rename(temp, path).await?;
            if let Some(parent) = path.parent() {
                std::fs::File::open(parent)?.sync_all()?;
            }
        }
        Ok(())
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

#[cfg(windows)]
fn replace_windows(temp: &Path, dest: &Path) -> std::io::Result<()> {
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
    for event in batch {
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

/// File-backed compensation state. The record is written with the same
/// temp-file, fsync and per-key stale-lock protocol as checkpoints, so a
/// compensation failure survives a worker restart without losing the original
/// failure or manual-intervention state.
#[derive(Clone)]
pub struct FileCompensationStateStore {
    store: FileStore,
}

impl FileCompensationStateStore {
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
impl CompensationStateStore for FileCompensationStateStore {
    async fn get(&self, run_id: &str) -> Result<Option<CompensationRunRecord>, String> {
        self.store
            .read(&self.store.path("compensation", run_id))
            .await
            .map_err(|error| error.to_string())
    }

    async fn save(&self, record: CompensationRunRecord) -> Result<(), String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("compensation", &record.run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("compensation", &record.run_id);
        if let Some(existing) = self
            .store
            .read::<CompensationRunRecord>(&path)
            .await
            .map_err(|error| error.to_string())?
        {
            if matches!(
                existing.status,
                CompensationRunStatus::Completed | CompensationRunStatus::ManualIntervention
            ) && existing.status != record.status
            {
                return Err("terminal compensation state cannot regress".into());
            }
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone)]
pub struct FileExternalEventInbox {
    store: FileStore,
    claim_ttl_ms: u64,
    bind_checkpoint: bool,
    consumer: Option<EventConsumer>,
}

const INPUT_PREFIX: &str = "parrot.workflow.receipt.v1:";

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

#[derive(Serialize, serde::Deserialize)]
struct StoredEventClaim {
    #[serde(flatten)]
    claim: ExternalEventClaim,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    consumer: Option<EventConsumer>,
}

impl StoredEventClaim {
    fn matches_step(&self, cp: &RunCheckpoint) -> bool {
        self.consumer.as_ref().is_some_and(|owner| {
            cp.run_id == owner.run
                && cp.flow_version == owner.version
                && cp.active_nodes.iter().any(|n| {
                    n.node.kind == parrot_workflow_core::WAIT_EVENT
                        && n.node.id == owner.node
                        && n.context.tenant_id == self.claim.event.tenant_id
                        && &EventConsumer::from(&n.context) == owner
                })
        })
    }

    fn committed(&self, cp: &RunCheckpoint) -> bool {
        use parrot_orchestration_core::EventKind;
        let Some(owner) = &self.consumer else {
            return false;
        };
        if cp.run_id != owner.run
            || cp.flow_version != owner.version
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != self.claim.event.tenant_id)
        {
            return false;
        }
        cp.events.windows(2).any(|pair| {
            let (input, completed) = (&pair[0], &pair[1]);
            input.kind == EventKind::ExternalEventAccepted
                && input.event_id == self.claim.claim_id
                && input.payload.is_none()
                && input.run_id == owner.run
                && input.node_id.as_ref() == Some(&owner.node)
                && input.step_id.as_ref() == Some(&owner.step)
                && completed.kind == EventKind::NodeCompleted
                && completed.run_id == owner.run
                && completed.node_id == input.node_id
                && completed.step_id == input.step_id
                && completed.payload.as_ref() == Some(&self.claim.event.payload)
        })
    }
}

#[derive(Serialize, serde::Deserialize, PartialEq)]
struct ConsumedEvent {
    event: [u8; 32],
    receipt: [u8; 32],
}

fn event_digest(value: &impl Serialize) -> Result<[u8; 32], String> {
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    Ok(Sha256::digest(bytes).into())
}

impl ConsumedEvent {
    fn new(claim: &ExternalEventClaim) -> Result<Self, String> {
        Ok(Self {
            event: event_digest(&claim.event)?,
            receipt: event_digest(claim)?,
        })
    }
}

impl FileExternalEventInbox {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            claim_ttl_ms: EVENT_CLAIM_TTL_MS,
            bind_checkpoint: false,
            consumer: None,
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            claim_ttl_ms: EVENT_CLAIM_TTL_MS,
            bind_checkpoint: false,
            consumer: None,
        }
    }

    pub fn with_claim_ttl_ms(mut self, claim_ttl_ms: u64) -> Self {
        self.claim_ttl_ms = claim_ttl_ms.max(1);
        self
    }

    /// Bind workflow claims to a FileCheckpointStore in the same directory
    /// and namespace. Direct claim/take callers keep their manual protocol.
    pub fn with_checkpoint_binding(mut self) -> Self {
        self.bind_checkpoint = true;
        self
    }

    async fn is_committed(&self, record: &StoredEventClaim) -> Result<bool, String> {
        let Some(owner) = &record.consumer else {
            if record.claim.claim_id.starts_with(INPUT_PREFIX) {
                return Err("missing checkpoint input owner".into());
            }
            return Ok(false);
        };
        let cp = self
            .store
            .read::<RunCheckpoint>(&self.store.path("checkpoints", &owner.run))
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing checkpoint for workflow claim")?;
        let committed = record.committed(&cp);
        if cp.run_id != owner.run
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != record.claim.event.tenant_id)
            || (!committed
                && cp
                    .events
                    .iter()
                    .any(|e| e.event_id == record.claim.claim_id))
        {
            return Err("workflow input proof is inconsistent".into());
        }
        Ok(committed)
    }

    fn claim_path(&self, claim_id: &str) -> PathBuf {
        self.store.path("workflow-event-claims", claim_id)
    }

    fn consumed_path(&self, event: &ExternalEvent) -> Result<PathBuf, String> {
        let id = event_digest(&(&event.tenant_id, &event.event_id))?;
        Ok(self
            .store
            .root
            .join("workflow-consumed")
            .join(format!("{}.json", encode_bytes(&id))))
    }

    async fn consumed(&self, event: &ExternalEvent) -> Result<Option<ConsumedEvent>, String> {
        let receipt = self
            .store
            .read::<ConsumedEvent>(&self.consumed_path(event)?)
            .await
            .map_err(|e| e.to_string())?;
        if let Some(current) = &receipt {
            if current.event != event_digest(event)? {
                return Err("consumed event id already has a different payload".into());
            }
        }
        Ok(receipt)
    }

    async fn mark_consumed(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let marker = ConsumedEvent::new(claim)?;
        if let Some(existing) = self.consumed(&claim.event).await? {
            if existing != marker {
                return Err("event consumed under another claim".into());
            }
            return Ok(());
        }
        self.store
            .write(&self.consumed_path(&claim.event)?, &marker)
            .await
            .map_err(|e| e.to_string())
    }

    async fn recover_expired_claims(
        &self,
        tenant_id: &str,
        events: &mut Vec<ExternalEvent>,
    ) -> Result<BTreeMap<String, ExternalEvent>, String> {
        let dir = self.store.root.join("workflow-event-claims");
        let entries = match tokio::fs::read_dir(&dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(BTreeMap::new())
            }
            Err(error) => return Err(error.to_string()),
        };
        let now = now_unix_ms();
        let mut active_claimed_events = BTreeMap::new();
        let mut expired = Vec::new();
        let mut entries = entries;
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|error| error.to_string())?
        {
            let path = entry.path();
            // A process can exit after syncing a temporary file but before rename.
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let Some(record) = self
                .store
                .read::<StoredEventClaim>(&path)
                .await
                .map_err(|error| error.to_string())?
            else {
                continue;
            };
            if record.claim.event.tenant_id != tenant_id {
                continue;
            }
            if path != self.claim_path(&record.claim.claim_id) {
                return Err("event claim path mismatch".into());
            }
            if self.is_committed(&record).await? {
                self.mark_consumed(&record.claim).await?;
            }
            let claim = record.claim;
            if let Some(marker) = self.consumed(&claim.event).await? {
                if marker != ConsumedEvent::new(&claim)? {
                    return Err("consumed event has a conflicting claim".into());
                }
                events.retain(|e| e.event_id != claim.event.event_id);
                expired.push(path);
                continue;
            }
            if claim.expires_unix_ms > now {
                active_claimed_events.insert(claim.event.event_id.clone(), claim.event);
                continue;
            }
            if !events
                .iter()
                .any(|event| event.event_id == claim.event.event_id)
            {
                events.push(claim.event);
            }
            expired.push(path);
        }
        // Both copies can exist after a crash during claim or nack. Active
        // reservations own the event. Persist recovered events before unlinking.
        let count = events.len();
        events.retain(|event| !active_claimed_events.contains_key(&event.event_id));
        if count != events.len() || !expired.is_empty() {
            self.store
                .write(&self.store.path("workflow-events", tenant_id), events)
                .await
                .map_err(|error| error.to_string())?;
            for path in expired {
                self.store
                    .remove(&path)
                    .await
                    .map_err(|error| error.to_string())?;
            }
        }
        Ok(active_claimed_events)
    }
}

#[async_trait]
impl ExternalEventInbox for FileExternalEventInbox {
    async fn claim_for_step(
        &self,
        ctx: &parrot_orchestration_core::NodeContext,
        kind: &str,
        key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        let mut inbox = self.clone();
        if self.bind_checkpoint {
            inbox.consumer = Some(EventConsumer::from(ctx));
        }
        inbox.claim(&ctx.tenant_id, kind, key).await
    }

    fn receipt_id(&self, claim: &ExternalEventClaim) -> Option<String> {
        claim
            .claim_id
            .starts_with(INPUT_PREFIX)
            .then(|| claim.claim_id.clone())
    }

    async fn publish(&self, event: ExternalEvent) -> Result<(), String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let key = event.tenant_id.clone();
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", &key)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("workflow-events", &key);
        let mut events = self
            .store
            .read::<Vec<ExternalEvent>>(&path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        let active = self.recover_expired_claims(&key, &mut events).await?;
        if self.consumed(&event).await?.is_some() {
            return Ok(());
        }
        if let Some(existing) = active.get(&event.event_id).or_else(|| {
            events
                .iter()
                .find(|existing| existing.event_id == event.event_id)
        }) {
            if existing != &event {
                return Err("external event id already has a different payload".into());
            }
            return Ok(());
        }
        events.push(event);
        self.store
            .write(&path, &events)
            .await
            .map_err(|error| error.to_string())
    }

    async fn take(
        &self,
        tenant_id: &str,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEvent>, String> {
        let Some(claim) = self.claim(tenant_id, event_type, correlation_key).await? else {
            return Ok(None);
        };
        self.ack(&claim).await?;
        Ok(Some(claim.event))
    }

    async fn claim(
        &self,
        tenant_id: &str,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", tenant_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("workflow-events", tenant_id);
        let mut events = self
            .store
            .read::<Vec<ExternalEvent>>(&path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        self.recover_expired_claims(tenant_id, &mut events).await?;
        let position = events.iter().position(|event| {
            event.tenant_id == tenant_id
                && event.event_type == event_type
                && event.correlation_key == correlation_key
        });
        let Some(position) = position else {
            self.store
                .write(&path, &events)
                .await
                .map_err(|error| error.to_string())?;
            return Ok(None);
        };
        let event = events.remove(position);
        if self.consumed(&event).await?.is_some() {
            return Err("consumed event is still queued".into());
        }
        let prefix = if self.consumer.is_some() {
            INPUT_PREFIX
        } else {
            ""
        };
        let claim = ExternalEventClaim {
            claim_id: format!("{prefix}{}", uuid::Uuid::new_v4()),
            event,
            expires_unix_ms: now_unix_ms().saturating_add(self.claim_ttl_ms),
        };
        let record = StoredEventClaim {
            claim: claim.clone(),
            consumer: self.consumer.clone(),
        };
        if let Some(owner) = &record.consumer {
            let cp = self
                .store
                .read::<RunCheckpoint>(&self.store.path("checkpoints", &owner.run))
                .await
                .map_err(|e| e.to_string())?
                .ok_or("missing workflow checkpoint")?;
            if !record.matches_step(&cp) {
                return Err("workflow checkpoint step mismatch".into());
            }
        }
        // Persist the reservation before removing the event from the
        // available list. A crash between these writes leaves either the
        // original event or a durable claim that recovery can inspect.
        self.store
            .write(&self.claim_path(&claim.claim_id), &record)
            .await
            .map_err(|error| error.to_string())?;
        self.store
            .write(&path, &events)
            .await
            .map_err(|error| error.to_string())?;
        Ok(Some(claim))
    }

    async fn ack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", &claim.event.tenant_id)
            .await
            .map_err(|error| error.to_string())?;
        if let Some(marker) = self.consumed(&claim.event).await? {
            return if marker == ConsumedEvent::new(claim)? {
                Ok(())
            } else {
                Err("event consumed under another claim".into())
            };
        }
        let path = self.claim_path(&claim.claim_id);
        let Some(record) = self
            .store
            .read::<StoredEventClaim>(&path)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Err("unknown event claim".into());
        };
        let committed = self.is_committed(&record).await?;
        let existing = record.claim;
        if existing != *claim
            || (!committed
                && (record.consumer.is_some() || existing.expires_unix_ms <= now_unix_ms()))
        {
            return Err("external event claim expired or mismatched".into());
        }
        self.mark_consumed(claim).await?;
        let queue = self.store.path("workflow-events", &claim.event.tenant_id);
        if let Some(mut events) = self
            .store
            .read::<Vec<ExternalEvent>>(&queue)
            .await
            .map_err(|error| error.to_string())?
        {
            let count = events.len();
            events.retain(|event| event.event_id != existing.event.event_id);
            if count != events.len() {
                self.store
                    .write(&queue, &events)
                    .await
                    .map_err(|error| error.to_string())?;
            }
        }
        self.store
            .remove(&path)
            .await
            .map_err(|error| error.to_string())
    }

    async fn nack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", &claim.event.tenant_id)
            .await
            .map_err(|error| error.to_string())?;
        if self.consumed(&claim.event).await?.is_some() {
            return Err("cannot release a consumed event".into());
        }
        let claim_path = self.claim_path(&claim.claim_id);
        let Some(record) = self
            .store
            .read::<StoredEventClaim>(&claim_path)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Err("unknown event claim".into());
        };
        if self.is_committed(&record).await? {
            return Err("cannot release committed input".into());
        }
        let existing = record.claim;
        if existing != *claim || existing.expires_unix_ms <= now_unix_ms() {
            return Err("external event claim expired or mismatched".into());
        }
        let event_path = self.store.path("workflow-events", &claim.event.tenant_id);
        let mut events = self
            .store
            .read::<Vec<ExternalEvent>>(&event_path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        if !events
            .iter()
            .any(|event| event.event_id == claim.event.event_id)
        {
            events.push(existing.event);
        }
        self.store
            .write(&event_path, &events)
            .await
            .map_err(|error| error.to_string())?;
        self.store
            .remove(&claim_path)
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone)]
pub struct FileHumanTaskStore {
    store: FileStore,
}

impl FileHumanTaskStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }
}

#[async_trait]
impl HumanTaskStore for FileHumanTaskStore {
    async fn create(&self, task: HumanTaskRecord) -> Result<HumanTaskRecord, String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("human-tasks", &task.task_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("human-tasks", &task.task_id);
        if let Some(existing) = self
            .store
            .read::<HumanTaskRecord>(&path)
            .await
            .map_err(|error| error.to_string())?
        {
            if existing != task {
                return Err("human task id already exists with different payload".into());
            }
            return Ok(existing);
        }
        self.store
            .write(&path, &task)
            .await
            .map_err(|error| error.to_string())?;
        Ok(task)
    }

    async fn get(&self, task_id: &str) -> Result<Option<HumanTaskRecord>, String> {
        self.store
            .read(&self.store.path("human-tasks", task_id))
            .await
            .map_err(|error| error.to_string())
    }

    async fn complete(
        &self,
        task_id: &str,
        tenant_id: &str,
        actor: &str,
        expected_version: u64,
        decision: HumanTaskDecision,
    ) -> Result<HumanTaskRecord, String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("human-tasks", task_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("human-tasks", task_id);
        let mut task = self
            .store
            .read::<HumanTaskRecord>(&path)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "human task not found".to_owned())?;
        if task.tenant_id != tenant_id {
            return Err("human task tenant mismatch".into());
        }
        if task.version != expected_version {
            return Err("human task version conflict".into());
        }
        if actor != task.assignee && !task.candidate_groups.iter().any(|group| group == actor) {
            return Err("human task actor is not authorized".into());
        }
        if !matches!(
            task.status,
            HumanTaskStatus::Created | HumanTaskStatus::Assigned | HumanTaskStatus::InProgress
        ) {
            return Err("human task is already terminal".into());
        }
        task.status = match decision {
            HumanTaskDecision::Approve { ref output } => {
                task.result = Some(output.clone());
                HumanTaskStatus::Approved
            }
            HumanTaskDecision::Reject { ref output } => {
                task.result = Some(output.clone());
                HumanTaskStatus::Rejected
            }
            HumanTaskDecision::Cancel => HumanTaskStatus::Cancelled,
        };
        task.version = task.version.saturating_add(1);
        self.store
            .write(&path, &task)
            .await
            .map_err(|error| error.to_string())?;
        Ok(task)
    }
}

#[derive(Clone)]
pub struct FileCompensationStack {
    store: FileStore,
}

impl FileCompensationStack {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }

    async fn update_ledger<T>(
        &self,
        run_id: &str,
        edit: impl FnOnce(&mut CompensationLedger) -> Result<T, String>,
    ) -> Result<T, String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("compensation-stack", run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("compensation-stack", run_id);
        let mut ledger = self
            .store
            .read::<CompensationLedger>(&path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        let result = edit(&mut ledger)?;
        self.store
            .write(&path, &ledger)
            .await
            .map_err(|error| error.to_string())?;
        Ok(result)
    }
}

#[async_trait]
impl CompensationStack for FileCompensationStack {
    async fn verify_terminal(
        &self,
        scope: &CompensationScope,
        record: &CompensationRunRecord,
    ) -> Result<(), String> {
        self.store
            .read::<CompensationLedger>(&self.store.path("compensation-stack", &scope.run_id))
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing compensation ledger")?
            .verify_terminal(scope, record)
    }
    async fn claim(
        &self,
        scope: &CompensationScope,
        allow_start: bool,
    ) -> Result<CompensationProgress, String> {
        self.update_ledger(&scope.run_id, |ledger| ledger.claim(scope, allow_start))
            .await
    }

    async fn record(
        &self,
        expected: &CompensationClaim,
        receipt: CompensationReceipt,
    ) -> Result<(), String> {
        self.update_ledger(&expected.scope.run_id, |ledger| {
            ledger.record(expected, receipt)
        })
        .await
    }

    async fn push(&self, run_id: &str, entry: CompensationEntry) -> Result<(), String> {
        self.update_ledger(run_id, |ledger| {
            ledger.insert(run_id, CompensationRegistration { step: None, entry })
        })
        .await
    }
    async fn register(&self, key: ActivityKey, entry: CompensationEntry) -> Result<(), String> {
        let run = key.run_id.clone();
        self.update_ledger(&run, |ledger| {
            ledger.insert(
                &run,
                CompensationRegistration {
                    step: Some(key),
                    entry,
                },
            )
        })
        .await
    }
    async fn registered(
        &self,
        key: &ActivityKey,
        entry: &CompensationEntry,
    ) -> Result<bool, String> {
        let path = self.store.path("compensation-stack", &key.run_id);
        let entries = self
            .store
            .read::<CompensationLedger>(&path)
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let mut matches = entries
            .entries()
            .iter()
            .filter(|r| r.step.as_ref() == Some(key));
        Ok(matches.next().is_some_and(|r| &r.entry == entry) && matches.next().is_none())
    }

    async fn pop(&self, run_id: &str) -> Result<Option<CompensationEntry>, String> {
        self.update_ledger(run_id, CompensationLedger::pop).await
    }

    async fn clear(&self, run_id: &str) -> Result<(), String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("compensation-stack", run_id)
            .await
            .map_err(|e| e.to_string())?;
        let path = self.store.path("compensation-stack", run_id);
        if matches!(
            self.store
                .read::<CompensationLedger>(&path)
                .await
                .map_err(|e| e.to_string())?,
            Some(CompensationLedger::Running { .. })
        ) {
            return Err("compensation stack sealed".into());
        }
        self.store
            .remove(&path)
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone)]
pub struct FileSubflowStore {
    store: FileStore,
}

impl FileSubflowStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
        }
    }
}

#[async_trait]
impl SubflowStore for FileSubflowStore {
    async fn claim_start(&self, record: SubflowRecord) -> Result<(SubflowRecord, bool), String> {
        if record.status != SubflowStatus::Running
            || record.result.is_some()
            || record.error.is_some()
            || record.usage.is_some()
            || record.child_steps.is_some()
        {
            return Err("invalid initial subflow state".into());
        }
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("subflows", &record.child_run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("subflows", &record.child_run_id);
        if let Some(existing) = self
            .store
            .read::<SubflowRecord>(&path)
            .await
            .map_err(|error| error.to_string())?
        {
            if existing.parent_budget_version != record.parent_budget_version
                || existing.parent_run_id != record.parent_run_id
                || existing.parent_node_id != record.parent_node_id
            {
                return Err("subflow parent identity conflict".into());
            }
            return Ok((existing, false));
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(|error| error.to_string())?;
        Ok((record, true))
    }

    async fn update(&self, record: SubflowRecord) -> Result<(), String> {
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("subflows", &record.child_run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("subflows", &record.child_run_id);
        let existing = self
            .store
            .read::<SubflowRecord>(&path)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "subflow child run not admitted".to_owned())?;
        if existing.parent_budget_version != record.parent_budget_version
            || existing.parent_run_id != record.parent_run_id
            || existing.parent_node_id != record.parent_node_id
        {
            return Err("subflow parent identity conflict".into());
        }
        if matches!(
            existing.status,
            SubflowStatus::Completed | SubflowStatus::Failed | SubflowStatus::Cancelled
        ) {
            if existing == record {
                return Ok(());
            }
            return Err("terminal subflow state cannot change".into());
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(|error| error.to_string())
    }

    async fn get(&self, child_run_id: &str) -> Result<Option<SubflowRecord>, String> {
        self.store
            .read(&self.store.path("subflows", child_run_id))
            .await
            .map_err(|error| error.to_string())
    }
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
        let previous = current.map_or(&[][..], |old| old.events.as_slice());
        let is_input = |event: &parrot_orchestration_core::OrchestrationEvent| {
            event.kind == parrot_orchestration_core::EventKind::ExternalEventAccepted
                && event.event_id.starts_with(INPUT_PREFIX)
        };
        if previous.iter().any(is_input) && !cp.events.starts_with(previous) {
            return Err(DurableError::Conflict);
        }
        let inputs = cp
            .events
            .iter()
            .skip(if cp.events.starts_with(previous) {
                previous.len()
            } else {
                0
            })
            .filter(|e| is_input(e))
            .collect::<Vec<_>>();
        if inputs.is_empty() {
            self.store.write(path, cp).await?;
            return Ok(());
        }
        let old = current.ok_or(DurableError::Conflict)?;
        let admission = cp.admission.as_ref().ok_or(DurableError::Conflict)?;
        let tenant = &admission.context.tenant_id;
        if old.flow_id != cp.flow_id
            || !cp.events.starts_with(previous)
            || old.checkpoint_version.checked_add(1) != Some(cp.checkpoint_version)
        {
            return Err(DurableError::Conflict);
        }
        let _inbox = self
            .store
            .acquire_file_lock("workflow-events", tenant)
            .await?;
        let mut steps = std::collections::BTreeSet::new();
        for event in inputs {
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
        for event in &batch {
            if event.run_id != run_id {
                return Err(DurableError::Store(
                    "event run id does not match batch".into(),
                ));
            }
            if let Some(existing) = events
                .iter()
                .find(|existing| existing.event_id == event.event_id)
            {
                if existing != event {
                    return Err(DurableError::Conflict);
                }
            }
        }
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
        self.store
            .write(&self.store.path("idempotency", &key), &result)
            .await
            .map_err(DurableError::from)?;
        self.store
            .remove(&self.store.path("claims", &key))
            .await
            .map_err(DurableError::from)
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        let _guard = self.store.lock.lock().await;
        self.store.ensure_root().await.map_err(DurableError::from)?;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", key)
            .await
            .map_err(DurableError::from)?;
        if self
            .store
            .read::<RunResult>(&self.store.path("idempotency", key))
            .await
            .map_err(DurableError::from)?
            .is_some()
        {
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
        let token = format!("{}-{now}-{}", std::process::id(), unique_nonce());
        let claim = IdempotencyClaim {
            owner_pid: std::process::id(),
            token: token.clone(),
            created_unix_ms: now,
            expires_unix_ms: now.saturating_add(self.lease_ttl_ms),
        };
        self.store
            .write(&path, &claim)
            .await
            .map_err(DurableError::from)?;
        Ok(Some(IdempotencyLease {
            key: key.to_owned(),
            token,
            expires_unix_ms: claim.expires_unix_ms,
        }))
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
        if let Some(existing) = self
            .store
            .read::<RunResult>(&result_path)
            .await
            .map_err(DurableError::from)?
        {
            if existing != result {
                return Err(DurableError::Conflict);
            }
        } else {
            self.store
                .write(&result_path, &result)
                .await
                .map_err(DurableError::from)?;
        }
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
        claim.expires_unix_ms = now.saturating_add(ttl_ms.max(1));
        self.store
            .write(&path, &claim)
            .await
            .map_err(DurableError::from)?;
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
        Ok(self.claim_lease(key).await?.is_some())
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        let _file_guard = self
            .store
            .acquire_file_lock("idempotency", key)
            .await
            .map_err(DurableError::from)?;
        self.store
            .remove(&self.store.path("claims", key))
            .await
            .map_err(DurableError::from)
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
        now_unix_ms: u64,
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
        let previous_fencing_token = if let Some(existing) = self
            .store
            .read::<Lease>(&path)
            .await
            .map_err(DurableError::from)?
        {
            if existing.expires_unix_ms > now_unix_ms && existing.owner != owner {
                return Err(DurableError::Conflict);
            }
            existing.fencing_token
        } else {
            0
        };
        let lease = Lease {
            key,
            owner,
            expires_unix_ms: now_unix_ms.saturating_add(ttl_ms),
            fencing_token: previous_fencing_token.saturating_add(1),
        };
        self.store
            .write(&path, &lease)
            .await
            .map_err(DurableError::from)?;
        Ok(lease)
    }

    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        now_unix_ms: u64,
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
        if lease.owner != owner
            || lease.fencing_token != fencing_token
            || lease.expires_unix_ms <= now_unix_ms
        {
            return Err(DurableError::Fenced);
        }
        lease.expires_unix_ms = now_unix_ms.saturating_add(ttl_ms);
        self.store
            .write(&path, &lease)
            .await
            .map_err(DurableError::from)?;
        Ok(lease)
    }

    async fn release(&self, key: &str, owner: &str) -> Result<(), DurableError> {
        let _guard = self.store.lock.lock().await;
        let _file_guard = self
            .store
            .acquire_file_lock("leases", key)
            .await
            .map_err(DurableError::from)?;
        let path = self.store.path("leases", key);
        if let Some(existing) = self
            .store
            .read::<Lease>(&path)
            .await
            .map_err(DurableError::from)?
        {
            if existing.owner == owner {
                self.store.remove(&path).await.map_err(DurableError::from)?;
            }
        }
        Ok(())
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
        timers.push(timer);
        self.store.write(&path, &timers).await.map_err(Into::into)
    }

    async fn claim_due(
        &self,
        now_unix_ms: u64,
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
        for timer in timers
            .into_iter()
            .filter(|timer| timer.due_unix_ms <= now_unix_ms)
        {
            let claim_path = self.store.path("timer-claims", &timer.timer_id);
            if let Some(existing) = self
                .store
                .read::<TimerClaim>(&claim_path)
                .await
                .map_err(DurableError::from)?
            {
                if existing.expires_unix_ms > now_unix_ms {
                    continue;
                }
                self.store
                    .remove(&claim_path)
                    .await
                    .map_err(DurableError::from)?;
            }
            let claim = TimerClaim {
                timer,
                claim_id: format!("{}-{now_unix_ms}-{}", std::process::id(), unique_nonce()),
                owner: owner.clone(),
                expires_unix_ms: now_unix_ms.saturating_add(ttl_ms),
                fencing_token: unique_nonce() as u64,
            };
            self.store
                .write(&claim_path, &claim)
                .await
                .map_err(DurableError::from)?;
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
        let remaining = timers
            .into_iter()
            .filter(|timer| timer.timer_id != claim.timer.timer_id)
            .collect::<Vec<_>>();
        self.store
            .write(&path, &remaining)
            .await
            .map_err(DurableError::from)?;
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
        if let Some(timer) = timers
            .iter_mut()
            .find(|timer| timer.timer_id == claim.timer.timer_id)
        {
            timer.due_unix_ms = retry_at_unix_ms;
        }
        self.store
            .write(&path, &timers)
            .await
            .map_err(DurableError::from)?;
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
    use parrot_workflow_core::{CompensationRunStatus, SubflowCompletionCommand, SubflowStatus};
    use tempfile::tempdir;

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
        let checkpoint = RunCheckpoint {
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
        };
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
        leases
            .acquire("worker".into(), "owner-a".into(), 100, 10)
            .await
            .unwrap();
        assert!(matches!(
            FileLeaseStore::new(dir.path())
                .acquire("worker".into(), "owner-b".into(), 105, 10)
                .await,
            Err(DurableError::Conflict)
        ));
        let renewed = FileLeaseStore::new(dir.path())
            .acquire("worker".into(), "owner-b".into(), 110, 10)
            .await
            .unwrap();
        assert_eq!(renewed.owner, "owner-b");
        let extended = FileLeaseStore::new(dir.path())
            .renew("worker", "owner-b", renewed.fencing_token, 111, 20)
            .await
            .unwrap();
        assert_eq!(extended.fencing_token, renewed.fencing_token);
        assert_eq!(extended.expires_unix_ms, 131);
        assert!(matches!(
            FileLeaseStore::new(dir.path())
                .renew("worker", "owner-a", renewed.fencing_token, 112, 20)
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            FileLeaseStore::new(dir.path())
                .renew("worker", "owner-b", renewed.fencing_token, 131, 20)
                .await,
            Err(DurableError::Fenced)
        ));

        let timers = FileTimerStore::new(dir.path());
        let timer_now = now_unix_ms();
        timers
            .schedule(TimerRecord {
                timer_id: "timer-1".into(),
                run_id: "unknown-run".into(),
                due_unix_ms: timer_now,
            })
            .await
            .unwrap();
        assert!(FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_sub(1), "owner-a".into(), 1_000)
            .await
            .unwrap()
            .is_empty());
        let claims = FileTimerStore::new(dir.path())
            .claim_due(timer_now, "owner-a".into(), 1_000)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert!(FileTimerStore::new(dir.path())
            .claim_due(200, "owner-b".into(), 100)
            .await
            .unwrap()
            .is_empty());
        FileTimerStore::new(dir.path())
            .nack(&claims[0], timer_now.saturating_add(100))
            .await
            .unwrap();
        let retry = FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_add(99), "owner-b".into(), 1_000)
            .await
            .unwrap();
        assert!(retry.is_empty());
        let retry = FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_add(100), "owner-b".into(), 1_000)
            .await
            .unwrap();
        assert_eq!(retry.len(), 1);
        FileTimerStore::new(dir.path())
            .ack(&retry[0])
            .await
            .unwrap();
        assert!(FileTimerStore::new(dir.path())
            .claim_due(timer_now.saturating_add(100), "owner-b".into(), 1_000)
            .await
            .unwrap()
            .is_empty());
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
        let claim = timers
            .claim_due(0, "owner".into(), 0)
            .await
            .unwrap()
            .pop()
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
            .acquire("worker".into(), "a".into(), 0, 1)
            .await
            .unwrap();
        let second = leases
            .acquire("worker".into(), "b".into(), 2, 1)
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

    #[tokio::test]
    async fn atomic_admission_is_all_or_nothing_for_memory_and_file() {
        use parrot_orchestration_runtime::MemoryAtomicDurableStore;
        async fn check(
            store: impl AtomicDurableStore + CheckpointStore + EventStore + OutboxStore,
        ) {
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
            let request = DurableCommitRequest {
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
                effects: vec![effect.clone()],
                fencing_token: 7,
            };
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
            store.commit(valid).await.unwrap();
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
