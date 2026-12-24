//! Portable file-backed implementations of the orchestration durable stores.
//!
//! The runtime only depends on the store traits. This crate provides a small
//! JSON-on-disk adapter suitable for local development, deterministic tests and
//! single-process deployments. Writes use a temporary file followed by rename,
//! so a completed record is never observed partially written.

use async_trait::async_trait;
use parrot_orchestration_runtime::{
    CheckpointStore, DurableError, EventStore, IdempotencyStore, Lease, LeaseStore, RunCheckpoint,
    RunResult, TimerRecord, TimerStore,
};
use serde::{de::DeserializeOwned, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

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
    lock: Arc<Mutex<()>>,
}

struct FileLockGuard {
    path: PathBuf,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl FileStore {
    fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Arc::new(root.into()),
            lock: Arc::new(Mutex::new(())),
        }
    }

    async fn ensure_root(&self) -> Result<(), FileStoreError> {
        tokio::fs::create_dir_all(self.root.as_path()).await?;
        Ok(())
    }

    async fn acquire_file_lock(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<FileLockGuard, FileStoreError> {
        let lock_dir = self.root.join(".locks");
        tokio::fs::create_dir_all(&lock_dir).await?;
        let path = lock_dir.join(format!(
            "{}.lock",
            encode_key(&format!("{namespace}:{key}"))
        ));
        for _ in 0..200 {
            match tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .await
            {
                Ok(file) => {
                    drop(file);
                    return Ok(FileLockGuard { path });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
                Err(error) => return Err(error.into()),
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
        match tokio::fs::read(path).await {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn write<T: Serialize>(&self, path: &Path, value: &T) -> Result<(), FileStoreError> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let bytes = serde_json::to_vec_pretty(value)?;
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let temp = path.with_extension(format!("json.tmp-{}-{nonce}", std::process::id()));
        tokio::fs::write(&temp, bytes).await?;
        tokio::fs::rename(temp, path).await?;
        Ok(())
    }

    async fn remove(&self, path: &Path) -> Result<(), FileStoreError> {
        match tokio::fs::remove_file(path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

fn encode_key(key: &str) -> String {
    let mut encoded = String::with_capacity(key.len() * 2);
    for byte in key.as_bytes() {
        use std::fmt::Write;
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

#[derive(Clone)]
pub struct FileCheckpointStore {
    store: FileStore,
}

impl FileCheckpointStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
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
        self.store
            .write(
                &self.store.path("checkpoints", &checkpoint.run_id),
                &checkpoint,
            )
            .await
            .map_err(Into::into)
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
        if current
            .as_ref()
            .map(|value| value.state.version)
            .unwrap_or(0)
            != expected_version
        {
            return Err(DurableError::Conflict);
        }
        self.store
            .write(&path, &checkpoint)
            .await
            .map_err(Into::into)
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
        if !events
            .iter()
            .any(|existing| existing.event_id == event.event_id)
        {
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
}

#[derive(Clone)]
pub struct FileIdempotencyStore {
    store: FileStore,
}

impl FileIdempotencyStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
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

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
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
            return Ok(false);
        }
        let path = self.store.path("claims", key);
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(FileStoreError::Io)
                .map_err(DurableError::from)?;
        }
        if tokio::fs::try_exists(&path)
            .await
            .map_err(FileStoreError::Io)
            .map_err(DurableError::from)?
        {
            return Ok(false);
        }
        match tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
        {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(FileStoreError::Io(error).into()),
        }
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
        if let Some(existing) = self
            .store
            .read::<Lease>(&path)
            .await
            .map_err(DurableError::from)?
        {
            if existing.expires_unix_ms > now_unix_ms && existing.owner != owner {
                return Err(DurableError::Conflict);
            }
        }
        let lease = Lease {
            key,
            owner,
            expires_unix_ms: now_unix_ms.saturating_add(ttl_ms),
        };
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
pub struct FileTimerStore {
    store: FileStore,
}

impl FileTimerStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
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

    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError> {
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
        let (due, remaining): (Vec<_>, Vec<_>) = timers
            .into_iter()
            .partition(|timer| timer.due_unix_ms <= now_unix_ms);
        self.store
            .write(&path, &remaining)
            .await
            .map_err(DurableError::from)?;
        Ok(due)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{OrchestrationEvent, OrchestrationValue, RunState};
    use parrot_orchestration_runtime::{CheckpointStatus, RunCheckpoint};
    use tempfile::tempdir;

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
    async fn file_checkpoint_cas_is_serialized_across_store_instances() {
        let dir = tempdir().unwrap();
        let first = FileCheckpointStore::new(dir.path());
        let second = FileCheckpointStore::new(dir.path());
        first
            .save(RunCheckpoint {
                run_id: "cas".into(),
                flow_id: "flow".into(),
                flow_version: 1,
                state: RunState::new(OrchestrationValue::text("before")),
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
            run_id: "cas".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: RunState {
                value: OrchestrationValue::text("after"),
                version: 1,
                updated_by: None,
            },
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
    }

    #[tokio::test]
    async fn file_stores_preserve_unknown_recovery_lease_expiry_and_timer_delivery() {
        let dir = tempdir().unwrap();
        let checkpoint = FileCheckpointStore::new(dir.path());
        let unknown = RunCheckpoint {
            run_id: "unknown-run".into(),
            flow_id: "flow".into(),
            flow_version: 7,
            state: RunState::new(OrchestrationValue::text("before")),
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

        let timers = FileTimerStore::new(dir.path());
        timers
            .schedule(TimerRecord {
                timer_id: "timer-1".into(),
                run_id: "unknown-run".into(),
                due_unix_ms: 200,
            })
            .await
            .unwrap();
        assert!(FileTimerStore::new(dir.path())
            .due(199)
            .await
            .unwrap()
            .is_empty());
        let due = FileTimerStore::new(dir.path()).due(200).await.unwrap();
        assert_eq!(
            due,
            vec![TimerRecord {
                timer_id: "timer-1".into(),
                run_id: "unknown-run".into(),
                due_unix_ms: 200,
            }]
        );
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
}
