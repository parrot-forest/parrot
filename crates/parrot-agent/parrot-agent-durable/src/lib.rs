//! Durable boundary contracts with a deterministic in-memory implementation.

use async_trait::async_trait;
use parrot_agent_core::{AgentEvent, AgentValue, RunState};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thiserror::Error;
mod journal;
pub use journal::{Journal, JournalStatus, RunJournal};

/// Composition boundary for an external checkpoint/event/idempotency service.
/// Each backend can use its own transaction, authentication and retry policy.
#[derive(Clone)]
pub struct ExternalStoreAdapter {
    checkpoints: Arc<dyn CheckpointStore>,
    events: Arc<dyn EventStore>,
    idempotency: Arc<dyn IdempotencyStore>,
}
impl ExternalStoreAdapter {
    pub fn new(
        checkpoints: Arc<dyn CheckpointStore>,
        events: Arc<dyn EventStore>,
        idempotency: Arc<dyn IdempotencyStore>,
    ) -> Self {
        Self {
            checkpoints,
            events,
            idempotency,
        }
    }
}
#[async_trait]
impl CheckpointStore for ExternalStoreAdapter {
    async fn load(&self, run_id: &str) -> Result<Checkpoint, StoreError> {
        self.checkpoints.load(run_id).await
    }
    async fn save(&self, checkpoint: Checkpoint, expected: Option<u64>) -> Result<(), StoreError> {
        self.checkpoints.save(checkpoint, expected).await
    }
}
#[async_trait]
impl EventStore for ExternalStoreAdapter {
    async fn append(&self, run_id: &str, event: AgentEvent) -> Result<(), StoreError> {
        self.events.append(run_id, event).await
    }
    async fn read(&self, run_id: &str) -> Result<Vec<AgentEvent>, StoreError> {
        self.events.read(run_id).await
    }
}
#[async_trait]
impl IdempotencyStore for ExternalStoreAdapter {
    async fn claim(&self, key: &str, fingerprint: &str) -> Result<IdempotencyClaim, StoreError> {
        self.idempotency.claim(key, fingerprint).await
    }
    async fn complete(&self, key: &str, result: AgentValue) -> Result<(), StoreError> {
        self.idempotency.complete(key, result).await
    }
    async fn result(&self, key: &str) -> Result<Option<AgentValue>, StoreError> {
        self.idempotency.result(key).await
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub run_id: String,
    pub graph_version: u32,
    pub version: u64,
    pub state: RunState,
    pub last_event_id: Option<String>,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum StoreError {
    #[error("checkpoint not found for run {0}")]
    NotFound(String),
    #[error("checkpoint version conflict: expected {expected}, actual {actual}")]
    VersionConflict { expected: u64, actual: u64 },
    #[error("store failure: {0}")]
    Failure(String),
}

#[async_trait]
pub trait CheckpointStore: Send + Sync {
    async fn load(&self, run_id: &str) -> Result<Checkpoint, StoreError>;
    async fn save(
        &self,
        checkpoint: Checkpoint,
        expected_version: Option<u64>,
    ) -> Result<(), StoreError>;
}
#[async_trait]
pub trait EventStore: Send + Sync {
    async fn append(&self, run_id: &str, event: AgentEvent) -> Result<(), StoreError>;
    async fn read(&self, run_id: &str) -> Result<Vec<AgentEvent>, StoreError>;
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdempotencyClaim {
    New,
    Existing,
}
#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    async fn claim(&self, key: &str, fingerprint: &str) -> Result<IdempotencyClaim, StoreError>;
    async fn complete(&self, key: &str, result: AgentValue) -> Result<(), StoreError>;
    async fn result(&self, key: &str) -> Result<Option<AgentValue>, StoreError>;
}

#[derive(Clone, Default)]
pub struct MemoryStore {
    checkpoints: Arc<Mutex<BTreeMap<String, Checkpoint>>>,
    events: Arc<Mutex<BTreeMap<String, Vec<AgentEvent>>>>,
    runs: Arc<Mutex<BTreeMap<String, Journal>>>,
}

/// Crash-safe single-host JSON store. Each logical record is replaced through
/// a temporary file and rename, so readers never see a partial record.
#[derive(Clone, Debug)]
pub struct FileStore {
    root: Arc<PathBuf>,
}

impl FileStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let root = root.into();
        std::fs::create_dir_all(&root).map_err(|error| StoreError::Failure(error.to_string()))?;
        Ok(Self {
            root: Arc::new(root),
        })
    }

    /// Open an existing store without creating a new directory.
    pub fn open_existing(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let root = root.into();
        let metadata = std::fs::metadata(&root).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                StoreError::NotFound(root.display().to_string())
            } else {
                StoreError::Failure(error.to_string())
            }
        })?;
        if !metadata.is_dir() {
            return Err(StoreError::Failure(format!(
                "file store root is not a directory: {}",
                root.display()
            )));
        }
        Ok(Self {
            root: Arc::new(root),
        })
    }

    fn lock(&self) -> Result<std::fs::File, StoreError> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.root.join(".writer"))
            .map_err(io_error)?;
        file.lock().map_err(io_error)?;
        Ok(file)
    }

    fn path(&self, prefix: &str, key: &str) -> PathBuf {
        self.root.join(format!("{prefix}-{}.json", safe_key(key)))
    }

    fn read_json<T: for<'de> Deserialize<'de>>(&self, path: &Path) -> Result<T, StoreError> {
        let bytes = std::fs::read(path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                StoreError::NotFound(path.display().to_string())
            } else {
                StoreError::Failure(error.to_string())
            }
        })?;
        serde_json::from_slice(&bytes).map_err(|error| StoreError::Failure(error.to_string()))
    }

    fn write_json<T: Serialize>(&self, path: &Path, value: &T) -> Result<(), StoreError> {
        let bytes = serde_json::to_vec_pretty(value)
            .map_err(|error| StoreError::Failure(error.to_string()))?;
        let temporary = path.with_extension(format!("json.tmp-{}", std::process::id()));
        use std::io::Write;
        let mut f = std::fs::File::create(&temporary).map_err(io_error)?;
        f.write_all(&bytes).map_err(io_error)?;
        f.sync_all().map_err(io_error)?;
        drop(f);
        std::fs::rename(&temporary, path).map_err(io_error)?;
        #[cfg(unix)]
        std::fs::File::open(&*self.root)
            .and_then(|d| d.sync_all())
            .map_err(io_error)?;
        Ok(())
    }
}

fn io_error(e: std::io::Error) -> StoreError {
    StoreError::Failure(e.to_string())
}

fn append_checked(
    events: &mut Vec<AgentEvent>,
    run: &str,
    event: AgentEvent,
) -> Result<(), StoreError> {
    let (owner, id) = event.identity();
    if owner != run || id.trim().is_empty() {
        return Err(StoreError::Failure("event identity mismatch".into()));
    }
    if let Some(existing) = events.iter().find(|e| e.identity().1 == id) {
        return if existing == &event {
            Ok(())
        } else {
            Err(StoreError::Failure("conflicting event".into()))
        };
    }
    if matches!(
        events.last(),
        Some(AgentEvent::RunCompleted { .. } | AgentEvent::RunFailed { .. })
    ) {
        return Err(StoreError::Failure("event after terminal state".into()));
    }
    if let AgentEvent::Checkpoint { version, .. } = &event {
        if events
            .iter()
            .rev()
            .any(|e| matches!(e,AgentEvent::Checkpoint{version:old,..} if old>=version))
        {
            return Err(StoreError::Failure("non-monotonic checkpoint".into()));
        }
    }
    events.push(event);
    Ok(())
}

fn safe_key(value: &str) -> String {
    value
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[async_trait]
impl CheckpointStore for MemoryStore {
    async fn load(&self, run_id: &str) -> Result<Checkpoint, StoreError> {
        self.checkpoints
            .lock()
            .expect("checkpoint mutex poisoned")
            .get(run_id)
            .cloned()
            .ok_or_else(|| StoreError::NotFound(run_id.into()))
    }
    async fn save(
        &self,
        checkpoint: Checkpoint,
        expected_version: Option<u64>,
    ) -> Result<(), StoreError> {
        let mut checkpoints = self.checkpoints.lock().expect("checkpoint mutex poisoned");
        if let Some(expected) = expected_version {
            let actual = checkpoints
                .get(&checkpoint.run_id)
                .map(|value| value.version)
                .unwrap_or(0);
            if actual != expected || checkpoint.version <= actual {
                return Err(StoreError::VersionConflict { expected, actual });
            }
        }
        checkpoints.insert(checkpoint.run_id.clone(), checkpoint);
        Ok(())
    }
}

#[async_trait]
impl EventStore for MemoryStore {
    async fn append(&self, run_id: &str, event: AgentEvent) -> Result<(), StoreError> {
        let mut all = self.events.lock().expect("event mutex poisoned");
        append_checked(all.entry(run_id.into()).or_default(), run_id, event)
    }
    async fn read(&self, run_id: &str) -> Result<Vec<AgentEvent>, StoreError> {
        Ok(self
            .events
            .lock()
            .expect("event mutex poisoned")
            .get(run_id)
            .cloned()
            .unwrap_or_default())
    }
}

#[async_trait]
impl RunJournal for MemoryStore {
    async fn restore(&self, id: &str) -> Result<Journal, StoreError> {
        self.runs
            .lock()
            .expect("run journal mutex poisoned")
            .get(id)
            .cloned()
            .ok_or_else(|| StoreError::NotFound(id.into()))
    }

    async fn commit(&self, run: &mut Journal) -> Result<(), StoreError> {
        let mut runs = self.runs.lock().expect("run journal mutex poisoned");
        let actual = runs
            .get(&run.checkpoint.run_id)
            .map(|value| value.checkpoint.version)
            .unwrap_or(0);
        let expected = run.checkpoint.version;
        if actual != expected {
            return Err(StoreError::VersionConflict { expected, actual });
        }
        let mut next = run.clone();
        next.checkpoint.version = expected
            .checked_add(1)
            .ok_or_else(|| StoreError::Failure("version overflow".into()))?;
        runs.insert(next.checkpoint.run_id.clone(), next.clone());
        *run = next;
        Ok(())
    }
}

#[async_trait]
impl CheckpointStore for FileStore {
    async fn load(&self, run_id: &str) -> Result<Checkpoint, StoreError> {
        self.read_json(&self.path("checkpoint", run_id))
            .map_err(|error| match error {
                StoreError::NotFound(_) => StoreError::NotFound(run_id.into()),
                other => other,
            })
    }

    async fn save(
        &self,
        checkpoint: Checkpoint,
        expected_version: Option<u64>,
    ) -> Result<(), StoreError> {
        let _lock = self.lock()?;
        let path = self.path("checkpoint", &checkpoint.run_id);
        if let Some(expected) = expected_version {
            let actual = if path.exists() {
                self.read_json::<Checkpoint>(&path)?.version
            } else {
                0
            };
            if actual != expected || checkpoint.version <= actual {
                return Err(StoreError::VersionConflict { expected, actual });
            }
        }
        self.write_json(&path, &checkpoint)
    }
}

#[async_trait]
impl EventStore for FileStore {
    async fn append(&self, run_id: &str, event: AgentEvent) -> Result<(), StoreError> {
        let path = self.path("events", run_id);
        let _lock = self.lock()?;
        let mut events = if path.exists() {
            self.read_json::<Vec<AgentEvent>>(&path)?
        } else {
            Vec::new()
        };
        append_checked(&mut events, run_id, event)?;
        self.write_json(&path, &events)
    }

    async fn read(&self, run_id: &str) -> Result<Vec<AgentEvent>, StoreError> {
        let path = self.path("events", run_id);
        if !path.exists() {
            return Ok(Vec::new());
        }
        self.read_json(&path)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FileIdempotencyEntry {
    fingerprint: String,
    result: Option<AgentValue>,
}

#[async_trait]
impl IdempotencyStore for FileStore {
    async fn claim(&self, key: &str, fingerprint: &str) -> Result<IdempotencyClaim, StoreError> {
        let path = self.path("idempotency", "ledger");
        let _lock = self.lock()?;
        let mut ledger = if path.exists() {
            self.read_json::<BTreeMap<String, FileIdempotencyEntry>>(&path)?
        } else {
            BTreeMap::new()
        };
        if let Some(entry) = ledger.get(key) {
            if entry.fingerprint != fingerprint {
                return Err(StoreError::Failure(format!(
                    "idempotency fingerprint conflict for {key}"
                )));
            }
            return Ok(IdempotencyClaim::Existing);
        }
        ledger.insert(
            key.into(),
            FileIdempotencyEntry {
                fingerprint: fingerprint.into(),
                result: None,
            },
        );
        self.write_json(&path, &ledger)?;
        Ok(IdempotencyClaim::New)
    }

    async fn complete(&self, key: &str, result: AgentValue) -> Result<(), StoreError> {
        let path = self.path("idempotency", "ledger");
        let _lock = self.lock()?;
        let mut ledger = self.read_json::<BTreeMap<String, FileIdempotencyEntry>>(&path)?;
        let entry = ledger
            .get_mut(key)
            .ok_or_else(|| StoreError::Failure(format!("idempotency key {key} was not claimed")))?;
        if entry.result.as_ref().is_some_and(|v| v != &result) {
            return Err(StoreError::Failure("result conflict".into()));
        }
        entry.result = Some(result);
        self.write_json(&path, &ledger)
    }

    async fn result(&self, key: &str) -> Result<Option<AgentValue>, StoreError> {
        let path = self.path("idempotency", "ledger");
        if !path.exists() {
            return Ok(None);
        }
        Ok(self
            .read_json::<BTreeMap<String, FileIdempotencyEntry>>(&path)?
            .get(key)
            .and_then(|entry| entry.result.clone()))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecoveryState {
    pub checkpoint: Checkpoint,
    pub events_replayed: usize,
    pub last_event_id: Option<String>,
}

pub async fn recover<S: CheckpointStore + EventStore>(
    store: &S,
    run_id: &str,
) -> Result<RecoveryState, StoreError> {
    let mut checkpoint = store.load(run_id).await?;
    let events = store.read(run_id).await?;
    let mut ids = std::collections::BTreeSet::new();
    for e in &events {
        let (run, id) = e.identity();
        if run != run_id || id.is_empty() || !ids.insert(id) {
            return Err(StoreError::Failure(
                "wrong run or duplicate event identity".into(),
            ));
        }
    }
    let offset = match &checkpoint.last_event_id {
        None => 0,
        Some(cursor) => {
            events
                .iter()
                .position(|e| e.identity().1 == cursor)
                .ok_or_else(|| StoreError::Failure("checkpoint cursor missing from log".into()))?
                + 1
        }
    };
    for event in &events[offset..] {
        let id = event.identity().1.to_owned();
        match event {
            AgentEvent::NodeCompleted { output, .. } => {
                checkpoint.state.value = output.clone();
                checkpoint.state.version = checkpoint
                    .state
                    .version
                    .checked_add(1)
                    .ok_or_else(|| StoreError::Failure("state version overflow".into()))?;
                checkpoint.state.updated_by = Some(id.trim_end_matches(":complete").to_owned());
            }
            AgentEvent::RunCompleted { output, .. } => checkpoint.state.value = output.clone(),
            _ => {}
        }
        checkpoint.last_event_id = Some(id);
    }
    Ok(RecoveryState {
        events_replayed: events.len() - offset,
        last_event_id: checkpoint.last_event_id.clone(),
        checkpoint,
    })
}

type IdempotencyEntry = (String, Option<AgentValue>);
type IdempotencyEntries = BTreeMap<String, IdempotencyEntry>;

#[derive(Clone, Default)]
pub struct MemoryIdempotencyStore {
    entries: Arc<Mutex<IdempotencyEntries>>,
}

#[async_trait]
impl IdempotencyStore for MemoryIdempotencyStore {
    async fn claim(&self, key: &str, fingerprint: &str) -> Result<IdempotencyClaim, StoreError> {
        let mut entries = self.entries.lock().expect("idempotency mutex poisoned");
        if let Some((existing, _)) = entries.get(key) {
            if existing != fingerprint {
                return Err(StoreError::Failure(format!(
                    "idempotency fingerprint conflict for {key}"
                )));
            }
            return Ok(IdempotencyClaim::Existing);
        }
        entries.insert(key.into(), (fingerprint.into(), None));
        Ok(IdempotencyClaim::New)
    }
    async fn complete(&self, key: &str, result: AgentValue) -> Result<(), StoreError> {
        let mut entries = self.entries.lock().expect("idempotency mutex poisoned");
        let value = entries
            .get_mut(key)
            .ok_or_else(|| StoreError::Failure(format!("idempotency key {key} was not claimed")))?;
        if value.1.as_ref().is_some_and(|v| v != &result) {
            return Err(StoreError::Failure("result conflict".into()));
        }
        value.1 = Some(result);
        Ok(())
    }
    async fn result(&self, key: &str) -> Result<Option<AgentValue>, StoreError> {
        Ok(self
            .entries
            .lock()
            .expect("idempotency mutex poisoned")
            .get(key)
            .and_then(|value| value.1.clone()))
    }
}

pub fn idempotency_key(run_id: &str, node_id: &str, step: u64, attempt: u32) -> String {
    format!("{run_id}:{node_id}:{step}:{attempt}")
}

pub fn checkpoint_value(checkpoint: &Checkpoint) -> &AgentValue {
    &checkpoint.state.value
}
