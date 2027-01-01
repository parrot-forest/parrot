//! Durable boundary contracts with a deterministic in-memory implementation.

use async_trait::async_trait;
use parrot_agent_core::{AgentEvent, AgentValue, RunState, UsageBudget, UsageTotals};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thiserror::Error;
mod journal;
#[cfg(feature = "postgres")]
pub mod postgres;
pub mod session;
pub use journal::{Journal, JournalStatus, JournalUsage, RunJournal};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChildRunStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChildRunRecord {
    pub child_run_id: String,
    pub parent_run_id: String,
    pub node_id: String,
    pub step_id: String,
    pub status: ChildRunStatus,
    pub error: Option<String>,
    #[serde(default)]
    pub result: Option<AgentValue>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChildRunAdmission {
    Created(ChildRunRecord),
    Existing(ChildRunRecord),
}

/// The original settlement policy, verified from the pre-upgrade deployment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildJournalMode {
    Required,
    Unjournaled,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ChildRunEnvelope {
    record: ChildRunRecord,
    revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<[u8; 32]>,
    #[serde(default)]
    journal_required: bool,
    // Earlier upgrades wrote false even when the original policy was unknown.
    #[serde(default)]
    unjournaled_confirmed: bool,
}

impl ChildRunEnvelope {
    fn migrate_mode(
        &mut self,
        expected: &ChildRunRecord,
        binding: Option<[u8; 32]>,
        revision: u64,
        mode: ChildJournalMode,
        local_journal: bool,
    ) -> Result<bool, StoreError> {
        if self.revision != revision {
            return Err(StoreError::VersionConflict {
                actual: self.revision,
                expected: revision,
            });
        }
        if &self.record != expected || self.binding != binding {
            return Err(StoreError::Failure(
                "child migration snapshot mismatch".into(),
            ));
        }
        let required = mode == ChildJournalMode::Required;
        if (!required && (self.journal_required || local_journal))
            || (required && self.unjournaled_confirmed)
        {
            return Err(StoreError::Failure("child journal mode conflict".into()));
        }
        if self.journal_required || self.unjournaled_confirmed {
            return Ok(false);
        }
        self.revision = next_revision(self.revision)?;
        self.journal_required = required;
        self.unjournaled_confirmed = !required;
        Ok(true)
    }
}

struct ChildBinding {
    digest: [u8; 32],
    journal_required: bool,
}

/// Durable relationship ledger for an orchestration-owned Agent child run.
/// The child id is the idempotency key, so retrying admission cannot create a
/// second child execution for the same parent node step.
#[async_trait]
pub trait ChildRunStore: Send + Sync {
    /// Persist the Journal requirement atomically with the first admission.
    /// Reopening an existing child must not downgrade its settlement mode.
    async fn admit_journaled(
        &self,
        _record: ChildRunRecord,
        _binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        Err(StoreError::Failure(
            "journal-bound admission unsupported".into(),
        ))
    }

    /// Only a confirmed unjournaled admission permits an ID-only report or
    /// replay. An ambiguous legacy policy must return true or an error.
    async fn requires_journal(&self, _id: &str) -> Result<bool, StoreError> {
        Err(StoreError::Failure(
            "child settlement mode unavailable".into(),
        ))
    }

    /// One read-only snapshot. Unbound legacy records cannot prove an admission.
    async fn read_bound(
        &self,
        _id: &str,
        _binding: [u8; 32],
    ) -> Result<Option<(ChildRunRecord, u64)>, StoreError> {
        Ok(None)
    }

    /// A scoped ledger must reject a mismatched caller before any lookup.
    fn validate_scope(
        &self,
        _application: &str,
        _runtime: &str,
        _tenant: &str,
    ) -> Result<(), StoreError> {
        Ok(())
    }

    /// Bind the first admission to the request digest under the insertion
    /// lock. An unbound admission cannot detect a different request on retry.
    async fn admit_bound(
        &self,
        _record: ChildRunRecord,
        _binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        Err(StoreError::Failure(
            "bound child admission unsupported".into(),
        ))
    }
    async fn admit(&self, record: ChildRunRecord) -> Result<ChildRunRecord, StoreError>;

    /// Atomically reports whether this caller created the relationship record
    /// or found an existing child. Reading before an idempotent insert would
    /// allow concurrent callers to both report Created.
    async fn admit_with_status(
        &self,
        _record: ChildRunRecord,
    ) -> Result<ChildRunAdmission, StoreError> {
        Err(StoreError::Failure(
            "atomic child admission unsupported".into(),
        ))
    }

    async fn update(&self, record: ChildRunRecord) -> Result<(), StoreError>;
    async fn get(&self, child_run_id: &str) -> Result<Option<ChildRunRecord>, StoreError>;

    /// Returns the monotonic revision maintained by the relationship ledger.
    /// The revision is stored separately from the public record so existing
    /// JSON records and source-level `ChildRunRecord` literals remain
    /// compatible.
    async fn revision(&self, _child_run_id: &str) -> Result<u64, StoreError> {
        Err(StoreError::Failure("child revision unavailable".into()))
    }

    /// Updates a child record only if the caller still owns the revision it
    /// observed at admission. Durable implementations must override this
    /// method with one lock/CAS boundary covering the comparison and write.
    async fn update_if_revision(
        &self,
        _record: ChildRunRecord,
        _expected_revision: u64,
    ) -> Result<u64, StoreError> {
        Err(StoreError::Failure(
            "atomic child update unsupported".into(),
        ))
    }

    /// Quarantines a terminal Completed record whose persisted payload fails
    /// the current adapter admission contract. This is the only allowed
    /// terminal-to-terminal correction. It remains fenced by the same
    /// revision CAS as normal child updates.
    async fn quarantine_completed_if_revision(
        &self,
        record: ChildRunRecord,
        expected_revision: u64,
    ) -> Result<u64, StoreError> {
        self.update_if_revision(record, expected_revision).await
    }
}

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
    async fn inspect_claim(
        &self,
        key: &str,
        fingerprint: &str,
    ) -> Result<Option<ClaimState>, StoreError> {
        self.idempotency.inspect_claim(key, fingerprint).await
    }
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
    #[error("agent store commit outcome unknown for {0}")]
    CommitUnknown(String),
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

#[derive(Clone, Debug, PartialEq)]
pub enum ClaimState {
    Pending,
    Completed(AgentValue),
}

fn inspect_bound(
    saved: &str,
    fingerprint: &str,
    result: Option<AgentValue>,
) -> Result<Option<ClaimState>, StoreError> {
    if saved != fingerprint {
        return Err(StoreError::Failure(
            "idempotency fingerprint conflict".into(),
        ));
    }
    Ok(Some(
        result.map_or(ClaimState::Pending, ClaimState::Completed),
    ))
}

#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    /// Read an existing binding without creating a claim. Fingerprint mismatch
    /// must fail. Legacy stores cannot prove ownership after a restart.
    async fn inspect_claim(
        &self,
        _key: &str,
        _fingerprint: &str,
    ) -> Result<Option<ClaimState>, StoreError> {
        Ok(None)
    }
    async fn claim(&self, key: &str, fingerprint: &str) -> Result<IdempotencyClaim, StoreError>;
    /// Turn-bound stores require a key even for reads to keep one tool budget
    /// across workers. Other stores preserve their existing local accounting.
    fn requires_tool_claim(&self) -> bool {
        false
    }
    async fn claim_tool(
        &self,
        key: &str,
        fingerprint: &str,
        _budget: UsageBudget,
        _input_bytes: u64,
    ) -> Result<IdempotencyClaim, StoreError> {
        self.claim(key, fingerprint).await
    }
    /// None means this ledger has no durable tool accounting.
    async fn tool_usage(&self) -> Result<Option<UsageTotals>, StoreError> {
        Ok(None)
    }
    async fn complete(&self, key: &str, result: AgentValue) -> Result<(), StoreError>;
    async fn result(&self, key: &str) -> Result<Option<AgentValue>, StoreError>;
}

#[derive(Clone, Default)]
pub struct MemoryStore {
    sessions: session::Sessions,
    checkpoints: Arc<Mutex<BTreeMap<String, Checkpoint>>>,
    events: Arc<Mutex<BTreeMap<String, Vec<AgentEvent>>>>,
    runs: Arc<Mutex<BTreeMap<String, Journal>>>,
    child_runs: Arc<Mutex<BTreeMap<String, ChildRunRecord>>>,
    child_revisions: Arc<Mutex<BTreeMap<String, u64>>>,
    child_bindings: Arc<Mutex<BTreeMap<String, ChildBinding>>>,
}

impl MemoryStore {
    fn admit_request(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
        journal_required: bool,
    ) -> Result<ChildRunAdmission, StoreError> {
        let mut runs = self.child_runs.lock().expect("child run mutex poisoned");
        let mut bindings = self
            .child_bindings
            .lock()
            .expect("child binding mutex poisoned");
        let id = &record.child_run_id;
        if let Some(saved) = runs.get(id) {
            ensure_child_identity(saved, &record)?;
            if bindings.get(id).is_some_and(|old| old.digest != binding) {
                return Err(StoreError::Failure("child request binding conflict".into()));
            }
            return Ok(ChildRunAdmission::Existing(saved.clone()));
        }
        bindings.insert(
            id.clone(),
            ChildBinding {
                digest: binding,
                journal_required,
            },
        );
        self.child_revisions
            .lock()
            .expect("child revision mutex poisoned")
            .insert(id.clone(), 0);
        runs.insert(id.clone(), record.clone());
        Ok(ChildRunAdmission::Created(record))
    }
}

#[async_trait]
impl ChildRunStore for MemoryStore {
    async fn admit_bound(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        self.admit_request(record, binding, false)
    }

    async fn admit_journaled(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        self.admit_request(record, binding, true)
    }

    async fn requires_journal(&self, id: &str) -> Result<bool, StoreError> {
        let runs = self.child_runs.lock().expect("child run mutex poisoned");
        if !runs.contains_key(id) {
            return Err(StoreError::NotFound(id.into()));
        }
        let bindings = self
            .child_bindings
            .lock()
            .expect("child binding mutex poisoned");
        Ok(bindings
            .get(id)
            .is_some_and(|binding| binding.journal_required)
            || self
                .runs
                .lock()
                .expect("journal mutex poisoned")
                .contains_key(id))
    }

    async fn read_bound(
        &self,
        id: &str,
        binding: [u8; 32],
    ) -> Result<Option<(ChildRunRecord, u64)>, StoreError> {
        let runs = self.child_runs.lock().expect("child run mutex poisoned");
        let bindings = self
            .child_bindings
            .lock()
            .expect("child binding mutex poisoned");
        let Some(saved) = bindings.get(id) else {
            return Ok(None);
        };
        if saved.digest != binding {
            return Err(StoreError::Failure("child request binding conflict".into()));
        }
        let revisions = self
            .child_revisions
            .lock()
            .expect("child revision mutex poisoned");
        Ok(runs
            .get(id)
            .map(|r| (r.clone(), revisions.get(id).copied().unwrap_or_default())))
    }

    async fn admit(&self, record: ChildRunRecord) -> Result<ChildRunRecord, StoreError> {
        let mut child_runs = self.child_runs.lock().expect("child run mutex poisoned");
        if let Some(existing) = child_runs.get(&record.child_run_id) {
            if existing.parent_run_id != record.parent_run_id
                || existing.node_id != record.node_id
                || existing.step_id != record.step_id
            {
                return Err(StoreError::Failure("child run identity conflict".into()));
            }
            return Ok(existing.clone());
        }
        child_runs.insert(record.child_run_id.clone(), record.clone());
        self.child_revisions
            .lock()
            .expect("child revision mutex poisoned")
            .entry(record.child_run_id.clone())
            .or_insert(0);
        Ok(record)
    }

    async fn admit_with_status(
        &self,
        record: ChildRunRecord,
    ) -> Result<ChildRunAdmission, StoreError> {
        let mut child_runs = self.child_runs.lock().expect("child run mutex poisoned");
        if let Some(existing) = child_runs.get(&record.child_run_id) {
            ensure_child_identity(existing, &record)?;
            return Ok(ChildRunAdmission::Existing(existing.clone()));
        }
        child_runs.insert(record.child_run_id.clone(), record.clone());
        self.child_revisions
            .lock()
            .expect("child revision mutex poisoned")
            .entry(record.child_run_id.clone())
            .or_insert(0);
        Ok(ChildRunAdmission::Created(record))
    }

    async fn update(&self, record: ChildRunRecord) -> Result<(), StoreError> {
        let mut child_runs = self.child_runs.lock().expect("child run mutex poisoned");
        let existing = child_runs
            .get_mut(&record.child_run_id)
            .ok_or_else(|| StoreError::NotFound(record.child_run_id.clone()))?;
        if existing.parent_run_id != record.parent_run_id
            || existing.node_id != record.node_id
            || existing.step_id != record.step_id
        {
            return Err(StoreError::Failure("child run identity conflict".into()));
        }
        ensure_terminal_unchanged(existing, &record)?;
        let child_id = existing.child_run_id.clone();
        let mut revisions = self
            .child_revisions
            .lock()
            .expect("child revision mutex poisoned");
        let next = next_revision(revisions.get(&child_id).copied().unwrap_or(0))?;
        *existing = record;
        revisions.insert(child_id, next);
        Ok(())
    }

    async fn get(&self, child_run_id: &str) -> Result<Option<ChildRunRecord>, StoreError> {
        Ok(self
            .child_runs
            .lock()
            .expect("child run mutex poisoned")
            .get(child_run_id)
            .cloned())
    }

    async fn revision(&self, child_run_id: &str) -> Result<u64, StoreError> {
        Ok(self
            .child_revisions
            .lock()
            .expect("child revision mutex poisoned")
            .get(child_run_id)
            .copied()
            .unwrap_or(0))
    }

    async fn update_if_revision(
        &self,
        record: ChildRunRecord,
        expected_revision: u64,
    ) -> Result<u64, StoreError> {
        let mut child_runs = self.child_runs.lock().expect("child run mutex poisoned");
        let mut revisions = self
            .child_revisions
            .lock()
            .expect("child revision mutex poisoned");
        let existing = child_runs
            .get_mut(&record.child_run_id)
            .ok_or_else(|| StoreError::NotFound(record.child_run_id.clone()))?;
        let actual = revisions.get(&record.child_run_id).copied().unwrap_or(0);
        if actual != expected_revision {
            return Err(StoreError::VersionConflict {
                expected: expected_revision,
                actual,
            });
        }
        ensure_child_identity(existing, &record)?;
        ensure_terminal_unchanged(existing, &record)?;
        let next = next_revision(actual)?;
        *existing = record;
        revisions.insert(existing.child_run_id.clone(), next);
        Ok(next)
    }

    async fn quarantine_completed_if_revision(
        &self,
        record: ChildRunRecord,
        expected_revision: u64,
    ) -> Result<u64, StoreError> {
        let mut child_runs = self.child_runs.lock().expect("child run mutex poisoned");
        let existing = child_runs
            .get_mut(&record.child_run_id)
            .ok_or_else(|| StoreError::NotFound(record.child_run_id.clone()))?;
        ensure_child_identity(existing, &record)?;
        let mut revisions = self
            .child_revisions
            .lock()
            .expect("child revision mutex poisoned");
        let actual = *revisions.get(&record.child_run_id).unwrap_or(&0);
        if actual != expected_revision {
            return Err(StoreError::VersionConflict {
                expected: expected_revision,
                actual,
            });
        }
        if existing.status != ChildRunStatus::Completed || record.status != ChildRunStatus::Failed {
            return Err(StoreError::Failure(
                "only a completed child can be quarantined as failed".into(),
            ));
        }
        let next = next_revision(actual)?;
        *existing = record;
        revisions.insert(existing.child_run_id.clone(), next);
        Ok(next)
    }
}

fn is_terminal_child_status(status: &ChildRunStatus) -> bool {
    matches!(
        status,
        ChildRunStatus::Completed | ChildRunStatus::Failed | ChildRunStatus::Cancelled
    )
}

fn next_revision(current: u64) -> Result<u64, StoreError> {
    current
        .checked_add(1)
        .ok_or_else(|| StoreError::Failure("child revision exhausted".into()))
}

fn ensure_terminal_unchanged(
    existing: &ChildRunRecord,
    record: &ChildRunRecord,
) -> Result<(), StoreError> {
    if is_terminal_child_status(&existing.status) && existing != record {
        return Err(StoreError::Failure(
            "terminal child run cannot be changed".into(),
        ));
    }
    Ok(())
}

fn ensure_child_identity(
    existing: &ChildRunRecord,
    record: &ChildRunRecord,
) -> Result<(), StoreError> {
    if existing.parent_run_id != record.parent_run_id
        || existing.node_id != record.node_id
        || existing.step_id != record.step_id
    {
        return Err(StoreError::Failure("child run identity conflict".into()));
    }
    Ok(())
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
        run.validate_usage(runs.get(&run.checkpoint.run_id))?;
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
    async fn inspect_claim(
        &self,
        key: &str,
        fingerprint: &str,
    ) -> Result<Option<ClaimState>, StoreError> {
        let path = self.path("idempotency", "ledger");
        let _lock = self.lock()?;
        if !path.exists() {
            return Ok(None);
        }
        let mut ledger = self.read_json::<BTreeMap<String, FileIdempotencyEntry>>(&path)?;
        match ledger.remove(key) {
            Some(entry) => inspect_bound(&entry.fingerprint, fingerprint, entry.result),
            None => Ok(None),
        }
    }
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

impl FileStore {
    /// Administrative migration for one audited legacy child. Stop old
    /// writers first. Only choose Unjournaled after checking external logs.
    /// Pass the exact stored binding (None only for an unbound record).
    /// Returns the revision that supersedes pre-migration writes.
    pub fn migrate_child_journal_mode(
        &self,
        expected: &ChildRunRecord,
        binding: Option<[u8; 32]>,
        revision: u64,
        mode: ChildJournalMode,
    ) -> Result<u64, StoreError> {
        let _lock = self.lock()?;
        let id = &expected.child_run_id;
        let path = self.path("child-run", id);
        let mut saved = self.read_child_envelope(&path)?;
        let local = self.path("run", id).try_exists().map_err(io_error)?;
        if saved.migrate_mode(expected, binding, revision, mode, local)? {
            self.write_json(&path, &saved)?;
        }
        Ok(saved.revision)
    }

    fn admit_request(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
        journal_required: bool,
    ) -> Result<ChildRunAdmission, StoreError> {
        let _lock = self.lock()?;
        let path = self.path("child-run", &record.child_run_id);
        if path.exists() {
            let saved = self.read_child_envelope(&path)?;
            ensure_child_identity(&saved.record, &record)?;
            if saved.binding.is_some_and(|old| old != binding) {
                return Err(StoreError::Failure("child request binding conflict".into()));
            }
            return Ok(ChildRunAdmission::Existing(saved.record));
        }
        self.write_json(
            &path,
            &ChildRunEnvelope {
                record: record.clone(),
                revision: 0,
                binding: Some(binding),
                journal_required,
                unjournaled_confirmed: !journal_required,
            },
        )?;
        Ok(ChildRunAdmission::Created(record))
    }
}

#[async_trait]
impl ChildRunStore for FileStore {
    async fn admit_bound(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        self.admit_request(record, binding, false)
    }

    async fn admit_journaled(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        self.admit_request(record, binding, true)
    }

    async fn requires_journal(&self, id: &str) -> Result<bool, StoreError> {
        let saved = self.read_child_envelope(&self.path("child-run", id))?;
        Ok(saved.journal_required
            || !saved.unjournaled_confirmed
            || self.path("run", id).try_exists().map_err(io_error)?)
    }

    async fn read_bound(
        &self,
        id: &str,
        binding: [u8; 32],
    ) -> Result<Option<(ChildRunRecord, u64)>, StoreError> {
        let path = self.path("child-run", id);
        if !path.exists() {
            return Ok(None);
        }
        let saved = self.read_child_envelope(&path)?;
        match saved.binding {
            None => Ok(None),
            Some(b) if b == binding => Ok(Some((saved.record, saved.revision))),
            _ => Err(StoreError::Failure("child request binding conflict".into())),
        }
    }

    async fn admit(&self, record: ChildRunRecord) -> Result<ChildRunRecord, StoreError> {
        let _lock = self.lock()?;
        let path = self.path("child-run", &record.child_run_id);
        if path.exists() {
            let (existing, _) = self.read_child_record(&path)?;
            ensure_child_identity(&existing, &record)?;
            return Ok(existing);
        }
        self.write_child_record(&path, &record, 0)?;
        Ok(record)
    }

    async fn admit_with_status(
        &self,
        record: ChildRunRecord,
    ) -> Result<ChildRunAdmission, StoreError> {
        let _lock = self.lock()?;
        let path = self.path("child-run", &record.child_run_id);
        if path.exists() {
            let (existing, _) = self.read_child_record(&path)?;
            ensure_child_identity(&existing, &record)?;
            return Ok(ChildRunAdmission::Existing(existing));
        }
        self.write_child_record(&path, &record, 0)?;
        Ok(ChildRunAdmission::Created(record))
    }

    async fn update(&self, record: ChildRunRecord) -> Result<(), StoreError> {
        let _lock = self.lock()?;
        let path = self.path("child-run", &record.child_run_id);
        let (existing, revision) = self.read_child_record(&path)?;
        ensure_child_identity(&existing, &record)?;
        ensure_terminal_unchanged(&existing, &record)?;
        self.write_child_record(&path, &record, next_revision(revision)?)
    }

    async fn get(&self, child_run_id: &str) -> Result<Option<ChildRunRecord>, StoreError> {
        let path = self.path("child-run", child_run_id);
        if !path.exists() {
            return Ok(None);
        }
        self.read_child_record(&path)
            .map(|(record, _)| Some(record))
    }

    async fn revision(&self, child_run_id: &str) -> Result<u64, StoreError> {
        let path = self.revision_path(child_run_id);
        let child_path = self.path("child-run", child_run_id);
        if child_path.exists() {
            return self
                .read_child_record(&child_path)
                .map(|(_, revision)| revision);
        }
        if path.exists() {
            self.read_json(&path)
        } else {
            Ok(0)
        }
    }

    async fn update_if_revision(
        &self,
        record: ChildRunRecord,
        expected_revision: u64,
    ) -> Result<u64, StoreError> {
        let _lock = self.lock()?;
        let path = self.path("child-run", &record.child_run_id);
        let (existing, actual) = self.read_child_record(&path)?;
        ensure_child_identity(&existing, &record)?;
        if actual != expected_revision {
            return Err(StoreError::VersionConflict {
                expected: expected_revision,
                actual,
            });
        }
        ensure_terminal_unchanged(&existing, &record)?;
        let next = next_revision(actual)?;
        self.write_child_record(&path, &record, next)?;
        Ok(next)
    }

    async fn quarantine_completed_if_revision(
        &self,
        record: ChildRunRecord,
        expected_revision: u64,
    ) -> Result<u64, StoreError> {
        let _lock = self.lock()?;
        let path = self.path("child-run", &record.child_run_id);
        let (existing, actual) = self.read_child_record(&path)?;
        ensure_child_identity(&existing, &record)?;
        if actual != expected_revision {
            return Err(StoreError::VersionConflict {
                expected: expected_revision,
                actual,
            });
        }
        if existing.status != ChildRunStatus::Completed || record.status != ChildRunStatus::Failed {
            return Err(StoreError::Failure(
                "only a completed child can be quarantined as failed".into(),
            ));
        }
        let next = next_revision(actual)?;
        self.write_child_record(&path, &record, next)?;
        Ok(next)
    }
}

impl FileStore {
    fn revision_path(&self, child_run_id: &str) -> PathBuf {
        self.path("child-run-revision", child_run_id)
    }

    fn read_child_record(&self, path: &Path) -> Result<(ChildRunRecord, u64), StoreError> {
        let saved = self.read_child_envelope(path)?;
        Ok((saved.record, saved.revision))
    }
    fn read_child_envelope(&self, path: &Path) -> Result<ChildRunEnvelope, StoreError> {
        let bytes = std::fs::read(path).map_err(io_error)?;
        if let Ok(envelope) = serde_json::from_slice::<ChildRunEnvelope>(&bytes) {
            return Ok(envelope);
        }
        let record = serde_json::from_slice::<ChildRunRecord>(&bytes)
            .map_err(|error| StoreError::Failure(error.to_string()))?;
        let stem = path
            .file_stem()
            .and_then(|value| value.to_str())
            .unwrap_or_default()
            .strip_prefix("child-run-")
            .unwrap_or_default();
        let revision_path = path.with_file_name(format!("child-run-revision-{stem}.json"));
        let revision = if revision_path.exists() {
            self.read_json::<u64>(&revision_path)?
        } else {
            0
        };
        Ok(ChildRunEnvelope {
            record,
            revision,
            binding: None,
            journal_required: false,
            unjournaled_confirmed: false,
        })
    }

    fn write_child_record(
        &self,
        path: &Path,
        record: &ChildRunRecord,
        revision: u64,
    ) -> Result<(), StoreError> {
        let saved = if path.try_exists().map_err(io_error)? {
            ChildRunEnvelope {
                record: record.clone(),
                revision,
                ..self.read_child_envelope(path)?
            }
        } else {
            ChildRunEnvelope {
                record: record.clone(),
                revision,
                binding: None,
                journal_required: false,
                unjournaled_confirmed: true,
            }
        };
        self.write_json(path, &saved)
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
    async fn inspect_claim(
        &self,
        key: &str,
        fingerprint: &str,
    ) -> Result<Option<ClaimState>, StoreError> {
        let entries = self.entries.lock().expect("idempotency mutex poisoned");
        match entries.get(key) {
            Some((saved, result)) => inspect_bound(saved, fingerprint, result.clone()),
            None => Ok(None),
        }
    }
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
