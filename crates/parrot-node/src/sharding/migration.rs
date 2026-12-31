//! Versioned, resumable shard layout migration state.
//!
//! The controller is deliberately independent from the transport and storage
//! implementation.  Callers can persist the plan in their control plane,
//! resume it after a process restart, and only apply a plan whose source
//! layout is still installed.  Directory authority changes are a separate
//! operation and are rejected here.

use super::{error, segment, ActorResult, PartitionLayout};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{io::AsyncWriteExt, sync::Mutex};

static FILE_LOCK_NONCE: AtomicU64 = AtomicU64::new(0);
static FILE_RECLAIM_NONCE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardMigrationPhase {
    Prepare,
    Drain,
    Transfer,
    Acquire,
    Commit,
    Complete,
    Aborted,
}

impl ShardMigrationPhase {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Aborted)
    }
}

/// A persisted layout migration.  The layouts are copied into the plan so a
/// retry cannot silently use a later operator configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardMigrationPlan {
    pub plan_id: String,
    pub family: String,
    pub source: PartitionLayout,
    pub target: PartitionLayout,
    pub phase: ShardMigrationPhase,
    /// Monotonic journal revision used by the store CAS boundary.  It is
    /// separate from the target layout revision because several journal
    /// writes may occur while a layout remains unchanged.
    #[serde(default)]
    pub plan_revision: u64,
    /// Last key successfully transferred.  The value is an opaque key cursor
    /// and is optional for in-memory or empty families.
    pub key_cursor: Option<String>,
}

impl ShardMigrationPlan {
    pub fn new(
        family: impl Into<String>,
        source: PartitionLayout,
        target: PartitionLayout,
    ) -> ActorResult<Self> {
        let family = family.into();
        if !segment(&family, 64) {
            return Err(error("invalid shard migration family"));
        }
        source.validate()?;
        target.validate()?;
        if source.layout_id != target.layout_id {
            return Err(error("shard migration cannot change layout identity"));
        }
        if target.revision <= source.revision {
            return Err(error("shard migration target revision must increase"));
        }
        if source.authority_group_map != target.authority_group_map {
            return Err(error(
                "shard migration cannot change Directory authority groups",
            ));
        }
        Ok(Self {
            plan_id: uuid::Uuid::new_v4().to_string(),
            family,
            source,
            target,
            phase: ShardMigrationPhase::Prepare,
            plan_revision: 0,
            key_cursor: None,
        })
    }

    pub fn validate(&self) -> ActorResult<()> {
        if !segment(&self.family, 64) || self.plan_id.is_empty() || self.plan_id.len() > 128 {
            return Err(error("invalid shard migration identity"));
        }
        Self::new(
            self.family.clone(),
            self.source.clone(),
            self.target.clone(),
        )
        .map(|_| ())
    }

    pub fn advance(&mut self) -> ActorResult<ShardMigrationPhase> {
        let next = match self.phase {
            ShardMigrationPhase::Prepare => ShardMigrationPhase::Drain,
            ShardMigrationPhase::Drain => ShardMigrationPhase::Transfer,
            ShardMigrationPhase::Transfer => ShardMigrationPhase::Acquire,
            ShardMigrationPhase::Acquire => ShardMigrationPhase::Commit,
            ShardMigrationPhase::Commit => ShardMigrationPhase::Complete,
            ShardMigrationPhase::Complete => {
                return Err(error("completed shard migration cannot advance"))
            }
            ShardMigrationPhase::Aborted => {
                return Err(error("aborted shard migration cannot advance"))
            }
        };
        self.phase = next;
        self.bump_revision()?;
        Ok(next)
    }

    pub fn abort(&mut self) -> ActorResult<()> {
        if self.phase == ShardMigrationPhase::Complete {
            return Err(error("completed shard migration cannot be aborted"));
        }
        self.phase = ShardMigrationPhase::Aborted;
        self.bump_revision()?;
        Ok(())
    }

    pub fn reset_for_retry(&mut self) -> ActorResult<()> {
        if self.phase.is_terminal() {
            return Err(error("terminal shard migration cannot be retried"));
        }
        self.phase = ShardMigrationPhase::Prepare;
        self.bump_revision()?;
        Ok(())
    }

    pub fn set_key_cursor(&mut self, cursor: impl Into<String>) -> ActorResult<()> {
        if !matches!(self.phase, ShardMigrationPhase::Transfer) {
            return Err(error("shard migration key cursor requires transfer phase"));
        }
        let cursor = cursor.into();
        if !segment(&cursor, 256) {
            return Err(error("invalid shard migration key cursor"));
        }
        if self
            .key_cursor
            .as_ref()
            .is_some_and(|previous| cursor < *previous)
        {
            return Err(error("shard migration key cursor moved backwards"));
        }
        self.key_cursor = Some(cursor);
        self.bump_revision()?;
        Ok(())
    }

    fn bump_revision(&mut self) -> ActorResult<()> {
        self.plan_revision = self
            .plan_revision
            .checked_add(1)
            .ok_or_else(|| error("shard migration journal revision overflow"))?;
        Ok(())
    }
}

/// Maximum payload accepted by the bundled snapshot reference store. Larger
/// application state should be kept in an external object store and passed by
/// an authenticated reference.
pub const MAX_SHARD_MIGRATION_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;

/// A versioned, content-addressed business snapshot transferred during a
/// shard layout migration. The migration controller does not interpret the
/// payload. It only enforces identity, layout and monotonic state metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardMigrationSnapshot {
    pub family: String,
    pub key: String,
    pub source_generation: u64,
    pub state_revision: u64,
    pub layout_revision: u64,
    pub payload: Vec<u8>,
    pub payload_sha256: String,
}

impl ShardMigrationSnapshot {
    pub fn new(
        family: impl Into<String>,
        key: impl Into<String>,
        source_generation: u64,
        state_revision: u64,
        layout_revision: u64,
        payload: Vec<u8>,
    ) -> ActorResult<Self> {
        let payload_sha256 = digest_snapshot_payload(&payload);
        let snapshot = Self {
            family: family.into(),
            key: key.into(),
            source_generation,
            state_revision,
            layout_revision,
            payload,
            payload_sha256,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }

    pub fn validate(&self) -> ActorResult<()> {
        if !segment(&self.family, 64)
            || !valid_snapshot_key(&self.key)
            || self.layout_revision == 0
            || self.payload.len() > MAX_SHARD_MIGRATION_SNAPSHOT_BYTES
            || self.payload_sha256.len() != 64
            || !self
                .payload_sha256
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
            || self.payload_sha256 != digest_snapshot_payload(&self.payload)
        {
            return Err(error("invalid shard migration snapshot"));
        }
        Ok(())
    }
}

fn digest_snapshot_payload(payload: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(payload);
    hex::encode(digest.finalize())
}

/// Persistence boundary for business snapshots. `transfer` is idempotent for
/// the same state revision and digest. `acquire` verifies the requested target
/// layout before returning a snapshot to the new owner.
#[async_trait::async_trait]
pub trait ShardMigrationSnapshotStore: Send + Sync {
    async fn transfer(&self, snapshot: &ShardMigrationSnapshot) -> ActorResult<()>;
    async fn acquire(
        &self,
        family: &str,
        key: &str,
        target_layout_revision: u64,
    ) -> ActorResult<ShardMigrationSnapshot>;

    /// Transfer a batch in caller order. Each item remains independently
    /// idempotent, so a retry may safely repeat items completed before a
    /// process interruption. Backends that can commit a batch atomically may
    /// override this default.
    async fn transfer_batch(&self, snapshots: &[ShardMigrationSnapshot]) -> ActorResult<()> {
        for snapshot in snapshots {
            self.transfer(snapshot).await?;
        }
        Ok(())
    }

    /// Acquire a batch in caller order. The default keeps the operation
    /// restart-safe while allowing a durable backend to provide a single
    /// transaction for all keys.
    async fn acquire_batch(
        &self,
        family: &str,
        keys: &[String],
        target_layout_revision: u64,
    ) -> ActorResult<Vec<ShardMigrationSnapshot>> {
        let mut snapshots = Vec::with_capacity(keys.len());
        for key in keys {
            snapshots.push(self.acquire(family, key, target_layout_revision).await?);
        }
        Ok(snapshots)
    }
}

/// Single-host reference implementation of [`ShardMigrationSnapshotStore`].
///
/// Each snapshot is stored as an independently replaceable JSON file. The
/// business key is represented by a SHA-256 path component, so arbitrary
/// application keys cannot escape the configured root. The family lease is
/// shared with [`FileShardMigrationStore`] and serializes transfers with plan
/// updates on the same host. Production deployments should replace this with
/// a transactional durable store and an external object store for large state.
#[derive(Clone, Debug)]
pub struct FileShardMigrationSnapshotStore {
    journal: FileShardMigrationStore,
}

impl FileShardMigrationSnapshotStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            journal: FileShardMigrationStore::new(root),
        }
    }

    /// Configure the same-host family lease used for snapshot replacement.
    pub fn with_lock_policy(mut self, lock_wait: Duration, stale_lock_after: Duration) -> Self {
        self.journal = self.journal.with_lock_policy(lock_wait, stale_lock_after);
        self
    }

    fn path(&self, family: &str, key: &str) -> ActorResult<PathBuf> {
        if !segment(family, 64) || !valid_snapshot_key(key) {
            return Err(error("invalid shard migration snapshot identity"));
        }
        Ok(self.journal.root.join(format!(
            "{family}.snapshot.{}.json",
            digest_snapshot_key(key)
        )))
    }

    async fn load_unlocked(
        &self,
        family: &str,
        key: &str,
    ) -> ActorResult<Option<ShardMigrationSnapshot>> {
        let path = self.path(family, key)?;
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(io_error) if io_error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(io_error) => return Err(error(format!("read migration snapshot: {io_error}"))),
        };
        let snapshot: ShardMigrationSnapshot = serde_json::from_slice(&bytes)
            .map_err(|e| error(format!("decode migration snapshot: {e}")))?;
        snapshot.validate()?;
        if snapshot.family != family || snapshot.key != key {
            return Err(error("migration snapshot identity does not match its path"));
        }
        Ok(Some(snapshot))
    }
}

fn digest_snapshot_key(key: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(key.as_bytes());
    hex::encode(digest.finalize())
}

fn valid_snapshot_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= 256 && key != "." && key != ".."
}

fn validate_snapshot_batch(
    plan: &ShardMigrationPlan,
    snapshots: &[ShardMigrationSnapshot],
) -> ActorResult<()> {
    plan.validate()?;
    let mut keys = HashSet::with_capacity(snapshots.len());
    for snapshot in snapshots {
        snapshot.validate()?;
        if snapshot.family != plan.family {
            return Err(error("shard migration snapshot family does not match plan"));
        }
        if snapshot.layout_revision != plan.target.revision {
            return Err(error(
                "shard migration snapshot target layout does not match plan",
            ));
        }
        if !keys.insert(snapshot.key.clone()) {
            return Err(error("duplicate shard migration snapshot key"));
        }
    }
    Ok(())
}

#[async_trait::async_trait]
impl ShardMigrationSnapshotStore for FileShardMigrationSnapshotStore {
    async fn transfer(&self, snapshot: &ShardMigrationSnapshot) -> ActorResult<()> {
        snapshot.validate()?;
        let _gate = self.journal.gate.lock().await;
        let _lock = self.journal.acquire_lock(&snapshot.family).await?;
        let existing = self.load_unlocked(&snapshot.family, &snapshot.key).await?;
        if let Some(existing) = existing {
            if snapshot.state_revision < existing.state_revision {
                return Err(error("older shard migration snapshot revision"));
            }
            if snapshot.state_revision == existing.state_revision {
                if snapshot == &existing {
                    return Ok(());
                }
                return Err(error(
                    "conflicting shard migration snapshot at the same revision",
                ));
            }
            if snapshot.source_generation < existing.source_generation
                || snapshot.layout_revision < existing.layout_revision
            {
                return Err(error("shard migration snapshot metadata moved backwards"));
            }
        }
        let path = self.path(&snapshot.family, &snapshot.key)?;
        let bytes = serde_json::to_vec_pretty(snapshot)
            .map_err(|e| error(format!("encode migration snapshot: {e}")))?;
        FileShardMigrationStore::atomic_write(&path, &bytes).await
    }

    async fn acquire(
        &self,
        family: &str,
        key: &str,
        target_layout_revision: u64,
    ) -> ActorResult<ShardMigrationSnapshot> {
        if target_layout_revision == 0 {
            return Err(error("invalid target shard migration layout revision"));
        }
        let snapshot = self
            .load_unlocked(family, key)
            .await?
            .ok_or_else(|| error("missing shard migration snapshot"))?;
        if snapshot.layout_revision != target_layout_revision {
            return Err(error("shard migration snapshot layout revision mismatch"));
        }
        Ok(snapshot)
    }
}

/// Persistence boundary for migration plans.  Production deployments can
/// implement this with their existing durable control plane.  The bundled file
/// implementation is intentionally small and uses temp-write, fsync and rename
/// so a controller restart sees either the old plan or the new complete JSON.
#[async_trait::async_trait]
pub trait ShardMigrationStore: Send + Sync {
    async fn load(&self, family: &str) -> ActorResult<Option<ShardMigrationPlan>>;
    async fn save(&self, plan: &ShardMigrationPlan) -> ActorResult<()>;

    /// Persist `next` only if the journal still contains `expected`.
    /// Backends with a transactional compare-and-swap should override this
    /// method.  The default keeps older implementations source-compatible and
    /// provides the same identity check for single-writer stores.
    async fn compare_and_save(
        &self,
        expected: &ShardMigrationPlan,
        next: &ShardMigrationPlan,
    ) -> ActorResult<()> {
        let current = self
            .load(&expected.family)
            .await?
            .ok_or_else(|| error("missing shard migration journal for compare-and-save"))?;
        if current != *expected {
            return Err(error("stale shard migration journal compare-and-save"));
        }
        self.save(next).await
    }
}

#[derive(Clone, Debug)]
pub struct FileShardMigrationStore {
    root: Arc<PathBuf>,
    /// Serializes the read/compare/write sequence for clones in this process.
    /// A production multi-process store should override `compare_and_save`
    /// with its database or control-service CAS transaction.
    gate: Arc<Mutex<()>>,
    lock_wait: Duration,
    stale_lock_after: Duration,
}

impl FileShardMigrationStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Arc::new(root.into()),
            gate: Arc::new(Mutex::new(())),
            lock_wait: Duration::from_secs(5),
            stale_lock_after: Duration::from_secs(30),
        }
    }

    /// Configure the single-host file lease used by `save` and
    /// `compare_and_save`. A stale lease is reclaimed only after its owner
    /// process is gone and this duration has elapsed.
    pub fn with_lock_policy(mut self, lock_wait: Duration, stale_lock_after: Duration) -> Self {
        self.lock_wait = lock_wait;
        self.stale_lock_after = stale_lock_after;
        self
    }

    fn path(&self, family: &str) -> ActorResult<PathBuf> {
        if !segment(family, 64) {
            return Err(error("invalid shard migration family"));
        }
        Ok(self.root.join(format!("{family}.migration.json")))
    }

    async fn atomic_write(path: &Path, bytes: &[u8]) -> ActorResult<()> {
        let parent = path
            .parent()
            .ok_or_else(|| error("migration journal has no parent directory"))?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| error(format!("create migration journal directory: {e}")))?;
        let temp = parent.join(format!(
            ".{}.{}.tmp",
            path.file_name().unwrap().to_string_lossy(),
            uuid::Uuid::new_v4()
        ));
        let result = async {
            let mut file = tokio::fs::File::create(&temp)
                .await
                .map_err(|e| error(format!("create migration journal: {e}")))?;
            file.write_all(bytes)
                .await
                .map_err(|e| error(format!("write migration journal: {e}")))?;
            file.sync_all()
                .await
                .map_err(|e| error(format!("sync migration journal: {e}")))?;
            tokio::fs::rename(&temp, path)
                .await
                .map_err(|e| error(format!("replace migration journal: {e}")))?;
            Ok(())
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&temp).await;
        }
        result
    }

    fn lock_path(&self, family: &str) -> ActorResult<PathBuf> {
        Ok(self.path(family)?.with_extension("migration.lock"))
    }

    async fn acquire_lock(&self, family: &str) -> ActorResult<FileMigrationLock> {
        let path = self.lock_path(family)?;
        let started = std::time::Instant::now();
        loop {
            match tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .await
            {
                Ok(mut file) => {
                    let token = format!(
                        "{}-{}-{}",
                        std::process::id(),
                        now_unix_ms(),
                        FILE_LOCK_NONCE.fetch_add(1, Ordering::Relaxed)
                    );
                    let record = FileMigrationLockRecord {
                        owner_pid: std::process::id(),
                        token: token.clone(),
                        created_unix_ms: now_unix_ms(),
                    };
                    let bytes = serde_json::to_vec(&record)
                        .map_err(|e| error(format!("encode migration lock: {e}")))?;
                    file.write_all(&bytes)
                        .await
                        .map_err(|e| error(format!("write migration lock: {e}")))?;
                    file.sync_all()
                        .await
                        .map_err(|e| error(format!("sync migration lock: {e}")))?;
                    return Ok(FileMigrationLock { path, token });
                }
                Err(io_error) if io_error.kind() == std::io::ErrorKind::AlreadyExists => {
                    if read_migration_lock(&path).is_some_and(|record| {
                        migration_lock_is_stale(&record, self.stale_lock_after)
                    }) && reclaim_migration_lock(&path)
                    {
                        continue;
                    }
                    if started.elapsed() >= self.lock_wait {
                        return Err(error("timed out waiting for shard migration lock"));
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(io_error) => {
                    return Err(error(format!("open migration lock: {io_error}")));
                }
            }
        }
    }

    async fn save_unlocked(&self, plan: &ShardMigrationPlan) -> ActorResult<()> {
        plan.validate()?;
        let path = self.path(&plan.family)?;
        let bytes = serde_json::to_vec_pretty(plan)
            .map_err(|e| error(format!("encode migration journal: {e}")))?;
        Self::atomic_write(&path, &bytes).await
    }
}

#[async_trait::async_trait]
impl ShardMigrationStore for FileShardMigrationStore {
    async fn load(&self, family: &str) -> ActorResult<Option<ShardMigrationPlan>> {
        let path = self.path(family)?;
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(io_error) => return Err(error(format!("read migration journal: {io_error}"))),
        };
        let plan: ShardMigrationPlan = serde_json::from_slice(&bytes)
            .map_err(|e| error(format!("decode migration journal: {e}")))?;
        plan.validate()?;
        if plan.family != family {
            return Err(error("migration journal family does not match its path"));
        }
        Ok(Some(plan))
    }

    async fn save(&self, plan: &ShardMigrationPlan) -> ActorResult<()> {
        let _lock = self.acquire_lock(&plan.family).await?;
        self.save_unlocked(plan).await
    }

    async fn compare_and_save(
        &self,
        expected: &ShardMigrationPlan,
        next: &ShardMigrationPlan,
    ) -> ActorResult<()> {
        let _gate = self.gate.lock().await;
        let _lock = self.acquire_lock(&expected.family).await?;
        let current = self
            .load(&expected.family)
            .await?
            .ok_or_else(|| error("missing shard migration journal for compare-and-save"))?;
        if current != *expected {
            return Err(error("stale shard migration journal compare-and-save"));
        }
        self.save_unlocked(next).await
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct FileMigrationLockRecord {
    owner_pid: u32,
    token: String,
    created_unix_ms: u64,
}

struct FileMigrationLock {
    path: PathBuf,
    token: String,
}

impl Drop for FileMigrationLock {
    fn drop(&mut self) {
        let owned = fs::read(&self.path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<FileMigrationLockRecord>(&bytes).ok())
            .is_some_and(|record| record.token == self.token);
        if owned {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn process_exists(pid: u32) -> bool {
    #[cfg(unix)]
    {
        // Avoid truncating an invalid u32 into a negative pid. On Unix a
        // negative pid has group-wide signal semantics, which is unsafe for a
        // liveness probe.
        let pid = match libc::pid_t::try_from(pid) {
            Ok(pid) if pid > 0 => pid,
            _ => return false,
        };
        if pid == std::process::id() as libc::pid_t {
            return true;
        }
        let result = unsafe { libc::kill(pid, 0) };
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
        // Access denied preserves the lease because the owner may still run.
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

fn read_migration_lock(path: &Path) -> Option<FileMigrationLockRecord> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

fn migration_lock_is_stale(record: &FileMigrationLockRecord, stale_after: Duration) -> bool {
    !process_exists(record.owner_pid)
        && record
            .created_unix_ms
            .saturating_add(stale_after.as_millis() as u64)
            <= now_unix_ms()
}

fn reclaim_migration_lock(path: &Path) -> bool {
    let reclaim = path.with_extension(format!(
        "migration.lock.reclaim-{}-{}",
        std::process::id(),
        FILE_RECLAIM_NONCE.fetch_add(1, Ordering::Relaxed)
    ));
    match fs::rename(path, &reclaim) {
        Ok(()) => {
            let _ = fs::remove_file(reclaim);
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

/// Restart-safe coordinator for a single shard family.  The store is injected
/// so applications can use PostgreSQL, a company control service, or the file
/// journal without changing router semantics.
#[derive(Clone)]
pub struct ShardMigrationController<S> {
    router: super::ShardRouter,
    store: S,
}

impl<S> ShardMigrationController<S>
where
    S: ShardMigrationStore + Clone,
{
    pub fn new(router: super::ShardRouter, store: S) -> Self {
        Self { router, store }
    }

    pub async fn prepare(&self, target: PartitionLayout) -> ActorResult<ShardMigrationPlan> {
        let plan = self.router.prepare_layout_migration(target)?;
        self.store.save(&plan).await?;
        Ok(plan)
    }

    /// Transfer the application-owned snapshots for a plan's Transfer phase.
    /// The controller validates the batch identity and target layout before
    /// delegating payload persistence to the injected snapshot store.
    pub async fn transfer_snapshots<SS>(
        &self,
        plan: &ShardMigrationPlan,
        snapshots: &[ShardMigrationSnapshot],
        snapshot_store: &SS,
    ) -> ActorResult<()>
    where
        SS: ShardMigrationSnapshotStore + ?Sized,
    {
        if !matches!(
            plan.phase,
            ShardMigrationPhase::Transfer
                | ShardMigrationPhase::Acquire
                | ShardMigrationPhase::Commit
                | ShardMigrationPhase::Complete
        ) {
            return Err(error("shard migration snapshots require transfer phase"));
        }
        validate_snapshot_batch(plan, snapshots)?;
        snapshot_store.transfer_batch(snapshots).await
    }

    /// Acquire the application-owned snapshots for a plan's Acquire phase.
    /// Returned values are checked against the requested key list even when a
    /// custom backend implements `acquire_batch`.
    pub async fn acquire_snapshots<SS>(
        &self,
        plan: &ShardMigrationPlan,
        snapshots: &[ShardMigrationSnapshot],
        snapshot_store: &SS,
    ) -> ActorResult<Vec<ShardMigrationSnapshot>>
    where
        SS: ShardMigrationSnapshotStore + ?Sized,
    {
        if !matches!(
            plan.phase,
            ShardMigrationPhase::Acquire
                | ShardMigrationPhase::Commit
                | ShardMigrationPhase::Complete
        ) {
            return Err(error("shard migration snapshots require acquire phase"));
        }
        validate_snapshot_batch(plan, snapshots)?;
        let keys = snapshots
            .iter()
            .map(|snapshot| snapshot.key.clone())
            .collect::<Vec<_>>();
        let acquired = snapshot_store
            .acquire_batch(&plan.family, &keys, plan.target.revision)
            .await?;
        if acquired.len() != snapshots.len()
            || acquired.iter().zip(&keys).any(|(snapshot, key)| {
                snapshot.family != plan.family
                    || snapshot.key != *key
                    || snapshot.layout_revision != plan.target.revision
            })
        {
            return Err(error("snapshot backend returned mismatched acquisition"));
        }
        Ok(acquired)
    }

    pub async fn apply(&self, plan: ShardMigrationPlan) -> ActorResult<ShardMigrationPlan> {
        let mut current = plan;
        current.validate()?;
        if let Some(persisted) = self.store.load(&current.family).await? {
            if persisted != current {
                return Err(error("stale shard migration plan supplied to controller"));
            }
        } else {
            self.store.save(&current).await?;
        }
        while !current.phase.is_terminal() {
            let next = self.router.apply_layout_migration(current.clone()).await?;
            self.store.compare_and_save(&current, &next).await?;
            current = next;
        }
        Ok(current)
    }

    /// Apply a migration while coordinating application snapshots at the
    /// Transfer and Acquire boundaries. The journal is still advanced one
    /// phase at a time, so a failed transfer or acquisition can be retried
    /// without repeating completed snapshot writes.
    pub async fn apply_with_snapshots<SS>(
        &self,
        plan: ShardMigrationPlan,
        snapshots: &[ShardMigrationSnapshot],
        snapshot_store: &SS,
    ) -> ActorResult<(ShardMigrationPlan, Vec<ShardMigrationSnapshot>)>
    where
        SS: ShardMigrationSnapshotStore + ?Sized,
    {
        let mut current = plan;
        current.validate()?;
        if let Some(persisted) = self.store.load(&current.family).await? {
            if persisted != current {
                return Err(error("stale shard migration plan supplied to controller"));
            }
        } else {
            self.store.save(&current).await?;
        }

        let mut acquired = Vec::new();
        while !current.phase.is_terminal() {
            if current.phase == ShardMigrationPhase::Transfer {
                self.transfer_snapshots(&current, snapshots, snapshot_store)
                    .await?;
            } else if current.phase == ShardMigrationPhase::Acquire {
                acquired = self
                    .acquire_snapshots(&current, snapshots, snapshot_store)
                    .await?;
            }
            let next = self.router.apply_layout_migration(current.clone()).await?;
            self.store.compare_and_save(&current, &next).await?;
            current = next;
        }
        Ok((current, acquired))
    }

    pub async fn resume(&self) -> ActorResult<ShardMigrationPlan> {
        let family = self.router.name().to_owned();
        let plan = self
            .store
            .load(&family)
            .await?
            .ok_or_else(|| error("no persisted shard migration plan"))?;
        let current = self.router.partition_layout();
        if current == plan.target {
            if matches!(
                plan.phase,
                ShardMigrationPhase::Prepare
                    | ShardMigrationPhase::Drain
                    | ShardMigrationPhase::Transfer
            ) {
                return Err(error(
                    "persisted shard migration reached target before acquire",
                ));
            }
            return self.apply(plan).await;
        }
        if current != plan.source {
            return Err(error(
                "persisted shard migration has an unknown current layout",
            ));
        }
        self.apply(plan).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn layouts() -> (PartitionLayout, PartitionLayout) {
        let source = PartitionLayout::partitioned("orders", 4);
        let mut target = source.clone();
        target.revision = 2;
        (source, target)
    }

    #[test]
    fn migration_is_strictly_monotonic_and_serializable() {
        let (source, target) = layouts();
        let mut plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        for phase in [
            ShardMigrationPhase::Drain,
            ShardMigrationPhase::Transfer,
            ShardMigrationPhase::Acquire,
            ShardMigrationPhase::Commit,
            ShardMigrationPhase::Complete,
        ] {
            assert_eq!(plan.advance().unwrap(), phase);
        }
        assert!(plan.advance().is_err());
        let json = serde_json::to_string(&plan).unwrap();
        assert_eq!(
            serde_json::from_str::<ShardMigrationPlan>(&json).unwrap(),
            plan
        );
    }

    #[test]
    fn migration_rejects_authority_changes_and_backward_cursors() {
        let (source, mut target) = layouts();
        target.authority_group_map = vec!["other".into(); 4];
        assert!(ShardMigrationPlan::new("orders", source.clone(), target).is_err());
        let mut plan = ShardMigrationPlan::new("orders", source, layouts().1).unwrap();
        plan.advance().unwrap();
        plan.advance().unwrap();
        plan.set_key_cursor("key-2").unwrap();
        assert!(plan.set_key_cursor("key-1").is_err());
        assert!(plan.abort().is_ok());
        assert!(plan.advance().is_err());
    }

    #[tokio::test]
    async fn file_store_is_atomic_and_validates_family() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationStore::new(root.path());
        let (source, target) = layouts();
        let plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        store.save(&plan).await.unwrap();
        assert_eq!(store.load("orders").await.unwrap(), Some(plan));
        assert!(store.load("../orders").await.is_err());
        let path = root.path().join("orders.migration.json");
        let mut bytes = tokio::fs::read(path).await.unwrap();
        bytes.extend_from_slice(b"broken");
        tokio::fs::write(root.path().join("orders.migration.json"), bytes)
            .await
            .unwrap();
        assert!(store.load("orders").await.is_err());
    }

    #[tokio::test]
    async fn file_store_compare_and_save_rejects_stale_controller() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationStore::new(root.path());
        let (source, target) = layouts();
        let plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        store.save(&plan).await.unwrap();

        let mut next = plan.clone();
        next.advance().unwrap();
        store.compare_and_save(&plan, &next).await.unwrap();

        let mut stale_next = plan.clone();
        stale_next.advance().unwrap();
        let error = store
            .compare_and_save(&plan, &stale_next)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("stale shard migration journal"));
        assert_eq!(store.load("orders").await.unwrap(), Some(next));
    }

    #[test]
    fn migration_snapshot_is_content_addressed_and_validated() {
        let snapshot =
            ShardMigrationSnapshot::new("orders", "order/42", 7, 3, 2, b"state".to_vec()).unwrap();
        assert_eq!(snapshot.payload_sha256.len(), 64);
        assert!(snapshot.validate().is_ok());

        let mut corrupted = snapshot.clone();
        corrupted.payload[0] = b'X';
        assert!(corrupted.validate().is_err());
        assert!(ShardMigrationSnapshot::new("../orders", "key", 1, 1, 1, Vec::new(),).is_err());
    }

    #[test]
    fn migration_snapshot_batch_matches_target_layout_and_rejects_duplicates() {
        let (source, target) = layouts();
        let plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        let snapshots = vec![
            ShardMigrationSnapshot::new("orders", "order/1", 1, 1, 2, b"one".to_vec()).unwrap(),
            ShardMigrationSnapshot::new("orders", "order/2", 1, 1, 2, b"two".to_vec()).unwrap(),
        ];
        assert!(validate_snapshot_batch(&plan, &snapshots).is_ok());

        let mut duplicate = snapshots.clone();
        duplicate.push(snapshots[0].clone());
        assert!(validate_snapshot_batch(&plan, &duplicate).is_err());

        let wrong_layout =
            ShardMigrationSnapshot::new("orders", "order/3", 1, 1, 3, b"three".to_vec()).unwrap();
        assert!(validate_snapshot_batch(&plan, &[wrong_layout]).is_err());
    }

    #[tokio::test]
    async fn snapshot_store_transfer_is_idempotent_and_monotonic() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationSnapshotStore::new(root.path());
        let snapshot =
            ShardMigrationSnapshot::new("orders", "order/42", 7, 3, 2, b"state".to_vec()).unwrap();
        store.transfer(&snapshot).await.unwrap();
        store.transfer(&snapshot).await.unwrap();
        assert_eq!(
            store.acquire("orders", "order/42", 2).await.unwrap(),
            snapshot
        );

        let older =
            ShardMigrationSnapshot::new("orders", "order/42", 7, 2, 2, b"older".to_vec()).unwrap();
        assert!(store.transfer(&older).await.is_err());

        let conflicting =
            ShardMigrationSnapshot::new("orders", "order/42", 7, 3, 2, b"other".to_vec()).unwrap();
        assert!(store.transfer(&conflicting).await.is_err());

        let newer =
            ShardMigrationSnapshot::new("orders", "order/42", 8, 4, 2, b"newer".to_vec()).unwrap();
        store.transfer(&newer).await.unwrap();
        assert_eq!(store.acquire("orders", "order/42", 2).await.unwrap(), newer);
    }

    #[tokio::test]
    async fn snapshot_store_batch_preserves_order_and_retries_idempotently() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationSnapshotStore::new(root.path());
        let snapshots = vec![
            ShardMigrationSnapshot::new("orders", "order/2", 1, 2, 2, b"two".to_vec()).unwrap(),
            ShardMigrationSnapshot::new("orders", "order/1", 1, 1, 2, b"one".to_vec()).unwrap(),
        ];
        store.transfer_batch(&snapshots).await.unwrap();
        store.transfer_batch(&snapshots).await.unwrap();
        let keys = snapshots
            .iter()
            .map(|snapshot| snapshot.key.clone())
            .collect::<Vec<_>>();
        let acquired = store.acquire_batch("orders", &keys, 2).await.unwrap();
        assert_eq!(acquired, snapshots);
    }

    #[tokio::test]
    async fn snapshot_store_rejects_layout_mismatch_and_corrupt_files() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationSnapshotStore::new(root.path());
        let snapshot =
            ShardMigrationSnapshot::new("orders", "order-1", 1, 1, 9, b"state".to_vec()).unwrap();
        store.transfer(&snapshot).await.unwrap();
        assert!(store.acquire("orders", "order-1", 8).await.is_err());

        let path = root.path().join(format!(
            "orders.snapshot.{}.json",
            digest_snapshot_key("order-1")
        ));
        tokio::fs::write(path, b"broken").await.unwrap();
        assert!(store.acquire("orders", "order-1", 9).await.is_err());
    }

    #[tokio::test]
    async fn file_store_reclaims_dead_process_lock_by_atomic_rename() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationStore::new(root.path())
            .with_lock_policy(Duration::from_millis(50), Duration::from_millis(0));
        let (source, target) = layouts();
        let plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        let lock_path = store.lock_path("orders").unwrap();
        let stale = FileMigrationLockRecord {
            owner_pid: u32::MAX,
            token: "dead-process".into(),
            created_unix_ms: 0,
        };
        std::fs::write(&lock_path, serde_json::to_vec(&stale).unwrap()).unwrap();

        store.save(&plan).await.unwrap();
        assert!(!lock_path.exists());
        assert_eq!(store.load("orders").await.unwrap(), Some(plan));
    }

    #[tokio::test]
    async fn file_store_serializes_across_processes() {
        const CHILD_ENV: &str = "PARROT_MIGRATION_LOCK_CHILD";
        const ROOT_ENV: &str = "PARROT_MIGRATION_LOCK_ROOT";
        if std::env::var_os(CHILD_ENV).is_some() {
            let root = std::env::var_os(ROOT_ENV).expect("lock test root");
            let store = FileShardMigrationStore::new(root)
                .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
            let _lock = store.acquire_lock("orders").await.unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sharding::migration::tests::file_store_serializes_across_processes",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env(ROOT_ENV, root.path())
            .spawn()
            .unwrap();
        let lock_path = FileShardMigrationStore::new(root.path())
            .lock_path("orders")
            .unwrap();
        let started = std::time::Instant::now();
        while read_migration_lock(&lock_path).is_none() {
            assert!(started.elapsed() < Duration::from_secs(2));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let (source, target) = layouts();
        let plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        let store = FileShardMigrationStore::new(root.path())
            .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
        let write_started = std::time::Instant::now();
        store.save(&plan).await.unwrap();
        assert!(write_started.elapsed() >= Duration::from_millis(150));
        assert!(child.wait_with_output().unwrap().status.success());
        assert_eq!(store.load("orders").await.unwrap(), Some(plan));
    }
}
