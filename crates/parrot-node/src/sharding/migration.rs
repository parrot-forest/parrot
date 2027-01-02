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
    collections::{HashMap, HashSet},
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
    /// Ordered snapshot manifest bound before leaving Prepare. Old journals
    /// without a manifest are ordinary layout-only migrations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_manifest: Option<[u8; 32]>,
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
            snapshot_manifest: None,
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
        self.bump_revision()?;
        self.phase = next;
        Ok(next)
    }

    pub fn abort(&mut self) -> ActorResult<()> {
        if !matches!(
            self.phase,
            ShardMigrationPhase::Prepare
                | ShardMigrationPhase::Drain
                | ShardMigrationPhase::Transfer
        ) {
            return Err(error(
                "cannot abort a terminal migration or an uncertain cutover",
            ));
        }
        self.bump_revision()?;
        self.phase = ShardMigrationPhase::Aborted;
        Ok(())
    }

    pub fn reset_for_retry(&mut self) -> ActorResult<()> {
        if self.phase.is_terminal()
            || matches!(
                self.phase,
                ShardMigrationPhase::Acquire | ShardMigrationPhase::Commit
            )
        {
            return Err(error(
                "cannot reset a terminal migration or an uncertain cutover",
            ));
        }
        self.bump_revision()?;
        self.phase = ShardMigrationPhase::Prepare;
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
        self.bump_revision()?;
        self.key_cursor = Some(cursor);
        Ok(())
    }

    fn bind_snapshots(&mut self, manifest: [u8; 32]) -> ActorResult<()> {
        if self.phase != ShardMigrationPhase::Prepare || self.snapshot_manifest.is_some() {
            return Err(error("snapshot manifest must be bound during preparation"));
        }
        self.bump_revision()?;
        self.snapshot_manifest = Some(manifest);
        Ok(())
    }

    pub(super) fn check_successor(&self, next: &Self) -> ActorResult<()> {
        self.validate()?;
        let mut candidate = self.clone();
        if next.snapshot_manifest != self.snapshot_manifest {
            candidate.bind_snapshots(
                next.snapshot_manifest
                    .ok_or_else(|| error("cannot remove snapshot manifest"))?,
            )?;
        } else if next.phase == ShardMigrationPhase::Aborted {
            candidate.abort()?;
        } else if next.phase == ShardMigrationPhase::Prepare {
            candidate.reset_for_retry()?;
        } else if next.key_cursor != self.key_cursor {
            candidate.set_key_cursor(
                next.key_cursor
                    .as_deref()
                    .ok_or_else(|| error("cannot remove key cursor"))?,
            )?;
        } else {
            candidate.advance()?;
        }
        if candidate != *next {
            return Err(error("invalid shard migration journal transition"));
        }
        Ok(())
    }

    pub(super) fn check_initial(&self, previous: Option<&Self>) -> ActorResult<()> {
        self.validate()?;
        if self.phase != ShardMigrationPhase::Prepare
            || self.plan_revision != 0
            || self.key_cursor.is_some()
        {
            return Err(error("new shard migration must start at Prepare"));
        }
        if let Some(old) = previous {
            let layout = match old.phase {
                ShardMigrationPhase::Complete => &old.target,
                ShardMigrationPhase::Aborted => &old.source,
                _ => return Err(error("another shard migration is still active")),
            };
            if self.source != *layout || self.family != old.family || self.plan_id == old.plan_id {
                return Err(error(
                    "new shard migration does not follow previous journal",
                ));
            }
        }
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

    /// Read a snapshot when one exists. Implementations that do not expose an
    /// optional read keep the compatibility default and simply report no
    /// restored state. This is used by managed memory entities during cold
    /// activation and never turns a missing snapshot into an activation error.
    async fn acquire_optional(
        &self,
        _family: &str,
        _key: &str,
        _target_layout_revision: u64,
    ) -> ActorResult<Option<ShardMigrationSnapshot>> {
        Ok(None)
    }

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

/// A versioned, durable TELL accepted while a managed entity is quiescing.
/// ASK requests are intentionally excluded because their caller-side reply
/// cannot survive a process interruption. The operation identity is stable
/// across retries and the sequence is assigned by the store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardInputRecord {
    pub family: String,
    pub key: String,
    pub operation_id: String,
    pub sequence: u64,
    pub layout_revision: u64,
    pub type_key: String,
    pub payload: Vec<u8>,
    pub payload_sha256: String,
}

/// The durable state of an accepted managed TELL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardInputReceiptState {
    Pending,
    Completed,
}

/// A queryable receipt for a managed TELL.  A missing receipt is deliberately
/// distinct from either state because completed receipts are bounded by the
/// configured retention window.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardInputReceipt {
    pub record: ShardInputRecord,
    pub state: ShardInputReceiptState,
}

impl ShardInputRecord {
    pub fn new(
        family: impl Into<String>,
        key: impl Into<String>,
        operation_id: impl Into<String>,
        layout_revision: u64,
        type_key: impl Into<String>,
        payload: Vec<u8>,
    ) -> ActorResult<Self> {
        let mut record = Self {
            family: family.into(),
            key: key.into(),
            operation_id: operation_id.into(),
            sequence: 0,
            layout_revision,
            type_key: type_key.into(),
            payload,
            payload_sha256: String::new(),
        };
        record.payload_sha256 = digest_snapshot_payload(&record.payload);
        record.validate()?;
        Ok(record)
    }

    pub fn validate(&self) -> ActorResult<()> {
        if !segment(&self.family, 64)
            || !valid_snapshot_key(&self.key)
            || self.operation_id.is_empty()
            || self.operation_id.len() > 128
            || self.operation_id.chars().any(char::is_control)
            || self.sequence == u64::MAX
            || self.layout_revision == 0
            || self.type_key.is_empty()
            || self.type_key.len() > 256
            || self.type_key.chars().any(char::is_control)
            || self.payload_sha256.len() != 64
            || !self
                .payload_sha256
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
            || self.payload_sha256 != digest_snapshot_payload(&self.payload)
        {
            return Err(error("invalid shard input record"));
        }
        Ok(())
    }
}

/// Admission limits for durable inputs staged during entity retirement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShardInputLimits {
    pub max_pending_items: usize,
    pub max_pending_bytes: usize,
    pub max_record_bytes: usize,
    pub max_completed_receipts: usize,
}

impl Default for ShardInputLimits {
    fn default() -> Self {
        Self {
            max_pending_items: 32,
            max_pending_bytes: 256 * 1024,
            max_record_bytes: 16 * 1024 * 1024,
            max_completed_receipts: 1024,
        }
    }
}

impl ShardInputLimits {
    /// Decode TOML and apply the same admission checks used by installation.
    pub fn from_toml(source: &str) -> ActorResult<Self> {
        let limits: Self = toml::from_str(source)
            .map_err(|e| error(format!("invalid shard input limits TOML: {e}")))?;
        limits.validate()?;
        Ok(limits)
    }

    /// Decode JSON and apply the same admission checks used by installation.
    pub fn from_json(source: &str) -> ActorResult<Self> {
        let limits: Self = serde_json::from_str(source)
            .map_err(|e| error(format!("invalid shard input limits JSON: {e}")))?;
        limits.validate()?;
        Ok(limits)
    }

    /// Serialize a validated input budget as JSON.
    pub fn to_json(&self) -> ActorResult<String> {
        self.validate()?;
        serde_json::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard input limits JSON: {e}")))
    }

    /// Serialize a validated input budget as TOML.
    pub fn to_toml(&self) -> ActorResult<String> {
        self.validate()?;
        toml::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard input limits TOML: {e}")))
    }

    pub fn validate(self) -> ActorResult<()> {
        if self.max_pending_items == 0
            || self.max_pending_bytes == 0
            || self.max_record_bytes == 0
            || self.max_completed_receipts == 0
            || self.max_record_bytes > MAX_SHARD_MIGRATION_SNAPSHOT_BYTES
        {
            return Err(error("invalid shard input limits"));
        }
        Ok(())
    }
}

#[cfg(feature = "scheme")]
impl ShardInputLimits {
    /// Decode a declarative Scheme association list without evaluating code.
    pub fn from_sexp(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::parse_portable_sexpr(source)
            .map_err(|e| error(format!("invalid shard input limits datum: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    /// Evaluate a pure Scheme expression with the shared L1 configuration
    /// template and decode its resulting association list.
    pub fn from_scheme(source: &str) -> ActorResult<Self> {
        let datum = parrot_scheme::ConfigLoader::load_l1_datum(source)
            .map_err(|e| error(format!("invalid shard input limits expression: {e}")))?;
        Self::from_scheme_datum(&datum)
    }

    pub fn from_scheme_datum(datum: &parrot_scheme::Datum) -> ActorResult<Self> {
        use crate::sharding::policy::scheme::{fields, unsigned};

        let mut limits = Self::default();
        for (name, value) in fields(datum)? {
            let target = match name.as_str() {
                "max_pending_items" => &mut limits.max_pending_items,
                "max_pending_bytes" => &mut limits.max_pending_bytes,
                "max_record_bytes" => &mut limits.max_record_bytes,
                "max_completed_receipts" => &mut limits.max_completed_receipts,
                _ => return Err(error(format!("unknown shard input limits field {name}"))),
            };
            *target = usize::try_from(unsigned(value, &name)?)
                .map_err(|_| error(format!("shard input limits field {name} overflows usize")))?;
        }
        limits.validate()?;
        Ok(limits)
    }

    /// Serialize a validated input budget as a portable Scheme alist.
    pub fn to_sexp(&self) -> ActorResult<String> {
        self.validate()?;
        Ok(format!(
            "((max-pending-items . {}) (max-pending-bytes . {}) (max-record-bytes . {}) (max-completed-receipts . {}))",
            self.max_pending_items,
            self.max_pending_bytes,
            self.max_record_bytes,
            self.max_completed_receipts
        ))
    }
}

/// Durable staging boundary for TELLs accepted while an entity is draining.
#[async_trait::async_trait]
pub trait ShardInputStore: Send + Sync {
    async fn append(&self, record: ShardInputRecord) -> ActorResult<ShardInputRecord>;
    async fn pending(&self, family: &str, key: &str) -> ActorResult<Vec<ShardInputRecord>>;
    async fn ack(&self, family: &str, key: &str, operation_id: &str) -> ActorResult<()>;

    /// Resolve a previously accepted operation to its pending or completed
    /// receipt.  Backends that cannot provide a durable lookup must reject the
    /// query explicitly rather than silently reporting an unknown operation.
    async fn lookup(
        &self,
        _family: &str,
        _key: &str,
        _operation_id: &str,
    ) -> ActorResult<Option<ShardInputReceipt>> {
        Err(error(
            "shard input receipt lookup is not supported by this backend",
        ))
    }
}

/// Build a fenced input store for the exact generation that is being
/// activated. A single store instance must not be shared across entity keys
/// when its backend carries an ownership ticket.
pub type ShardInputStoreFactory =
    Arc<dyn Fn(&super::ShardEntity) -> ActorResult<Arc<dyn ShardInputStore>> + Send + Sync>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileShardInputState {
    version: u32,
    family: String,
    key: String,
    next_sequence: u64,
    pending: Vec<ShardInputRecord>,
    completed: Vec<ShardInputRecord>,
}

/// Single-host reference implementation for durable entity input staging.
/// The same fsync+rename and family lock used by migration snapshots are used
/// here. Production deployments can replace this with a transactional service
/// without changing the router's replay contract.
#[derive(Clone, Debug)]
pub struct FileShardInputStore {
    journal: FileShardMigrationStore,
    limits: ShardInputLimits,
}

/// Bounded in-process staging backend for managed TELLs.
///
/// This backend deliberately has no restart or cross-process guarantees. It
/// is useful for lightweight memory entities and conformance tests while
/// preserving the same admission, idempotency, sequence and receipt contract
/// as [`FileShardInputStore`]. Production handoff must use a durable backend.
#[derive(Clone)]
pub struct MemoryShardInputStore {
    state: Arc<Mutex<HashMap<(String, String), FileShardInputState>>>,
    limits: ShardInputLimits,
}

impl MemoryShardInputStore {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(HashMap::new())),
            limits: ShardInputLimits::default(),
        }
    }

    pub fn with_limits(mut self, limits: ShardInputLimits) -> ActorResult<Self> {
        limits.validate()?;
        self.limits = limits;
        Ok(self)
    }

    fn identity(family: &str, key: &str) -> ActorResult<(String, String)> {
        if !segment(family, 64) || !valid_snapshot_key(key) {
            return Err(error("invalid shard input identity"));
        }
        Ok((family.to_owned(), key.to_owned()))
    }
}

impl Default for MemoryShardInputStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl ShardInputStore for MemoryShardInputStore {
    async fn append(&self, mut record: ShardInputRecord) -> ActorResult<ShardInputRecord> {
        record.validate()?;
        self.limits.validate()?;
        if record.payload.len() > self.limits.max_record_bytes {
            return Err(error("shard input payload exceeds record budget"));
        }
        let identity = Self::identity(&record.family, &record.key)?;
        let mut state = self.state.lock().await;
        let entry = state
            .entry(identity)
            .or_insert_with(|| FileShardInputState {
                version: 1,
                family: record.family.clone(),
                key: record.key.clone(),
                next_sequence: 1,
                pending: Vec::new(),
                completed: Vec::new(),
            });
        if let Some(existing) = entry
            .pending
            .iter()
            .chain(&entry.completed)
            .find(|existing| existing.operation_id == record.operation_id)
        {
            if existing.layout_revision != record.layout_revision
                || existing.type_key != record.type_key
                || existing.payload_sha256 != record.payload_sha256
                || existing.payload != record.payload
            {
                return Err(error("conflicting shard input operation"));
            }
            return Ok(existing.clone());
        }
        if entry.pending.len() >= self.limits.max_pending_items {
            return Err(error("shard input pending item budget exceeded"));
        }
        let used = entry
            .pending
            .iter()
            .map(|item| item.payload.len())
            .try_fold(record.payload.len(), usize::checked_add)
            .ok_or_else(|| error("shard input pending byte budget overflow"))?;
        if used > self.limits.max_pending_bytes {
            return Err(error("shard input pending byte budget exceeded"));
        }
        record.sequence = entry.next_sequence;
        entry.next_sequence = entry
            .next_sequence
            .checked_add(1)
            .ok_or_else(|| error("shard input sequence overflow"))?;
        entry.pending.push(record.clone());
        Ok(record)
    }

    async fn pending(&self, family: &str, key: &str) -> ActorResult<Vec<ShardInputRecord>> {
        let identity = Self::identity(family, key)?;
        Ok(self
            .state
            .lock()
            .await
            .get(&identity)
            .map(|state| state.pending.clone())
            .unwrap_or_default())
    }

    async fn ack(&self, family: &str, key: &str, operation_id: &str) -> ActorResult<()> {
        let identity = Self::identity(family, key)?;
        if operation_id.is_empty() || operation_id.len() > 128 {
            return Err(error("invalid shard input operation id"));
        }
        let mut state = self.state.lock().await;
        let Some(entry) = state.get_mut(&identity) else {
            return Ok(());
        };
        let Some(position) = entry
            .pending
            .iter()
            .position(|record| record.operation_id == operation_id)
        else {
            return Ok(());
        };
        let record = entry.pending.remove(position);
        if entry.completed.len() == self.limits.max_completed_receipts {
            entry.completed.remove(0);
        }
        entry.completed.push(record);
        Ok(())
    }

    async fn lookup(
        &self,
        family: &str,
        key: &str,
        operation_id: &str,
    ) -> ActorResult<Option<ShardInputReceipt>> {
        let identity = Self::identity(family, key)?;
        if operation_id.is_empty() || operation_id.len() > 128 {
            return Err(error("invalid shard input operation id"));
        }
        let state = self.state.lock().await;
        let Some(entry) = state.get(&identity) else {
            return Ok(None);
        };
        if let Some(record) = entry
            .pending
            .iter()
            .find(|record| record.operation_id == operation_id)
        {
            return Ok(Some(ShardInputReceipt {
                record: record.clone(),
                state: ShardInputReceiptState::Pending,
            }));
        }
        Ok(entry
            .completed
            .iter()
            .find(|record| record.operation_id == operation_id)
            .cloned()
            .map(|record| ShardInputReceipt {
                record,
                state: ShardInputReceiptState::Completed,
            }))
    }
}

impl FileShardInputStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            journal: FileShardMigrationStore::new(root),
            limits: ShardInputLimits::default(),
        }
    }

    /// Configure the same-host lease used by input append and acknowledgement.
    /// A stale lease is reclaimed only after its owner process is gone and this
    /// duration has elapsed.
    pub fn with_lock_policy(mut self, lock_wait: Duration, stale_lock_after: Duration) -> Self {
        self.journal = self.journal.with_lock_policy(lock_wait, stale_lock_after);
        self
    }

    pub fn with_limits(mut self, limits: ShardInputLimits) -> ActorResult<Self> {
        limits.validate()?;
        self.limits = limits;
        Ok(self)
    }

    fn path(&self, family: &str, key: &str) -> ActorResult<PathBuf> {
        if !segment(family, 64) || !valid_snapshot_key(key) {
            return Err(error("invalid shard input identity"));
        }
        Ok(self
            .journal
            .root
            .join(format!("{family}.input.{}.json", digest_snapshot_key(key))))
    }

    async fn load_unlocked(
        &self,
        family: &str,
        key: &str,
    ) -> ActorResult<Option<FileShardInputState>> {
        let path = self.path(family, key)?;
        let bytes = match tokio::fs::read(path).await {
            Ok(bytes) => bytes,
            Err(io_error) if io_error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(io_error) => return Err(error(format!("read shard input state: {io_error}"))),
        };
        let state: FileShardInputState = serde_json::from_slice(&bytes)
            .map_err(|e| error(format!("decode shard input state: {e}")))?;
        if state.version != 1 || state.family != family || state.key != key {
            return Err(error("shard input state identity mismatch"));
        }
        for record in state.pending.iter().chain(&state.completed) {
            record.validate()?;
            if record.family != family || record.key != key {
                return Err(error("shard input record identity mismatch"));
            }
        }
        Ok(Some(state))
    }

    async fn save_unlocked(&self, state: &FileShardInputState) -> ActorResult<()> {
        let path = self.path(&state.family, &state.key)?;
        let bytes = serde_json::to_vec_pretty(state)
            .map_err(|e| error(format!("encode shard input state: {e}")))?;
        FileShardMigrationStore::atomic_write(&path, &bytes).await
    }
}

#[async_trait::async_trait]
impl ShardInputStore for FileShardInputStore {
    async fn append(&self, mut record: ShardInputRecord) -> ActorResult<ShardInputRecord> {
        record.validate()?;
        self.limits.validate()?;
        if record.payload.len() > self.limits.max_record_bytes {
            return Err(error("shard input payload exceeds record budget"));
        }
        let _gate = self.journal.gate.lock().await;
        let _lock = self.journal.acquire_lock(&record.family).await?;
        let mut state = self
            .load_unlocked(&record.family, &record.key)
            .await?
            .unwrap_or(FileShardInputState {
                version: 1,
                family: record.family.clone(),
                key: record.key.clone(),
                next_sequence: 1,
                pending: Vec::new(),
                completed: Vec::new(),
            });
        if let Some(existing) = state
            .pending
            .iter()
            .chain(&state.completed)
            .find(|existing| existing.operation_id == record.operation_id)
        {
            if existing.layout_revision != record.layout_revision
                || existing.type_key != record.type_key
                || existing.payload_sha256 != record.payload_sha256
                || existing.payload != record.payload
            {
                return Err(error("conflicting shard input operation"));
            }
            return Ok(existing.clone());
        }
        if state.pending.len() >= self.limits.max_pending_items {
            return Err(error("shard input pending item budget exceeded"));
        }
        let used = state
            .pending
            .iter()
            .map(|item| item.payload.len())
            .try_fold(record.payload.len(), usize::checked_add)
            .ok_or_else(|| error("shard input pending byte budget overflow"))?;
        if used > self.limits.max_pending_bytes {
            return Err(error("shard input pending byte budget exceeded"));
        }
        record.sequence = state.next_sequence;
        state.next_sequence = state
            .next_sequence
            .checked_add(1)
            .ok_or_else(|| error("shard input sequence overflow"))?;
        state.pending.push(record.clone());
        self.save_unlocked(&state).await?;
        Ok(record)
    }

    async fn pending(&self, family: &str, key: &str) -> ActorResult<Vec<ShardInputRecord>> {
        // Reads participate in the same family lease as append/ack. Atomic
        // replacement prevents torn JSON, while the lease prevents a recovery
        // pass from observing a writer between its state read and replacement.
        let _gate = self.journal.gate.lock().await;
        let _lock = self.journal.acquire_lock(family).await?;
        let Some(state) = self.load_unlocked(family, key).await? else {
            return Ok(Vec::new());
        };
        Ok(state.pending)
    }

    async fn ack(&self, family: &str, key: &str, operation_id: &str) -> ActorResult<()> {
        let _gate = self.journal.gate.lock().await;
        let _lock = self.journal.acquire_lock(family).await?;
        let Some(mut state) = self.load_unlocked(family, key).await? else {
            return Ok(());
        };
        let Some(position) = state
            .pending
            .iter()
            .position(|record| record.operation_id == operation_id)
        else {
            return Ok(());
        };
        let record = state.pending.remove(position);
        if state.completed.len() == self.limits.max_completed_receipts {
            state.completed.remove(0);
        }
        state.completed.push(record);
        self.save_unlocked(&state).await
    }

    async fn lookup(
        &self,
        family: &str,
        key: &str,
        operation_id: &str,
    ) -> ActorResult<Option<ShardInputReceipt>> {
        if operation_id.is_empty() || operation_id.len() > 128 {
            return Err(error("invalid shard input operation id"));
        }
        let _gate = self.journal.gate.lock().await;
        let _lock = self.journal.acquire_lock(family).await?;
        let Some(state) = self.load_unlocked(family, key).await? else {
            return Ok(None);
        };
        if let Some(record) = state
            .pending
            .iter()
            .find(|record| record.operation_id == operation_id)
        {
            return Ok(Some(ShardInputReceipt {
                record: record.clone(),
                state: ShardInputReceiptState::Pending,
            }));
        }
        Ok(state
            .completed
            .iter()
            .find(|record| record.operation_id == operation_id)
            .cloned()
            .map(|record| ShardInputReceipt {
                record,
                state: ShardInputReceiptState::Completed,
            }))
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
    if let Some(expected) = plan.snapshot_manifest {
        if snapshot_manifest(snapshots) != expected {
            return Err(error("shard migration snapshot manifest mismatch"));
        }
    }
    Ok(())
}

pub(super) fn snapshot_manifest(snapshots: &[ShardMigrationSnapshot]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"parrot-shard-snapshots-v1");
    hash.update((snapshots.len() as u64).to_be_bytes());
    for snapshot in snapshots {
        for key in [&snapshot.family, &snapshot.key] {
            hash.update((key.len() as u64).to_be_bytes());
            hash.update(key.as_bytes());
        }
        hash.update(snapshot.source_generation.to_be_bytes());
        hash.update(snapshot.state_revision.to_be_bytes());
        hash.update(snapshot.layout_revision.to_be_bytes());
        hash.update(snapshot.payload_sha256.as_bytes());
    }
    hash.finalize().into()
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
        let _gate = self.journal.gate.lock().await;
        let _lock = self.journal.acquire_lock(family).await?;
        let snapshot = self
            .load_unlocked(family, key)
            .await?
            .ok_or_else(|| error("missing shard migration snapshot"))?;
        if snapshot.layout_revision != target_layout_revision {
            return Err(error("shard migration snapshot layout revision mismatch"));
        }
        Ok(snapshot)
    }

    async fn acquire_optional(
        &self,
        family: &str,
        key: &str,
        target_layout_revision: u64,
    ) -> ActorResult<Option<ShardMigrationSnapshot>> {
        if target_layout_revision == 0 {
            return Err(error("invalid target shard migration layout revision"));
        }
        let _gate = self.journal.gate.lock().await;
        let _lock = self.journal.acquire_lock(family).await?;
        let Some(snapshot) = self.load_unlocked(family, key).await? else {
            return Ok(None);
        };
        if snapshot.layout_revision != target_layout_revision {
            return Err(error("shard migration snapshot layout revision mismatch"));
        }
        Ok(Some(snapshot))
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

    /// Install a new plan without replacing an active one. Multi-writer
    /// backends must perform the check and insertion in one transaction.
    async fn create(&self, plan: &ShardMigrationPlan) -> ActorResult<()> {
        let previous = self.load(&plan.family).await?;
        plan.check_initial(previous.as_ref())?;
        self.save(plan).await
    }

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
        expected.check_successor(next)?;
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
            // The file contents are durable before the rename. On POSIX the
            // parent directory also needs syncing so a crash cannot lose the
            // new directory entry while retaining the old pathname.
            #[cfg(unix)]
            {
                let directory = tokio::fs::File::open(parent)
                    .await
                    .map_err(|e| error(format!("open migration journal directory: {e}")))?;
                directory
                    .sync_all()
                    .await
                    .map_err(|e| error(format!("sync migration journal directory: {e}")))?;
            }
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
        // The lock precedes the first atomic write on a new store.
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| error(format!("create migration lock directory: {e}")))?;
        }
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

    async fn load_unlocked(&self, family: &str) -> ActorResult<Option<ShardMigrationPlan>> {
        let path = self.path(family)?;
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(io_error) if io_error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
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
}

#[async_trait::async_trait]
impl ShardMigrationStore for FileShardMigrationStore {
    async fn load(&self, family: &str) -> ActorResult<Option<ShardMigrationPlan>> {
        // Reads use the same gate and family lease as writes so a controller
        // cannot observe a journal while another process is replacing it.
        let _gate = self.gate.lock().await;
        let _lock = self.acquire_lock(family).await?;
        self.load_unlocked(family).await
    }

    async fn save(&self, plan: &ShardMigrationPlan) -> ActorResult<()> {
        let _gate = self.gate.lock().await;
        let _lock = self.acquire_lock(&plan.family).await?;
        let previous = self.load_unlocked(&plan.family).await?;
        if previous.as_ref() == Some(plan) {
            return Ok(());
        }
        plan.check_initial(previous.as_ref())?;
        self.save_unlocked(plan).await
    }

    async fn create(&self, plan: &ShardMigrationPlan) -> ActorResult<()> {
        self.save(plan).await
    }

    async fn compare_and_save(
        &self,
        expected: &ShardMigrationPlan,
        next: &ShardMigrationPlan,
    ) -> ActorResult<()> {
        let _gate = self.gate.lock().await;
        let _lock = self.acquire_lock(&expected.family).await?;
        let current = self
            .load_unlocked(&expected.family)
            .await?
            .ok_or_else(|| error("missing shard migration journal for compare-and-save"))?;
        if current != *expected {
            return Err(error("stale shard migration journal compare-and-save"));
        }
        expected.check_successor(next)?;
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
    limiter: Option<super::ShardMigrationLimiter>,
}

impl<S> ShardMigrationController<S>
where
    S: ShardMigrationStore + Clone,
{
    pub fn new(router: super::ShardRouter, store: S) -> Self {
        Self {
            router,
            store,
            limiter: None,
        }
    }

    pub fn with_limiter(mut self, limiter: super::ShardMigrationLimiter) -> Self {
        self.limiter = Some(limiter);
        self
    }

    fn enter(&self) -> ActorResult<Option<tokio::sync::OwnedSemaphorePermit>> {
        self.limiter
            .as_ref()
            .map(super::ShardMigrationLimiter::enter)
            .transpose()
    }

    pub async fn prepare(&self, target: PartitionLayout) -> ActorResult<ShardMigrationPlan> {
        let plan = self.router.prepare_layout_migration(target)?;
        self.store.create(&plan).await?;
        Ok(plan)
    }

    /// Atomically record that this migration requires the supplied snapshots.
    /// Use this entry point if a different controller can resume immediately
    /// after creation, before the first call to apply_with_snapshots.
    pub async fn prepare_with_snapshots(
        &self,
        target: PartitionLayout,
        snapshots: &[ShardMigrationSnapshot],
    ) -> ActorResult<ShardMigrationPlan> {
        let mut plan = self.router.prepare_layout_migration(target)?;
        if let Some(limiter) = &self.limiter {
            limiter.bytes(snapshots)?;
        }
        validate_snapshot_batch(&plan, snapshots)?;
        plan.snapshot_manifest = Some(snapshot_manifest(snapshots));
        self.store.create(&plan).await?;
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
        let _permit = self.enter()?;
        self.transfer_inner(plan, snapshots, snapshot_store).await
    }

    async fn transfer_inner<SS: ShardMigrationSnapshotStore + ?Sized>(
        &self,
        plan: &ShardMigrationPlan,
        snapshots: &[ShardMigrationSnapshot],
        snapshot_store: &SS,
    ) -> ActorResult<()> {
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
        if let Some(limiter) = &self.limiter {
            limiter.charge(snapshots).await?;
        }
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
        let _permit = self.enter()?;
        self.acquire_inner(plan, snapshots, snapshot_store).await
    }

    async fn acquire_inner<SS: ShardMigrationSnapshotStore + ?Sized>(
        &self,
        plan: &ShardMigrationPlan,
        snapshots: &[ShardMigrationSnapshot],
        snapshot_store: &SS,
    ) -> ActorResult<Vec<ShardMigrationSnapshot>> {
        if !matches!(
            plan.phase,
            ShardMigrationPhase::Acquire
                | ShardMigrationPhase::Commit
                | ShardMigrationPhase::Complete
        ) {
            return Err(error("shard migration snapshots require acquire phase"));
        }
        validate_snapshot_batch(plan, snapshots)?;
        if let Some(limiter) = &self.limiter {
            limiter.charge(snapshots).await?;
        }
        let keys = snapshots
            .iter()
            .map(|snapshot| snapshot.key.clone())
            .collect::<Vec<_>>();
        let acquired = snapshot_store
            .acquire_batch(&plan.family, &keys, plan.target.revision)
            .await?;
        if acquired != snapshots {
            return Err(error("snapshot backend returned mismatched acquisition"));
        }
        Ok(acquired)
    }

    async fn check_journal(&self, current: &ShardMigrationPlan) -> ActorResult<()> {
        current.validate()?;
        if current.family != self.router.name() || current.phase == ShardMigrationPhase::Aborted {
            return Err(error("invalid migration plan for this router"));
        }
        let layout = self.router.partition_layout();
        let matches_layout = match current.phase {
            ShardMigrationPhase::Acquire => layout == current.source || layout == current.target,
            ShardMigrationPhase::Commit | ShardMigrationPhase::Complete => layout == current.target,
            _ => layout == current.source,
        };
        if !matches_layout {
            return Err(error(
                "shard migration journal does not match installed layout",
            ));
        }
        if let Some(persisted) = self.store.load(&current.family).await? {
            if persisted != *current {
                return Err(error("stale shard migration plan supplied to controller"));
            }
        } else {
            self.store.create(current).await?;
        }
        Ok(())
    }

    pub async fn apply(&self, plan: ShardMigrationPlan) -> ActorResult<ShardMigrationPlan> {
        let _permit = self.enter()?;
        let mut current = plan;
        if current.snapshot_manifest.is_some() && current.phase != ShardMigrationPhase::Complete {
            return Err(error("snapshot migration requires resume_with_snapshots"));
        }
        self.check_journal(&current).await?;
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
        let _permit = self.enter()?;
        if let Some(limiter) = &self.limiter {
            limiter.bytes(snapshots)?;
        }
        let mut current = plan;
        validate_snapshot_batch(&current, snapshots)?;
        self.check_journal(&current).await?;
        if current.snapshot_manifest.is_none() {
            let mut bound = current.clone();
            bound.bind_snapshots(snapshot_manifest(snapshots))?;
            self.store.compare_and_save(&current, &bound).await?;
            current = bound;
        }

        let mut acquired = if matches!(
            current.phase,
            ShardMigrationPhase::Commit | ShardMigrationPhase::Complete
        ) {
            self.acquire_inner(&current, snapshots, snapshot_store)
                .await?
        } else {
            Vec::new()
        };
        while !current.phase.is_terminal() {
            if current.phase == ShardMigrationPhase::Transfer {
                self.transfer_inner(&current, snapshots, snapshot_store)
                    .await?;
            } else if current.phase == ShardMigrationPhase::Acquire {
                acquired = self
                    .acquire_inner(&current, snapshots, snapshot_store)
                    .await?;
            }
            let next = self
                .router
                .advance_layout_migration(current.clone())
                .await?;
            self.store.compare_and_save(&current, &next).await?;
            current = next;
        }
        Ok((current, acquired))
    }

    async fn persisted_plan(&self) -> ActorResult<ShardMigrationPlan> {
        self.store
            .load(self.router.name())
            .await?
            .ok_or_else(|| error("no persisted shard migration plan"))
    }

    pub async fn resume(&self) -> ActorResult<ShardMigrationPlan> {
        self.apply(self.persisted_plan().await?).await
    }

    /// Resume using the same ordered snapshot batch supplied before interruption.
    pub async fn resume_with_snapshots<SS: ShardMigrationSnapshotStore + ?Sized>(
        &self,
        snapshots: &[ShardMigrationSnapshot],
        snapshot_store: &SS,
    ) -> ActorResult<(ShardMigrationPlan, Vec<ShardMigrationSnapshot>)> {
        self.apply_with_snapshots(self.persisted_plan().await?, snapshots, snapshot_store)
            .await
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

    #[cfg(feature = "scheme")]
    #[test]
    fn shard_input_limits_accept_scheme_and_reject_invalid_fields() {
        let source = "((max-pending-items . 64) (max-pending-bytes . 4096) (max-record-bytes . 8192) (max-completed-receipts . 128))";
        let expected = ShardInputLimits {
            max_pending_items: 64,
            max_pending_bytes: 4096,
            max_record_bytes: 8192,
            max_completed_receipts: 128,
        };
        assert_eq!(ShardInputLimits::from_sexp(source).unwrap(), expected);
        assert_eq!(
            ShardInputLimits::from_scheme("(list (cons 'max-pending-items (* 2 32)))")
                .unwrap()
                .max_pending_items,
            64
        );
        let toml = toml::to_string(&expected).unwrap();
        assert_eq!(ShardInputLimits::from_toml(&toml).unwrap(), expected);
        let json = serde_json::to_string(&expected).unwrap();
        assert_eq!(ShardInputLimits::from_json(&json).unwrap(), expected);
        assert_eq!(
            ShardInputLimits::from_toml(&expected.to_toml().unwrap()).unwrap(),
            expected
        );
        assert_eq!(
            ShardInputLimits::from_json(&expected.to_json().unwrap()).unwrap(),
            expected
        );
        assert_eq!(
            ShardInputLimits::from_sexp(&expected.to_sexp().unwrap()).unwrap(),
            expected
        );
        let partial = ShardInputLimits::from_json("{\"max_pending_items\": 64}").unwrap();
        assert_eq!(partial.max_pending_items, 64);
        assert_eq!(
            partial.max_pending_bytes,
            ShardInputLimits::default().max_pending_bytes
        );
        assert!(ShardInputLimits::from_toml("max_pending_items = 0").is_err());
        assert!(ShardInputLimits::from_json(r#"{"max_pending_items":0}"#).is_err());
        for invalid in [
            "((max-pending-items . 0))",
            "((max-pending-items . -1))",
            "((max-pending-items . 1.5))",
            "((unknown . 1))",
            "((max-pending-items . 1) (max_pending-items . 2))",
        ] {
            assert!(ShardInputLimits::from_sexp(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn migration_manifest_and_cutover_phase_cannot_be_rewritten() {
        let (source, target) = layouts();
        let mut plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        let old = serde_json::to_value(&plan).unwrap();
        assert!(old.get("snapshot_manifest").is_none());
        assert_eq!(
            serde_json::from_value::<ShardMigrationPlan>(old).unwrap(),
            plan
        );
        let a = ShardMigrationSnapshot::new("orders", "a", 1, 1, 2, vec![1]).unwrap();
        let b = ShardMigrationSnapshot::new("orders", "b", 1, 1, 2, vec![2]).unwrap();
        plan.bind_snapshots(snapshot_manifest(&[a.clone(), b.clone()]))
            .unwrap();
        assert!(validate_snapshot_batch(&plan, &[b.clone(), a.clone()]).is_err());
        let mut changed = a;
        changed.state_revision += 1;
        assert!(validate_snapshot_batch(&plan, &[changed, b]).is_err());
        while plan.phase != ShardMigrationPhase::Acquire {
            plan.advance().unwrap();
        }
        plan.plan_revision = u64::MAX;
        let before = plan.clone();
        assert!(plan.reset_for_retry().is_err());
        assert!(plan.abort().is_err());
        assert!(plan.advance().is_err());
        assert_eq!(before, plan);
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
    async fn file_store_load_observes_the_family_lease() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationStore::new(root.path())
            .with_lock_policy(Duration::from_millis(20), Duration::from_secs(60));
        let (source, target) = layouts();
        let plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        store.save(&plan).await.unwrap();

        let lock = store.acquire_lock("orders").await.unwrap();
        assert!(
            store.load("orders").await.is_err(),
            "journal reads must not bypass an active family lease"
        );
        drop(lock);
        assert_eq!(store.load("orders").await.unwrap(), Some(plan));
    }

    #[tokio::test]
    async fn competing_journals_cannot_replace_an_active_plan_or_change_family() {
        let root = tempfile::tempdir().unwrap();
        let first = FileShardMigrationStore::new(root.path());
        let second = FileShardMigrationStore::new(root.path());
        let (source, target) = layouts();
        let a = ShardMigrationPlan::new("orders", source.clone(), target.clone()).unwrap();
        let b = ShardMigrationPlan::new("orders", source, target).unwrap();
        let (one, two) = tokio::join!(first.save(&a), second.save(&b));
        assert_ne!(one.is_ok(), two.is_ok());
        let winner = if one.is_ok() { a } else { b };
        let mut invalid = winner.clone();
        invalid.advance().unwrap();
        invalid.family = "other".into();
        assert!(first.compare_and_save(&winner, &invalid).await.is_err());
        assert!(first.load("other").await.unwrap().is_none());
        invalid.family = winner.family.clone();
        invalid.advance().unwrap();
        assert!(first.compare_and_save(&winner, &invalid).await.is_err());
        assert_eq!(first.load("orders").await.unwrap(), Some(winner));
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
    async fn snapshot_acquire_observes_the_family_lease() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardMigrationSnapshotStore::new(root.path())
            .with_lock_policy(Duration::from_millis(20), Duration::from_secs(60));
        let snapshot =
            ShardMigrationSnapshot::new("orders", "order/42", 7, 3, 2, b"state".to_vec()).unwrap();
        store.transfer(&snapshot).await.unwrap();
        let lock = store.journal.acquire_lock("orders").await.unwrap();
        assert!(
            store.acquire("orders", "order/42", 2).await.is_err(),
            "snapshot acquire must not bypass an active family lease"
        );
        assert!(
            store
                .acquire_optional("orders", "order/42", 2)
                .await
                .is_err(),
            "optional snapshot acquire must not bypass an active family lease"
        );
        drop(lock);
        assert_eq!(
            store.acquire("orders", "order/42", 2).await.unwrap(),
            snapshot
        );
    }

    #[tokio::test]
    async fn file_input_store_is_bounded_idempotent_and_recoverable() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardInputStore::new(root.path())
            .with_limits(ShardInputLimits {
                max_pending_items: 2,
                max_pending_bytes: 64,
                max_record_bytes: 32,
                max_completed_receipts: 2,
            })
            .unwrap();
        let first = ShardInputRecord::new(
            "orders",
            "order-1",
            "op-1",
            1,
            "bin:orders::Increment#v1",
            b"one".to_vec(),
        )
        .unwrap();
        let first = store.append(first.clone()).await.unwrap();
        assert_eq!(first.sequence, 1);
        assert_eq!(store.append(first.clone()).await.unwrap(), first);
        let second = store
            .append(
                ShardInputRecord::new(
                    "orders",
                    "order-1",
                    "op-2",
                    1,
                    "bin:orders::Increment#v1",
                    b"two".to_vec(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(second.sequence, 2);
        assert_eq!(store.pending("orders", "order-1").await.unwrap().len(), 2);
        assert!(store
            .append(
                ShardInputRecord::new(
                    "orders",
                    "order-1",
                    "op-3",
                    1,
                    "bin:orders::Increment#v1",
                    b"three".to_vec(),
                )
                .unwrap(),
            )
            .await
            .is_err());
        store.ack("orders", "order-1", "op-1").await.unwrap();
        let reopened = FileShardInputStore::new(root.path());
        assert_eq!(
            reopened
                .pending("orders", "order-1")
                .await
                .unwrap()
                .into_iter()
                .map(|record| record.operation_id)
                .collect::<Vec<_>>(),
            vec!["op-2"]
        );
        assert_eq!(
            reopened
                .lookup("orders", "order-1", "op-1")
                .await
                .unwrap()
                .unwrap()
                .state,
            ShardInputReceiptState::Completed
        );
        assert_eq!(
            reopened
                .lookup("orders", "order-1", "op-2")
                .await
                .unwrap()
                .unwrap()
                .state,
            ShardInputReceiptState::Pending
        );
        assert!(reopened
            .lookup("orders", "order-1", "missing")
            .await
            .unwrap()
            .is_none());
        assert_eq!(reopened.append(first).await.unwrap().operation_id, "op-1");
    }

    #[tokio::test]
    async fn memory_input_store_preserves_order_idempotency_and_receipts() {
        let store = MemoryShardInputStore::new()
            .with_limits(ShardInputLimits {
                max_pending_items: 2,
                max_pending_bytes: 64,
                max_record_bytes: 32,
                max_completed_receipts: 1,
            })
            .unwrap();
        let record = ShardInputRecord::new(
            "orders",
            "order-1",
            "op-1",
            1,
            "bin:orders::Increment#v1",
            b"one".to_vec(),
        )
        .unwrap();
        let (first, replay) = tokio::join!(store.append(record.clone()), store.append(record));
        let first = first.unwrap();
        assert_eq!(replay.unwrap(), first);
        assert_eq!(first.sequence, 1);

        let second = ShardInputRecord::new(
            "orders",
            "order-1",
            "op-2",
            1,
            "bin:orders::Increment#v1",
            b"two".to_vec(),
        )
        .unwrap();
        assert_eq!(store.append(second).await.unwrap().sequence, 2);
        assert_eq!(store.pending("orders", "order-1").await.unwrap().len(), 2);
        store.ack("orders", "order-1", "op-1").await.unwrap();
        assert_eq!(
            store
                .lookup("orders", "order-1", "op-1")
                .await
                .unwrap()
                .unwrap()
                .state,
            ShardInputReceiptState::Completed
        );
        assert_eq!(
            store
                .lookup("orders", "order-1", "op-2")
                .await
                .unwrap()
                .unwrap()
                .state,
            ShardInputReceiptState::Pending
        );
        assert!(store.pending("../orders", "order-1").await.is_err());
    }

    #[tokio::test]
    async fn memory_input_store_rejects_conflicting_replay_and_pending_overflow() {
        let store = MemoryShardInputStore::new()
            .with_limits(ShardInputLimits {
                max_pending_items: 1,
                max_pending_bytes: 3,
                max_record_bytes: 3,
                max_completed_receipts: 1,
            })
            .unwrap();
        let first = ShardInputRecord::new(
            "orders",
            "order-1",
            "op-1",
            1,
            "bin:orders::Increment#v1",
            b"one".to_vec(),
        )
        .unwrap();
        store.append(first.clone()).await.unwrap();
        let mut conflict = first.clone();
        conflict.payload = b"two".to_vec();
        conflict.payload_sha256 = digest_snapshot_payload(&conflict.payload);
        assert!(store.append(conflict).await.is_err());
        let overflow = ShardInputRecord::new(
            "orders",
            "order-1",
            "op-2",
            1,
            "bin:orders::Increment#v1",
            b"x".to_vec(),
        )
        .unwrap();
        assert!(store.append(overflow).await.is_err());
    }

    #[tokio::test]
    async fn file_input_store_rejects_conflicting_replay_and_corrupt_state() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardInputStore::new(root.path());
        let first = ShardInputRecord::new(
            "orders",
            "order-1",
            "same-op",
            1,
            "bin:orders::Increment#v1",
            b"one".to_vec(),
        )
        .unwrap();
        store.append(first).await.unwrap();
        let conflicting = ShardInputRecord::new(
            "orders",
            "order-1",
            "same-op",
            1,
            "bin:orders::Increment#v1",
            b"different".to_vec(),
        )
        .unwrap();
        assert!(store.append(conflicting).await.is_err());
        let layout_conflict = ShardInputRecord::new(
            "orders",
            "order-1",
            "same-op",
            2,
            "bin:orders::Increment#v1",
            b"one".to_vec(),
        )
        .unwrap();
        assert!(store.append(layout_conflict).await.is_err());
        let path = root.path().join(format!(
            "orders.input.{}.json",
            digest_snapshot_key("order-1")
        ));
        tokio::fs::write(path, b"broken").await.unwrap();
        assert!(store.pending("orders", "order-1").await.is_err());
    }

    #[tokio::test]
    async fn file_input_pending_observes_the_family_lease() {
        let root = tempfile::tempdir().unwrap();
        let store = FileShardInputStore::new(root.path())
            .with_lock_policy(Duration::from_millis(20), Duration::from_secs(60));
        let lock = store.journal.acquire_lock("orders").await.unwrap();
        assert!(
            store.pending("orders", "order-1").await.is_err(),
            "pending must not bypass an active lease"
        );
        drop(lock);
        assert!(store.pending("orders", "order-1").await.unwrap().is_empty());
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

    #[tokio::test]
    async fn file_store_load_waits_for_process_lease() {
        const CHILD_ENV: &str = "PARROT_MIGRATION_LOAD_LOCK_CHILD";
        const ROOT_ENV: &str = "PARROT_MIGRATION_LOAD_LOCK_ROOT";
        if std::env::var_os(CHILD_ENV).is_some() {
            let root = std::env::var_os(ROOT_ENV).expect("load lock test root");
            let store = FileShardMigrationStore::new(root)
                .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
            let _lock = store.acquire_lock("orders").await.unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let (source, target) = layouts();
        let plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        let store = FileShardMigrationStore::new(root.path());
        store.save(&plan).await.unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sharding::migration::tests::file_store_load_waits_for_process_lease",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env(ROOT_ENV, root.path())
            .spawn()
            .unwrap();
        let lock_path = store.lock_path("orders").unwrap();
        let started = std::time::Instant::now();
        while read_migration_lock(&lock_path).is_none() {
            assert!(started.elapsed() < Duration::from_secs(2));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let store = FileShardMigrationStore::new(root.path())
            .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
        let read_started = std::time::Instant::now();
        assert_eq!(store.load("orders").await.unwrap(), Some(plan));
        assert!(read_started.elapsed() >= Duration::from_millis(150));
        assert!(child.wait_with_output().unwrap().status.success());
    }

    #[tokio::test]
    async fn snapshot_acquire_waits_for_process_lease() {
        const CHILD_ENV: &str = "PARROT_MIGRATION_SNAPSHOT_LOAD_LOCK_CHILD";
        const ROOT_ENV: &str = "PARROT_MIGRATION_SNAPSHOT_LOAD_LOCK_ROOT";
        if std::env::var_os(CHILD_ENV).is_some() {
            let root = std::env::var_os(ROOT_ENV).expect("snapshot load lock test root");
            let store = FileShardMigrationSnapshotStore::new(root)
                .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
            let _lock = store.journal.acquire_lock("orders").await.unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let snapshot =
            ShardMigrationSnapshot::new("orders", "order/42", 7, 3, 2, b"state".to_vec()).unwrap();
        let store = FileShardMigrationSnapshotStore::new(root.path());
        store.transfer(&snapshot).await.unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sharding::migration::tests::snapshot_acquire_waits_for_process_lease",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env(ROOT_ENV, root.path())
            .spawn()
            .unwrap();
        let lock_path = store.journal.lock_path("orders").unwrap();
        let started = std::time::Instant::now();
        while read_migration_lock(&lock_path).is_none() {
            assert!(started.elapsed() < Duration::from_secs(2));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let store = FileShardMigrationSnapshotStore::new(root.path())
            .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
        let read_started = std::time::Instant::now();
        assert_eq!(
            store.acquire("orders", "order/42", 2).await.unwrap(),
            snapshot
        );
        assert!(read_started.elapsed() >= Duration::from_millis(150));
        assert!(child.wait_with_output().unwrap().status.success());
    }

    #[tokio::test]
    async fn input_pending_waits_for_process_lease() {
        const CHILD_ENV: &str = "PARROT_MIGRATION_INPUT_LOAD_LOCK_CHILD";
        const ROOT_ENV: &str = "PARROT_MIGRATION_INPUT_LOAD_LOCK_ROOT";
        if std::env::var_os(CHILD_ENV).is_some() {
            let root = std::env::var_os(ROOT_ENV).expect("input load lock test root");
            let store = FileShardInputStore::new(root)
                .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
            let _lock = store.journal.acquire_lock("orders").await.unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let store = FileShardInputStore::new(root.path());
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sharding::migration::tests::input_pending_waits_for_process_lease",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env(ROOT_ENV, root.path())
            .spawn()
            .unwrap();
        let lock_path = store.journal.lock_path("orders").unwrap();
        let started = std::time::Instant::now();
        while read_migration_lock(&lock_path).is_none() {
            assert!(started.elapsed() < Duration::from_secs(2));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let store = FileShardInputStore::new(root.path())
            .with_lock_policy(Duration::from_secs(2), Duration::from_secs(5));
        let read_started = std::time::Instant::now();
        assert!(store
            .pending("orders", "order/42")
            .await
            .unwrap()
            .is_empty());
        assert!(read_started.elapsed() >= Duration::from_millis(150));
        assert!(child.wait_with_output().unwrap().status.success());
    }
}
