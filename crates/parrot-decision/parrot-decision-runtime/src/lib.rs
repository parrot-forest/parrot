//! Decision application adapters for the orchestration runtime.

#[cfg(feature = "postgres")]
pub mod postgres_policy;
mod probability;
pub use probability::DecisionProfile;

use async_trait::async_trait;
use parrot_decision_core::{
    CachedDecision, ConflictStrategy, DecisionAuditRecord, DecisionCache, DecisionCacheKey,
    DecisionInput, DecisionInputAdapter, DecisionMetrics, DecisionOutcome,
    DecisionProbabilityBackend, DecisionResult, DecisionTable, FactSnapshot,
    InputAdaptationContext, ProbabilityRequest, ProbabilityRequestContext, ProbabilityResult,
    RuleSet, UnknownOutcome, UnknownReason,
};
use parrot_orchestration_core::{
    EventKind, NodeOutcome, NodeSpec, OrchestrationEvent, OrchestrationValue, SchemaRegistry,
};
use parrot_orchestration_runtime::{
    CancellationHandle, EventCursor, EventPage, EventStore, NodeError, NodeExecutor,
};
use ring::digest::{digest, SHA256};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;

pub mod audit_archive;
mod durable_audit;
mod durable_temporal;
pub use durable_audit::{
    DecisionAuditVerifier, DurableDecisionAuditCursorStore, DurableDecisionAuditPublisher,
};
pub use durable_temporal::DurableTemporalStateStore;

static FILE_AUDIT_NONCE: AtomicU64 = AtomicU64::new(0);
static FILE_CURSOR_NONCE: AtomicU64 = AtomicU64::new(0);
static FILE_LOCK_NONCE: AtomicU64 = AtomicU64::new(0);
static FILE_RECLAIM_NONCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, thiserror::Error)]
pub enum DecisionAuditError {
    #[error("decision audit event store failed: {0}")]
    Store(String),
    #[error("decision audit event payload is invalid: {0}")]
    Decode(String),
    #[error("audit outcome unknown for request {operation_id}: {reason}")]
    Unknown {
        operation_id: String,
        reason: String,
    },
}

#[async_trait]
pub trait DecisionAuditSink: Send + Sync {
    async fn append(&self, record: DecisionAuditRecord) -> Result<(), DecisionAuditError>;
}

/// Writes the redacted Decision audit contract into the existing orchestration
/// EventStore. The event id is deterministic for a run/step/trace/logical-time
/// tuple, so retries are idempotent under stores that deduplicate event ids.
pub struct EventStoreDecisionAuditSink {
    event_store: Arc<dyn EventStore>,
    run_id: String,
    node_id: Option<String>,
    step_id: Option<String>,
}

impl EventStoreDecisionAuditSink {
    pub fn new(
        event_store: Arc<dyn EventStore>,
        run_id: impl Into<String>,
        node_id: Option<String>,
        step_id: Option<String>,
    ) -> Self {
        Self {
            event_store,
            run_id: run_id.into(),
            node_id,
            step_id,
        }
    }

    fn event(
        record: &DecisionAuditRecord,
        run_id: &str,
        node_id: &Option<String>,
        step_id: &Option<String>,
    ) -> Result<OrchestrationEvent, DecisionAuditError> {
        let logical_time = i64::try_from(record.logical_time).map_err(|_| {
            DecisionAuditError::Decode("audit logical_time exceeds signed integer range".into())
        })?;
        let event_id = format!(
            "decision-evaluated:{run_id}:{}:{}:{}:{}:{}:{}:{}",
            step_id.as_deref().unwrap_or("-"),
            record.trace_id,
            record.policy_id,
            record.policy_version,
            record.input_digest,
            record.output_digest,
            record.logical_time
        );
        let payload = OrchestrationValue::Map(BTreeMap::from([
            (
                "event_type".into(),
                OrchestrationValue::text("decision_audit"),
            ),
            (
                "tenant_id".into(),
                OrchestrationValue::text(record.tenant_id.clone()),
            ),
            (
                "trace_id".into(),
                OrchestrationValue::text(record.trace_id.clone()),
            ),
            (
                "policy_id".into(),
                OrchestrationValue::text(record.policy_id.clone()),
            ),
            (
                "policy_version".into(),
                OrchestrationValue::text(record.policy_version.clone()),
            ),
            (
                "policy_digest".into(),
                OrchestrationValue::text(record.policy_digest.clone()),
            ),
            (
                "input_digest".into(),
                OrchestrationValue::text(record.input_digest.clone()),
            ),
            (
                "snapshot_digest".into(),
                record
                    .snapshot_digest
                    .clone()
                    .map_or(OrchestrationValue::Null, OrchestrationValue::text),
            ),
            (
                "output_digest".into(),
                OrchestrationValue::text(record.output_digest.clone()),
            ),
            (
                "redacted_fields".into(),
                OrchestrationValue::List(
                    record
                        .redacted_fields
                        .iter()
                        .cloned()
                        .map(OrchestrationValue::text)
                        .collect(),
                ),
            ),
            (
                "logical_time".into(),
                OrchestrationValue::Integer(logical_time),
            ),
        ]));
        Ok(OrchestrationEvent {
            event_id,
            run_id: run_id.into(),
            step_id: step_id.clone(),
            node_id: node_id.clone(),
            kind: EventKind::DecisionEvaluated,
            payload: Some(payload),
        })
    }
}

#[async_trait]
impl DecisionAuditSink for EventStoreDecisionAuditSink {
    async fn append(&self, record: DecisionAuditRecord) -> Result<(), DecisionAuditError> {
        let event = Self::event(&record, &self.run_id, &self.node_id, &self.step_id)?;
        self.event_store
            .append(event)
            .await
            .map_err(DecisionAuditError::from)
    }
}

#[async_trait]
pub trait DecisionAuditPublisher: Send + Sync {
    async fn publish(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
    ) -> Result<(), DecisionAuditError>;
}

/// An integrity signature attached to an audit publication. The signed input
/// is the event id followed by the canonical JSON encoding of the redacted
/// `DecisionAuditRecord`, so retries and verification use the same bytes.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionAuditSignature {
    pub key_id: String,
    pub algorithm: String,
    pub value: Vec<u8>,
}

/// Signs redacted audit records before they leave the orchestration boundary.
/// Implementations can delegate to a KMS or company signing service. The
/// default HMAC signer below is useful for a service-local trust domain.
pub trait DecisionAuditSigner: Send + Sync {
    fn sign(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
    ) -> Result<DecisionAuditSignature, DecisionAuditError>;
}

/// HMAC-SHA256 signer for service-local audit publication. The secret must be
/// provisioned by the host and is never serialized into the signature.
pub struct HmacSha256DecisionAuditSigner {
    key_id: String,
    key: ring::hmac::Key,
}

impl HmacSha256DecisionAuditSigner {
    pub fn new(key_id: impl Into<String>, secret: &[u8]) -> Result<Self, DecisionAuditError> {
        let key_id = key_id.into();
        if key_id.trim().is_empty() || secret.is_empty() {
            return Err(DecisionAuditError::Store(
                "audit signing key id and secret must be non-empty".into(),
            ));
        }
        Ok(Self {
            key_id,
            key: ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret),
        })
    }

    fn message(
        event_id: &str,
        record: &DecisionAuditRecord,
    ) -> Result<Vec<u8>, DecisionAuditError> {
        let mut message = event_id.as_bytes().to_vec();
        message.push(0);
        message.extend(
            serde_json::to_vec(record)
                .map_err(|error| DecisionAuditError::Store(error.to_string()))?,
        );
        Ok(message)
    }

    pub fn verify(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
        signature: &DecisionAuditSignature,
    ) -> Result<bool, DecisionAuditError> {
        if signature.key_id != self.key_id || signature.algorithm != "HMAC-SHA256" {
            return Ok(false);
        }
        let message = Self::message(event_id, record)?;
        Ok(ring::hmac::verify(&self.key, &message, &signature.value).is_ok())
    }
}

impl DecisionAuditSigner for HmacSha256DecisionAuditSigner {
    fn sign(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
    ) -> Result<DecisionAuditSignature, DecisionAuditError> {
        let message = Self::message(event_id, record)?;
        Ok(DecisionAuditSignature {
            key_id: self.key_id.clone(),
            algorithm: "HMAC-SHA256".into(),
            value: ring::hmac::sign(&self.key, &message).as_ref().to_vec(),
        })
    }
}

/// Publisher contract for audit sinks that persist and verify signatures.
#[async_trait]
pub trait SignedDecisionAuditPublisher: Send + Sync {
    async fn publish_signed(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
        signature: DecisionAuditSignature,
    ) -> Result<(), DecisionAuditError>;
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct SignedAuditRecord {
    event_id: String,
    record: DecisionAuditRecord,
    signature: DecisionAuditSignature,
}

/// One signed, redacted Decision audit record stored in an archive segment.
/// The archive deliberately contains no raw Decision input, output or action
/// arguments.  Those values remain behind the digest and redaction boundary.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionAuditArchiveRecord {
    pub event_id: String,
    pub record: DecisionAuditRecord,
    pub signature: DecisionAuditSignature,
}

/// Immutable metadata for one audit archive segment.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionAuditArchiveManifest {
    pub archive_id: String,
    pub tenant_id: String,
    pub consumer_id: String,
    pub first_event_id: String,
    pub last_event_id: String,
    pub record_count: u64,
    pub payload_sha256: String,
    pub created_unix_ms: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum DecisionAuditArchiveError {
    #[error("audit archive storage failed: {0}")]
    Store(String),
    #[error("audit archive content is invalid: {0}")]
    Decode(String),
    #[error("audit archive segment conflicts with an existing immutable segment")]
    Conflict,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct DecisionAuditArchiveEnvelope {
    manifest: DecisionAuditArchiveManifest,
    records: Vec<DecisionAuditArchiveRecord>,
}

/// A local immutable archive reference backend for signed Decision audit
/// records.  Production object storage or a company compliance service can
/// implement the same manifest and checksum contract without depending on a
/// particular VM, Actor runtime or database driver.
#[derive(Clone)]
pub struct FileDecisionAuditArchive {
    root: Arc<PathBuf>,
    lock_wait: Duration,
    stale_lock_after: Duration,
    verifier: Option<Arc<dyn DecisionAuditVerifier>>,
}

impl FileDecisionAuditArchive {
    /// Opens a local archive with structural and checksum validation. Use
    /// [Self::with_verifier] to authenticate the records against trusted keys.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self, DecisionAuditArchiveError> {
        let root = root.into();
        fs::create_dir_all(&root).map_err(archive_file_error)?;
        Ok(Self {
            root: Arc::new(root),
            lock_wait: Duration::from_secs(5),
            stale_lock_after: Duration::from_secs(30),
            verifier: None,
        })
    }

    /// Authenticate each record before write, retry, load and enumeration.
    /// The verifier is host configuration and must be set again on reopen.
    pub fn with_verifier(mut self, verifier: Arc<dyn DecisionAuditVerifier>) -> Self {
        self.verifier = Some(verifier);
        self
    }

    pub fn with_lock_policy(mut self, lock_wait: Duration, stale_lock_after: Duration) -> Self {
        self.lock_wait = lock_wait;
        self.stale_lock_after = stale_lock_after;
        self
    }

    pub fn root(&self) -> &Path {
        self.root.as_ref()
    }

    pub fn write_segment(
        &self,
        tenant_id: impl Into<String>,
        consumer_id: impl Into<String>,
        records: Vec<DecisionAuditArchiveRecord>,
    ) -> Result<DecisionAuditArchiveManifest, DecisionAuditArchiveError> {
        let tenant_id = tenant_id.into();
        let consumer_id = consumer_id.into();
        let envelope = DecisionAuditArchiveEnvelope::new(
            &tenant_id,
            &consumer_id,
            records,
            self.verifier.as_deref(),
        )?;
        let archive_id = &envelope.manifest.archive_id;
        let scope = self.scope_path(&tenant_id, &consumer_id);
        if !self.scope_exists(&scope)? {
            match fs::create_dir(&scope) {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    if !self.scope_exists(&scope)? {
                        return Err(archive_file_error(e));
                    }
                }
                Err(e) => return Err(archive_file_error(e)),
            }
            sync_directory(self.root())
                .map_err(|e| DecisionAuditArchiveError::Store(e.to_string()))?;
        }
        let path = scope.join(format!("{archive_id}.segment.json"));
        let _lock = self.acquire_lock(&path)?;
        match fs::symlink_metadata(&path) {
            Ok(_) => {
                let existing = self.read_path(&path, &tenant_id, &consumer_id)?;
                if existing.records == envelope.records {
                    return Ok(existing.manifest);
                }
                return Err(DecisionAuditArchiveError::Conflict);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(archive_file_error(e)),
        }
        let bytes = serde_json::to_vec(&envelope)
            .map_err(|error| DecisionAuditArchiveError::Decode(error.to_string()))?;
        let temporary = scope.join(format!(
            ".{archive_id}.{}.{}.tmp",
            std::process::id(),
            FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let mut file = File::create_new(&temporary).map_err(archive_file_error)?;
        let result = (|| {
            file.write_all(&bytes).map_err(archive_file_error)?;
            file.sync_all().map_err(archive_file_error)?;
            drop(file);
            fs::rename(&temporary, &path).map_err(archive_file_error)?;
            sync_directory(&scope)
                .map_err(|error| DecisionAuditArchiveError::Store(error.to_string()))
        })();
        let _ = fs::remove_file(&temporary);
        result.map(|()| envelope.manifest)
    }

    pub fn load_segment(
        &self,
        manifest: &DecisionAuditArchiveManifest,
    ) -> Result<Vec<DecisionAuditArchiveRecord>, DecisionAuditArchiveError> {
        validate_archive_scope(&manifest.tenant_id, "tenant")?;
        validate_archive_scope(&manifest.consumer_id, "consumer")?;
        if !valid_archive_digest(&manifest.archive_id)
            || manifest.archive_id != manifest.payload_sha256
            || manifest.record_count == 0
            || manifest.first_event_id.is_empty()
            || manifest.last_event_id.is_empty()
        {
            return Err(DecisionAuditArchiveError::Decode(
                "invalid audit archive manifest".into(),
            ));
        }
        let scope = self.scope_path(&manifest.tenant_id, &manifest.consumer_id);
        if !self.scope_exists(&scope)? {
            return Err(DecisionAuditArchiveError::Store(
                "missing audit archive scope".into(),
            ));
        }
        let path = scope.join(format!("{}.segment.json", manifest.archive_id));
        let envelope = self.read_path(&path, &manifest.tenant_id, &manifest.consumer_id)?;
        if envelope.manifest != *manifest {
            return Err(DecisionAuditArchiveError::Conflict);
        }
        Ok(envelope.records)
    }

    pub fn list_segments(
        &self,
        tenant_id: &str,
        consumer_id: &str,
    ) -> Result<Vec<DecisionAuditArchiveManifest>, DecisionAuditArchiveError> {
        validate_archive_scope(tenant_id, "tenant")?;
        validate_archive_scope(consumer_id, "consumer")?;
        let scope = self.scope_path(tenant_id, consumer_id);
        if !self.scope_exists(&scope)? {
            return Ok(Vec::new());
        }
        let entries = fs::read_dir(scope).map_err(archive_file_error)?;
        let mut manifests = Vec::new();
        for entry in entries {
            let entry = entry.map_err(archive_file_error)?;
            if entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "json")
            {
                manifests.push(
                    self.read_path(&entry.path(), tenant_id, consumer_id)?
                        .manifest,
                );
            }
        }
        manifests.sort_by(|left, right| {
            left.created_unix_ms
                .cmp(&right.created_unix_ms)
                .then_with(|| left.archive_id.cmp(&right.archive_id))
        });
        Ok(manifests)
    }

    fn scope_path(&self, tenant_id: &str, consumer_id: &str) -> PathBuf {
        self.root.join(archive_digest(
            format!("{tenant_id}\0{consumer_id}").as_bytes(),
        ))
    }

    fn scope_exists(&self, scope: &Path) -> Result<bool, DecisionAuditArchiveError> {
        match fs::symlink_metadata(scope) {
            Ok(meta) if meta.is_dir() => Ok(true),
            Ok(_) => Err(DecisionAuditArchiveError::Store(
                "invalid archive directory".into(),
            )),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // A missing mount/root is not an empty subscription.
                if fs::metadata(self.root())
                    .map_err(archive_file_error)?
                    .is_dir()
                {
                    Ok(false)
                } else {
                    Err(DecisionAuditArchiveError::Store(
                        "invalid archive root".into(),
                    ))
                }
            }
            Err(e) => Err(archive_file_error(e)),
        }
    }

    fn read_path(
        &self,
        path: &Path,
        tenant: &str,
        consumer: &str,
    ) -> Result<DecisionAuditArchiveEnvelope, DecisionAuditArchiveError> {
        if !fs::symlink_metadata(path)
            .map_err(archive_file_error)?
            .is_file()
        {
            return Err(DecisionAuditArchiveError::Store(
                "invalid audit segment file".into(),
            ));
        }
        let bytes = fs::read(path).map_err(archive_file_error)?;
        let envelope: DecisionAuditArchiveEnvelope = serde_json::from_slice(&bytes)
            .map_err(|error| DecisionAuditArchiveError::Decode(error.to_string()))?;
        let m = &envelope.manifest;
        if m.tenant_id != tenant
            || m.consumer_id != consumer
            || !valid_archive_digest(&m.archive_id)
            || path.file_name()
                != Some(std::ffi::OsStr::new(&format!(
                    "{}.segment.json",
                    m.archive_id
                )))
        {
            return Err(DecisionAuditArchiveError::Decode(
                "audit archive scope or name mismatch".into(),
            ));
        }
        envelope.validate(self.verifier.as_deref())?;
        Ok(envelope)
    }

    fn acquire_lock(&self, path: &Path) -> Result<FileAuditLock, DecisionAuditArchiveError> {
        let lock_path = path.with_extension("segment.lock");
        let started = std::time::Instant::now();
        loop {
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&lock_path)
            {
                Ok(mut lock) => {
                    let token = lock_token();
                    let record = FileLockRecord {
                        owner_pid: std::process::id(),
                        token: token.clone(),
                        created_unix_ms: now_unix_ms(),
                    };
                    let bytes = serde_json::to_vec(&record)
                        .map_err(|error| DecisionAuditArchiveError::Store(error.to_string()))?;
                    lock.write_all(&bytes).map_err(archive_file_error)?;
                    lock.sync_all().map_err(archive_file_error)?;
                    return Ok(FileAuditLock {
                        path: lock_path,
                        token,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let stale = read_lock_record(&lock_path).is_some_and(|record| {
                        lock_is_stale(&record, now_unix_ms(), self.stale_lock_after)
                    });
                    if stale && reclaim_stale_lock(&lock_path) {
                        continue;
                    }
                    if started.elapsed() >= self.lock_wait {
                        return Err(DecisionAuditArchiveError::Store(
                            "timed out waiting for audit archive lock".into(),
                        ));
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => return Err(archive_file_error(error)),
            }
        }
    }
}

impl DecisionAuditArchiveEnvelope {
    fn new(
        tenant: &str,
        consumer: &str,
        records: Vec<DecisionAuditArchiveRecord>,
        verifier: Option<&dyn DecisionAuditVerifier>,
    ) -> Result<Self, DecisionAuditArchiveError> {
        validate_archive_scope(tenant, "tenant")?;
        validate_archive_scope(consumer, "consumer")?;
        validate_archive_records(tenant, &records, verifier)?;
        let payload = serde_json::to_vec(&records)
            .map_err(|error| DecisionAuditArchiveError::Decode(error.to_string()))?;
        let payload_sha256 = archive_digest(&payload);
        let manifest = DecisionAuditArchiveManifest {
            archive_id: payload_sha256.clone(),
            tenant_id: tenant.into(),
            consumer_id: consumer.into(),
            first_event_id: records[0].event_id.clone(),
            last_event_id: records[records.len() - 1].event_id.clone(),
            record_count: records.len() as u64,
            payload_sha256,
            created_unix_ms: now_unix_ms(),
        };
        Ok(Self { manifest, records })
    }

    fn validate(
        &self,
        verifier: Option<&dyn DecisionAuditVerifier>,
    ) -> Result<(), DecisionAuditArchiveError> {
        let m = &self.manifest;
        if m.record_count == 0
            || self.records.len() as u64 != m.record_count
            || self.records.first().map(|item| &item.event_id) != Some(&m.first_event_id)
            || self.records.last().map(|item| &item.event_id) != Some(&m.last_event_id)
            || m.archive_id != m.payload_sha256
        {
            return Err(DecisionAuditArchiveError::Decode(
                "audit archive manifest mismatch".into(),
            ));
        }
        let payload = serde_json::to_vec(&self.records)
            .map_err(|error| DecisionAuditArchiveError::Decode(error.to_string()))?;
        if archive_digest(&payload) != m.payload_sha256 {
            return Err(DecisionAuditArchiveError::Decode(
                "audit archive checksum mismatch".into(),
            ));
        }
        validate_archive_records(&m.tenant_id, &self.records, verifier)
    }
}

fn archive_file_error(error: std::io::Error) -> DecisionAuditArchiveError {
    DecisionAuditArchiveError::Store(error.to_string())
}

fn validate_archive_scope(value: &str, label: &str) -> Result<(), DecisionAuditArchiveError> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(DecisionAuditArchiveError::Store(format!(
            "audit archive {label} must be non-empty and NUL-free"
        )));
    }
    Ok(())
}

fn validate_archive_records(
    tenant_id: &str,
    records: &[DecisionAuditArchiveRecord],
    verifier: Option<&dyn DecisionAuditVerifier>,
) -> Result<(), DecisionAuditArchiveError> {
    if records.is_empty() {
        return Err(DecisionAuditArchiveError::Store(
            "audit archive segment must contain at least one record".into(),
        ));
    }
    let mut ids = std::collections::BTreeSet::new();
    for item in records {
        if item.event_id.trim().is_empty()
            || item.event_id.contains('\0')
            || item.record.tenant_id != tenant_id
            || !ids.insert(item.event_id.clone())
            || item.signature.key_id.trim().is_empty()
            || item.signature.algorithm.trim().is_empty()
            || item.signature.value.is_empty()
        {
            return Err(DecisionAuditArchiveError::Decode(
                "invalid or duplicate audit archive record".into(),
            ));
        }
        if let Some(verifier) = verifier {
            let valid = verifier
                .verify(&item.event_id, &item.record, &item.signature)
                .map_err(|e| DecisionAuditArchiveError::Store(e.to_string()))?;
            if !valid {
                return Err(DecisionAuditArchiveError::Decode(
                    "untrusted audit record signature".into(),
                ));
            }
        }
    }
    Ok(())
}

fn archive_digest(bytes: &[u8]) -> String {
    digest(&SHA256, bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn valid_archive_digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// A durable local audit publisher with atomic event-id admission.
///
/// Each event is stored as one fsync'ed JSON record and installed with an
/// atomic rename while a per-event create-new lock is held. A second process
/// publishing the same event and identical record is idempotent. A different
/// record or signature is rejected, which prevents a retry or key-rotation
/// race from silently replacing an accepted audit fact.
#[derive(Clone)]
pub struct FileDecisionAuditPublisher {
    root: Arc<PathBuf>,
    lock_wait: Duration,
    stale_lock_after: Duration,
}

impl FileDecisionAuditPublisher {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self, DecisionAuditError> {
        let root = root.into();
        fs::create_dir_all(&root).map_err(file_error)?;
        Ok(Self {
            root: Arc::new(root),
            lock_wait: Duration::from_secs(5),
            stale_lock_after: Duration::from_secs(30),
        })
    }

    pub fn with_lock_policy(mut self, lock_wait: Duration, stale_lock_after: Duration) -> Self {
        self.lock_wait = lock_wait;
        self.stale_lock_after = stale_lock_after;
        self
    }

    pub fn root(&self) -> &Path {
        self.root.as_ref()
    }

    pub fn load(
        &self,
        event_id: &str,
    ) -> Result<Option<(DecisionAuditRecord, DecisionAuditSignature)>, DecisionAuditError> {
        let path = self.record_path(event_id)?;
        if !path.exists() {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|mut file| file.read_to_end(&mut bytes))
            .map_err(file_error)?;
        let stored: SignedAuditRecord = serde_json::from_slice(&bytes)
            .map_err(|error| DecisionAuditError::Store(format!("invalid audit record: {error}")))?;
        if stored.event_id != event_id {
            return Err(DecisionAuditError::Store(
                "audit record event id does not match its path".into(),
            ));
        }
        Ok(Some((stored.record, stored.signature)))
    }

    fn record_path(&self, event_id: &str) -> Result<PathBuf, DecisionAuditError> {
        if event_id.is_empty()
            || event_id.len() > 512
            || event_id == "."
            || event_id == ".."
            || event_id.contains('/')
            || event_id.contains('\\')
            || event_id.bytes().any(|byte| byte < 0x20)
        {
            return Err(DecisionAuditError::Store(
                "audit event id contains an unsafe path component".into(),
            ));
        }
        let encoded = event_id
            .as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        Ok(self.root.join(format!("{encoded}.json")))
    }

    fn lock_path(&self, event_id: &str) -> Result<PathBuf, DecisionAuditError> {
        Ok(self.record_path(event_id)?.with_extension("lock"))
    }

    fn acquire_lock(&self, event_id: &str) -> Result<FileAuditLock, DecisionAuditError> {
        let path = self.lock_path(event_id)?;
        let started = std::time::Instant::now();
        loop {
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(mut lock) => {
                    let token = lock_token();
                    let record = FileLockRecord {
                        owner_pid: std::process::id(),
                        token: token.clone(),
                        created_unix_ms: now_unix_ms(),
                    };
                    let bytes = serde_json::to_vec(&record)
                        .map_err(|error| DecisionAuditError::Store(error.to_string()))?;
                    lock.write_all(&bytes).map_err(file_error)?;
                    lock.sync_all().map_err(file_error)?;
                    return Ok(FileAuditLock { path, token });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let stale = read_lock_record(&path).is_some_and(|record| {
                        lock_is_stale(&record, now_unix_ms(), self.stale_lock_after)
                    });
                    if stale && reclaim_stale_lock(&path) {
                        continue;
                    }
                    if started.elapsed() >= self.lock_wait {
                        return Err(DecisionAuditError::Store(format!(
                            "timed out waiting for audit event lock {event_id}"
                        )));
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => return Err(file_error(error)),
            }
        }
    }

    fn install(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
        signature: DecisionAuditSignature,
    ) -> Result<(), DecisionAuditError> {
        let path = self.record_path(event_id)?;
        let stored = SignedAuditRecord {
            event_id: event_id.to_owned(),
            record,
            signature,
        };
        let bytes = serde_json::to_vec(&stored)
            .map_err(|error| DecisionAuditError::Store(error.to_string()))?;
        let nonce = FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed);
        let stem = path
            .file_stem()
            .and_then(|value| value.to_str())
            .ok_or_else(|| DecisionAuditError::Store("audit path has no valid stem".into()))?;
        let temporary = self
            .root
            .join(format!(".{stem}.{}.{}.tmp", std::process::id(), nonce));
        let result = (|| {
            let mut file = File::create(&temporary).map_err(file_error)?;
            file.write_all(&bytes).map_err(file_error)?;
            file.sync_all().map_err(file_error)?;
            fs::rename(&temporary, &path).map_err(file_error)?;
            sync_directory(&self.root)
        })();
        let _ = fs::remove_file(&temporary);
        result
    }
}

struct FileAuditLock {
    path: PathBuf,
    token: String,
}

impl Drop for FileAuditLock {
    fn drop(&mut self) {
        let owned = fs::read(&self.path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<FileLockRecord>(&bytes).ok())
            .is_some_and(|record| record.token == self.token);
        if owned {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn file_error(error: std::io::Error) -> DecisionAuditError {
    DecisionAuditError::Store(error.to_string())
}

fn sync_directory(path: &Path) -> Result<(), DecisionAuditError> {
    #[cfg(unix)]
    {
        File::open(path)
            .map_err(file_error)?
            .sync_all()
            .map_err(file_error)?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct FileLockRecord {
    owner_pid: u32,
    token: String,
    created_unix_ms: u64,
}

fn lock_token() -> String {
    format!(
        "{}-{}-{}",
        std::process::id(),
        now_unix_ms(),
        FILE_LOCK_NONCE.fetch_add(1, Ordering::Relaxed)
    )
}

fn process_exists(pid: u32) -> bool {
    if pid == std::process::id() {
        return true;
    }
    #[cfg(unix)]
    {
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

fn lock_is_stale(record: &FileLockRecord, now_unix_ms: u64, stale_after: Duration) -> bool {
    if process_exists(record.owner_pid) {
        return false;
    }
    record
        .created_unix_ms
        .saturating_add(stale_after.as_millis() as u64)
        <= now_unix_ms
}

fn read_lock_record(path: &Path) -> Option<FileLockRecord> {
    let bytes = fs::read(path).ok()?;
    if let Ok(record) = serde_json::from_slice(&bytes) {
        return Some(record);
    }
    let owner_pid = std::str::from_utf8(&bytes).ok()?.trim().parse().ok()?;
    let created_unix_ms = fs::metadata(path)
        .ok()?
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis() as u64;
    Some(FileLockRecord {
        owner_pid,
        token: format!("legacy-{owner_pid}"),
        created_unix_ms,
    })
}

/// Claim a stale lock with an atomic rename before deleting it. A direct
/// remove can race a replacement owner that creates a fresh lock after the
/// stale probe and delete that owner's lock.
fn reclaim_stale_lock(path: &Path) -> bool {
    let reclaim = path.with_extension(format!(
        "lock.reclaim-{}-{}",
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

#[async_trait]
impl SignedDecisionAuditPublisher for FileDecisionAuditPublisher {
    async fn publish_signed(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
        signature: DecisionAuditSignature,
    ) -> Result<(), DecisionAuditError> {
        let this = self.clone();
        let event_id = event_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let _lock = this.acquire_lock(&event_id)?;
            if let Some((stored_record, stored_signature)) = this.load(&event_id)? {
                if stored_record == record && stored_signature == signature {
                    return Ok(());
                }
                return Err(DecisionAuditError::Store(format!(
                    "audit event {event_id} was published with conflicting content"
                )));
            }
            this.install(&event_id, record, signature)
        })
        .await
        .map_err(|error| DecisionAuditError::Store(format!("audit worker failed: {error}")))?
    }
}

/// Adapts a signer and a signature-aware publisher to the exporter’s ordinary
/// `DecisionAuditPublisher` interface.
pub struct SigningDecisionAuditPublisher {
    inner: Arc<dyn SignedDecisionAuditPublisher>,
    signer: Arc<dyn DecisionAuditSigner>,
}

impl SigningDecisionAuditPublisher {
    pub fn new(
        inner: Arc<dyn SignedDecisionAuditPublisher>,
        signer: Arc<dyn DecisionAuditSigner>,
    ) -> Self {
        Self { inner, signer }
    }
}

#[async_trait]
impl DecisionAuditPublisher for SigningDecisionAuditPublisher {
    async fn publish(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
    ) -> Result<(), DecisionAuditError> {
        let signature = self.signer.sign(event_id, &record)?;
        self.inner.publish_signed(event_id, record, signature).await
    }
}

/// Deduplicates successful audit publications by event id before forwarding
/// them to an external publisher. A conflicting record for an already
/// accepted event is rejected. Failed publishes are deliberately not cached,
/// so callers can retry after the external service recovers.
#[derive(Clone)]
pub struct IdempotentDecisionAuditPublisher {
    inner: Arc<dyn DecisionAuditPublisher>,
    accepted: Arc<Mutex<BTreeMap<String, DecisionAuditRecord>>>,
}

impl IdempotentDecisionAuditPublisher {
    pub fn new(inner: Arc<dyn DecisionAuditPublisher>) -> Self {
        Self {
            inner,
            accepted: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub async fn accepted_len(&self) -> usize {
        self.accepted.lock().await.len()
    }
}

#[async_trait]
impl DecisionAuditPublisher for IdempotentDecisionAuditPublisher {
    async fn publish(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
    ) -> Result<(), DecisionAuditError> {
        let mut accepted = self.accepted.lock().await;
        if let Some(previous) = accepted.get(event_id) {
            if previous == &record {
                return Ok(());
            }
            return Err(DecisionAuditError::Store(format!(
                "audit event {event_id} was published with conflicting content"
            )));
        }
        self.inner.publish(event_id, record.clone()).await?;
        accepted.insert(event_id.to_owned(), record);
        Ok(())
    }
}

/// A read position and an optional opaque subscription revision. Return this
/// snapshot unchanged to the same store when acknowledging the page.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionAuditCursorSnapshot {
    pub position: Option<EventCursor>,
    pub version: Option<String>,
}

/// Durable cursor contract for an audit exporter. Implementations must compare
/// the complete cursor atomically so two workers cannot both acknowledge the
/// same page. A database/company service can implement this with a row CAS.
#[async_trait]
pub trait DecisionAuditCursorStore: Send + Sync {
    async fn load(&self, run_id: &str) -> Result<Option<EventCursor>, DecisionAuditError>;

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected: Option<EventCursor>,
        next: Option<EventCursor>,
    ) -> Result<(), DecisionAuditError>;

    /// Override both snapshot methods for subscriptions that can reset while
    /// exporters are active. Position-only stores must quiesce before reset.
    async fn load_snapshot(
        &self,
        run_id: &str,
    ) -> Result<DecisionAuditCursorSnapshot, DecisionAuditError> {
        Ok(DecisionAuditCursorSnapshot {
            position: self.load(run_id).await?,
            version: None,
        })
    }

    async fn compare_and_set_snapshot(
        &self,
        run_id: &str,
        expected: DecisionAuditCursorSnapshot,
        next: Option<EventCursor>,
    ) -> Result<(), DecisionAuditError> {
        if expected.version.is_some() {
            return Err(DecisionAuditError::Store(
                "store cannot verify audit cursor revision".into(),
            ));
        }
        self.compare_and_set(run_id, expected.position, next).await
    }
}

/// In-memory cursor store for local embedding and conformance tests. It is not
/// a cross-process durability implementation.
#[derive(Clone, Default)]
pub struct MemoryDecisionAuditCursorStore {
    cursors: Arc<Mutex<BTreeMap<String, EventCursor>>>,
}

#[async_trait]
impl DecisionAuditCursorStore for MemoryDecisionAuditCursorStore {
    async fn load(&self, run_id: &str) -> Result<Option<EventCursor>, DecisionAuditError> {
        Ok(self.cursors.lock().await.get(run_id).cloned())
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected: Option<EventCursor>,
        next: Option<EventCursor>,
    ) -> Result<(), DecisionAuditError> {
        if expected
            .as_ref()
            .is_some_and(|cursor| cursor.run_id != run_id)
            || next.as_ref().is_some_and(|cursor| cursor.run_id != run_id)
        {
            return Err(DecisionAuditError::Store(
                "audit cursor belongs to another run".into(),
            ));
        }
        let mut cursors = self.cursors.lock().await;
        let current = cursors.get(run_id).cloned();
        if current != expected {
            return Err(DecisionAuditError::Store(
                "audit cursor compare-and-set conflict".into(),
            ));
        }
        match next {
            Some(cursor) => {
                cursors.insert(run_id.to_owned(), cursor);
            }
            None => {
                cursors.remove(run_id);
            }
        }
        Ok(())
    }
}

/// A restart-safe cursor store for a single host or a shared filesystem.
///
/// Each run has one JSON cursor record. Compare-and-set is serialized by a
/// create-new lock and the new cursor is installed with fsync+rename, so a
/// process crash cannot publish a partially written cursor. This remains a
/// local-filesystem adapter. Multi-host deployments should use the company
/// Durable Service or a database implementation of `DecisionAuditCursorStore`.
#[derive(Clone)]
pub struct FileDecisionAuditCursorStore {
    root: Arc<PathBuf>,
    lock_wait: Duration,
    stale_lock_after: Duration,
}

impl FileDecisionAuditCursorStore {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self, DecisionAuditError> {
        let root = root.into();
        fs::create_dir_all(&root).map_err(file_error)?;
        Ok(Self {
            root: Arc::new(root),
            lock_wait: Duration::from_secs(5),
            stale_lock_after: Duration::from_secs(30),
        })
    }

    pub fn with_lock_policy(mut self, lock_wait: Duration, stale_lock_after: Duration) -> Self {
        self.lock_wait = lock_wait;
        self.stale_lock_after = stale_lock_after;
        self
    }

    pub fn root(&self) -> &Path {
        self.root.as_ref()
    }

    fn validate_run_id(run_id: &str) -> Result<(), DecisionAuditError> {
        if run_id.is_empty()
            || run_id.len() > 512
            || run_id == "."
            || run_id == ".."
            || run_id.contains('/')
            || run_id.contains('\\')
            || run_id.bytes().any(|byte| byte < 0x20)
        {
            return Err(DecisionAuditError::Store(
                "audit cursor run id contains an unsafe path component".into(),
            ));
        }
        Ok(())
    }

    fn path(&self, run_id: &str) -> Result<PathBuf, DecisionAuditError> {
        Self::validate_run_id(run_id)?;
        let encoded = run_id
            .as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        Ok(self.root.join(format!("{encoded}.cursor.json")))
    }

    fn lock_path(&self, run_id: &str) -> Result<PathBuf, DecisionAuditError> {
        Ok(self.path(run_id)?.with_extension("cursor.lock"))
    }

    fn acquire_lock(&self, run_id: &str) -> Result<FileCursorLock, DecisionAuditError> {
        let path = self.lock_path(run_id)?;
        let started = std::time::Instant::now();
        loop {
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(mut lock) => {
                    let token = lock_token();
                    let record = FileLockRecord {
                        owner_pid: std::process::id(),
                        token: token.clone(),
                        created_unix_ms: now_unix_ms(),
                    };
                    let bytes = serde_json::to_vec(&record)
                        .map_err(|error| DecisionAuditError::Store(error.to_string()))?;
                    lock.write_all(&bytes).map_err(file_error)?;
                    lock.sync_all().map_err(file_error)?;
                    return Ok(FileCursorLock { path, token });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let stale = read_lock_record(&path).is_some_and(|record| {
                        lock_is_stale(&record, now_unix_ms(), self.stale_lock_after)
                    });
                    if stale && reclaim_stale_lock(&path) {
                        continue;
                    }
                    if started.elapsed() >= self.lock_wait {
                        return Err(DecisionAuditError::Store(format!(
                            "timed out waiting for audit cursor lock {run_id}"
                        )));
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => return Err(file_error(error)),
            }
        }
    }

    fn load_sync(&self, run_id: &str) -> Result<Option<EventCursor>, DecisionAuditError> {
        let path = self.path(run_id)?;
        if !path.exists() {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|mut file| file.read_to_end(&mut bytes))
            .map_err(file_error)?;
        let cursor: EventCursor = serde_json::from_slice(&bytes).map_err(|error| {
            DecisionAuditError::Store(format!("invalid audit cursor record: {error}"))
        })?;
        if cursor.run_id != run_id {
            return Err(DecisionAuditError::Store(
                "audit cursor record run id does not match its path".into(),
            ));
        }
        Ok(Some(cursor))
    }

    fn compare_and_set_sync(
        &self,
        run_id: &str,
        expected: Option<EventCursor>,
        next: Option<EventCursor>,
    ) -> Result<(), DecisionAuditError> {
        Self::validate_run_id(run_id)?;
        if expected
            .as_ref()
            .is_some_and(|cursor| cursor.run_id != run_id)
            || next.as_ref().is_some_and(|cursor| cursor.run_id != run_id)
        {
            return Err(DecisionAuditError::Store(
                "audit cursor belongs to another run".into(),
            ));
        }
        let _lock = self.acquire_lock(run_id)?;
        let current = self.load_sync(run_id)?;
        if current != expected {
            return Err(DecisionAuditError::Store(
                "audit cursor compare-and-set conflict".into(),
            ));
        }
        let path = self.path(run_id)?;
        match next {
            Some(cursor) => {
                let bytes = serde_json::to_vec(&cursor)
                    .map_err(|error| DecisionAuditError::Store(error.to_string()))?;
                let nonce = FILE_CURSOR_NONCE.fetch_add(1, Ordering::Relaxed);
                let temporary = self.root.join(format!(
                    ".{}.{}.{}.tmp",
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or("cursor"),
                    std::process::id(),
                    nonce
                ));
                let result = (|| {
                    let mut file = File::create(&temporary).map_err(file_error)?;
                    file.write_all(&bytes).map_err(file_error)?;
                    file.sync_all().map_err(file_error)?;
                    fs::rename(&temporary, &path).map_err(file_error)?;
                    sync_directory(&self.root)
                })();
                let _ = fs::remove_file(&temporary);
                result
            }
            None => match fs::remove_file(&path) {
                Ok(()) => sync_directory(&self.root),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(file_error(error)),
            },
        }
    }
}

struct FileCursorLock {
    path: PathBuf,
    token: String,
}

impl Drop for FileCursorLock {
    fn drop(&mut self) {
        let owned = fs::read(&self.path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<FileLockRecord>(&bytes).ok())
            .is_some_and(|record| record.token == self.token);
        if owned {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[async_trait]
impl DecisionAuditCursorStore for FileDecisionAuditCursorStore {
    async fn load(&self, run_id: &str) -> Result<Option<EventCursor>, DecisionAuditError> {
        let this = self.clone();
        let run_id = run_id.to_owned();
        tokio::task::spawn_blocking(move || this.load_sync(&run_id))
            .await
            .map_err(|error| DecisionAuditError::Store(format!("cursor worker failed: {error}")))?
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected: Option<EventCursor>,
        next: Option<EventCursor>,
    ) -> Result<(), DecisionAuditError> {
        let this = self.clone();
        let run_id = run_id.to_owned();
        tokio::task::spawn_blocking(move || this.compare_and_set_sync(&run_id, expected, next))
            .await
            .map_err(|error| DecisionAuditError::Store(format!("cursor worker failed: {error}")))?
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionAuditExportPage {
    pub next: Option<EventCursor>,
    pub exported: usize,
}

/// Pages DecisionEvaluated events from the shared EventStore and hands them to
/// an external audit publisher. The publisher must deduplicate by event id.
/// When publication fails, callers retry with the original cursor so no event
/// is acknowledged before the external side effect succeeds.
pub struct EventStoreDecisionAuditExporter {
    event_store: Arc<dyn EventStore>,
    publisher: Arc<dyn DecisionAuditPublisher>,
}

impl EventStoreDecisionAuditExporter {
    pub fn new(
        event_store: Arc<dyn EventStore>,
        publisher: Arc<dyn DecisionAuditPublisher>,
    ) -> Self {
        Self {
            event_store,
            publisher,
        }
    }

    pub async fn export_page(
        &self,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
    ) -> Result<DecisionAuditExportPage, DecisionAuditError> {
        self.export_with_position(run_id, cursor, limit)
            .await
            .map(|(page, _)| page)
    }

    async fn export_with_position(
        &self,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
    ) -> Result<(DecisionAuditExportPage, Option<EventCursor>), DecisionAuditError> {
        let (page, position) =
            read_audit_page(self.event_store.as_ref(), run_id, cursor, limit).await?;
        Ok((self.publish_page(page).await?, position))
    }

    /// Loads and advances a durable cursor only after every audit event in the
    /// page has been accepted by the publisher. A publisher error leaves the
    /// cursor unchanged. A CAS conflict means another worker published or is
    /// publishing the same page, so callers should reload the cursor and retry.
    pub async fn export_page_with_cursor_store(
        &self,
        run_id: &str,
        cursor_store: &dyn DecisionAuditCursorStore,
        limit: usize,
    ) -> Result<DecisionAuditExportPage, DecisionAuditError> {
        let snapshot = cursor_store.load_snapshot(run_id).await?;
        let (page, position) = self
            .export_with_position(run_id, snapshot.position.as_ref(), limit)
            .await?;
        if position != snapshot.position {
            cursor_store
                .compare_and_set_snapshot(run_id, snapshot, position)
                .await?;
        }
        Ok(page)
    }

    async fn publish_page(
        &self,
        page: EventPage,
    ) -> Result<DecisionAuditExportPage, DecisionAuditError> {
        let next = page.next;
        let mut exported = 0;
        for event in page.events {
            if event.kind != EventKind::DecisionEvaluated {
                continue;
            }
            let payload = event.payload.ok_or_else(|| {
                DecisionAuditError::Decode("DecisionEvaluated event has no payload".into())
            })?;
            let record = audit_record_from_payload(&payload)?;
            self.publisher.publish(&event.event_id, record).await?;
            exported += 1;
        }
        Ok(DecisionAuditExportPage { next, exported })
    }
}

async fn read_audit_page(
    event_store: &dyn EventStore,
    run_id: &str,
    cursor: Option<&EventCursor>,
    limit: usize,
) -> Result<(EventPage, Option<EventCursor>), DecisionAuditError> {
    if cursor.is_some_and(|cursor| cursor.run_id != run_id) {
        return Err(DecisionAuditError::Store(
            "audit cursor belongs to another run".into(),
        ));
    }
    let page = event_store
        .read_from(run_id, cursor, limit)
        .await
        .map_err(DecisionAuditError::from)?;
    let offset = cursor
        .map_or(0, |c| c.offset)
        .checked_add(page.events.len())
        .ok_or_else(|| DecisionAuditError::Store("audit cursor overflow".into()))?;
    if page.events.len() > limit
        || page.events.iter().any(|event| event.run_id != run_id)
        || page
            .next
            .as_ref()
            .is_some_and(|next| next.run_id != run_id || next.offset != offset)
        || (limit != 0 && page.events.is_empty() && page.next.is_some())
    {
        return Err(DecisionAuditError::Store("invalid audit event page".into()));
    }
    // None in page.next means EOF for this snapshot. Keep the consumed
    // position, including skipped events, for the next polling cycle.
    let position = if page.events.is_empty() {
        cursor.cloned()
    } else {
        Some(EventCursor {
            run_id: run_id.into(),
            offset,
        })
    };
    Ok((page, position))
}

fn audit_record_from_payload(
    payload: &OrchestrationValue,
) -> Result<DecisionAuditRecord, DecisionAuditError> {
    let OrchestrationValue::Map(values) = payload else {
        return Err(DecisionAuditError::Decode(
            "audit payload must be a map".into(),
        ));
    };
    let text = |key: &str| -> Result<String, DecisionAuditError> {
        match values.get(key) {
            Some(OrchestrationValue::Text(value)) if !value.is_empty() => Ok(value.clone()),
            _ => Err(DecisionAuditError::Decode(format!(
                "audit field {key} must be non-empty text"
            ))),
        }
    };
    let optional_text = |key: &str| -> Result<Option<String>, DecisionAuditError> {
        match values.get(key) {
            Some(OrchestrationValue::Null) | None => Ok(None),
            Some(OrchestrationValue::Text(value)) => Ok(Some(value.clone())),
            _ => Err(DecisionAuditError::Decode(format!(
                "audit field {key} must be text or null"
            ))),
        }
    };
    let logical_time = match values.get("logical_time") {
        Some(OrchestrationValue::Integer(value)) if *value >= 0 => *value as u64,
        _ => {
            return Err(DecisionAuditError::Decode(
                "audit logical_time must be a non-negative integer".into(),
            ))
        }
    };
    let redacted_fields = match values.get("redacted_fields") {
        Some(OrchestrationValue::List(fields)) => fields
            .iter()
            .map(|field| match field {
                OrchestrationValue::Text(value) => Ok(value.clone()),
                _ => Err(DecisionAuditError::Decode(
                    "audit redacted_fields must contain text".into(),
                )),
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => {
            return Err(DecisionAuditError::Decode(
                "audit redacted_fields must be a list".into(),
            ))
        }
    };
    Ok(DecisionAuditRecord {
        tenant_id: text("tenant_id")?,
        trace_id: text("trace_id")?,
        policy_id: text("policy_id")?,
        policy_version: text("policy_version")?,
        policy_digest: text("policy_digest")?,
        input_digest: text("input_digest")?,
        snapshot_digest: optional_text("snapshot_digest")?,
        output_digest: text("output_digest")?,
        redacted_fields,
        logical_time,
    })
}

#[derive(Clone)]
pub struct DecisionNodeExecutor {
    schemas: Arc<SchemaRegistry>,
    rules: Arc<RuleSet>,
    compiled: parrot_decision_core::CompiledRuleSet,
    verified_strategy: Option<ConflictStrategy>,
    metrics: Option<Arc<DecisionMetrics>>,
    strategy: ConflictStrategy,
    include_explanation: bool,
    probability_backend: Option<Arc<dyn DecisionProbabilityBackend>>,
}

impl DecisionNodeExecutor {
    pub fn new(rules: RuleSet) -> Result<Self, parrot_decision_core::DecisionError> {
        Self::new_with_registry(rules, Arc::default())
    }

    pub fn new_with_registry(
        rules: RuleSet,
        schemas: Arc<SchemaRegistry>,
    ) -> Result<Self, parrot_decision_core::DecisionError> {
        let compiled = parrot_decision_core::CompiledRuleSet::compile(rules, &schemas)?;
        Ok(Self::build(compiled, schemas, None))
    }

    pub fn from_verified(policy: &parrot_decision_core::VerifiedPolicy) -> Self {
        Self::build(
            policy.compiled().clone(),
            policy.schemas().clone(),
            Some(policy.strategy()),
        )
    }

    fn build(
        compiled: parrot_decision_core::CompiledRuleSet,
        schemas: Arc<SchemaRegistry>,
        verified_strategy: Option<ConflictStrategy>,
    ) -> Self {
        Self {
            schemas,
            rules: compiled.rules().clone(),
            compiled,
            verified_strategy,
            metrics: None,
            strategy: verified_strategy.unwrap_or(ConflictStrategy::HighestPriority),
            include_explanation: false,
            probability_backend: None,
        }
    }

    fn check_strategy(&self) -> Result<(), parrot_decision_core::DecisionError> {
        if self.verified_strategy.is_some_and(|s| self.strategy != s) {
            return Err(parrot_decision_core::DecisionError::PolicyConflict(
                "strategy differs from approved policy".into(),
            ));
        }
        Ok(())
    }

    /// Constructs an application node from a declarative decision table. The
    /// table is lowered once into the canonical RuleSet representation so all
    /// existing conflict, budget, explanation and replay semantics remain
    /// shared.
    pub fn from_table(table: DecisionTable) -> Result<Self, parrot_decision_core::DecisionError> {
        Self::new(table.to_ruleset()?)
    }

    pub fn from_table_with_registry(
        table: DecisionTable,
        schemas: Arc<SchemaRegistry>,
    ) -> Result<Self, parrot_decision_core::DecisionError> {
        Self::new_with_registry(table.to_ruleset_with_registry(&schemas)?, schemas)
    }

    pub fn with_strategy(mut self, strategy: ConflictStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    /// Share counters across nodes when they belong to the same measurement scope.
    pub fn with_metrics(mut self, metrics: Arc<DecisionMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn strategy(&self) -> ConflictStrategy {
        self.strategy
    }

    pub fn with_explanation_output(mut self, enabled: bool) -> Self {
        self.include_explanation = enabled;
        self
    }

    pub fn evaluate(
        &self,
        input: &parrot_orchestration_core::OrchestrationValue,
    ) -> Result<DecisionResult, parrot_decision_core::DecisionError> {
        let evaluate = || {
            self.check_strategy()?;
            self.compiled
                .evaluate(input, self.strategy, 4096, 128, &self.schemas)
        };
        let Some(metrics) = &self.metrics else {
            return evaluate();
        };
        let start = std::time::Instant::now();
        let result = evaluate();
        metrics.record_latency(start.elapsed().as_millis().try_into().unwrap_or(u64::MAX));
        metrics.record_evaluation(&result);
        result
    }

    /// Adapts an ingress value through the configured schema and returns a
    /// replayable input record. The core evaluator remains usable directly for
    /// callers that already have a validated orchestration value.
    pub fn adapt_input<A: DecisionInputAdapter>(
        &self,
        adapter: &A,
        value: parrot_orchestration_core::OrchestrationValue,
        context: InputAdaptationContext,
    ) -> Result<DecisionInput, parrot_decision_core::DecisionError> {
        let input = adapter.adapt_registered(
            value,
            self.rules.input_schema.clone(),
            context,
            &self.schemas,
        )?;
        input.validate_registered(&self.rules.input_schema, &self.schemas)?;
        Ok(input)
    }

    pub fn evaluate_outcome(
        &self,
        input: &parrot_orchestration_core::OrchestrationValue,
    ) -> DecisionOutcome {
        match self.evaluate(input) {
            Ok(result) => DecisionOutcome::Decided {
                result,
                actions: Vec::new(),
            },
            Err(error) => DecisionOutcome::Unknown(UnknownOutcome {
                reason: match error {
                    parrot_decision_core::DecisionError::PredicateBudgetExceeded => {
                        UnknownReason::BudgetExceeded
                    }
                    parrot_decision_core::DecisionError::InvalidInput(_)
                    | parrot_decision_core::DecisionError::InvalidOutput(_) => {
                        UnknownReason::SchemaMismatch
                    }
                    parrot_decision_core::DecisionError::Conflict(_) => UnknownReason::Conflict,
                    _ => UnknownReason::Other(error.to_string()),
                },
                retryable: false,
                explanation: error.to_string(),
                input_digest: None,
                snapshot_id: None,
            }),
        }
    }

    pub fn evaluate_input(&self, input: &DecisionInput) -> DecisionOutcome {
        if let Err(error) = input.validate_registered(&self.rules.input_schema, &self.schemas) {
            return DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::SchemaMismatch,
                retryable: false,
                explanation: error.to_string(),
                input_digest: None,
                snapshot_id: None,
            });
        }
        self.evaluate_outcome(&input.value)
    }

    /// Build the same key used by evaluate_cached, including the exact rules
    /// and conflict strategy. Never reuse older unscoped cache entries.
    pub fn cache_key(
        &self,
        input: &DecisionInput,
        snapshot: Option<&FactSnapshot>,
    ) -> Result<DecisionCacheKey, parrot_decision_core::DecisionError> {
        self.check_strategy()?;
        input.validate_registered(&self.rules.input_schema, &self.schemas)?;
        if let Some(snapshot) = snapshot {
            if snapshot.tenant_id != input.context.tenant_id {
                return Err(parrot_decision_core::DecisionError::Snapshot(
                    "snapshot tenant mismatch".into(),
                ));
            }
            snapshot.validate()?;
        }
        Ok(DecisionCacheKey {
            tenant_id: input.context.tenant_id.clone(),
            policy_id: self.rules.id.clone(),
            policy_version: self.rules.version.clone(),
            input_digest: input.evaluation_digest(self.compiled.digest(), self.strategy)?,
            snapshot_digest: snapshot.map(|s| s.digest.clone()),
        })
    }

    /// Evaluates a pure decision through a caller-provided cache. The cache
    /// key includes tenant, policy version, input digest and optional feature
    /// snapshot digest. Unknown outcomes are cacheable because their retryable
    /// classification is part of the durable decision contract.
    pub fn evaluate_cached(
        &self,
        input: &DecisionInput,
        snapshot: Option<&FactSnapshot>,
        cache: &dyn DecisionCache,
        now: u64,
        ttl_ms: u64,
    ) -> DecisionOutcome {
        let key = match self.cache_key(input, snapshot) {
            Ok(key) => key,
            Err(error) => {
                return DecisionOutcome::Unknown(UnknownOutcome {
                    reason: UnknownReason::SchemaMismatch,
                    retryable: false,
                    explanation: error.to_string(),
                    input_digest: None,
                    snapshot_id: None,
                })
            }
        };
        if let Some(cached) = cache.get(&key, now).filter(|v| {
            v.expires_at > now
                && match &v.outcome {
                    DecisionOutcome::Decided { result, actions } => {
                        actions.is_empty()
                            && result.explanation.policy_version == self.rules.version
                            && self
                                .schemas
                                .validate(&self.rules.output_schema, &result.output)
                                .is_ok()
                    }
                    DecisionOutcome::Unknown(_) => true,
                }
        }) {
            if let Some(metrics) = &self.metrics {
                metrics.record_cache_hit();
            }
            return cached.outcome;
        }
        if let Some(metrics) = &self.metrics {
            metrics.record_cache_miss();
        }
        let outcome = self.evaluate_input(input);
        if ttl_ms > 0 {
            let _ = cache.put(
                key,
                CachedDecision {
                    outcome: outcome.clone(),
                    expires_at: now.saturating_add(ttl_ms),
                },
            );
        }
        outcome
    }

    pub fn rules(&self) -> &RuleSet {
        &self.rules
    }

    pub fn with_probability_backend(
        mut self,
        backend: Arc<dyn DecisionProbabilityBackend>,
    ) -> Self {
        self.probability_backend = Some(backend);
        self
    }

    pub async fn evaluate_probability(
        &self,
        input: parrot_orchestration_core::OrchestrationValue,
        seed: Option<u64>,
        max_samples: u32,
    ) -> Result<ProbabilityResult, parrot_decision_core::DecisionError> {
        let context = ProbabilityRequestContext::for_policy(
            &self.rules.id,
            &self.rules.version,
            seed,
            max_samples,
        );
        self.evaluate_probability_with_context(input, seed, max_samples, context)
            .await
    }

    pub async fn evaluate_probability_with_context(
        &self,
        input: parrot_orchestration_core::OrchestrationValue,
        seed: Option<u64>,
        max_samples: u32,
        context: ProbabilityRequestContext,
    ) -> Result<ProbabilityResult, parrot_decision_core::DecisionError> {
        context.validate()?;
        self.schemas
            .validate(&self.rules.input_schema, &input)
            .map_err(|error| {
                parrot_decision_core::DecisionError::InvalidInput(error.to_string())
            })?;
        if max_samples == 0 || max_samples > context.budget.steps_remaining() {
            return Err(parrot_decision_core::DecisionError::Probability(
                "probability request exceeds the outer sample budget".into(),
            ));
        }
        let backend = self.probability_backend.as_ref().ok_or_else(|| {
            parrot_decision_core::DecisionError::Probability(
                "no FSM probability backend configured".into(),
            )
        })?;
        let request = ProbabilityRequest {
            policy_id: self.rules.id.clone(),
            policy_version: self.rules.version.clone(),
            input,
            seed,
            max_samples,
        };
        backend
            .evaluate_probability_with_context(request, context)
            .await
    }
}

#[async_trait]
impl NodeExecutor for DecisionNodeExecutor {
    fn bind_schemas(
        &self,
        schemas: Arc<SchemaRegistry>,
    ) -> Result<Option<Arc<dyn NodeExecutor>>, parrot_orchestration_runtime::RuntimeError> {
        self.rules
            .validate_with_registry(&schemas)
            .map_err(|error| {
                parrot_orchestration_runtime::RuntimeError::InvalidInput(error.to_string())
            })?;
        if self.verified_strategy.is_some() {
            self.check_strategy().map_err(|e| {
                parrot_orchestration_runtime::RuntimeError::InvalidInput(e.to_string())
            })?;
            return Ok(Some(Arc::new(self.clone())));
        }
        Ok(Some(Arc::new(Self {
            schemas,
            ..self.clone()
        })))
    }

    fn interrupted_operation_id(
        &self,
        node: &NodeSpec,
        context: &parrot_orchestration_core::NodeContext,
    ) -> Option<String> {
        (node.kind == DecisionProfile::StatelessProbabilistic.node_kind())
            .then(|| format!("{}:{}", context.run_id, context.step_id))
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: parrot_orchestration_core::NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: parrot_orchestration_core::NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let operation_id = format!("{}:{}", context.run_id, context.step_id);
        if cancellation.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        if context
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= now_unix_ms())
        {
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "decision parent deadline expired before evaluation".into(),
            });
        }
        if node.kind == DecisionProfile::StatelessProbabilistic.node_kind() {
            return self
                .execute_probability_node(node, &context, cancellation)
                .await;
        }
        if node.kind.starts_with("fsm.") {
            return Err(NodeError::NonRetryable(
                "register an FSM node executor for stateful policies".into(),
            ));
        }
        let outcome = self.evaluate_outcome(&context.input);
        let result = match outcome {
            DecisionOutcome::Decided { result, .. } => result,
            DecisionOutcome::Unknown(unknown) => {
                return Ok(NodeOutcome::Unknown {
                    operation_id,
                    reason: format!("decision:{:?}:{}", unknown.reason, unknown.explanation),
                })
            }
        };
        let output = if self.include_explanation {
            let matched = result
                .explanation
                .matched
                .iter()
                .map(|entry| {
                    parrot_orchestration_core::OrchestrationValue::Map(BTreeMap::from([
                        (
                            "rule_id".into(),
                            parrot_orchestration_core::OrchestrationValue::text(
                                entry.rule_id.clone(),
                            ),
                        ),
                        (
                            "priority".into(),
                            parrot_orchestration_core::OrchestrationValue::Integer(
                                entry.priority as i64,
                            ),
                        ),
                    ]))
                })
                .collect();
            parrot_orchestration_core::OrchestrationValue::Map(BTreeMap::from([
                ("value".into(), result.output),
                (
                    "matched".into(),
                    parrot_orchestration_core::OrchestrationValue::List(matched),
                ),
                (
                    "evaluated_rules".into(),
                    parrot_orchestration_core::OrchestrationValue::List(
                        result
                            .explanation
                            .evaluated_rules
                            .into_iter()
                            .map(parrot_orchestration_core::OrchestrationValue::text)
                            .collect(),
                    ),
                ),
                (
                    "policy_version".into(),
                    parrot_orchestration_core::OrchestrationValue::text(
                        result.explanation.policy_version,
                    ),
                ),
            ]))
        } else {
            result.output
        };
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_decision_core::{DecisionTableRow, DefaultInputAdapter, Predicate, Rule, RuleSet};
    use parrot_orchestration_core::{
        BudgetSnapshot, CapabilitySet, ExecutionProfile, Metadata, NodeContext, NodeSpec, RunState,
        SchemaDescriptor, SchemaKind, SchemaSource, TraceContext,
    };

    fn any_schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn rules() -> RuleSet {
        RuleSet {
            id: "policy".into(),
            version: "v1".into(),
            input_schema: any_schema("input"),
            output_schema: any_schema("output"),
            rules: vec![
                Rule {
                    id: "a".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: parrot_orchestration_core::OrchestrationValue::text("a"),
                },
                Rule {
                    id: "b".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: parrot_orchestration_core::OrchestrationValue::text("b"),
                },
            ],
            default_output: parrot_orchestration_core::OrchestrationValue::Null,
        }
    }

    #[test]
    fn executor_keeps_explicit_conflict_strategy() {
        let executor = DecisionNodeExecutor::new(rules())
            .unwrap()
            .with_strategy(ConflictStrategy::ErrorOnTie);
        assert_eq!(executor.strategy(), ConflictStrategy::ErrorOnTie);
        assert!(executor
            .evaluate(&parrot_orchestration_core::OrchestrationValue::Null)
            .is_err());
    }

    #[tokio::test]
    async fn probability_context_rejects_samples_before_backend_admission() {
        let backend = Arc::new(Ledger::default());
        let executor = DecisionNodeExecutor::new(rules())
            .unwrap()
            .with_probability_backend(backend.clone());
        let context = ProbabilityRequestContext::for_policy("policy", "v1", Some(17), 1);
        let error = executor
            .evaluate_probability_with_context(
                parrot_orchestration_core::OrchestrationValue::Null,
                Some(17),
                2,
                context,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            parrot_decision_core::DecisionError::Probability(message)
                if message == "probability request exceeds the outer sample budget"
        ));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn probability_admission_rejects_input_and_identity_before_backend() {
        let backend = Arc::new(Ledger::default());
        let mut policy = rules();
        policy.input_schema = SchemaDescriptor::native("input", 1, SchemaKind::Text).unwrap();
        let executor = DecisionNodeExecutor::new(policy)
            .unwrap()
            .with_probability_backend(backend.clone());
        let context = ProbabilityRequestContext::for_policy("policy", "v1", Some(17), 1);
        let error = executor
            .evaluate_probability_with_context(
                OrchestrationValue::Map(BTreeMap::new()),
                Some(17),
                1,
                context.clone(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            parrot_decision_core::DecisionError::InvalidInput(_)
        ));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);

        let mut invalid_context = context;
        invalid_context.tenant_id.clear();
        let error = executor
            .evaluate_probability_with_context(
                OrchestrationValue::text("input"),
                Some(17),
                1,
                invalid_context,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            parrot_decision_core::DecisionError::InvalidInput(_)
        ));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn probability_node_rejects_malformed_max_samples_before_backend_admission() {
        let invalid_values = [
            OrchestrationValue::Integer(-1),
            OrchestrationValue::Integer(0),
            OrchestrationValue::Integer(i64::from(u32::MAX) + 1),
            OrchestrationValue::Text("many".into()),
            OrchestrationValue::Null,
        ];
        for value in invalid_values {
            let backend = Arc::new(Ledger::default());
            let executor = DecisionNodeExecutor::new(rules())
                .unwrap()
                .with_probability_backend(backend.clone());
            let node = NodeSpec {
                id: "risk".into(),
                kind: DecisionProfile::StatelessProbabilistic.node_kind().into(),
                version: "v1".into(),
                input_schema: any_schema("input"),
                output_schema: any_schema("output"),
                config: OrchestrationValue::Map(BTreeMap::from([
                    ("policy_id".into(), OrchestrationValue::text("policy")),
                    ("max_samples".into(), value),
                ])),
                execution: ExecutionProfile::Inline,
                timeout_ms: Some(1_000),
                max_attempts: 1,
                required_capabilities: CapabilitySet::default(),
                metadata: BTreeMap::new(),
            };
            let context = NodeContext {
                application_id: "decision-test".into(),
                runtime_id: "inline".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "run-invalid-samples".into(),
                node_id: "risk".into(),
                step_id: "step-invalid-samples".into(),
                attempt: 1,
                input: OrchestrationValue::Null,
                state: RunState::new(OrchestrationValue::Null),
                metadata: Metadata::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 1_000),
                trace: TraceContext {
                    trace_id: "trace-invalid-samples".into(),
                    span_id: "span-invalid-samples".into(),
                    parent_span_id: None,
                },
                deadline_unix_ms: None,
            };
            let error = executor.execute(&node, context).await.unwrap_err();
            assert!(
                matches!(
                    error,
                    NodeError::NonRetryable(ref message)
                        if message == "probability backend failed: invalid probability max_samples"
                ),
                "unexpected admission error: {error:?}"
            );
            assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        }
    }

    #[derive(Default)]
    struct Ledger {
        calls: AtomicU64,
        lookups: AtomicU64,
        cancel: Option<CancellationHandle>,
        suspend: bool,
    }

    #[async_trait]
    impl DecisionProbabilityBackend for Ledger {
        async fn evaluate_probability(
            &self,
            _: ProbabilityRequest,
        ) -> Result<ProbabilityResult, parrot_decision_core::DecisionError> {
            panic!("lost admission context")
        }
        async fn evaluate_probability_with_context(
            &self,
            request: ProbabilityRequest,
            ctx: ProbabilityRequestContext,
        ) -> Result<ProbabilityResult, parrot_decision_core::DecisionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request.max_samples, 2);
            assert_eq!(request.seed, Some(17));
            assert_eq!(request.input, OrchestrationValue::text("input"));
            assert_eq!(ctx.request_id, ctx.idempotency_key.clone().unwrap());
            assert!(ctx.deadline_unix_ms.is_some());
            assert_eq!(ctx.replay_digest, Some(rules().canonical_digest().unwrap()));
            if let Some(cancel) = &self.cancel {
                cancel.cancel();
            }
            if self.suspend {
                return std::future::pending().await;
            }
            Err(parrot_decision_core::DecisionError::OutcomeUnknown {
                operation_id: ctx.idempotency_key,
                retryable: true,
                reason: "lost".into(),
            })
        }
        async fn reconcile_probability_with_context(
            &self,
            request: ProbabilityRequest,
            ctx: ProbabilityRequestContext,
        ) -> Result<ProbabilityResult, parrot_decision_core::DecisionError> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            assert_eq!(ctx.request_id, ctx.idempotency_key.unwrap());
            assert_eq!(request.input, OrchestrationValue::text("input"));
            Ok(ProbabilityResult {
                output: OrchestrationValue::text("approved"),
                seed: request.seed,
                samples: 1,
                replay_digest: "original-digest".into(),
            })
        }
    }

    #[tokio::test]
    async fn probability_graph_reconciles_from_unknown_without_retrying_or_running_rules() {
        use parrot_orchestration_core::{ExecutionPolicies, FlowDefinition};
        use parrot_orchestration_runtime::{
            CheckpointStore, InlineRuntime, MemoryCheckpointStore, NodeRegistry, RuntimeError,
        };
        for mode in ["timeout", "cancel", "unknown"] {
            let cancellation = CancellationHandle::new();
            let ledger = Arc::new(Ledger {
                cancel: (mode == "cancel").then(|| cancellation.clone()),
                suspend: mode != "unknown",
                ..Default::default()
            });
            let executor = Arc::new(
                DecisionNodeExecutor::new(rules())
                    .unwrap()
                    .with_probability_backend(ledger.clone()),
            );
            let kind = DecisionProfile::StatelessProbabilistic.node_kind();
            let node = NodeSpec {
                id: "risk".into(),
                kind: kind.into(),
                version: "v1".into(),
                input_schema: any_schema("input"),
                output_schema: any_schema("output"),
                config: OrchestrationValue::Map(BTreeMap::from([
                    ("policy_id".into(), OrchestrationValue::text("policy")),
                    ("max_samples".into(), OrchestrationValue::Integer(2)),
                    ("seed".into(), OrchestrationValue::Integer(17)),
                ])),
                execution: ExecutionProfile::Inline,
                timeout_ms: Some(60),
                max_attempts: 4,
                required_capabilities: Default::default(),
                metadata: Default::default(),
            };
            let runtime = InlineRuntime::new(
                "app",
                "runtime",
                FlowDefinition {
                    id: "risk-flow".into(),
                    version: 1,
                    input_schema: any_schema("input"),
                    state_schema: any_schema("state"),
                    output_schema: any_schema("output"),
                    nodes: vec![node],
                    transitions: vec![],
                    policies: ExecutionPolicies::default(),
                },
                NodeRegistry::default().with_executor(kind, executor.clone()),
            )
            .unwrap();
            let store = Arc::new(MemoryCheckpointStore::default());
            let result = runtime
                .run_with_checkpoint_store(
                    mode,
                    OrchestrationValue::text("input"),
                    &cancellation,
                    false,
                    store.clone(),
                )
                .await;
            let Err(RuntimeError::Unknown { operation_id, .. }) = result else {
                panic!("no Unknown checkpoint for {mode}: {result:?}")
            };
            let checkpoint = store.load(mode).await.unwrap().unwrap();
            let active = &checkpoint.active_nodes[0];
            assert_eq!(operation_id, format!("{}:{}", mode, active.context.step_id));
            let deadline = now_unix_ms() + 10_000;
            let mut wrong = active.clone();
            wrong.context.step_id = "another".into();
            assert!(executor
                .reconcile_probability_node(&wrong, deadline)
                .await
                .is_err());
            wrong = active.clone();
            wrong.node.version = "v2".into();
            assert!(executor
                .reconcile_probability_node(&wrong, deadline)
                .await
                .is_err());
            assert!(executor
                .reconcile_probability_node(active, 1)
                .await
                .is_err());
            assert_eq!(ledger.lookups.load(Ordering::SeqCst), 0);
            let resolved = executor
                .reconcile_probability_node(active, deadline)
                .await
                .unwrap();
            let result = runtime
                .resume_from_checkpoint_with_resolution(
                    checkpoint,
                    operation_id,
                    resolved.clone(),
                    &CancellationHandle::new(),
                    false,
                    store.clone(),
                )
                .await
                .unwrap();
            assert_eq!(result.output, resolved);
            let OrchestrationValue::Map(fields) = result.output else {
                panic!("probability output")
            };
            assert_eq!(fields["distribution"], OrchestrationValue::text("approved"));
            assert_eq!(
                fields["probability_digest"],
                OrchestrationValue::text("original-digest")
            );
            assert_eq!(fields["seed"], OrchestrationValue::Integer(17));
            assert_eq!(fields["samples"], OrchestrationValue::Integer(1));
            assert!(store.load(mode).await.unwrap().unwrap().completed);
            assert_eq!(ledger.calls.load(Ordering::SeqCst), 1);
            assert_eq!(ledger.lookups.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn node_executor_preserves_unknown_as_a_checkpoint() {
        let executor = DecisionNodeExecutor::new(rules())
            .unwrap()
            .with_strategy(ConflictStrategy::ErrorOnTie);
        let schema = any_schema("any");
        let node = NodeSpec {
            id: "decision".into(),
            kind: "decision.rule".into(),
            version: "v1".into(),
            input_schema: schema.clone(),
            output_schema: schema,
            config: parrot_orchestration_core::OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        };
        let context = NodeContext {
            application_id: "decision-test".into(),
            runtime_id: "inline".into(),
            flow_version: 1,
            tenant_id: "tenant-a".into(),
            run_id: "run-1".into(),
            node_id: "decision".into(),
            step_id: "step-1".into(),
            attempt: 1,
            input: parrot_orchestration_core::OrchestrationValue::Null,
            state: RunState::new(parrot_orchestration_core::OrchestrationValue::Null),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(10, 1_000),
            trace: TraceContext {
                trace_id: "trace-1".into(),
                span_id: "span-1".into(),
                parent_span_id: None,
            },
            deadline_unix_ms: None,
        };
        let outcome = executor.execute(&node, context).await.unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, reason }
                if operation_id == "run-1:step-1" && reason.contains("Conflict")
        ));
    }

    #[tokio::test]
    async fn node_executor_rejects_cancelled_decision_before_evaluation() {
        let executor = DecisionNodeExecutor::new(rules()).unwrap();
        let schema = any_schema("any");
        let node = NodeSpec {
            id: "decision".into(),
            kind: "decision.rule".into(),
            version: "v1".into(),
            input_schema: schema.clone(),
            output_schema: schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        };
        let context = NodeContext {
            application_id: "decision-test".into(),
            runtime_id: "inline".into(),
            flow_version: 1,
            tenant_id: "tenant-a".into(),
            run_id: "run-cancel".into(),
            node_id: "decision".into(),
            step_id: "step-cancel".into(),
            attempt: 1,
            input: OrchestrationValue::Null,
            state: RunState::new(OrchestrationValue::Null),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(10, 1_000),
            trace: TraceContext {
                trace_id: "trace-cancel".into(),
                span_id: "span-cancel".into(),
                parent_span_id: None,
            },
            deadline_unix_ms: None,
        };
        let cancellation = CancellationHandle::new();
        cancellation.cancel();
        let error = executor
            .execute_with_cancel(&node, context, &cancellation)
            .await
            .expect_err("cancelled decisions must not evaluate");
        assert!(matches!(error, NodeError::Cancelled));
    }

    #[tokio::test]
    async fn node_executor_preserves_expired_parent_deadline_as_unknown() {
        let executor = DecisionNodeExecutor::new(rules()).unwrap();
        let schema = any_schema("any");
        let node = NodeSpec {
            id: "decision".into(),
            kind: "decision.rule".into(),
            version: "v1".into(),
            input_schema: schema.clone(),
            output_schema: schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        };
        let context = NodeContext {
            application_id: "decision-test".into(),
            runtime_id: "inline".into(),
            flow_version: 1,
            tenant_id: "tenant-a".into(),
            run_id: "run-deadline".into(),
            node_id: "decision".into(),
            step_id: "step-deadline".into(),
            attempt: 1,
            input: OrchestrationValue::Null,
            state: RunState::new(OrchestrationValue::Null),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(10, 1_000),
            trace: TraceContext {
                trace_id: "trace-deadline".into(),
                span_id: "span-deadline".into(),
                parent_span_id: None,
            },
            deadline_unix_ms: Some(1),
        };
        let outcome = executor.execute(&node, context).await.unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, reason }
                if operation_id == "run-deadline:step-deadline"
                    && reason.contains("deadline expired")
        ));
    }

    #[test]
    fn executor_can_be_constructed_from_decision_table() {
        let table = DecisionTable {
            id: "table-policy".into(),
            version: "v1".into(),
            input_schema: any_schema("input"),
            output_schema: any_schema("output"),
            columns: vec!["tier".into()],
            rows: vec![DecisionTableRow {
                id: "vip".into(),
                priority: 1,
                values: vec![parrot_orchestration_core::OrchestrationValue::text("vip")],
                output: parrot_orchestration_core::OrchestrationValue::text("allow"),
            }],
            default_output: parrot_orchestration_core::OrchestrationValue::text("deny"),
        };
        let executor = DecisionNodeExecutor::from_table(table).unwrap();
        assert_eq!(
            executor
                .evaluate(&parrot_orchestration_core::OrchestrationValue::Map(
                    BTreeMap::from([(
                        "tier".into(),
                        parrot_orchestration_core::OrchestrationValue::text("vip")
                    )])
                ))
                .unwrap()
                .output,
            parrot_orchestration_core::OrchestrationValue::text("allow")
        );
    }

    #[test]
    fn file_cache_recovers_unknown_without_recounting_evaluations() {
        use parrot_decision_core::FileDecisionCache;
        let root = std::env::temp_dir().join(format!(
            "parrot-cache-restart-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let metrics = Arc::new(DecisionMetrics::default());
        let executor = DecisionNodeExecutor::new(rules())
            .unwrap()
            .with_strategy(ConflictStrategy::ErrorOnTie)
            .with_metrics(metrics.clone());
        let input = cache_input(&executor);
        let evaluate = |node: &DecisionNodeExecutor, now| {
            node.evaluate_cached(&input, None, &FileDecisionCache::new(&root), now, 10)
        };
        let unknown = evaluate(&executor, 1);
        assert!(matches!(unknown, DecisionOutcome::Unknown(_)));
        assert_eq!(evaluate(&executor, 10), unknown);
        let first = DecisionNodeExecutor::new(rules())
            .unwrap()
            .with_strategy(ConflictStrategy::FirstMatch)
            .with_metrics(metrics.clone());
        assert!(matches!(
            evaluate(&first, 10),
            DecisionOutcome::Decided { .. }
        ));
        assert_eq!(evaluate(&executor, 11), unknown);
        let counters = metrics.snapshot();
        assert_eq!((counters.cache_hits, counters.cache_misses), (1, 3));
        assert_eq!(
            (counters.evaluations, counters.unknowns, counters.conflicts),
            (3, 2, 2)
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn shared_cache_isolates_strategy_and_policy_content() {
        let mut policy = rules();
        policy.rules[1].priority = 2;
        let highest = DecisionNodeExecutor::new(policy.clone()).unwrap();
        let first = DecisionNodeExecutor::new(policy.clone())
            .unwrap()
            .with_strategy(ConflictStrategy::FirstMatch);
        policy.rules[1].output = OrchestrationValue::text("revised");
        let revised = DecisionNodeExecutor::new(policy).unwrap();
        let input = cache_input(&first);
        let cache = parrot_decision_core::InMemoryDecisionCache::default();
        for executor in [&first, &highest, &revised, &first] {
            assert_eq!(
                executor.evaluate_cached(&input, None, &cache, 1, 10),
                executor.evaluate_input(&input)
            );
        }
    }

    fn cache_input(executor: &DecisionNodeExecutor) -> DecisionInput {
        executor
            .adapt_input(
                &DefaultInputAdapter,
                OrchestrationValue::Null,
                InputAdaptationContext {
                    tenant_id: "tenant-a".into(),
                    source: "test".into(),
                    request_id: "request-1".into(),
                    logical_time: 1,
                },
            )
            .unwrap()
    }

    #[test]
    fn shared_cache_rejects_stale_input_and_mismatched_snapshots() {
        let executor = DecisionNodeExecutor::new(rules()).unwrap();
        let input = cache_input(&executor);
        let cache = parrot_decision_core::InMemoryDecisionCache::default();
        let mut snapshot =
            FactSnapshot::new("snap", "tenant-a", 1, 1, BTreeMap::new(), BTreeMap::new()).unwrap();
        let evaluate = |i: &DecisionInput, s: &FactSnapshot| {
            executor.evaluate_cached(i, Some(s), &cache, 1, 10)
        };
        assert!(matches!(
            evaluate(&input, &snapshot),
            DecisionOutcome::Decided { .. }
        ));
        let mut stale = input.clone();
        stale.value = OrchestrationValue::text("changed");
        assert!(matches!(
            evaluate(&stale, &snapshot),
            DecisionOutcome::Unknown(_)
        ));
        snapshot.version += 1;
        assert!(matches!(
            evaluate(&input, &snapshot),
            DecisionOutcome::Unknown(_)
        ));
        snapshot.tenant_id = "tenant-b".into();
        snapshot.digest = snapshot.canonical_digest().unwrap();
        assert!(matches!(
            evaluate(&input, &snapshot),
            DecisionOutcome::Unknown(_)
        ));
    }

    #[test]
    fn executor_cache_key_contains_input_tenant_and_snapshot() {
        let executor = DecisionNodeExecutor::new(rules()).unwrap();
        let input = executor
            .adapt_input(
                &DefaultInputAdapter,
                parrot_orchestration_core::OrchestrationValue::Null,
                parrot_decision_core::InputAdaptationContext {
                    tenant_id: "tenant-a".into(),
                    source: "test".into(),
                    request_id: "request-1".into(),
                    logical_time: 1,
                },
            )
            .unwrap();
        let snapshot = parrot_decision_core::FactSnapshot::new(
            "snapshot-1",
            "tenant-a",
            1,
            1,
            BTreeMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        let cache = parrot_decision_core::InMemoryDecisionCache::default();
        let first = executor.evaluate_cached(&input, Some(&snapshot), &cache, 1, 10);
        let second = executor.evaluate_cached(&input, Some(&snapshot), &cache, 2, 10);
        assert_eq!(first, second);
        let key = executor.cache_key(&input, Some(&snapshot)).unwrap();
        assert_eq!(key.tenant_id, "tenant-a");
        assert_eq!(key.snapshot_digest.as_ref(), Some(&snapshot.digest));
        assert!(cache.get(&key, 2).is_some());
        assert!(cache
            .get(
                &parrot_decision_core::DecisionCacheKey {
                    tenant_id: "tenant-a".into(),
                    policy_id: "policy".into(),
                    policy_version: "v1".into(),
                    input_digest: input.digest,
                    snapshot_digest: Some(snapshot.digest),
                },
                2,
            )
            .is_none());
    }

    #[test]
    fn event_store_audit_sink_is_idempotent_and_redacts_payload_to_digests() {
        futures::executor::block_on(async {
            let store = Arc::new(parrot_orchestration_runtime::MemoryEventStore::default());
            let sink = EventStoreDecisionAuditSink::new(
                store.clone(),
                "run-1",
                Some("decision-node".into()),
                Some("step-1".into()),
            );
            let record = DecisionAuditRecord {
                tenant_id: "tenant-a".into(),
                trace_id: "trace-1".into(),
                policy_id: "policy".into(),
                policy_version: "v1".into(),
                policy_digest: "policy-digest".into(),
                input_digest: "input-digest".into(),
                snapshot_digest: Some("snapshot-digest".into()),
                output_digest: "output-digest".into(),
                redacted_fields: vec!["ssn".into()],
                logical_time: 7,
            };
            sink.append(record.clone()).await.unwrap();
            sink.append(record).await.unwrap();
            let events = store.read("run-1").await.unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].kind, EventKind::DecisionEvaluated);
            let OrchestrationValue::Map(payload) = events[0].payload.clone().unwrap() else {
                panic!("expected audit payload map");
            };
            assert_eq!(
                payload["input_digest"],
                OrchestrationValue::text("input-digest")
            );
            assert!(!payload.contains_key("input"));
            assert_eq!(
                payload["redacted_fields"],
                OrchestrationValue::List(vec![OrchestrationValue::text("ssn")])
            );
        });
    }

    #[test]
    fn event_store_audit_sink_rejects_logical_time_overflow_before_append() {
        futures::executor::block_on(async {
            let store = Arc::new(parrot_orchestration_runtime::MemoryEventStore::default());
            let sink = EventStoreDecisionAuditSink::new(store.clone(), "run-overflow", None, None);
            let error = sink
                .append(DecisionAuditRecord {
                    tenant_id: "tenant-a".into(),
                    trace_id: "trace-overflow".into(),
                    policy_id: "policy".into(),
                    policy_version: "v1".into(),
                    policy_digest: "policy-digest".into(),
                    input_digest: "input-digest".into(),
                    snapshot_digest: None,
                    output_digest: "output-digest".into(),
                    redacted_fields: Vec::new(),
                    logical_time: i64::MAX as u64 + 1,
                })
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                DecisionAuditError::Decode(message)
                    if message == "audit logical_time exceeds signed integer range"
            ));
            assert!(store.read("run-overflow").await.unwrap().is_empty());
        });
    }

    #[test]
    fn audit_exporter_pages_events_and_reconstructs_only_redacted_records() {
        futures::executor::block_on(async {
            #[derive(Default)]
            struct Publisher {
                records: std::sync::Mutex<Vec<(String, DecisionAuditRecord)>>,
            }
            #[async_trait]
            impl DecisionAuditPublisher for Publisher {
                async fn publish(
                    &self,
                    event_id: &str,
                    record: DecisionAuditRecord,
                ) -> Result<(), DecisionAuditError> {
                    self.records
                        .lock()
                        .expect("publisher lock")
                        .push((event_id.into(), record));
                    Ok(())
                }
            }

            let store = Arc::new(parrot_orchestration_runtime::MemoryEventStore::default());
            let sink = EventStoreDecisionAuditSink::new(
                store.clone(),
                "run-2",
                Some("decision-node".into()),
                Some("step-1".into()),
            );
            sink.append(DecisionAuditRecord {
                tenant_id: "tenant-a".into(),
                trace_id: "trace-2".into(),
                policy_id: "policy".into(),
                policy_version: "v1".into(),
                policy_digest: "policy-digest".into(),
                input_digest: "input-digest".into(),
                snapshot_digest: None,
                output_digest: "output-digest".into(),
                redacted_fields: vec!["email".into()],
                logical_time: 9,
            })
            .await
            .unwrap();
            store
                .append(OrchestrationEvent {
                    event_id: "other-event".into(),
                    run_id: "run-2".into(),
                    step_id: None,
                    node_id: None,
                    kind: EventKind::NodeStarted,
                    payload: None,
                })
                .await
                .unwrap();

            let publisher = Arc::new(Publisher::default());
            let exporter = EventStoreDecisionAuditExporter::new(store, publisher.clone());
            let empty = exporter.export_page("run-2", None, 0).await.unwrap();
            assert_eq!(empty.exported, 0);
            assert!(empty.next.is_some());
            let page = exporter.export_page("run-2", None, 10).await.unwrap();
            assert_eq!(page.exported, 1);
            assert!(page.next.is_none());
            let records = publisher.records.lock().expect("publisher lock");
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].1.input_digest, "input-digest");
            assert_eq!(records[0].1.redacted_fields, vec!["email"]);
        });
    }

    #[tokio::test]
    async fn audit_exporter_cursor_store_does_not_advance_on_publish_failure() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FailingOncePublisher {
            fail_once: AtomicBool,
            published: std::sync::Mutex<Vec<String>>,
        }

        #[async_trait]
        impl DecisionAuditPublisher for FailingOncePublisher {
            async fn publish(
                &self,
                event_id: &str,
                _record: DecisionAuditRecord,
            ) -> Result<(), DecisionAuditError> {
                if self.fail_once.swap(false, Ordering::SeqCst) {
                    return Err(DecisionAuditError::Store("publisher unavailable".into()));
                }
                self.published
                    .lock()
                    .expect("published lock")
                    .push(event_id.into());
                Ok(())
            }
        }

        let event_store = Arc::new(parrot_orchestration_runtime::MemoryEventStore::default());
        let sink = EventStoreDecisionAuditSink::new(
            event_store.clone(),
            "run-cursor",
            Some("decision-node".into()),
            Some("step-1".into()),
        );
        sink.append(DecisionAuditRecord {
            tenant_id: "tenant-a".into(),
            trace_id: "trace-cursor".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            policy_digest: "policy-digest".into(),
            input_digest: "input-digest".into(),
            snapshot_digest: None,
            output_digest: "output-digest".into(),
            redacted_fields: vec![],
            logical_time: 1,
        })
        .await
        .unwrap();

        let publisher = Arc::new(FailingOncePublisher {
            fail_once: AtomicBool::new(true),
            published: std::sync::Mutex::new(Vec::new()),
        });
        let exporter = EventStoreDecisionAuditExporter::new(event_store.clone(), publisher.clone());
        let cursors = MemoryDecisionAuditCursorStore::default();
        assert!(exporter
            .export_page_with_cursor_store("run-cursor", &cursors, 10)
            .await
            .is_err());
        assert_eq!(cursors.load("run-cursor").await.unwrap(), None);

        let page = exporter
            .export_page_with_cursor_store("run-cursor", &cursors, 10)
            .await
            .unwrap();
        assert_eq!(page.exported, 1);
        assert_eq!(publisher.published.lock().unwrap().len(), 1);

        let next = EventCursor {
            run_id: "run-cursor".into(),
            offset: 1,
        };
        assert!(page.next.is_none());
        assert_eq!(
            cursors.load("run-cursor").await.unwrap(),
            Some(next.clone())
        );
        for limit in [0, 10] {
            let empty = exporter
                .export_page_with_cursor_store("run-cursor", &cursors, limit)
                .await
                .unwrap();
            assert_eq!(empty.exported, 0);
            assert_eq!(
                cursors.load("run-cursor").await.unwrap(),
                Some(next.clone())
            );
        }
        let mut later = event_store.read("run-cursor").await.unwrap().pop().unwrap();
        let mut skipped = later.clone();
        skipped.event_id = "non-audit".into();
        skipped.kind = EventKind::RunCompleted;
        event_store.append(skipped).await.unwrap();
        later.event_id = "later".into();
        event_store.append(later).await.unwrap();
        let page = exporter
            .export_page_with_cursor_store("run-cursor", &cursors, 10)
            .await
            .unwrap();
        assert_eq!(page.exported, 1);
        assert_eq!(publisher.published.lock().unwrap().len(), 2);
        assert_eq!(cursors.load("run-cursor").await.unwrap().unwrap().offset, 3);
        assert!(cursors
            .compare_and_set("run-cursor", None, Some(next))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn file_audit_cursor_store_is_restart_safe_and_fenced() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-cursor-{}-{}",
            std::process::id(),
            FILE_CURSOR_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let store = FileDecisionAuditCursorStore::new(&root).unwrap();
        let cursor = EventCursor {
            run_id: "run-file-cursor".into(),
            offset: 7,
        };
        store
            .compare_and_set("run-file-cursor", None, Some(cursor.clone()))
            .await
            .unwrap();
        assert_eq!(
            store.load("run-file-cursor").await.unwrap(),
            Some(cursor.clone())
        );

        let reopened = FileDecisionAuditCursorStore::new(&root).unwrap();
        assert_eq!(
            reopened.load("run-file-cursor").await.unwrap(),
            Some(cursor.clone())
        );
        let advanced = EventCursor {
            run_id: "run-file-cursor".into(),
            offset: 8,
        };
        assert!(reopened
            .compare_and_set("run-file-cursor", None, Some(advanced.clone()))
            .await
            .is_err());
        reopened
            .compare_and_set("run-file-cursor", Some(cursor), Some(advanced.clone()))
            .await
            .unwrap();
        assert_eq!(
            reopened.load("run-file-cursor").await.unwrap(),
            Some(advanced)
        );
        reopened
            .compare_and_set(
                "run-file-cursor",
                Some(EventCursor {
                    run_id: "run-file-cursor".into(),
                    offset: 8,
                }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(reopened.load("run-file-cursor").await.unwrap(), None);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn file_audit_cursor_store_serializes_concurrent_cas_and_rejects_corruption() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-cursor-concurrent-{}-{}",
            std::process::id(),
            FILE_CURSOR_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let first = FileDecisionAuditCursorStore::new(&root).unwrap();
        let second = FileDecisionAuditCursorStore::new(&root).unwrap();
        let left_cursor = EventCursor {
            run_id: "run-race".into(),
            offset: 1,
        };
        let right_cursor = EventCursor {
            run_id: "run-race".into(),
            offset: 2,
        };
        let left = first.compare_and_set("run-race", None, Some(left_cursor.clone()));
        let right = second.compare_and_set("run-race", None, Some(right_cursor.clone()));
        let (left, right) = tokio::join!(left, right);
        assert_eq!(left.is_ok() as u8 + right.is_ok() as u8, 1);
        let current = first.load("run-race").await.unwrap().unwrap();
        assert!(current == left_cursor || current == right_cursor);

        let path = first.path("run-corrupt").unwrap();
        std::fs::write(path, b"not-json").unwrap();
        assert!(first.load("run-corrupt").await.is_err());
        assert!(first.load("../escape").await.is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn idempotent_audit_publisher_deduplicates_and_rejects_conflicts() {
        struct CountingPublisher {
            calls: std::sync::atomic::AtomicUsize,
        }

        #[async_trait]
        impl DecisionAuditPublisher for CountingPublisher {
            async fn publish(
                &self,
                _event_id: &str,
                _record: DecisionAuditRecord,
            ) -> Result<(), DecisionAuditError> {
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }

        let inner = Arc::new(CountingPublisher {
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let publisher = IdempotentDecisionAuditPublisher::new(inner.clone());
        let record = DecisionAuditRecord {
            tenant_id: "tenant-a".into(),
            trace_id: "trace-a".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            policy_digest: "policy-digest".into(),
            input_digest: "input-digest".into(),
            snapshot_digest: None,
            output_digest: "output-digest".into(),
            redacted_fields: vec![],
            logical_time: 1,
        };
        publisher.publish("event-1", record.clone()).await.unwrap();
        publisher.publish("event-1", record.clone()).await.unwrap();
        assert_eq!(publisher.accepted_len().await, 1);
        assert_eq!(inner.calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        let mut conflicting = record;
        conflicting.output_digest = "other-output".into();
        assert!(publisher.publish("event-1", conflicting).await.is_err());
        assert_eq!(inner.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn signing_audit_publisher_signs_canonical_record_and_rejects_tampering() {
        struct SignedCollector {
            received: std::sync::Mutex<Vec<(String, DecisionAuditRecord, DecisionAuditSignature)>>,
        }

        #[async_trait]
        impl SignedDecisionAuditPublisher for SignedCollector {
            async fn publish_signed(
                &self,
                event_id: &str,
                record: DecisionAuditRecord,
                signature: DecisionAuditSignature,
            ) -> Result<(), DecisionAuditError> {
                self.received.lock().expect("signed collector lock").push((
                    event_id.into(),
                    record,
                    signature,
                ));
                Ok(())
            }
        }

        let signer = Arc::new(
            HmacSha256DecisionAuditSigner::new("audit-key-v1", b"local-test-secret")
                .expect("signer"),
        );
        let collector = Arc::new(SignedCollector {
            received: std::sync::Mutex::new(Vec::new()),
        });
        let publisher = SigningDecisionAuditPublisher::new(collector.clone(), signer.clone());
        let record = DecisionAuditRecord {
            tenant_id: "tenant-a".into(),
            trace_id: "trace-signature".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            policy_digest: "policy-digest".into(),
            input_digest: "input-digest".into(),
            snapshot_digest: None,
            output_digest: "output-digest".into(),
            redacted_fields: vec!["email".into()],
            logical_time: 42,
        };
        publisher
            .publish("event-signature", record.clone())
            .await
            .expect("signed publish");
        let received = collector.received.lock().expect("signed collector lock");
        assert_eq!(received.len(), 1);
        let (event_id, signed_record, signature) = &received[0];
        assert_eq!(event_id, "event-signature");
        assert_eq!(signed_record, &record);
        assert!(signer
            .verify(event_id, signed_record, signature)
            .expect("verify signature"));
        let mut tampered = signed_record.clone();
        tampered.output_digest = "tampered".into();
        assert!(!signer
            .verify(event_id, &tampered, signature)
            .expect("verify tampered signature"));
    }

    #[tokio::test]
    async fn file_audit_publisher_is_restart_safe_and_rejects_conflicting_retries() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-audit-{}-{}",
            std::process::id(),
            FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let publisher = FileDecisionAuditPublisher::new(&root).unwrap();
        let signer = HmacSha256DecisionAuditSigner::new("key-v1", b"secret").unwrap();
        let record = DecisionAuditRecord {
            tenant_id: "tenant-a".into(),
            trace_id: "trace-file".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            policy_digest: "policy-digest".into(),
            input_digest: "input-digest".into(),
            snapshot_digest: None,
            output_digest: "output-digest".into(),
            redacted_fields: vec!["email".into()],
            logical_time: 4,
        };
        let signature = signer.sign("event-file", &record).unwrap();
        publisher
            .publish_signed("event-file", record.clone(), signature.clone())
            .await
            .unwrap();

        let reopened = FileDecisionAuditPublisher::new(&root).unwrap();
        assert_eq!(
            reopened.load("event-file").unwrap(),
            Some((record.clone(), signature.clone()))
        );
        reopened
            .publish_signed("event-file", record.clone(), signature.clone())
            .await
            .unwrap();
        let mut conflicting = record;
        conflicting.output_digest = "different".into();
        assert!(reopened
            .publish_signed("event-file", conflicting, signature)
            .await
            .is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn file_audit_publisher_serializes_concurrent_event_admission() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-audit-concurrent-{}-{}",
            std::process::id(),
            FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let first = FileDecisionAuditPublisher::new(&root).unwrap();
        let second = FileDecisionAuditPublisher::new(&root).unwrap();
        let signer = HmacSha256DecisionAuditSigner::new("key-v1", b"secret").unwrap();
        let record = DecisionAuditRecord {
            tenant_id: "tenant-a".into(),
            trace_id: "trace-concurrent".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            policy_digest: "policy-digest".into(),
            input_digest: "input-digest".into(),
            snapshot_digest: None,
            output_digest: "output-digest".into(),
            redacted_fields: vec![],
            logical_time: 5,
        };
        let signature = signer.sign("event-concurrent", &record).unwrap();
        let left = first.publish_signed("event-concurrent", record.clone(), signature.clone());
        let right = second.publish_signed("event-concurrent", record.clone(), signature.clone());
        let (left, right) = tokio::join!(left, right);
        assert!(left.is_ok());
        assert!(right.is_ok());
        assert_eq!(
            first.load("event-concurrent").unwrap(),
            Some((record, signature))
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn file_audit_publisher_reports_corrupt_records() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-audit-corrupt-{}-{}",
            std::process::id(),
            FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let publisher = FileDecisionAuditPublisher::new(&root).unwrap();
        std::fs::write(publisher.record_path("event-corrupt").unwrap(), b"not-json").unwrap();
        assert!(publisher.load("event-corrupt").is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn stale_audit_lock_is_reclaimed_by_atomic_rename() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-audit-reclaim-{}-{}",
            std::process::id(),
            FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("event.lock");
        fs::write(&path, b"stale").unwrap();
        assert!(reclaim_stale_lock(&path));
        assert!(!path.exists());
        assert!(!root.read_dir().unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains("reclaim")));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_audit_lock_keeps_live_owner_and_fences_replacement() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-audit-lock-{}-{}",
            std::process::id(),
            FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let publisher = FileDecisionAuditPublisher::new(&root)
            .unwrap()
            .with_lock_policy(Duration::from_millis(20), Duration::from_millis(1));
        let lock_path = publisher.lock_path("event-lock").unwrap();
        fs::write(&lock_path, b"corrupt-lock").unwrap();
        assert!(publisher.acquire_lock("event-lock").is_err());
        assert_eq!(fs::read(&lock_path).unwrap(), b"corrupt-lock");
        fs::write(
            &lock_path,
            serde_json::to_vec(&FileLockRecord {
                owner_pid: std::process::id(),
                token: "live-owner".into(),
                created_unix_ms: now_unix_ms().saturating_sub(60_000),
            })
            .unwrap(),
        )
        .unwrap();
        assert!(publisher.acquire_lock("event-lock").is_err());

        fs::write(
            &lock_path,
            serde_json::to_vec(&FileLockRecord {
                owner_pid: std::process::id().saturating_add(1_000_000),
                token: "dead-owner".into(),
                created_unix_ms: now_unix_ms().saturating_sub(60_000),
            })
            .unwrap(),
        )
        .unwrap();
        let guard = publisher.acquire_lock("event-lock").unwrap();
        let replacement = FileLockRecord {
            owner_pid: std::process::id(),
            token: "replacement-owner".into(),
            created_unix_ms: now_unix_ms(),
        };
        fs::write(&lock_path, serde_json::to_vec(&replacement).unwrap()).unwrap();
        drop(guard);
        assert_eq!(
            serde_json::from_slice::<FileLockRecord>(&fs::read(&lock_path).unwrap())
                .unwrap()
                .token,
            "replacement-owner"
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_cursor_lock_keeps_live_owner_and_fences_replacement() {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-cursor-lock-{}-{}",
            std::process::id(),
            FILE_CURSOR_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let store = FileDecisionAuditCursorStore::new(&root)
            .unwrap()
            .with_lock_policy(Duration::from_millis(20), Duration::from_millis(1));
        let lock_path = store.lock_path("run-lock").unwrap();
        fs::write(
            &lock_path,
            serde_json::to_vec(&FileLockRecord {
                owner_pid: std::process::id(),
                token: "live-owner".into(),
                created_unix_ms: now_unix_ms().saturating_sub(60_000),
            })
            .unwrap(),
        )
        .unwrap();
        assert!(store.acquire_lock("run-lock").is_err());

        fs::write(
            &lock_path,
            serde_json::to_vec(&FileLockRecord {
                owner_pid: std::process::id().saturating_add(1_000_000),
                token: "dead-owner".into(),
                created_unix_ms: now_unix_ms().saturating_sub(60_000),
            })
            .unwrap(),
        )
        .unwrap();
        let guard = store.acquire_lock("run-lock").unwrap();
        let replacement = FileLockRecord {
            owner_pid: std::process::id(),
            token: "replacement-owner".into(),
            created_unix_ms: now_unix_ms(),
        };
        fs::write(&lock_path, serde_json::to_vec(&replacement).unwrap()).unwrap();
        drop(guard);
        assert_eq!(
            serde_json::from_slice::<FileLockRecord>(&fs::read(&lock_path).unwrap())
                .unwrap()
                .token,
            "replacement-owner"
        );
        fs::remove_dir_all(root).unwrap();
    }

    fn archive_item(
        signer: &HmacSha256DecisionAuditSigner,
        event_id: &str,
        tenant_id: &str,
    ) -> DecisionAuditArchiveRecord {
        let record = DecisionAuditRecord {
            tenant_id: tenant_id.into(),
            trace_id: format!("trace-{event_id}"),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            policy_digest: "policy-digest".into(),
            input_digest: format!("input-{event_id}"),
            output_digest: format!("output-{event_id}"),
            snapshot_digest: None,
            redacted_fields: vec!["email".into()],
            logical_time: 1,
        };
        DecisionAuditArchiveRecord {
            event_id: event_id.into(),
            signature: signer.sign(event_id, &record).unwrap(),
            record,
        }
    }

    fn archive_root() -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "parrot-decision-audit-archive-{}-{}",
            std::process::id(),
            FILE_AUDIT_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        root
    }

    #[test]
    fn file_audit_archive_distinguishes_empty_scope_from_storage_failure() {
        let root = archive_root();
        let archive = FileDecisionAuditArchive::new(&root).unwrap();
        assert!(archive
            .list_segments("tenant", "consumer")
            .unwrap()
            .is_empty());
        fs::write(archive.scope_path("tenant", "consumer"), b"not a directory").unwrap();
        let result = archive.list_segments("tenant", "consumer");
        fs::remove_dir_all(&root).unwrap();
        assert!(matches!(result, Err(DecisionAuditArchiveError::Store(_))));
        assert!(matches!(
            archive.list_segments("tenant", "consumer"),
            Err(DecisionAuditArchiveError::Store(_))
        ));
    }

    fn archive_fixture() -> (
        FileDecisionAuditArchive,
        PathBuf,
        DecisionAuditArchiveEnvelope,
    ) {
        let archive = FileDecisionAuditArchive::new(archive_root()).unwrap();
        let signer = HmacSha256DecisionAuditSigner::new("archive-key", b"archive-secret").unwrap();
        let records = vec![
            archive_item(&signer, "event-2", "tenant"),
            archive_item(&signer, "event-1", "tenant"),
        ];
        let manifest = archive
            .write_segment("tenant", "consumer", records.clone())
            .unwrap();
        let path = archive
            .scope_path("tenant", "consumer")
            .join(format!("{}.segment.json", manifest.archive_id));
        (
            archive,
            path,
            DecisionAuditArchiveEnvelope { manifest, records },
        )
    }

    #[test]
    fn file_audit_archive_retries_reject_damaged_manifest() {
        let (archive, path, mut envelope) = archive_fixture();
        envelope.manifest.record_count += 1;
        let bytes = serde_json::to_vec(&envelope).unwrap();
        fs::write(&path, &bytes).unwrap();
        let retry = archive.write_segment("tenant", "consumer", envelope.records);
        assert_eq!(fs::read(path).unwrap(), bytes);
        fs::remove_dir_all(archive.root()).unwrap();
        assert!(matches!(retry, Err(DecisionAuditArchiveError::Decode(_))));
    }

    #[test]
    fn file_audit_archive_rechecks_event_boundaries_against_payload() {
        let (archive, path, original) = archive_fixture();
        let results = [true, false].map(|first| {
            let mut changed = original.clone();
            if first {
                changed.manifest.first_event_id = "event-1".into();
            } else {
                changed.manifest.last_event_id = "event-2".into();
            }
            fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
            archive.load_segment(&changed.manifest)
        });
        fs::remove_dir_all(archive.root()).unwrap();
        for result in results {
            assert!(matches!(result, Err(DecisionAuditArchiveError::Decode(_))));
        }
    }

    #[test]
    fn file_audit_archive_list_rejects_foreign_and_misnamed_segments() {
        let (archive, path, _) = archive_fixture();
        let mut results = vec![];
        for (tenant, consumer) in [("other", "consumer"), ("tenant", "other")] {
            let scope = archive.scope_path(tenant, consumer);
            fs::create_dir(&scope).unwrap();
            fs::copy(&path, scope.join(path.file_name().unwrap())).unwrap();
            results.push(archive.list_segments(tenant, consumer));
        }
        for name in ["wrong.segment.json", "unrelated.json"] {
            let wrong = path.with_file_name(name);
            fs::copy(&path, &wrong).unwrap();
            results.push(archive.list_segments("tenant", "consumer"));
            fs::remove_file(wrong).unwrap();
        }
        fs::remove_dir_all(archive.root()).unwrap();
        for result in results {
            assert!(matches!(result, Err(DecisionAuditArchiveError::Decode(_))));
        }
    }

    #[test]
    fn file_audit_archive_list_rechecks_payload_and_manifest() {
        let (archive, path, original) = archive_fixture();
        let mut results = vec![];
        for case in 0..6 {
            let mut changed = original.clone();
            match case {
                0 => changed.records[0].record.trace_id = "changed".into(),
                1 => changed.manifest.payload_sha256 = "0".repeat(64),
                2 => changed.manifest.record_count += 1,
                3 => changed.manifest.last_event_id = "event-2".into(),
                4 => changed.records.clear(),
                _ => changed.manifest.archive_id = "1".repeat(64),
            }
            fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
            results.push(archive.list_segments("tenant", "consumer"));
        }
        fs::write(path, b"{").unwrap();
        results.push(archive.list_segments("tenant", "consumer"));
        fs::remove_dir_all(archive.root()).unwrap();
        for result in results {
            assert!(matches!(result, Err(DecisionAuditArchiveError::Decode(_))));
        }
    }

    #[test]
    fn file_audit_archive_verifies_before_write_and_after_reopen() {
        let signer = Arc::new(HmacSha256DecisionAuditSigner::new("key", b"test-secret").unwrap());
        let root = archive_root();
        let archive = FileDecisionAuditArchive::new(&root)
            .unwrap()
            .with_verifier(signer.clone());
        let record = archive_item(&signer, "event", "tenant");
        let mut changed = record.clone();
        changed.record.trace_id = "changed".into();
        assert!(matches!(
            archive.write_segment("tenant", "consumer", vec![changed]),
            Err(DecisionAuditArchiveError::Decode(_))
        ));
        assert!(archive
            .list_segments("tenant", "consumer")
            .unwrap()
            .is_empty());
        let manifest = archive
            .write_segment("tenant", "consumer", vec![record.clone()])
            .unwrap();
        let reopened = FileDecisionAuditArchive::new(&root).unwrap();
        let mut keys = BTreeMap::new();
        keys.insert(
            "key".to_owned(),
            HmacSha256DecisionAuditSigner::new("key", b"test-secret").unwrap(),
        );
        let trusted = reopened.clone().with_verifier(Arc::new(keys));
        assert_eq!(
            trusted.load_segment(&manifest).unwrap(),
            vec![record.clone()]
        );
        assert_eq!(
            trusted
                .write_segment("tenant", "consumer", vec![record.clone()])
                .unwrap(),
            manifest
        );
        let revoked = reopened
            .with_verifier(Arc::new(
                BTreeMap::<String, HmacSha256DecisionAuditSigner>::new(),
            ));
        assert!(matches!(
            revoked.load_segment(&manifest),
            Err(DecisionAuditArchiveError::Decode(_))
        ));
        assert!(matches!(
            revoked.list_segments("tenant", "consumer"),
            Err(DecisionAuditArchiveError::Decode(_))
        ));
        assert!(matches!(
            revoked.write_segment("tenant", "consumer", vec![record]),
            Err(DecisionAuditArchiveError::Decode(_))
        ));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_audit_archive_rejects_verifier_outage_on_retry() {
        struct Unavailable;
        impl DecisionAuditVerifier for Unavailable {
            fn verify(
                &self,
                _: &str,
                _: &DecisionAuditRecord,
                _: &DecisionAuditSignature,
            ) -> Result<bool, DecisionAuditError> {
                Err(DecisionAuditError::Store("unavailable".into()))
            }
        }
        let (archive, path, envelope) = archive_fixture();
        let bytes = fs::read(&path).unwrap();
        let offline = archive.with_verifier(Arc::new(Unavailable));
        assert!(matches!(
            offline.write_segment("tenant", "consumer", envelope.records),
            Err(DecisionAuditArchiveError::Store(_))
        ));
        assert!(matches!(
            offline.list_segments("tenant", "consumer"),
            Err(DecisionAuditArchiveError::Store(_))
        ));
        assert!(matches!(
            offline.load_segment(&envelope.manifest),
            Err(DecisionAuditArchiveError::Store(_))
        ));
        assert_eq!(fs::read(path).unwrap(), bytes);
        fs::remove_dir_all(offline.root()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn file_audit_archive_rejects_symlinked_segments_and_scopes() {
        use std::os::unix::fs::symlink;
        let (archive, path, envelope) = archive_fixture();
        let scope = path.parent().unwrap();
        let moved = archive.root().join("moved");
        fs::rename(&path, &moved).unwrap();
        symlink(&moved, &path).unwrap();
        for move_scope in [false, true] {
            if move_scope {
                fs::remove_file(&path).unwrap();
                fs::rename(&moved, &path).unwrap();
                fs::rename(scope, &moved).unwrap();
                symlink(&moved, scope).unwrap();
            }
            assert!(archive.load_segment(&envelope.manifest).is_err());
            assert!(archive.list_segments("tenant", "consumer").is_err());
            assert!(archive
                .write_segment("tenant", "consumer", envelope.records.clone())
                .is_err());
        }
        fs::remove_dir_all(archive.root()).unwrap();
    }

    #[test]
    fn file_audit_archive_is_restart_safe_and_rejects_tampering() {
        let root = archive_root();
        let archive = FileDecisionAuditArchive::new(&root).unwrap();
        let signer = HmacSha256DecisionAuditSigner::new("archive-key", b"archive-secret").unwrap();
        let records = vec![
            archive_item(&signer, "event-1", "tenant-a"),
            archive_item(&signer, "event-2", "tenant-a"),
        ];
        let manifest = archive
            .write_segment("tenant-a", "compliance", records.clone())
            .unwrap();
        assert_eq!(archive.load_segment(&manifest).unwrap(), records);
        assert_eq!(
            archive.list_segments("tenant-a", "compliance").unwrap(),
            vec![manifest.clone()]
        );

        let reopened = FileDecisionAuditArchive::new(&root).unwrap();
        assert_eq!(
            reopened
                .write_segment("tenant-a", "compliance", records.clone())
                .unwrap(),
            manifest
        );

        let path = reopened
            .scope_path("tenant-a", "compliance")
            .join(format!("{}.segment.json", manifest.archive_id));
        let mut bytes = fs::read(&path).unwrap();
        let needle = b"output-event-1";
        let offset = bytes
            .windows(needle.len())
            .position(|window| window == needle)
            .unwrap();
        bytes[offset] = b'X';
        fs::write(path, bytes).unwrap();
        assert!(matches!(
            reopened.load_segment(&manifest),
            Err(DecisionAuditArchiveError::Decode(_))
        ));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_audit_archive_concurrent_same_segment_is_idempotent() {
        let root = archive_root();
        let archive = FileDecisionAuditArchive::new(&root)
            .unwrap()
            .with_lock_policy(Duration::from_secs(2), Duration::from_millis(10));
        let signer = HmacSha256DecisionAuditSigner::new("archive-key", b"archive-secret").unwrap();
        let records = vec![archive_item(&signer, "event-1", "tenant-a")];
        let left = archive.clone();
        let right = archive.clone();
        let left_records = records.clone();
        let right_records = records.clone();
        let (left, right) = std::thread::scope(|scope| {
            let first = scope.spawn(|| left.write_segment("tenant-a", "consumer", left_records));
            let second = scope.spawn(|| right.write_segment("tenant-a", "consumer", right_records));
            (first.join().unwrap(), second.join().unwrap())
        });
        assert_eq!(left.unwrap(), right.unwrap());
        assert_eq!(
            archive.list_segments("tenant-a", "consumer").unwrap().len(),
            1
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn file_audit_archive_rejects_empty_duplicate_and_foreign_records() {
        let root = archive_root();
        let archive = FileDecisionAuditArchive::new(&root).unwrap();
        let signer = HmacSha256DecisionAuditSigner::new("archive-key", b"archive-secret").unwrap();
        assert!(archive
            .write_segment("tenant-a", "consumer", Vec::new())
            .is_err());
        let first = archive_item(&signer, "event-1", "tenant-a");
        assert!(archive
            .write_segment("tenant-a", "consumer", vec![first.clone(), first])
            .is_err());
        assert!(archive
            .write_segment(
                "tenant-a",
                "consumer",
                vec![archive_item(&signer, "event-foreign", "tenant-b")]
            )
            .is_err());
        assert!(matches!(
            archive.load_segment(&DecisionAuditArchiveManifest {
                archive_id: "../../outside".into(),
                tenant_id: "tenant-a".into(),
                consumer_id: "consumer".into(),
                first_event_id: "event".into(),
                last_event_id: "event".into(),
                record_count: 1,
                payload_sha256: "../../outside".into(),
                created_unix_ms: 0,
            }),
            Err(DecisionAuditArchiveError::Decode(_))
        ));
        fs::remove_dir_all(root).unwrap();
    }
}
