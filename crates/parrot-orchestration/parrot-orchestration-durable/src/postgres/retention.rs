//! Host-supplied, tenant-pinned cold storage for PostgreSQL event segments.
use super::*;
mod payload;
use parrot_orchestration_runtime::RetentionPolicy;
pub use payload::PayloadArchiveReport;
use sha2::{Digest, Sha256};
use std::{
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

/// The host supplies the storage capability. A database URI never selects a
/// filesystem path or opens a network connection. Writes must be durable and
/// create-only, accepting a replay of identical content.
#[async_trait]
pub trait EventArchive: Send + Sync {
    fn uri(&self) -> &str;
    async fn put(&self, key: [u8; 32], bytes: &[u8]) -> Result<(), DurableError>;
    async fn get(&self, key: [u8; 32]) -> Result<Vec<u8>, DurableError>;
}

/// Reference backend for a pre-provisioned, private directory. The host must
/// keep the directory and its ancestors under exclusive administrative control.
#[derive(Clone)]
pub struct FileEventArchive {
    root: PathBuf,
    uri: String,
}

fn storage_error(_: impl std::fmt::Display) -> DurableError {
    DurableError::Store("event archive I/O failed".into())
}

fn valid_uri(uri: &str) -> bool {
    uri.strip_prefix("archive://").is_some_and(|name| {
        (1..=128).contains(&name.len())
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    })
}

impl FileEventArchive {
    pub fn new(uri: &str, root: impl AsRef<Path>) -> Result<Self, DurableError> {
        if !cfg!(unix) {
            return Err(DurableError::Store(
                "file archive requires directory sync support".into(),
            ));
        }
        let root = root.as_ref();
        if !valid_uri(uri)
            || !root.is_absolute()
            || !root.symlink_metadata().map_err(storage_error)?.is_dir()
        {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            uri: uri.into(),
            root: root.canonicalize().map_err(storage_error)?,
        })
    }

    fn path(&self, key: [u8; 32]) -> PathBuf {
        self.root.join(format!("{:x}.segment", Sha256::digest(key)))
    }

    fn read(path: &Path) -> io::Result<Vec<u8>> {
        if !path.symlink_metadata()?.is_file() {
            return Err(io::Error::other("not a segment"));
        }
        let mut open = std::fs::OpenOptions::new();
        open.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.custom_flags(libc::O_NOFOLLOW);
        }
        let mut file = open.open(path)?;
        let mut result = Vec::new();
        file.read_to_end(&mut result)?;
        Ok(result)
    }
}

#[async_trait]
impl EventArchive for FileEventArchive {
    fn uri(&self) -> &str {
        &self.uri
    }
    async fn get(&self, key: [u8; 32]) -> Result<Vec<u8>, DurableError> {
        let path = self.path(key);
        tokio::task::spawn_blocking(move || Self::read(&path))
            .await
            .map_err(storage_error)?
            .map_err(storage_error)
    }
    async fn put(&self, key: [u8; 32], bytes: &[u8]) -> Result<(), DurableError> {
        let target = self.path(key);
        let root = self.root.clone();
        let body = bytes.to_vec();
        tokio::task::spawn_blocking(move || -> Result<(), DurableError> {
            let tmp = root.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
            let mut open = std::fs::OpenOptions::new();
            open.create_new(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                open.mode(0o600);
            }
            let mut file = open.open(&tmp).map_err(storage_error)?;
            let result = (|| {
                file.write_all(&body).map_err(storage_error)?;
                file.sync_all().map_err(storage_error)?;
                drop(file);
                match std::fs::hard_link(&tmp, &target) {
                    Ok(()) => Ok(()),
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        if Self::read(&target).map_err(storage_error)? != body {
                            return Err(DurableError::Conflict);
                        }
                        Ok(())
                    }
                    Err(e) => Err(storage_error(e)),
                }
            })();
            std::fs::remove_file(&tmp).map_err(storage_error)?;
            result?;
            #[cfg(unix)]
            std::fs::File::open(root)
                .and_then(|dir| dir.sync_all())
                .map_err(storage_error)?;
            Ok(())
        })
        .await
        .map_err(storage_error)?
    }
}

#[derive(Clone)]
pub(super) struct Binding {
    pub(super) policy: RetentionPolicy,
    pub(super) revision: i64,
    backend: Arc<dyn EventArchive>,
}

impl Binding {
    pub(super) fn new(
        policy: RetentionPolicy,
        backend: Arc<dyn EventArchive>,
    ) -> Result<Self, DurableError> {
        if !valid_uri(backend.uri())
            || policy.archive_uri.as_deref() != Some(backend.uri())
            || [
                policy.event_days,
                policy.checkpoint_days,
                policy.outbox_days,
                policy.unknown_days,
                policy.audit_days,
            ]
            .contains(&0)
        {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            policy,
            backend,
            revision: 0,
        })
    }
    pub(super) async fn pin(
        &mut self,
        pool: &PgPool,
        app: &str,
        runtime: &str,
        tenant: &str,
    ) -> Result<(), DurableError> {
        let policy = serde_json::to_value(&self.policy).map_err(json_error)?;
        let mut tx = pool.begin().await.map_err(sql_error)?;
        sqlx::query(
            "insert into orchestration_event_retention(application_id,runtime_id,tenant_id,policy)
            values ($1,$2,$3,$4) on conflict do nothing",
        )
        .bind(app)
        .bind(runtime)
        .bind(tenant)
        .bind(&policy)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        let revision: i64 = sqlx::query_scalar(
            "select revision from orchestration_event_retention
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and policy=$4 for share",
        )
        .bind(app)
        .bind(runtime)
        .bind(tenant)
        .bind(&policy)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Conflict)?;
        tx.commit().await.map_err(sql_error)?;
        self.revision = revision;
        Ok(())
    }
    fn key(&self, ns: &DurableNamespace, run: &str, first: i64, digest: [u8; 32]) -> [u8; 32] {
        Sha256::digest(
            serde_json::json!([
                "parrot:events:v1",
                self.policy.archive_uri,
                ns.application_id,
                ns.runtime_id,
                ns.tenant_id,
                run,
                first,
                digest
            ])
            .to_string(),
        )
        .into()
    }
    pub(super) async fn read(
        &self,
        ns: &DurableNamespace,
        run: &str,
        first: i64,
        digest: [u8; 32],
    ) -> Result<Vec<u8>, DurableError> {
        let key = self.key(ns, run, first, digest);
        self.fetch(key, digest).await
    }
    pub(super) async fn fetch(
        &self,
        key: [u8; 32],
        digest: [u8; 32],
    ) -> Result<Vec<u8>, DurableError> {
        let body = tokio::time::timeout(std::time::Duration::from_secs(30), self.backend.get(key))
            .await
            .map_err(storage_error)??;
        if Sha256::digest(&body)[..] != digest {
            return Err(DurableError::Conflict);
        }
        Ok(body)
    }
    pub(super) async fn publish(
        &self,
        ns: &DurableNamespace,
        first: i64,
        digest: [u8; 32],
        body: &[u8],
    ) -> Result<(), DurableError> {
        let key = self.key(ns, &ns.run_id, first, digest);
        self.publish_checked(key, digest, body).await
    }
    pub(super) async fn publish_checked(
        &self,
        key: [u8; 32],
        digest: [u8; 32],
        body: &[u8],
    ) -> Result<(), DurableError> {
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.backend.put(key, body),
        )
        .await
        .map_err(storage_error)??;
        if self.fetch(key, digest).await? != body {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }
}

impl PostgresAtomicDurableStore {
    pub(super) fn reader_binding(&self, row: &PgRow) -> Result<&Binding, DurableError> {
        let binding = self.archive.as_ref().ok_or(DurableError::Conflict)?;
        let uri: Option<String> = row.try_get("archive_uri").map_err(sql_error)?;
        if uri != binding.policy.archive_uri {
            return Err(DurableError::Conflict);
        }
        Ok(binding)
    }

    /// Configure a reader for the same logical archive as the tenant supervisor.
    /// This never enables deletion or changes the persisted policy.
    pub fn with_event_archive(
        mut self,
        policy: RetentionPolicy,
        archive: Arc<dyn EventArchive>,
    ) -> Result<Self, DurableError> {
        self.archive = Some(Binding::new(policy, archive)?);
        Ok(self)
    }
}
