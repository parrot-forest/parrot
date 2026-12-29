//! A lock-owning local test deployment. Never used for production admission.
use super::*;
use parrot_orchestration_runtime::{DurableRuntime, HealthStatus, InlineRuntime, RuntimeError};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone, Debug, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SingleProcessTestConfig {
    pub profile: String,
    pub durable: String,
    pub file_root: PathBuf,
    pub worker_count: u32,
    pub enable_fault_injection: bool,
}

/// Own the lock for the whole execution lifetime, including across awaits.
pub struct SingleProcessRuntime {
    runtime: DurableRuntime<FileAtomicDurableStore, FileIdempotencyStore>,
    fault: Option<Arc<AtomicBool>>,
    directory: Arc<PathBuf>,
    _lock: std::fs::File,
    running: tokio::sync::Mutex<()>,
}

impl SingleProcessTestConfig {
    pub fn validate(&self) -> Result<(), DurableError> {
        if self.profile != "single-process-test"
            || self.durable != "file"
            || !self.file_root.is_absolute()
            || self.worker_count != 1
            || self
                .file_root
                .components()
                .any(|part| matches!(part, std::path::Component::ParentDir))
        {
            return Err(DurableError::Store(
                "invalid single-process-test configuration".into(),
            ));
        }
        Ok(())
    }

    /// Acquire an exclusive local profile lock. Existing non-profile readers
    /// must be retired separately before using this directory.
    pub async fn start(
        &self,
        runtime: InlineRuntime,
        tenant: &str,
    ) -> Result<SingleProcessRuntime, DurableError> {
        self.validate()?;
        if tenant.len() > 1024
            || [runtime.application_id(), runtime.runtime_id(), tenant]
                .iter()
                .any(|v| v.trim().is_empty() || v.chars().any(char::is_control))
        {
            return Err(DurableError::Conflict);
        }
        let ns = DurableNamespace::new(runtime.application_id(), runtime.runtime_id(), tenant, "");
        let mut store = FileAtomicDurableStore::new_scoped(&self.file_root, &ns);
        store.store.ensure_root().await?;
        let directory = store.store.root.clone();
        let lock = tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join(".single-process.lock"))
            .await
            .map_err(FileStoreError::from)?
            .into_std()
            .await;
        lock.try_lock()
            .map_err(|_| DurableError::Store("single-process-test lock unavailable".into()))?;
        let fault = self
            .enable_fault_injection
            .then(|| Arc::new(AtomicBool::new(false)));
        store.store.fail_write = fault.clone();
        let idempotency = FileIdempotencyStore::new_scoped(&self.file_root, &ns);
        let runtime = DurableRuntime::new(runtime, Arc::new(store), Arc::new(idempotency))
            .with_tenant(tenant)
            .map_err(|_| DurableError::Conflict)?;
        eprintln!("WARNING: single-process-test uses local files and a single worker");
        Ok(SingleProcessRuntime {
            runtime,
            fault,
            directory,
            _lock: lock,
            running: Mutex::new(()),
        })
    }
}

impl SingleProcessRuntime {
    /// Arm one pre-write failure for the checkpoint store only.
    pub fn fail_next_write(&self) -> Result<(), DurableError> {
        let flag = self.fault.as_ref().ok_or(DurableError::Conflict)?;
        flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| DurableError::Conflict)?;
        Ok(())
    }

    pub async fn run(
        &self,
        key: &str,
        run: &str,
        input: parrot_orchestration_core::OrchestrationValue,
    ) -> Result<RunResult, RuntimeError> {
        let _single = self.running.lock().await;
        self.runtime.run(key, run, input).await
    }

    pub async fn checkpoint(&self, run: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.runtime.checkpoint(run).await
    }

    pub async fn health(&self) -> HealthStatus {
        let accessible = tokio::fs::metadata(self.directory.as_path())
            .await
            .is_ok_and(|m| m.is_dir() && !m.permissions().readonly());
        HealthStatus {
            live: true,
            ready: accessible && self.running.try_lock().is_ok(),
        }
    }
}
