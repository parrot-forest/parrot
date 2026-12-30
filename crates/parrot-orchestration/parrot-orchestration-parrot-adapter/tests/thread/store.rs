use super::*;
use parrot_orchestration_core::OrchestrationEvent;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, DurableError, EventStore,
    MemoryAtomicDurableStore, RunCheckpoint,
};

#[derive(Default)]
pub(super) struct FaultStore {
    pub(super) hold: bool,
    pub(super) entered: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
    pub(super) inner: MemoryAtomicDurableStore,
    pub(super) lose_version: AtomicUsize,
    pub(super) lock_time: Mutex<Option<u64>>,
    pub(super) windows: Mutex<Vec<Option<std::ops::Range<u64>>>>,
}

#[async_trait]
impl AtomicDurableStore for FaultStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        self.commit_with_validity(request, None).await
    }

    async fn commit_with_validity(
        &self,
        request: DurableCommitRequest,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        if self.hold {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.windows.lock().unwrap().push(validity.clone());
        if let (Some(time), Some(window)) = (*self.lock_time.lock().unwrap(), &validity) {
            if !window.contains(&time) {
                return Err(DurableError::Fenced);
            }
        }
        let version = request.checkpoint.checkpoint_version;
        self.inner.commit_with_validity(request, validity).await?;
        if self.lose_version.load(Ordering::SeqCst) == version as usize {
            return Err(DurableError::Unknown {
                operation_id: "commit".into(),
                reason: "lost ack".into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl CheckpointStore for FaultStore {
    async fn load(&self, key: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.inner.load(key).await
    }
    async fn save(&self, row: RunCheckpoint) -> Result<(), DurableError> {
        self.inner.save(row).await
    }
}

#[async_trait]
impl EventStore for FaultStore {
    async fn append(&self, e: OrchestrationEvent) -> Result<(), DurableError> {
        self.inner.append(e).await
    }
    async fn read(&self, key: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        self.inner.read(key).await
    }
}
