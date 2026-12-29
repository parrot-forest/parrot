//! The redacted subscription log, watermark and acknowledgements travel in
//! the same fsync + rename as the recovery record. No second writer lock.
use super::*;
use parrot_orchestration_core::EventEnvelope;
use parrot_orchestration_runtime::feed::{
    check_scope, EventFeed, FeedPage, FeedSnapshot, LocalFeed,
};

#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub(super) struct StoredFeed {
    log: LocalFeed,
    digest: [u8; 32],
}

fn digest(
    ns: &DurableNamespace,
    run: &str,
    log: &LocalFeed,
    events: &[parrot_orchestration_core::OrchestrationEvent],
) -> Result<[u8; 32], DurableError> {
    let bytes = serde_json::to_vec(&("file-feed-v1", ns, run, log, events))
        .map_err(|_| DurableError::Conflict)?;
    Ok(Sha256::digest(bytes).into())
}

impl FileAtomicDurableStore {
    fn scope(&self, run: &str) -> Result<&DurableNamespace, DurableError> {
        let ns = self.namespace.as_ref().ok_or(DurableError::Conflict)?;
        check_scope(ns, run)?;
        Ok(ns)
    }

    fn extract(&self, run: &str, row: &mut FileAtomicRecord) -> Result<LocalFeed, DurableError> {
        let ns = self.scope(run)?;
        if row.checkpoint.as_ref().is_some_and(|cp| {
            cp.run_id != run
                || cp
                    .admission
                    .as_ref()
                    .is_some_and(|a| a.context.tenant_id != ns.tenant_id)
        }) {
            return Err(DurableError::Conflict);
        }
        match (row.feed_version, row.feed.take()) {
            (Some(1), Some(saved)) => {
                if digest(ns, run, &saved.log, &row.events)? != saved.digest {
                    return Err(DurableError::Conflict);
                }
                saved.log.validate(ns, run)?;
                Ok(saved.log)
            }
            (None, None) => {
                let mut log = LocalFeed::default();
                // Old data lacks per-commit timestamps. Record imported events
                // with their import time, without inventing checkpoint versions.
                log.publish(ns, run, None, &row.events)?;
                Ok(log)
            }
            _ => Err(DurableError::Conflict),
        }
    }
    fn attach(
        &self,
        run: &str,
        row: &mut FileAtomicRecord,
        log: LocalFeed,
    ) -> Result<(), DurableError> {
        let digest = digest(self.scope(run)?, run, &log, &row.events)?;
        row.feed_version = Some(1);
        row.feed = Some(StoredFeed { log, digest });
        Ok(())
    }
    pub(super) fn stage(
        &self,
        run: &str,
        row: &mut FileAtomicRecord,
        cp: Option<&RunCheckpoint>,
        added: Vec<parrot_orchestration_core::OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        if added.iter().any(is_workflow_input) {
            return Err(DurableError::Conflict);
        }
        // A fixed file namespace can also be a service catalog. Existing
        // control-plane keys inside that directory are private recovery data,
        // never members of the named run's public feed.
        if self
            .namespace
            .as_ref()
            .is_none_or(|ns| !ns.run_id.is_empty() && ns.run_id != run)
        {
            if row.feed.is_some() || row.feed_version.is_some() {
                return Err(DurableError::Conflict);
            }
            row.events.extend(added);
            return Ok(());
        }
        // Service metadata such as continuation cursors are not executions.
        if row.feed.is_none()
            && row.feed_version.is_none()
            && row.events.is_empty()
            && added.is_empty()
            && cp.and_then(|c| c.admission.as_ref()).is_none()
        {
            return Ok(());
        }
        let mut log = self.extract(run, row)?;
        log.publish(self.scope(run)?, run, cp, &added)?;
        row.events.extend(added);
        self.attach(run, row, log)
    }

    async fn update_feed<T>(
        &self,
        run: &str,
        write: bool,
        op: impl FnOnce(&mut LocalFeed) -> Result<T, DurableError> + Send,
    ) -> Result<T, DurableError> {
        self.scope(run)?;
        // Fast path for ordinary readers. The file is replaced atomically.
        if !write {
            let mut row = self.load_record(run).await?;
            if row.feed.is_some() || row.events.is_empty() {
                return op(&mut self.extract(run, &mut row)?);
            }
        }
        let _local = self.store.lock.lock().await;
        self.store.ensure_root().await?;
        let _guard = self.store.acquire_file_lock("atomic", run).await?;
        let mut row = self.load_record(run).await?;
        let upgrade = row.feed.is_none() && !row.events.is_empty();
        let mut log = self.extract(run, &mut row)?;
        let result = op(&mut log)?;
        if write || upgrade {
            self.attach(run, &mut row, log)?;
            self.store
                .write(&self.store.path("atomic", run), &row)
                .await?;
        }
        Ok(result)
    }

    /// Move the monitor waterline. The full event stream remains replayable.
    pub async fn advance_feed_snapshot(
        &self,
        run: &str,
        expected: u64,
        through: u64,
    ) -> Result<(), DurableError> {
        self.update_feed(run, true, |f| f.advance(expected, through))
            .await
    }
}

#[async_trait]
impl EventFeed for FileAtomicDurableStore {
    fn feed_namespace(&self) -> Option<&DurableNamespace> {
        self.namespace.as_ref()
    }
    async fn read_feed(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        self.update_feed(run, false, |f| f.replay(after, limit))
            .await
    }
    async fn read_feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<FeedPage, DurableError> {
        self.update_feed(run, false, |f| f.page(after, limit)).await
    }
    async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError> {
        self.update_feed(run, false, |f| f.cursor(consumer)).await
    }
    async fn ack_feed(
        &self,
        run: &str,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError> {
        self.update_feed(run, true, |f| f.ack(consumer, sequence, event_id))
            .await
    }
    async fn ack_feed_snapshot(
        &self,
        run: &str,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        self.update_feed(run, true, |f| f.ack_snapshot(consumer, expected, snapshot))
            .await
    }
}
#[async_trait]
impl EventFeed for FileDurableServiceStore {
    fn feed_namespace(&self) -> Option<&DurableNamespace> {
        self.atomic.feed_namespace()
    }
    async fn read_feed(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        self.atomic.read_feed(run, after, limit).await
    }
    async fn read_feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<FeedPage, DurableError> {
        self.atomic.read_feed_page(run, after, limit).await
    }
    async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError> {
        self.atomic.feed_cursor(run, consumer).await
    }
    async fn ack_feed(
        &self,
        run: &str,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError> {
        self.atomic
            .ack_feed(run, consumer, sequence, event_id)
            .await
    }
    async fn ack_feed_snapshot(
        &self,
        run: &str,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        self.atomic
            .ack_feed_snapshot(run, consumer, expected, snapshot)
            .await
    }
}
