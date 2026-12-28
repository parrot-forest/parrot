//! One workflow activity bound to one started remote worker claim.
use super::*;
use parrot_workflow_core::activity::{
    ActivityError, ActivityKey, ActivityRecord, ActivityStore, ActivityUpdate,
};

type ActivityResult<T> = std::result::Result<T, ActivityError>;

#[derive(Clone)]
pub struct ClaimedActivityStore {
    queue: PostgresWorkerQueue,
    worker: String,
    item: WorkItem,
    db: PostgresAtomicDurableStore,
}

fn worker_error(e: WorkerError) -> ActivityError {
    match e {
        WorkerError::StaleWorker | WorkerError::Rejected(_) => ActivityError::Conflict,
        WorkerError::OutcomeUnknown(_) => ActivityError::Unknown,
        WorkerError::Store(_) => ActivityError::Storage,
    }
}

impl PostgresWorkerQueue {
    /// Construct during binding. Each operation checks the committed start,
    /// not the lease expiration supplied in this untrusted snapshot.
    pub fn activity_store(&self, worker: &str, item: &WorkItem) -> Result<ClaimedActivityStore> {
        if worker.trim().is_empty()
            || item.fencing_token == 0
            || item.context.application_id != self.app
            || item.context.runtime_id != self.runtime
            || item.context.run_id != item.run_id
            || item.context.tenant_id != item.tenant_id
            || item.context.node_id != item.node.id
        {
            return Err(WorkerError::StaleWorker);
        }
        Ok(ClaimedActivityStore {
            queue: self.clone(),
            worker: worker.into(),
            item: item.clone(),
            db: PostgresAtomicDurableStore::new(
                self.pool.clone(),
                DurableNamespace::new(&self.app, &self.runtime, &item.tenant_id, &item.run_id),
            ),
        })
    }
}

impl ClaimedActivityStore {
    async fn begin(&self, key: &ActivityKey) -> ActivityResult<(Tx<'_>, PgRow)> {
        let item = &self.item;
        let ctx = &item.context;
        if key.application_id != ctx.application_id
            || key.runtime_id != ctx.runtime_id
            || key.tenant_id != ctx.tenant_id
            || key.run_id != ctx.run_id
            || key.flow_version != ctx.flow_version
            || key.activity_id != ctx.node_id
            || key.step_id != ctx.step_id
        {
            return Err(ActivityError::Conflict);
        }
        let mut tx = self
            .db
            .pool
            .begin()
            .await
            .map_err(|_| ActivityError::Storage)?;
        self.db
            .lock_run(&mut tx, &key.run_id)
            .await
            .map_err(|_| ActivityError::Storage)?;
        let (row, _) = self
            .queue
            .active(&mut tx, &item.work_id, item.fencing_token)
            .await
            .map_err(worker_error)?;
        let mut saved: WorkItem =
            serde_json::from_value(row.get("item")).map_err(|_| ActivityError::Storage)?;
        saved.fencing_token = item.fencing_token;
        saved.lease_expires_unix_ms = item.lease_expires_unix_ms;
        if saved != *item
            || row.get::<String, _>("owner") != self.worker
            || !row.get::<bool, _>("started")
            || row.get::<Option<serde_json::Value>, _>("result").is_some()
            || row.get::<Option<String>, _>("operation_id").is_none()
        {
            return Err(ActivityError::Conflict);
        }
        self.queue
            .authorize(&mut tx, item)
            .await
            .map_err(worker_error)?;
        if self
            .queue
            .cancel_pending(&mut tx, item)
            .await
            .map_err(worker_error)?
        {
            return Err(ActivityError::Cancelled);
        }
        Ok((tx, row))
    }

    async fn commit(
        &self,
        mut tx: Tx<'_>,
        row: &PgRow,
        valid_until: Option<u64>,
    ) -> ActivityResult<()> {
        self.db
            .verify_run_lease(&mut tx, &self.item.run_id, Some(row.get("run_fence")))
            .await
            .map_err(|_| ActivityError::Conflict)?;
        let expires = row.get::<i64, _>("expires") as u64;
        super::super::activity::check_activity_expiry(
            &mut tx,
            Some(valid_until.unwrap_or(expires).min(expires)),
        )
        .await?;
        tx.commit().await.map_err(|_| ActivityError::Unknown)
    }
}

#[async_trait]
impl ActivityStore for ClaimedActivityStore {
    async fn load_activity(&self, key: &ActivityKey) -> ActivityResult<Option<ActivityRecord>> {
        let (mut tx, claim) = self.begin(key).await?;
        let id = crate::event_digest(key).map_err(|_| ActivityError::Invalid)?;
        let row=sqlx::query_as("select revision,record from orchestration_activities
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and identity=$5")
            .bind(&key.application_id).bind(&key.runtime_id).bind(&key.tenant_id).bind(&key.run_id).bind(id.as_slice())
            .fetch_optional(&mut *tx).await.map_err(|_|ActivityError::Storage)?;
        let record = super::super::activity::decode(key, row)?;
        self.commit(tx, &claim, None).await?;
        Ok(record)
    }

    async fn update_activity(
        &self,
        key: &ActivityKey,
        expected: u64,
        update: ActivityUpdate,
    ) -> ActivityResult<ActivityRecord> {
        if matches!(update, ActivityUpdate::Reconcile { .. }) {
            return Err(ActivityError::Conflict);
        }
        let (mut tx, claim) = self.begin(key).await?;
        let ctx = &self.item.context;
        let (next, valid_until) = self
            .db
            .write_activity(&mut tx, key, expected, update)
            .await?;
        if next.worker != self.worker
            || next.attempt != ctx.attempt
            || Some(&next.operation_id) != claim.get::<Option<String>, _>("operation_id").as_ref()
            || next.input_digest
                != crate::event_digest(&(&self.item.node, &ctx.input, &ctx.state, &ctx.metadata))
                    .map_err(|_| ActivityError::Invalid)?
            || next.deadline_unix_ms > claim.get::<i64, _>("deadline") as u64
        {
            return Err(ActivityError::Conflict);
        }
        self.commit(tx, &claim, valid_until).await?;
        Ok(next)
    }
}
