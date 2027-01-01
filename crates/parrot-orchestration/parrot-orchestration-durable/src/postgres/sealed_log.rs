use super::*;
use parrot_orchestration_runtime::CheckpointStatus;

impl PostgresAtomicDurableStore {
    pub(super) async fn sealed_floor<'a>(
        &self,
        executor: impl sqlx::Executor<'a, Database = Postgres>,
        key: &str,
    ) -> Result<Option<EventRetention>, DurableError> {
        let ns = &self.namespace;
        let row: Option<(i64, Vec<u8>)> = sqlx::query_as(
            "select first_sequence,binding from orchestration_sealed_logs
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(key)
        .fetch_optional(executor)
        .await
        .map_err(sql_error)?;
        row.map(|(first, binding)| {
            Ok(EventRetention {
                first: usize::try_from(first).map_err(|_| DurableError::Conflict)?,
                binding: binding.try_into().map_err(|_| DurableError::Conflict)?,
            })
        })
        .transpose()
    }

    pub(super) async fn trim_sealed_log(
        &self,
        checkpoint: &RunCheckpoint,
        expected: EventRetention,
        total: usize,
        prefix: &[OrchestrationEvent],
    ) -> Result<(), DurableError> {
        let key = &checkpoint.run_id;
        self.check_run(key)?;
        let ns = &self.namespace;
        let end = expected
            .first
            .checked_add(prefix.len())
            .ok_or(DurableError::Conflict)?;
        if !checkpoint.completed
            || checkpoint.status != CheckpointStatus::Completed
            || !checkpoint.events.is_empty()
            || !(1..=256).contains(&prefix.len())
            || end >= total
        {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        self.lock_related_run(&mut tx, key).await?;
        let floor = self.sealed_floor(&mut *tx, key).await?;
        if floor.map_or(expected.first != 0, |current| current != expected)
            || self.production_enabled(&mut tx).await?
            || self.has_archive(&mut tx, key).await?
        {
            return Err(DurableError::Conflict);
        }
        let saved: Option<(i64, i64, serde_json::Value)> = sqlx::query_as(
            "select checkpoint_version,fencing_token,checkpoint from orchestration_runs
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for update",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        let (version, fence, document) = saved.ok_or(DurableError::Conflict)?;
        if u64::try_from(version).ok() != Some(checkpoint.checkpoint_version)
            || u64::try_from(fence).ok() != Some(checkpoint.fencing_token)
            || document != serde_json::to_value(checkpoint).map_err(json_error)?
        {
            return Err(DurableError::Conflict);
        }
        let first = sql_i64_usize(expected.first, "first retained event")?;
        let after = sql_i64_usize(end, "event window end")?;
        let high = sql_i64_usize(total, "event total")?;
        let counts: (i64, Option<i64>, Option<i64>) = sqlx::query_as(
            "select count(*),min(sequence),max(sequence) from orchestration_events
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(key)
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)?;
        if counts != (high - first, Some(first), Some(high - 1)) {
            return Err(DurableError::Conflict);
        }
        let rows: Vec<(i64, String, serde_json::Value)> = sqlx::query_as(
            "delete from orchestration_events where application_id=$1 and runtime_id=$2
             and tenant_id=$3 and run_id=$4 and sequence >= $5 and sequence < $6
             returning sequence,event_id,event",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(key)
        .bind(first)
        .bind(after)
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?;
        if rows.len() != prefix.len() {
            return Err(DurableError::Conflict);
        }
        for (sequence, id, value) in rows {
            let event = &prefix[(sequence - first) as usize];
            if &event.run_id != key
                || id != event.event_id
                || value != serde_json::to_value(event).map_err(json_error)?
            {
                return Err(DurableError::Conflict);
            }
        }
        sqlx::query(
            "insert into orchestration_sealed_logs
            (application_id,runtime_id,tenant_id,run_id,first_sequence,binding)
            values ($1,$2,$3,$4,$5,$6)
            on conflict(application_id,runtime_id,tenant_id,run_id)
            do update set first_sequence=excluded.first_sequence",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(key)
        .bind(after)
        .bind(expected.binding.as_slice())
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        self.verify_run_lease(&mut tx, key, None).await?;
        tx.commit().await.map_err(|_| DurableError::Unknown {
            operation_id: key.clone(),
            reason: "event retention commit not confirmed".into(),
        })
    }
}
