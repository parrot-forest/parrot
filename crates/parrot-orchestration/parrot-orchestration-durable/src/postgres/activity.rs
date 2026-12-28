use super::PostgresAtomicDurableStore;
use async_trait::async_trait;
use parrot_workflow_core::activity::{
    ActivityError, ActivityKey, ActivityRecord, ActivityStore, ActivityUpdate,
};
use sqlx::{Postgres, Transaction};

fn storage(_: impl std::fmt::Display) -> ActivityError {
    ActivityError::Storage
}

impl PostgresAtomicDurableStore {
    fn activity_identity(&self, key: &ActivityKey) -> Result<[u8; 32], ActivityError> {
        self.check_run(&key.run_id)
            .map_err(|_| ActivityError::Conflict)?;
        let ns = &self.namespace;
        if ns.application_id != key.application_id
            || ns.runtime_id != key.runtime_id
            || ns.tenant_id != key.tenant_id
        {
            return Err(ActivityError::Conflict);
        }
        crate::event_digest(key).map_err(|_| ActivityError::Invalid)
    }
}

pub(super) fn decode(
    key: &ActivityKey,
    row: Option<(i64, serde_json::Value)>,
) -> Result<Option<ActivityRecord>, ActivityError> {
    let Some((revision, raw)) = row else {
        return Ok(None);
    };
    let record: ActivityRecord = serde_json::from_value(raw).map_err(storage)?;
    if revision <= 0 || record.revision != revision as u64 {
        return Err(ActivityError::Conflict);
    }
    record.validate(key)?;
    Ok(Some(record))
}

#[async_trait]
impl ActivityStore for PostgresAtomicDurableStore {
    async fn load_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<ActivityRecord>, ActivityError> {
        let id = self.activity_identity(key)?;
        let row = sqlx::query_as(
            "select revision,record from orchestration_activities
          where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and identity=$5",
        )
        .bind(&key.application_id)
        .bind(&key.runtime_id)
        .bind(&key.tenant_id)
        .bind(&key.run_id)
        .bind(id.as_slice())
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        decode(key, row)
    }

    async fn update_activity(
        &self,
        key: &ActivityKey,
        expected: u64,
        update: ActivityUpdate,
    ) -> Result<ActivityRecord, ActivityError> {
        self.activity_identity(key)?;
        let mut tx = self.pool.begin().await.map_err(storage)?;
        self.lock_run(&mut tx, &key.run_id).await.map_err(storage)?;
        if matches!(
            update,
            ActivityUpdate::Start { .. } | ActivityUpdate::Heartbeat(_) | ActivityUpdate::Finish(_)
        ) {
            let queued:bool=sqlx::query_scalar("select exists(select from orchestration_work
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and step_id=$5 and operation_id is not null)")
                .bind(&key.application_id).bind(&key.runtime_id).bind(&key.tenant_id).bind(&key.run_id).bind(&key.step_id)
                .fetch_one(&mut *tx).await.map_err(storage)?;
            if queued {
                return Err(ActivityError::Conflict);
            }
        }
        let (next, valid_until) = self.write_activity(&mut tx, key, expected, update).await?;
        check_activity_expiry(&mut tx, valid_until).await?;
        tx.commit().await.map_err(|_| ActivityError::Unknown)?;
        Ok(next)
    }
}

impl PostgresAtomicDurableStore {
    pub(super) async fn write_activity(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        key: &ActivityKey,
        expected: u64,
        update: ActivityUpdate,
    ) -> Result<(ActivityRecord, Option<u64>), ActivityError> {
        let id = self.activity_identity(key)?;
        let row=sqlx::query_as("select revision,record from orchestration_activities
          where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and identity=$5 for update")
          .bind(&key.application_id).bind(&key.runtime_id).bind(&key.tenant_id).bind(&key.run_id).bind(id.as_slice())
          .fetch_optional(&mut **tx).await.map_err(storage)?;
        let old = decode(key, row)?;
        let now: i64 =
            sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
                .fetch_one(&mut **tx)
                .await
                .map_err(storage)?;
        // A renewal cannot use its own new deadline while waiting for locks.
        let mut valid_until = match &update {
            ActivityUpdate::Heartbeat(_) | ActivityUpdate::Finish(_) => {
                old.as_ref().map(|r| r.expires_unix_ms)
            }
            _ => None,
        };
        let next = ActivityRecord::transition(key, old, expected, update, now as u64)?;
        if next.status == parrot_workflow_core::activity::ActivityStatus::Started {
            valid_until = Some(
                valid_until
                    .unwrap_or(next.expires_unix_ms)
                    .min(next.expires_unix_ms),
            );
        }
        let revision = i64::try_from(next.revision).map_err(|_| ActivityError::Conflict)?;
        let result = sqlx::query(
            "insert into orchestration_activities
            (application_id,runtime_id,tenant_id,run_id,identity,revision,record)
            values($1,$2,$3,$4,$5,$6,$7)
            on conflict(application_id,runtime_id,tenant_id,run_id,identity) do update
            set revision=excluded.revision,record=excluded.record
            where orchestration_activities.revision=excluded.revision-1",
        )
        .bind(&key.application_id)
        .bind(&key.runtime_id)
        .bind(&key.tenant_id)
        .bind(&key.run_id)
        .bind(id.as_slice())
        .bind(revision)
        .bind(serde_json::to_value(&next).map_err(storage)?)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        if result.rows_affected() != 1 {
            return Err(ActivityError::Conflict);
        }
        Ok((next, valid_until))
    }
}

pub(super) async fn check_activity_expiry(
    tx: &mut Transaction<'_, Postgres>,
    valid_until: Option<u64>,
) -> Result<(), ActivityError> {
    if let Some(deadline) = valid_until {
        let now: i64 =
            sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
                .fetch_one(&mut **tx)
                .await
                .map_err(storage)?;
        if now as u64 >= deadline {
            return Err(ActivityError::Expired);
        }
    }
    Ok(())
}
