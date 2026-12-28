//! Explicit maintenance operations for a production tenant.
use super::*;
use parrot_orchestration_runtime::RetentionPolicy;
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetentionChange {
    pub change_id: String,
    pub revision: u64,
    pub previous: RetentionPolicy,
    pub policy: RetentionPolicy,
    pub owner: String,
}

impl PostgresRunSupervisor {
    /// Bind a legacy delivery batch attested by the operator to a single event.
    /// Run with the original pure projection after restoring any cold checkpoint.
    /// The retention clock for a missing acknowledgement timestamp starts now.
    pub async fn migrate_confirmed_effects(
        &self,
        id: &str,
        expected_version: u64,
        event_id: &str,
    ) -> Result<u64, DurableError> {
        if !self.accepts(id) || expected_version == 0 || event_id.trim().is_empty() {
            return Err(DurableError::Conflict);
        }
        let config = self.production.as_ref().ok_or(DurableError::Conflict)?;
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let db = self.backend(id, &CancellationHandle::new());
        let ns = db.namespace();
        let cp = db.load(id).await?.ok_or(DurableError::Conflict)?;
        if cp.run_id != id
            || cp.checkpoint_version != expected_version
            || !cp.completed
            || cp.status != CheckpointStatus::Completed
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != self.tenant)
        {
            return Err(DurableError::Conflict);
        }
        self.runtime
            .validate_checkpoint(&cp)
            .map_err(|_| DurableError::Conflict)?;
        let mut matches = cp
            .events
            .iter()
            .filter(|e| e.event_id == event_id && e.run_id == id);
        let event = matches.next().ok_or(DurableError::Conflict)?;
        if matches.next().is_some() {
            return Err(DurableError::Conflict);
        }
        let mut records = self
            .runtime
            .project_outbox_event(&self.tenant, event)
            .map_err(|_| DurableError::Conflict)?;
        records.sort_unstable_by(|a, b| a.outbox_id.cmp(&b.outbox_id));
        if records.is_empty() || records.windows(2).any(|r| r[0].outbox_id == r[1].outbox_id) {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let row = db
            .lock_archive_candidate(&mut tx, config, &self.runtime)
            .await?
            .ok_or(DurableError::Conflict)?;
        let (mut locked, h) = history::header(row.try_get("checkpoint").map_err(sql_error)?)?;
        h.ok_or(DurableError::Conflict)?.verify(&cp.events)?;
        locked.events.clone_from(&cp.events);
        if locked != cp
            || db_u64(
                row.try_get("checkpoint_version").map_err(sql_error)?,
                "version",
            )? != expected_version
            || db_u64(row.try_get("fencing_token").map_err(sql_error)?, "fencing")?
                != cp.fencing_token
        {
            return Err(DurableError::Conflict);
        }
        let mut changed = 0;
        for record in records {
            let prior: Option<bool> = sqlx::query_scalar(
                "select source_run_id is null or delivered_at is null
                from orchestration_outbox where application_id=$1 and runtime_id=$2 and tenant_id=$3
                and outbox_id=$4 and operation_id=$5 and payload=$6 and delivered
                and (source_run_id is null or source_run_id=$7) for update",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&record.outbox_id)
            .bind(&record.operation_id)
            .bind(serde_json::to_value(record.payload).map_err(json_error)?)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?;
            if prior.ok_or(DurableError::Conflict)? {
                let n=sqlx::query("update orchestration_outbox set source_run_id=$5,delivered_at=coalesce(delivered_at,clock_timestamp())
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and outbox_id=$4")
                    .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(record.outbox_id).bind(id)
                    .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
                if n != 1 {
                    return Err(DurableError::Conflict);
                }
                changed += n;
            }
        }
        db.finish_write(
            tx,
            "migrate-effects",
            &serde_json::json!([id, event_id]).to_string(),
            expected_version,
        )
        .await?;
        Ok(changed)
    }

    /// Replace a legacy embedded event array with its verified cursor. The run
    /// version and retention clock do not change for this physical migration.
    /// Returns false for a matching cursor that is already installed.
    pub async fn migrate_inline_history(
        &self,
        id: &str,
        expected_version: u64,
    ) -> Result<bool, DurableError> {
        let config = self.production.as_ref().ok_or(DurableError::Conflict)?;
        if !self.accepts(id) || expected_version == 0 {
            return Err(DurableError::Conflict);
        }
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let db = self.backend(id, &CancellationHandle::new());
        db.check_run(id)?;
        let ns = db.namespace();
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        db.lock_run(&mut tx, id).await?;
        let row=sqlx::query("select r.checkpoint,r.fencing_token from orchestration_runs r
            join orchestration_production p using(application_id,runtime_id)
            join orchestration_leases l on l.application_id=r.application_id and l.runtime_id=r.runtime_id
              and l.tenant_id=r.tenant_id and l.lease_key=$5||r.run_id
            where r.application_id=$1 and r.runtime_id=$2 and r.tenant_id=$3 and r.run_id=$4
              and r.checkpoint_version=$6 and p.config=$7
              and l.expires_unix_ms<=floor(extract(epoch from clock_timestamp())*1000)::bigint
            for update of r,l")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(id).bind(RUN_LEASE_PREFIX)
            .bind(i64::try_from(expected_version).map_err(|_|DurableError::Conflict)?).bind(config.pinned(&self.runtime)?)
            .fetch_optional(&mut *tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let raw: Value = row.try_get("checkpoint").map_err(sql_error)?;
        let (mut cp, cursor) = history::header(raw).map_err(|_| DurableError::Conflict)?;
        if cp.run_id != id
            || cp.checkpoint_version != expected_version
            || cp.fencing_token
                != db_u64(row.try_get("fencing_token").map_err(sql_error)?, "fence")?
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != ns.tenant_id)
            || db.has_archive(&mut tx, id).await?
        {
            return Err(DurableError::Conflict);
        }
        let rows=sqlx::query("select sequence,event_id,event from orchestration_events
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 order by sequence for share")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(id)
            .fetch_all(&mut *tx).await.map_err(sql_error)?;
        let mut events = Vec::with_capacity(rows.len());
        for (pos, row) in rows.into_iter().enumerate() {
            let raw: Value = row.try_get("event").map_err(sql_error)?;
            let event: OrchestrationEvent =
                serde_json::from_value(raw.clone()).map_err(json_error)?;
            if row.try_get::<i64, _>("sequence").map_err(sql_error)?
                != sql_i64_usize(pos, "event position")?
                || row.try_get::<String, _>("event_id").map_err(sql_error)? != event.event_id
                || event.run_id != id
                || serde_json::to_value(&event).map_err(json_error)? != raw
            {
                return Err(DurableError::Conflict);
            }
            events.push(event);
        }
        if let Some(reference) = &cursor {
            reference.verify(&events)?;
            cp.events = events;
        } else if cp.events != events {
            return Err(DurableError::Conflict);
        }
        self.runtime
            .validate_checkpoint(&cp)
            .map_err(|_| DurableError::Conflict)?;
        if cursor.is_some() {
            return Ok(false);
        }
        let reference = history::History::new(&cp.events)?;
        let count = sqlx::query(
            "update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{events}',$5)
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
            and checkpoint->'events'=$6 and jsonb_typeof(checkpoint->'events')='array'",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(id)
        .bind(serde_json::to_value(reference).map_err(json_error)?)
        .bind(serde_json::to_value(cp.events).map_err(json_error)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?
        .rows_affected();
        if count != 1 {
            return Err(DurableError::Conflict);
        }
        db.finish_write(tx, "migrate-inline-history", id, expected_version)
            .await?;
        Ok(true)
    }

    /// The revision this instance may use for archive writes.
    pub fn retention_revision(&self) -> Option<u64> {
        self.retention.as_ref().map(|b| b.revision as u64)
    }

    async fn maintenance_scope(&self) -> Result<(), DurableError> {
        if self.production.is_none() || self.bound_run.is_some() {
            return Err(DurableError::Conflict);
        }
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))
    }

    /// Read the original receipt even after subsequent policy changes or a lost acknowledgement.
    pub async fn retention_change(
        &self,
        change_id: &str,
    ) -> Result<Option<RetentionChange>, DurableError> {
        self.maintenance_scope().await?;
        let row = sqlx::query(
            "select revision,previous,policy,owner from orchestration_retention_changes
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and change_id=$4",
        )
        .bind(self.runtime.application_id())
        .bind(self.runtime.runtime_id())
        .bind(&self.tenant)
        .bind(change_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(sql_error)?;
        row.map(|r| {
            Ok(RetentionChange {
                change_id: change_id.to_owned(),
                revision: db_u64(r.try_get("revision").map_err(sql_error)?, "revision")?,
                previous: serde_json::from_value(r.try_get("previous").map_err(sql_error)?)
                    .map_err(json_error)?,
                policy: serde_json::from_value(r.try_get("policy").map_err(sql_error)?)
                    .map_err(json_error)?,
                owner: r.try_get("owner").map_err(sql_error)?,
            })
        })
        .transpose()
    }

    /// Compare-and-set the tenant policy. A new URI requires prior rehydration
    /// of all runs in the tenant. Rebind other supervisors after the commit.
    pub async fn revise_retention(
        &mut self,
        change_id: &str,
        expected: u64,
        policy: RetentionPolicy,
        archive: Arc<dyn EventArchive>,
    ) -> Result<u64, DurableError> {
        self.maintenance_scope().await?;
        let prior = self.retention.as_ref().ok_or(DurableError::Conflict)?;
        if change_id.trim().is_empty()
            || change_id.len() > 256
            || change_id.chars().any(char::is_control)
            || expected == 0
        {
            return Err(DurableError::Conflict);
        }
        let mut next = retention::Binding::new(policy, archive)?;
        let expected = i64::try_from(expected).map_err(|_| DurableError::Conflict)?;
        next.revision = expected.checked_add(1).ok_or(DurableError::Conflict)?;
        let app = self.runtime.application_id();
        let rt = self.runtime.runtime_id();
        let tenant = &self.tenant;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        // The archive transaction holds FOR SHARE until every pointer change commits.
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        let (revision, current): (i64, Value) = sqlx::query_as(
            "select revision,policy from orchestration_event_retention
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 for update",
        )
        .bind(app)
        .bind(rt)
        .bind(tenant)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Conflict)?;
        let value = serde_json::to_value(&next.policy).map_err(json_error)?;
        let old = serde_json::to_value(&prior.policy).map_err(json_error)?;
        let replay: Option<(i64, Value, Value)> = sqlx::query_as(
            "select revision,previous,policy from orchestration_retention_changes
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and change_id=$4",
        )
        .bind(app)
        .bind(rt)
        .bind(tenant)
        .bind(change_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if let Some((version, previous, policy)) = replay {
            if version != next.revision
                || policy != value
                || current != value
                || revision != version
                || !((prior.revision == expected && old == previous)
                    || (prior.revision == version && old == policy))
            {
                return Err(DurableError::Conflict);
            }
            tx.rollback().await.map_err(sql_error)?;
        } else {
            if prior.revision != expected
                || revision != expected
                || current != old
                || current == value
            {
                return Err(DurableError::Conflict);
            }
            if prior.policy.archive_uri != next.policy.archive_uri {
                let cold:bool=sqlx::query_scalar("select
                    exists(select from orchestration_event_segments where application_id=$1 and runtime_id=$2 and tenant_id=$3 and octet_length(body)=0)
                    or exists(select from orchestration_feed_segments where application_id=$1 and runtime_id=$2 and tenant_id=$3)
                    or exists(select from orchestration_runs where application_id=$1 and runtime_id=$2 and tenant_id=$3 and checkpoint ? 'checkpoint_v1')
                    or exists(select from orchestration_outbox where application_id=$1 and runtime_id=$2 and tenant_id=$3 and payload ? 'outbox_v1')")
                    .bind(app).bind(rt).bind(tenant).fetch_one(&mut *tx).await.map_err(sql_error)?;
                if cold {
                    return Err(DurableError::Conflict);
                }
            }
            let count = sqlx::query(
                "update orchestration_event_retention set policy=$4,revision=$5
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and revision=$6",
            )
            .bind(app)
            .bind(rt)
            .bind(tenant)
            .bind(&value)
            .bind(next.revision)
            .bind(expected)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?
            .rows_affected();
            if count != 1 {
                return Err(DurableError::Conflict);
            }
            sqlx::query("insert into orchestration_retention_changes(application_id,runtime_id,tenant_id,change_id,revision,previous,policy,owner)
                values($1,$2,$3,$4,$5,$6,$7,$8)")
                .bind(app).bind(rt).bind(tenant).bind(change_id).bind(next.revision).bind(old).bind(&value)
                .bind(&self.policy.owner).execute(&mut *tx).await.map_err(sql_error)?;
            tx.commit().await.map_err(|_| DurableError::Unknown {
                operation_id: change_id.to_string(),
                reason: "retention change acknowledgement unavailable".into(),
            })?;
        }
        let revision = next.revision as u64;
        self.retention = Some(next);
        self.archive_after.clear();
        if let Some(cursor) = &mut self.payload_after {
            cursor.clear()
        }
        if let Some(cursor) = &mut self.feed_after {
            cursor.clear()
        }
        Ok(revision)
    }
}
