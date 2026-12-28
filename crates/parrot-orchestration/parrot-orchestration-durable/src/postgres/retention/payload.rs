//! Retain primary keys and fences online. Only the verified bodies move.
use super::*;
use serde_json::{json, Value};

#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct PayloadArchiveReport {
    pub checkpoints: u64,
    pub effects: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchivedCheckpoint {
    checkpoint_v1: [u8; 32],
    run_id: String,
    flow_id: String,
    flow_version: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchivedEffect {
    outbox_v1: [u8; 32],
}

impl Binding {
    fn payload_key(
        &self,
        ns: &DurableNamespace,
        run: &str,
        identity: Value,
        digest: [u8; 32],
    ) -> [u8; 32] {
        Sha256::digest(
            json!([
                "parrot:payload:v1",
                self.policy.archive_uri,
                ns.application_id,
                ns.runtime_id,
                ns.tenant_id,
                run,
                identity,
                digest
            ])
            .to_string(),
        )
        .into()
    }
}

fn checkpoint_id(version: i64, fence: i64) -> Value {
    json!(["checkpoint", version, fence])
}
fn effect_id(id: &str, operation: &str) -> Value {
    json!(["outbox", id, operation])
}

impl PostgresAtomicDurableStore {
    pub(in crate::postgres) async fn checkpoint_body(
        &self,
        run: &str,
        row: &PgRow,
    ) -> Result<Value, DurableError> {
        let raw: Value = row.try_get("checkpoint").map_err(sql_error)?;
        if raw.get("checkpoint_v1").is_none() {
            return Ok(raw);
        }
        let marker: ArchivedCheckpoint = serde_json::from_value(raw).map_err(json_error)?;
        let binding = self.reader_binding(row)?;
        let version: i64 = row.try_get("checkpoint_version").map_err(sql_error)?;
        let fence: i64 = row.try_get("fencing_token").map_err(sql_error)?;
        if marker.run_id != run {
            return Err(DurableError::Conflict);
        }
        let key = binding.payload_key(
            &self.namespace,
            run,
            checkpoint_id(version, fence),
            marker.checkpoint_v1,
        );
        let bytes = binding.fetch(key, marker.checkpoint_v1).await?;
        let body: Value = serde_json::from_slice(&bytes).map_err(json_error)?;
        if body["run_id"] != run
            || body["checkpoint_version"] != version
            || body["fencing_token"] != fence
            || body["flow_id"] != marker.flow_id
            || body["flow_version"] != marker.flow_version
            || body["status"] != "Completed"
            || body["completed"] != true
            || body["admission"]["context"]["tenant_id"] != self.namespace.tenant_id
        {
            return Err(DurableError::Conflict);
        }
        Ok(body)
    }

    pub(in crate::postgres) async fn verify_archived_effect(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &PgRow,
        record: &OutboxRecord,
        attempt: &Value,
    ) -> Result<(), DurableError> {
        let raw: Value = row.try_get("payload").map_err(sql_error)?;
        let marker: ArchivedEffect =
            serde_json::from_value(raw).map_err(|_| DurableError::Conflict)?;
        let binding = self.reader_binding(row)?;
        let source: String = row.try_get("source_run_id").map_err(sql_error)?;
        if !row.try_get::<bool, _>("delivered").map_err(sql_error)? {
            return Err(DurableError::Conflict);
        }
        let key = binding.payload_key(
            &self.namespace,
            &source,
            effect_id(&record.outbox_id, &record.operation_id),
            marker.outbox_v1,
        );
        let bytes = binding.fetch(key, marker.outbox_v1).await?;
        // Preserve PostgreSQL JSONB equality, including numeric equivalence.
        let same: bool = sqlx::query_scalar("select convert_from($1,'UTF8')::jsonb=$2")
            .bind(bytes)
            .bind(attempt)
            .fetch_one(&mut **tx)
            .await
            .map_err(sql_error)?;
        if !same {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    pub(in crate::postgres) async fn restore_bodies(
        &self,
        config: &ProductionConfig,
        runtime: &parrot_orchestration_runtime::InlineRuntime,
    ) -> Result<ArchiveReport, DurableError> {
        let ns = &self.namespace;
        let run = &ns.run_id;
        self.check_run(run)?;
        let binding = self.archive.as_ref().ok_or(DurableError::Conflict)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, run).await?;
        let row=sqlx::query("select r.checkpoint,r.checkpoint_version,r.fencing_token,
            (select policy->>'archive_uri' from orchestration_event_retention where application_id=$1 and runtime_id=$2 and tenant_id=$3) as archive_uri
            from orchestration_runs r join orchestration_production p using(application_id,runtime_id)
            join orchestration_leases l on l.application_id=r.application_id and l.runtime_id=r.runtime_id
              and l.tenant_id=r.tenant_id and l.lease_key=$5||r.run_id
            where r.application_id=$1 and r.runtime_id=$2 and r.tenant_id=$3 and r.run_id=$4
              and p.config=$6 and l.expires_unix_ms<=floor(extract(epoch from clock_timestamp())*1000)::bigint
            for update of r,l")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(RUN_LEASE_PREFIX).bind(config.pinned(runtime)?).fetch_optional(&mut *tx)
            .await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let body = self.checkpoint_body(run, &row).await?;
        let (cp, history) = history::header(body.clone())?;
        let history = history.ok_or(DurableError::Conflict)?;
        if !cp.completed
            || cp.status != parrot_orchestration_runtime::CheckpointStatus::Completed
            || cp.run_id != *run
            || cp.flow_id != runtime.flow().id
            || cp.flow_version != runtime.flow().version
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != ns.tenant_id)
            || cp.checkpoint_version
                != db_u64(
                    row.try_get("checkpoint_version").map_err(sql_error)?,
                    "version",
                )?
            || cp.fencing_token
                != db_u64(row.try_get("fencing_token").map_err(sql_error)?, "fence")?
            || !self.has_archive(&mut tx, run).await?
        {
            return Err(DurableError::Conflict);
        }
        let count: i64 = sqlx::query_scalar(
            "select count(*) from orchestration_events
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)?;
        if count != sql_i64_usize(history.count, "event count")? {
            return Err(DurableError::Conflict);
        }
        let report = self.transfer_history(&mut tx, &history, true).await?;
        self.restore_feed(&mut tx).await?;
        loop {
            let effects = sqlx::query(
                "select outbox_id,operation_id,payload from orchestration_outbox
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and source_run_id=$4
                and payload ? 'outbox_v1' order by outbox_id limit 128 for update",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(run)
            .fetch_all(&mut *tx)
            .await
            .map_err(sql_error)?;
            if effects.is_empty() {
                break;
            }
            for effect in effects {
                let id: String = effect.try_get("outbox_id").map_err(sql_error)?;
                let operation: String = effect.try_get("operation_id").map_err(sql_error)?;
                let marker: ArchivedEffect =
                    serde_json::from_value(effect.try_get("payload").map_err(sql_error)?)
                        .map_err(json_error)?;
                let key =
                    binding.payload_key(ns, run, effect_id(&id, &operation), marker.outbox_v1);
                let bytes = binding.fetch(key, marker.outbox_v1).await?;
                let _: parrot_orchestration_core::OrchestrationValue =
                    serde_json::from_slice(&bytes).map_err(json_error)?;
                let count=sqlx::query("update orchestration_outbox set payload=convert_from($6,'UTF8')::jsonb
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and source_run_id=$4 and outbox_id=$5 and delivered")
                    .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(id).bind(bytes)
                    .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
                if count != 1 {
                    return Err(DurableError::Conflict);
                }
            }
        }
        let count = sqlx::query(
            "update orchestration_runs set checkpoint=$5 where application_id=$1 and runtime_id=$2
            and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .bind(body)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?
        .rows_affected();
        if count != 1 {
            return Err(DurableError::Conflict);
        }
        self.finish_write(tx, "restore-bodies", run, cp.checkpoint_version)
            .await?;
        Ok(report)
    }

    pub(in crate::postgres) async fn archive_payloads(
        &self,
        config: &ProductionConfig,
        runtime: &parrot_orchestration_runtime::InlineRuntime,
    ) -> Result<PayloadArchiveReport, DurableError> {
        let ns = &self.namespace;
        let run = &ns.run_id;
        let binding = self.archive.as_ref().ok_or(DurableError::Conflict)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let mut report = PayloadArchiveReport::default();
        let Some(row) = self
            .lock_archive_candidate(&mut tx, config, runtime)
            .await?
        else {
            return Ok(report);
        };
        let age: i64 = row.try_get("age").map_err(sql_error)?;
        if age < i64::from(binding.policy.event_days) {
            return Ok(report);
        }
        let raw: Value = row.try_get("checkpoint").map_err(sql_error)?;
        let (cp, h) = history::header(raw).map_err(|_| DurableError::Conflict)?;
        let h = h.ok_or(DurableError::Conflict)?;
        let version: i64 = row.try_get("checkpoint_version").map_err(sql_error)?;
        let fence: i64 = row.try_get("fencing_token").map_err(sql_error)?;
        if cp.run_id != *run
            || cp.checkpoint_version != db_u64(version, "version")?
            || cp.fencing_token != db_u64(fence, "fence")?
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != ns.tenant_id)
            || !cp.pending.is_empty()
            || !cp.active_nodes.is_empty()
        {
            return Err(DurableError::Conflict);
        }
        // Do not bypass the event, audit or unknown retention windows.
        let ready:bool=sqlx::query_scalar("select
            (select count(*)=$5 from orchestration_events where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4)
            and not exists(select from orchestration_event_segments where application_id=$1 and runtime_id=$2
            and tenant_id=$3 and run_id=$4 and octet_length(body)>0)
            and not exists(select from orchestration_outbox where application_id=$1 and runtime_id=$2
            and tenant_id=$3 and source_run_id=$4 and not delivered)")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(sql_i64_usize(h.count,"count")?)
            .fetch_one(&mut *tx).await.map_err(sql_error)?;
        if !ready || !self.has_archive(&mut tx, run).await? {
            return Ok(report);
        }
        // Re-read the entire cold history and its online pointers under the same run lock.
        self.export_history(&mut tx, &h).await?;
        let rows = sqlx::query(
            "select outbox_id,operation_id,payload::text as body from orchestration_outbox
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and source_run_id=$4
            and delivered and not (payload ? 'outbox_v1')
            and extract(epoch from clock_timestamp()-delivered_at)>=($5::bigint*86400)
            order by outbox_id limit 128 for update",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .bind(i64::from(binding.policy.outbox_days))
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?;
        for effect in rows {
            let id: String = effect.try_get("outbox_id").map_err(sql_error)?;
            let operation: String = effect.try_get("operation_id").map_err(sql_error)?;
            let body: String = effect.try_get("body").map_err(sql_error)?;
            let digest: [u8; 32] = Sha256::digest(body.as_bytes()).into();
            let key = binding.payload_key(ns, run, effect_id(&id, &operation), digest);
            binding
                .publish_checked(key, digest, body.as_bytes())
                .await?;
            let count=sqlx::query("update orchestration_outbox set payload=$6 where application_id=$1 and runtime_id=$2
                and tenant_id=$3 and source_run_id=$4 and outbox_id=$5 and delivered")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(id)
                .bind(serde_json::to_value(ArchivedEffect{outbox_v1:digest}).map_err(json_error)?)
                .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
            if count != 1 {
                return Err(DurableError::Conflict);
            }
            report.effects += 1;
        }
        let pending:bool=sqlx::query_scalar("select exists(select from orchestration_outbox where application_id=$1
            and runtime_id=$2 and tenant_id=$3 and source_run_id=$4 and (not delivered or not (payload ? 'outbox_v1')))")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .fetch_one(&mut *tx).await.map_err(sql_error)?;
        if !pending && age >= i64::from(binding.policy.checkpoint_days) {
            let body: String = sqlx::query_scalar(
                "select checkpoint::text from orchestration_runs
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(run)
            .fetch_one(&mut *tx)
            .await
            .map_err(sql_error)?;
            let digest: [u8; 32] = Sha256::digest(body.as_bytes()).into();
            let key = binding.payload_key(ns, run, checkpoint_id(version, fence), digest);
            binding
                .publish_checked(key, digest, body.as_bytes())
                .await?;
            let marker = ArchivedCheckpoint {
                checkpoint_v1: digest,
                run_id: cp.run_id,
                flow_id: cp.flow_id,
                flow_version: cp.flow_version,
            };
            let count=sqlx::query("update orchestration_runs set checkpoint=$5 where application_id=$1 and runtime_id=$2
                and tenant_id=$3 and run_id=$4 and checkpoint_version=$6 and fencing_token=$7")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
                .bind(serde_json::to_value(marker).map_err(json_error)?).bind(version).bind(fence)
                .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
            if count != 1 {
                return Err(DurableError::Conflict);
            }
            report.checkpoints = 1;
        }
        if report.checkpoints + report.effects > 0 {
            self.finish_write(tx, "archive-payloads", run, cp.checkpoint_version)
                .await?;
        }
        Ok(report)
    }
}
