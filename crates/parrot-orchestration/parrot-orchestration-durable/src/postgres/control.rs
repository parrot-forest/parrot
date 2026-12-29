//! Durable control signals for leased runs. Command acceptance is distinct
//! from the next committed checkpoint that establishes the actual outcome.
use super::*;
use parrot_orchestration_runtime::{
    CheckpointStatus, CommandEnvelope, CommandResult, RunCommand, RunStatus,
};
use sha2::{Digest, Sha256};

const CHILD_CANCEL: &str = "parrot:subflow-cancel:";
#[cfg(feature = "workflow")]
mod subflows;

impl PostgresAtomicDurableStore {
    /// Submit a signal or read its immutable receipt by replaying the same
    /// authenticated request. The host must authorize the actor on every call.
    /// Deadline applies to admission only. Accepted signals survive process exit.
    pub async fn submit_control(
        &self,
        flow_id: &str,
        flow_version: u64,
        expected: u64,
        command: &CommandEnvelope,
    ) -> Result<CommandResult, DurableError> {
        self.submit_deployed_control(flow_id, flow_version, expected, command, None)
            .await
    }

    pub(super) async fn submit_deployed_control(
        &self,
        flow_id: &str,
        flow_version: u64,
        expected: u64,
        command: &CommandEnvelope,
        deployment: Option<&parrot_orchestration_core::FlowDefinition>,
    ) -> Result<CommandResult, DurableError> {
        let (run, signal) = match &command.command {
            RunCommand::Pause { run_id, .. } => (run_id, "pause"),
            RunCommand::Cancel { run_id, .. } => (run_id, "cancel"),
            RunCommand::Resume { run_id } => (run_id, "resume"),
            _ => return Err(DurableError::Conflict),
        };
        self.check_run(run)?;
        let ns = &self.namespace;
        if command.tenant_id != ns.tenant_id
            || command.command_id.trim().is_empty()
            || command.command_id.starts_with(CHILD_CANCEL)
            || command.actor_id.trim().is_empty()
            || flow_id.trim().is_empty()
            || expected == 0
        {
            return Err(DurableError::Conflict);
        }
        let revision = sql_i64_u64(expected, "command revision")?;
        let deadline = command
            .deadline_unix_ms
            .map(|d| sql_i64_u64(d, "command deadline"))
            .transpose()?;
        let intent = Sha256::digest(
            serde_json::to_vec(&(flow_id, flow_version, expected, command))
                .map_err(|_| DurableError::Conflict)?,
        )
        .to_vec();
        let version = flow_version.to_string();
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, run).await?;
        let accepted = CommandResult {
            command_id: command.command_id.clone(),
            run_id: run.clone(),
            status: RunStatus::Accepted,
            checkpoint_version: 0,
            event_sequence: 0,
        };
        if let Some((previous, receipt)) =
            sqlx::query_as::<_, (Vec<u8>, Option<serde_json::Value>)>(
                "select intent,receipt from orchestration_run_commands where
            application_id=$1 and runtime_id=$2 and tenant_id=$3 and command_id=$4",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&command.command_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?
        {
            if previous != intent {
                return Err(DurableError::Conflict);
            }
            let Some(value) = receipt else {
                return Ok(accepted);
            };
            let result: CommandResult =
                serde_json::from_value(value).map_err(|_| DurableError::Conflict)?;
            if result.command_id != command.command_id
                || result.run_id != *run
                || result.checkpoint_version <= expected
            {
                return Err(DurableError::Conflict);
            }
            return Ok(result);
        }
        // Serialize admission against the worker's final pre-dispatch share lock.
        let checkpoint = sqlx::query_scalar::<_, serde_json::Value>(
            "select r.checkpoint
               from orchestration_runs r join orchestration_leases l
                 on r.application_id=l.application_id and r.runtime_id=l.runtime_id
                 and r.tenant_id=l.tenant_id and l.lease_key=$5
              where r.application_id=$1 and r.runtime_id=$2 and r.tenant_id=$3 and r.run_id=$4
                and r.checkpoint_version=$6 and r.checkpoint->>'flow_id'=$7
                and r.checkpoint->>'flow_version'=$8 and r.checkpoint->>'run_id'=$4
                and r.checkpoint#>>'{admission,context,tenant_id}'=$3
                and r.fencing_token>0 and r.fencing_token<=l.fencing_token
                and r.checkpoint->>'completed'='false' for update of r",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .bind(format!("{RUN_LEASE_PREFIX}{run}"))
        .bind(revision)
        .bind(flow_id)
        .bind(&version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Conflict)?;
        let (cp, _) = history::header(checkpoint)?;
        // The supervisor and the stored checkpoint may carry different
        // contracts despite sharing flow and node version numbers.
        if deployment.is_some_and(|flow| {
            flow.id != cp.flow_id
                || flow.version != cp.flow_version
                || cp.active_nodes.iter().any(|active| {
                    flow.node(&active.node.id) != Some(&active.node)
                        || active.context.node_id != active.node.id
                        || active.context.flow_version != flow.version
                        || active.context.run_id != cp.run_id
                })
        }) {
            return Err(DurableError::Conflict);
        }
        match (signal, &cp.status) {
            (
                "cancel" | "pause",
                CheckpointStatus::InFlight { .. } | CheckpointStatus::InProgress,
            )
            | ("resume" | "cancel", CheckpointStatus::Paused) => {}
            ("cancel", _) if self.cancellable_waits(&cp) => {
                self.cascade_cancel(&mut tx, &cp, &command.command_id)
                    .await?;
            }
            _ => return Err(DurableError::Conflict),
        }
        let rows=sqlx::query("insert into orchestration_run_commands
            (application_id,runtime_id,tenant_id,command_id,run_id,flow_id,flow_version,expected_version,intent,signal)
            select $1,$2,$3,$4,$5,$6,$7,$8,$9,$10
            where ($11::bigint is null or $11>floor(extract(epoch from clock_timestamp())*1000)::bigint)
              and not exists(select 1 from orchestration_run_commands where application_id=$1
                 and runtime_id=$2 and tenant_id=$3 and run_id=$5 and receipt is null and signal='cancel')
            on conflict do nothing")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&command.command_id)
            .bind(run).bind(flow_id).bind(&version).bind(revision).bind(intent).bind(signal).bind(deadline)
            .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
        if rows != 1 {
            return Err(DurableError::Conflict);
        }
        if signal == "cancel" {
            let mut e = self.observation(run, EventType::RunCancelling, &command.command_id);
            e.checkpoint_version = Some(expected);
            self.publish_feed(&mut tx, &[e]).await?;
        }
        self.finish_write(tx, "control", &command.command_id, expected)
            .await?;
        Ok(accepted)
    }

    pub(super) fn apply_control(&self, signal: Option<&str>) {
        if let Some(handle) = &self.control {
            match signal {
                Some("cancel") => handle.cancel(),
                Some("pause") => handle.pause(),
                Some("resume") => handle.resume(),
                _ => {}
            }
        }
    }

    pub(super) async fn pending_control(&self, token: u64) -> Result<Option<String>, DurableError> {
        let ns = &self.namespace;
        let signal = sqlx::query_scalar::<_, Option<String>>(
            "select (select signal from orchestration_run_commands
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                  and receipt is null order by (signal='cancel') desc limit 1)
             from orchestration_leases where application_id=$1 and runtime_id=$2 and tenant_id=$3
                and lease_key=$5 and fencing_token=$6
                and expires_unix_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&ns.run_id)
        .bind(format!("{RUN_LEASE_PREFIX}{}", ns.run_id))
        .bind(sql_i64_u64(token, "lease")?)
        .fetch_optional(&self.pool)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Fenced)?;
        Ok(signal)
    }
}

impl PostgresAtomicDurableStore {
    // Called with the run locked, before the final lease check and COMMIT.
    pub(super) async fn settle_control(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
    ) -> Result<Option<String>, DurableError> {
        let ns = &self.namespace;
        self.settle_application_waits(tx, cp).await?;
        let pending = sqlx::query(
            "select command_id,signal,flow_id,flow_version,expected_version,intent
            from orchestration_run_commands where application_id=$1 and runtime_id=$2
              and tenant_id=$3 and run_id=$4 and receipt is null order by (signal='cancel') desc",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&cp.run_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(sql_error)?;
        let mut next = None;
        for row in pending {
            let command_id: String = row.get("command_id");
            let derived = command_id.starts_with(CHILD_CANCEL);
            let enrollment =
                derived && cp.checkpoint_version == 1 && row.get::<i64, _>("expected_version") == 1;
            if derived {
                #[cfg(feature = "workflow")]
                subflows::verify_child_intent(cp, &row)?;
                #[cfg(not(feature = "workflow"))]
                return Err(DurableError::Conflict);
            }
            if row.get::<String, _>("flow_id") != cp.flow_id
                || row.get::<String, _>("flow_version") != cp.flow_version.to_string()
                || (!enrollment
                    && row.get::<i64, _>("expected_version")
                        >= sql_i64_u64(cp.checkpoint_version, "checkpoint")?)
                || cp
                    .admission
                    .as_ref()
                    .is_none_or(|a| a.context.tenant_id != ns.tenant_id)
            {
                return Err(DurableError::Conflict);
            }
            let signal: String = row.get("signal");
            if signal == "cancel" {
                self.fence_wait_completion(tx, cp).await?;
            }
            if signal == "cancel" && self.cancellable_waits(cp) {
                self.cascade_cancel(tx, cp, &command_id).await?;
                next.get_or_insert(signal);
                continue;
            }
            if signal == "cancel"
                && matches!(cp.status, CheckpointStatus::Unknown { .. })
                && cp
                    .admission
                    .as_ref()
                    .is_some_and(|a| a.deferred_failure.is_some())
            {
                // A cancelled sibling is recorded, but the batch is not terminal.
                next.get_or_insert(signal);
                continue;
            }
            let status = match cp.status {
                CheckpointStatus::InFlight { .. } | CheckpointStatus::InProgress
                    if signal == "resume" =>
                {
                    RunStatus::Running
                }
                CheckpointStatus::Paused if signal == "pause" => RunStatus::Paused,
                CheckpointStatus::Waiting { .. } => RunStatus::Waiting,
                CheckpointStatus::Unknown { .. } => RunStatus::Unknown,
                CheckpointStatus::Completed => RunStatus::Completed,
                CheckpointStatus::Cancelled => RunStatus::Cancelled,
                CheckpointStatus::Failed { .. } => RunStatus::Failed,
                _ => {
                    next.get_or_insert(signal);
                    continue;
                }
            };
            let receipt = CommandResult {
                command_id: row.get("command_id"),
                run_id: cp.run_id.clone(),
                status,
                checkpoint_version: cp.checkpoint_version,
                event_sequence: self.absolute_count(cp)? as u64,
            };
            let written = sqlx::query(
                "update orchestration_run_commands set receipt=$5 where application_id=$1
                and runtime_id=$2 and tenant_id=$3 and command_id=$4 and receipt is null",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&receipt.command_id)
            .bind(serde_json::to_value(&receipt).map_err(|_| DurableError::Conflict)?)
            .execute(&mut **tx)
            .await
            .map_err(sql_error)?
            .rows_affected();
            if written != 1 {
                return Err(DurableError::Conflict);
            }
        }
        Ok(next)
    }
}
