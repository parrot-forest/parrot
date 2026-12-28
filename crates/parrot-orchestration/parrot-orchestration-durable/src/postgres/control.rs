//! Durable control signals for leased runs. Command acceptance is distinct
//! from the next committed checkpoint that establishes the actual outcome.
use super::*;
use parrot_orchestration_runtime::{
    CheckpointStatus, CommandEnvelope, CommandResult, RunCommand, RunStatus,
};
use sha2::{Digest, Sha256};

const CHILD_CANCEL: &str = "parrot:subflow-cancel:";

// The checkpoint status represents only one member of a parallel batch.
// Never cancel a payment just because another node is waiting for approval.
fn cancellable_waits(cp: &RunCheckpoint) -> bool {
    use parrot_orchestration_runtime::ActiveNodeOutcome;
    use parrot_workflow_core::{HUMAN_TASK, SUBFLOW, TIMER, WAIT_EVENT};
    if !matches!(
        cp.status,
        CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
    ) {
        return false;
    }
    let mut waiting = false;
    let mut operations = std::collections::BTreeSet::new();
    for active in &cp.active_nodes {
        let key = match &active.outcome {
            ActiveNodeOutcome::Waiting { wait }
                if matches!(
                    active.node.kind.as_str(),
                    HUMAN_TASK | SUBFLOW | TIMER | WAIT_EVENT
                ) =>
            {
                waiting = true;
                &wait.key
            }
            ActiveNodeOutcome::Unknown { operation_id, .. } => operation_id,
            _ => return false,
        };
        if key.trim().is_empty() || !operations.insert(key) {
            return false;
        }
    }
    waiting
}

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
        match (signal, &cp.status) {
            (
                "cancel" | "pause",
                CheckpointStatus::InFlight { .. } | CheckpointStatus::InProgress,
            )
            | ("resume" | "cancel", CheckpointStatus::Paused) => {}
            ("cancel", _) if cancellable_waits(&cp) => {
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

    // Descendants always extend the parent run id. Acquire their locks in
    // that direction only. Every admission, including the first, takes it.
    async fn cascade_cancel(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
        command: &str,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let mut scoped = self.clone();
        scoped.namespace.run_id.clone_from(&cp.run_id);
        let store = PostgresWorkflowStore::new(scoped)?;
        let mut queue =
            std::collections::VecDeque::from(store.cancel_waits(tx, cp, command).await?);
        while let Some((id, start)) = queue.pop_front() {
            self.lock_related_run(tx, &id).await?;
            let saved=sqlx::query(
                "select checkpoint, checkpoint_version, fencing_token,
                   (select policy->>'archive_uri' from orchestration_event_retention where application_id=$1 and runtime_id=$2 and tenant_id=$3) as archive_uri
                   from orchestration_runs where application_id=$1 and runtime_id=$2
                   and tenant_id=$3 and run_id=$4 for update")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&id)
                .fetch_optional(&mut **tx).await.map_err(sql_error)?;
            let saved = match saved {
                Some(row) => Some(history::header(self.checkpoint_body(&id, &row).await?)?.0),
                None => None,
            };
            let digest =
                Sha256::digest(serde_json::to_vec(&start).map_err(|_| DurableError::Conflict)?);
            if let Some(child) = &saved {
                let ctx = &child
                    .admission
                    .as_ref()
                    .ok_or(DurableError::Conflict)?
                    .context;
                if child.run_id != id
                    || child.fencing_token == 0
                    || child.flow_id != start.flow.id
                    || child.flow_version != start.flow.version
                    || ctx.tenant_id != ns.tenant_id
                    || ctx.metadata.get("parrot.workflow.start")
                        != Some(&parrot_orchestration_core::OrchestrationValue::text(
                            format!("{digest:x}"),
                        ))
                {
                    return Err(DurableError::Conflict);
                }
                if matches!(
                    child.status,
                    CheckpointStatus::Cancelled
                        | CheckpointStatus::Failed { .. }
                        | CheckpointStatus::Completed
                ) || (matches!(child.status, CheckpointStatus::Unknown { .. })
                    && !cancellable_waits(child))
                {
                    continue;
                }
            }
            let key = Sha256::digest(
                serde_json::to_vec(&(command, &id)).map_err(|_| DurableError::Conflict)?,
            );
            let derived = format!("{CHILD_CANCEL}{key:x}");
            let expected = saved.as_ref().map_or(1, |cp| cp.checkpoint_version);
            let written=sqlx::query("insert into orchestration_run_commands
                (application_id,runtime_id,tenant_id,command_id,run_id,flow_id,flow_version,expected_version,intent,signal)
                values ($1,$2,$3,$4,$5,$6,$7,$8,$9,'cancel')
                on conflict (application_id,runtime_id,tenant_id,run_id,signal) where receipt is null do nothing")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id)
                .bind(&derived).bind(&id).bind(&start.flow.id).bind(start.flow.version.to_string())
                .bind(sql_i64_u64(expected,"child cancellation")?).bind(digest.to_vec())
                .execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
            if let Some(child) = saved.filter(|cp| written == 1 && cancellable_waits(cp)) {
                let mut db = self.clone();
                db.namespace.run_id = id;
                queue.extend(
                    PostgresWorkflowStore::new(db)?
                        .cancel_waits(tx, &child, &derived)
                        .await?,
                );
            }
        }
        Ok(())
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
                let digest: [u8; 32] = row
                    .get::<Vec<u8>, _>("intent")
                    .try_into()
                    .map_err(|_| DurableError::Conflict)?;
                let expected = parrot_orchestration_core::OrchestrationValue::text(
                    digest
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>(),
                );
                if cp
                    .admission
                    .as_ref()
                    .and_then(|a| a.context.metadata.get("parrot.workflow.start"))
                    != Some(&expected)
                {
                    return Err(DurableError::Conflict);
                }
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
            if signal == "cancel" && cancellable_waits(cp) {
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
