//! Workflow-specific child cancellation within the parent control transaction.
use super::*;

pub(super) fn verify_child_intent(
    cp: &RunCheckpoint,
    row: &sqlx::postgres::PgRow,
) -> Result<(), DurableError> {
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
    Ok(())
}

impl PostgresAtomicDurableStore {
    async fn cancel_waits(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
        command: &str,
    ) -> Result<Vec<(String, parrot_workflow_core::SubflowStart)>, DurableError> {
        use parrot_orchestration_runtime::ActiveNodeOutcome;
        let mut children = Vec::new();
        let mut workflow = None;
        let ns = self.namespace();
        for active in &cp.active_nodes {
            let ctx = &active.context;
            if ns.application_id != ctx.application_id
                || ns.runtime_id != ctx.runtime_id
                || ns.tenant_id != ctx.tenant_id
                || ns.run_id != ctx.run_id
                || ctx.node_id != active.node.id
                || ctx.flow_version != cp.flow_version
                || cp.run_id != ctx.run_id
            {
                return Err(DurableError::Conflict);
            }
            let wait = match &active.outcome {
                ActiveNodeOutcome::Unknown { .. } => continue,
                ActiveNodeOutcome::Waiting { wait } => wait,
                _ => return Err(DurableError::Conflict),
            };
            if self.passive(active) {
                self.cancel_passive_wait(tx, active, command).await?;
                continue;
            }
            let adapter = match &workflow {
                Some(adapter) => adapter,
                None => workflow.insert(PostgresWorkflowStore::new(self.clone())?),
            };
            if let Some(start) = adapter
                .cancel_workflow_wait(tx, active, command, &wait.key)
                .await?
            {
                children.push((wait.key.clone(), start));
            }
        }
        children.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(children)
    }

    // Descendants always extend the parent run id. Acquire their locks in
    // that direction only. Every admission, including the first, takes it.
    pub(super) async fn cascade_cancel(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
        command: &str,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let mut scoped = self.clone();
        scoped.namespace.run_id.clone_from(&cp.run_id);
        let mut queue =
            std::collections::VecDeque::from(scoped.cancel_waits(tx, cp, command).await?);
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
                    && !self.cancellable_waits(child))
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
            if let Some(child) = saved.filter(|cp| written == 1 && self.cancellable_waits(cp)) {
                let mut db = self.clone();
                db.namespace.run_id = id;
                queue.extend(db.cancel_waits(tx, &child, &derived).await?);
            }
        }
        Ok(())
    }
}
