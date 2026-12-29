//! Workflow-specific supervision. Public entry points stay on the supervisor.
use super::*;

impl PostgresRunSupervisor {
    /// Poll signed external child receipts during normal leased recovery.
    /// The source is read-only and must never initiate a business operation.
    pub fn with_external_receipt_lookup(
        mut self,
        source: Arc<dyn ExternalReceiptLookup>,
        timeout: Duration,
    ) -> Result<Self, DurableError> {
        if timeout.is_zero() {
            return Err(DurableError::Conflict);
        }
        self.receipt_lookup = Some((source, timeout));
        Ok(self)
    }

    pub(super) async fn poll_application_receipts(
        &self,
        runtime: &InlineRuntime,
        db: &PostgresAtomicDurableStore,
        cp: &RunCheckpoint,
        stop: &CancellationHandle,
    ) -> Result<(), RecoveryStatus> {
        let Some((source, timeout)) = &self.receipt_lookup else {
            return Ok(());
        };
        if !cp
            .active_nodes
            .iter()
            .any(|a| a.node.kind == parrot_workflow_core::SUBFLOW)
            || runtime
                .has_ready_receipt_in(cp, db)
                .await
                .map_err(RecoveryStatus::Runtime)?
        {
            return Ok(());
        }
        let workflow = PostgresWorkflowStore::new(db.clone())
            .map_err(RecoveryStatus::Storage)?
            .with_schemas(runtime.schema_registry());
        let limit = cp
            .admission
            .as_ref()
            .map_or(1, |a| a.budget.max_concurrency);
        workflow
            .lookup_receipts(source.as_ref(), *timeout, stop, Some(limit))
            .await
            .map_err(RecoveryStatus::Storage)?;
        Ok(())
    }
}

impl PostgresRunSupervisor {
    /// Scan committed parent waits in key order. The cursor is only an
    /// optimization: the child lease and terminal receipt provide exclusion.
    pub async fn recover_subflow_page(
        &mut self,
        stop: &CancellationHandle,
    ) -> Result<Vec<parrot_workflow_core::SubflowRecord>, DurableError> {
        if stop.is_cancelled() {
            return Ok(Vec::new());
        }
        let rows=sqlx::query_as::<_,(String,String)>(
            "select c.run_id,c.object_id from orchestration_workflow_records c
             join orchestration_runs r using(application_id,runtime_id,tenant_id,run_id)
             where c.application_id=$1 and c.runtime_id=$2 and c.tenant_id=$3 and c.kind='subflow'
             and ($7::text is null or c.object_id=$7)
             and (c.run_id collate \"C\", c.object_id collate \"C\")>($4,$5)
             and (r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown')
             and exists(select 1 from jsonb_array_elements(r.checkpoint->'active_nodes') a
                where c.object_id=coalesce(a#>>'{outcome,Unknown,operation_id}',a#>>'{outcome,Waiting,wait,key}'))
             and not exists(select 1 from orchestration_workflow_receipts e
                where e.application_id=c.application_id and e.runtime_id=c.runtime_id and e.tenant_id=c.tenant_id
                and e.run_id=c.run_id and e.kind=c.kind and e.object_id=c.object_id)
             order by c.run_id collate \"C\",c.object_id collate \"C\" limit $6")
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(&self.after_child.0).bind(&self.after_child.1).bind(i64::from(self.policy.page_size))
            .bind(self.bound_run.as_deref())
            .fetch_all(&self.pool).await.map_err(sql_error)?;
        let last = rows.len() < self.policy.page_size as usize;
        let mut reports = Vec::new();
        for (parent, child) in rows {
            if stop.is_cancelled() {
                return Ok(reports);
            }
            self.after_child = (parent.clone(), child.clone());
            let db = self.backend(&parent, stop);
            let store = PostgresWorkflowStore::new((*db).clone())?;
            if matches!(store.child(&child).await.map_err(DurableError::Store)?,Some((_,Some(start))) if start.flow==*self.runtime.flow())
            {
                reports.push(self.drive_subflow(&parent, &child, stop).await?);
            }
        }
        if last {
            self.after_child = Default::default();
        }
        Ok(reports)
    }

    /// Drive this child deployment until explicitly stopped. Parent
    /// supervisors consume the resulting receipts through their normal scan.
    pub async fn serve_subflows(&mut self, stop: &CancellationHandle) -> Result<(), DurableError> {
        loop {
            self.recover_subflow_page(stop).await?;
            tokio::select! {
                _=stop.cancelled()=>return Ok(()),
                _=tokio::time::sleep(Duration::from_millis(self.policy.poll_ms.into()))=>{}
            }
        }
    }

    async fn inspect_child(
        &self,
        db: &PostgresAtomicDurableStore,
        id: &str,
    ) -> Result<Option<(RunCheckpoint, InlineRuntime)>, DurableError> {
        match self.recovery_page_size {
            Some(size) => db.clone().recovery_view(id, &self.runtime, size).await,
            None => db
                .load(id)
                .await
                .map(|cp| cp.map(|cp| (cp, self.runtime.clone()))),
        }
    }

    /// Drive one independently scheduled child using this deployment and its
    /// normal run lease. A terminal checkpoint is also the recovery source
    /// when the parent receipt was not written before the worker exited.
    pub async fn drive_subflow(
        &self,
        parent_id: &str,
        child_id: &str,
        stop: &CancellationHandle,
    ) -> Result<parrot_workflow_core::SubflowRecord, DurableError> {
        use parrot_orchestration_runtime::ActiveNodeOutcome;
        use parrot_workflow_core::SubflowStatus;
        use sha2::{Digest, Sha256};

        if !self.accepts(child_id) {
            return Err(DurableError::Conflict);
        }
        let signal = CancellationHandle::new();
        let parent = self.backend(parent_id, &signal);
        let store = PostgresWorkflowStore::new((*parent).clone())?;
        let (mut record, Some(start)) = store
            .child(child_id)
            .await
            .map_err(DurableError::Store)?
            .ok_or(DurableError::Conflict)?
        else {
            return Err(DurableError::Conflict);
        };
        if start.flow != *self.runtime.flow()
            || start.parent.run_id != parent_id
            || start.parent.tenant_id != self.tenant
            || start.parent.application_id != self.runtime.application_id()
            || start.parent.runtime_id != self.runtime.runtime_id()
        {
            return Err(DurableError::Conflict);
        }
        if record.status != SubflowStatus::Running || stop.is_cancelled() {
            return Ok(record);
        }
        let cp = match self.recovery_page_size {
            Some(size) => parent.parent_header(parent_id, size).await?,
            None => parent
                .load(parent_id)
                .await?
                .ok_or(DurableError::Conflict)?,
        };
        if !matches!(
            cp.status,
            CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
        ) || !cp.active_nodes.iter().any(|a| {
            a.context == start.parent
                && a.node.kind == parrot_workflow_core::SUBFLOW
                && match &a.outcome {
                    ActiveNodeOutcome::Waiting { wait } => wait.key == child_id,
                    ActiveNodeOutcome::Unknown { operation_id, .. } => operation_id == child_id,
                    _ => false,
                }
        }) {
            return Err(DurableError::Conflict);
        }
        let db = self.backend(child_id, &signal);
        let budget = start.budget();
        let ctx = &start.parent;
        let delegated = ctx
            .capabilities
            .delegated()
            .map_err(|_| DurableError::Conflict)?;
        let mut metadata = ctx.metadata.clone();
        let identity =
            Sha256::digest(serde_json::to_vec(&start).map_err(|_| DurableError::Conflict)?);
        metadata.insert(
            "parrot.workflow.start".into(),
            OrchestrationValue::text(format!("{identity:x}")),
        );
        let verify = |child: &RunCheckpoint, runtime: &InlineRuntime| -> Result<(), DurableError> {
            runtime
                .validate_checkpoint(child)
                .map_err(|_| DurableError::Conflict)?;
            let admission = child.admission.as_ref().ok_or(DurableError::Conflict)?;
            let used = &admission.budget;
            if child.run_id != child_id
                || child.flow_id != start.flow.id
                || child.flow_version != start.flow.version
                || child.input.as_ref() != Some(&start.input)
                || child.fencing_token == 0
                || admission.context.tenant_id != ctx.tenant_id
                || admission.context.metadata != metadata
                || admission.context.deadline_unix_ms.is_none()
                || admission.context.deadline_unix_ms > ctx.deadline_unix_ms
                || !admission
                    .context
                    .capabilities
                    .as_ref()
                    .is_some_and(|c| c.is_narrower_than(&delegated))
                || used.max_steps != budget.max_steps
                || used.max_bytes != budget.max_bytes
                || used.max_external_calls != budget.max_external_calls
                || used.max_cost_micros != budget.max_cost_micros
                || used.max_wall_time_ms != budget.max_wall_time_ms
                || used.max_concurrency != budget.max_concurrency
                || used.consumed_steps != child.steps
                || child.steps > budget.max_steps
                || used.consumed_cost_micros > used.max_cost_micros
                || used.consumed_external_calls > used.max_external_calls
                || used.consumed_bytes > used.max_bytes
            {
                return Err(DurableError::Conflict);
            }
            Ok(())
        };
        let status = match self.inspect_child(&db, child_id).await? {
            None => {
                self.start(
                    child_id,
                    start.input.clone(),
                    budget.clone(),
                    RunContextOverrides {
                        tenant_id: ctx.tenant_id.clone(),
                        trace: ctx.trace.clone(),
                        deadline_unix_ms: ctx.deadline_unix_ms,
                        capabilities: Some(delegated.clone()),
                        initial_state: Some(ctx.state.value.clone()),
                        metadata: metadata.clone(),
                        fencing_token: 0,
                    },
                    &signal,
                    stop,
                )
                .await
            }
            Some((saved, runtime)) => {
                verify(&saved, &runtime)?;
                if matches!(
                    saved.status,
                    CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
                ) && !runtime
                    .has_ready_receipt_in(&saved, db.as_ref())
                    .await
                    .map_err(|e| DurableError::Store(e.to_string()))?
                {
                    return Ok(record);
                }
                match saved.status {
                    CheckpointStatus::Completed
                    | CheckpointStatus::Cancelled
                    | CheckpointStatus::Failed { .. } => RecoveryStatus::Superseded,
                    _ => {
                        self.advance(
                            child_id,
                            i64::try_from(saved.checkpoint_version)
                                .map_err(|_| DurableError::Conflict)?,
                            Action::Recover,
                            stop,
                        )
                        .await
                    }
                }
            }
        };
        match status {
            RecoveryStatus::Storage(error) => return Err(error),
            RecoveryStatus::Stopped => return Ok(record),
            _ => {}
        }
        let Some((child, runtime)) = self.inspect_child(&db, child_id).await? else {
            return match status {
                RecoveryStatus::Runtime(error) => Err(DurableError::Store(error.to_string())),
                _ => Ok(record),
            };
        };
        verify(&child, &runtime)?;
        match &child.status {
            CheckpointStatus::Completed
                if child.completed
                    && child.output.is_some()
                    && child.active_nodes.is_empty()
                    && child.steps > 0 =>
            {
                record.status = SubflowStatus::Completed;
                record.result = child.output;
            }
            CheckpointStatus::Completed => return Err(DurableError::Conflict),
            CheckpointStatus::Cancelled => {
                record.status = SubflowStatus::Cancelled;
                record.error = Some("child cancelled".into());
            }
            CheckpointStatus::Failed { error, .. } => {
                record.status = SubflowStatus::Failed;
                record.error = Some(format!("{}: {}", error.code, error.message));
            }
            _ => return Ok(record),
        }
        if !child.active_nodes.is_empty() {
            return Err(DurableError::Conflict);
        }
        if child.steps > 0
            || (record.status == SubflowStatus::Cancelled
                && !child
                    .events
                    .iter()
                    .any(|e| e.kind == parrot_orchestration_core::EventKind::NodeStarted))
        {
            let used = &child
                .admission
                .as_ref()
                .ok_or(DurableError::Conflict)?
                .budget;
            record.child_steps = Some(child.steps);
            record.usage = Some(parrot_orchestration_core::ResourceCost {
                bytes: used
                    .consumed_bytes
                    .checked_sub(budget.consumed_bytes)
                    .ok_or(DurableError::Conflict)?,
                external_calls: used
                    .consumed_external_calls
                    .checked_sub(budget.consumed_external_calls)
                    .ok_or(DurableError::Conflict)?,
                cost_micros: used
                    .consumed_cost_micros
                    .checked_sub(budget.consumed_cost_micros)
                    .ok_or(DurableError::Conflict)?,
            });
        }
        store
            .finish_child(record.clone(), Some(&start))
            .await
            .map_err(DurableError::Store)?;
        Ok(record)
    }
}
