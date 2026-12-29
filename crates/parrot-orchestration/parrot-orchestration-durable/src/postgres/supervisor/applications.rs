//! Application adapters select wake candidates. Only the runtime can admit a proof.
use super::*;
use parrot_orchestration_runtime::{ActiveNode, ActiveNodeOutcome, CommandEnvelope, CommandResult};

/// The application supplies authoritative proofs via NodeExecutor::resolution_proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplicationWaitPolicy {
    /// No automatic cancellation of an externally owned operation.
    Receipt,
    /// A side-effect-free wait with no separate resource to release.
    /// Unknown effects never acquire passive cancellation semantics.
    Passive,
}

#[derive(Clone)]
pub(in crate::postgres) struct Route {
    flow: String,
    flow_version: u64,
    kind: String,
    version: String,
    policy: ApplicationWaitPolicy,
}
pub(in crate::postgres) type WaitRoutes = Vec<Route>;

impl PostgresAtomicDurableStore {
    fn policy(&self, active: &ActiveNode) -> Option<ApplicationWaitPolicy> {
        self.waits
            .iter()
            .find(|r| {
                r.kind == active.node.kind
                    && r.version == active.node.version
                    && r.flow_version == active.context.flow_version
            })
            .map(|r| r.policy)
    }

    pub(in crate::postgres) fn passive(&self, active: &ActiveNode) -> bool {
        self.policy(active) == Some(ApplicationWaitPolicy::Passive)
    }

    pub(in crate::postgres) fn cancellable_waits(&self, cp: &RunCheckpoint) -> bool {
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
            let id = match &active.outcome {
                ActiveNodeOutcome::Waiting { wait }
                    if matches!(
                        active.node.kind.as_str(),
                        HUMAN_TASK | SUBFLOW | TIMER | WAIT_EVENT
                    ) || (self.waits.first().is_some_and(|r| r.flow == cp.flow_id)
                        && self.passive(active)) =>
                {
                    waiting = true;
                    &wait.key
                }
                ActiveNodeOutcome::Unknown { operation_id, .. } => operation_id,
                _ => return false,
            };
            if id.trim().is_empty() || !operations.insert(id) {
                return false;
            }
        }
        waiting
    }

    pub(in crate::postgres) async fn stage_wake(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        active: &ActiveNode,
        operation: &str,
        notified: bool,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let ctx = &active.context;
        if ns.application_id != ctx.application_id
            || ns.runtime_id != ctx.runtime_id
            || ns.tenant_id != ctx.tenant_id
            || ns.run_id != ctx.run_id
            || ctx.step_id.trim().is_empty()
            || operation.trim().is_empty()
        {
            return Err(DurableError::Conflict);
        }
        let inserted=sqlx::query("insert into orchestration_application_wakes as w
             (application_id,runtime_id,tenant_id,run_id,step_id,attempt,operation_id,passive,notified)
             values ($1,$2,$3,$4,$5,$6,$7,$8,$9)
             on conflict(application_id,runtime_id,tenant_id,run_id,step_id,attempt)
             do update set notified=w.notified or excluded.notified
             where w.operation_id=excluded.operation_id and w.passive=excluded.passive")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
            .bind(&ctx.step_id).bind(i64::from(ctx.attempt)).bind(operation)
            .bind(self.passive(active)).bind(notified)
            .execute(&mut **tx).await.map_err(sql_error)?;
        if inserted.rows_affected() != 1 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    // Pin a registered wait's policy before another host can deliver a wake
    // or downgrade an external receipt to a cancellable passive wait.
    pub(in crate::postgres) async fn settle_application_waits(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let mut steps = Vec::new();
        let mut attempts = Vec::new();
        let terminal = matches!(
            cp.status,
            CheckpointStatus::Completed
                | CheckpointStatus::Cancelled
                | CheckpointStatus::Failed { .. }
        );
        if !terminal {
            for active in &cp.active_nodes {
                let Some(op) = operation(active) else {
                    continue;
                };
                steps.push(active.context.step_id.as_str());
                attempts.push(i64::from(active.context.attempt));
                if self.policy(active).is_some() {
                    self.stage_wake(tx, active, op, false).await?;
                }
            }
        }
        if !self.waits.is_empty() || terminal {
            sqlx::query(
                "delete from orchestration_application_wakes w
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                  and not exists(select from unnest($5::text[],$6::bigint[]) a(step,attempt)
                    where a.step=w.step_id and a.attempt=w.attempt)",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&cp.run_id)
            .bind(steps)
            .bind(attempts)
            .execute(&mut **tx)
            .await
            .map_err(sql_error)?;
        }
        Ok(())
    }

    // Recheck every pinned sibling even for direct resolution or recovery
    // triggered by an unrelated receipt in the same parallel batch.
    pub(super) async fn validate_wait_routes(
        &self,
        cp: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        if !cp.active_nodes.iter().any(|a| operation(a).is_some()) {
            return Ok(());
        }
        let ns = &self.namespace;
        let rows = sqlx::query_as::<_, (String, i64, String, bool)>(
            "select step_id,attempt,operation_id,passive
            from orchestration_application_wakes
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&cp.run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(sql_error)?;
        for (step, attempt, op, passive) in rows {
            if !cp.active_nodes.iter().any(|a| {
                a.context.step_id == step
                    && i64::from(a.context.attempt) == attempt
                    && operation(a) == Some(op.as_str())
                    && self
                        .policy(a)
                        .is_some_and(|p| (p == ApplicationWaitPolicy::Passive) == passive)
            }) {
                return Err(DurableError::Conflict);
            }
        }
        Ok(())
    }
}

fn operation(active: &ActiveNode) -> Option<&str> {
    match &active.outcome {
        ActiveNodeOutcome::Waiting { wait } => Some(&wait.key),
        ActiveNodeOutcome::Unknown { operation_id, .. } => Some(operation_id),
        _ => None,
    }
}

impl PostgresRunSupervisor {
    /// Register a deployed node contract. Configure the same routes on each
    /// controller. Reserved Workflow kinds cannot be reclassified.
    pub fn with_application_wait(
        mut self,
        kind: &str,
        version: &str,
        policy: ApplicationWaitPolicy,
    ) -> Result<Self, DurableError> {
        let flow = self.runtime.flow();
        if kind.trim().is_empty()
            || version.trim().is_empty()
            || kind.starts_with("workflow.")
            || !flow
                .nodes
                .iter()
                .any(|n| n.kind == kind && n.version == version)
            || self
                .waits
                .iter()
                .any(|r| r.kind == kind && r.version == version)
        {
            return Err(DurableError::Conflict);
        }
        self.waits.push(Route {
            flow: flow.id.clone(),
            flow_version: flow.version,
            kind: kind.into(),
            version: version.into(),
            policy,
        });
        Ok(self)
    }

    /// Submit a host-authorized control command with this deployment's policies.
    pub async fn submit_application_control(
        &self,
        expected: u64,
        command: &CommandEnvelope,
    ) -> Result<CommandResult, DurableError> {
        use parrot_orchestration_runtime::RunCommand;
        let id = match &command.command {
            RunCommand::Cancel { run_id, .. }
            | RunCommand::Pause { run_id, .. }
            | RunCommand::Resume { run_id } => run_id,
            _ => return Err(DurableError::Conflict),
        };
        if !self.accepts(id) {
            return Err(DurableError::Conflict);
        }
        let flow = self.runtime.flow();
        self.backend(id, &CancellationHandle::new())
            .submit_control(&flow.id, flow.version, expected, command)
            .await
    }

    /// Call after persisting the receipt. This only schedules a read of the
    /// application's own proof. It cannot supply a result or replay a node.
    pub async fn notify_application_wait(
        &self,
        id: &str,
        revision: u64,
        step: &str,
        attempt: u32,
        operation: &str,
    ) -> Result<(), DurableError> {
        if !self.accepts(id) || id.trim().is_empty() || revision == 0 {
            return Err(DurableError::Conflict);
        }
        let db = self.backend(id, &CancellationHandle::new());
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        db.lock_run(&mut tx, id).await?;
        let raw:serde_json::Value=sqlx::query_scalar("select checkpoint from orchestration_runs
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and checkpoint_version=$5
              and (checkpoint->'status' ? 'Waiting' or checkpoint->'status' ? 'Unknown') for update")
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(id).bind(i64::try_from(revision).map_err(|_|DurableError::Conflict)?)
            .fetch_optional(&mut *tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let (cp, _) = history::header(raw)?;
        let flow = self.runtime.flow();
        if cp.run_id != id
            || cp.flow_id != flow.id
            || cp.flow_version != flow.version
            || cp.completed
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != self.tenant)
        {
            return Err(DurableError::Conflict);
        }
        let active = cp
            .active_nodes
            .iter()
            .find(|a| a.context.step_id == step && a.context.attempt == attempt)
            .ok_or(DurableError::Conflict)?;
        if self::operation(active) != Some(operation)
            || active.context.flow_version != flow.version
            || flow.node(&active.node.id) != Some(&active.node)
            || !self
                .waits
                .iter()
                .any(|r| r.kind == active.node.kind && r.version == active.node.version)
        {
            return Err(DurableError::Conflict);
        }
        db.stage_wake(&mut tx, active, operation, true).await?;
        db.finish_write(tx, "application-wake", step, revision)
            .await
    }

    pub(super) async fn recovery_candidates(&self) -> Result<Vec<(String, i64)>, DurableError> {
        sqlx::query_as::<_,(String,i64)>(
            "select r.run_id,r.checkpoint_version from orchestration_runs r
              join orchestration_leases l on r.application_id=l.application_id and r.runtime_id=l.runtime_id
                and r.tenant_id=l.tenant_id and l.lease_key=$4 || r.run_id
              where r.application_id=$1 and r.runtime_id=$2 and r.tenant_id=$3
                and r.run_id collate \"C\">$5 and l.expires_unix_ms<=floor(extract(epoch from clock_timestamp())*1000)::bigint
                and r.checkpoint->>'flow_id'=$6 and r.checkpoint->>'flow_version'=$7
                and ($9::text is null or r.run_id=$9)
                and (r.checkpoint->>'status'='InProgress' or r.checkpoint->'status' ? 'InFlight'
                  or ((r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown')
                    and exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
                    join orchestration_operation_receipts o on o.application_id=r.application_id
                      and o.runtime_id=r.runtime_id and o.tenant_id=r.tenant_id and o.run_id=r.run_id
                      and o.step_id=a#>>'{context,step_id}' and o.attempt::text=a#>>'{context,attempt}'
                      and o.operation_id=a#>>'{outcome,Unknown,operation_id}'
                      and o.result is not null and o.charge is not null))
                  or (cardinality($14::text[])>0 and (r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown')
                    and exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
                       join unnest($14::text[],$15::text[]) route(kind,version)
                         on route.kind=a#>>'{node,kind}' and route.version=a#>>'{node,version}'
                       where a->'outcome' ? 'Unknown'
                         and r.checkpoint->'admission'->'operations'->(a#>>'{context,step_id}') ? 'reservation'))
                  or ($10::boolean and (r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown')
                    and exists(select 1 from jsonb_array_elements(r.checkpoint->'active_nodes') a
                      where a#>>'{node,kind}'=$11 and a->'outcome' ? 'Unknown'))
                  or ((r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown') and exists(
                    select 1 from jsonb_array_elements(r.checkpoint->'active_nodes') a
                    join orchestration_workflow_receipts e on
                    e.application_id=r.application_id and e.runtime_id=r.runtime_id
                    and e.tenant_id=r.tenant_id and e.run_id=r.run_id
                    and (e.resumable or e.kind='subflow')
                    and ((e.kind='approval' and e.object_id=a#>>'{outcome,Waiting,wait,key}')
                      or (e.kind='compensation' and e.object_id=r.run_id and a#>>'{node,kind}'='workflow.compensate_stack'
                          and a->'outcome' ? 'Unknown')
                      or (e.kind='subflow' and e.object_id=coalesce(a#>>'{outcome,Unknown,operation_id}',a#>>'{outcome,Waiting,wait,key}')))))
                  or ((r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown')
                    and exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
                      where a->'outcome' ? 'Waiting' and a#>>'{node,kind}' in ($12,$13))
                    and exists(select from orchestration_run_commands c where c.application_id=r.application_id
                      and c.runtime_id=r.runtime_id and c.tenant_id=r.tenant_id and c.run_id=r.run_id
                      and c.receipt is null and c.signal='cancel'))
                  or (cardinality($16::text[])>0 and (r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown')
                    and exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
                      join unnest($16::text[],$17::text[],$18::boolean[]) route(kind,version,passive)
                        on route.kind=a#>>'{node,kind}' and route.version=a#>>'{node,version}'
                      join orchestration_application_wakes w
                        on w.application_id=r.application_id and w.runtime_id=r.runtime_id
                        and w.notified and w.passive=route.passive
                        and w.tenant_id=r.tenant_id and w.run_id=r.run_id
                        and w.step_id=a#>>'{context,step_id}' and w.attempt::text=a#>>'{context,attempt}'
                        and w.operation_id=coalesce(a#>>'{outcome,Waiting,wait,key}',a#>>'{outcome,Unknown,operation_id}')))
                  or (r.checkpoint->>'status'='Paused' and exists(
                    select 1 from orchestration_run_commands c where c.application_id=r.application_id
                    and c.runtime_id=r.runtime_id and c.tenant_id=r.tenant_id and c.run_id=r.run_id
                    and c.receipt is null and c.signal in ('resume','cancel'))))
              order by r.run_id collate \"C\" limit $8")
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(RUN_LEASE_PREFIX).bind(&self.after).bind(&self.runtime.flow().id)
            .bind(self.runtime.flow().version.to_string()).bind(i64::from(self.policy.page_size))
            .bind(self.bound_run.as_deref())
            .bind(self.receipt_lookup.is_some()).bind(parrot_workflow_core::SUBFLOW)
            .bind(parrot_workflow_core::TIMER).bind(parrot_workflow_core::WAIT_EVENT)
            .bind(self.operation_routes.iter().map(|r|r.kind.as_str()).collect::<Vec<_>>())
            .bind(self.operation_routes.iter().map(|r|r.version.as_str()).collect::<Vec<_>>())
            .bind(self.waits.iter().map(|r|r.kind.as_str()).collect::<Vec<_>>())
            .bind(self.waits.iter().map(|r|r.version.as_str()).collect::<Vec<_>>())
            .bind(self.waits.iter().map(|r|r.policy==ApplicationWaitPolicy::Passive).collect::<Vec<_>>())
            .fetch_all(&self.pool).await.map_err(sql_error)
    }
}
