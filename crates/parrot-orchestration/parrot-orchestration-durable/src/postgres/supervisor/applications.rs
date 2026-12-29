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
                    if cancellable_workflow_wait(&active.node.kind)
                        || (self.waits.first().is_some_and(|r| r.flow == cp.flow_id)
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

fn cancellable_workflow_wait(kind: &str) -> bool {
    #[cfg(feature = "workflow")]
    {
        workflow::waits::cancellable(kind)
    }
    #[cfg(not(feature = "workflow"))]
    {
        let _ = kind;
        false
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
            .submit_deployed_control(&flow.id, flow.version, expected, command, Some(flow))
            .await
    }

    async fn locked_wait_checkpoint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        db: &PostgresAtomicDurableStore,
        id: &str,
        revision: u64,
    ) -> Result<RunCheckpoint, DurableError> {
        if !self.accepts(id) || id.trim().is_empty() || revision == 0 {
            return Err(DurableError::Conflict);
        }
        db.lock_run(tx, id).await?;
        let raw:serde_json::Value=sqlx::query_scalar("select checkpoint from orchestration_runs
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and checkpoint_version=$5
              and (checkpoint->'status' ? 'Waiting' or checkpoint->'status' ? 'Unknown') for update")
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(id).bind(i64::try_from(revision).map_err(|_|DurableError::Conflict)?)
            .fetch_optional(&mut **tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let (cp, _) = history::header(raw)?;
        let flow = self.runtime.flow();
        if cp.run_id != id
            || cp.checkpoint_version != revision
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
        Ok(cp)
    }

    /// Pin all deployed custom waits of a quiescent checkpoint in one
    /// transaction, before controllers resume delivery. Returns the number
    /// of matching attempts, including identical bindings on an exact retry.
    /// Does not notify, resolve, cancel, or advance the checkpoint.
    pub async fn bind_application_waits(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<usize, DurableError> {
        let db = self.backend(id, &CancellationHandle::new());
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let cp = self
            .locked_wait_checkpoint(&mut tx, &db, id, revision)
            .await?;
        let idle: Option<bool> = sqlx::query_scalar(
            "select fencing_token >= $5 and expires_unix_ms <= floor(extract(epoch from clock_timestamp())*1000)::bigint
             from orchestration_leases where application_id=$1 and runtime_id=$2 and tenant_id=$3
               and lease_key=$4 for update")
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(format!("{RUN_LEASE_PREFIX}{id}"))
            .bind(i64::try_from(cp.fencing_token).map_err(|_| DurableError::Conflict)?)
            .fetch_optional(&mut *tx).await.map_err(sql_error)?;
        if idle != Some(true) || cp.fencing_token == 0 {
            return Err(DurableError::Conflict);
        }
        let flow = self.runtime.flow();
        let mut attempts = std::collections::BTreeSet::new();
        for active in &cp.active_nodes {
            let Some(op) = operation(active) else {
                continue;
            };
            let ctx = &active.context;
            if flow.node(&active.node.id) != Some(&active.node)
                || ctx.node_id != active.node.id
                || ctx.flow_version != flow.version
            {
                return Err(DurableError::Conflict);
            }
            if active.node.kind.starts_with("workflow.") {
                continue;
            }
            if db.policy(active).is_none() || !attempts.insert((&ctx.step_id, ctx.attempt)) {
                return Err(DurableError::Conflict);
            }
            db.stage_wake(&mut tx, active, op, false).await?;
        }
        if attempts.is_empty() {
            return Err(DurableError::Conflict);
        }
        db.finish_write(tx, "bind-application-waits", id, revision)
            .await?;
        Ok(attempts.len())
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
        let db = self.backend(id, &CancellationHandle::new());
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let cp = self
            .locked_wait_checkpoint(&mut tx, &db, id, revision)
            .await?;
        let flow = self.runtime.flow();
        let active = cp
            .active_nodes
            .iter()
            .find(|a| a.context.step_id == step && a.context.attempt == attempt)
            .ok_or(DurableError::Conflict)?;
        if self::operation(active) != Some(operation)
            || active.context.node_id != active.node.id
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
        let flow = self.runtime.flow();
        let mut query = sqlx::QueryBuilder::<Postgres>::new(
            "select r.run_id,r.checkpoint_version from orchestration_runs r
             join orchestration_leases l on r.application_id=l.application_id and r.runtime_id=l.runtime_id
               and r.tenant_id=l.tenant_id and l.lease_key=");
        query
            .push_bind(RUN_LEASE_PREFIX)
            .push(" || r.run_id where r.application_id=")
            .push_bind(self.runtime.application_id())
            .push(" and r.runtime_id=")
            .push_bind(self.runtime.runtime_id())
            .push(" and r.tenant_id=")
            .push_bind(&self.tenant)
            .push(" and r.run_id collate \"C\">")
            .push_bind(&self.after)
            .push(
                " and l.expires_unix_ms<=floor(extract(epoch from clock_timestamp())*1000)::bigint
               and r.checkpoint->>'flow_id'=",
            )
            .push_bind(&flow.id)
            .push(" and r.checkpoint->>'flow_version'=")
            .push_bind(flow.version.to_string());
        if let Some(run) = &self.bound_run {
            query.push(" and r.run_id=").push_bind(run);
        }
        query.push(
            " and (r.checkpoint->>'status'='InProgress' or r.checkpoint->'status' ? 'InFlight'
             or (r.checkpoint->>'status'='Paused' and exists(
                 select from orchestration_run_commands c where c.application_id=r.application_id
                 and c.runtime_id=r.runtime_id and c.tenant_id=r.tenant_id and c.run_id=r.run_id
                 and c.receipt is null and c.signal in ('resume','cancel')))
             or ((r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown') and (
                 exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a
                 join orchestration_operation_receipts o on o.application_id=r.application_id
                   and o.runtime_id=r.runtime_id and o.tenant_id=r.tenant_id and o.run_id=r.run_id
                   and o.step_id=a#>>'{context,step_id}' and o.attempt::text=a#>>'{context,attempt}'
                   and o.operation_id=a#>>'{outcome,Unknown,operation_id}'
                   and o.result is not null and o.charge is not null)",
        );
        if !self.operation_routes.is_empty() {
            query.push(" or exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a join unnest(")
                .push_bind(self.operation_routes.iter().map(|r| r.kind.as_str()).collect::<Vec<_>>())
                .push(",")
                .push_bind(self.operation_routes.iter().map(|r| r.version.as_str()).collect::<Vec<_>>())
                .push(") route(kind,version) on route.kind=a#>>'{node,kind}' and route.version=a#>>'{node,version}'
                   where a->'outcome' ? 'Unknown'
                   and r.checkpoint->'admission'->'operations'->(a#>>'{context,step_id}') ? 'reservation')");
        }
        #[cfg(feature = "workflow")]
        workflow::waits::add_candidates(&mut query, flow, self.receipt_lookup.is_some());
        if !self.waits.is_empty() {
            query.push(" or exists(select from jsonb_array_elements(r.checkpoint->'active_nodes') a join unnest(")
                .push_bind(self.waits.iter().map(|r| r.kind.as_str()).collect::<Vec<_>>())
                .push(",")
                .push_bind(self.waits.iter().map(|r| r.version.as_str()).collect::<Vec<_>>())
                .push(",")
                .push_bind(self.waits.iter().map(|r| r.policy==ApplicationWaitPolicy::Passive).collect::<Vec<_>>())
                .push(") route(kind,version,passive)
                   on route.kind=a#>>'{node,kind}' and route.version=a#>>'{node,version}'
                 join orchestration_application_wakes w
                   on w.application_id=r.application_id and w.runtime_id=r.runtime_id
                   and w.notified and w.passive=route.passive
                   and w.tenant_id=r.tenant_id and w.run_id=r.run_id
                   and w.step_id=a#>>'{context,step_id}' and w.attempt::text=a#>>'{context,attempt}'
                   and w.operation_id=coalesce(a#>>'{outcome,Waiting,wait,key}',a#>>'{outcome,Unknown,operation_id}'))");
        }
        query
            .push("))) order by r.run_id collate \"C\" limit ")
            .push_bind(i64::from(self.policy.page_size));
        query
            .build_query_as()
            .fetch_all(&self.pool)
            .await
            .map_err(sql_error)
    }
}
