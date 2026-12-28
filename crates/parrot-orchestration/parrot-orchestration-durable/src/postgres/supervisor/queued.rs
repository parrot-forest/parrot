use super::*;
use sha2::{Digest, Sha256};
use start_queue::Claim;
use std::collections::BTreeSet;

#[derive(serde::Serialize, serde::Deserialize)]
struct Request {
    namespace: DurableNamespace,
    deployment: [u8; 32],
    input: OrchestrationValue,
    budget: BudgetSnapshot,
    context: RunContextOverrides,
}

fn ticket(id: &str, row: &PgRow) -> Result<StartTicket, DurableError> {
    let state = match row.try_get::<&str, _>("status").map_err(sql_error)? {
        "queued" => StartState::Queued,
        "started" => StartState::Started,
        "cancelled" => StartState::Cancelled,
        "expired" => StartState::Expired,
        "rejected" => StartState::Rejected,
        _ => return Err(DurableError::Conflict),
    };
    Ok(StartTicket {
        run_id: id.into(),
        state,
        position: db_u64(
            row.try_get("position").map_err(sql_error)?,
            "start position",
        )?,
        expires_unix_ms: db_u64(row.try_get("expires").map_err(sql_error)?, "start expiry")?,
    })
}

impl PostgresRunSupervisor {
    fn queue_scope(&self, id: &str) -> Result<DurableNamespace, DurableError> {
        if self.production.is_none() || !self.accepts(id) || id.trim().is_empty() {
            return Err(DurableError::Conflict);
        }
        Ok(DurableNamespace::new(
            self.runtime.application_id(),
            self.runtime.runtime_id(),
            &self.tenant,
            id,
        ))
    }

    /// Persist a new production run before taking execution capacity. The run
    /// id is an idempotency key. Queue and execution time share one wall budget.
    pub async fn enqueue_start(
        &self,
        id: &str,
        input: OrchestrationValue,
        budget: BudgetSnapshot,
        mut context: RunContextOverrides,
    ) -> Result<StartTicket, DurableError> {
        let ns = self.queue_scope(id)?;
        let config = self.production.as_ref().ok_or(DurableError::Conflict)?;
        let policy = self
            .runtime
            .concurrency_policy()
            .ok_or(DurableError::Conflict)?;
        let width = budget
            .max_concurrency
            .checked_sub(budget.active_concurrency)
            .filter(|n| *n > 0 && *n <= config.max_tenant_concurrency)
            .ok_or(DurableError::Conflict)?;
        if context.fencing_token != 0
            || context.tenant_id != self.tenant
            || budget.steps_remaining() == 0
            || budget.max_steps > self.runtime.flow().policies.max_steps
            || budget.max_wall_time_ms > self.runtime.flow().policies.max_wall_time_ms
            || budget.consumed_wall_time_ms >= budget.max_wall_time_ms
            || budget.consumed_bytes > budget.max_bytes
            || budget.consumed_external_calls > budget.max_external_calls
            || budget.consumed_cost_micros > budget.max_cost_micros
        {
            return Err(DurableError::Conflict);
        }
        let mut classes = BTreeSet::new();
        let mut wait = u64::MAX;
        let mut priority = u32::MAX;
        for node in &self.runtime.flow().nodes {
            let req = node
                .resource_request()
                .map_err(|_| DurableError::Conflict)?
                .ok_or(DurableError::Conflict)?;
            if req.units > width {
                return Err(DurableError::Conflict);
            }
            let class = policy
                .class_limits
                .get(&req.class)
                .ok_or(DurableError::Conflict)?;
            wait = wait.min(class.queue_timeout_ms);
            priority = priority.min(class.priority);
            classes.insert(req.class);
        }
        let classes = classes.into_iter().collect::<Vec<_>>();
        let deployment = self
            .runtime
            .prepare_queued_start(&input, &mut context)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let wall = budget.max_wall_time_ms - budget.consumed_wall_time_ms;
        let parent = context.deadline_unix_ms.unwrap_or(u64::MAX);
        let request = Request {
            namespace: ns.clone(),
            deployment,
            input,
            budget,
            context,
        };
        let body = serde_json::to_vec(&request).map_err(json_error)?;
        let digest = Sha256::digest(&body).to_vec();
        let db = self.backend(id, &CancellationHandle::new());
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        db.lock_run(&mut tx, id).await?;
        let pinned: serde_json::Value = sqlx::query_scalar(
            "select config from orchestration_production
            where application_id=$1 and runtime_id=$2 for update",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)?;
        if pinned != config.pinned(&self.runtime)? {
            return Err(DurableError::Fenced);
        }
        if let Some(existing)=sqlx::query("select position,expires,digest,
            case when status='queued' and expires<=floor(extract(epoch from clock_timestamp())*1000)::bigint
             then 'expired' else status end as status
            from orchestration_starts where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&self.tenant).bind(id)
            .fetch_optional(&mut *tx).await.map_err(sql_error)? {
            if existing.try_get::<Vec<u8>,_>("digest").map_err(sql_error)?!=digest{return Err(DurableError::Conflict)}
            return ticket(id,&existing)
        }
        let occupied:bool=sqlx::query_scalar("select exists(select from orchestration_runs
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4)
            or exists(select from orchestration_leases where application_id=$1 and runtime_id=$2 and tenant_id=$3
            and lease_key=$5||$4)")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&self.tenant).bind(id).bind(RUN_LEASE_PREFIX)
            .fetch_one(&mut *tx).await.map_err(sql_error)?;
        if occupied {
            return Err(DurableError::Conflict);
        }
        let pending: Vec<Vec<String>> = sqlx::query_scalar(
            "select classes from orchestration_starts
            where application_id=$1 and runtime_id=$2 and status='queued'
            and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?;
        if pending.len() >= policy.queue_capacity
            || classes.iter().any(|c| {
                pending.iter().filter(|v| v.contains(c)).count()
                    >= policy.class_limits[c].queue_capacity
            })
        {
            return Err(DurableError::Store("production start queue full".into()));
        }
        let now: i64 =
            sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
                .fetch_one(&mut *tx)
                .await
                .map_err(sql_error)?;
        let now = db_u64(now, "database clock")?;
        let deadline = parent.min(now.saturating_add(wall)).min(i64::MAX as u64);
        let expires = deadline.min(now.saturating_add(wait));
        if expires <= now {
            return Err(DurableError::Conflict);
        }
        let seal = seal(
            &digest,
            i64::from(priority),
            &classes,
            expires as i64,
            deadline as i64,
        )?;
        let row=sqlx::query("insert into orchestration_starts
            (application_id,runtime_id,tenant_id,run_id,flow_id,flow_version,priority,classes,expires,deadline,digest,body,status,seal)
            values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,'queued',$13) returning position,status,expires")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(id)
            .bind(&self.runtime.flow().id).bind(self.runtime.flow().version.to_string())
            .bind(i64::from(priority)).bind(classes).bind(expires as i64).bind(deadline as i64).bind(digest).bind(body).bind(seal)
            .fetch_one(&mut *tx).await.map_err(sql_error)?;
        let saved = ticket(id, &row)?;
        db.publish_feed(&mut tx, &[db.observation(id, EventType::RunQueued, id)])
            .await?;
        db.finish_write(tx, "enqueue-start", id, saved.position)
            .await?;
        Ok(saved)
    }

    /// Returns the durable handoff state, not a business completion receipt.
    pub async fn start_ticket(&self, id: &str) -> Result<Option<StartTicket>, DurableError> {
        let ns = self.queue_scope(id)?;
        let row=sqlx::query("select position,expires,
            case when status='queued' and expires<=floor(extract(epoch from clock_timestamp())*1000)::bigint
             then 'expired' else status end as status from orchestration_starts
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&self.tenant).bind(id)
            .fetch_optional(&self.pool).await.map_err(sql_error)?;
        row.as_ref().map(|r| ticket(id, r)).transpose()
    }

    /// Cancel until the first checkpoint wins. Started runs use normal run control.
    pub async fn cancel_queued_start(&self, id: &str) -> Result<StartTicket, DurableError> {
        let ns = self.queue_scope(id)?;
        let db = self.backend(id, &CancellationHandle::new());
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        db.lock_run(&mut tx, id).await?;
        let queued: bool = sqlx::query_scalar(
            "select status='queued' from orchestration_starts
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for update",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Conflict)?;
        let row=sqlx::query("update orchestration_starts set status=case
             when status!='queued' then status
             when expires<=floor(extract(epoch from clock_timestamp())*1000)::bigint then 'expired'
             else 'cancelled' end, body=null
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 returning position,status,expires")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(id)
            .fetch_optional(&mut *tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let saved = ticket(id, &row)?;
        if queued && saved.state == StartState::Cancelled {
            db.publish_feed(&mut tx, &[db.observation(id, EventType::RunCancelled, id)])
                .await?;
        }
        db.finish_write(tx, "cancel-start", id, saved.position)
            .await?;
        Ok(saved)
    }

    /// Try the oldest eligible start at the highest priority in this deployment.
    /// Busy tickets remain queued. Losing the lease before the first checkpoint
    /// restores eligibility; afterwards only checkpoint recovery can proceed.
    pub async fn dispatch_queued_start(
        &self,
        stop: &CancellationHandle,
    ) -> Result<Option<RecoveryReport>, DurableError> {
        if stop.is_cancelled() {
            return Ok(None);
        }
        if self.production.is_none() {
            return Err(DurableError::Conflict);
        }
        let app = self.runtime.application_id();
        let rt = self.runtime.runtime_id();
        sqlx::query("update orchestration_starts set status='expired',body=null
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and status='queued'
             and expires<=floor(extract(epoch from clock_timestamp())*1000)::bigint and ($4::text is null or run_id=$4)")
            .bind(app).bind(rt).bind(&self.tenant).bind(self.bound_run.as_deref())
            .execute(&self.pool).await.map_err(sql_error)?;
        let Some(row)=sqlx::query("select run_id,body,position,digest,deadline,expires,priority,classes,seal from orchestration_starts s
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and status='queued'
             and flow_id=$4 and flow_version=$5 and ($6::text is null or run_id=$6)
             and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint
             and not exists(select from orchestration_leases l where l.application_id=s.application_id
                and l.runtime_id=s.runtime_id and l.tenant_id=s.tenant_id and l.lease_key=$7||s.run_id
                and l.expires_unix_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint)
             order by priority,position limit 1")
            .bind(app).bind(rt).bind(&self.tenant).bind(&self.runtime.flow().id).bind(self.runtime.flow().version.to_string())
            .bind(self.bound_run.as_deref()).bind(RUN_LEASE_PREFIX)
            .fetch_optional(&self.pool).await.map_err(sql_error)? else{return Ok(None)};
        let id: String = row.try_get("run_id").map_err(sql_error)?;
        let claim = Claim {
            seal: row.try_get("seal").map_err(sql_error)?,
            position: row.try_get("position").map_err(sql_error)?,
            digest: row.try_get("digest").map_err(sql_error)?,
            deadline: row.try_get("deadline").map_err(sql_error)?,
            expires: row.try_get("expires").map_err(sql_error)?,
        };
        let body: Vec<u8> = row.try_get("body").map_err(sql_error)?;
        let priority: i64 = row.try_get("priority").map_err(sql_error)?;
        let classes: Vec<String> = row.try_get("classes").map_err(sql_error)?;
        if Sha256::digest(&body).as_slice() != claim.digest
            || seal(
                &claim.digest,
                priority,
                &classes,
                claim.expires,
                claim.deadline,
            )? != claim.seal
        {
            sqlx::query("update orchestration_starts set status='rejected',body=null where application_id=$1
                and runtime_id=$2 and tenant_id=$3 and run_id=$4 and position=$5 and status='queued'")
                .bind(app).bind(rt).bind(&self.tenant).bind(&id).bind(claim.position)
                .execute(&self.pool).await.map_err(sql_error)?;
            return Ok(Some(RecoveryReport {
                run_id: id,
                status: RecoveryStatus::Storage(DurableError::Conflict),
            }));
        }
        let Request {
            namespace,
            deployment,
            input,
            budget,
            mut context,
        } = serde_json::from_slice(&body).map_err(json_error)?;
        if namespace != self.queue_scope(&id)?
            || context.tenant_id != self.tenant
            || context.fencing_token != 0
            || self
                .runtime
                .prepare_queued_start(&input, &mut context)
                .await
                .map_err(|e| DurableError::Store(e.to_string()))?
                != deployment
        {
            return Err(DurableError::Fenced);
        }
        context.deadline_unix_ms = Some(db_u64(claim.deadline, "run deadline")?);
        let status = self
            .start_inner(
                &id,
                input,
                budget,
                context,
                &CancellationHandle::new(),
                stop,
                Some(&claim),
            )
            .await;
        if matches!(
            status,
            RecoveryStatus::Superseded
                | RecoveryStatus::Runtime(RuntimeError::ResourceExhausted {
                    resource: "production concurrency",
                    ..
                })
        ) {
            return Ok(None);
        }
        Ok(Some(RecoveryReport { run_id: id, status }))
    }
}

fn seal(
    digest: &[u8],
    priority: i64,
    classes: &[String],
    expires: i64,
    deadline: i64,
) -> Result<Vec<u8>, DurableError> {
    let bytes = serde_json::to_vec(&("start-v1", digest, priority, classes, expires, deadline))
        .map_err(json_error)?;
    Ok(Sha256::digest(bytes).to_vec())
}
