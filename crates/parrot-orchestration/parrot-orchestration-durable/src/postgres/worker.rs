//! PostgreSQL dispatch for trusted schedulers sharing one application/runtime.
use super::*;
use parrot_orchestration_core::{
    ExecutionProfile, NodeContext, NodeFailure, NodeOutcome, NodeSpec,
};
use parrot_orchestration_runtime::{
    ActiveNodeOutcome, CheckpointStatus, WorkItem, WorkResult, WorkerDescriptor, WorkerError,
    WorkerQueue,
};
use parrot_orchestration_runtime::{
    BudgetDelta, CancellationHandle, ExecutionDispatcher, NodeError, NodeExecutor,
};
use std::{sync::Arc, time::Duration};
#[cfg(feature = "workflow")]
mod activity;
mod service;
#[cfg(feature = "workflow")]
pub use activity::ClaimedActivityStore;
pub use service::{WorkerServicePolicy, WorkerShutdownReport};

/// A caller may drop the worker future while a downstream task still holds
/// a clone of its signal. Notify it before dropping the execution future.
struct CancelOnDrop<'a>(Option<&'a CancellationHandle>);

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(signal) = self.0 {
            signal.cancel();
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DispatchPolicy {
    pub capacity: u32,
    pub lease_ms: u32,
    /// Positive burst sizes. Unlisted tenants get one slot each round.
    pub weights: BTreeMap<String, u16>,
}

#[derive(Clone, Debug)]
pub struct WorkRouting {
    pub priority: i32,
    pub resource: String,
    /// Mandatory for non-repeatable work. Expiry retains this operation for
    /// reconciliation. Only pure or downstream-idempotent work may omit it.
    pub operation_id: Option<String>,
}

impl PostgresWorkerQueue {
    /// Sample outstanding unclaimed work and distinct live owners at one
    /// database timestamp. Finished and expired items do not count as active.
    pub async fn sample_metrics(
        &self,
        meter: &parrot_orchestration_runtime::metrics::Metrics,
    ) -> Result<()> {
        let (depth,workers):(i64,i64)=sqlx::query_as(
            "with sample as (select floor(extract(epoch from statement_timestamp())*1000)::bigint as stamp)
             select count(*) filter (where owner is null or (operation_id is null and expires<=stamp)),
                    count(distinct owner) filter (where expires>stamp)
             from orchestration_work, sample
             where application_id=$1 and runtime_id=$2 and result is null and deadline>stamp")
            .bind(&self.app).bind(&self.runtime).fetch_one(&self.pool).await.map_err(store)?;
        meter.set_queue(depth as u64, workers as u64);
        Ok(())
    }

    async fn poll_controlled(
        &self,
        d: &WorkerDescriptor,
        limit: usize,
        stop: Option<&CancellationHandle>,
    ) -> Result<Vec<WorkItem>> {
        if d.worker_id.trim().is_empty() || d.max_concurrency == 0 || d.version.trim().is_empty() {
            return Err(reject("invalid worker descriptor"));
        }
        if limit == 0 || (!d.runtime_ids.is_empty() && !d.runtime_ids.contains(&self.runtime)) {
            return Ok(vec![]);
        }
        let mut tx = self.pool.begin().await.map_err(store)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(store)?;
        let (mut last, mut remaining) = self.lock(&mut tx).await?;
        if stop.is_some_and(CancellationHandle::is_cancelled)
            || self.draining(&mut tx, &d.worker_id).await?
        {
            return Ok(vec![]);
        }
        let now = clock(&mut tx).await?;
        let active:i64=sqlx::query_scalar("select count(*) from orchestration_work where application_id=$1 and runtime_id=$2 and owner=$3 and expires>$4 and result is null")
            .bind(&self.app).bind(&self.runtime).bind(&d.worker_id).bind(now).fetch_one(&mut *tx).await.map_err(store)?;
        let count = limit.min((d.max_concurrency as usize).saturating_sub(active as usize));
        let kinds: Vec<_> = d.node_kinds.iter().cloned().collect();
        let resources: Vec<_> = d.resource_classes.iter().cloned().collect();
        let mut batch = Vec::new();
        let mut denied = false;
        for _ in 0..count {
            let Some(row)=sqlx::query("select w.tenant_id,w.item,w.work_id,w.started from orchestration_work w
                join orchestration_runs r using(application_id,runtime_id,tenant_id,run_id)
                where w.application_id=$1 and w.runtime_id=$2 and w.result is null and w.revision=r.checkpoint_version
                and not exists(select 1 from orchestration_run_commands c
                    where c.application_id=w.application_id and c.runtime_id=w.runtime_id and c.tenant_id=w.tenant_id
                    and c.run_id=w.run_id and c.signal='cancel' and c.receipt is null)
                and w.deadline>$3 and (w.owner is null or (w.operation_id is null and w.expires<=$3))
                and (cardinality($4::text[])=0 or w.kind=any($4))
                and (cardinality($5::text[])=0 or w.resource=any($5))
                order by case when $7::int>0 and w.tenant_id=$6 then 0 when w.tenant_id collate \"C\">$6 then 1 else 2 end,
                w.tenant_id collate \"C\",w.priority desc,w.deadline,w.position limit 1 for update of w for share of r")
                .bind(&self.app).bind(&self.runtime).bind(now).bind(&kinds).bind(&resources).bind(&last).bind(remaining)
                .fetch_optional(&mut *tx).await.map_err(store)? else {break};
            let tenant: String = row.get("tenant_id");
            let mut item: WorkItem = serde_json::from_value(row.get("item")).map_err(store)?;
            if item.work_id != row.get::<String, _>("work_id") || item.tenant_id != tenant {
                return Err(reject("inconsistent queue item"));
            }
            // The original SELECT can have waited for a concurrent command to commit.
            if self.cancel_pending(&mut tx, &item).await? {
                continue;
            }
            let acquired = match self.authorize(&mut tx, &item).await {
                Ok(now) => now,
                Err(WorkerError::Rejected(_)) => {
                    self.reject_unadmitted(&mut tx, &item, row.get("started"))
                        .await?;
                    denied = true;
                    continue;
                }
                Err(e) => return Err(e),
            };
            let Some((token,expires))=sqlx::query_as::<_,(i64,i64)>("update orchestration_work set owner=$4, fence=nextval('orchestration_work_fence'),
                started=false,expires=least(deadline,$5) where application_id=$1 and runtime_id=$2 and work_id=$3 and deadline>$6 returning fence,expires")
                .bind(&self.app).bind(&self.runtime).bind(&item.work_id).bind(&d.worker_id)
                .bind(acquired+i64::from(self.policy.lease_ms)).bind(acquired).fetch_optional(&mut *tx).await.map_err(store)? else {break};
            if tenant != last || remaining == 0 {
                remaining = i32::from(self.policy.weights.get(&tenant).copied().unwrap_or(1));
            }
            last = tenant;
            remaining -= 1;
            item.fencing_token = token as u64;
            item.lease_expires_unix_ms = expires as u64;
            batch.push(item);
        }
        if stop.is_some_and(CancellationHandle::is_cancelled) {
            tx.rollback().await.map_err(store)?;
            return Ok(vec![]);
        }
        if denied || !batch.is_empty() {
            sqlx::query("update orchestration_dispatch set last_tenant=$3,remaining=$4 where application_id=$1 and runtime_id=$2")
                .bind(&self.app).bind(&self.runtime).bind(last).bind(remaining).execute(&mut *tx).await.map_err(store)?;
            // Later row locks can outlive earlier claims. Roll back the entire
            // batch before publishing any owner or advancing the fair cursor.
            // Policy rows remain locked, but grants can expire while we wait.
            let sampled = std::time::Instant::now();
            let now = clock(&mut tx).await? as u64;
            if stop.is_some_and(CancellationHandle::is_cancelled)
                || batch
                    .iter()
                    .any(|item| item.lease_expires_unix_ms <= now || !Self::grants_valid(item, now))
            {
                tx.rollback().await.map_err(store)?;
                return Ok(vec![]);
            }
            commit(tx, &d.worker_id).await?;
            let confirmed = confirmation_time(sampled, now);
            if batch.iter().any(|item| {
                item.lease_expires_unix_ms <= confirmed || !Self::grants_valid(item, confirmed)
            }) {
                // Ownership was committed. Do not expose a partial batch or
                // automatically retry a potentially non-repeatable operation.
                return Err(WorkerError::OutcomeUnknown(d.worker_id.clone()));
            }
        }
        Ok(batch)
    }
}

#[async_trait]
impl WorkerQueue for PostgresWorkerQueue {
    async fn poll(&self, d: &WorkerDescriptor, limit: usize) -> Result<Vec<WorkItem>> {
        self.poll_controlled(d, limit, None).await
    }

    async fn ack(&self, id: &str, token: u64) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(store)?;
        let rows=sqlx::query("update orchestration_work set acknowledged=true,expires=0 where application_id=$1 and runtime_id=$2 and work_id=$3 and fence=$4 and result is not null")
            .bind(&self.app).bind(&self.runtime).bind(id).bind(integer(token)?).execute(&mut *tx).await.map_err(store)?.rows_affected();
        if rows == 0 {
            return Err(WorkerError::StaleWorker);
        }
        commit(tx, id).await
    }

    async fn nack(&self, id: &str, token: u64, _reason: String) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(store)?;
        let (row, _) = self.active(&mut tx, id, token).await?;
        if row.get::<Option<serde_json::Value>, _>("result").is_some() {
            return Err(WorkerError::StaleWorker);
        }
        if row.get::<Option<String>, _>("operation_id").is_some() {
            return Err(reject("non-repeatable work requires an explicit outcome"));
        }
        sqlx::query("update orchestration_work set owner=null,expires=0 where application_id=$1 and runtime_id=$2 and work_id=$3")
            .bind(&self.app).bind(&self.runtime).bind(id).execute(&mut *tx).await.map_err(store)?;
        commit(tx, id).await
    }

    async fn renew(&self, id: &str, token: u64, ttl: u64) -> Result<WorkItem> {
        if ttl == 0 {
            return Err(reject("zero lease"));
        }
        let mut tx = self.pool.begin().await.map_err(store)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(store)?;
        let (row, _) = self.active(&mut tx, id, token).await?;
        if row.get::<Option<serde_json::Value>, _>("result").is_some() {
            return Err(WorkerError::StaleWorker);
        }
        let mut item: WorkItem = serde_json::from_value(row.get("item")).map_err(store)?;
        let now = self.authorize(&mut tx, &item).await?;
        if self.cancel_pending(&mut tx, &item).await? {
            return Err(WorkerError::StaleWorker);
        }
        let sampled = std::time::Instant::now();
        let (expires, stamp): (i64, i64) = sqlx::query_as(
            "update orchestration_work set expires=least(deadline,greatest(expires,$4))
           where application_id=$1 and runtime_id=$2 and work_id=$3
             and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint
             returning expires, floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .bind(&self.app)
        .bind(&self.runtime)
        .bind(id)
        .bind(now + integer(ttl.min(self.policy.lease_ms.into()))?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(store)?
        .ok_or(WorkerError::StaleWorker)?;
        commit(tx, id).await?;
        let confirmed = confirmation_time(sampled, stamp as u64);
        if expires as u64 <= confirmed || !Self::grants_valid(&item, confirmed) {
            return Err(WorkerError::StaleWorker);
        }
        item.fencing_token = token;
        item.lease_expires_unix_ms = expires as u64;
        Ok(item)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum WorkDisposition {
    Ready,
    Running {
        worker_id: String,
        fencing_token: u64,
        expires: u64,
    },
    Expired,
    Superseded,
    Unknown {
        operation_id: String,
    },
    Finished {
        result: Box<WorkResult>,
        acknowledged: bool,
    },
}

#[derive(Clone)]
pub struct PostgresWorkerQueue {
    shutdowns: Arc<std::sync::atomic::AtomicU64>,
    require_policy: bool,
    pool: PgPool,
    app: String,
    runtime: String,
    policy: DispatchPolicy,
}

/// Remote dispatch for nodes with stable operation ids or retry-safe effects.
/// Runs must use the same PostgreSQL namespace for their checkpoints.
pub struct PostgresQueueDispatcher {
    pub queue: PostgresWorkerQueue,
    pub priority: i32,
    pub resource: String,
}

#[async_trait]
impl ExecutionDispatcher for PostgresQueueDispatcher {
    async fn recover(
        &self,
        cp: &RunCheckpoint,
        active: &parrot_orchestration_runtime::ActiveNode,
    ) -> std::result::Result<Option<NodeOutcome>, parrot_orchestration_runtime::RuntimeError> {
        let ctx = &active.context;
        let problem = || parrot_orchestration_runtime::RuntimeError::Unknown {
            node: active.node.id.clone(),
            operation_id: format!("{}:in-flight", cp.run_id),
            reason: "cannot verify durable worker receipt".into(),
        };
        if ctx.application_id != self.queue.app
            || ctx.runtime_id != self.queue.runtime
            || ctx.tenant_id.is_empty()
            || ctx.run_id != cp.run_id
            || ctx.node_id != active.node.id
        {
            return Ok(None);
        }
        let revision = cp
            .admission
            .as_ref()
            .and_then(|a| a.dispatch_revisions.get(&ctx.step_id))
            .copied()
            .unwrap_or(cp.checkpoint_version);
        if revision == 0 || revision > cp.checkpoint_version {
            return Ok(None);
        }
        let id = work_identity(ctx).map_err(|_| problem())?;
        let row = sqlx::query(
            "select w.item,w.fence,w.result,w.operation_id from orchestration_work w
            join orchestration_runs r using(application_id,runtime_id,tenant_id,run_id)
            where w.application_id=$1 and w.runtime_id=$2 and w.tenant_id=$3 and w.run_id=$4
            and w.work_id=$5 and w.step_id=$6 and w.revision=$7 and r.checkpoint_version=$8
            and w.fence>0 and (w.result is not null or (w.operation_id is not null and w.owner is not null
            and w.expires<=floor(extract(epoch from clock_timestamp())*1000)::bigint)) for share of w",
        )
        .bind(&self.queue.app)
        .bind(&self.queue.runtime)
        .bind(&ctx.tenant_id)
        .bind(&cp.run_id)
        .bind(&id)
        .bind(&ctx.step_id)
        .bind(integer(revision).map_err(|_| problem())?)
        .bind(integer(cp.checkpoint_version).map_err(|_| problem())?)
        .fetch_optional(&self.queue.pool)
        .await
        .map_err(|_| problem())?;
        let Some(row) = row else { return Ok(None) };
        let item: WorkItem = serde_json::from_value(row.get("item")).map_err(|_| problem())?;
        if let Some(binding) = cp
            .admission
            .as_ref()
            .and_then(|a| a.operations.get(&ctx.step_id))
        {
            binding.verify(&active.node, ctx).map_err(|_| problem())?;
            if row.get::<Option<String>, _>("operation_id").as_ref() != Some(&binding.operation_id)
            {
                return Err(parrot_orchestration_runtime::RuntimeError::Unknown {
                    node: active.node.id.clone(),
                    operation_id: binding.operation_id.clone(),
                    reason: "worker receipt operation differs from admission".into(),
                });
            }
        }
        if item.context != *ctx
            || item.node != active.node
            || item.tenant_id != ctx.tenant_id
            || item.work_id != id
            || item.run_id != cp.run_id
            || item.checkpoint_version != revision
        {
            return Err(problem());
        }
        let Some(value) = row.get::<Option<serde_json::Value>, _>("result") else {
            let operation_id = row
                .get::<Option<String>, _>("operation_id")
                .ok_or_else(problem)?;
            return Ok(Some(NodeOutcome::Unknown {
                operation_id,
                reason: "worker lease expired before a receipt was committed".into(),
            }));
        };
        let result: WorkResult = serde_json::from_value(value).map_err(|_| problem())?;
        if result.work_id != id
            || result.run_id != cp.run_id
            || result.expected_checkpoint_version != revision
            || result.fencing_token != row.get::<i64, _>("fence") as u64
        {
            return Err(problem());
        }
        Ok(Some(result.outcome))
    }

    async fn dispatch(
        &self,
        _: &ExecutionProfile,
        executor: Arc<dyn NodeExecutor>,
        node: &NodeSpec,
        ctx: NodeContext,
        cancel: &CancellationHandle,
    ) -> std::result::Result<NodeOutcome, NodeError> {
        Ok(self
            .dispatch_admitted(executor, node, ctx, cancel)
            .await?
            .unwrap_or(NodeOutcome::Cancelled))
    }
}

impl PostgresQueueDispatcher {
    /// None means the queue confirmed cancellation before inserting work.
    /// A worker-reported cancellation is Some(Cancelled) and may require
    /// application-specific evidence before releasing a reservation.
    pub async fn dispatch_admitted(
        &self,
        executor: Arc<dyn NodeExecutor>,
        node: &NodeSpec,
        ctx: NodeContext,
        cancel: &CancellationHandle,
    ) -> std::result::Result<Option<NodeOutcome>, NodeError> {
        if cancel.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        let reject = |msg: &str| NodeError::NonRetryable(msg.into());
        let backend = PostgresAtomicDurableStore::new(
            self.queue.pool.clone(),
            DurableNamespace::new(
                &self.queue.app,
                &self.queue.runtime,
                &ctx.tenant_id,
                &ctx.run_id,
            ),
        );
        let cp = backend
            .load(&ctx.run_id)
            .await
            .map_err(|_| reject("cannot read worker checkpoint"))?
            .ok_or_else(|| reject("worker checkpoint required"))?;
        let active = cp
            .active_nodes
            .iter()
            .find(|a| a.context.step_id == ctx.step_id && a.node == *node)
            .ok_or_else(|| reject("missing active worker step"))?;
        // Runtime refreshes elapsed time even for a zero-cost reservation.
        let mut saved = active.context.clone();
        if saved.budget.consumed_wall_time_ms > ctx.budget.consumed_wall_time_ms {
            return Err(reject("worker budget regression"));
        }
        saved.budget.consumed_wall_time_ms = ctx.budget.consumed_wall_time_ms;
        if saved != ctx {
            return Err(reject("worker admission changed"));
        }
        let work_id = work_identity(&ctx).map_err(|_| reject("invalid worker identity"))?;
        let operation_id = executor.interrupted_operation_id(node, &ctx);
        let item = WorkItem {
            work_id: work_id.clone(),
            run_id: ctx.run_id.clone(),
            tenant_id: ctx.tenant_id.clone(),
            node: node.clone(),
            context: active.context.clone(),
            checkpoint_version: cp.checkpoint_version,
            fencing_token: 0,
            lease_expires_unix_ms: 0,
        };
        let route = WorkRouting {
            priority: self.priority,
            resource: self.resource.clone(),
            operation_id: operation_id.clone(),
        };
        let uncertain = || NodeOutcome::Unknown {
            operation_id: operation_id.clone().unwrap_or_else(|| work_id.clone()),
            reason: "worker completion requires reconciliation".into(),
        };
        if cancel.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        match self.queue.admit(&item, &route).await {
            Ok(true) => {}
            Ok(false) => return Ok(None),
            Err(WorkerError::OutcomeUnknown(_)) => return Ok(Some(uncertain())),
            Err(error) => return Err(NodeError::NonRetryable(error.to_string())),
        }
        loop {
            match self.queue.inspect(&ctx.tenant_id, &work_id).await {
                Ok(WorkDisposition::Finished { result, .. }) => return Ok(Some(result.outcome)),
                Ok(WorkDisposition::Running { .. } | WorkDisposition::Ready) => {}
                _ => return Ok(Some(uncertain())),
            }
            tokio::select! {
                _=cancel.cancelled()=>return Ok(Some(uncertain())),
                _=tokio::time::sleep(Duration::from_millis(10))=>{}
            }
        }
    }
}

fn work_identity(ctx: &NodeContext) -> serde_json::Result<String> {
    serde_json::to_string(&(&ctx.tenant_id, &ctx.run_id, &ctx.step_id, ctx.attempt))
}

type Tx<'a> = Transaction<'a, Postgres>;
type Result<T> = std::result::Result<T, WorkerError>;

fn store(e: impl std::fmt::Display) -> WorkerError {
    WorkerError::Store(e.to_string())
}
fn reject(s: &str) -> WorkerError {
    WorkerError::Rejected(s.to_owned())
}
fn integer(n: u64) -> Result<i64> {
    i64::try_from(n).map_err(|_| reject("integer out of range"))
}

async fn commit(tx: Tx<'_>, id: &str) -> Result<()> {
    tx.commit()
        .await
        .map_err(|_| WorkerError::OutcomeUnknown(id.into()))
}

async fn clock(tx: &mut Tx<'_>) -> Result<i64> {
    sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
        .fetch_one(&mut **tx)
        .await
        .map_err(store)
}

// Charge the full SQL round trip and commit delay against the database
// timestamp. The worker's wall clock need not agree with PostgreSQL.
fn confirmation_time(sampled: std::time::Instant, database_ms: u64) -> u64 {
    let elapsed = sampled.elapsed().as_nanos().div_ceil(1_000_000);
    database_ms.saturating_add(u64::try_from(elapsed).unwrap_or(u64::MAX))
}

impl PostgresWorkerQueue {
    /// Use after running the durable schema migration. Policy is pinned by
    /// the first opener and must agree on every dispatcher replica.
    pub async fn open(
        pool: PgPool,
        app: &str,
        runtime: &str,
        policy: DispatchPolicy,
    ) -> Result<Self> {
        Self::open_mode(pool, app, runtime, policy, false).await
    }

    /// Require a published policy even for previously unprovisioned tenants.
    pub async fn open_authorized(
        pool: PgPool,
        app: &str,
        runtime: &str,
        policy: DispatchPolicy,
    ) -> Result<Self> {
        Self::open_mode(pool, app, runtime, policy, true).await
    }

    async fn open_mode(
        pool: PgPool,
        app: &str,
        runtime: &str,
        policy: DispatchPolicy,
        require_policy: bool,
    ) -> Result<Self> {
        if app.trim().is_empty()
            || runtime.trim().is_empty()
            || policy.capacity == 0
            || policy.lease_ms == 0
            || policy
                .weights
                .iter()
                .any(|(t, w)| t.trim().is_empty() || *w == 0)
        {
            return Err(reject("invalid worker queue policy"));
        }
        let mut encoded = serde_json::to_value(&policy).map_err(store)?;
        if require_policy {
            encoded["require_policy"] = serde_json::Value::Bool(true);
        }
        sqlx::query("insert into orchestration_dispatch(application_id,runtime_id,policy) values($1,$2,$3) on conflict do nothing")
            .bind(app).bind(runtime).bind(&encoded).execute(&pool).await.map_err(store)?;
        let saved: serde_json::Value = sqlx::query_scalar(
            "select policy from orchestration_dispatch where application_id=$1 and runtime_id=$2",
        )
        .bind(app)
        .bind(runtime)
        .fetch_one(&pool)
        .await
        .map_err(store)?;
        if saved != encoded {
            return Err(reject("dispatch policy conflict"));
        }
        Ok(Self {
            shutdowns: Arc::default(),
            require_policy,
            pool,
            app: app.into(),
            runtime: runtime.into(),
            policy,
        })
    }

    /// The caller holds the work row lock. Never replace a dispatched
    /// effect with a definitive failure on lease expiry.
    async fn reject_unadmitted(
        &self,
        tx: &mut Tx<'_>,
        item: &WorkItem,
        started: bool,
    ) -> Result<()> {
        let fence: i64 = sqlx::query_scalar("select nextval('orchestration_work_fence')")
            .fetch_one(&mut **tx)
            .await
            .map_err(store)?;
        let outcome = if started {
            NodeOutcome::Unknown {
                operation_id: item.work_id.clone(),
                reason: "worker admission revoked after prior dispatch".into(),
            }
        } else {
            NodeOutcome::Failed(NodeFailure {
                code: "capability_denied".into(),
                message: "worker admission denied".into(),
                retryable: false,
            })
        };
        let result = WorkResult {
            work_id: item.work_id.clone(),
            run_id: item.run_id.clone(),
            expected_checkpoint_version: item.checkpoint_version,
            fencing_token: fence as u64,
            outcome,
            events: Vec::new(),
            usage: Default::default(),
        };
        let changes=sqlx::query("update orchestration_work set fence=$4,result=$5 where application_id=$1 and runtime_id=$2
            and work_id=$3 and result is null")
            .bind(&self.app).bind(&self.runtime).bind(&item.work_id).bind(fence).bind(serde_json::to_value(result).map_err(store)?)
            .execute(&mut **tx).await.map_err(store)?.rows_affected();
        if changes != 1 {
            return Err(WorkerError::StaleWorker);
        }
        Ok(())
    }

    async fn authorize(&self, tx: &mut Tx<'_>, item: &WorkItem) -> Result<i64> {
        let scope = parrot_orchestration_runtime::PolicyScope::new(
            &self.app,
            &self.runtime,
            &item.tenant_id,
        );
        let caps = &item.context.capabilities;
        match PostgresCapabilityAuthority::read_locked(tx, &scope, false)
            .await
            .map_err(store)?
        {
            Some(current) => current
                .check(&scope, caps)
                .map_err(|_| reject("worker policy changed or revoked"))?,
            None if self.require_policy || caps.policy.is_some() => {
                return Err(reject("worker policy missing"))
            }
            None => {}
        }
        let now = clock(tx).await?;
        if !Self::grants_valid(item, now as u64) {
            return Err(reject("worker capabilities changed or expired"));
        }
        Ok(now)
    }

    fn grants_valid(item: &WorkItem, now: u64) -> bool {
        let caps = &item.context.capabilities;
        caps.for_node(&item.node, &item.tenant_id, now)
            .as_ref()
            .ok()
            == Some(caps)
    }

    async fn lock(&self, tx: &mut Tx<'_>) -> Result<(String, i32)> {
        sqlx::query_as("select last_tenant,remaining from orchestration_dispatch where application_id=$1 and runtime_id=$2 for update")
            .bind(&self.app).bind(&self.runtime).fetch_one(&mut **tx).await.map_err(store)
    }

    // Called with a shared checkpoint lock or the exclusive run lock.
    async fn cancel_pending(&self, tx: &mut Tx<'_>, item: &WorkItem) -> Result<bool> {
        sqlx::query_scalar(
            "select exists(select 1 from orchestration_run_commands
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
              and signal='cancel' and receipt is null)",
        )
        .bind(&self.app)
        .bind(&self.runtime)
        .bind(&item.tenant_id)
        .bind(&item.run_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(store)
    }

    pub async fn enqueue(&self, item: &WorkItem, route: &WorkRouting) -> Result<()> {
        if self.admit(item, route).await? {
            Ok(())
        } else {
            Err(WorkerError::StaleWorker)
        }
    }

    // False means a committed cancel prevented this new dispatch. Preserve
    // exact enqueue replay even if a cancel arrived after the original insert.
    async fn admit(&self, item: &WorkItem, route: &WorkRouting) -> Result<bool> {
        if item.work_id.trim().is_empty()
            || item.tenant_id.trim().is_empty()
            || item.run_id.trim().is_empty()
            || item.context.step_id.trim().is_empty()
            || item.context.application_id != self.app
            || item.context.runtime_id != self.runtime
            || item.tenant_id != item.context.tenant_id
            || item.run_id != item.context.run_id
            || item.node.id != item.context.node_id
            || item.fencing_token != 0
            || item.lease_expires_unix_ms != 0
            || route.resource.trim().is_empty()
            || route
                .operation_id
                .as_ref()
                .is_some_and(|s| s.trim().is_empty())
        {
            return Err(reject("invalid worker admission"));
        }
        let mut tx = self.pool.begin().await.map_err(store)?;
        let backend = PostgresAtomicDurableStore::new(
            self.pool.clone(),
            DurableNamespace::new(&self.app, &self.runtime, &item.tenant_id, &item.run_id),
        );
        backend
            .lock_run(&mut tx, &item.run_id)
            .await
            .map_err(store)?;
        self.lock(&mut tx).await?;
        self.authorize(&mut tx, item).await?;
        let encoded = serde_json::to_value(item).map_err(store)?;
        if let Some(row)=sqlx::query("select item,resource,priority,operation_id from orchestration_work where application_id=$1 and runtime_id=$2 and work_id=$3")
            .bind(&self.app).bind(&self.runtime).bind(&item.work_id).fetch_optional(&mut *tx).await.map_err(store)?{
            if row.get::<serde_json::Value,_>("item")==encoded && row.get::<String,_>("resource")==route.resource &&
               row.get::<i32,_>("priority")==route.priority && row.get::<Option<String>,_>("operation_id")==route.operation_id {
                return Ok(true);
            }
            return Err(reject("conflicting work identity"));
        }
        if self.cancel_pending(&mut tx, item).await? {
            return Ok(false);
        }
        let cp:serde_json::Value=sqlx::query_scalar("select checkpoint from orchestration_runs where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and checkpoint_version=$5 for share")
            .bind(&self.app).bind(&self.runtime).bind(&item.tenant_id).bind(&item.run_id).bind(integer(item.checkpoint_version)?)
            .fetch_optional(&mut *tx).await.map_err(store)?.ok_or(WorkerError::StaleWorker)?;
        let (cp, _) = history::header(cp).map_err(store)?;
        if let Some(binding) = cp
            .admission
            .as_ref()
            .and_then(|a| a.operations.get(&item.context.step_id))
        {
            if binding.verify(&item.node, &item.context).is_err()
                || route.operation_id.as_ref() != Some(&binding.operation_id)
                || work_identity(&item.context).map_err(store)? != item.work_id
            {
                return Err(reject("worker operation differs from checkpoint"));
            }
        } else if matches!(
            item.node
                .retry_policy()
                .map_err(|_| reject("invalid retry policy"))?
                .effect,
            Some(
                parrot_orchestration_core::SideEffectClass::Idempotent
                    | parrot_orchestration_core::SideEffectClass::ExternalWrite
                    | parrot_orchestration_core::SideEffectClass::Unknown
            )
        ) {
            return Err(reject("worker operation binding missing"));
        }
        if cp.run_id != item.run_id
            || cp.flow_version != item.context.flow_version
            || cp.completed
            || !matches!(&cp.status,CheckpointStatus::InFlight{node_ids} if node_ids.contains(&item.node.id))
            || !cp.active_nodes.iter().any(|a| {
                a.node == item.node
                    && a.context == item.context
                    && matches!(a.outcome, ActiveNodeOutcome::InFlight)
            })
        {
            return Err(WorkerError::StaleWorker);
        }
        let now = clock(&mut tx).await?;
        let deadline = item
            .context
            .deadline_unix_ms
            .map(integer)
            .transpose()?
            .unwrap_or(i64::MAX);
        if deadline <= now {
            return Err(reject("deadline elapsed"));
        }
        let count:i64=sqlx::query_scalar("select count(*) from orchestration_work w join orchestration_runs r using(application_id,runtime_id,tenant_id,run_id)
            where w.application_id=$1 and w.runtime_id=$2 and w.result is null and r.checkpoint_version=w.revision and w.deadline>$3")
            .bind(&self.app).bind(&self.runtime).bind(now).fetch_one(&mut *tx).await.map_err(store)?;
        if count >= i64::from(self.policy.capacity) {
            return Err(reject("worker queue full"));
        }
        let rows=sqlx::query("insert into orchestration_work(application_id,runtime_id,work_id,tenant_id,run_id,revision,step_id,kind,resource,priority,deadline,operation_id,item)
            values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) on conflict do nothing")
            .bind(&self.app).bind(&self.runtime).bind(&item.work_id).bind(&item.tenant_id).bind(&item.run_id)
            .bind(integer(item.checkpoint_version)?).bind(&item.context.step_id).bind(&item.node.kind)
            .bind(&route.resource).bind(route.priority).bind(deadline).bind(&route.operation_id).bind(encoded)
            .execute(&mut *tx).await.map_err(store)?.rows_affected();
        if rows != 1 {
            return Err(reject("duplicate checkpoint step"));
        }
        // A new controller may already own the lease without advancing this checkpoint.
        backend
            .verify_run_lease(&mut tx, &item.run_id, Some(integer(cp.fencing_token)?))
            .await
            .map_err(|e| match e {
                DurableError::Fenced => WorkerError::StaleWorker,
                other => store(other),
            })?;
        commit(tx, &item.work_id).await?;
        Ok(true)
    }

    /// Drain is durable. A restarted worker must explicitly rejoin.
    pub async fn set_draining(&self, worker: &str, drain: bool) -> Result<()> {
        if worker.trim().is_empty() {
            return Err(reject("empty worker identity"));
        }
        let mut tx = self.pool.begin().await.map_err(store)?;
        self.lock(&mut tx).await?;
        let sql = if drain {
            "insert into orchestration_worker_drains values($1,$2,$3) on conflict do nothing"
        } else {
            "delete from orchestration_worker_drains where application_id=$1 and runtime_id=$2 and worker_id=$3"
        };
        sqlx::query(sql)
            .bind(&self.app)
            .bind(&self.runtime)
            .bind(worker)
            .execute(&mut *tx)
            .await
            .map_err(store)?;
        commit(tx, worker).await
    }

    // The dispatch row is always locked before checking this marker. The
    // separate statement sees a drain committed while waiting for the lock.
    async fn draining(&self, tx: &mut Tx<'_>, worker: &str) -> Result<bool> {
        sqlx::query_scalar("select exists(select 1 from orchestration_worker_drains where application_id=$1 and runtime_id=$2 and worker_id=$3)")
            .bind(&self.app).bind(&self.runtime).bind(worker).fetch_one(&mut **tx).await.map_err(store)
    }

    /// Lock the work row and its live checkpoint before testing the clock.
    async fn active(&self, tx: &mut Tx<'_>, id: &str, token: u64) -> Result<(PgRow, i64)> {
        let row=sqlx::query("select w.*,r.fencing_token as run_fence from orchestration_work w join orchestration_runs r using(application_id,runtime_id,tenant_id,run_id)
             where w.application_id=$1 and w.runtime_id=$2 and work_id=$3 and fence=$4 and owner is not null and w.revision=r.checkpoint_version
             for update of w for share of r")
            .bind(&self.app).bind(&self.runtime).bind(id).bind(integer(token)?)
            .fetch_optional(&mut **tx).await.map_err(store)?.ok_or(WorkerError::StaleWorker)?;
        let now = clock(tx).await?;
        if row.get::<Option<serde_json::Value>, _>("result").is_none()
            && row.get::<i64, _>("expires") <= now
        {
            return Err(WorkerError::StaleWorker);
        }
        Ok((row, now))
    }

    /// Stage the result once. Only the scheduler may reduce it into a run.
    pub async fn finish(&self, worker: &str, result: &WorkResult) -> Result<()> {
        self.commit_result(worker, result, false).await
    }

    async fn commit_result(
        &self,
        worker: &str,
        result: &WorkResult,
        acknowledge: bool,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(store)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(store)?;
        let (row, _) = self
            .active(&mut tx, &result.work_id, result.fencing_token)
            .await?;
        if row.get::<String, _>("owner") != worker
            || row.get::<String, _>("run_id") != result.run_id
            || row.get::<i64, _>("revision") != integer(result.expected_checkpoint_version)?
        {
            return Err(WorkerError::StaleWorker);
        }
        let item: WorkItem = serde_json::from_value(row.get("item")).map_err(store)?;
        if let NodeOutcome::Unknown { operation_id, .. } = &result.outcome {
            if row
                .get::<Option<String>, _>("operation_id")
                .is_some_and(|expected| expected != *operation_id)
            {
                return Err(reject("mismatched operation identity"));
            }
        }
        if result.events.iter().any(|e| {
            e.run_id != result.run_id
                || e.step_id.as_ref() != Some(&item.context.step_id)
                || e.node_id.as_ref() != Some(&item.node.id)
        }) || result.usage.steps > item.context.budget.steps_remaining()
            || result.usage.wall_time_ms
                > item
                    .context
                    .budget
                    .max_wall_time_ms
                    .saturating_sub(item.context.budget.consumed_wall_time_ms)
        {
            return Err(reject("work result scope or budget mismatch"));
        }
        let encoded = serde_json::to_value(result).map_err(store)?;
        if let Some(previous) = row.get::<Option<serde_json::Value>, _>("result") {
            return if previous == encoded {
                Ok(())
            } else {
                Err(reject("conflicting work result"))
            };
        }
        self.authorize(&mut tx, &item).await?;
        let rows=sqlx::query("update orchestration_work set result=$4, acknowledged=$5,
            expires=case when $5 then 0 else expires end where application_id=$1 and runtime_id=$2 and work_id=$3
            and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .bind(&self.app).bind(&self.runtime).bind(&result.work_id).bind(encoded).bind(acknowledge)
            .execute(&mut *tx).await.map_err(store)?.rows_affected();
        if rows == 0 {
            return Err(WorkerError::StaleWorker);
        }
        commit(tx, &result.work_id).await
    }

    /// Execute with a trusted local executor. Never trust context or grants
    /// returned by a worker client. Do not hold a database lock across user code.
    pub async fn execute_claim(
        &self,
        worker: &str,
        item: &WorkItem,
        executor: Arc<dyn NodeExecutor>,
        dispatcher: &dyn ExecutionDispatcher,
        shutdown: &CancellationHandle,
    ) -> Result<WorkResult> {
        self.execute_controlled(worker, item, executor, dispatcher, shutdown, None)
            .await?
            .ok_or_else(|| reject("worker stopped before execution"))
    }

    async fn execute_controlled(
        &self,
        worker: &str,
        item: &WorkItem,
        executor: Arc<dyn NodeExecutor>,
        dispatcher: &dyn ExecutionDispatcher,
        shutdown: &CancellationHandle,
        managed: Option<(&CancellationHandle, Duration)>,
    ) -> Result<Option<WorkResult>> {
        let mut tx = self.pool.begin().await.map_err(store)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(store)?;
        sqlx::query("select 1 from orchestration_dispatch where application_id=$1 and runtime_id=$2 for share")
            .bind(&self.app).bind(&self.runtime).fetch_one(&mut *tx).await.map_err(store)?;
        let draining = self.draining(&mut tx, worker).await?;
        let (row, _) = self
            .active(&mut tx, &item.work_id, item.fencing_token)
            .await?;
        if row.get::<String, _>("owner") != worker
            || row.get::<Option<serde_json::Value>, _>("result").is_some()
        {
            return Err(WorkerError::StaleWorker);
        }
        let mut saved: WorkItem = serde_json::from_value(row.get("item")).map_err(store)?;
        saved.fencing_token = item.fencing_token;
        saved.lease_expires_unix_ms = row.get::<i64, _>("expires") as u64;
        let op: Option<String> = row.get("operation_id");
        if saved != *item
            || item.node.kind.is_empty()
            || op != executor.interrupted_operation_id(&item.node, &item.context)
        {
            return Err(reject("executor or context does not match claim"));
        }
        let stopping = || {
            shutdown.is_cancelled()
                || managed.is_some_and(|(requested, _)| requested.is_cancelled())
        };
        if draining || stopping() {
            if managed.is_some() {
                self.return_unstarted(&mut tx, worker, item).await?;
                commit(tx, &item.work_id).await?;
                return Ok(None);
            }
            return Err(reject("worker stopped before execution"));
        }
        match self.authorize(&mut tx, item).await {
            Err(e @ WorkerError::Rejected(_)) if !row.get::<bool, _>("started") => {
                self.reject_unadmitted(&mut tx, item, false).await?;
                commit(tx, &item.work_id).await?;
                return Err(e);
            }
            other => other?,
        };
        if self.cancel_pending(&mut tx, item).await? {
            return Err(WorkerError::StaleWorker);
        }
        // Authority checks can wait on a different transaction. A local
        // request can precede the durable marker while we hold the share lock.
        if managed.is_some() && stopping() {
            self.return_unstarted(&mut tx, worker, item).await?;
            commit(tx, &item.work_id).await?;
            return Ok(None);
        }
        let sampled = std::time::Instant::now();
        let stamp: i64 = sqlx::query_scalar("update orchestration_work set started=true where application_id=$1 and runtime_id=$2
            and work_id=$3 and not started and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint
            returning floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .bind(&self.app).bind(&self.runtime).bind(&item.work_id)
            .fetch_optional(&mut *tx).await.map_err(store)?.ok_or(WorkerError::StaleWorker)?;
        commit(tx, &item.work_id).await?;
        let now = confirmation_time(sampled, stamp as u64);
        if item.lease_expires_unix_ms <= now || !Self::grants_valid(item, now) {
            return Err(WorkerError::StaleWorker);
        }
        let started = tokio::time::Instant::now();
        let ttl = u64::from(self.policy.lease_ms);
        let tick = Duration::from_millis((ttl / 3).max(1));
        let remaining = item
            .context
            .budget
            .max_wall_time_ms
            .saturating_sub(item.context.budget.consumed_wall_time_ms);
        let duration = item
            .context
            .deadline_unix_ms
            .map(|d| d.saturating_sub(now))
            .unwrap_or(remaining)
            .min(remaining)
            .min(item.node.timeout_ms.unwrap_or(u64::MAX));
        let cancel = CancellationHandle::new();
        let interrupted = || match &op {
            Some(id) => NodeOutcome::Unknown {
                operation_id: id.clone(),
                reason: "worker interrupted".into(),
            },
            None => NodeOutcome::Cancelled,
        };
        let outcome = if stopping() || duration == 0 {
            interrupted()
        } else {
            use futures::FutureExt;
            let execution = dispatcher.dispatch(
                &item.node.execution,
                executor,
                &item.node,
                item.context.clone(),
                &cancel,
            );
            let execution = std::panic::AssertUnwindSafe(execution).catch_unwind();
            tokio::pin!(execution);
            let mut guard = CancelOnDrop(Some(&cancel));
            let limit = Duration::from_millis(duration);
            let timeout = tokio::time::sleep(limit.saturating_sub(started.elapsed()));
            tokio::pin!(timeout);
            let drain = async {
                shutdown.cancelled().await;
                cancel.cancel();
                if let Some((_, grace)) = managed {
                    tokio::time::sleep(grace).await;
                }
            };
            // Keep renewal in the same select. Awaiting SQL inside a selected
            // branch would stop polling the deadline, drain and executor.
            let heartbeat = async {
                let initial_window = item.lease_expires_unix_ms - now;
                let mut delay = tick.min(Duration::from_millis((initial_window / 3).max(1)));
                loop {
                    tokio::time::sleep(delay).await;
                    match tokio::time::timeout(
                        delay,
                        self.renew(&item.work_id, item.fencing_token, ttl),
                    )
                    .await
                    {
                        Ok(Ok(_)) => delay = tick,
                        Ok(Err(error)) => return error,
                        Err(_) => return WorkerError::OutcomeUnknown(item.work_id.clone()),
                    }
                }
            };
            tokio::select! {
                biased;
                _=&mut timeout=>interrupted(),
                error=heartbeat=>return Err(error),
                // An inline executor can cross the deadline in a single poll.
                // Keep the guard armed when discarding a late response.
                response=&mut execution=>match response {
                    _ if started.elapsed() >= limit => interrupted(),
                    Ok(result) => {
                        guard.0 = None;
                        match result {
                            Ok(NodeOutcome::Cancelled) if op.is_some() && cancel.is_cancelled()=>interrupted(),
                            Ok(value)=>value,
                            Err(NodeError::Cancelled)=>interrupted(),
                            Err(_) if op.is_some() && cancel.is_cancelled()=>interrupted(),
                            Err(e)=>NodeOutcome::Failed(NodeFailure{code:"worker".into(),message:e.to_string(),retryable:matches!(e,NodeError::Failed(_))}),
                        }
                    },
                    Err(_) if op.is_some()=>interrupted(),
                    Err(_)=>NodeOutcome::Failed(NodeFailure{code:"worker".into(),message:"executor panicked".into(),retryable:false}),
                },
                _=drain=>interrupted(),
            }
        };
        let result = WorkResult {
            work_id: item.work_id.clone(),
            run_id: item.run_id.clone(),
            expected_checkpoint_version: item.checkpoint_version,
            fencing_token: item.fencing_token,
            outcome,
            events: vec![],
            usage: BudgetDelta {
                steps: 1,
                // A late wakeup can spend the whole allocation, never more.
                // The receipt must still commit when the budget is exhausted.
                wall_time_ms: started.elapsed().as_millis().min(u128::from(remaining)) as u64,
            },
        };
        self.commit_result(worker, &result, true).await?;
        Ok(Some(result))
    }

    pub async fn inspect(&self, tenant: &str, id: &str) -> Result<WorkDisposition> {
        let row=sqlx::query("select w.*,r.checkpoint_version=w.revision as current_revision, floor(extract(epoch from clock_timestamp())*1000)::bigint as clock
            from orchestration_work w left join orchestration_runs r using(application_id,runtime_id,tenant_id,run_id)
            where w.application_id=$1 and w.runtime_id=$2 and w.tenant_id=$3 and w.work_id=$4")
            .bind(&self.app).bind(&self.runtime).bind(tenant).bind(id).fetch_optional(&self.pool).await.map_err(store)?.ok_or(WorkerError::StaleWorker)?;
        if let Some(value) = row.get::<Option<serde_json::Value>, _>("result") {
            return Ok(WorkDisposition::Finished {
                result: Box::new(serde_json::from_value(value).map_err(store)?),
                acknowledged: row.get("acknowledged"),
            });
        }
        let now: i64 = row.get("clock");
        let current = row.get::<Option<bool>, _>("current_revision") == Some(true);
        if let Some(worker_id) = row.get::<Option<String>, _>("owner") {
            let expires: i64 = row.get("expires");
            if expires > now && current {
                return Ok(WorkDisposition::Running {
                    worker_id,
                    fencing_token: row.get::<i64, _>("fence") as u64,
                    expires: expires as u64,
                });
            }
            if let Some(operation_id) = row.get("operation_id") {
                return Ok(WorkDisposition::Unknown { operation_id });
            }
        }
        Ok(if !current {
            WorkDisposition::Superseded
        } else if row.get::<i64, _>("deadline") <= now {
            WorkDisposition::Expired
        } else {
            WorkDisposition::Ready
        })
    }
}
