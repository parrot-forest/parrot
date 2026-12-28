//! Lease-bound run startup and recovery for one deployed flow and tenant.
use super::*;
use parrot_orchestration_core::{BudgetSnapshot, OrchestrationValue};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, InlineRuntime, RunContextOverrides, RuntimeError,
};
use std::{sync::Arc, time::Duration};
mod maintenance;
mod queued;
pub use maintenance::RetentionChange;

#[derive(Clone, Debug)]
pub struct SupervisorPolicy {
    pub owner: String,
    pub lease_ms: u32,
    pub poll_ms: u32,
    pub page_size: u16,
    pub parallel: bool,
}

#[derive(Debug)]
pub struct RecoveryReport {
    pub run_id: String,
    pub status: RecoveryStatus,
}

enum Action {
    Recover,
    Resume,
    Resolve(String, OrchestrationValue),
}

#[derive(Debug)]
pub enum RecoveryStatus {
    Completed(Box<RunResult>),
    /// Another controller won admission or already advanced the checkpoint.
    Superseded,
    /// The caller stopped this controller. The run remains recoverable.
    Stopped,
    Runtime(RuntimeError),
    Storage(DurableError),
}

/// Only runs enrolled in database fencing participate. A plain checkpoint
/// with no lease row is never taken away from an embedded runtime.
#[derive(Clone)]
pub struct PostgresRunSupervisor {
    production: Option<ProductionConfig>,
    pool: PgPool,
    tenant: String,
    runtime: InlineRuntime,
    policy: SupervisorPolicy,
    after: String,
    archive_after: String,
    payload_after: Option<String>,
    feed_after: Option<String>,
    retention: Option<retention::Binding>,
    recovery_page_size: Option<usize>,
    after_child: (String, String),
    receipt_lookup: Option<(Arc<dyn ExternalReceiptLookup>, Duration)>,
    operation_routes: Vec<operation_receipts::Route>,
    bound_run: Option<String>,
}

impl PostgresRunSupervisor {
    /// Pins the production configuration across all owners and tenants in
    /// this application/runtime namespace. Requires an already migrated pool.
    pub async fn production(
        pool: PgPool,
        tenant: &str,
        runtime: InlineRuntime,
        owner: impl Into<String>,
        config: ProductionConfig,
    ) -> Result<Self, DurableError> {
        config.validate()?;
        let runtime = runtime
            .with_capability_authority(Arc::new(PostgresCapabilityAuthority::new(pool.clone())));
        let policy = SupervisorPolicy {
            owner: owner.into(),
            lease_ms: config.lease_ttl_ms,
            poll_ms: config.lease_renew_interval_ms.min(250),
            page_size: 64,
            parallel: true,
        };
        let mut supervisor = Self::new(pool, tenant, runtime, policy)?;
        config
            .activate(&supervisor.pool, &supervisor.runtime, tenant)
            .await?;
        supervisor.production = Some(config);
        Ok(supervisor)
    }

    pub fn new(
        pool: PgPool,
        tenant: &str,
        runtime: InlineRuntime,
        policy: SupervisorPolicy,
    ) -> Result<Self, DurableError> {
        if tenant.trim().is_empty()
            || policy.owner.trim().is_empty()
            || policy.lease_ms < 3
            || policy.poll_ms == 0
            || !(1..=1024).contains(&policy.page_size)
            || runtime.application_id().trim().is_empty()
            || runtime.runtime_id().trim().is_empty()
        {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            production: None,
            pool,
            tenant: tenant.into(),
            runtime,
            policy,
            after: String::new(),
            archive_after: String::new(),
            payload_after: None,
            feed_after: None,
            retention: None,
            recovery_page_size: None,
            after_child: Default::default(),
            receipt_lookup: None,
            operation_routes: Vec::new(),
            bound_run: None,
        })
    }

    /// Verify production history in pages of 1..=128 events when recovering,
    /// resuming or resolving a run. Completed results then contain only events
    /// from this invocation. Use EventStore::read_from for the full history.
    pub fn with_recovery_window(mut self, page_size: usize) -> Result<Self, DurableError> {
        if self.production.is_none() || !(1..=128).contains(&page_size) {
            return Err(DurableError::Conflict);
        }
        self.recovery_page_size = Some(page_size);
        Ok(self)
    }

    /// Opt this production tenant into external retention of completed event histories.
    /// All readers must have the same archive configured before enabling this.
    /// Checkpoints and outbox payloads remain online.
    pub async fn with_event_retention(
        mut self,
        policy: parrot_orchestration_runtime::RetentionPolicy,
        archive: Arc<dyn EventArchive>,
    ) -> Result<Self, DurableError> {
        self.production.as_ref().ok_or(DurableError::Conflict)?;
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let mut binding = retention::Binding::new(policy, archive)?;
        binding
            .pin(
                &self.pool,
                self.runtime.application_id(),
                self.runtime.runtime_id(),
                &self.tenant,
            )
            .await?;
        self.retention = Some(binding);
        self.payload_after = None;
        self.feed_after = None;
        self.archive_after.clear();
        Ok(self)
    }

    /// Enable cold checkpoints and acknowledged transactional outbox payloads.
    /// Configure the archive on every reader and replay client before enabling.
    pub fn with_payload_retention(mut self) -> Result<Self, DurableError> {
        self.retention.as_ref().ok_or(DurableError::Conflict)?;
        self.payload_after = Some(String::new());
        Ok(self)
    }

    /// Enable lifecycle feed retention after binding the external archive.
    pub fn with_feed_retention(mut self) -> Result<Self, DurableError> {
        self.retention.as_ref().ok_or(DurableError::Conflict)?;
        self.feed_after = Some(String::new());
        Ok(self)
    }

    /// Restrict scans and direct commands when a node owns a run-scoped store.
    pub fn for_run(mut self, run_id: &str) -> Result<Self, DurableError> {
        if run_id.trim().is_empty() || !self.accepts(run_id) {
            return Err(DurableError::Conflict);
        }
        self.bound_run = Some(run_id.to_owned());
        Ok(self)
    }

    fn accepts(&self, id: &str) -> bool {
        self.bound_run.as_deref().is_none_or(|bound| bound == id)
    }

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

    /// Poll signed business and billing facts for this exact executor contract.
    /// Requires managed authorities and a NodeExecutor that reads their proof.
    pub fn with_operation_receipt_lookup(
        mut self,
        kind: &str,
        version: &str,
        source: Arc<dyn OperationReceiptLookup>,
        timeout: Duration,
    ) -> Result<Self, DurableError> {
        if self.production.is_none()
            || timeout.is_zero()
            || kind.trim().is_empty()
            || version.trim().is_empty()
            || self
                .operation_routes
                .iter()
                .any(|r| r.kind == kind && r.version == version)
        {
            return Err(DurableError::Conflict);
        }
        self.operation_routes.push(operation_receipts::Route {
            kind: kind.into(),
            version: version.into(),
            source,
            timeout,
        });
        Ok(self)
    }

    fn backend(&self, id: &str, signal: &CancellationHandle) -> Arc<PostgresAtomicDurableStore> {
        let mut backend = PostgresAtomicDurableStore::new(
            self.pool.clone(),
            DurableNamespace::new(
                self.runtime.application_id(),
                self.runtime.runtime_id(),
                &self.tenant,
                id,
            ),
        );
        backend.control = Some(signal.clone());
        backend.archive = self.retention.clone();
        backend.local_dispatch = self.production.is_some()
            && self.runtime.concurrency_policy().is_some()
            && self.runtime.uses_local_receipts();
        Arc::new(backend)
    }

    /// Begin a new run under mandatory fencing. Provide a separate cancellation
    /// handle for business cancellation and controller shutdown.
    pub async fn start(
        &self,
        id: &str,
        input: OrchestrationValue,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
        cancel: &CancellationHandle,
        stop: &CancellationHandle,
    ) -> RecoveryStatus {
        self.start_inner(id, input, budget, context, cancel, stop, None)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_inner(
        &self,
        id: &str,
        input: OrchestrationValue,
        budget: BudgetSnapshot,
        mut context: RunContextOverrides,
        cancel: &CancellationHandle,
        stop: &CancellationHandle,
        queued: Option<&start_queue::Claim>,
    ) -> RecoveryStatus {
        if !self.accepts(id)
            || id.trim().is_empty()
            || context.tenant_id != self.tenant
            || context.fencing_token != 0
        {
            return RecoveryStatus::Storage(DurableError::Conflict);
        }
        if stop.is_cancelled() {
            return RecoveryStatus::Stopped;
        }
        let signal = CancellationHandle::new();
        let mut db = self.backend(id, &signal);
        Arc::make_mut(&mut db).start_claim = queued.cloned();
        let lease = match self.acquire(&db, id, 0, Some(&budget), queued).await {
            Ok(v) => v,
            Err(e) => return e,
        };
        context.fencing_token = lease.fencing_token;
        let work = async {
            match db.load(id).await {
                Ok(None) => {}
                Ok(Some(_)) => return RecoveryStatus::Superseded,
                Err(e) => return RecoveryStatus::Storage(e),
            }
            outcome(
                self.runtime
                    .run_with_cancel_and_budget_context_and_checkpoint(
                        id,
                        input,
                        &signal,
                        self.policy.parallel,
                        budget,
                        context,
                        db.clone(),
                    )
                    .await,
            )
        };
        self.hold(&db, lease, stop, cancel, Box::pin(work)).await
    }

    async fn acquire(
        &self,
        db: &PostgresAtomicDurableStore,
        id: &str,
        expected: i64,
        budget: Option<&BudgetSnapshot>,
        queued: Option<&start_queue::Claim>,
    ) -> Result<Lease, RecoveryStatus> {
        if self.production.is_some() {
            self.runtime
                .validate_production(&self.tenant)
                .await
                .map_err(RecoveryStatus::Runtime)?;
        }
        db.acquire_guarded(
            format!("{RUN_LEASE_PREFIX}{id}"),
            self.policy.owner.clone(),
            Some(expected),
            u64::from(self.policy.lease_ms),
            self.production
                .as_ref()
                .map(|config| production::Admission {
                    queued,
                    config,
                    runtime: &self.runtime,
                    budget,
                    parallel: self.policy.parallel,
                }),
        )
        .await
        .map_err(|e| {
            if matches!(e, DurableError::Conflict) {
                RecoveryStatus::Superseded
            } else {
                RecoveryStatus::Storage(e)
            }
        })?
        .ok_or_else(|| {
            RecoveryStatus::Runtime(RuntimeError::ResourceExhausted {
                node: id.into(),
                resource: "production concurrency",
            })
        })
    }

    /// One page, in byte order, continuing after the last examined run. Only
    /// identifiers and versions are scanned. No payload is used before leasing.
    pub async fn recover_page(
        &mut self,
        stop: &CancellationHandle,
    ) -> Result<Vec<RecoveryReport>, DurableError> {
        if stop.is_cancelled() {
            return Ok(Vec::new());
        }
        let candidates=sqlx::query_as::<_,(String,i64)>(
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
            .fetch_all(&self.pool).await.map_err(sql_error)?;
        let last_page = candidates.len() < self.policy.page_size as usize;
        let mut reports = Vec::with_capacity(candidates.len());
        for (id, version) in candidates {
            if stop.is_cancelled() {
                break;
            }
            let status = self.advance(&id, version, Action::Recover, stop).await;
            self.after.clone_from(&id);
            reports.push(RecoveryReport { run_id: id, status });
        }
        if last_page {
            self.after.clear();
        }
        Ok(reports)
    }

    /// Archive one page of expired production runs, one transaction per run.
    pub async fn archive_completed_page(&mut self) -> Result<ArchiveReport, DurableError> {
        let config = self.production.as_ref().ok_or(DurableError::Conflict)?;
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let flow = self.runtime.flow();
        let ids=sqlx::query_scalar::<_,String>(
            "select run_id from orchestration_runs r where application_id=$1 and runtime_id=$2 and tenant_id=$3
            and run_id collate \"C\">$4 and ($5::text is null or run_id=$5)
            and checkpoint->>'flow_id'=$6 and checkpoint->>'flow_version'=$7
            and checkpoint @> '{\"completed\":true,\"status\":\"Completed\"}'
            and checkpoint->'active_nodes'='[]'::jsonb and checkpoint->'events' ? 'cursor_v1'
            and extract(epoch from clock_timestamp()-updated_at)>=($8::bigint*86400)
            and (not exists(select from orchestration_events e where e.application_id=$1 and e.runtime_id=$2
                and e.tenant_id=$3 and e.run_id=r.run_id and e.sequence=0 and e.event ? 'segment_v1')
                or ($10 and exists(select from orchestration_event_segments s where s.application_id=$1
                    and s.runtime_id=$2 and s.tenant_id=$3 and s.run_id=r.run_id and octet_length(s.body)>0)))
            order by run_id collate \"C\" limit $9")
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(&self.archive_after).bind(self.bound_run.as_deref()).bind(&flow.id).bind(flow.version.to_string())
            .bind(i64::from(config.event_cursor_retention_days)).bind(i64::from(self.policy.page_size))
            .bind(self.retention.is_some())
            .fetch_all(&self.pool).await.map_err(sql_error)?;
        let last = ids.len() < self.policy.page_size as usize;
        let mut total = ArchiveReport::default();
        for id in ids {
            self.archive_after.clone_from(&id);
            let db = self.backend(&id, &CancellationHandle::new());
            let part = db.archive_run(config, &self.runtime).await?;
            total.runs += part.runs;
            total.events += part.events;
            total.segments += part.segments;
        }
        if last {
            self.archive_after.clear();
        }
        Ok(total)
    }

    /// Rehydrate a completed run atomically before removing an archive binding.
    /// Stop automatic archiving first. Immutable external copies are retained.
    pub async fn restore_archived_run(&self, id: &str) -> Result<ArchiveReport, DurableError> {
        if !self.accepts(id) || self.retention.is_none() {
            return Err(DurableError::Conflict);
        }
        let config = self.production.as_ref().ok_or(DurableError::Conflict)?;
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        self.backend(id, &CancellationHandle::new())
            .restore_bodies(config, &self.runtime)
            .await
    }

    /// Migrate one page of completed runs after their entire event log has
    /// been exported. Each run uses a transaction and up to 128 outbox bodies.
    pub async fn archive_payloads_page(&mut self) -> Result<PayloadArchiveReport, DurableError> {
        let config = self.production.as_ref().ok_or(DurableError::Conflict)?;
        let after = self.payload_after.as_ref().ok_or(DurableError::Conflict)?;
        let policy = &self
            .retention
            .as_ref()
            .ok_or(DurableError::Conflict)?
            .policy;
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let flow = self.runtime.flow();
        let ids=sqlx::query_scalar::<_,String>(
            r#"select run_id from orchestration_runs r where application_id=$1 and runtime_id=$2 and tenant_id=$3
            and run_id collate "C">$4 and ($5::text is null or run_id=$5)
            and checkpoint->>'flow_id'=$6 and checkpoint->>'flow_version'=$7
            and checkpoint @> '{"completed":true,"status":"Completed"}'
            and extract(epoch from clock_timestamp()-updated_at)>=($8::bigint*86400)
            and exists(select from orchestration_event_segments s where s.application_id=$1 and s.runtime_id=$2
                and s.tenant_id=$3 and s.run_id=r.run_id and s.start_sequence=0 and octet_length(s.body)=0)
            order by run_id collate "C" limit $9"#)
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(after).bind(self.bound_run.as_deref()).bind(&flow.id).bind(flow.version.to_string())
            .bind(i64::from(policy.event_days)).bind(i64::from(self.policy.page_size))
            .fetch_all(&self.pool).await.map_err(sql_error)?;
        let last = ids.len() < self.policy.page_size as usize;
        let mut total = PayloadArchiveReport::default();
        for id in ids {
            self.payload_after = Some(id.clone());
            let part = self
                .backend(&id, &CancellationHandle::new())
                .archive_payloads(config, &self.runtime)
                .await?;
            total.checkpoints += part.checkpoints;
            total.effects += part.effects;
        }
        if last {
            self.payload_after = Some(String::new());
        }
        Ok(total)
    }

    /// Export at most one continuous feed segment per run on this page.
    pub async fn archive_feed_page(&mut self) -> Result<ArchiveReport, DurableError> {
        let config = self.production.as_ref().ok_or(DurableError::Conflict)?;
        let after = self.feed_after.as_ref().ok_or(DurableError::Conflict)?;
        let policy = &self
            .retention
            .as_ref()
            .ok_or(DurableError::Conflict)?
            .policy;
        self.runtime
            .validate_production(&self.tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let flow = self.runtime.flow();
        let ids=sqlx::query_scalar::<_,String>(
            r#"select run_id from orchestration_runs r where application_id=$1 and runtime_id=$2 and tenant_id=$3
            and run_id collate "C">$4 and ($5::text is null or run_id=$5)
            and checkpoint->>'flow_id'=$6 and checkpoint->>'flow_version'=$7
            and (checkpoint ? 'checkpoint_v1' or checkpoint @> '{"completed":true,"status":"Completed"}')
            and extract(epoch from clock_timestamp()-updated_at)>=($8::bigint*86400)
            and exists(select from orchestration_event_segments s where s.application_id=$1 and s.runtime_id=$2
                and s.tenant_id=$3 and s.run_id=r.run_id and s.start_sequence=0)
            and exists(select from orchestration_feed f where f.application_id=$1 and f.runtime_id=$2
                and f.tenant_id=$3 and f.run_id=r.run_id)
            order by run_id collate "C" limit $9"#)
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(after).bind(self.bound_run.as_deref()).bind(&flow.id).bind(flow.version.to_string())
            .bind(i64::from(policy.event_days.max(config.event_cursor_retention_days))).bind(i64::from(self.policy.page_size))
            .fetch_all(&self.pool).await.map_err(sql_error)?;
        let last = ids.len() < self.policy.page_size as usize;
        let mut total = ArchiveReport::default();
        for id in ids {
            self.feed_after = Some(id.clone());
            let events = self
                .backend(&id, &CancellationHandle::new())
                .archive_feed(config, &self.runtime)
                .await?;
            if events > 0 {
                total.runs += 1;
                total.segments += 1;
                total.events += events;
            }
        }
        if last {
            self.feed_after = Some(String::new());
        }
        Ok(total)
    }

    /// Backpressure from the report consumer delays the next scan. No lease
    /// is held while a report waits for channel capacity.
    pub async fn serve(
        &mut self,
        stop: &CancellationHandle,
        reports: tokio::sync::mpsc::Sender<RecoveryReport>,
    ) -> Result<(), DurableError> {
        if stop.is_cancelled() || reports.is_closed() {
            return Ok(());
        }
        let local = CancellationHandle::new();
        let services = self.serve_until_stopped(&local, reports.clone());
        tokio::pin!(services);
        tokio::select! {
            biased;
            _ = stop.cancelled() => {},
            _ = reports.closed() => {},
            result = &mut services => return result,
        }
        // Dropping a page or queued start here would bypass release_fenced.
        local.cancel();
        services.await
    }

    async fn serve_until_stopped(
        &mut self,
        stop: &CancellationHandle,
        reports: tokio::sync::mpsc::Sender<RecoveryReport>,
    ) -> Result<(), DurableError> {
        if self.production.is_none() {
            return self.serve_recovery(stop, reports).await;
        }
        let mut archive = self.clone();
        let errors = reports.clone();
        let queue = self.clone();
        let starts = reports.clone();
        let recover = async {
            let result = self.serve_recovery(stop, reports).await;
            stop.cancel();
            result
        };
        let start = async move {
            while !stop.is_cancelled() {
                let report = match queue.dispatch_queued_start(stop).await {
                    Ok(value) => value,
                    Err(error) => Some(RecoveryReport {
                        run_id: queue.bound_run.clone().unwrap_or_default(),
                        status: RecoveryStatus::Storage(error),
                    }),
                };
                let delay = report
                    .as_ref()
                    .is_none_or(|r| !matches!(r.status, RecoveryStatus::Completed(_)));
                if let Some(report) = report {
                    tokio::select! {
                        _=stop.cancelled()=>return,
                        result=starts.send(report)=>if result.is_err(){return},
                    }
                }
                if delay {
                    tokio::select! {
                        _=stop.cancelled()=>return,
                        _=tokio::time::sleep(Duration::from_millis(queue.policy.poll_ms.into()))=>{}
                    }
                }
            }
        };
        let maintenance = async move {
            loop {
                if let Err(e) = archive.archive_completed_page().await {
                    let report = RecoveryReport {
                        run_id: archive.archive_after.clone(),
                        status: RecoveryStatus::Storage(e),
                    };
                    if errors.send(report).await.is_err() {
                        return;
                    }
                }
                if archive.payload_after.is_some() {
                    if let Err(e) = archive.archive_payloads_page().await {
                        let report = RecoveryReport {
                            run_id: archive.payload_after.clone().unwrap_or_default(),
                            status: RecoveryStatus::Storage(e),
                        };
                        if errors.send(report).await.is_err() {
                            return;
                        }
                    }
                }
                if archive.feed_after.is_some() {
                    if let Err(e) = archive.archive_feed_page().await {
                        let report = RecoveryReport {
                            run_id: archive.feed_after.clone().unwrap_or_default(),
                            status: RecoveryStatus::Storage(e),
                        };
                        if errors.send(report).await.is_err() {
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        };
        // Maintenance holds no run lease. Only it may be dropped on shutdown.
        let (result, (), ()) = tokio::join!(recover, start, async {
            tokio::select! { _=stop.cancelled()=>{}, _=maintenance=>{} }
        });
        result
    }

    async fn serve_recovery(
        &mut self,
        stop: &CancellationHandle,
        reports: tokio::sync::mpsc::Sender<RecoveryReport>,
    ) -> Result<(), DurableError> {
        loop {
            if stop.is_cancelled() || reports.is_closed() {
                return Ok(());
            }
            let page = self.recover_page(stop).await?;
            for report in page {
                tokio::select! {
                    _=stop.cancelled()=>return Ok(()),
                    result=reports.send(report)=>if result.is_err(){return Ok(())},
                }
            }
            tokio::select! {
                _=stop.cancelled()=>return Ok(()),
                _=reports.closed()=>return Ok(()),
                _=tokio::time::sleep(Duration::from_millis(self.policy.poll_ms.into()))=>{}
            }
        }
    }

    /// Resume an explicitly paused, enrolled run at the supplied revision.
    pub async fn resume_paused(
        &self,
        id: &str,
        version: u64,
        stop: &CancellationHandle,
    ) -> RecoveryStatus {
        self.advance(
            id,
            i64::try_from(version).unwrap_or(-1),
            Action::Resume,
            stop,
        )
        .await
    }

    /// The caller must authenticate the command and reconcile its external
    /// receipt before advancing a wait or an unknown operation.
    pub async fn resolve(
        &self,
        id: &str,
        version: u64,
        operation: String,
        output: OrchestrationValue,
        stop: &CancellationHandle,
    ) -> RecoveryStatus {
        self.advance(
            id,
            i64::try_from(version).unwrap_or(-1),
            Action::Resolve(operation, output),
            stop,
        )
        .await
    }

    async fn advance(
        &self,
        id: &str,
        revision: i64,
        action: Action,
        stop: &CancellationHandle,
    ) -> RecoveryStatus {
        if !self.accepts(id) || revision <= 0 || id.trim().is_empty() {
            return RecoveryStatus::Storage(DurableError::Conflict);
        }
        if stop.is_cancelled() {
            return RecoveryStatus::Stopped;
        }
        let signal = CancellationHandle::new();
        let db = self.backend(id, &signal);
        let lease = match self.acquire(&db, id, revision, None, None).await {
            Ok(v) => v,
            Err(e) => return e,
        };
        let fence = lease.fencing_token;
        let work = async {
            let mut view = (*db).clone();
            let loaded = match self.recovery_page_size {
                Some(size) => view.recovery_view(id, &self.runtime, size).await,
                None => view
                    .load(id)
                    .await
                    .map(|cp| cp.map(|saved| (saved, self.runtime.clone()))),
            };
            let (cp, runtime) = match loaded {
                Ok(Some(saved)) => saved,
                Ok(None) => return RecoveryStatus::Superseded,
                Err(e) => return RecoveryStatus::Storage(e),
            };
            let db = Arc::new(view);
            let evidence = if self.recovery_page_size.is_some() {
                cp.events.len()
            } else {
                0
            };
            let outcome =
                |result: Result<parrot_orchestration_runtime::RunResult, RuntimeError>| {
                    outcome(result.map(|mut result| {
                        if evidence > 0 {
                            result.events.drain(..evidence);
                        }
                        result
                    }))
                };
            if i64::try_from(cp.checkpoint_version) != Ok(revision)
                || cp.completed
                || !matches!(
                    (&action, &cp.status),
                    (
                        Action::Recover,
                        CheckpointStatus::InProgress | CheckpointStatus::InFlight { .. }
                    ) | (Action::Resume | Action::Recover, CheckpointStatus::Paused)
                        | (
                            Action::Resolve(..) | Action::Recover,
                            CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
                        )
                )
            {
                return RecoveryStatus::Superseded;
            }
            if cp.run_id != id
                || cp.fencing_token >= fence
                || cp
                    .admission
                    .as_ref()
                    .is_none_or(|a| a.context.tenant_id != self.tenant)
            {
                return RecoveryStatus::Storage(DurableError::Conflict);
            }
            if let Err(error) = runtime.validate_checkpoint(&cp) {
                return RecoveryStatus::Runtime(error);
            }
            let pending = match db.pending_control(fence).await {
                Ok(signal) => signal,
                Err(e) => return RecoveryStatus::Storage(e),
            };
            if matches!(cp.status, CheckpointStatus::Paused)
                && matches!(action, Action::Recover)
                && !matches!(pending.as_deref(), Some("cancel" | "resume"))
            {
                return RecoveryStatus::Superseded;
            }
            db.apply_control(pending.as_deref());
            let context = RunContextOverrides {
                fencing_token: fence,
                ..Default::default()
            };
            let mut lookup_error = None;
            if matches!(action, Action::Recover)
                && !self.operation_routes.is_empty()
                && matches!(
                    cp.status,
                    CheckpointStatus::InFlight { .. }
                        | CheckpointStatus::Waiting { .. }
                        | CheckpointStatus::Unknown { .. }
                )
            {
                if let Err(error) = PostgresOperationReceipts::lookup_missing(
                    &db,
                    &cp,
                    &self.operation_routes,
                    fence,
                    stop,
                )
                .await
                {
                    if matches!(cp.status, CheckpointStatus::InFlight { .. }) {
                        return RecoveryStatus::Storage(error);
                    }
                    lookup_error = Some(error);
                }
                if stop.is_cancelled() {
                    return RecoveryStatus::Stopped;
                }
            }
            if matches!(action, Action::Recover)
                && matches!(
                    cp.status,
                    CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
                )
            {
                let lookup = match &self.receipt_lookup {
                    Some(config) => match runtime.has_ready_receipt_in(&cp, db.as_ref()).await {
                        Ok(true) => None,
                        Ok(false) => Some(config),
                        Err(error) => return RecoveryStatus::Runtime(error),
                    },
                    None => None,
                };
                if let Some((source, timeout)) = lookup {
                    let workflow = match PostgresWorkflowStore::new((*db).clone()) {
                        Ok(store) => store.with_schemas(runtime.schema_registry()),
                        Err(error) => return RecoveryStatus::Storage(error),
                    };
                    let limit = cp
                        .admission
                        .as_ref()
                        .map_or(1, |a| a.budget.max_concurrency);
                    if let Err(error) = workflow
                        .lookup_receipts(source.as_ref(), *timeout, stop, Some(limit))
                        .await
                    {
                        // A sibling may have completed while this lookup failed.
                        lookup_error = Some(error);
                    }
                    if stop.is_cancelled() {
                        return RecoveryStatus::Stopped;
                    }
                }
                return match runtime
                    .resume_ready_checkpoint(
                        cp,
                        &signal,
                        self.policy.parallel,
                        db.clone(),
                        Some(context),
                    )
                    .await
                {
                    Ok(Some(result)) => outcome(Ok(result)),
                    Ok(None) => {
                        lookup_error.map_or(RecoveryStatus::Superseded, RecoveryStatus::Storage)
                    }
                    Err(error) => outcome(Err(error)),
                };
            }
            if let Action::Resolve(operation, output) = action {
                return outcome(
                    runtime
                        .resume_from_checkpoint_with_resolution_and_context(
                            cp,
                            operation,
                            output,
                            &signal,
                            self.policy.parallel,
                            db.clone(),
                            Some(context),
                        )
                        .await,
                );
            }
            outcome(
                runtime
                    .resume_from_checkpoint_with_context(
                        cp,
                        &signal,
                        self.policy.parallel,
                        db.clone(),
                        Some(context),
                    )
                    .await,
            )
        };
        self.hold(&db, lease, stop, &CancellationHandle::new(), Box::pin(work))
            .await
    }

    async fn hold(
        &self,
        db: &PostgresAtomicDurableStore,
        lease: Lease,
        stop: &CancellationHandle,
        local: &CancellationHandle,
        work: impl std::future::Future<Output = RecoveryStatus>,
    ) -> RecoveryStatus {
        let ttl = u64::from(self.policy.lease_ms);
        let tick = Duration::from_millis(
            self.production
                .as_ref()
                .map_or(ttl / 3, |config| u64::from(config.lease_renew_interval_ms)),
        );
        let mut pauses = local.subscribe_pause();
        if *pauses.borrow_and_update() {
            db.apply_control(Some("pause"));
        }
        let mut cancelled = false;
        // Keep polling the run while maintenance waits on the pool. The
        // in-flight checkpoint transaction may hold the only connection.
        let renewal = async {
            loop {
                tokio::time::sleep(tick).await;
                match tokio::time::timeout(
                    tick,
                    db.renew(&lease.key, &lease.owner, lease.fencing_token, 0, ttl),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => return RecoveryStatus::Storage(e),
                    Err(_) => {
                        return RecoveryStatus::Storage(DurableError::Unknown {
                            operation_id: lease.key.clone(),
                            reason: "run renewal reply missing".into(),
                        })
                    }
                }
            }
        };
        let controls = async {
            let polling = tick.min(Duration::from_millis(self.policy.poll_ms.into()));
            loop {
                tokio::time::sleep(polling).await;
                match tokio::time::timeout(tick, db.pending_control(lease.fencing_token)).await {
                    Ok(Ok(signal)) => db.apply_control(signal.as_deref()),
                    Ok(Err(e)) => return RecoveryStatus::Storage(e),
                    Err(_) => {
                        return RecoveryStatus::Storage(DurableError::Unknown {
                            operation_id: lease.key.clone(),
                            reason: "control read timed out".into(),
                        })
                    }
                }
            }
        };
        let result = {
            tokio::pin!(work, renewal, controls);
            loop {
                tokio::select! {
                    biased;
                    _=stop.cancelled()=>break RecoveryStatus::Stopped,
                    _=local.cancelled(),if !cancelled=>{cancelled=true;db.apply_control(Some("cancel"));}
                    _=pauses.changed()=>{db.apply_control(Some(if *pauses.borrow_and_update(){"pause"}else{"resume"}));}
                    error=&mut renewal=>return error,
                    error=&mut controls=>return error,
                    value=&mut work=>break value,
                }
            }
        };
        match db.release_fenced(&lease).await {
            Ok(()) => result,
            Err(e) => RecoveryStatus::Storage(e),
        }
    }
}

fn outcome(result: Result<RunResult, RuntimeError>) -> RecoveryStatus {
    match result {
        Ok(result) => RecoveryStatus::Completed(Box::new(result)),
        Err(e) => RecoveryStatus::Runtime(e),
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
