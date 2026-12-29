//! Lease-bound run startup and recovery for one deployed flow and tenant.
use super::*;
use parrot_orchestration_core::{BudgetSnapshot, OrchestrationValue};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, InlineRuntime, RunContextOverrides, RuntimeError,
};
use std::{sync::Arc, time::Duration};
pub(super) mod applications;
mod maintenance;
#[cfg(feature = "workflow")]
mod subflows;
pub use applications::ApplicationWaitPolicy;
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
    ResolveStep(parrot_orchestration_runtime::StepResolution),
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
    waits: applications::WaitRoutes,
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
    #[cfg(feature = "workflow")]
    after_child: (String, String),
    #[cfg(feature = "workflow")]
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
        #[cfg(not(feature = "workflow"))]
        if runtime
            .flow()
            .nodes
            .iter()
            .any(|node| node.kind.starts_with("workflow."))
        {
            return Err(DurableError::Conflict);
        }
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
            waits: Default::default(),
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
            #[cfg(feature = "workflow")]
            after_child: Default::default(),
            #[cfg(feature = "workflow")]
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
        backend.waits = self.waits.clone();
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
        let candidates = self.recovery_candidates().await?;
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

    /// Resolve one specific active step under the same checkpoint version
    /// and lease checks as an operation-only resolution.
    pub async fn resolve_step(
        &self,
        id: &str,
        version: u64,
        resolution: parrot_orchestration_runtime::StepResolution,
        stop: &CancellationHandle,
    ) -> RecoveryStatus {
        self.advance(
            id,
            i64::try_from(version).unwrap_or(-1),
            Action::ResolveStep(resolution),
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
                            Action::Resolve(..) | Action::ResolveStep(_) | Action::Recover,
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
            if let Err(error) = db.validate_wait_routes(&cp).await {
                return RecoveryStatus::Storage(error);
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
                #[cfg(feature = "workflow")]
                match self
                    .poll_application_receipts(&runtime, &db, &cp, stop)
                    .await
                {
                    Err(RecoveryStatus::Storage(error)) => lookup_error = Some(error),
                    Err(status) => return status,
                    Ok(()) => {}
                }
                if stop.is_cancelled() {
                    return RecoveryStatus::Stopped;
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
            if let Action::ResolveStep(resolution) = action {
                return outcome(
                    runtime
                        .resume_from_checkpoint_with_step_resolution(
                            cp,
                            resolution,
                            &signal,
                            self.policy.parallel,
                            db.clone(),
                            Some(context),
                        )
                        .await,
                );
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
