//! Lease-bound run startup and recovery for one deployed flow and tenant.
use super::*;
use parrot_orchestration_core::{BudgetSnapshot, OrchestrationValue};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, InlineRuntime, RunContextOverrides, RuntimeError,
};
use std::{sync::Arc, time::Duration};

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
pub struct PostgresRunSupervisor {
    pool: PgPool,
    tenant: String,
    runtime: InlineRuntime,
    policy: SupervisorPolicy,
    after: String,
}

impl PostgresRunSupervisor {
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
            pool,
            tenant: tenant.into(),
            runtime,
            policy,
            after: String::new(),
        })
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
        Arc::new(backend)
    }

    /// Begin a new run under mandatory fencing. Provide a separate cancellation
    /// handle for business cancellation and controller shutdown.
    pub async fn start(
        &self,
        id: &str,
        input: OrchestrationValue,
        budget: BudgetSnapshot,
        mut context: RunContextOverrides,
        cancel: &CancellationHandle,
        stop: &CancellationHandle,
    ) -> RecoveryStatus {
        if id.trim().is_empty() || context.tenant_id != self.tenant || context.fencing_token != 0 {
            return RecoveryStatus::Storage(DurableError::Conflict);
        }
        if stop.is_cancelled() {
            return RecoveryStatus::Stopped;
        }
        let signal = CancellationHandle::new();
        let db = self.backend(id, &signal);
        let lease = match self.acquire(&db, id, 0).await {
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
    ) -> Result<Lease, RecoveryStatus> {
        db.acquire_guarded(
            format!("{RUN_LEASE_PREFIX}{id}"),
            self.policy.owner.clone(),
            Some(expected),
            u64::from(self.policy.lease_ms),
        )
        .await
        .map_err(|e| {
            if matches!(e, DurableError::Conflict) {
                RecoveryStatus::Superseded
            } else {
                RecoveryStatus::Storage(e)
            }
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
                and (r.checkpoint->>'status'='InProgress' or r.checkpoint->'status' ? 'InFlight'
                  or ((r.checkpoint->'status' ? 'Waiting' or r.checkpoint->'status' ? 'Unknown') and exists(
                    select 1 from jsonb_array_elements(r.checkpoint->'active_nodes') a
                    join orchestration_workflow_receipts e on
                    e.application_id=r.application_id and e.runtime_id=r.runtime_id
                    and e.tenant_id=r.tenant_id and e.run_id=r.run_id and e.resumable
                    and ((e.kind='approval' and e.object_id=a#>>'{outcome,Waiting,wait,key}')
                      or (e.kind='subflow' and e.object_id=a#>>'{outcome,Unknown,operation_id}'))))
                  or (r.checkpoint->>'status'='Paused' and exists(
                    select 1 from orchestration_run_commands c where c.application_id=r.application_id
                    and c.runtime_id=r.runtime_id and c.tenant_id=r.tenant_id and c.run_id=r.run_id
                    and c.receipt is null and c.signal in ('resume','cancel'))))
              order by r.run_id collate \"C\" limit $8")
            .bind(self.runtime.application_id()).bind(self.runtime.runtime_id()).bind(&self.tenant)
            .bind(RUN_LEASE_PREFIX).bind(&self.after).bind(&self.runtime.flow().id)
            .bind(self.runtime.flow().version.to_string()).bind(i64::from(self.policy.page_size))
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

    /// Backpressure from the report consumer delays the next scan. No lease
    /// is held while a report waits for channel capacity.
    pub async fn serve(
        &mut self,
        stop: &CancellationHandle,
        reports: tokio::sync::mpsc::Sender<RecoveryReport>,
    ) -> Result<(), DurableError> {
        loop {
            let page = tokio::select! {
                biased;
                _=stop.cancelled()=>return Ok(()),
                _=reports.closed()=>return Ok(()),
                page=self.recover_page(stop)=>page?,
            };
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
        if revision <= 0 || id.trim().is_empty() {
            return RecoveryStatus::Storage(DurableError::Conflict);
        }
        if stop.is_cancelled() {
            return RecoveryStatus::Stopped;
        }
        let signal = CancellationHandle::new();
        let db = self.backend(id, &signal);
        let lease = match self.acquire(&db, id, revision).await {
            Ok(v) => v,
            Err(e) => return e,
        };
        let fence = lease.fencing_token;
        let work = async {
            let cp = match db.load(id).await {
                Ok(Some(cp)) => cp,
                Ok(None) => return RecoveryStatus::Superseded,
                Err(e) => return RecoveryStatus::Storage(e),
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
            let action = if matches!(action, Action::Recover)
                && matches!(
                    cp.status,
                    CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
                ) {
                match self.runtime.ready_resolution(&cp).await {
                    Ok(Some((operation, output))) => Action::Resolve(operation, output),
                    Ok(None) => return RecoveryStatus::Superseded,
                    Err(error) => return RecoveryStatus::Runtime(error),
                }
            } else {
                action
            };
            if let Action::Resolve(operation, output) = action {
                return outcome(
                    self.runtime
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
                self.runtime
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
        let tick = Duration::from_millis(ttl / 3);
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
                    _=stop.cancelled()=>return RecoveryStatus::Stopped,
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
