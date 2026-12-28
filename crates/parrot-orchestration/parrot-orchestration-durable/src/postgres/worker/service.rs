//! Controlled execution and shutdown of a PostgreSQL queue consumer.
use super::*;
use futures::{stream::FuturesUnordered, StreamExt};
use parrot_orchestration_runtime::NodeRegistry;
use std::sync::atomic::Ordering;

#[derive(Clone, Copy, Debug)]
pub struct WorkerServicePolicy {
    pub idle_poll: Duration,
    /// Cooperative cleanup time, still bounded by node and parent deadlines.
    pub shutdown_grace: Duration,
}

impl Default for WorkerServicePolicy {
    fn default() -> Self {
        Self {
            idle_poll: Duration::from_millis(50),
            shutdown_grace: Duration::from_secs(5),
        }
    }
}

/// Counts for this invocation. Unknown and cancelled are subsets of acknowledged.
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct WorkerShutdownReport {
    pub acknowledged: u64,
    pub unknown: u64,
    pub cancelled: u64,
    pub returned_unstarted: u64,
}

impl WorkerShutdownReport {
    fn record(&mut self, result: Result<Option<WorkResult>>, error: &mut Option<WorkerError>) {
        match result {
            Ok(Some(receipt)) => {
                self.acknowledged += 1;
                match receipt.outcome {
                    NodeOutcome::Unknown { .. } => self.unknown += 1,
                    NodeOutcome::Cancelled => self.cancelled += 1,
                    _ => {}
                }
            }
            Ok(None) => self.returned_unstarted += 1,
            Err(e) => {
                error.get_or_insert(e);
            }
        }
    }
}

impl PostgresWorkerQueue {
    /// Number of successful managed shutdowns on this queue and its clones.
    pub fn shutdown_count(&self) -> u64 {
        self.shutdowns.load(Ordering::Relaxed)
    }

    // Only the managed poller can prove it never exposed this token to user
    // code. The public nack API remains conservative for non-repeatable writes.
    pub(super) async fn return_unstarted(
        &self,
        tx: &mut Tx<'_>,
        worker: &str,
        item: &WorkItem,
    ) -> Result<()> {
        let count = sqlx::query(
            "update orchestration_work set expires=0,owner=null
            where application_id=$1 and runtime_id=$2 and work_id=$3 and owner=$4 and fence=$5
            and result is null and not started and revision=$6
            and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .bind(&self.app)
        .bind(&self.runtime)
        .bind(&item.work_id)
        .bind(worker)
        .bind(integer(item.fencing_token)?)
        .bind(integer(item.checkpoint_version)?)
        .execute(&mut **tx)
        .await
        .map_err(store)?
        .rows_affected();
        if count != 1 {
            return Err(WorkerError::StaleWorker);
        }
        Ok(())
    }

    /// Use a unique worker ID per live process and an authorized queue for production.
    /// Stop only this consumer by cancelling stop, then await the result. Rejoining
    /// with the same ID requires explicit set_draining(false) after reconciliation.
    pub async fn serve_worker(
        &self,
        descriptor: &WorkerDescriptor,
        registry: &NodeRegistry,
        dispatcher: &dyn ExecutionDispatcher,
        policy: WorkerServicePolicy,
        stop: &CancellationHandle,
    ) -> Result<WorkerShutdownReport> {
        self.serve_worker_with(
            descriptor,
            |item| registry.executor_for(&item.node).map_err(store),
            dispatcher,
            policy,
            stop,
        )
        .await
    }

    /// Build an executor per claim, e.g. a HeartbeatActivity with a fenced
    /// activity_store. Binding must not dispatch work or perform side effects.
    pub async fn serve_worker_with<F>(
        &self,
        descriptor: &WorkerDescriptor,
        bind: F,
        dispatcher: &dyn ExecutionDispatcher,
        policy: WorkerServicePolicy,
        stop: &CancellationHandle,
    ) -> Result<WorkerShutdownReport>
    where
        F: Fn(&WorkItem) -> Result<Arc<dyn NodeExecutor>> + Send + Sync,
    {
        let bind = &bind;
        let worker = descriptor.worker_id.as_str();
        let width = descriptor.max_concurrency as usize;
        if worker.trim().is_empty()
            || descriptor.version.trim().is_empty()
            || width == 0
            || (!descriptor.runtime_ids.is_empty()
                && !descriptor.runtime_ids.contains(&self.runtime))
            || policy.idle_poll.is_zero()
            || policy.idle_poll > Duration::from_secs(3600)
            || policy.shutdown_grace > Duration::from_secs(86400)
            || self.policy.lease_ms < 3
        {
            return Err(reject("invalid managed worker configuration"));
        }
        let mut report = WorkerShutdownReport::default();
        let mut error = None;
        let cancelled = CancellationHandle::new();
        let drain = &cancelled;
        let mut pending = FuturesUnordered::new();
        let mut next = tokio::time::Instant::now();
        while !stop.is_cancelled() && error.is_none() {
            if pending.len() == width || tokio::time::Instant::now() < next {
                tokio::select! {
                    biased;
                    _=stop.cancelled()=>break,
                    Some(result)=pending.next(),if !pending.is_empty()=>{
                        report.record(result,&mut error);
                        next=tokio::time::Instant::now();
                    }
                    _=tokio::time::sleep_until(next),if pending.len()<width=>{}
                }
                continue;
            }
            // Never abandon a poll at commit: observe the exact claims before
            // deciding which items to hand back. Keep running renewals meanwhile.
            let poll = self.poll_controlled(descriptor, width - pending.len(), Some(stop));
            tokio::pin!(poll);
            let batch = loop {
                tokio::select! {
                    Some(result)=pending.next(),if !pending.is_empty()=>report.record(result,&mut error),
                    items=&mut poll=>break items,
                }
            };
            let batch = match batch {
                Ok(batch) => batch,
                Err(e) => {
                    error.get_or_insert(e);
                    break;
                }
            };
            if batch.is_empty() {
                next = tokio::time::Instant::now() + policy.idle_poll;
            }
            let failed = error.is_some();
            for item in batch {
                pending.push(async move {
                    let binding = bind(&item);
                    if stop.is_cancelled() || failed || binding.is_err() {
                        let mut tx = self.pool.begin().await.map_err(store)?;
                        self.return_unstarted(&mut tx, worker, &item).await?;
                        commit(tx, &item.work_id).await?;
                        return binding
                            .map(|_| None)
                            .map_err(|_| reject("missing or incompatible worker binding"));
                    }
                    self.execute_controlled(
                        worker,
                        &item,
                        binding?,
                        dispatcher,
                        drain,
                        Some((stop, policy.shutdown_grace)),
                    )
                    .await
                });
            }
        }
        let mark = async {
            let result = self.set_draining(worker, true).await;
            cancelled.cancel();
            result
        };
        let settle = async {
            while let Some(receipt) = pending.next().await {
                report.record(receipt, &mut error);
            }
        };
        let (marked, ()) = tokio::join!(mark, settle);
        marked?;
        if let Some(e) = error {
            return Err(e);
        }
        self.shutdowns.fetch_add(1, Ordering::Relaxed);
        Ok(report)
    }
}
