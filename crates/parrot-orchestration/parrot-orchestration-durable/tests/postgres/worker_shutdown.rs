use super::*;
use parrot_orchestration_durable::postgres::{WorkerServicePolicy, WorkerShutdownReport};
use parrot_orchestration_runtime::{
    CancellationHandle, DefaultExecutionDispatcher, NodeError, NodeExecutor, NodeRegistry,
};
use std::time::Duration;
use tokio::sync::mpsc;

struct Probe(mpsc::UnboundedSender<String>);

enum PaymentMode {
    Pending,
    Panic,
    Completed,
    Late,
}

struct ObservedPayment(mpsc::UnboundedSender<CancellationHandle>, PaymentMode);

#[async_trait::async_trait]
impl NodeExecutor for ObservedPayment {
    fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some("pay-lost".into())
    }
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        unreachable!()
    }
    async fn execute_with_cancel(
        &self,
        _: &NodeSpec,
        _: NodeContext,
        cancel: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.0.send(cancel.clone()).unwrap();
        match self.1 {
            PaymentMode::Pending => std::future::pending().await,
            PaymentMode::Panic => panic!("injected payment failure"),
            PaymentMode::Completed | PaymentMode::Late => {
                if matches!(self.1, PaymentMode::Late) {
                    // Model an inline executor that does not yield before returning.
                    std::thread::sleep(Duration::from_millis(80));
                }
                Ok(NodeOutcome::Completed {
                    output: OrchestrationValue::text("paid"),
                    state_patch: None,
                })
            }
        }
    }
}

async fn running_payment(
    q: &PostgresWorkerQueue,
    stop: &CancellationHandle,
    mode: PaymentMode,
) -> (
    CancellationHandle,
    tokio::task::JoinHandle<Result<WorkResult, WorkerError>>,
) {
    let work = q.poll(&descriptor("busy"), 1).await.unwrap().remove(0);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let q = q.clone();
    let stop = stop.clone();
    let execution = tokio::spawn(async move {
        q.execute_claim(
            "busy",
            &work,
            Arc::new(ObservedPayment(tx, mode)),
            &DefaultExecutionDispatcher,
            &stop,
        )
        .await
    });
    let signal = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    (signal, execution)
}

#[tokio::test]
async fn worker_interrupt_executor_panic_notifies_child_and_keeps_operation() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 3000).await;
    enqueue(&base, &q, "lost").await;
    let (child, execution) =
        running_payment(&q, &CancellationHandle::new(), PaymentMode::Panic).await;
    let result = execution.await.unwrap().unwrap();
    assert!(
        matches!(result.outcome, NodeOutcome::Unknown { ref operation_id, .. } if operation_id=="pay-lost")
    );
    assert!(child.is_cancelled(), "child not notified after panic");
}

#[tokio::test]
async fn worker_interrupt_normal_completion_does_not_cancel() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 3000).await;
    enqueue(&base, &q, "lost").await;
    let (child, execution) =
        running_payment(&q, &CancellationHandle::new(), PaymentMode::Completed).await;
    let result = execution.await.unwrap().unwrap();
    assert!(matches!(result.outcome, NodeOutcome::Completed { .. }));
    assert!(!child.is_cancelled());
}

#[tokio::test]
async fn worker_interrupt_dropped_task_notifies_child_and_does_not_reissue() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 350).await;
    enqueue(&base, &q, "lost").await;
    let (child, execution) =
        running_payment(&q, &CancellationHandle::new(), PaymentMode::Pending).await;
    execution.abort();
    assert!(execution.await.unwrap_err().is_cancelled());
    assert!(child.is_cancelled(), "child not notified on drop");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        q.inspect("a", "lost").await.unwrap(),
        WorkDisposition::Unknown {
            operation_id: "pay-lost".into()
        }
    );
    assert!(q.poll(&descriptor("next"), 1).await.unwrap().is_empty());
}

async fn limited_task(
    base: &PostgresAtomicDurableStore,
    id: &str,
    node_timeout: Option<u64>,
    remaining: u64,
) -> WorkItem {
    let mut task = item(base, "a", id, None).await;
    let db = tenant_store(base, "a", id);
    let mut cp = db.load(id).await.unwrap().unwrap();
    task.node.timeout_ms = node_timeout;
    task.context.budget.consumed_wall_time_ms = task.context.budget.max_wall_time_ms - remaining;
    cp.active_nodes[0].node = task.node.clone();
    cp.active_nodes[0].context = task.context.clone();
    cp.checkpoint_version += 1;
    task.checkpoint_version = cp.checkpoint_version;
    db.compare_and_set(id, 1, cp).await.unwrap();
    task
}

async fn late_payment(node_timeout: Option<u64>, remaining: u64) {
    let Some(base) = store().await else { return };
    let q = queue(&base, 3000).await;
    let task = limited_task(&base, "lost", node_timeout, remaining).await;
    let mut routing = route(1);
    routing.operation_id = Some("pay-lost".into());
    q.enqueue(&task, &routing).await.unwrap();
    let (child, execution) =
        running_payment(&q, &CancellationHandle::new(), PaymentMode::Late).await;
    let result = execution.await.unwrap().unwrap();
    assert!(
        matches!(&result.outcome, NodeOutcome::Unknown { operation_id, .. } if operation_id=="pay-lost"),
        "late response was accepted: {:?}",
        result.outcome
    );
    assert!(child.is_cancelled());
    assert_eq!(result.usage.steps, 1);
    assert!((remaining.min(80)..=remaining).contains(&result.usage.wall_time_ms));
    assert_eq!(
        q.inspect("a", "lost").await.unwrap(),
        WorkDisposition::Finished {
            result: Box::new(result),
            acknowledged: true
        }
    );
    assert!(q.poll(&descriptor("next"), 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn worker_late_completion_past_node_timeout_is_unknown() {
    late_payment(Some(25), 1000).await;
}

#[tokio::test]
async fn worker_late_completion_past_remaining_budget_keeps_receipt() {
    late_payment(None, 25).await;
}

#[tokio::test]
async fn worker_late_timer_cancels_read_and_rejects_overreported_usage() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 3000).await;
    let task = limited_task(&base, "read", None, 25).await;
    q.enqueue(&task, &route(1)).await.unwrap();
    let work = q.poll(&descriptor("busy"), 1).await.unwrap().remove(0);
    let mut over = done(&work);
    over.usage.wall_time_ms = 26;
    assert!(matches!(
        q.finish("busy", &over).await,
        Err(WorkerError::Rejected(reason)) if reason.contains("budget")
    ));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let result = q
        .execute_claim(
            "busy",
            &work,
            Arc::new(Probe(tx)),
            &DefaultExecutionDispatcher,
            &CancellationHandle::new(),
        )
        .await
        .unwrap();
    assert_eq!(rx.try_recv().unwrap(), "read");
    assert_eq!(result.outcome, NodeOutcome::Cancelled);
    assert_eq!(result.usage.wall_time_ms, 25);
    assert_eq!(
        q.inspect("a", "read").await.unwrap(),
        WorkDisposition::Finished {
            result: Box::new(result),
            acknowledged: true
        }
    );
}

async fn blocked_renewal(deadline: bool) {
    let Some(base) = store().await else { return };
    let q = queue(&base, 1800).await;
    let mut task = item(&base, "a", "lost", None).await;
    if deadline {
        let db = tenant_store(&base, "a", "lost");
        let mut cp = db.load("lost").await.unwrap().unwrap();
        task.node.timeout_ms = Some(850);
        cp.active_nodes[0].node = task.node.clone();
        cp.checkpoint_version += 1;
        task.checkpoint_version = cp.checkpoint_version;
        db.compare_and_set("lost", 1, cp).await.unwrap();
    }
    let mut routing = route(1);
    routing.operation_id = Some("pay-lost".into());
    q.enqueue(&task, &routing).await.unwrap();
    let stop = CancellationHandle::new();
    let (child, execution) = running_payment(&q, &stop, PaymentMode::Pending).await;
    let mut gate = base.pool().begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "select pg_backend_pid() from orchestration_work
        where application_id=$1 and work_id='lost' and started for update",
    )
    .bind(&base.namespace().application_id)
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "select exists(select from pg_stat_activity where $1=any(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(base.pool())
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("heartbeat never waited for the row");
    if !deadline {
        stop.cancel();
    }
    let wait = Duration::from_millis(if deadline { 420 } else { 160 });
    let notified = tokio::time::timeout(wait, child.cancelled()).await.is_ok();
    gate.rollback().await.unwrap();
    let receipt = tokio::time::timeout(Duration::from_secs(3), execution)
        .await
        .unwrap()
        .unwrap();
    assert!(notified, "renewal blocked interruption");
    let result = receipt.unwrap();
    assert!(
        matches!(result.outcome, NodeOutcome::Unknown { ref operation_id, .. } if operation_id=="pay-lost")
    );
    assert!(matches!(
        q.inspect("a", "lost").await.unwrap(),
        WorkDisposition::Finished {
            acknowledged: true,
            ..
        }
    ));
    assert!(q.poll(&descriptor("next"), 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn worker_interrupt_shutdown_while_renewal_is_locked() {
    blocked_renewal(false).await;
}

#[tokio::test]
async fn worker_interrupt_node_timeout_while_renewal_is_locked() {
    blocked_renewal(true).await;
}

#[async_trait::async_trait]
impl NodeExecutor for Probe {
    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        (ctx.run_id != "read").then(|| format!("pay-{}", ctx.run_id))
    }
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        unreachable!()
    }
    async fn execute_with_cancel(
        &self,
        _: &NodeSpec,
        ctx: NodeContext,
        cancel: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.0.send(ctx.run_id.clone()).unwrap();
        cancel.cancelled().await;
        match ctx.run_id.as_str() {
            "read" => Err(NodeError::Cancelled),
            "paid" => {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(NodeOutcome::Completed {
                    output: OrchestrationValue::text("acknowledged"),
                    state_patch: None,
                })
            }
            "lost" => std::future::pending().await,
            _ => panic!("unexpected dispatch"),
        }
    }
}

async fn enqueue(base: &PostgresAtomicDurableStore, q: &PostgresWorkerQueue, id: &str) {
    let mut routing = route(1);
    routing.operation_id = (id != "read").then(|| format!("pay-{id}"));
    q.enqueue(&item(base, "a", id, None).await, &routing)
        .await
        .unwrap();
}

#[tokio::test]
async fn shutdown_during_locked_admission_returns_the_claim_without_dispatch() {
    struct StopAtAdmission(CancellationHandle);
    #[async_trait::async_trait]
    impl NodeExecutor for StopAtAdmission {
        fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
            // execute_controlled holds the dispatch and work locks here.
            self.0.cancel();
            Some("pay-paid".into())
        }
        async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            panic!("an unstarted payment must not be sent")
        }
    }
    let Some(base) = store().await else { return };
    let q = queue(&base, 3000).await;
    enqueue(&base, &q, "paid").await;
    let stop = CancellationHandle::new();
    let registry =
        NodeRegistry::default().with_executor("work", Arc::new(StopAtAdmission(stop.clone())));
    let report = tokio::time::timeout(
        Duration::from_secs(3),
        q.serve_worker(
            &descriptor("old"),
            &registry,
            &DefaultExecutionDispatcher,
            WorkerServicePolicy::default(),
            &stop,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        report,
        WorkerShutdownReport {
            returned_unstarted: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        q.inspect("a", "paid").await.unwrap(),
        WorkDisposition::Ready
    );
    assert_eq!(q.poll(&descriptor("new"), 1).await.unwrap().len(), 1);
}

#[tokio::test]
async fn shutdown_preserves_receipts_and_fences_late_payment() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 600).await;
    let second = queue(&base, 600).await;
    for id in ["paid", "lost", "read"] {
        enqueue(&base, &q, id).await
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let registry = NodeRegistry::default().with_executor("work", Arc::new(Probe(tx)));
    let mut d = descriptor("orders");
    d.max_concurrency = 3;
    let stop = CancellationHandle::new();
    let run = q.serve_worker(
        &d,
        &registry,
        &DefaultExecutionDispatcher,
        WorkerServicePolicy {
            idle_poll: Duration::from_millis(10),
            shutdown_grace: Duration::from_millis(850),
        },
        &stop,
    );
    let shutdown = async {
        let mut entered = BTreeSet::new();
        for _ in 0..3 {
            entered.insert(rx.recv().await.unwrap());
        }
        assert_eq!(
            entered,
            BTreeSet::from(["paid".to_owned(), "lost".to_owned(), "read".to_owned()])
        );
        enqueue(&base, &q, "next").await;
        stop.cancel();
        loop {
            let drained:bool=sqlx::query_scalar("select exists(select 1 from orchestration_worker_drains where application_id=$1 and worker_id='orders')")
                .bind(&base.namespace().application_id).fetch_one(base.pool()).await.unwrap();
            if drained {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(second.poll(&d, 1).await.unwrap().is_empty());
        assert_eq!(q.shutdown_count(), 0);
        let next = second.poll(&descriptor("replacement"), 5).await.unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].work_id, "next");
    };
    let (report, ()) = tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(run, shutdown)
    })
    .await
    .unwrap();
    assert_eq!(
        report.unwrap(),
        WorkerShutdownReport {
            acknowledged: 3,
            cancelled: 1,
            unknown: 1,
            returned_unstarted: 0
        }
    );
    assert_eq!(q.shutdown_count(), 1);
    assert!(rx.try_recv().is_err());
    for id in ["paid", "lost", "read"] {
        let WorkDisposition::Finished {
            result,
            acknowledged: true,
        } = second.inspect("a", id).await.unwrap()
        else {
            panic!("{id} missing receipt")
        };
        match id {
            "paid" => assert!(matches!(result.outcome, NodeOutcome::Completed { .. })),
            "lost" => {
                assert!(
                    matches!(&result.outcome,NodeOutcome::Unknown{operation_id,..} if operation_id=="pay-lost")
                );
                let mut late = *result;
                late.outcome = NodeOutcome::Completed {
                    output: OrchestrationValue::text("late"),
                    state_patch: None,
                };
                assert!(second.finish("orders", &late).await.is_err());
                assert!(second.renew(id, late.fencing_token, 600).await.is_err());
            }
            _ => assert_eq!(result.outcome, NodeOutcome::Cancelled),
        }
    }
    let released:i64=sqlx::query_scalar("select count(*) from orchestration_work where application_id=$1 and owner='orders' and expires=0 and acknowledged")
        .bind(&base.namespace().application_id).fetch_one(base.pool()).await.unwrap();
    assert_eq!(released, 3);
    assert!(second
        .poll(&descriptor("third"), 8)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn shutdown_expired_fence_prevents_false_success_and_rebilling() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 30000).await;
    enqueue(&base, &q, "paid").await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let registry = NodeRegistry::default().with_executor("work", Arc::new(Probe(tx)));
    let d = descriptor("interrupted");
    let stop = CancellationHandle::new();
    let run = q.serve_worker(
        &d,
        &registry,
        &DefaultExecutionDispatcher,
        WorkerServicePolicy::default(),
        &stop,
    );
    let expire = async {
        assert_eq!(rx.recv().await.as_deref(), Some("paid"));
        let rows=sqlx::query("update orchestration_work set expires=0 where application_id=$1 and owner=$2 and started and result is null")
            .bind(&base.namespace().application_id).bind(&d.worker_id).execute(base.pool()).await.unwrap();
        assert_eq!(rows.rows_affected(), 1);
        stop.cancel();
    };
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(run, expire) })
            .await
            .unwrap();
    assert!(matches!(result, Err(WorkerError::StaleWorker)));
    assert_eq!(q.shutdown_count(), 0);
    assert_eq!(
        q.inspect("a", "paid").await.unwrap(),
        WorkDisposition::Unknown {
            operation_id: "pay-paid".into()
        }
    );
    assert!(q
        .poll(&descriptor("replacement"), 4)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn shutdown_missing_binding_returns_only_undispatched_work() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 3000).await;
    enqueue(&base, &q, "lost").await;
    let d = descriptor("bad-host");
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        q.serve_worker(
            &d,
            &NodeRegistry::default(),
            &DefaultExecutionDispatcher,
            WorkerServicePolicy::default(),
            &CancellationHandle::new(),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(WorkerError::Rejected(_))));
    assert_eq!(q.shutdown_count(), 0);
    assert!(q.poll(&d, 1).await.unwrap().is_empty());
    assert_eq!(
        q.inspect("a", "lost").await.unwrap(),
        WorkDisposition::Ready
    );
    let next = q.poll(&descriptor("good-host"), 1).await.unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].work_id, "lost");
    assert!(q
        .nack("lost", next[0].fencing_token, "retry".into())
        .await
        .is_err());
}

#[tokio::test]
async fn shutdown_pre_cancelled_worker_claims_nothing_until_explicit_rejoin() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 3000).await;
    enqueue(&base, &q, "paid").await;
    let stop = CancellationHandle::new();
    stop.cancel();
    let d = descriptor("idle");
    let registry = NodeRegistry::default();
    let result = q
        .serve_worker(
            &d,
            &registry,
            &DefaultExecutionDispatcher,
            WorkerServicePolicy::default(),
            &stop,
        )
        .await
        .unwrap();
    assert_eq!(result, WorkerShutdownReport::default());
    assert_eq!(q.shutdown_count(), 1);
    let reopened = queue(&base, 3000).await;
    assert!(reopened.poll(&d, 1).await.unwrap().is_empty());
    assert_eq!(
        reopened.inspect("a", "paid").await.unwrap(),
        WorkDisposition::Ready
    );
    reopened.set_draining("idle", false).await.unwrap();
    assert_eq!(reopened.poll(&d, 1).await.unwrap().len(), 1);
}
