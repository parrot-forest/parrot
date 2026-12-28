use super::*;
use parrot_orchestration_durable::postgres::{WorkerServicePolicy, WorkerShutdownReport};
use parrot_orchestration_runtime::{
    CancellationHandle, DefaultExecutionDispatcher, NodeError, NodeExecutor, NodeRegistry,
};
use std::time::Duration;
use tokio::sync::mpsc;

struct Probe(mpsc::UnboundedSender<String>);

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
