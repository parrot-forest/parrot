use super::*;
use parrot_orchestration_durable::postgres::PostgresExternalEventInbox as Inbox;
use parrot_orchestration_runtime::{ActiveNodeOutcome, RunStatus};
use parrot_workflow_core::{ExternalEvent, ExternalEventInbox, TIMER, WAIT_EVENT};
use parrot_workflow_runtime::{TimerNode, WaitEventNode};

const RUN: &str = "run-1";
const STEP_TIMER: &str = "test.step-timer";

struct Payment;
#[async_trait::async_trait]
impl NodeExecutor for Payment {
    async fn execute(
        &self,
        _: &NodeSpec,
        _: NodeContext,
    ) -> Result<NodeOutcome, parrot_orchestration_runtime::NodeError> {
        Ok(NodeOutcome::Unknown {
            operation_id: "charge".into(),
            reason: "lost receipt".into(),
        })
    }
    fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some("charge".into())
    }
}
fn owner(db: &PostgresAtomicDurableStore, kinds: &[&str]) -> PostgresRunSupervisor {
    projected(db, kinds, None)
}

fn projected(
    db: &PostgresAtomicDurableStore,
    kinds: &[&str],
    projection: Option<Arc<dyn parrot_orchestration_runtime::OutboxProjection>>,
) -> PostgresRunSupervisor {
    let mut graph = flow(review());
    graph.nodes = kinds
        .iter()
        .map(|kind| {
            let mut node = review();
            node.kind = if *kind == STEP_TIMER { TIMER } else { *kind }.into();
            node.id = match node.kind.as_str() {
                TIMER => "clock",
                WAIT_EVENT => "input",
                _ => "payment",
            }
            .into();
            node.config = OrchestrationValue::Map(BTreeMap::from([
                ("duration_ms".into(), OrchestrationValue::Integer(60000)),
                ("event_type".into(), OrchestrationValue::text("paid")),
                ("correlation_key".into(), OrchestrationValue::text("order")),
            ]));
            if *kind == STEP_TIMER {
                let OrchestrationValue::Map(config) = &mut node.config else {
                    unreachable!()
                };
                config.insert("timer_scope".into(), OrchestrationValue::text("step"));
            }
            node
        })
        .collect();
    let registry = NodeRegistry::default()
        .with_executor("charge", Arc::new(Payment))
        .with_executor(
            TIMER,
            Arc::new(TimerNode::default().with_timer_store(Arc::new(db.clone()))),
        )
        .with_executor(
            WAIT_EVENT,
            Arc::new(WaitEventNode {
                event_type: "paid".into(),
                correlation_key: "order".into(),
                inbox: Some(Arc::new(Inbox::new(db.clone(), 30000).unwrap())),
            }),
        );
    let mut runtime =
        InlineRuntime::new(&db.namespace().application_id, "runtime", graph, registry).unwrap();
    if let Some(projection) = projection {
        runtime = runtime.with_outbox_projection(projection);
    }
    PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        runtime,
        SupervisorPolicy {
            owner: uuid::Uuid::new_v4().to_string(),
            lease_ms: 2000,
            poll_ms: 20,
            page_size: 12,
            parallel: true,
        },
    )
    .unwrap()
}

async fn setup(kinds: &[&str]) -> Option<(PostgresAtomicDurableStore, RunCheckpoint)> {
    let db = store().await?;
    let mut budget = BudgetSnapshot::new(20, 60000);
    budget.max_concurrency = 2;
    let stop = CancellationHandle::new();
    let result = owner(&db, kinds)
        .start(
            RUN,
            OrchestrationValue::text("order"),
            budget,
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &stop,
            &stop,
        )
        .await;
    let cp = db.load(RUN).await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), kinds.len(), "{result:?}");
    assert!(
        matches!(cp.status, CheckpointStatus::Waiting { .. }),
        "{result:?}"
    );
    Some((db, cp))
}
async fn submit(db: &PostgresAtomicDurableStore, cp: &RunCheckpoint) -> RunStatus {
    db.submit_control("orders", 1, cp.checkpoint_version, &parent_cancel())
        .await
        .unwrap()
        .status
}
fn key(cp: &RunCheckpoint) -> String {
    match &cp.active_nodes[0].outcome {
        ActiveNodeOutcome::Waiting { wait } => wait.key.clone(),
        other => panic!("{other:?}"),
    }
}
async fn finish(db: &PostgresAtomicDurableStore, cp: &RunCheckpoint, kinds: &[&str]) {
    let stop = CancellationHandle::new();
    for _ in kinds {
        let next = owner(db, kinds).recover_page(&stop).await.unwrap();
        assert_eq!(next.len(), 1, "{next:?}");
    }
    let done = db.load(RUN).await.unwrap().unwrap();
    assert_eq!(done.status, CheckpointStatus::Cancelled);
    assert!(done.active_nodes.is_empty());
    assert_eq!(
        done.events
            .iter()
            .filter(|e| e.kind == EventKind::RunCancelled)
            .count(),
        1
    );
    assert!(!done.events.iter().any(|e| matches!(
        e.kind,
        EventKind::ExternalEventAccepted | EventKind::NodeCompleted
    )));
    assert_eq!(submit(db, cp).await, RunStatus::Cancelled);
    assert!(owner(db, kinds)
        .recover_page(&stop)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn timer_cancellation_fences_scheduler_and_late_delivery() {
    check_timer_cancel(TIMER).await;
}

#[tokio::test]
async fn step_timer_cancellation_fences_scheduler_and_late_delivery() {
    check_timer_cancel(STEP_TIMER).await;
}

async fn check_timer_cancel(kind: &str) {
    let Some((db, cp)) = setup(&[kind]).await else {
        return;
    };
    let claim = db
        .claim_due(i64::MAX as u64, "scheduler".into(), 30000)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claim.timer.timer_id, key(&cp));
    assert_eq!(key(&cp).starts_with("timer-v1-"), kind == STEP_TIMER);
    assert_eq!(submit(&db, &cp).await, RunStatus::Accepted);
    assert!(TimerStore::ack(&db, &claim).await.is_err());
    assert!(TimerStore::nack(&db, &claim, 0).await.is_err());
    assert!(db.schedule(claim.timer).await.is_err());
    let _ = owner(&db, &[kind])
        .resolve(
            RUN,
            cp.checkpoint_version,
            key(&cp),
            OrchestrationValue::text("late"),
            &CancellationHandle::new(),
        )
        .await;
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
    finish(&db, &cp, &[kind]).await;
}

fn payment() -> ExternalEvent {
    ExternalEvent {
        tenant_id: "tenant-a".into(),
        event_id: "payment-42".into(),
        event_type: "paid".into(),
        correlation_key: "order".into(),
        occurred_unix_ms: 1,
        source: "billing".into(),
        payload: OrchestrationValue::text("paid"),
    }
}
#[tokio::test]
async fn event_cancellation_releases_only_its_claim() {
    let Some((db, cp)) = setup(&[WAIT_EVENT]).await else {
        return;
    };
    let inbox = Inbox::new(db.clone(), 30000).unwrap();
    inbox.publish(payment()).await.unwrap();
    let ctx = &cp.active_nodes[0].context;
    let claim = inbox
        .claim_for_step(ctx, "paid", "order")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(submit(&db, &cp).await, RunStatus::Accepted);
    assert!(inbox.ack(&claim).await.is_err());
    assert!(inbox.claim_for_step(ctx, "paid", "order").await.is_err());
    assert_eq!(
        inbox.take("tenant-a", "paid", "order").await.unwrap(),
        Some(payment())
    );
    finish(&db, &cp, &[WAIT_EVENT]).await;
}

#[tokio::test]
async fn parallel_waits_recover_after_repeated_cancellation() {
    let kinds = [TIMER, WAIT_EVENT];
    let Some((db, cp)) = setup(&kinds).await else {
        return;
    };
    let (a, b) = tokio::join!(submit(&db, &cp), submit(&db, &cp));
    assert_eq!((a, b), (RunStatus::Accepted, RunStatus::Accepted));
    finish(&db, &cp, &kinds).await;
}

#[tokio::test]
async fn committed_receipt_wins_against_stale_cancel() {
    let Some((db, cp)) = setup(&[WAIT_EVENT]).await else {
        return;
    };
    let result = owner(&db, &[WAIT_EVENT])
        .resolve(
            RUN,
            cp.checkpoint_version,
            key(&cp),
            OrchestrationValue::text("paid"),
            &CancellationHandle::new(),
        )
        .await;
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    assert!(db
        .submit_control("orders", 1, cp.checkpoint_version, &parent_cancel())
        .await
        .is_err());
    assert_eq!(
        db.load(RUN).await.unwrap().unwrap().status,
        CheckpointStatus::Completed
    );
}

#[tokio::test]
async fn cancellation_does_not_resolve_an_unknown_payment() {
    let kinds = [WAIT_EVENT, "charge"];
    let Some((db, cp)) = setup(&kinds).await else {
        return;
    };
    reconcile_payment(&db, &cp).await;
}

#[tokio::test]
#[ignore = "run tools/orchestration_postgres_workflow.py with a synchronous standby"]
async fn recover_parallel_branches_after_promotion() {
    const SAVED: &str = "PARROT_TEST_WORKFLOW_HANDOFF";
    let waits = [TIMER, WAIT_EVENT];
    let mixed = [WAIT_EVENT, "charge"];
    if let Ok(payload) = std::env::var(SAVED) {
        let saved: [(String, RunCheckpoint); 2] = serde_json::from_str(&payload).unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        assert!(!sqlx::query_scalar::<_, bool>("SELECT pg_is_in_recovery()")
            .fetch_one(&pool)
            .await
            .unwrap());
        for (i, (application, cp)) in saved.into_iter().enumerate() {
            let ns = DurableNamespace::new(application, "runtime", "tenant-a", RUN);
            let db = PostgresAtomicDurableStore::new(pool.clone(), ns);
            assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
            assert_eq!(submit(&db, &cp).await, RunStatus::Accepted);
            if i == 0 {
                finish(&db, &cp, &waits).await;
            } else {
                reconcile_payment(&db, &cp).await;
            }
        }
        return;
    }
    let mut saved = Vec::new();
    for kinds in [&waits, &mixed] {
        let (db, cp) = setup(kinds).await.expect("isolated PostgreSQL required");
        assert_eq!(submit(&db, &cp).await, RunStatus::Accepted);
        saved.push((db.namespace().application_id.clone(), cp));
    }
    println!(
        "\nWORKFLOW_HANDOFF {}",
        serde_json::to_string(&saved).unwrap()
    );
}

async fn reconcile_payment(db: &PostgresAtomicDurableStore, cp: &RunCheckpoint) {
    let kinds = [WAIT_EVENT, "charge"];
    let stop = CancellationHandle::new();
    assert_eq!(submit(db, cp).await, RunStatus::Accepted);
    assert_eq!(
        owner(db, &kinds).recover_page(&stop).await.unwrap().len(),
        1
    );
    let middle = db.load(RUN).await.unwrap().unwrap();
    assert!(
        matches!(&middle.status,CheckpointStatus::Unknown{operation_id,..} if operation_id=="charge")
    );
    assert_eq!(submit(db, cp).await, RunStatus::Accepted);
    assert!(!middle
        .events
        .iter()
        .any(|e| e.kind == EventKind::RunCancelled));
    assert!(owner(db, &kinds)
        .recover_page(&stop)
        .await
        .unwrap()
        .is_empty());
    let result = owner(db, &kinds)
        .resolve(
            RUN,
            middle.checkpoint_version,
            "charge".into(),
            OrchestrationValue::text("paid"),
            &stop,
        )
        .await;
    assert!(
        matches!(result, RecoveryStatus::Runtime(RuntimeError::Cancelled(_))),
        "{result:?}"
    );
    assert_eq!(submit(db, cp).await, RunStatus::Cancelled);
    let done = db.load(RUN).await.unwrap().unwrap();
    assert_eq!(done.state.value, OrchestrationValue::text("paid"));
    assert_eq!(
        done.events
            .iter()
            .filter(|e| e.kind == EventKind::NodeCompleted)
            .count(),
        1
    );
}

#[tokio::test]
async fn expired_cancel_rolls_back_timer_and_inbox_mutations() {
    let kinds = [TIMER, WAIT_EVENT];
    let Some((db, cp)) = setup(&kinds).await else {
        return;
    };
    let timer = db
        .claim_due(i64::MAX as u64, "runner".into(), 30000)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let inbox = Inbox::new(db.clone(), 30000).unwrap();
    inbox.publish(payment()).await.unwrap();
    let ctx = &cp
        .active_nodes
        .iter()
        .find(|a| a.node.kind == WAIT_EVENT)
        .unwrap()
        .context;
    let claim = inbox
        .claim_for_step(ctx, "paid", "order")
        .await
        .unwrap()
        .unwrap();
    let mut expired = parent_cancel();
    expired.deadline_unix_ms = Some(1);
    assert!(matches!(
        db.submit_control("orders", 1, cp.checkpoint_version, &expired)
            .await,
        Err(DurableError::Conflict)
    ));
    TimerStore::nack(&db, &timer, 0).await.unwrap();
    inbox.nack(&claim).await.unwrap();
    assert_eq!(submit(&db, &cp).await, RunStatus::Accepted);
    finish(&db, &cp, &kinds).await;
}

#[tokio::test]
async fn damaged_receipt_surfaces_without_consuming_cancel() {
    let Some((db, cp)) = setup(&[WAIT_EVENT]).await else {
        return;
    };
    assert_eq!(submit(&db, &cp).await, RunStatus::Accepted);
    for sql in [
        "update orchestration_workflow_receipts set body='wrong' where application_id=$1",
        "delete from orchestration_workflow_receipts where application_id=$1",
    ] {
        assert_eq!(
            sqlx::query(sql)
                .bind(&db.namespace().application_id)
                .execute(db.pool())
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        let reports = owner(&db, &[WAIT_EVENT])
            .recover_page(&CancellationHandle::new())
            .await
            .unwrap();
        assert!(
            matches!(
                reports.as_slice(),
                [parrot_orchestration_durable::postgres::RecoveryReport {
                    status: RecoveryStatus::Runtime(RuntimeError::NodeFailed { .. }),
                    ..
                }]
            ),
            "{reports:?}"
        );
        assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
        assert_eq!(submit(&db, &cp).await, RunStatus::Accepted);
    }
}

#[tokio::test]
async fn cancel_and_event_race_has_one_winner() {
    let Some((db, cp)) = setup(&[WAIT_EVENT]).await else {
        return;
    };
    let resolver = owner(&db, &[WAIT_EVENT]);
    let stop = CancellationHandle::new();
    let command = parent_cancel();
    let (delivery, cancel) = tokio::join!(
        resolver.resolve(
            RUN,
            cp.checkpoint_version,
            key(&cp),
            OrchestrationValue::text("paid"),
            &stop
        ),
        db.submit_control("orders", 1, cp.checkpoint_version, &command)
    );
    match cancel {
        Ok(result) => {
            assert_eq!(result.status, RunStatus::Accepted);
            assert!(!matches!(delivery, RecoveryStatus::Completed(_)));
            finish(&db, &cp, &[WAIT_EVENT]).await;
        }
        Err(DurableError::Conflict) => {
            assert!(
                matches!(delivery, RecoveryStatus::Completed(_)),
                "{delivery:?}"
            );
            let done = db.load(RUN).await.unwrap().unwrap();
            assert_eq!(done.status, CheckpointStatus::Completed);
            assert_eq!(done.output, Some(OrchestrationValue::text("paid")));
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn accepted_cancel_fences_a_validated_but_uncommitted_delivery() {
    use std::time::Duration;
    struct Gate(
        tokio::sync::Notify,
        std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    );
    impl parrot_orchestration_runtime::OutboxProjection for Gate {
        fn project(
            &self,
            tenant: &str,
            e: &OrchestrationEvent,
        ) -> Result<Vec<OutboxRecord>, RuntimeError> {
            if e.kind != EventKind::NodeCompleted {
                return Ok(vec![]);
            }
            tokio::task::block_in_place(|| {
                self.0.notify_one();
                self.1
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(6))
                    .unwrap();
            });
            Ok(vec![OutboxRecord {
                tenant_id: tenant.into(),
                outbox_id: "deliver".into(),
                operation_id: "ship".into(),
                payload: OrchestrationValue::text("paid"),
                attempts: 0,
                delivered: false,
            }])
        }
    }
    let Some((db, cp)) = setup(&[WAIT_EVENT]).await else {
        return;
    };
    let (tx, rx) = std::sync::mpsc::channel();
    let gate = Arc::new(Gate(tokio::sync::Notify::new(), std::sync::Mutex::new(rx)));
    let resolver = projected(&db, &[WAIT_EVENT], Some(gate.clone()));
    let version = cp.checkpoint_version;
    let operation = key(&cp);
    let task = tokio::spawn(async move {
        resolver
            .resolve(
                RUN,
                version,
                operation,
                OrchestrationValue::text("paid"),
                &CancellationHandle::new(),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
        .await
        .unwrap();
    let admin = PostgresAtomicDurableStore::new(
        PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url().unwrap())
            .await
            .unwrap(),
        db.namespace().clone(),
    );
    assert_eq!(submit(&admin, &cp).await, RunStatus::Accepted);
    tx.send(()).unwrap();
    let delivery = task.await.unwrap();
    assert!(
        matches!(
            delivery,
            RecoveryStatus::Runtime(RuntimeError::NodeFailed { .. })
        ),
        "{delivery:?}"
    );
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
    assert!(OutboxStore::pending(&db, "tenant-a", 10)
        .await
        .unwrap()
        .is_empty());
    finish(&db, &cp, &[WAIT_EVENT]).await;
}
