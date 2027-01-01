use super::*;
use parrot_orchestration_runtime::{CommandEnvelope, RunCommand, RunStatus};

fn request(id: &str, command: RunCommand) -> CommandEnvelope {
    CommandEnvelope {
        command_id: id.into(),
        actor_id: "operator".into(),
        tenant_id: "tenant-a".into(),
        trace: Default::default(),
        deadline_unix_ms: None,
        command,
    }
}

fn cancel() -> CommandEnvelope {
    request(
        "cancel",
        RunCommand::Cancel {
            run_id: "run-1".into(),
            reason: "shutdown".into(),
        },
    )
}

async fn remote(db: &PostgresAtomicDurableStore) -> PostgresAtomicDurableStore {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    PostgresAtomicDurableStore::new(pool, db.namespace().clone())
}

#[derive(Default)]
struct Transfer(tokio::sync::Notify, AtomicUsize);

#[async_trait::async_trait]
impl NodeExecutor for Transfer {
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.notify_one();
        std::future::pending().await
    }
    fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some("payment-17".into())
    }
}

#[tokio::test]
async fn remote_cancel_after_dispatch_keeps_unknown_and_command_identity() {
    let Some(db) = store().await else { return };
    let other = remote(&db).await;
    let payment = Arc::new(Transfer::default());
    let rt = with_executor(&db, payment.clone());
    let owner =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", rt.clone(), policy("writer"))
            .unwrap();
    let stop = CancellationHandle::new();
    let local = CancellationHandle::new();
    let run = owner.start(
        "run-1",
        OrchestrationValue::Null,
        BudgetSnapshot::new(5, 20000),
        context(),
        &local,
        &stop,
    );
    let cmd = cancel();
    let submit = async {
        payment.0.notified().await;
        let rev = db.load("run-1").await.unwrap().unwrap().checkpoint_version;
        for (ver, expected, bad) in [
            (2, rev, cmd.clone()),
            (1, rev + 1, cmd.clone()),
            (
                1,
                rev,
                CommandEnvelope {
                    tenant_id: "other".into(),
                    ..cmd.clone()
                },
            ),
            (
                1,
                rev,
                CommandEnvelope {
                    deadline_unix_ms: Some(1),
                    ..cmd.clone()
                },
            ),
        ] {
            assert!(matches!(
                other.submit_control("flow", ver, expected, &bad).await,
                Err(DurableError::Conflict)
            ));
        }
        let (a, b) = tokio::join!(
            other.submit_control("flow", 1, rev, &cmd),
            db.submit_control("flow", 1, rev, &cmd)
        );
        let receipts = [a.unwrap(), b.unwrap()];
        assert!(receipts.iter().any(|r| r.status == RunStatus::Accepted));
        for bad in [
            CommandEnvelope {
                actor_id: "impostor".into(),
                ..cmd.clone()
            },
            request(
                "cancel",
                RunCommand::Pause {
                    run_id: "run-1".into(),
                    reason: "wait".into(),
                },
            ),
        ] {
            assert!(matches!(
                other.submit_control("flow", 1, rev, &bad).await,
                Err(DurableError::Conflict)
            ));
        }
        rev
    };
    let (result, rev) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(run, submit) })
            .await
            .unwrap();
    assert!(
        matches!(result,RecoveryStatus::Runtime(RuntimeError::Unknown{ref operation_id,..}) if operation_id=="payment-17"),
        "{result:?}"
    );
    assert!(!local.is_cancelled());
    let cp = db.load("run-1").await.unwrap().unwrap();
    let receipt = other.submit_control("flow", 1, rev, &cmd).await.unwrap();
    assert_eq!(receipt.status, RunStatus::Unknown);
    assert_eq!(receipt.checkpoint_version, cp.checkpoint_version);
    assert_eq!(receipt.event_sequence, cp.events.len() as u64);
    let next =
        PostgresRunSupervisor::new(other.pool().clone(), "tenant-a", rt, policy("next")).unwrap();
    assert!(matches!(
        next.resolve(
            "run-1",
            cp.checkpoint_version,
            "payment-17".into(),
            OrchestrationValue::text("paid"),
            &stop
        )
        .await,
        RecoveryStatus::Completed(_)
    ));
    assert_eq!(
        other.submit_control("flow", 1, rev, &cmd).await.unwrap(),
        receipt
    );
    assert_eq!(payment.1.load(Ordering::SeqCst), 1);
}

async fn wait_for(db: &PostgresAtomicDurableStore, status: CheckpointStatus) -> RunCheckpoint {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if let Some(cp) = db.load("run-1").await.unwrap() {
                if cp.status == status {
                    return cp;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn deployment_change_cannot_consume_paused_resume_command() {
    use parrot_orchestration_core::{NodeRetryPolicy, SideEffectClass};
    use parrot_orchestration_runtime::{DeploymentCatalog, NodeContract, RuntimeError};
    let Some(db) = store().await else { return };
    let other = remote(&db).await;
    let build = |name: &str| {
        let mut flow = runtime(&db).flow().clone();
        flow.nodes[0] = flow.nodes[0]
            .clone()
            .with_retry_policy(NodeRetryPolicy {
                effect: Some(SideEffectClass::Pure),
                ..Default::default()
            })
            .unwrap();
        let mut catalog = DeploymentCatalog::default();
        catalog
            .register_executor(
                "work",
                "1",
                NodeContract {
                    implementation_id: name.into(),
                    input_schema: flow.input_schema.clone(),
                    output_schema: flow.output_schema.clone(),
                    config_schema: SchemaDescriptor::native("config", 1, SchemaKind::Null).unwrap(),
                    effect: SideEffectClass::Pure,
                    execution: ExecutionProfile::Inline,
                    required_capabilities: Default::default(),
                },
                Arc::new(ReplaceNode),
            )
            .unwrap();
        catalog.register_flow(&flow).unwrap();
        InlineRuntime::new(
            &db.namespace().application_id,
            "runtime",
            flow,
            catalog.into_registry(),
        )
        .unwrap()
    };
    let owner = PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        build("original"),
        policy("first"),
    )
    .unwrap();
    let local = CancellationHandle::new();
    local.pause();
    let stop = CancellationHandle::new();
    let run = owner.start(
        "run-1",
        OrchestrationValue::text("test"),
        BudgetSnapshot::new(10, 30000),
        context(),
        &local,
        &stop,
    );
    let (result, cp) = tokio::join!(run, async {
        let cp = wait_for(&other, CheckpointStatus::Paused).await;
        stop.cancel();
        cp
    });
    assert!(matches!(result, RecoveryStatus::Stopped));
    assert!(cp.admission.as_ref().unwrap().deployment_digest.is_some());
    let revision = cp.checkpoint_version;
    let cmd = request(
        "resume",
        RunCommand::Resume {
            run_id: "run-1".into(),
        },
    );
    let receipt = other
        .submit_control("flow", 1, revision, &cmd)
        .await
        .unwrap();
    let live = CancellationHandle::new();
    for (name, rt) in [
        ("changed", build("replacement")),
        ("unversioned", runtime(&db)),
        ("correct", build("original")),
    ] {
        tokio::time::sleep(Duration::from_millis(650)).await;
        let mut next =
            PostgresRunSupervisor::new(other.pool().clone(), "tenant-a", rt, policy(name)).unwrap();
        let reports = next.recover_page(&live).await.unwrap();
        assert_eq!(reports.len(), 1, "{name}");
        let after = db.load("run-1").await.unwrap().unwrap();
        if name == "correct" {
            assert!(
                matches!(reports[0].status, RecoveryStatus::Completed(_)),
                "{reports:?}"
            );
            assert!(after.completed);
            assert_eq!(after.steps, 1);
            assert_eq!(after.output, Some(OrchestrationValue::text("test")));
        } else {
            assert!(
                matches!(&reports[0].status,RecoveryStatus::Runtime(RuntimeError::InvalidInput(reason)) if reason.contains("deployment mismatch")),
                "{reports:?}"
            );
            assert_eq!(after, cp);
            assert_eq!(
                other
                    .submit_control("flow", 1, revision, &cmd)
                    .await
                    .unwrap(),
                receipt
            );
        }
    }
}

#[tokio::test]
async fn paused_handoff_only_wakes_for_durable_signal() {
    for cancelling in [false, true] {
        let Some(db) = store().await else { return };
        let other = remote(&db).await;
        let rt = runtime(&db);
        let owner =
            PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", rt.clone(), policy("first"))
                .unwrap();
        let mut next =
            PostgresRunSupervisor::new(other.pool().clone(), "tenant-a", rt, policy("second"))
                .unwrap();
        let stop = CancellationHandle::new();
        let local = CancellationHandle::new();
        local.pause();
        let run = owner.start(
            "run-1",
            OrchestrationValue::text("input"),
            BudgetSnapshot::new(10, 30000),
            context(),
            &local,
            &stop,
        );
        let freeze = async {
            let cp = wait_for(&other, CheckpointStatus::Paused).await;
            stop.cancel();
            cp
        };
        let (result, paused) = tokio::join!(run, freeze);
        assert!(matches!(result, RecoveryStatus::Stopped));
        tokio::time::sleep(Duration::from_millis(650)).await;
        let live = CancellationHandle::new();
        assert!(next.recover_page(&live).await.unwrap().is_empty());
        let cmd = if cancelling {
            cancel()
        } else {
            request(
                "resume",
                RunCommand::Resume {
                    run_id: "run-1".into(),
                },
            )
        };
        let rev = paused.checkpoint_version;
        let admitted = other.submit_control("flow", 1, rev, &cmd).await.unwrap();
        assert_eq!(admitted.status, RunStatus::Accepted);
        let mut late = paused.clone();
        late.status = CheckpointStatus::Cancelled;
        assert!(matches!(
            db.compare_and_set("run-1", rev, late).await,
            Err(DurableError::Fenced)
        ));
        assert_eq!(
            other.submit_control("flow", 1, rev, &cmd).await.unwrap(),
            admitted
        );
        let reports = next.recover_page(&live).await.unwrap();
        assert_eq!(reports.len(), 1);
        let cp = other.load("run-1").await.unwrap().unwrap();
        let receipt = other.submit_control("flow", 1, rev, &cmd).await.unwrap();
        assert!(
            receipt.checkpoint_version > rev && receipt.checkpoint_version <= cp.checkpoint_version
        );
        assert!(cp.fencing_token > paused.fencing_token);
        let resumed = cp
            .events
            .iter()
            .filter(|e| e.kind == EventKind::RunResumed)
            .count();
        if cancelling {
            assert_eq!(receipt.status, RunStatus::Cancelled);
            assert_eq!(cp.status, CheckpointStatus::Cancelled);
            assert_eq!(resumed, 0);
            assert_eq!(cp.steps, 0);
        } else {
            assert_eq!(receipt.status, RunStatus::Running);
            assert_eq!(cp.status, CheckpointStatus::Completed);
            assert_eq!(resumed, 1);
            assert_eq!(cp.steps, 1);
        }
        assert!(next.recover_page(&live).await.unwrap().is_empty());
    }
}

#[derive(Default)]
struct Gate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for Gate {
    async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(NodeOutcome::Completed {
            output: ctx.input,
            state_patch: None,
        })
    }
}

#[tokio::test]
async fn remote_pause_during_step_then_resume_live_owner() {
    use parrot_orchestration_core::{TransitionCondition, TransitionSpec};
    let Some(db) = store().await else { return };
    let other = remote(&db).await;
    let gate = Arc::new(Gate::default());
    let mut flow = runtime(&db).flow().clone();
    flow.nodes.push(NodeSpec {
        id: "second".into(),
        ..flow.nodes[0].clone()
    });
    flow.transitions.push(TransitionSpec {
        from: "step".into(),
        to: "second".into(),
        condition: TransitionCondition::Always,
    });
    let rt = InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", gate.clone()),
    )
    .unwrap();
    let owner =
        PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", rt, policy("first")).unwrap();
    let stop = CancellationHandle::new();
    let local = CancellationHandle::new();
    let run = owner.start(
        "run-1",
        OrchestrationValue::text("input"),
        BudgetSnapshot::new(10, 30000),
        context(),
        &local,
        &stop,
    );
    let drive = async {
        gate.entered.notified().await;
        let rev = other
            .load("run-1")
            .await
            .unwrap()
            .unwrap()
            .checkpoint_version;
        let pause = request(
            "pause",
            RunCommand::Pause {
                run_id: "run-1".into(),
                reason: "review".into(),
            },
        );
        assert_eq!(
            other
                .submit_control("flow", 1, rev, &pause)
                .await
                .unwrap()
                .status,
            RunStatus::Accepted
        );
        gate.release.notify_one();
        let paused = wait_for(&other, CheckpointStatus::Paused).await;
        assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
        let receipt = other.submit_control("flow", 1, rev, &pause).await.unwrap();
        assert_eq!(receipt.status, RunStatus::Paused);
        assert_eq!(receipt.checkpoint_version, paused.checkpoint_version);
        let resume = request(
            "resume",
            RunCommand::Resume {
                run_id: "run-1".into(),
            },
        );
        other
            .submit_control("flow", 1, paused.checkpoint_version, &resume)
            .await
            .unwrap();
        (resume, paused.checkpoint_version)
    };
    let (result, (resume, revision)) =
        tokio::time::timeout(Duration::from_secs(6), async { tokio::join!(run, drive) })
            .await
            .unwrap();
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    assert_eq!(gate.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        other
            .submit_control("flow", 1, revision, &resume)
            .await
            .unwrap()
            .status,
        RunStatus::Running
    );
}

#[tokio::test]
async fn cancelled_worker_checks_claim_and_heartbeat_after_controller_exit() {
    use super::super::worker::{descriptor, queue};
    use parrot_orchestration_durable::postgres::{PostgresQueueDispatcher, WorkRouting};
    use parrot_orchestration_runtime::{DefaultExecutionDispatcher, WorkerError, WorkerQueue};
    for (claimed, started) in [(false, false), (true, false), (true, true)] {
        let Some(db) = store().await else { return };
        let other = remote(&db).await;
        let payment = Arc::new(Transfer::default());
        let q = queue(&other, 750).await;
        let rt = with_executor(&db, payment.clone()).with_dispatcher(Arc::new(
            PostgresQueueDispatcher {
                queue: q.clone(),
                priority: 1,
                resource: "cpu".into(),
            },
        ));
        // This scenario observes a controller exit, not a lease expiry.
        // Keep database scheduling jitter out of the claim/stop ordering.
        let mut controller = policy("controller");
        controller.lease_ms = 3000;
        let owner =
            PostgresRunSupervisor::new(db.pool().clone(), "tenant-a", rt, controller).unwrap();
        let local = CancellationHandle::new();
        let stop = CancellationHandle::new();
        let run = owner.start(
            "run-1",
            OrchestrationValue::Null,
            BudgetSnapshot::new(10, 30000),
            context(),
            &local,
            &stop,
        );
        let claim = async {
            loop {
                if !claimed {
                    let waiting:bool=sqlx::query_scalar("select exists(select 1 from orchestration_work where application_id=$1 and run_id='run-1' and owner is null)")
                        .bind(&db.namespace().application_id).fetch_one(other.pool()).await.unwrap();
                    if waiting {
                        stop.cancel();
                        break None;
                    }
                } else if let Some(item) = q.poll(&descriptor("payer"), 1).await.unwrap().pop() {
                    stop.cancel();
                    break Some(item);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let (result, task) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(run, claim) })
                .await
                .unwrap();
        assert!(matches!(result, RecoveryStatus::Stopped), "{result:?}");
        let Some(task) = task else {
            let rev = db.load("run-1").await.unwrap().unwrap().checkpoint_version;
            other
                .submit_control("flow", 1, rev, &cancel())
                .await
                .unwrap();
            assert!(q.poll(&descriptor("payer"), 1).await.unwrap().is_empty());
            assert_eq!(payment.1.load(Ordering::SeqCst), 0);
            continue;
        };
        let execute = q.execute_claim(
            "payer",
            &task,
            payment.clone(),
            &DefaultExecutionDispatcher,
            &local,
        );
        let command = async {
            if started {
                payment.0.notified().await;
            }
            other
                .submit_control("flow", 1, task.checkpoint_version, &cancel())
                .await
                .unwrap()
        };
        let result = if started {
            tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(execute, command)
            })
            .await
            .unwrap()
            .0
        } else {
            command.await;
            execute.await
        };
        assert!(
            matches!(result, Err(WorkerError::StaleWorker)),
            "{result:?}"
        );
        assert_eq!(payment.1.load(Ordering::SeqCst), usize::from(started));
        let mut original = task.clone();
        original.fencing_token = 0;
        original.lease_expires_unix_ms = 0;
        let route = WorkRouting {
            resource: "cpu".into(),
            priority: 1,
            operation_id: Some("payment-17".into()),
        };
        q.enqueue(&original, &route).await.unwrap();
        original.work_id.push_str("-new");
        assert!(matches!(
            q.enqueue(&original, &route).await,
            Err(WorkerError::StaleWorker)
        ));
        if !started {
            assert!(matches!(
                q.nack(&task.work_id, task.fencing_token, "release".into())
                    .await,
                Err(WorkerError::Rejected(_))
            ));
            assert!(q.poll(&descriptor("second"), 1).await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn control_maintenance_cannot_deadlock_single_connection_owner() {
    struct Busy(sqlx::PgPool);
    #[async_trait::async_trait]
    impl NodeExecutor for Busy {
        async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
            let _connection = self.0.acquire().await.unwrap();
            tokio::time::sleep(Duration::from_millis(90)).await;
            Ok(NodeOutcome::Completed {
                output: ctx.input,
                state_patch: None,
            })
        }
    }
    let Some(db) = store().await else { return };
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let rt = with_executor(&db, Arc::new(Busy(pool.clone())));
    // Maintenance polls after 15 ms while Busy holds the only connection.
    // Allow the poll to finish under CI load, keeping the outer watchdog.
    let mut first = policy("first");
    first.lease_ms = 3000;
    let owner = PostgresRunSupervisor::new(pool, "tenant-a", rt, first).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        owner.start(
            "run-1",
            OrchestrationValue::Null,
            BudgetSnapshot::new(10, 30000),
            context(),
            &CancellationHandle::new(),
            &CancellationHandle::new(),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
}

#[tokio::test]
async fn exit_after_cancel_commit_recovers_on_another_process() {
    const CHILD: &str = "PARROT_CONTROL_CHILD_APP";
    if let Ok(app) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let db = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", "tenant-a", "run-1"),
        );
        let other = remote(&db).await;
        let writer = PostgresRunSupervisor::new(
            db.pool().clone(),
            "tenant-a",
            runtime(&db),
            policy("child"),
        )
        .unwrap();
        let signal = CancellationHandle::new();
        signal.pause();
        let stop = CancellationHandle::new();
        let run = writer.start(
            "run-1",
            OrchestrationValue::Null,
            BudgetSnapshot::new(10, 30000),
            context(),
            &signal,
            &stop,
        );
        let submit = async {
            let cp = wait_for(&other, CheckpointStatus::Paused).await;
            let response = other
                .submit_control("flow", 1, cp.checkpoint_version, &cancel())
                .await
                .unwrap();
            assert_eq!(response.status, RunStatus::Accepted);
            std::process::exit(79);
        };
        tokio::select! {result=run=>panic!("unexpected {result:?}"),_=submit=>unreachable!()}
    }
    let Some(db) = store().await else { return };
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "supervisor::control::exit_after_cancel_commit_recovers_on_another_process",
            "--nocapture",
        ])
        .env(CHILD, &db.namespace().application_id)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(79),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let paused = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(paused.status, CheckpointStatus::Paused);
    let mut next = PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        runtime(&db),
        policy("parent"),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(650)).await;
    let page = next.recover_page(&CancellationHandle::new()).await.unwrap();
    assert_eq!(page.len(), 1);
    let receipt = db
        .submit_control("flow", 1, paused.checkpoint_version, &cancel())
        .await
        .unwrap();
    let final_cp = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(receipt.status, RunStatus::Cancelled);
    assert_eq!(receipt.checkpoint_version, final_cp.checkpoint_version);
    assert_eq!(final_cp.steps, 0);
    assert_eq!(final_cp.status, CheckpointStatus::Cancelled);
    assert!(final_cp.fencing_token > paused.fencing_token);
}
