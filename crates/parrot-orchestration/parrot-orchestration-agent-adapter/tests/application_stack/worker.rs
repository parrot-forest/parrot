use super::*;
use parrot_orchestration_agent_adapter::AgentWorker;
use parrot_orchestration_durable::postgres::{
    DispatchPolicy, PostgresAtomicDurableStore, PostgresWorkerQueue,
};
use parrot_orchestration_runtime::{
    CheckpointStatus, CheckpointStore, DefaultExecutionDispatcher, DurableNamespace, InlineRuntime,
    NodeError, NodeRegistry, PolicyScope, WorkerQueue,
};

async fn queue(pool: PgPool, app: &str) -> PostgresWorkerQueue {
    PostgresWorkerQueue::open(
        pool,
        app,
        "runtime",
        DispatchPolicy {
            capacity: 8,
            // Keep renewal off the paused replication link during commit injection.
            lease_ms: if std::env::var_os("PARROT_TEST_INTERRUPT_COMMIT").is_some() {
                3_000
            } else {
                750
            },
            weights: Default::default(),
        },
    )
    .await
    .unwrap()
}

fn deployment(
    app: &str,
    db: Arc<PostgresAgentStore>,
    journal: Arc<dyn RunJournal>,
    runner: Arc<GraphRunner>,
    release: u8,
) -> Arc<AgentWorker> {
    Arc::new(
        AgentWorker::new(
            PolicyScope::new(app, "runtime", "merchant"),
            1,
            [release; 32],
            workflow_node("agent", ACTIVITY),
            AgentActivity::new(runner),
            journal,
            db,
        )
        .unwrap(),
    )
}

async fn worker(pool: PgPool, app: &str, crash: bool) {
    let db = store(app, "merchant").await;
    let journal: Arc<dyn RunJournal> = if crash {
        Arc::new(CrashAfterCommit(db.clone()))
    } else {
        db.clone()
    };
    let billing = if std::env::var("PARROT_TEST_HANDOFF_ROLE").as_deref() == Ok("owner-charge") {
        let opts = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
            .unwrap()
            .parse::<sqlx::postgres::PgConnectOptions>()
            .unwrap()
            .application_name("agent-billing");
        PgPool::connect_with(opts).await.unwrap()
    } else {
        pool.clone()
    };
    let runner = child_runner(Arc::new(Once(billing)));
    let deployed = deployment(app, db.clone(), journal, runner.clone(), 1);
    let old = deployment(app, db.clone(), db, runner, 2);
    let q = queue(pool, app).await;
    let descriptor = deployed.descriptor("worker", 1);
    let item = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Some(item) = q.poll(&descriptor, 1).await.unwrap().pop() {
                break item;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    if matches!(
        std::env::var("PARROT_TEST_HANDOFF_ROLE").as_deref(),
        Ok("owner" | "owner-journal" | "owner-charge")
    ) {
        println!("AGENT_CLAIM {}", serde_json::to_string(&item).unwrap());
        std::io::Write::flush(&mut std::io::stdout()).unwrap();
    }
    assert!(old.bind(&item).is_err());
    for field in 0..6 {
        let mut changed = item.clone();
        match field {
            0 => changed.context.tenant_id.push('x'),
            1 => changed.context.runtime_id.push('x'),
            2 => changed.context.application_id.push('x'),
            3 => changed.context.flow_version += 1,
            4 => changed.node.metadata.clear(),
            _ => changed.fencing_token = 0,
        }
        assert!(deployed.bind(&changed).is_err());
    }
    let result = q
        .execute_claim(
            "worker",
            &item,
            deployed.bind(&item).unwrap(),
            &DefaultExecutionDispatcher,
            &CancellationHandle::new(),
        )
        .await
        .unwrap();
    assert!(matches!(result.outcome, NodeOutcome::Completed { .. }));
}

struct ParentOnly;
#[async_trait]
impl AgentNodeExecutor for ParentOnly {
    async fn execute(
        &self,
        _: &AgentNodeDefinition,
        _: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        panic!("scheduler must never execute the Agent")
    }
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn process_receipt_and_crash_recovery_settle_once() {
    let pool = PgPool::connect_with(
        std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
            .unwrap()
            .parse::<sqlx::postgres::PgConnectOptions>()
            .unwrap()
            .application_name("agent-queue"),
    )
    .await
    .unwrap();
    if let Ok(app) = std::env::var("PARROT_WORKER_FIXTURE_APP") {
        worker(
            pool,
            &app,
            std::env::var_os("PARROT_WORKER_FIXTURE_CRASH").is_some(),
        )
        .await;
        return;
    }
    let role = std::env::var("PARROT_TEST_HANDOFF_ROLE").ok();
    let role = role.as_deref();
    let app_id = || std::env::var("PARROT_TEST_HANDOFF_APP").unwrap();
    if matches!(role, Some("owner" | "owner-journal" | "owner-charge")) {
        worker(pool, &app_id(), true).await;
        panic!("worker did not exit at the journal boundary");
    }
    prepare_charges(&pool).await;
    for crash in [false, true] {
        if role.is_some() && !crash {
            continue;
        }
        let app = if role.is_some() {
            app_id()
        } else {
            uuid::Uuid::new_v4().to_string()
        };
        let cp = Arc::new(PostgresAtomicDurableStore::new(
            pool.clone(),
            DurableNamespace::new(&app, "runtime", "merchant", "parent"),
        ));
        cp.migrate().await.unwrap();
        let db = store(&app, "merchant").await;
        let deployed = deployment(
            &app,
            db.clone(),
            db.clone(),
            child_runner(Arc::new(ParentOnly)),
            1,
        );
        let q = queue(pool.clone(), &app).await;
        let build = || {
            InlineRuntime::new(
                &app,
                "runtime",
                workflow_definition(vec![deployed.node().clone()], vec![]).flow,
                NodeRegistry::default().with_executor(ACTIVITY, deployed.remote(q.clone(), 5)),
            )
            .unwrap()
        };
        let cancel = CancellationHandle::new();
        let runtime = build();
        if role == Some("verify-pending") {
            let saved = cp.load("parent").await.unwrap().unwrap();
            let [active] = saved.active_nodes.as_slice() else {
                panic!("lost active child")
            };
            let op = format!("parent:{}", active.context.step_id);
            assert!(
                matches!(&saved.status, CheckpointStatus::Unknown { operation_id, .. } if operation_id == &op)
            );
            assert_eq!(
                saved.admission.as_ref().unwrap().child_reservations.len(),
                1
            );
            assert!(!runtime.has_ready_receipt(&saved).await.unwrap());
            for _ in 0..2 {
                assert!(runtime
                    .resume_ready_checkpoint(saved.clone(), &cancel, true, cp.clone(), None)
                    .await
                    .unwrap()
                    .is_none());
            }
            let id = format!("parent/agent/agent/{}", active.context.step_id);
            assert_eq!(
                db.restore(&id).await.unwrap().status,
                JournalStatus::Executing
            );
            assert_eq!(
                db.get(&id).await.unwrap().unwrap().status,
                ChildRunStatus::Running
            );
            assert_eq!(db.revision(&id).await.unwrap(), 0);
            assert_eq!(cp.load("parent").await.unwrap().unwrap(), saved);
            println!("AGENT_UNRESOLVED");
            return;
        }
        if matches!(role, Some("stale" | "stale-pending")) {
            use parrot_orchestration_runtime::{WorkItem, WorkResult};
            let mut line = String::new();
            std::io::stdin().read_line(&mut line).unwrap();
            let item: WorkItem = serde_json::from_str(&line).unwrap();
            deployed.bind(&item).unwrap();
            let saved = cp.load("parent").await.unwrap().unwrap();
            let pending = role == Some("stale-pending");
            assert_eq!(saved.completed, !pending);
            let result = WorkResult {
                work_id: item.work_id,
                run_id: item.run_id,
                expected_checkpoint_version: item.checkpoint_version,
                fencing_token: item.fencing_token,
                outcome: NodeOutcome::Cancelled,
                events: vec![],
                usage: Default::default(),
            };
            assert!(matches!(
                q.finish("worker", &result).await,
                Err(parrot_orchestration_runtime::WorkerError::StaleWorker)
            ));
            let id = format!("parent/agent/agent/{}", item.context.step_id);
            let mut late = db.get(&id).await.unwrap().unwrap();
            let expected = if pending {
                ChildRunStatus::Running
            } else {
                ChildRunStatus::Completed
            };
            assert_eq!(late.status, expected);
            late.status = ChildRunStatus::Cancelled;
            late.error = Some("late cancellation".into());
            late.result = None;
            assert!(db.update_if_revision(late, 0).await.is_err());
            assert_eq!(db.get(&id).await.unwrap().unwrap().status, expected);
            assert_eq!(cp.load("parent").await.unwrap().unwrap(), saved);
            println!("AGENT_STALE_REJECTED");
            return;
        }
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "postgres::worker::process_receipt_and_crash_recovery_settle_once",
                "--ignored",
                "--nocapture",
            ])
            .kill_on_drop(true)
            .env("PARROT_WORKER_FIXTURE_APP", &app);
        if crash {
            command.env("PARROT_WORKER_FIXTURE_CRASH", "1");
        }
        let parent = runtime.run_with_cancel_and_budget_context_and_checkpoint(
            "parent",
            OrchestrationValue::text("order"),
            &cancel,
            true,
            BudgetSnapshot {
                max_external_calls: 9,
                max_bytes: 250,
                max_cost_micros: 500,
                ..BudgetSnapshot::new(10, 5000)
            },
            RunContextOverrides {
                tenant_id: "merchant".into(),
                ..Default::default()
            },
            cp.clone(),
        );
        let output = if role == Some("scheduler") {
            println!("AGENT_SCHEDULER_READY");
            std::io::Write::flush(&mut std::io::stdout()).unwrap();
            let result = parent.await;
            assert!(
                matches!(result, Err(RuntimeError::Unknown { .. })),
                "{result:?}"
            );
            let saved = cp.load("parent").await.unwrap().unwrap();
            assert!(matches!(saved.status, CheckpointStatus::Unknown { .. }));
            assert_eq!(saved.admission.unwrap().child_reservations.len(), 1);
            println!("AGENT_PENDING");
            return;
        } else {
            let result = match role {
                None => {
                    let (result, status) = tokio::join!(parent, command.status());
                    assert_eq!(
                        status.unwrap().code(),
                        Some(if crash { 77 } else { 0 }),
                        "{result:?}"
                    );
                    Some(result)
                }
                Some("recover") => None,
                _ => panic!("unexpected agent handoff role"),
            };
            if !crash {
                result.unwrap().unwrap()
            } else {
                if let Some(result) = result {
                    assert!(
                        matches!(result, Err(RuntimeError::Unknown { .. })),
                        "{result:?}"
                    );
                }
                let saved = cp.load("parent").await.unwrap().unwrap();
                assert!(matches!(saved.status, CheckpointStatus::Unknown { .. }));
                let rt = build();
                let resumed = rt
                    .resume_ready_checkpoint(saved.clone(), &cancel, true, cp.clone(), None)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(rt
                    .resume_ready_checkpoint(saved, &cancel, true, cp.clone(), None)
                    .await
                    .is_err());
                resumed
            }
        };
        assert_eq!(output.output, OrchestrationValue::text("paid"));
        assert_eq!(output.steps, 2);
        let saved = cp.load("parent").await.unwrap().unwrap();
        assert!(saved.completed);
        let admission = saved.admission.unwrap();
        assert!(admission.child_reservations.is_empty());
        assert_eq!(admission.budget.consumed_external_calls, 2);
        assert_eq!(admission.budget.consumed_bytes, 32);
        assert_eq!(admission.budget.consumed_cost_micros, 123);
        let count: i64 = sqlx::query_scalar("select count(*) from agent_test_charges where app=$1")
            .bind(&app)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
        if role == Some("recover") {
            println!("AGENT_RECOVERED 1 2 32 123");
        }
    }
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn reject_invalid_scope_cancellation_deadline_and_permissions_before_dispatch() {
    let app = uuid::Uuid::new_v4().to_string();
    let db = store(&app, "merchant").await;
    let pool = PgPool::connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    PostgresAtomicDurableStore::new(
        pool.clone(),
        DurableNamespace::new(&app, "runtime", "merchant", "parent"),
    )
    .migrate()
    .await
    .unwrap();
    let q = queue(pool.clone(), &app).await;
    let runner = child_runner(Arc::new(ParentOnly));
    let mut node = workflow_node("agent", ACTIVITY);
    node.required_capabilities.names.insert("charge".into());
    let scoped = |tenant| {
        AgentWorker::new(
            PolicyScope::new(&app, "runtime", tenant),
            1,
            [1; 32],
            node.clone(),
            AgentActivity::new(runner.clone()),
            db.clone(),
            db.clone(),
        )
    };
    assert!(scoped("wrong").is_err());
    let deployment = Arc::new(scoped("merchant").unwrap());
    let executor = deployment.remote(q, 5);
    let n = deployment.node();
    let mut ctx = context(&app);
    let cancelled = CancellationHandle::new();
    cancelled.cancel();
    assert!(matches!(
        executor
            .execute_with_cancel(n, ctx.clone(), &cancelled)
            .await,
        Err(NodeError::Cancelled)
    ));
    assert!(matches!(
        executor.execute(n, ctx.clone()).await,
        Err(NodeError::NonRetryable(_))
    ));
    ctx.capabilities.names.insert("charge".into());
    ctx.deadline_unix_ms = Some(1);
    assert!(matches!(
        executor.execute(n, ctx).await.unwrap(),
        NodeOutcome::Unknown { .. }
    ));
    assert!(db.get("parent/agent/agent/one").await.unwrap().is_none());
    let count: i64 =
        sqlx::query_scalar("select count(*) from orchestration_work where application_id=$1")
            .bind(&app)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
}

struct VariableUsage;
#[async_trait]
impl AgentNodeExecutor for VariableUsage {
    async fn execute(
        &self,
        _: &AgentNodeDefinition,
        ctx: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        let AgentValue::Text(id) = &ctx.state.value else {
            panic!()
        };
        let n = match id.as_str() {
            "failed" => 5,
            "cancelled" => 6,
            _ => id.parse::<u64>().unwrap(),
        };
        parrot_agent_runtime::RunUsage::charge(parrot_agent_core::UsageTotals {
            calls: n,
            bytes: 5 * n,
            cost_micros: 11 * n,
            ..Default::default()
        })
        .unwrap();
        if id == "failed" {
            return Err(parrot_agent_runtime::RuntimeError::Node {
                node: "agent-node".into(),
                reason: "billed failure".into(),
            });
        }
        if id == "cancelled" {
            return Err(parrot_agent_runtime::RuntimeError::Cancelled(ctx.run_id));
        }
        Ok(NodeResult {
            output: ctx.state.value,
            events: vec![],
        })
    }
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn concurrent_receipts_are_isolated_and_queue_success_alone_is_unknown() {
    use parrot_orchestration_runtime::WorkResult;
    let app = uuid::Uuid::new_v4().to_string();
    let db = store(&app, "merchant").await;
    let pool = PgPool::connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let cp = Arc::new(PostgresAtomicDurableStore::new(
        pool.clone(),
        DurableNamespace::new(&app, "runtime", "merchant", ""),
    ));
    cp.migrate().await.unwrap();
    let q = queue(pool, &app).await;
    let deployed = deployment(
        &app,
        db.clone(),
        db,
        child_runner(Arc::new(VariableUsage)),
        1,
    );
    let rt = InlineRuntime::new(
        &app,
        "runtime",
        workflow_definition(vec![deployed.node().clone()], vec![]).flow,
        NodeRegistry::default().with_executor(ACTIVITY, deployed.remote(q.clone(), 5)),
    )
    .unwrap();
    let parent = |id: &'static str| {
        let cp = cp.clone();
        let rt = &rt;
        async move {
            let result = rt
                .run_with_cancel_and_budget_context_and_checkpoint(
                    id,
                    OrchestrationValue::text(id),
                    &CancellationHandle::new(),
                    true,
                    BudgetSnapshot {
                        max_external_calls: 9,
                        max_bytes: 250,
                        max_cost_micros: 500,
                        ..BudgetSnapshot::new(10, 5000)
                    },
                    RunContextOverrides {
                        tenant_id: "merchant".into(),
                        ..Default::default()
                    },
                    cp.clone(),
                )
                .await;
            let saved = cp.load(id).await.unwrap().unwrap();
            if id == "4" {
                // The child committed usage before a conflicting cancellation arrived.
                assert!(
                    matches!(result, Err(RuntimeError::Unknown { .. })),
                    "{result:?}"
                );
                assert!(matches!(saved.status, CheckpointStatus::Unknown { .. }));
                assert_eq!(
                    saved.admission.as_ref().unwrap().child_reservations.len(),
                    1
                );
                assert!(rt.has_ready_receipt(&saved).await.unwrap());
                let cancel = CancellationHandle::new();
                let recovered = rt
                    .resume_ready_checkpoint(saved.clone(), &cancel, true, cp.clone(), None)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(recovered.output, OrchestrationValue::text(id));
                assert!(rt
                    .resume_ready_checkpoint(saved, &cancel, true, cp.clone(), None)
                    .await
                    .is_err());
                let final_run = cp.load(id).await.unwrap().unwrap();
                assert!(final_run.completed);
                let admission = final_run.admission.unwrap();
                assert!(admission.child_reservations.is_empty());
                assert_eq!(admission.budget.consumed_external_calls, 4);
                assert_eq!(admission.budget.consumed_bytes, 20);
                assert_eq!(admission.budget.consumed_cost_micros, 44);
            } else if matches!(id, "failed" | "cancelled") {
                let n = if id == "failed" {
                    assert!(
                        matches!(result, Err(RuntimeError::NodeFailed { .. })),
                        "{result:?}"
                    );
                    5
                } else {
                    assert!(
                        matches!(result, Err(RuntimeError::Cancelled(_))),
                        "{result:?}"
                    );
                    6
                };
                let admission = saved.admission.unwrap();
                assert!(admission.child_reservations.is_empty());
                assert_eq!(saved.steps, 2);
                assert_eq!(admission.budget.consumed_external_calls, n as u32);
                assert_eq!(admission.budget.consumed_bytes, 5 * n);
                assert_eq!(admission.budget.consumed_cost_micros, 11 * n);
            } else if matches!(id, "missing" | "missing-cancel") {
                assert!(
                    matches!(result, Err(RuntimeError::Unknown { .. })),
                    "{result:?}"
                );
                assert!(!rt.has_ready_receipt(&saved).await.unwrap());
                assert!(matches!(saved.status, CheckpointStatus::Unknown { .. }));
                assert_eq!(saved.admission.unwrap().child_reservations.len(), 1);
            } else {
                assert_eq!(result.unwrap().output, OrchestrationValue::text(id));
                let n = id.parse::<u64>().unwrap();
                let budget = saved.admission.unwrap().budget;
                assert_eq!(budget.consumed_external_calls, n as u32);
                assert_eq!(budget.consumed_bytes, 5 * n);
                assert_eq!(budget.consumed_cost_micros, 11 * n);
            }
        }
    };
    let serve = async {
        let d = deployed.descriptor("worker", 7);
        for _ in 0..7 {
            let item = loop {
                if let Some(item) = q.poll(&d, 1).await.unwrap().pop() {
                    break item;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            if matches!(item.run_id.as_str(), "missing" | "missing-cancel" | "4") {
                if item.run_id == "4" {
                    let completed = deployed
                        .bind(&item)
                        .unwrap()
                        .execute(&item.node, item.context.clone())
                        .await
                        .unwrap();
                    assert!(matches!(completed, NodeOutcome::Completed { .. }));
                }
                let outcome = if item.run_id != "missing" {
                    NodeOutcome::Cancelled
                } else {
                    NodeOutcome::Completed {
                        output: OrchestrationValue::text("missing"),
                        state_patch: None,
                    }
                };
                q.finish(
                    "worker",
                    &WorkResult {
                        work_id: item.work_id,
                        run_id: item.run_id,
                        expected_checkpoint_version: item.checkpoint_version,
                        fencing_token: item.fencing_token,
                        outcome,
                        events: vec![],
                        usage: Default::default(),
                    },
                )
                .await
                .unwrap();
            } else {
                q.execute_claim(
                    "worker",
                    &item,
                    deployed.bind(&item).unwrap(),
                    &DefaultExecutionDispatcher,
                    &CancellationHandle::new(),
                )
                .await
                .unwrap();
            }
        }
    };
    tokio::join!(
        parent("2"),
        parent("3"),
        parent("4"),
        parent("missing"),
        parent("missing-cancel"),
        parent("failed"),
        parent("cancelled"),
        async {
            tokio::time::timeout(Duration::from_secs(5), serve)
                .await
                .unwrap();
        }
    );
}
