use super::*;
use parrot_orchestration_durable::postgres::{PostgresExternalEventInbox, PostgresWorkflowStore};
use parrot_orchestration_runtime::{CommandEnvelope, RunCommand, RunStatus};
use parrot_workflow_core::{SubflowStatus, WorkflowDefinition, SUBFLOW, TIMER, WAIT_EVENT};
use parrot_workflow_runtime::{SubflowNode, TimerNode, WaitEventNode, WorkflowRuntime};
const T: &str = "tenant-a";
const P: &str = "run-1";
const C: &str = "run-1/subflow/step";

fn graph(kind: &str) -> FlowDefinition {
    let schema = SchemaDescriptor::any("any").unwrap();
    let node = NodeSpec {
        id: "step".into(),
        kind: kind.into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        config: OrchestrationValue::Map(BTreeMap::from([
            ("event_type".into(), OrchestrationValue::text("paid")),
            ("correlation_key".into(), OrchestrationValue::text("order")),
            ("duration_ms".into(), OrchestrationValue::Integer(60000)),
        ])),
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: CapabilitySet::default().grant("work"),
        metadata: Default::default(),
    }
    .with_retry_policy(NodeRetryPolicy {
        effect: Some(if kind == WAIT_EVENT {
            SideEffectClass::ExternalRead
        } else {
            SideEffectClass::Idempotent
        }),
        ..Default::default()
    })
    .unwrap();
    FlowDefinition {
        id: if kind == SUBFLOW { "parent" } else { "child" }.into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    }
}

async fn deploy(
    db: &PostgresAtomicDurableStore,
    flow: FlowDefinition,
    executor: Arc<dyn NodeExecutor>,
    policy: CapabilityPolicy,
) -> PostgresRunSupervisor {
    let node = &flow.nodes[0];
    let mut catalog = DeploymentCatalog::default();
    catalog
        .register_executor(
            &node.kind,
            "1",
            NodeContract {
                implementation_id: node.kind.clone(),
                input_schema: node.input_schema.clone(),
                output_schema: node.output_schema.clone(),
                config_schema: node.input_schema.clone(),
                execution: ExecutionProfile::Inline,
                effect: node.retry_policy().unwrap().effect.unwrap(),
                required_capabilities: BTreeSet::from(["work".into()]),
            },
            executor,
        )
        .unwrap();
    catalog.register_flow(&flow).unwrap();
    let owner = flow.id.clone();
    let runtime = InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        flow,
        catalog.into_registry(),
    )
    .unwrap()
    .with_capabilities(CapabilitySet::scoped(policy).unwrap());
    PostgresRunSupervisor::production(db.pool().clone(), T, runtime, owner, config())
        .await
        .unwrap()
        .with_recovery_window(3)
        .unwrap()
        .for_run(&db.namespace().run_id)
        .unwrap()
}

struct Pair {
    db: PostgresAtomicDurableStore,
    child: PostgresAtomicDurableStore,
    parent: PostgresRunSupervisor,
    worker: PostgresRunSupervisor,
}

async fn pair(kind: &str) -> Option<Pair> {
    let db = store().await?;
    let mut grants = policy(T);
    grants.grants[0].delegation_depth = 1;
    grants.grants[0].operations = BTreeSet::from([kind.into(), SUBFLOW.into()]);
    PostgresCapabilityAuthority::new(db.pool().clone())
        .publish(&scope(&db, T), 0, Some(grants.clone()))
        .await
        .unwrap();
    let mut ns = db.namespace().clone();
    ns.run_id = C.into();
    let child = PostgresAtomicDurableStore::new(db.pool().clone(), ns);
    let executor: Arc<dyn NodeExecutor> = match kind {
        TIMER => Arc::new(TimerNode::default().with_timer_store(Arc::new(child.clone()))),
        _ => Arc::new(WaitEventNode {
            event_type: "paid".into(),
            correlation_key: "order".into(),
            inbox: Some(Arc::new(
                PostgresExternalEventInbox::new(child.clone(), 5000).unwrap(),
            )),
        }),
    };
    let workflow = WorkflowRuntime::new(
        WorkflowDefinition {
            id: "child".into(),
            version: 1,
            flow: graph(kind),
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        },
        NodeRegistry::default().with_executor(kind, executor.clone()),
    )
    .unwrap();
    let worker = deploy(
        &child,
        workflow.inline_runtime().flow().clone(),
        executor,
        grants.clone(),
    )
    .await;
    let parent_node = SubflowNode::new(Arc::new(workflow))
        .with_independent_store(Arc::new(PostgresWorkflowStore::new(db.clone()).unwrap()));
    let parent = deploy(&db, graph(SUBFLOW), Arc::new(parent_node), grants).await;
    let status = start(Arc::new(parent.clone()), T, P, 1).await;
    assert!(
        matches!(
            status,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{status:?}"
    );
    let current = worker
        .drive_subflow(P, C, &CancellationHandle::new())
        .await
        .unwrap();
    assert_eq!(current.status, SubflowStatus::Running, "{current:?}");
    let cp = child.load(C).await.unwrap().unwrap();
    assert!(
        matches!(cp.status, CheckpointStatus::Waiting { .. }),
        "{:?}",
        cp.status
    );
    Some(Pair {
        db,
        child,
        parent,
        worker,
    })
}

fn command() -> CommandEnvelope {
    CommandEnvelope {
        command_id: "stop-order".into(),
        tenant_id: T.into(),
        actor_id: "operator".into(),
        trace: Default::default(),
        deadline_unix_ms: None,
        command: RunCommand::Cancel {
            run_id: P.into(),
            reason: "withdrawn".into(),
        },
    }
}

async fn cancel(kind: &str) {
    let Some(mut pair) = pair(kind).await else {
        return;
    };
    let stop = CancellationHandle::new();
    let version = pair.db.load(P).await.unwrap().unwrap().checkpoint_version;
    let request = command();
    let submit = || pair.db.submit_control("parent", 1, version, &request);
    assert_eq!(submit().await.unwrap().status, RunStatus::Accepted);
    let reports = pair.worker.recover_subflow_page(&stop).await.unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].status, SubflowStatus::Cancelled);
    assert_eq!(reports[0].child_steps, Some(1));
    assert!(pair
        .worker
        .recover_subflow_page(&stop)
        .await
        .unwrap()
        .is_empty());
    let result = pair.parent.recover_page(&stop).await.unwrap();
    assert_eq!(result.len(), 1);
    let receipt = submit().await.unwrap();
    assert_eq!(receipt.status, RunStatus::Cancelled);
    for (db, id) in [(&pair.child, C), (&pair.db, P)] {
        let cp = db.load(id).await.unwrap().unwrap();
        assert_eq!(cp.status, CheckpointStatus::Cancelled);
        assert_eq!(
            cp.events
                .iter()
                .filter(|e| e.kind == EventKind::RunCancelled)
                .count(),
            1
        );
        if id == P {
            assert_eq!(receipt.event_sequence, cp.events.len() as u64);
        }
    }
}

#[tokio::test]
async fn event_child_receives_cancel_without_a_second_poller() {
    cancel(WAIT_EVENT).await;
}
#[tokio::test]
async fn timer_child_receives_cancel_without_a_second_poller() {
    cancel(TIMER).await;
}

async fn extend(db: &PostgresAtomicDurableStore, count: usize) {
    use sha2::{Digest, Sha256};
    let ns = db.namespace();
    let run = &ns.run_id;
    let mut cp = db.load(run).await.unwrap().unwrap();
    let offset = cp.events.len();
    for i in 0..count {
        let mut entry = event(run, &format!("{run}:audit:{i}"));
        entry.kind = EventKind::CommandSettled;
        cp.events.push(entry);
    }
    let mut tx = db.pool().begin().await.unwrap();
    sqlx::query(
        "insert into orchestration_events
        select $1,'runtime','tenant-a',$2,position-1+$3,item->>'event_id',item
        from jsonb_array_elements($4) with ordinality as items(item,position)",
    )
    .bind(&ns.application_id)
    .bind(run)
    .bind(offset as i64)
    .bind(serde_json::to_value(&cp.events[offset..]).unwrap())
    .execute(&mut *tx)
    .await
    .unwrap();
    let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&cp.events).unwrap()).into();
    sqlx::query(
        "update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{events}',$3)
        where application_id=$1 and run_id=$2",
    )
    .bind(&ns.application_id)
    .bind(run)
    .bind(serde_json::json!({"cursor_v1":cp.events.len(),"sha256":digest}))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn complete(pair: &Pair) {
    use parrot_orchestration_runtime::ActiveNodeOutcome;
    let cp = pair.child.load(C).await.unwrap().unwrap();
    let ActiveNodeOutcome::Waiting { wait } = &cp.active_nodes[0].outcome else {
        panic!()
    };
    let outcome = pair
        .worker
        .resolve(
            C,
            cp.checkpoint_version,
            wait.key.clone(),
            OrchestrationValue::text("paid"),
            &CancellationHandle::new(),
        )
        .await;
    assert!(
        matches!(outcome, RecoveryStatus::Completed(_)),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn archived_child_recovery_settles_long_parent_exactly_once() {
    let Some(mut pair) = pair(WAIT_EVENT).await else {
        return;
    };
    let stop = CancellationHandle::new();
    extend(&pair.db, 513).await;
    extend(&pair.child, 257).await;
    complete(&pair).await;
    let worker = pair.worker.clone();
    let mut archiver = worker.clone();
    #[cfg(unix)]
    let dir = tempfile::TempDir::new().unwrap();
    #[cfg(unix)]
    {
        use parrot_orchestration_durable::postgres::FileEventArchive;
        use parrot_orchestration_runtime::RetentionPolicy;
        let policy = RetentionPolicy {
            event_days: 7,
            checkpoint_days: 7,
            outbox_days: 7,
            unknown_days: 7,
            audit_days: 7,
            archive_uri: Some("archive://subflows".into()),
        };
        archiver = archiver
            .with_event_retention(
                policy,
                Arc::new(FileEventArchive::new("archive://subflows", dir.path()).unwrap()),
            )
            .await
            .unwrap();
    }
    sqlx::query("update orchestration_runs set updated_at=now()-interval '8 days' where application_id=$1 and run_id=$2")
        .bind(&pair.db.namespace().application_id).bind(C).execute(pair.db.pool()).await.unwrap();
    assert_eq!(archiver.archive_completed_page().await.unwrap().runs, 1);
    #[cfg(unix)]
    {
        archiver = archiver.with_payload_retention().unwrap();
        assert_eq!(
            archiver.archive_payloads_page().await.unwrap().checkpoints,
            1
        );
    }
    #[cfg(unix)]
    assert!(worker.drive_subflow(P, C, &stop).await.is_err());
    let (a, b) = tokio::join!(
        archiver.drive_subflow(P, C, &stop),
        archiver.drive_subflow(P, C, &stop)
    );
    let a = a.unwrap();
    assert_eq!(a, b.unwrap());
    assert_eq!(a.status, SubflowStatus::Completed);
    assert_eq!(a.child_steps, Some(1));
    let reports = pair.parent.recover_page(&stop).await.unwrap();
    assert_eq!(reports.len(), 1);
    assert!(
        matches!(reports[0].status, RecoveryStatus::Completed(_)),
        "{reports:?}"
    );
    let done = pair.db.load(P).await.unwrap().unwrap();
    assert_eq!(done.output, Some(OrchestrationValue::text("paid")));
    assert_eq!(done.steps, 2);
    assert_eq!(
        done.events
            .iter()
            .filter(|e| e.kind == EventKind::NodeCompleted)
            .count(),
        1
    );
    assert!(pair.parent.recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn corrupt_parent_or_child_blocks_terminal_receipt() {
    use parrot_workflow_core::SubflowStore;
    for run in [P, C] {
        let Some(mut pair) = pair(WAIT_EVENT).await else {
            return;
        };
        let stop = CancellationHandle::new();
        extend(&pair.db, 129).await;
        extend(&pair.child, 129).await;
        complete(&pair).await;
        assert_eq!(
            sqlx::query(
                "update orchestration_events set event=jsonb_set(event,'{payload}','null')
            where application_id=$1 and run_id=$2 and event_id=$3"
            )
            .bind(&pair.db.namespace().application_id)
            .bind(run)
            .bind(format!("{run}:audit:127"))
            .execute(pair.db.pool())
            .await
            .unwrap()
            .rows_affected(),
            1
        );
        assert!(matches!(
            pair.worker.drive_subflow(P, C, &stop).await,
            Err(DurableError::Conflict)
        ));
        let record = PostgresWorkflowStore::new(pair.db.clone())
            .unwrap()
            .get(C)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.status, SubflowStatus::Running);
        assert!(pair.parent.recover_page(&stop).await.unwrap().is_empty());
    }
}
