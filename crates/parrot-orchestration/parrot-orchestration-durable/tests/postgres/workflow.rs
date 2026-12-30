use super::*;
#[path = "workflow/external.rs"]
mod external;
#[path = "workflow/wait_cancel.rs"]
mod wait_cancel;
use parrot_orchestration_core::{
    NodeContext, NodeOutcome, NodeSpec, SchemaDescriptor, SchemaKind, SchemaSource,
};
use parrot_orchestration_durable::postgres::{PostgresWorkflowStore as Workflow, WorkflowReceipt};
use parrot_orchestration_runtime::NodeExecutor;
use parrot_workflow_core::{
    activity::ActivityKey, compensation::*, CompensationEntry, CompensationStack,
    CompensationStateStore, HumanTaskDecision, HumanTaskStatus, HumanTaskStore, SubflowRecord,
    SubflowStatus, SubflowStore,
};
use parrot_workflow_runtime::HumanTaskNode;

async fn reopen(ns: DurableNamespace) -> Workflow {
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    Workflow::new(PostgresAtomicDurableStore::new(pool, ns)).unwrap()
}

fn context(ns: &DurableNamespace) -> NodeContext {
    NodeContext {
        application_id: ns.application_id.clone(),
        runtime_id: ns.runtime_id.clone(),
        tenant_id: ns.tenant_id.clone(),
        run_id: ns.run_id.clone(),
        flow_version: 1,
        step_id: "step".into(),
        node_id: "review".into(),
        attempt: 1,
        state: RunState::new(OrchestrationValue::Null),
        input: OrchestrationValue::text("order"),
        metadata: Default::default(),
        trace: Default::default(),
        capabilities: Default::default(),
        budget: Default::default(),
        deadline_unix_ms: None,
    }
}

fn review() -> NodeSpec {
    let schema = SchemaDescriptor {
        id: "text".into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Text,
    };
    NodeSpec {
        id: "review".into(),
        kind: parrot_workflow_core::HUMAN_TASK.into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema,
        config: OrchestrationValue::Map(BTreeMap::from([(
            "assignee".into(),
            OrchestrationValue::text("alice"),
        )])),
        execution: Default::default(),
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    }
}

fn human(store: Workflow) -> HumanTaskNode {
    HumanTaskNode {
        task_id: "approve".into(),
        store: Some(Arc::new(store)),
    }
}

#[tokio::test]
async fn approval_race_and_replay_require_the_original_scope_and_schema() {
    let Some(base) = store().await else { return };
    let ns = base.namespace().clone();
    let a = Workflow::new(base.clone()).unwrap();
    let b = reopen(ns.clone()).await;
    let ctx = context(&ns);
    let node = review();
    assert!(matches!(
        human(a.clone()).execute(&node, ctx.clone()).await.unwrap(),
        NodeOutcome::Waiting(_)
    ));
    let yes = HumanTaskDecision::Approve {
        output: OrchestrationValue::text("approved"),
    };
    let no = HumanTaskDecision::Reject {
        output: OrchestrationValue::text("denied"),
    };
    for (tenant, actor, version, decision) in [
        ("tenant-b", "alice", 0, yes.clone()),
        ("tenant-a", "bob", 0, yes.clone()),
        ("tenant-a", "alice", 1, yes.clone()),
        (
            "tenant-a",
            "alice",
            0,
            HumanTaskDecision::Approve {
                output: OrchestrationValue::Null,
            },
        ),
    ] {
        assert!(b
            .complete_once("approve", tenant, actor, version, decision, "op")
            .await
            .is_err());
    }
    assert!(a.approval_receipt("approve").await.unwrap().is_none());
    let (one, two) = tokio::join!(
        a.complete_once("approve", "tenant-a", "alice", 0, yes.clone(), "op1"),
        b.complete_once("approve", "tenant-a", "alice", 0, no.clone(), "op2")
    );
    assert_ne!(one.is_ok(), two.is_ok());
    let (decision, operation, task) = match one {
        Ok(t) => (yes, "op1", t),
        Err(_) => (no, "op2", two.unwrap()),
    };
    assert_eq!(task.version, 1);
    assert!(matches!(
        task.status,
        HumanTaskStatus::Approved | HumanTaskStatus::Rejected
    ));
    let c = reopen(ns.clone()).await;
    assert_eq!(
        c.complete_once(
            "approve",
            "tenant-a",
            "alice",
            0,
            decision.clone(),
            operation
        )
        .await
        .unwrap(),
        task
    );
    assert!(c
        .complete_once("approve", "tenant-a", "alice", 0, decision, "new")
        .await
        .is_err());
    assert!(
        matches!(c.approval_receipt("approve").await.unwrap(),Some(WorkflowReceipt::HumanTask{task:ref saved,..}) if saved.as_ref()==&task)
    );
    assert!(
        matches!(human(c.clone()).execute(&node,ctx.clone()).await.unwrap(),NodeOutcome::Completed{output,..} if Some(&output)==task.result.as_ref())
    );
    use parrot_orchestration_core::EventType;
    let events = base.read_feed("run-1", 0, 32).await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.event_type).collect::<Vec<_>>(),
        [EventType::HumanTaskCreated, EventType::HumanTaskCompleted]
    );
    assert_eq!(events[0].correlation_digest, events[1].correlation_digest);
    let mut changed = node.clone();
    changed.output_schema.version = 2;
    assert!(human(c.clone())
        .execute(&changed, ctx.clone())
        .await
        .is_err());
    let mut foreign = ctx.clone();
    foreign.application_id.push('2');
    assert!(human(c.clone()).execute(&node, foreign).await.is_err());
    let mut next_step = ctx.clone();
    next_step.step_id.push('2');
    assert!(human(c.clone()).execute(&node, next_step).await.is_err());
    let mut other = ns.clone();
    other.run_id = "other".into();
    let isolated = reopen(other).await;
    assert!(HumanTaskStore::get(&isolated, "approve")
        .await
        .unwrap()
        .is_none());
    let mut expired = ctx;
    expired.deadline_unix_ms = Some(1);
    let mut deadline = human(c.clone());
    deadline.task_id = "deadline".into();
    deadline.execute(&node, expired).await.unwrap();
    assert!(c
        .complete(
            "deadline",
            "tenant-a",
            "alice",
            0,
            HumanTaskDecision::Cancel
        )
        .await
        .is_err());
}

fn child() -> SubflowRecord {
    SubflowRecord {
        parent_run_id: "run-1".into(),
        parent_node_id: "order".into(),
        child_run_id: "run-1/subflow/order".into(),
        parent_budget_version: 12,
        status: SubflowStatus::Running,
        error: None,
        result: None,
        usage: None,
        child_steps: None,
    }
}

#[tokio::test]
async fn child_start_and_terminal_writes_serialize_across_pools() {
    let Some(base) = store().await else { return };
    let ns = base.namespace().clone();
    let a = Workflow::new(base).unwrap();
    let b = reopen(ns.clone()).await;
    let mut record = child();
    let (left, right) = tokio::join!(a.claim_start(child()), b.claim_start(child()));
    assert_ne!(left.unwrap().1, right.unwrap().1);
    let mut foreign = context(&ns);
    foreign.tenant_id = "other".into();
    assert!(b.validate_parent(&foreign).is_err());
    let mut bad = record.clone();
    bad.parent_budget_version += 1;
    assert!(b.claim_start(bad).await.is_err());
    record.status = SubflowStatus::Completed;
    assert!(a.update(record.clone()).await.is_err());
    record.result = Some(OrchestrationValue::text("confirmed"));
    record.usage = Some(Default::default());
    record.child_steps = Some(2);
    let mut other = record.clone();
    other.child_steps = Some(3);
    let (left, right) = tokio::join!(a.update(record.clone()), b.update(other.clone()));
    assert_ne!(left.is_ok(), right.is_ok());
    let expected = if left.is_ok() { record } else { other };
    let c = reopen(ns).await;
    assert_eq!(
        SubflowStore::get(&c, &expected.child_run_id).await.unwrap(),
        Some(expected.clone())
    );
    c.update(expected.clone()).await.unwrap();
    assert_eq!(c.claim_start(child()).await.unwrap(), (expected, false));
    assert!(c.update(child()).await.is_err());
}

fn scope(ns: &DurableNamespace) -> CompensationScope {
    CompensationScope {
        application_id: ns.application_id.clone(),
        runtime_id: ns.runtime_id.clone(),
        tenant_id: ns.tenant_id.clone(),
        run_id: ns.run_id.clone(),
        flow_version: 1,
        policy: CompensationFailurePolicy::Stop,
    }
}
fn entry(i: u64) -> CompensationEntry {
    CompensationEntry {
        source_activity_id: "order".into(),
        compensation_node_id: "refund".into(),
        completed_sequence: i,
        input: OrchestrationValue::Integer(i as i64),
    }
}
#[tokio::test]
async fn compensation_dispatch_is_unique_and_pending_receipts_are_fenced() {
    let Some(base) = store().await else { return };
    let ns = base.namespace().clone();
    let a = Workflow::new(base.clone()).unwrap();
    let b = reopen(ns.clone()).await;
    let s = scope(&ns);
    let mut key = ActivityKey {
        application_id: ns.application_id.clone(),
        runtime_id: "runtime".into(),
        tenant_id: "tenant-a".into(),
        run_id: "run-1".into(),
        activity_id: "order".into(),
        step_id: "first".into(),
        flow_version: 1,
    };
    a.register(key.clone(), entry(1)).await.unwrap();
    b.register(key.clone(), entry(1)).await.unwrap();
    assert!(b.register(key.clone(), entry(2)).await.is_err());
    key.tenant_id = "other".into();
    assert!(a.register(key, entry(2)).await.is_err());
    a.push("run-1", entry(2)).await.unwrap();
    let (x, y) = tokio::join!(a.claim(&s, true), b.claim(&s, true));
    let claim = match (x.unwrap().action, y.unwrap().action) {
        (CompensationAction::Dispatch(c), CompensationAction::Reconcile(r))
        | (CompensationAction::Reconcile(r), CompensationAction::Dispatch(c)) => {
            assert_eq!(c, r);
            c
        }
        pair => panic!("{pair:?}"),
    };
    assert_eq!(claim.entry, entry(2));
    assert!(a.clear("run-1").await.is_err());
    assert!(b.pop("run-1").await.is_err());
    a.record(
        &claim,
        CompensationReceipt::Pending {
            operation_id: "refund-2".into(),
            reason: "lost".into(),
        },
    )
    .await
    .unwrap();
    assert!(b
        .record(&claim, CompensationReceipt::Completed)
        .await
        .is_err());
    let c = reopen(ns).await;
    let CompensationAction::Reconcile(pending) = c.claim(&s, false).await.unwrap().action else {
        panic!()
    };
    assert_eq!(pending.pending.as_ref().unwrap().0, "refund-2");
    c.record(&pending, CompensationReceipt::Completed)
        .await
        .unwrap();
    let CompensationAction::Dispatch(next) = b.claim(&s, false).await.unwrap().action else {
        panic!()
    };
    assert_eq!(next.entry, entry(1));
    c.record(&next, CompensationReceipt::Completed)
        .await
        .unwrap();
    assert_eq!(
        a.claim(&s, false).await.unwrap().action,
        CompensationAction::Finished
    );
    let mut terminal = parrot_workflow_core::CompensationRunRecord {
        run_id: "run-1".into(),
        status: parrot_workflow_core::CompensationRunStatus::Completed,
        original_error: Some("order failed".into()),
        attempted: 2,
        failures: vec![],
        updated_unix_ms: 1,
    };
    a.save(terminal.clone()).await.unwrap();
    b.verify_terminal(&s, &terminal).await.unwrap();
    terminal.attempted = 1;
    assert!(c.save(terminal).await.is_err());
    use parrot_orchestration_core::EventType;
    let events = base.read_feed("run-1", 0, 32).await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.event_type).collect::<Vec<_>>(),
        [
            EventType::CompensationStarted,
            EventType::CompensationCompleted
        ]
    );
}

#[tokio::test]
async fn compensation_node_rejects_wrong_tenant_before_pending_or_proof() {
    use parrot_workflow_runtime::CompensationRunner;
    let Some(base) = store().await else { return };
    let ns = base.namespace().clone();
    let workflow = Workflow::new(base).unwrap();
    let mut ctx = context(&ns);
    ctx.tenant_id = "foreign".into();
    ctx.node_id = "order::compensate".into();
    ctx.input = OrchestrationValue::Map(BTreeMap::from([
        ("node_id".into(), OrchestrationValue::text("order")),
        ("message".into(), OrchestrationValue::text("failed")),
    ]));
    let mut node = review();
    node.kind = parrot_workflow_core::COMPENSATION.into();
    node.id = ctx.node_id.clone();
    node.config = OrchestrationValue::text("stop");
    let runner = CompensationRunner::new(
        Arc::new(workflow.clone()),
        Arc::new(human(workflow.clone())),
    );
    assert!(runner.execute(&node, ctx.clone()).await.is_err());
    assert!(runner
        .resolution_proof(&node, &ctx, "step:compensation-stack")
        .await
        .is_err());
    assert!(CompensationStateStore::get(&workflow, &ns.run_id)
        .await
        .unwrap()
        .is_none());
    ctx.tenant_id = ns.tenant_id.clone();
    assert!(matches!(
        runner.execute(&node, ctx).await.unwrap(),
        NodeOutcome::Failed(_)
    ));
    assert_eq!(
        CompensationStateStore::get(&workflow, &ns.run_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        parrot_workflow_core::CompensationRunStatus::Completed
    );
}

#[tokio::test]
async fn manual_compensation_reopens_with_original_failure_and_rejects_changed_projection() {
    let Some(base) = store().await else { return };
    let ns = base.namespace().clone();
    let mut s = scope(&ns);
    s.policy = CompensationFailurePolicy::ManualIntervention;
    let a = Workflow::new(base).unwrap();
    a.push(&ns.run_id, entry(1)).await.unwrap();
    let CompensationAction::Dispatch(claim) = a.claim(&s, true).await.unwrap().action else {
        panic!("expected first dispatch")
    };
    let reason = "review required".to_owned();
    a.record(&claim, CompensationReceipt::Failed(reason.clone()))
        .await
        .unwrap();
    let mut record = parrot_workflow_core::CompensationRunRecord {
        run_id: ns.run_id.clone(),
        status: parrot_workflow_core::CompensationRunStatus::ManualIntervention,
        original_error: Some("order failed".into()),
        attempted: 1,
        failures: vec![reason.clone()],
        updated_unix_ms: 1,
    };
    a.save(record.clone()).await.unwrap();
    drop(a);
    let b = reopen(ns).await;
    let mut retry = record.clone();
    retry.updated_unix_ms += 1;
    b.save(retry).await.unwrap();
    assert_eq!(
        CompensationStateStore::get(&b, &s.run_id)
            .await
            .unwrap()
            .as_ref(),
        Some(&record)
    );
    let failures = b.terminal_failures(&s, &record).await.unwrap();
    assert_eq!(
        failures,
        [CompensationFailure {
            compensation_node_id: "refund".into(),
            reason
        }]
    );
    record.failures[0].push_str(" changed");
    assert!(b.terminal_failures(&s, &record).await.is_err());
    assert!(b.save(record).await.is_err());
}

#[tokio::test]
async fn missing_approval_receipt_must_not_reopen_the_task() {
    let Some(base) = store().await else { return };
    let ns = base.namespace();
    let a = Workflow::new(base.clone()).unwrap();
    human(a.clone())
        .execute(&review(), context(ns))
        .await
        .unwrap();
    a.complete("approve", "tenant-a", "alice", 0, HumanTaskDecision::Cancel)
        .await
        .unwrap();
    let n = sqlx::query(
        "delete from orchestration_workflow_receipts where application_id=$1 and kind='approval'",
    )
    .bind(&ns.application_id)
    .execute(base.pool())
    .await
    .unwrap()
    .rows_affected();
    assert_eq!(n, 1);
    assert!(
        HumanTaskStore::get(&a, "approve").await.is_err(),
        "lost receipt exposed a pending approval"
    );
    assert!(a
        .complete(
            "approve",
            "tenant-a",
            "alice",
            0,
            HumanTaskDecision::Approve {
                output: OrchestrationValue::text("double")
            }
        )
        .await
        .is_err());
}

use parrot_orchestration_core::{BudgetSnapshot, FlowDefinition};
use parrot_orchestration_durable::postgres::{
    PostgresRunSupervisor, RecoveryStatus, SupervisorPolicy,
};
use parrot_orchestration_runtime::{
    CancellationHandle, InlineRuntime, NodeRegistry, ReplaceNode, RunContextOverrides, RuntimeError,
};
use parrot_workflow_core::{WorkflowDefinition, HUMAN_TASK, SUBFLOW};
use parrot_workflow_runtime::{SubflowNode, WorkflowRuntime};

fn flow(node: NodeSpec) -> FlowDefinition {
    FlowDefinition {
        id: "orders".into(),
        version: 1,
        input_schema: node.input_schema.clone(),
        state_schema: node.input_schema.clone(),
        output_schema: node.output_schema.clone(),
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    }
}

fn child_node(store: Workflow) -> SubflowNode {
    let mut node = review();
    node.kind = "work".into();
    let child = WorkflowRuntime::new(
        WorkflowDefinition {
            id: "orders".into(),
            version: 1,
            flow: flow(node.clone()),
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        },
        NodeRegistry::default().with_executor("work", Arc::new(ReplaceNode)),
    )
    .unwrap();
    SubflowNode::new(Arc::new(child)).with_relationship_store(Arc::new(store))
}

fn supervisor(db: &PostgresAtomicDurableStore, subflow: bool) -> PostgresRunSupervisor {
    supervisor_with_node(db, subflow, review())
}

fn supervisor_with_node(
    db: &PostgresAtomicDurableStore,
    subflow: bool,
    mut node: NodeSpec,
) -> PostgresRunSupervisor {
    let store = Workflow::new(db.clone()).unwrap();
    let registry = if subflow {
        node.id = "order".into();
        node.kind = SUBFLOW.into();
        NodeRegistry::default().with_executor(SUBFLOW, Arc::new(child_node(store)))
    } else {
        NodeRegistry::default().with_executor(HUMAN_TASK, Arc::new(human(store)))
    };
    let runtime = InlineRuntime::new(
        &db.namespace().application_id,
        "runtime",
        flow(node),
        registry,
    )
    .unwrap();
    PostgresRunSupervisor::new(
        db.pool().clone(),
        "tenant-a",
        runtime,
        SupervisorPolicy {
            owner: uuid::Uuid::new_v4().to_string(),
            lease_ms: 2000,
            poll_ms: 20,
            page_size: 5,
            parallel: false,
        },
    )
    .unwrap()
}

#[tokio::test]
async fn supervised_workflow_receipt_after_process_exit() {
    const CHILD: &str = "PARROT_WORKFLOW_RECEIPT_CHILD";
    if let Ok(application) = std::env::var(CHILD) {
        let ns = DurableNamespace::new(application, "runtime", "tenant-a", "run-1");
        let worker = reopen(ns.clone()).await;
        if std::env::var("RECEIPT_KIND").unwrap() == "subflow" {
            let mut record = SubflowStore::get(&worker, &child().child_run_id)
                .await
                .unwrap()
                .unwrap();
            record.status = SubflowStatus::Completed;
            record.result = Some(OrchestrationValue::text("confirmed"));
            record.usage = Some(Default::default());
            record.child_steps = Some(1);
            worker.update(record).await.unwrap();
        } else {
            worker
                .complete_once(
                    "approve",
                    "tenant-a",
                    "alice",
                    0,
                    HumanTaskDecision::Approve {
                        output: OrchestrationValue::text("confirmed"),
                    },
                    "op",
                )
                .await
                .unwrap();
        }
        worker.push("run-1", entry(42)).await.unwrap();
        assert!(matches!(
            worker.claim(&scope(&ns), true).await.unwrap().action,
            CompensationAction::Dispatch(_)
        ));
        std::process::exit(72)
    }

    for subflow in [false, true] {
        let Some(base) = store().await else { return };
        let ns = base.namespace().clone();
        let workflow = Workflow::new(base.clone()).unwrap();
        if subflow {
            let mut record = child();
            record.parent_budget_version = 0;
            workflow.claim_start(record).await.unwrap();
        }
        let mut owner = supervisor(&base, subflow);
        let stop = CancellationHandle::new();
        let started = owner
            .start(
                "run-1",
                OrchestrationValue::text("order"),
                BudgetSnapshot::new(20, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant-a".into(),
                    ..Default::default()
                },
                &CancellationHandle::new(),
                &stop,
            )
            .await;
        assert!(
            matches!(
                (&started, subflow),
                (RecoveryStatus::Runtime(RuntimeError::Waiting { .. }), false)
                    | (RecoveryStatus::Runtime(RuntimeError::Unknown { .. }), true)
            ),
            "{started:?}"
        );
        let cp = base.load("run-1").await.unwrap().unwrap();
        assert!(owner.recover_page(&stop).await.unwrap().is_empty());
        let operation = if subflow {
            child().child_run_id
        } else {
            "approve".into()
        };
        let forged = owner
            .resolve(
                "run-1",
                cp.checkpoint_version,
                operation,
                OrchestrationValue::text("forged"),
                &stop,
            )
            .await;
        assert!(matches!(forged, RecoveryStatus::Runtime(_)), "{forged:?}");
        assert_eq!(base.load("run-1").await.unwrap().unwrap(), cp);
        drop(owner);
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workflow::supervised_workflow_receipt_after_process_exit",
                "--nocapture",
            ])
            .env(CHILD, &ns.application_id)
            .env("RECEIPT_KIND", if subflow { "subflow" } else { "approval" })
            .status()
            .unwrap();
        assert_eq!(result.code(), Some(72));
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let next = PostgresAtomicDurableStore::new(pool, ns.clone());
        let recovered = Workflow::new(next.clone()).unwrap();
        assert!(
            matches!(recovered.claim(&scope(&ns),false).await.unwrap().action,CompensationAction::Reconcile(c) if c.entry==entry(42))
        );
        let mut successor = supervisor(&next, subflow);
        let reports = successor.recover_page(&stop).await.unwrap();
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(
            matches!(&reports[0].status,RecoveryStatus::Completed(r) if r.output==OrchestrationValue::text("confirmed")),
            "{reports:?}"
        );
        assert!(successor.recover_page(&stop).await.unwrap().is_empty());
        let restored = next.load("run-1").await.unwrap().unwrap();
        assert!(restored.completed);
        assert_eq!(restored.steps, if subflow { 2 } else { 1 });
        assert_eq!(restored.admission.unwrap().budget.consumed_bytes, 0);
    }
}

#[tokio::test]
async fn failed_child_metering_reopens_with_immutable_usage() {
    use parrot_orchestration_core::ResourceCost;
    use parrot_orchestration_runtime::{MemoryNode, ResolutionProof, ResolutionStop};
    let Some(base) = store().await else { return };
    let mut ctx = context(base.namespace());
    ctx.state.value = OrchestrationValue::text("pending");
    ctx.budget = BudgetSnapshot {
        max_external_calls: 5,
        max_bytes: 50,
        max_cost_micros: 100,
        ..BudgetSnapshot::new(10, 60_000)
    };
    let mut pay = review();
    pay.kind = "pay".into();
    for (k, v) in [("external_calls", 1), ("bytes", 10), ("cost_micros", 20)] {
        pay.metadata
            .insert(format!("parrot.budget.{k}"), OrchestrationValue::Integer(v));
    }
    let runtime = WorkflowRuntime::new(
        WorkflowDefinition {
            id: "orders".into(),
            version: 1,
            flow: flow(pay),
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        },
        NodeRegistry::default()
            .with_executor("pay", Arc::new(MemoryNode::new(|_| Err("declined".into())))),
    )
    .unwrap();
    let writer = SubflowNode::new(Arc::new(runtime))
        .with_relationship_store(Arc::new(Workflow::new(base.clone()).unwrap()));
    let mut spec = review();
    spec.kind = SUBFLOW.into();
    spec.config = OrchestrationValue::Null;
    let NodeOutcome::Failed(failure) = writer.execute(&spec, ctx.clone()).await.unwrap() else {
        panic!("child did not fail");
    };
    drop(writer);
    let id = format!("{}/subflow/{}", ctx.run_id, ctx.node_id);
    let reader = reopen(base.namespace().clone()).await;
    let recovered = child_node(reader.clone());
    let proof = recovered.resolution_proof(&spec, &ctx, &id).await.unwrap();
    let expected = ResourceCost {
        external_calls: 1,
        bytes: 10,
        cost_micros: 20,
    };
    assert!(matches!(proof, ResolutionProof::Stopped {
        cause: ResolutionStop::Failed(reason), metering: Some((used, 1))
    } if reason == failure.message && used == expected));
    let saved = SubflowStore::get(&reader, &id).await.unwrap().unwrap();
    let mut forged = saved.clone();
    forged.usage = Some(ResourceCost::default());
    assert!(reader.update(forged).await.is_err());
    assert_eq!(
        SubflowStore::get(&reader, &id).await.unwrap().unwrap(),
        saved
    );
    ctx.state.version += 1;
    assert!(recovered.resolution_proof(&spec, &ctx, &id).await.is_err());
}

#[tokio::test]
async fn interrupted_child_uses_only_the_bound_receipt() {
    let Some(base) = store().await else { return };
    let mut ctx = context(base.namespace());
    ctx.node_id = "order".into();
    ctx.state.version = 12;
    let store = Workflow::new(base.clone()).unwrap();
    let executor = child_node(store.clone());
    let mut spec = review();
    spec.id = "order".into();
    spec.kind = SUBFLOW.into();
    assert!(matches!(
        executor.recover_attempt(&spec, &ctx).await.unwrap(),
        Some(NodeOutcome::Unknown { .. })
    ));
    assert!(SubflowStore::get(&store, &child().child_run_id)
        .await
        .unwrap()
        .is_none());
    let mut saved = child();
    store.claim_start(saved.clone()).await.unwrap();
    saved.status = SubflowStatus::Completed;
    saved.result = Some(OrchestrationValue::text("settled"));
    store.update(saved).await.unwrap();
    let recovered = child_node(reopen(base.namespace().clone()).await);
    assert!(
        matches!(recovered.recover_attempt(&spec,&ctx).await.unwrap(),Some(NodeOutcome::Completed{output,..}) if output==OrchestrationValue::text("settled"))
    );
    ctx.state.version += 1;
    assert!(recovered.recover_attempt(&spec, &ctx).await.is_err());
}

#[tokio::test]
async fn duplicate_operation_rolls_back_and_cancelled_task_does_not_wake() {
    let Some(base) = store().await else { return };
    let ns = base.namespace();
    let a = Workflow::new(base.clone()).unwrap();
    let mut owner = supervisor(&base, false);
    let stop = CancellationHandle::new();
    let start = owner
        .start(
            "run-1",
            OrchestrationValue::text("order"),
            BudgetSnapshot::new(20, 60_000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &stop,
        )
        .await;
    assert!(matches!(
        start,
        RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
    ));
    a.complete_once(
        "approve",
        "tenant-a",
        "alice",
        0,
        HumanTaskDecision::Cancel,
        "op",
    )
    .await
    .unwrap();
    assert!(owner.recover_page(&stop).await.unwrap().is_empty());
    let mut second = human(a.clone());
    second.task_id = "second".into();
    second.execute(&review(), context(ns)).await.unwrap();
    assert!(a
        .complete_once(
            "second",
            "tenant-a",
            "alice",
            0,
            HumanTaskDecision::Cancel,
            "op"
        )
        .await
        .is_err());
    let b = reopen(ns.clone()).await;
    assert_eq!(
        HumanTaskStore::get(&b, "second")
            .await
            .unwrap()
            .unwrap()
            .version,
        0
    );
    assert!(b.approval_receipt("second").await.unwrap().is_none());
    b.complete_once(
        "second",
        "tenant-a",
        "alice",
        0,
        HumanTaskDecision::Cancel,
        "op2",
    )
    .await
    .unwrap();
}

fn independent(
    db: &PostgresAtomicDurableStore,
) -> (
    PostgresRunSupervisor,
    PostgresRunSupervisor,
    PostgresAtomicDurableStore,
) {
    independent_with(db, None)
}

fn independent_with(
    db: &PostgresAtomicDurableStore,
    executor: Option<Arc<dyn NodeExecutor>>,
) -> (
    PostgresRunSupervisor,
    PostgresRunSupervisor,
    PostgresAtomicDurableStore,
) {
    independent_with_policy(db, executor, None, None)
}

fn independent_with_policy(
    db: &PostgresAtomicDurableStore,
    executor: Option<Arc<dyn NodeExecutor>>,
    handler: Option<Arc<dyn NodeExecutor>>,
    policy: Option<parrot_workflow_core::SubflowFailurePolicy>,
) -> (
    PostgresRunSupervisor,
    PostgresRunSupervisor,
    PostgresAtomicDurableStore,
) {
    let ns = db.namespace();
    let mut child_ns = ns.clone();
    child_ns.run_id = child().child_run_id;
    let child_db = PostgresAtomicDurableStore::new(db.pool().clone(), child_ns);
    let executor =
        executor.unwrap_or_else(|| Arc::new(human(Workflow::new(child_db.clone()).unwrap())));
    let parent_store = Workflow::new(db.clone()).unwrap();
    let mut task = review();
    for (key, amount) in [("bytes", 7), ("external_calls", 1), ("cost_micros", 13)] {
        task.metadata.insert(
            format!("parrot.budget.{key}"),
            OrchestrationValue::Integer(amount),
        );
    }
    let mut child_flow = flow(task);
    child_flow.id = "approvals".into();
    let registry = || NodeRegistry::default().with_executor(HUMAN_TASK, executor.clone());
    let deployed = WorkflowRuntime::new(
        WorkflowDefinition {
            id: "approvals".into(),
            version: 1,
            flow: child_flow,
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        },
        registry(),
    )
    .unwrap();
    let child_runtime = InlineRuntime::new(
        &ns.application_id,
        "runtime",
        deployed.inline_runtime().flow().clone(),
        registry(),
    )
    .unwrap();
    let parent_node =
        SubflowNode::new(Arc::new(deployed)).with_independent_store(Arc::new(parent_store));
    let mut spec = review();
    spec.kind = SUBFLOW.into();
    spec.id = "order".into();
    let mut graph = flow(spec);
    let mut registry = NodeRegistry::default().with_executor(SUBFLOW, Arc::new(parent_node));
    let policy = if matches!(
        policy,
        Some(parrot_workflow_core::SubflowFailurePolicy::Compensate { .. })
    ) {
        registry = registry.with_executor(parrot_workflow_core::COMPENSATE_STACK, handler.unwrap());
        policy
    } else if let Some(handler) = handler {
        let mut fallback = review();
        fallback.id = "recover".into();
        fallback.kind = "catch".into();
        fallback.input_schema.kind = SchemaKind::Any;
        fallback.input_schema.id = "error".into();
        graph.nodes.push(fallback);
        registry = registry.with_executor("catch", handler);
        Some(parrot_workflow_core::SubflowFailurePolicy::Route {
            node_id: "recover".into(),
        })
    } else {
        policy
    };
    if let Some(policy) = policy {
        let definition = WorkflowDefinition {
            id: "orders".into(),
            version: 1,
            flow: graph,
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        }
        .with_subflow_failure_policy("order", policy)
        .unwrap();
        graph = definition.lower().unwrap();
    }
    let parent_runtime =
        InlineRuntime::new(&ns.application_id, "runtime", graph, registry).unwrap();
    let supervisor = |runtime| {
        PostgresRunSupervisor::new(
            db.pool().clone(),
            "tenant-a",
            runtime,
            SupervisorPolicy {
                owner: uuid::Uuid::new_v4().to_string(),
                lease_ms: 2000,
                poll_ms: 20,
                page_size: 10,
                parallel: false,
            },
        )
        .unwrap()
    };
    (
        supervisor(parent_runtime).for_run(&ns.run_id).unwrap(),
        supervisor(child_runtime),
        child_db,
    )
}

#[tokio::test]
async fn auto_compensation_recovers_pending_refund_without_reissue() {
    use parrot_orchestration_runtime::{MemoryNode, NodeError};
    use parrot_workflow_runtime::CompensationRunner;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[derive(Default)]
    struct Refund(AtomicUsize, AtomicUsize);
    #[async_trait::async_trait]
    impl NodeExecutor for Refund {
        async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
            assert_eq!(ctx.input, OrchestrationValue::Integer(1));
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(NodeOutcome::Unknown {
                operation_id: "refund-1".into(),
                reason: "missing acknowledgement".into(),
            })
        }
        async fn recover_attempt(
            &self,
            _: &NodeSpec,
            ctx: &NodeContext,
        ) -> Result<Option<NodeOutcome>, RuntimeError> {
            assert_eq!(ctx.step_id, "run-1:compensate:1");
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(Some(NodeOutcome::Completed {
                output: OrchestrationValue::Null,
                state_patch: None,
            }))
        }
    }
    let Some(db) = store().await else { return };
    let stack = Arc::new(Workflow::new(db.clone()).unwrap());
    stack.push("run-1", entry(1)).await.unwrap();
    let refund = Arc::new(Refund::default());
    let runner = || Arc::new(CompensationRunner::new(stack.clone(), refund.clone()));
    let deploy = || {
        independent_with_policy(
            &db,
            Some(Arc::new(MemoryNode::new(|_| Err("declined".into())))),
            Some(runner()),
            Some(parrot_workflow_core::SubflowFailurePolicy::Compensate {
                policy: CompensationFailurePolicy::Stop,
            }),
        )
    };
    let (mut parent, mut worker, _) = deploy();
    let stop = CancellationHandle::new();
    start_order(&parent, &stop).await;
    worker.recover_subflow_page(&stop).await.unwrap();
    let first = parent.recover_page(&stop).await.unwrap();
    let checkpoint = db.load("run-1").await.unwrap().unwrap();
    let CheckpointStatus::Unknown { operation_id, .. } = &checkpoint.status else {
        panic!("{first:?}")
    };
    let fake = parent
        .resolve(
            "run-1",
            checkpoint.checkpoint_version,
            operation_id.clone(),
            OrchestrationValue::text("success"),
            &stop,
        )
        .await;
    assert!(
        matches!(
            fake,
            RecoveryStatus::Runtime(RuntimeError::NodeFailed { .. })
        ),
        "{fake:?}"
    );
    assert!(parent.recover_page(&stop).await.unwrap().is_empty());
    let ctx = checkpoint.active_nodes[0].context.clone();
    let report = runner()
        .run("run-1", ctx, &stop, CompensationFailurePolicy::Stop)
        .await
        .unwrap();
    assert_eq!(report.attempted, 1);
    let saved = CompensationStateStore::get(stack.as_ref(), "run-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        saved.status,
        parrot_workflow_core::CompensationRunStatus::Completed
    );
    assert!(saved.original_error.unwrap().contains("declined"));
    let (mut next, _, _) = deploy();
    let result = next.recover_page(&stop).await.unwrap();
    assert_eq!(result.len(), 1);
    let done = db.load("run-1").await.unwrap().unwrap();
    assert!(
        matches!(&done.status,CheckpointStatus::Failed{error,..} if error.message.contains("declined")),
        "{result:?}"
    );
    assert!(next.recover_page(&stop).await.unwrap().is_empty());
    assert_eq!(refund.0.load(Ordering::SeqCst), 1);
    assert_eq!(refund.1.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn retry_child_restart_keeps_schedule() {
    retry_interruption(false).await
}
#[tokio::test]
async fn retry_child_cancel_during_backoff() {
    retry_interruption(true).await
}

async fn retry_interruption(cancel: bool) {
    use parrot_orchestration_runtime::MemoryNode;
    use parrot_workflow_core::{SubflowFailurePolicy, SubflowRetrySafety};
    use std::time::Duration;
    let Some(db) = store().await else { return };
    let deploy = || {
        independent_with_policy(
            &db,
            Some(Arc::new(MemoryNode::new(|_| Err("declined".into())))),
            None,
            Some(SubflowFailurePolicy::Retry {
                max_attempts: 2,
                backoff_ms: 1500,
                safety: SubflowRetrySafety::ReadOnly,
            }),
        )
    };
    let (mut owner, mut worker, _) = deploy();
    let stop = CancellationHandle::new();
    start_order(&owner, &stop).await;
    let child_record = worker
        .recover_subflow_page(&stop)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(child_record.status, SubflowStatus::Failed);
    let interrupt = async {
        loop {
            let cp = db.load("run-1").await.unwrap().unwrap();
            if cp.pending.contains_key("order::retry::2") {
                assert_eq!(cp.status, CheckpointStatus::InProgress);
                if cancel {
                    db.submit_control("orders", 1, cp.checkpoint_version, &parent_cancel())
                        .await
                        .unwrap();
                } else {
                    stop.cancel();
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let (page, ()) = tokio::join!(owner.recover_page(&stop), interrupt);
        page.unwrap();
    })
    .await
    .unwrap();
    drop(owner);
    let fresh = CancellationHandle::new();
    let (mut next, mut child_worker, _) = deploy();
    if cancel {
        let cp = db.load("run-1").await.unwrap().unwrap();
        assert_eq!(cp.status, CheckpointStatus::Cancelled);
        assert!(child_worker
            .recover_subflow_page(&fresh)
            .await
            .unwrap()
            .is_empty());
    } else {
        tokio::time::sleep(Duration::from_millis(2050)).await;
        let page = tokio::time::timeout(Duration::from_millis(1200), next.recover_page(&fresh))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.len(), 1);
        let cp = db.load("run-1").await.unwrap().unwrap();
        assert_eq!(
            cp.events
                .iter()
                .filter(|e| e.kind == EventKind::NodeRetryScheduled)
                .count(),
            1
        );
        assert!(
            matches!(cp.status, CheckpointStatus::Waiting { .. }),
            "{page:?}"
        );
        let page = child_worker.recover_subflow_page(&fresh).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].child_run_id, "run-1/subflow/order::retry::2");
        assert!(child_worker
            .recover_subflow_page(&fresh)
            .await
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn retry_child_success_skips_unused_attempts() {
    retry_child(0, false).await
}

#[tokio::test]
async fn retry_child_recovers_first_failure() {
    retry_child(1, false).await
}

#[tokio::test]
async fn retry_child_stops_at_limit() {
    retry_child(3, false).await
}

#[tokio::test]
async fn retry_child_unknown_never_starts_a_second_attempt() {
    retry_child(0, true).await
}

async fn retry_child(failures: usize, unknown: bool) {
    use parrot_workflow_core::{SubflowFailurePolicy, SubflowRetrySafety};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Work {
        calls: AtomicUsize,
        failures: usize,
        unknown: bool,
    }
    #[async_trait::async_trait]
    impl NodeExecutor for Work {
        async fn execute(
            &self,
            _: &NodeSpec,
            ctx: NodeContext,
        ) -> Result<NodeOutcome, parrot_orchestration_runtime::NodeError> {
            let i = self.calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(ctx.input, OrchestrationValue::text("order"));
            assert_eq!(
                ctx.metadata["parrot.workflow.retry.business_key"],
                OrchestrationValue::text("stable-order")
            );
            assert_eq!(
                ctx.metadata["parrot.workflow.retry.attempt"],
                OrchestrationValue::Integer((i + 1) as i64)
            );
            if self.unknown {
                return Ok(NodeOutcome::Unknown {
                    operation_id: "payment".into(),
                    reason: "lost".into(),
                });
            }
            if i < self.failures {
                return Err(parrot_orchestration_runtime::NodeError::Failed(
                    "declined".into(),
                ));
            }
            Ok(NodeOutcome::Completed {
                output: OrchestrationValue::text("done"),
                state_patch: None,
            })
        }
    }
    let Some(db) = store().await else { return };
    let work = Arc::new(Work {
        calls: AtomicUsize::default(),
        failures,
        unknown,
    });
    let deploy = || {
        independent_with_policy(
            &db,
            Some(work.clone()),
            None,
            Some(SubflowFailurePolicy::Retry {
                max_attempts: 3,
                backoff_ms: 25,
                safety: SubflowRetrySafety::Idempotent {
                    business_key: "stable-order".into(),
                },
            }),
        )
    };
    let stop = CancellationHandle::new();
    start_order(&deploy().0, &stop).await;
    let attempts = (failures + 1).min(3);
    for i in 1..=attempts {
        let (_, mut worker, _) = deploy();
        let mut children = worker.recover_subflow_page(&stop).await.unwrap();
        assert_eq!(children.len(), 1);
        let receipt = children.pop().unwrap();
        let id = if i == 1 {
            child().child_run_id
        } else {
            format!("{}::retry::{i}", child().child_run_id)
        };
        assert_eq!(receipt.child_run_id, id);
        let (mut parent, _, _) = deploy();
        if unknown {
            assert_eq!(receipt.status, SubflowStatus::Running);
            assert!(parent.recover_page(&stop).await.unwrap().is_empty());
            worker.drive_subflow("run-1", &id, &stop).await.unwrap();
            assert_eq!(work.calls.load(Ordering::SeqCst), 1);
            return;
        }
        let before = std::time::Instant::now();
        let result = parent.recover_page(&stop).await.unwrap();
        assert_eq!(result.len(), 1);
        if i < attempts {
            assert!(before.elapsed() >= std::time::Duration::from_millis(24));
            assert!(
                matches!(
                    result[0].status,
                    RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
                ),
                "{result:?}"
            );
        }
    }
    let cp = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(work.calls.load(Ordering::SeqCst), attempts);
    assert_eq!(cp.steps, 2 * attempts as u32);
    assert_eq!(
        cp.admission.as_ref().unwrap().budget.consumed_bytes,
        7 * attempts as u64
    );
    assert_eq!(
        cp.events
            .iter()
            .filter(|e| e.kind == EventKind::NodeRetryScheduled)
            .count(),
        attempts - 1
    );
    if failures == 3 {
        assert!(matches!(cp.status, CheckpointStatus::Failed { .. }));
    } else {
        assert_eq!(cp.output, Some(OrchestrationValue::text("done")));
    }
    assert!(deploy().0.recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn failure_route_is_recovered_from_a_child_receipt_once() {
    use parrot_orchestration_runtime::MemoryNode;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let Some(db) = store().await else { return };
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let handler = Arc::new(MemoryNode::new(move |ctx| {
        count.fetch_add(1, Ordering::SeqCst);
        let OrchestrationValue::Map(error) = ctx.input else {
            panic!("missing error")
        };
        assert_eq!(error["node_id"], OrchestrationValue::text("order"));
        assert!(
            matches!(&error["message"],OrchestrationValue::Text(message) if message.contains("denied"))
        );
        Ok(OrchestrationValue::text("handled"))
    }));
    let deploy = || {
        independent_with_policy(
            &db,
            Some(Arc::new(MemoryNode::new(|_| Err("denied".into())))),
            Some(handler.clone()),
            None,
        )
    };
    let (parent, worker, _) = deploy();
    let stop = CancellationHandle::new();
    start_order(&parent, &stop).await;
    let receipt = worker
        .drive_subflow("run-1", &child().child_run_id, &stop)
        .await
        .unwrap();
    assert_eq!(receipt.status, SubflowStatus::Failed);
    drop(parent);
    let (mut successor, _, _) = deploy();
    let result = successor.recover_page(&stop).await.unwrap();
    assert!(
        matches!(&result[0].status,RecoveryStatus::Completed(done) if done.output==OrchestrationValue::text("handled")),
        "{result:?}"
    );
    let cp = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(cp.steps, 3);
    assert_eq!(
        cp.events
            .iter()
            .filter(|e| e.kind == EventKind::NodeFailed)
            .count(),
        1
    );
    assert!(!cp
        .events
        .iter()
        .any(|e| e.kind == EventKind::NodeCompleted && e.node_id.as_deref() == Some("order")));
    assert!(successor.recover_page(&stop).await.unwrap().is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn mixed_cancel_approval_first_waits_for_payment_receipt() {
    mixed_cancel(false, false).await;
}

#[tokio::test]
async fn mixed_cancel_unknown_first_waits_for_payment_receipt() {
    mixed_cancel(true, false).await;
}

#[tokio::test]
async fn mixed_cancel_payment_receipt_before_approval_recovery() {
    mixed_cancel(true, true).await;
}

async fn mixed_cancel(payment_first: bool, reconcile_first: bool) {
    use parrot_orchestration_runtime::{NodeError, RunStatus};
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[derive(Default)]
    struct Payment(AtomicUsize);
    #[async_trait::async_trait]
    impl NodeExecutor for Payment {
        async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(NodeOutcome::Unknown {
                operation_id: "payment-42".into(),
                reason: "lost acknowledgement".into(),
            })
        }
        fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
            Some("payment-42".into())
        }
    }
    let Some(base) = store().await else { return };
    let tasks = Workflow::new(base.clone()).unwrap();
    let payment = Arc::new(Payment::default());
    let owner = || {
        let mut pay = review();
        pay.id = if payment_first { "a-pay" } else { "z-pay" }.into();
        pay.kind = "payment".into();
        let mut graph = flow(review());
        graph.nodes.insert(usize::from(!payment_first), pay);
        let rt = InlineRuntime::new(
            &base.namespace().application_id,
            "runtime",
            graph,
            NodeRegistry::default()
                .with_executor(HUMAN_TASK, Arc::new(human(tasks.clone())))
                .with_executor("payment", payment.clone()),
        )
        .unwrap();
        PostgresRunSupervisor::new(
            base.pool().clone(),
            "tenant-a",
            rt,
            SupervisorPolicy {
                owner: uuid::Uuid::new_v4().to_string(),
                lease_ms: 2000,
                poll_ms: 20,
                page_size: 10,
                parallel: true,
            },
        )
        .unwrap()
    };
    let stop = CancellationHandle::new();
    let mut budget = BudgetSnapshot::new(20, 60000);
    budget.max_concurrency = 2;
    let first = owner()
        .start(
            "run-1",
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
    let load = || base.load("run-1");
    let cp = load().await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), 2, "{first:?}");
    assert_eq!(
        matches!(cp.status, CheckpointStatus::Unknown { .. }),
        payment_first
    );
    let cmd = parent_cancel();
    let submit = || base.submit_control("orders", 1, cp.checkpoint_version, &cmd);
    let accepted = submit().await.unwrap();
    assert_eq!(accepted.status, RunStatus::Accepted);
    assert_eq!(
        HumanTaskStore::get(&tasks, "approve")
            .await
            .unwrap()
            .unwrap()
            .status,
        HumanTaskStatus::Cancelled
    );
    let reconcile = async |rev| {
        owner()
            .resolve(
                "run-1",
                rev,
                "payment-42".into(),
                OrchestrationValue::text("paid"),
                &stop,
            )
            .await
    };
    if reconcile_first {
        assert!(matches!(
            reconcile(cp.checkpoint_version).await,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ));
    } else {
        assert_eq!(owner().recover_page(&stop).await.unwrap().len(), 1);
    }
    let middle = load().await.unwrap().unwrap();
    assert_eq!(middle.active_nodes.len(), 1);
    assert!(!middle
        .events
        .iter()
        .any(|e| e.kind == EventKind::RunCancelled));
    assert_eq!(submit().await.unwrap(), accepted);
    if reconcile_first {
        assert_eq!(owner().recover_page(&stop).await.unwrap().len(), 1);
    } else {
        assert!(
            matches!(&middle.status,CheckpointStatus::Unknown{operation_id,..} if operation_id=="payment-42")
        );
        assert!(owner().recover_page(&stop).await.unwrap().is_empty());
        let result = reconcile(middle.checkpoint_version).await;
        assert!(
            matches!(result, RecoveryStatus::Runtime(RuntimeError::Cancelled(_))),
            "{result:?}"
        );
    }
    let done = load().await.unwrap().unwrap();
    assert_eq!(done.status, CheckpointStatus::Cancelled);
    assert_eq!(
        done.events
            .iter()
            .filter(|e| e.kind == EventKind::RunCancelled)
            .count(),
        1
    );
    assert_eq!(done.events.last().unwrap().kind, EventKind::RunCancelled);
    assert_eq!(done.state.value, OrchestrationValue::text("paid"));
    assert_eq!(payment.0.load(Ordering::SeqCst), 1);
    let receipt = submit().await.unwrap();
    assert_eq!(receipt.status, RunStatus::Cancelled);
    assert_eq!(receipt.checkpoint_version, done.checkpoint_version);
    assert!(owner().recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn cascade_racing_approval_keeps_the_committed_decision() {
    let Some(base) = store().await else { return };
    let (mut parent, worker, db) = independent(&base);
    let stop = CancellationHandle::new();
    let id = child().child_run_id;
    start_order(&parent, &stop).await;
    worker.drive_subflow("run-1", &id, &stop).await.unwrap();
    let tasks = reopen(db.namespace().clone()).await;
    let rev = base
        .load("run-1")
        .await
        .unwrap()
        .unwrap()
        .checkpoint_version;
    let cmd = parent_cancel();
    let (approval, cancellation) = tokio::join!(
        tasks.complete(
            "approve",
            "tenant-a",
            "alice",
            0,
            HumanTaskDecision::Approve {
                output: OrchestrationValue::text("paid")
            }
        ),
        base.submit_control("orders", 1, rev, &cmd)
    );
    cancellation.unwrap();
    let receipt = tasks.approval_receipt("approve").await.unwrap().unwrap();
    let child = worker.drive_subflow("run-1", &id, &stop).await.unwrap();
    assert_eq!(parent.recover_page(&stop).await.unwrap().len(), 1);
    let cp = base.load("run-1").await.unwrap().unwrap();
    if approval.is_ok() {
        assert!(matches!(receipt, WorkflowReceipt::HumanTask { .. }));
        assert_eq!(child.status, SubflowStatus::Completed);
        assert_eq!(cp.status, CheckpointStatus::Completed);
        assert_eq!(cp.output, Some(OrchestrationValue::text("paid")));
    } else {
        assert!(matches!(receipt, WorkflowReceipt::RunCancelledTask { .. }));
        assert_eq!(child.status, SubflowStatus::Cancelled);
        assert_eq!(cp.status, CheckpointStatus::Cancelled);
    }
    assert!(parent.recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn cascade_inflight_payment_requires_original_receipt() {
    use parrot_orchestration_runtime::{NodeError, RunStatus};
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[derive(Default)]
    struct Payment(tokio::sync::Notify, AtomicUsize);
    #[async_trait::async_trait]
    impl NodeExecutor for Payment {
        async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.notify_one();
            std::future::pending().await
        }
        fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
            Some("pay-77".into())
        }
    }
    let Some(base) = store().await else { return };
    let payment = Arc::new(Payment::default());
    let (mut parent, worker, db) = independent_with(&base, Some(payment.clone()));
    let stop = CancellationHandle::new();
    let id = child().child_run_id;
    start_order(&parent, &stop).await;
    let rev = base
        .load("run-1")
        .await
        .unwrap()
        .unwrap()
        .checkpoint_version;
    let cmd = parent_cancel();
    let submit = || base.submit_control("orders", 1, rev, &cmd);
    let cancel = async {
        payment.0.notified().await;
        assert_eq!(submit().await.unwrap().status, RunStatus::Accepted);
    };
    let dispatch = async { tokio::join!(worker.drive_subflow("run-1", &id, &stop), cancel) };
    let (child, _) = tokio::time::timeout(std::time::Duration::from_secs(5), dispatch)
        .await
        .unwrap();
    assert_eq!(child.unwrap().status, SubflowStatus::Running);
    let cp = db.load(&id).await.unwrap().unwrap();
    assert!(
        matches!(&cp.status,CheckpointStatus::Unknown{operation_id,..} if operation_id=="pay-77")
    );
    assert_eq!(submit().await.unwrap().status, RunStatus::Accepted);
    assert!(parent.recover_page(&stop).await.unwrap().is_empty());
    assert_eq!(
        worker
            .drive_subflow("run-1", &id, &stop)
            .await
            .unwrap()
            .status,
        SubflowStatus::Running
    );
    let paid = OrchestrationValue::text("paid");
    let result = worker
        .resolve(
            &id,
            cp.checkpoint_version,
            "pay-77".into(),
            paid.clone(),
            &stop,
        )
        .await;
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    let receipt = worker.drive_subflow("run-1", &id, &stop).await.unwrap();
    assert_eq!(receipt.result, Some(paid.clone()));
    let result = parent.recover_page(&stop).await.unwrap();
    assert!(matches!(&result[0].status,RecoveryStatus::Completed(done) if done.output==paid));
    assert_eq!(submit().await.unwrap().status, RunStatus::Completed);
    assert_eq!(payment.1.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cascade_before_child_start() {
    cascade(false, false).await;
}

#[tokio::test]
async fn cascade_during_child_approval() {
    cascade(true, false).await;
}

#[tokio::test]
async fn cascade_preserves_child_completion_after_lost_parent_receipt() {
    cascade(true, true).await;
}

fn parent_cancel() -> parrot_orchestration_runtime::CommandEnvelope {
    use parrot_orchestration_runtime::{CommandEnvelope, RunCommand};
    CommandEnvelope {
        command_id: "stop-order".into(),
        actor_id: "operator".into(),
        tenant_id: "tenant-a".into(),
        trace: Default::default(),
        deadline_unix_ms: None,
        command: RunCommand::Cancel {
            run_id: "run-1".into(),
            reason: "stop order".into(),
        },
    }
}

async fn start_order(parent: &PostgresRunSupervisor, stop: &CancellationHandle) {
    let started = parent
        .start(
            "run-1",
            OrchestrationValue::text("order"),
            BudgetSnapshot::new(20, 60000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            stop,
        )
        .await;
    assert!(
        matches!(
            started,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{started:?}"
    );
}

async fn cascade(start: bool, completed: bool) {
    use parrot_orchestration_runtime::RunStatus;
    let Some(base) = store().await else { return };
    let (parent, mut worker, child_db) = independent(&base);
    let stop = CancellationHandle::new();
    let id = child().child_run_id;
    start_order(&parent, &stop).await;
    let tasks = Workflow::new(child_db.clone()).unwrap();
    let approve = || {
        tasks.complete(
            "approve",
            "tenant-a",
            "alice",
            0,
            HumanTaskDecision::Approve {
                output: OrchestrationValue::text("released"),
            },
        )
    };
    if start {
        assert_eq!(
            worker
                .drive_subflow("run-1", &id, &stop)
                .await
                .unwrap()
                .status,
            SubflowStatus::Running
        );
        if completed {
            approve().await.unwrap();
            assert!(matches!(
                worker.recover_page(&stop).await.unwrap()[0].status,
                RecoveryStatus::Completed(_)
            ));
        }
    }
    let expected = base
        .load("run-1")
        .await
        .unwrap()
        .unwrap()
        .checkpoint_version;
    let cmd = parent_cancel();
    let mut wrong = cmd.clone();
    wrong.tenant_id = "other".into();
    assert!(base
        .submit_control("orders", 1, expected, &wrong)
        .await
        .is_err());
    assert!(base
        .submit_control("orders", 1, expected + 1, &cmd)
        .await
        .is_err());
    let submit = || base.submit_control("orders", 1, expected, &cmd);
    let accepted = submit().await.unwrap();
    assert_eq!(accepted.status, RunStatus::Accepted);
    assert_eq!(submit().await.unwrap(), accepted);
    drop(worker);
    drop(parent);
    let (mut successor, worker, _) = independent(&base);
    if !start {
        // A deployment without the original start identity cannot consume the command.
        let alien = worker
            .start(
                &id,
                OrchestrationValue::text("order"),
                BudgetSnapshot::new(20, 60000),
                RunContextOverrides {
                    tenant_id: "tenant-a".into(),
                    ..Default::default()
                },
                &CancellationHandle::new(),
                &stop,
            )
            .await;
        assert!(
            matches!(
                alien,
                RecoveryStatus::Runtime(_) | RecoveryStatus::Storage(_)
            ),
            "{alien:?}"
        );
        assert!(child_db.load(&id).await.unwrap().is_none());
    }
    let child = worker.drive_subflow("run-1", &id, &stop).await.unwrap();
    assert_eq!(
        child.status,
        if completed {
            SubflowStatus::Completed
        } else {
            SubflowStatus::Cancelled
        }
    );
    let task = HumanTaskStore::get(&tasks, "approve").await.unwrap();
    if !start {
        assert!(task.is_none());
    } else if !completed {
        assert_eq!(task.unwrap().status, HumanTaskStatus::Cancelled);
        assert!(approve().await.is_err());
    }
    let reports = successor.recover_page(&stop).await.unwrap();
    assert_eq!(reports.len(), 1, "{reports:?}");
    let cp = base.load("run-1").await.unwrap().unwrap();
    assert_eq!(
        cp.status,
        if completed {
            CheckpointStatus::Completed
        } else {
            CheckpointStatus::Cancelled
        }
    );
    let receipt = submit().await.unwrap();
    assert_eq!(
        receipt.status,
        if completed {
            RunStatus::Completed
        } else {
            RunStatus::Cancelled
        }
    );
    assert_eq!(receipt.checkpoint_version, cp.checkpoint_version);
    let budget = cp.admission.unwrap().budget;
    assert_eq!(budget.consumed_steps, if start { 2 } else { 1 });
    assert_eq!(budget.consumed_bytes, if start { 7 } else { 0 });
    assert!(successor.recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn independent_failed_child_returns_failure_to_waiting_parent() {
    check_terminal_child(false).await;
}

#[tokio::test]
async fn independent_cancelled_child_returns_cancellation_to_waiting_parent() {
    check_terminal_child(true).await;
}

async fn check_terminal_child(cancel: bool) {
    struct End(bool);
    #[async_trait::async_trait]
    impl NodeExecutor for End {
        async fn execute(
            &self,
            _: &NodeSpec,
            _: NodeContext,
        ) -> Result<NodeOutcome, parrot_orchestration_runtime::NodeError> {
            Ok(if self.0 {
                NodeOutcome::Cancelled
            } else {
                NodeOutcome::Failed(parrot_orchestration_core::NodeFailure {
                    code: "order".into(),
                    message: "rejected".into(),
                    retryable: false,
                })
            })
        }
    }
    let Some(base) = store().await else { return };
    let stop = CancellationHandle::new();
    let (parent, worker, _) = independent_with(&base, Some(Arc::new(End(cancel))));
    let input = OrchestrationValue::text("order");
    let started = parent
        .start(
            "run-1",
            input.clone(),
            BudgetSnapshot::new(20, 60000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &stop,
            &stop,
        )
        .await;
    assert!(
        matches!(
            started,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{started:?}"
    );
    let id = child().child_run_id;
    let record = worker.drive_subflow("run-1", &id, &stop).await.unwrap();
    assert_eq!(
        record.status,
        if cancel {
            SubflowStatus::Cancelled
        } else {
            SubflowStatus::Failed
        }
    );
    drop(parent);
    let (mut successor, _, _) = independent_with(&base, Some(Arc::new(End(cancel))));
    if cancel {
        // Earlier releases wrote terminal child receipts with resumable=false.
        let ns = base.namespace();
        let written = sqlx::query("update orchestration_workflow_receipts set resumable=false
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and kind='subflow' and object_id=$5")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
            .bind(&id).execute(base.pool()).await.unwrap();
        assert_eq!(written.rows_affected(), 1);
    }
    let waiting = base.load("run-1").await.unwrap().unwrap();
    let forged = successor
        .resolve(
            "run-1",
            waiting.checkpoint_version,
            id,
            OrchestrationValue::text("fake success"),
            &stop,
        )
        .await;
    assert!(
        matches!(
            forged,
            RecoveryStatus::Runtime(RuntimeError::NodeFailed { .. })
        ),
        "{forged:?}"
    );
    assert_eq!(base.load("run-1").await.unwrap().unwrap(), waiting);
    let reports = successor.recover_page(&stop).await.unwrap();
    assert_eq!(reports.len(), 1, "{reports:?}");
    let cp = base.load("run-1").await.unwrap().unwrap();
    let kind = if cancel {
        assert!(
            matches!(cp.status, CheckpointStatus::Cancelled),
            "{reports:?}"
        );
        EventKind::RunCancelled
    } else {
        assert!(
            matches!(&cp.status, CheckpointStatus::Failed {node_id, error} if node_id=="order" && error.message.contains("rejected")),
            "{reports:?}"
        );
        EventKind::NodeFailed
    };
    assert!(cp.output.is_none() && cp.active_nodes.is_empty());
    assert_eq!(cp.state.value, input);
    assert!(!cp.events.iter().any(|e| e.kind == EventKind::NodeCompleted));
    assert_eq!(cp.events.iter().filter(|e| e.kind == kind).count(), 1);
    let admission = cp.admission.unwrap();
    assert!(admission.child_reservations.is_empty());
    assert_eq!(admission.budget.consumed_steps, 2);
    assert_eq!(admission.budget.consumed_bytes, 7);
    assert_eq!(admission.budget.consumed_external_calls, 1);
    assert_eq!(admission.budget.consumed_cost_micros, 13);
    assert!(successor.recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn independent_approval_is_scheduled_once_and_settled_after_handoff() {
    let Some(base) = store().await else { return };
    let ns = base.namespace();
    let (mut parent, worker, child_db) = independent(&base);
    let id = child().child_run_id;
    let stop = CancellationHandle::new();
    let input = OrchestrationValue::text("order");
    let mut budget = BudgetSnapshot::new(20, 60000);
    budget.max_bytes = 100;
    budget.max_external_calls = 5;
    budget.max_cost_micros = 100;
    let started = parent
        .start(
            "run-1",
            input.clone(),
            budget,
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &stop,
        )
        .await;
    assert!(
        matches!(
            started,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{started:?}"
    );
    assert!(child_db.load(&id).await.unwrap().is_none());
    let (_, unrelated, _) = independent(&base);
    let mut unrelated = unrelated.for_run("other/subflow/order").unwrap();
    assert!(unrelated
        .recover_subflow_page(&stop)
        .await
        .unwrap()
        .is_empty());
    assert!(unrelated.drive_subflow("run-1", &id, &stop).await.is_err());
    assert!(child_db.load(&id).await.unwrap().is_none());
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let other = PostgresAtomicDurableStore::new(pool, ns.clone());
    let (_, mut successor, _) = independent(&other);
    assert!(parent.drive_subflow("run-1", &id, &stop).await.is_err());
    let (left, right) = tokio::join!(
        worker.drive_subflow("run-1", &id, &stop),
        successor.drive_subflow("run-1", &id, &stop)
    );
    assert_eq!(left.unwrap().status, SubflowStatus::Running);
    assert_eq!(right.unwrap().status, SubflowStatus::Running);
    assert!(parent.recover_page(&stop).await.unwrap().is_empty());
    let waiting = child_db.load(&id).await.unwrap().unwrap();
    assert!(
        matches!(waiting.status, CheckpointStatus::Waiting { .. }),
        "{waiting:?}"
    );
    let mut fake = SubflowStore::get(&Workflow::new(base.clone()).unwrap(), &id)
        .await
        .unwrap()
        .unwrap();
    fake.status = SubflowStatus::Completed;
    fake.result = Some(input.clone());
    assert!(Workflow::new(base.clone())
        .unwrap()
        .update(fake)
        .await
        .is_err());
    let approved = OrchestrationValue::text("released");
    Workflow::new(child_db.clone())
        .unwrap()
        .complete(
            "approve",
            "tenant-a",
            "alice",
            0,
            HumanTaskDecision::Approve {
                output: approved.clone(),
            },
        )
        .await
        .unwrap();
    // Finish the child, then lose the worker before the parent receipt is written.
    let results = successor.recover_page(&stop).await.unwrap();
    assert!(
        matches!(&results[0].status, RecoveryStatus::Completed(r) if r.output==approved),
        "{results:?}"
    );
    drop(successor);
    let (_, mut next, _) = independent(&base);
    let mut page = next.recover_subflow_page(&stop).await.unwrap();
    assert_eq!(page.len(), 1);
    let receipt = page.pop().unwrap();
    assert!(next.recover_subflow_page(&stop).await.unwrap().is_empty());
    assert_eq!(receipt.result, Some(approved.clone()));
    assert_eq!(receipt.child_steps, Some(1));
    assert_eq!(receipt.usage.as_ref().unwrap().bytes, 7);
    assert_eq!(
        next.drive_subflow("run-1", &id, &stop).await.unwrap(),
        receipt
    );
    let results = parent.recover_page(&stop).await.unwrap();
    assert_eq!(results.len(), 1);
    assert!(
        matches!(&results[0].status,RecoveryStatus::Completed(r) if r.output==approved),
        "{results:?}"
    );
    let done = base.load("run-1").await.unwrap().unwrap();
    let admission = done.admission.unwrap();
    assert!(admission.child_reservations.is_empty());
    assert_eq!(admission.budget.consumed_steps, 2);
    assert_eq!(admission.budget.consumed_bytes, 7);
    assert_eq!(admission.budget.consumed_cost_micros, 13);
    assert_eq!(admission.budget.consumed_external_calls, 1);
    assert!(parent.recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn independent_service_discovers_child_and_resumes_after_approval() {
    use tokio::time::{sleep, timeout, Duration};
    let Some(base) = store().await else { return };
    let (mut parent, mut worker, child_db) = independent(&base);
    worker = worker.for_run(&child_db.namespace().run_id).unwrap();
    let stop = CancellationHandle::new();
    let started = parent
        .start(
            "run-1",
            OrchestrationValue::text("order"),
            BudgetSnapshot::new(20, 60_000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &stop,
        )
        .await;
    assert!(
        matches!(
            started,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{started:?}"
    );
    let signal = stop.clone();
    let task = tokio::spawn(async move { worker.serve_subflows(&signal).await });
    let (send, mut reports) = tokio::sync::mpsc::channel(2);
    let signal = stop.clone();
    let controller = tokio::spawn(async move { parent.serve(&signal, send).await });
    let store = Workflow::new(child_db.clone()).unwrap();
    timeout(Duration::from_secs(5),async{
        while HumanTaskStore::get(&store,"approve").await.unwrap().is_none(){
            sleep(Duration::from_millis(10)).await;
        }
        store.complete_once("approve","tenant-a","alice",0,
            HumanTaskDecision::Approve{output:OrchestrationValue::text("approved")},"payment").await.unwrap();
        let report=reports.recv().await.unwrap();
        assert!(matches!(report.status,RecoveryStatus::Completed(ref r) if r.steps==2 && r.output==OrchestrationValue::text("approved")),"{report:?}");
    }).await.unwrap();
    stop.cancel();
    task.await.unwrap().unwrap();
    controller.await.unwrap().unwrap();
    assert!(
        child_db
            .load(&child().child_run_id)
            .await
            .unwrap()
            .unwrap()
            .completed
    );
}
