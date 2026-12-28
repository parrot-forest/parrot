//! File-backed application commands exercised through the public control plane.
use parrot_orchestration_core::{
    BudgetSnapshot, FlowDefinition, NodeSpec, OrchestrationValue as Value, SchemaDescriptor,
    SchemaKind, SchemaSource,
};
use parrot_orchestration_durable::{
    FileCheckpointStore, FileCompensationStack, FileExternalEventInbox, FileHumanTaskStore,
    FileTimerStore,
};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, CommandEnvelope, ExternalEvent, HumanTaskDecision,
    MemoryControlPlane, OrchestrationControlPlane, ReplaceNode, RunCommand, RunContextOverrides,
    RunStatus, RuntimeError,
};
use parrot_workflow_core::{HumanTaskStore, WorkflowDefinition, HUMAN_TASK, WAIT_EVENT};
use parrot_workflow_runtime::{workflow_registry_with_durable_stores, WorkflowRuntime};
use std::{collections::BTreeMap, path::Path, sync::Arc};

fn workflow(root: &Path, kind: &str) -> WorkflowRuntime {
    let schema = SchemaDescriptor {
        id: "text".into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Text,
    };
    let node = NodeSpec {
        id: "input".into(),
        kind: kind.into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        config: Value::Map(BTreeMap::from([
            ("event_type".into(), Value::text("paid")),
            ("correlation_key".into(), Value::text("same-key")),
            ("task_id".into(), Value::text("review")),
            ("assignee".into(), Value::text("alice")),
        ])),
        execution: parrot_orchestration_core::ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    };
    let flow = FlowDefinition {
        id: "orders".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    };
    WorkflowRuntime::new(
        WorkflowDefinition {
            id: flow.id.clone(),
            version: 1,
            flow,
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        },
        workflow_registry_with_durable_stores(
            Arc::new(ReplaceNode),
            Arc::new(FileTimerStore::new(root)),
            Arc::new(FileExternalEventInbox::new(root)),
            Arc::new(FileHumanTaskStore::new(root)),
            Arc::new(FileCompensationStack::new(root)),
        ),
    )
    .unwrap()
}

fn control(root: &Path, kind: &str) -> MemoryControlPlane {
    MemoryControlPlane::new(workflow(root, kind).inline_runtime().clone())
        .with_checkpoint_store(Arc::new(FileCheckpointStore::new(root)))
}

fn command(id: &str, command: RunCommand) -> CommandEnvelope {
    CommandEnvelope {
        command_id: id.into(),
        actor_id: "alice".into(),
        tenant_id: "tenant".into(),
        trace: Default::default(),
        deadline_unix_ms: None,
        command,
    }
}

async fn wait(root: &Path, kind: &str, run: &str) -> String {
    let result = workflow(root, kind)
        .run_with_cancel_and_budget_context_and_checkpoint(
            run,
            Value::text("open"),
            &CancellationHandle::new(),
            BudgetSnapshot::new(10, 60_000),
            RunContextOverrides {
                tenant_id: "tenant".into(),
                ..Default::default()
            },
            Arc::new(FileCheckpointStore::new(root)),
        )
        .await;
    match result {
        Err(RuntimeError::Waiting { wait, .. }) => wait.key,
        other => panic!("unexpected result: {other:?}"),
    }
}

fn resolve(run: &str, op: &str, value: &str) -> CommandEnvelope {
    command(
        &format!("{run}-{value}"),
        RunCommand::Resolve {
            run_id: run.into(),
            operation_id: op.into(),
            idempotency_key: format!("{run}-{value}"),
            output: Value::text(value),
        },
    )
}

#[tokio::test]
async fn file_task_rejects_bypass_and_only_one_controller_can_commit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let op = wait(root, HUMAN_TASK, "order").await;
    let first = control(root, HUMAN_TASK);
    let second = control(root, HUMAN_TASK);
    let approve = command(
        "approve",
        RunCommand::CompleteHumanTask {
            task_id: "review".into(),
            decision: HumanTaskDecision::Approve {
                output: Value::text("approved"),
            },
        },
    );
    assert!(first
        .submit(resolve("order", &op, "approved"))
        .await
        .is_err());
    let mut other = approve.clone();
    other.tenant_id = "foreign".into();
    assert!(first.submit(other).await.is_err());
    let mut wrong = approve.clone();
    wrong.actor_id = "bob".into();
    assert!(first.submit(wrong).await.is_err());
    for (version, output) in [(1, Value::text("approved")), (0, Value::Null)] {
        assert!(first
            .submit(command(
                "invalid",
                RunCommand::CompleteHumanTaskAtVersion {
                    run_id: "order".into(),
                    task_id: "review".into(),
                    expected_version: version,
                    decision: HumanTaskDecision::Approve { output },
                }
            ))
            .await
            .is_err());
    }
    let reject = command(
        "reject",
        RunCommand::CompleteHumanTaskAtVersion {
            run_id: "order".into(),
            task_id: "review".into(),
            expected_version: 0,
            decision: HumanTaskDecision::Reject {
                output: Value::text("rejected"),
            },
        },
    );
    let (a, b) = tokio::join!(first.submit(approve.clone()), second.submit(reject.clone()));
    assert_ne!(a.is_ok(), b.is_ok(), "{a:?} {b:?}");
    let (controller, winner, result, valid, invalid) = if let Ok(a) = a {
        (first, approve, a, "approved", "rejected")
    } else {
        (second, reject, b.unwrap(), "rejected", "approved")
    };
    assert_eq!(result.status, RunStatus::Waiting);
    assert!(result.checkpoint_version > 0);
    assert_eq!(controller.submit(winner).await.unwrap(), result);
    let record = FileHumanTaskStore::new(root)
        .get("review")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.version, 1);
    assert_eq!(record.result, Some(Value::text(valid)));
    let fresh = control(root, HUMAN_TASK);
    assert!(fresh.submit(resolve("order", &op, invalid)).await.is_err());
    assert_eq!(
        fresh
            .submit(resolve("order", &op, valid))
            .await
            .unwrap()
            .status,
        RunStatus::Completed
    );
}

#[tokio::test]
async fn file_event_survives_reopen_and_cannot_cross_runs_or_change_payload() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let op = wait(root, WAIT_EVENT, "one").await;
    let other = wait(root, WAIT_EVENT, "two").await;
    let send = |key: &str, payload| {
        command(
            "publish",
            RunCommand::AcceptExternalEvent {
                run_id: "one".into(),
                event: ExternalEvent {
                    event_id: "charge".into(),
                    tenant_id: "tenant".into(),
                    event_type: "paid".into(),
                    correlation_key: key.into(),
                    payload,
                },
            },
        )
    };
    let good = send("same-key", Value::text("settled"));
    let first = control(root, WAIT_EVENT);
    assert!(first
        .submit(send("invalid", Value::text("settled")))
        .await
        .is_err());
    assert!(first.submit(send("same-key", Value::Null)).await.is_err());
    let receipt = first.submit(good.clone()).await.unwrap();
    assert_eq!(receipt.status, RunStatus::Waiting);
    assert_eq!(receipt.run_id, "one");
    assert!(receipt.event_sequence > 0);
    let restart = control(root, WAIT_EVENT);
    assert!(restart
        .submit(send("same-key", Value::text("replaced")))
        .await
        .is_err());
    assert_eq!(restart.submit(good.clone()).await.unwrap(), receipt);
    assert!(restart
        .submit(resolve("two", &other, "settled"))
        .await
        .is_err());
    assert!(restart.submit(resolve("one", &op, "forged")).await.is_err());
    let fresh = control(root, WAIT_EVENT);
    assert_eq!(
        fresh
            .submit(resolve("one", &op, "settled"))
            .await
            .unwrap()
            .status,
        RunStatus::Completed
    );
    assert!(fresh.submit(good).await.is_err());
    assert!(matches!(
        fresh
            .inspect("tenant", "two")
            .await
            .unwrap()
            .checkpoint
            .status,
        CheckpointStatus::Waiting { .. }
    ));
}
