//! File-backed application commands exercised through the public control plane.
use parrot_orchestration_core::{
    BudgetSnapshot, FlowDefinition, NodeSpec, OrchestrationValue as Value, SchemaDescriptor,
    SchemaKind, SchemaSource, TransitionCondition, TransitionSpec,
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
use parrot_orchestration_runtime::{CheckpointStore, DurableError, RunCheckpoint};
use parrot_workflow_core::{ExternalEvent as Payment, ExternalEventInbox};
use parrot_workflow_core::{HumanTaskStore, WorkflowDefinition, HUMAN_TASK, WAIT_EVENT};
use parrot_workflow_runtime::{workflow_registry_with_durable_stores, WorkflowRuntime};
use std::{collections::BTreeMap, path::Path, sync::Arc};

struct ExitAfterCommit(FileCheckpointStore);

async fn wait_for_claim_expiry(root: &Path) {
    let path = std::fs::read_dir(root.join("workflow-event-claims"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let claim: parrot_workflow_core::ExternalEventClaim =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let expiry = std::time::UNIX_EPOCH + std::time::Duration::from_millis(claim.expires_unix_ms);
    let remaining = expiry
        .duration_since(std::time::SystemTime::now())
        .unwrap_or_default();
    tokio::time::sleep(remaining + std::time::Duration::from_millis(5)).await;
    assert!(std::time::SystemTime::now() >= expiry);
}

#[async_trait::async_trait]
impl CheckpointStore for ExitAfterCommit {
    async fn load(&self, id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.0.load(id).await
    }
    async fn save(&self, cp: RunCheckpoint) -> Result<(), DurableError> {
        self.0.save(cp).await
    }
    async fn run_tenant(&self, id: &str) -> Result<Option<String>, DurableError> {
        self.0.run_tenant(id).await
    }
    async fn compare_and_set_fenced(
        &self,
        id: &str,
        version: u64,
        fence: u64,
        cp: RunCheckpoint,
    ) -> Result<(), DurableError> {
        let stop = cp.completed_nodes.contains("input");
        self.0
            .compare_and_set_fenced(id, version, fence, cp)
            .await?;
        if stop {
            std::process::exit(78);
        }
        Ok(())
    }
}

fn payment() -> Payment {
    Payment {
        event_id: "charge".into(),
        tenant_id: "tenant".into(),
        event_type: "paid".into(),
        correlation_key: "same-key".into(),
        payload: Value::text("settled"),
        occurred_unix_ms: 1,
        source: "billing".into(),
    }
}

#[tokio::test]
async fn checkpointed_payment_survives_exit_before_ack_and_claim_expiry() {
    const ROOT: &str = "PARROT_TEST_PAYMENT_EXIT_ROOT";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = Path::new(&root);
        FileExternalEventInbox::new(root)
            .publish(payment())
            .await
            .unwrap();
        let result = workflow(root, WAIT_EVENT)
            .run_with_cancel_and_budget_context_and_checkpoint(
                "one",
                Value::text("pending"),
                &CancellationHandle::new(),
                BudgetSnapshot::new(10, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant".into(),
                    ..Default::default()
                },
                Arc::new(ExitAfterCommit(FileCheckpointStore::new(root))),
            )
            .await;
        panic!("did not interrupt: {result:?}");
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "checkpointed_payment_survives_exit_before_ack_and_claim_expiry",
            "--nocapture",
        ])
        .env(ROOT, root)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(78),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let store = Arc::new(FileCheckpointStore::new(root));
    let cp = store.load("one").await.unwrap().unwrap();
    assert!(cp.completed_nodes.contains("input"));
    assert_eq!(
        cp.events
            .iter()
            .filter(
                |event| event.kind == parrot_orchestration_core::EventKind::ExternalEventAccepted
            )
            .count(),
        1
    );
    wait_for_claim_expiry(root).await;
    let inbox = FileExternalEventInbox::new(root);
    let path = std::fs::read_dir(root.join("checkpoints"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let saved = std::fs::read(&path).unwrap();
    let mut corrupt = cp.clone();
    corrupt
        .events
        .iter_mut()
        .find(|event| event.kind == parrot_orchestration_core::EventKind::NodeCompleted)
        .unwrap()
        .payload = Some(Value::text("forged"));
    std::fs::write(&path, serde_json::to_vec(&corrupt).unwrap()).unwrap();
    assert!(inbox.claim("tenant", "paid", "same-key").await.is_err());
    std::fs::write(path, saved).unwrap();
    let mut erased = cp.clone();
    erased.events.clear();
    assert!(store.save(erased).await.is_err());
    inbox.publish(payment()).await.unwrap();
    assert!(
        inbox
            .claim("tenant", "paid", "same-key")
            .await
            .unwrap()
            .is_none(),
        "duplicate payment after checkpoint"
    );
    let result = workflow(root, WAIT_EVENT)
        .inline_runtime()
        .resume_from_checkpoint(cp, &CancellationHandle::new(), false, store.clone())
        .await
        .unwrap();
    assert_eq!(result.output, Value::text("settled"));
    assert_payment_route(&result.events);
    assert!(store.load("one").await.unwrap().unwrap().completed);
    assert!(!root.join("receipt.json").exists());
}

#[tokio::test]
async fn checkpointed_payment_resolution_recovers_without_caller_receipt() {
    const ROOT: &str = "PARROT_TEST_CONTROL_EXIT_ROOT";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = Path::new(&root);
        let op = wait(root, WAIT_EVENT, "one").await;
        let plane = control(root, WAIT_EVENT)
            .with_checkpoint_store(Arc::new(ExitAfterCommit(FileCheckpointStore::new(root))));
        plane
            .submit(command(
                "publish",
                RunCommand::AcceptExternalEvent {
                    run_id: "one".into(),
                    event: ExternalEvent {
                        tenant_id: "tenant".into(),
                        event_id: "charge".into(),
                        event_type: "paid".into(),
                        correlation_key: "same-key".into(),
                        payload: Value::text("settled"),
                    },
                },
            ))
            .await
            .unwrap();
        panic!(
            "expected exit during resolution: {:?}",
            plane.submit(resolve("one", &op, "settled")).await
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "checkpointed_payment_resolution_recovers_without_caller_receipt",
            "--nocapture",
        ])
        .env(ROOT, root)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(78),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    wait_for_claim_expiry(root).await;
    let inbox = FileExternalEventInbox::new(root);
    assert!(
        inbox.publish(payment()).await.is_err(),
        "same ID cannot change source and route"
    );
    assert!(inbox
        .take("tenant", "paid", "same-key")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        std::fs::read_dir(root.join("workflow-event-claims"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        std::fs::read_dir(root.join("workflow-consumed"))
            .unwrap()
            .count(),
        1
    );
    let store = Arc::new(FileCheckpointStore::new(root));
    let cp = store.load("one").await.unwrap().unwrap();
    let result = workflow(root, WAIT_EVENT)
        .inline_runtime()
        .resume_from_checkpoint(cp, &CancellationHandle::new(), false, store.clone())
        .await
        .unwrap();
    assert_eq!(result.output, Value::text("settled"));
    assert_payment_route(&result.events);
    assert_eq!(
        result
            .events
            .iter()
            .filter(|e| e.kind == parrot_orchestration_core::EventKind::ExternalEventAccepted)
            .count(),
        1
    );
}

#[tokio::test]
async fn checkpointed_payment_rejects_wrong_owner_payload_and_expired_claim() {
    use parrot_orchestration_core::{EventKind, OrchestrationEvent};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = FileCheckpointStore::new(root);
    let inbox = FileExternalEventInbox::new(root)
        .with_checkpoint_binding()
        .with_claim_ttl_ms(2_000);
    wait(root, WAIT_EVENT, "one").await;
    wait(root, WAIT_EVENT, "two").await;
    let old = store.load("one").await.unwrap().unwrap();
    let other = store.load("two").await.unwrap().unwrap();
    let ctx = &old.active_nodes[0].context;
    inbox.publish(payment()).await.unwrap();
    let mut wrong = ctx.clone();
    wrong.application_id = "another".into();
    assert!(inbox
        .claim_for_step(&wrong, "paid", "same-key")
        .await
        .is_err());
    let claim = inbox
        .claim_for_step(ctx, "paid", "same-key")
        .await
        .unwrap()
        .unwrap();
    assert!(inbox.ack(&claim).await.is_err());
    let complete = |before: &RunCheckpoint, value: &str| {
        let mut cp = before.clone();
        let step = cp.active_nodes.remove(0).context;
        cp.checkpoint_version += 1;
        cp.completed_nodes.insert("input".into());
        cp.status = CheckpointStatus::InProgress;
        for (kind, event_id, payload) in [
            (
                EventKind::ExternalEventAccepted,
                claim.claim_id.clone(),
                None,
            ),
            (
                EventKind::NodeCompleted,
                "done".into(),
                Some(Value::text(value)),
            ),
        ] {
            cp.events.push(OrchestrationEvent {
                event_id,
                run_id: cp.run_id.clone(),
                node_id: Some(step.node_id.clone()),
                step_id: Some(step.step_id.clone()),
                kind,
                payload,
            })
        }
        cp
    };
    assert!(store
        .compare_and_set("two", other.checkpoint_version, complete(&other, "settled"))
        .await
        .is_err());
    assert!(store.save(complete(&old, "forged")).await.is_err());
    wait_for_claim_expiry(root).await;
    assert!(store
        .compare_and_set("one", old.checkpoint_version, complete(&old, "settled"))
        .await
        .is_err());
    let fresh = inbox
        .claim_for_step(ctx, "paid", "same-key")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(claim.claim_id, fresh.claim_id);
    assert!(store
        .compare_and_set_fenced(
            "one",
            old.checkpoint_version,
            old.fencing_token,
            complete(&old, "settled")
        )
        .await
        .is_err());
    assert_eq!(store.load("one").await.unwrap().unwrap(), old);
    assert_eq!(store.load("two").await.unwrap().unwrap(), other);
    inbox.nack(&fresh).await.unwrap();
}

fn assert_payment_route(events: &[parrot_orchestration_core::OrchestrationEvent]) {
    let visited: Vec<_> = events
        .iter()
        .filter(|e| e.kind == parrot_orchestration_core::EventKind::NodeCompleted)
        .map(|e| e.node_id.as_deref().unwrap())
        .collect();
    assert_eq!(visited, ["input", "receipt"]);
}

const DECLARED: &str = "declared";
const REVIEW_LOOP: &str = "review-loop";
const TIMER_LOOP: &str = "timer-loop";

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
    let mut flow = FlowDefinition {
        id: "orders".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    };
    if kind == WAIT_EVENT {
        // Only the claiming step has an event. The receipt echoes the same
        // output and must not inherit that event, even after a process exit.
        for (from, to, event_type) in [
            ("input", "receipt", "paid"),
            ("input", "wrong-type", "refunded"),
            ("receipt", "stale", "paid"),
        ] {
            flow.nodes.push(NodeSpec {
                id: to.into(),
                kind: parrot_workflow_core::ACTIVITY.into(),
                config: Value::Null,
                ..flow.nodes[0].clone()
            });
            flow.transitions.push(TransitionSpec {
                from: from.into(),
                to: to.into(),
                condition: TransitionCondition::EventAccepted {
                    event_type: event_type.into(),
                },
            });
        }
    }
    let mut human_tasks = Vec::new();
    let mut timers = Vec::new();
    if matches!(kind, DECLARED | REVIEW_LOOP | TIMER_LOOP) {
        if kind == DECLARED {
            flow.nodes.clear();
        } else {
            let start = &mut flow.nodes[0];
            start.kind = parrot_workflow_core::ACTIVITY.into();
            start.config = Value::Null;
            let mut header = start.clone();
            header.id = "round".into();
            flow.nodes.push(
                header
                    .with_loop_policy(parrot_orchestration_core::LoopPolicy {
                        max_iterations: 2,
                        counter_key: "review-round".into(),
                        allow_reentry: false,
                    })
                    .unwrap(),
            );
            flow.policies.allow_cycles = true;
            for (from, to, condition) in [
                ("input", "round", TransitionCondition::Always),
                ("round", "review", TransitionCondition::Always),
                (
                    "review",
                    "round",
                    TransitionCondition::OutputEquals(Value::text("again")),
                ),
            ] {
                flow.transitions.push(TransitionSpec {
                    from: from.into(),
                    to: to.into(),
                    condition,
                });
            }
        }
        if kind == TIMER_LOOP {
            timers.push(parrot_workflow_core::TimerSpec {
                id: "review".into(),
                duration_ms: 0,
            });
        } else {
            human_tasks.push(parrot_workflow_core::HumanTaskSpec {
                id: "review".into(),
                assignee: "alice".into(),
                title: "Review order".into(),
            });
        }
    }
    WorkflowRuntime::new(
        WorkflowDefinition {
            id: flow.id.clone(),
            version: 1,
            flow,
            activities: vec![],
            timers,
            wait_events: vec![],
            human_tasks,
            subflows: vec![],
            compensation: Default::default(),
        },
        workflow_registry_with_durable_stores(
            Arc::new(ReplaceNode),
            Arc::new(FileTimerStore::new(root)),
            Arc::new(
                FileExternalEventInbox::new(root)
                    .with_checkpoint_binding()
                    .with_claim_ttl_ms(2_000),
            ),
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
async fn declared_timer_reentry_before_ack_keeps_both_deliveries_separate() {
    use parrot_orchestration_runtime::TimerStore;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let first = wait(root, TIMER_LOOP, "order").await;
    let reopen = || FileTimerStore::new(root);
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let claims = reopen().claim_due(now(), "a".into(), 30_000).await.unwrap();
    let [a] = claims.as_slice() else {
        panic!("missing first timer")
    };
    assert_eq!(a.timer.timer_id, first);
    // The next step runs before this delivery can be acknowledged.
    let plane = || control(root, TIMER_LOOP);
    assert_eq!(
        plane()
            .submit(resolve("order", &first, "again"))
            .await
            .unwrap()
            .status,
        RunStatus::Waiting
    );
    let next = reopen().claim_due(now(), "b".into(), 30_000).await.unwrap();
    let [b] = next.as_slice() else {
        panic!("missing second timer")
    };
    assert_ne!(a.timer.timer_id, b.timer.timer_id);
    assert!(plane()
        .submit(resolve("order", &first, "stale"))
        .await
        .is_err());
    reopen().ack(a).await.unwrap();
    assert!(reopen().nack(a, now()).await.is_err());
    assert_eq!(
        plane()
            .submit(resolve("order", &b.timer.timer_id, "done"))
            .await
            .unwrap()
            .status,
        RunStatus::Completed
    );
    reopen().ack(b).await.unwrap();
    assert!(reopen()
        .claim_due(now(), "c".into(), 30_000)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn declared_approval_reentry_needs_a_fresh_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let first = wait(root, REVIEW_LOOP, "order").await;
    let approve = |op: &str, value: &str| {
        command(
            &format!("approve-{value}"),
            RunCommand::CompleteHumanTask {
                task_id: op.into(),
                decision: HumanTaskDecision::Approve {
                    output: Value::text(value),
                },
            },
        )
    };
    let reopen = || control(root, REVIEW_LOOP);
    reopen().submit(approve(&first, "again")).await.unwrap();
    assert_eq!(
        reopen()
            .submit(resolve("order", &first, "again"))
            .await
            .unwrap()
            .status,
        RunStatus::Waiting
    );
    let checkpoint = FileCheckpointStore::new(root)
        .load("order")
        .await
        .unwrap()
        .unwrap();
    let [active] = checkpoint.active_nodes.as_slice() else {
        panic!("expected one review")
    };
    let parrot_orchestration_runtime::ActiveNodeOutcome::Waiting { wait } = &active.outcome else {
        panic!("expected waiting review")
    };
    let second = &wait.key;
    assert_ne!(second, &first);
    assert!(reopen().submit(approve(&first, "stale")).await.is_err());
    assert!(reopen()
        .submit(resolve("order", second, "unconfirmed"))
        .await
        .is_err());
    assert_eq!(
        FileHumanTaskStore::new(root)
            .get(second)
            .await
            .unwrap()
            .unwrap()
            .version,
        0
    );
    reopen().submit(approve(second, "done")).await.unwrap();
    assert_eq!(
        reopen()
            .submit(resolve("order", second, "done"))
            .await
            .unwrap()
            .status,
        RunStatus::Completed
    );
}

#[tokio::test]
async fn declared_approval_is_independent_for_concurrent_orders() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (one, two) = tokio::join!(wait(root, DECLARED, "one"), wait(root, DECLARED, "two"));
    assert_ne!(one, two);
    let approve = |run: &str, op: &str| {
        command(
            &format!("approve-{run}-{op}"),
            RunCommand::CompleteHumanTaskAtVersion {
                run_id: run.into(),
                task_id: op.into(),
                expected_version: 0,
                decision: HumanTaskDecision::Approve {
                    output: Value::text(run),
                },
            },
        )
    };
    assert!(control(root, DECLARED)
        .submit(approve("one", &two))
        .await
        .is_err());
    for (run, op) in [("one", one), ("two", two)] {
        let initial = FileHumanTaskStore::new(root)
            .get(&op)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(initial.run_id, run);
        assert_eq!(initial.version, 0);
        assert_eq!(initial.title, "Review order");
        control(root, DECLARED)
            .submit(approve(run, &op))
            .await
            .unwrap();
        let resumed = control(root, DECLARED)
            .submit(resolve(run, &op, run))
            .await
            .unwrap();
        assert_eq!(resumed.status, RunStatus::Completed);
    }
}

#[tokio::test]
async fn old_task_files_remain_direct_only_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let op = wait(root, HUMAN_TASK, "order").await;
    let store = || FileHumanTaskStore::new(root);
    let task = store().get("review").await.unwrap().unwrap();
    let path = std::fs::read_dir(root.join("human-tasks"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    // Pre-upgrade files contained only the task, with no workflow binding.
    std::fs::write(&path, serde_json::to_vec(&task).unwrap()).unwrap();
    assert_eq!(store().get("review").await.unwrap(), Some(task.clone()));
    let submit = command(
        "legacy",
        RunCommand::CompleteHumanTask {
            task_id: "review".into(),
            decision: HumanTaskDecision::Approve {
                output: Value::text("yes"),
            },
        },
    );
    assert!(control(root, HUMAN_TASK).submit(submit).await.is_err());
    assert_eq!(store().get("review").await.unwrap(), Some(task));
    let direct = store()
        .complete(
            "review",
            "tenant",
            "alice",
            0,
            parrot_workflow_core::HumanTaskDecision::Approve {
                output: Value::text("yes"),
            },
        )
        .await
        .unwrap();
    assert_eq!(store().get("review").await.unwrap(), Some(direct));
    assert!(control(root, HUMAN_TASK)
        .submit(resolve("order", &op, "yes"))
        .await
        .is_err());
    assert!(matches!(
        FileCheckpointStore::new(root)
            .load("order")
            .await
            .unwrap()
            .unwrap()
            .status,
        CheckpointStatus::Waiting { .. }
    ));
}

#[tokio::test]
async fn file_task_rejects_bypass_and_only_one_controller_can_commit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let op = wait(root, HUMAN_TASK, "order").await;
    let reopened = FileHumanTaskStore::new(root);
    assert!(reopened
        .complete(
            "review",
            "tenant",
            "alice",
            0,
            parrot_workflow_core::HumanTaskDecision::Reject {
                output: Value::Null
            },
        )
        .await
        .is_err());
    assert_eq!(reopened.get("review").await.unwrap().unwrap().version, 0);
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
async fn journal_replays_original_event_and_resolution_after_process_exit() {
    use parrot_orchestration_durable::{FileEventStore, FileIdempotencyStore};
    use parrot_orchestration_runtime::ControlPlaneError;
    const CHILD: &str = "PARROT_WORKFLOW_COMMAND_JOURNAL_ROOT";
    let temp = tempfile::tempdir().unwrap();
    let writer = std::env::var_os(CHILD);
    let root = writer.as_deref().map(Path::new).unwrap_or(temp.path());
    let open = |revision: &str| {
        control(root, WAIT_EVENT)
            .with_idempotency_store(Arc::new(FileIdempotencyStore::new(root)))
            .with_command_journal(Arc::new(FileEventStore::new(root)), revision)
            .unwrap()
    };
    let publish = command(
        "payment",
        RunCommand::AcceptExternalEvent {
            run_id: "order".into(),
            event: ExternalEvent {
                event_id: "payment-1".into(),
                tenant_id: "tenant".into(),
                event_type: "paid".into(),
                correlation_key: "same-key".into(),
                payload: Value::text("settled"),
            },
        },
    );
    if writer.is_some() {
        let op = wait(root, WAIT_EVENT, "order").await;
        let plane = open("v1");
        let accepted = plane.submit(publish).await.unwrap();
        assert_eq!(accepted.status, RunStatus::Waiting);
        let resolved = plane
            .submit(resolve("order", &op, "settled"))
            .await
            .unwrap();
        assert_eq!(resolved.status, RunStatus::Completed);
        println!(
            "receipt {} {} {} {} {}",
            op,
            accepted.checkpoint_version,
            accepted.event_sequence,
            resolved.checkpoint_version,
            resolved.event_sequence
        );
        return;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "journal_replays_original_event_and_resolution_after_process_exit",
            "--nocapture",
        ])
        .env(CHILD, root)
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let log = String::from_utf8(child.stdout).unwrap();
    let receipt = log
        .lines()
        .find_map(|l| l.strip_prefix("receipt "))
        .unwrap();
    let fields: Vec<_> = receipt.split_whitespace().collect();
    let plane = open("v1");
    let accepted = plane.submit(publish.clone()).await.unwrap();
    assert_eq!(accepted.status, RunStatus::Waiting);
    let completed = plane
        .submit(resolve("order", fields[0], "settled"))
        .await
        .unwrap();
    assert_eq!(completed.status, RunStatus::Completed);
    assert_eq!(
        receipt,
        format!(
            "{} {} {} {} {}",
            fields[0],
            accepted.checkpoint_version,
            accepted.event_sequence,
            completed.checkpoint_version,
            completed.event_sequence
        )
    );
    let mut changed = publish.clone();
    changed.actor_id = "other".into();
    assert!(matches!(
        plane.submit(changed).await,
        Err(ControlPlaneError::Rejected(_))
    ));
    let mut altered = publish.clone();
    altered.command = RunCommand::Cancel {
        run_id: "order".into(),
        reason: "stop".into(),
    };
    assert!(matches!(
        plane.submit(altered).await,
        Err(ControlPlaneError::IdempotencyConflict(_))
    ));
    assert!(matches!(
        open("v2").submit(publish.clone()).await,
        Err(ControlPlaneError::Rejected(_))
    ));
    let mut expired = publish;
    expired.deadline_unix_ms = Some(0);
    assert!(matches!(
        plane.submit(expired).await,
        Err(ControlPlaneError::DeadlineExceeded)
    ));
    let cp = plane.inspect("tenant", "order").await.unwrap().checkpoint;
    assert_eq!(cp.checkpoint_version, completed.checkpoint_version);
    assert_eq!(cp.output, Some(Value::text("settled")));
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
    assert_payment_route(
        &fresh
            .inspect("tenant", "one")
            .await
            .unwrap()
            .checkpoint
            .events,
    );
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
