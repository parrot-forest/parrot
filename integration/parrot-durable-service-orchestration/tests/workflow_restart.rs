//! Each phase runs in a fresh process, sharing only the durable directory.
use parrot_orchestration_core::{
    EventKind, ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec,
    OrchestrationValue as Value, SchemaDescriptor, SchemaKind, SchemaSource, TransitionCondition,
    TransitionSpec,
};
use parrot_orchestration_durable::{
    FileCheckpointStore, FileExternalEventInbox, FileIdempotencyStore,
};
use parrot_orchestration_runtime::{CheckpointStatus, CheckpointStore, ReplaceNode, RuntimeError};
use parrot_workflow_core::{
    ExternalEvent, ExternalEventClaim, ExternalEventInbox, WorkflowDefinition, ACTIVITY, WAIT_EVENT,
};
use parrot_workflow_runtime::{workflow_registry, WorkflowRuntime};
use std::{collections::BTreeMap, fs, path::Path, process::Command, sync::Arc};

const RUN: &str = "order-17";
const PHASE: &str = "PARROT_TEST_WORKFLOW_PHASE";
const ROOT: &str = "PARROT_TEST_WORKFLOW_ROOT";

fn orders() -> WorkflowRuntime {
    let schema = || SchemaDescriptor {
        id: "order".into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    };
    let node = |id: &str, kind: &str, config| NodeSpec {
        id: id.into(),
        kind: kind.into(),
        version: "1".into(),
        input_schema: schema(),
        output_schema: schema(),
        config,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    };
    let wait = Value::Map(BTreeMap::from([
        ("event_type".into(), Value::text("paid")),
        ("correlation_key".into(), Value::text(RUN)),
    ]));
    let flow = FlowDefinition {
        id: "orders".into(),
        version: 1,
        input_schema: schema(),
        state_schema: schema(),
        output_schema: schema(),
        nodes: vec![
            node("open", ACTIVITY, Value::Null),
            node("audit", ACTIVITY, Value::Null),
            node("payment", WAIT_EVENT, wait),
            node("ship", ACTIVITY, Value::Null),
        ],
        transitions: vec![
            TransitionSpec {
                from: "open".into(),
                to: "audit".into(),
                condition: TransitionCondition::Always,
            }
            .with_priority(30),
            TransitionSpec {
                from: "open".into(),
                to: "payment".into(),
                condition: TransitionCondition::Always,
            }
            .with_priority(1),
            TransitionSpec {
                from: "payment".into(),
                to: "ship".into(),
                condition: TransitionCondition::Always,
            }
            .with_priority(10),
        ],
        policies: ExecutionPolicies::default(),
    };
    let definition = WorkflowDefinition {
        id: flow.id.clone(),
        version: flow.version,
        flow,
        activities: vec![],
        timers: vec![],
        wait_events: vec![],
        human_tasks: vec![],
        subflows: vec![],
        compensation: BTreeMap::new(),
    };
    WorkflowRuntime::new(definition, workflow_registry(Arc::new(ReplaceNode))).unwrap()
}

async fn execute_phase(root: &Path, phase: &str) {
    let workflow = orders();
    let checkpoints = Arc::new(FileCheckpointStore::new(root));
    let keys = Arc::new(FileIdempotencyStore::new(root));
    let inbox = FileExternalEventInbox::new(root);
    if phase == "start" {
        let waiting = workflow
            .run_durable(
                "start",
                RUN,
                Value::text("pending"),
                checkpoints.clone(),
                keys,
            )
            .await;
        assert!(
            matches!(waiting, Err(RuntimeError::Waiting { .. })),
            "{waiting:?}"
        );
        return;
    }
    let before = checkpoints.load(RUN).await.unwrap().unwrap();
    let receipt = root.join("receipt.json");
    if phase == "payment" {
        let routes = before
            .admission
            .as_ref()
            .unwrap()
            .pending_routes
            .as_ref()
            .unwrap();
        assert_eq!(routes["audit"][0].priority, Some(30));
        assert_eq!(routes["audit"][0].source, "open");
        let CheckpointStatus::Waiting { wait, .. } = before.status else {
            panic!("not waiting")
        };
        let tenant_id = before.active_nodes[0].context.tenant_id.clone();
        let event = ExternalEvent {
            event_id: "payment-17".into(),
            tenant_id: tenant_id.clone(),
            event_type: "paid".into(),
            correlation_key: RUN.into(),
            payload: Value::text("settled"),
            occurred_unix_ms: 1,
            source: "billing".into(),
        };
        inbox.publish(event.clone()).await.unwrap();
        inbox.publish(event).await.unwrap();
        let claim = inbox.claim(&tenant_id, "paid", RUN).await.unwrap().unwrap();
        fs::write(receipt, serde_json::to_vec(&(wait.key, claim)).unwrap()).unwrap();
        return;
    }
    let (operation, claim): (String, ExternalEventClaim) =
        serde_json::from_slice(&fs::read(receipt).unwrap()).unwrap();
    let result = workflow
        .resolve_durable(
            &claim.event.event_id,
            RUN,
            operation,
            claim.event.payload.clone(),
            checkpoints.clone(),
            keys,
        )
        .await
        .unwrap();
    assert_eq!(
        result.output,
        Value::List(vec![Value::text("pending"), Value::text("settled")])
    );
    assert_eq!(
        result
            .events
            .iter()
            .filter(|e| e.kind == EventKind::NodeScheduled)
            .map(|e| e.node_id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["open", "payment", "ship", "audit"]
    );
    let after = checkpoints.load(RUN).await.unwrap().unwrap();
    assert!(after.completed);
    assert_eq!(
        after
            .events
            .iter()
            .filter(|event| event.kind == EventKind::NodeCompleted
                && event.node_id.as_deref() == Some("ship"))
            .count(),
        1
    );
    assert_eq!(
        after
            .events
            .iter()
            .filter(|event| event.kind == EventKind::RunCompleted)
            .count(),
        1
    );
    if phase == "commit" {
        assert!(after.checkpoint_version > before.checkpoint_version);
        // Lose the acknowledgement after both checkpoint and resolution were committed.
        std::process::exit(71);
    }
    assert_eq!(phase, "recover");
    assert_eq!(before, after);
    assert_eq!(result.events, after.events);
    inbox.ack(&claim).await.unwrap();
    assert!(inbox
        .claim(&claim.event.tenant_id, "paid", RUN)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn order_survives_lost_ack_and_process_restart() {
    if let Ok(phase) = std::env::var(PHASE) {
        execute_phase(Path::new(&std::env::var_os(ROOT).unwrap()), &phase).await;
        return;
    }
    let root = tempfile::tempdir().unwrap();
    for phase in ["start", "payment", "commit", "recover", "recover"] {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "order_survives_lost_ack_and_process_restart"])
            .env(ROOT, root.path())
            .env(PHASE, phase)
            .output()
            .unwrap();
        let expected = if phase == "commit" { 71 } else { 0 };
        assert_eq!(
            child.status.code(),
            Some(expected),
            "phase {phase}: {}{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
    }
}
