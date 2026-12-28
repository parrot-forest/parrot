//! Each phase runs in a fresh process, sharing only the durable directory.
use parrot_orchestration_core::{
    EventKind, ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeContext, NodeOutcome,
    NodeRetryPolicy, NodeSpec, OrchestrationValue as Value, SchemaDescriptor, SchemaKind,
    SchemaSource, SideEffectClass as Effect, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_durable::{
    FileCheckpointStore, FileExternalEventInbox, FileIdempotencyStore,
};
use parrot_orchestration_runtime::{
    CheckpointStatus, CheckpointStore, DeploymentCatalog, NodeContract, NodeError, NodeExecutor,
    ReplaceNode, RuntimeError,
};
use parrot_workflow_core::{
    ExternalEvent, ExternalEventClaim, ExternalEventInbox, WorkflowDefinition, ACTIVITY, WAIT_EVENT,
};
use parrot_workflow_runtime::{ActivityNode, WaitEventNode, WorkflowRuntime};
use std::{collections::BTreeMap, fs, path::Path, process::Command, sync::Arc};

const RUN: &str = "order-17";
const PHASE: &str = "PARROT_TEST_WORKFLOW_PHASE";
const ROOT: &str = "PARROT_TEST_WORKFLOW_ROOT";

struct Ship(std::path::PathBuf);

#[async_trait::async_trait]
impl NodeExecutor for Ship {
    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        Some(format!("{}:ship", ctx.run_id))
    }

    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        assert_eq!(ctx.input, Value::text("settled"));
        let cp = FileCheckpointStore::new(&self.0)
            .load(&ctx.run_id)
            .await
            .unwrap()
            .unwrap();
        let admission = cp.admission.unwrap();
        assert!(admission.deployment_digest.is_some());
        let op = self.interrupted_operation_id(node, &ctx).unwrap();
        assert_eq!(admission.operations[&ctx.step_id].operation_id, op);
        let mut file = fs::File::create_new(self.0.join("shipment")).expect("duplicate shipment");
        std::io::Write::write_all(&mut file, op.as_bytes()).unwrap();
        file.sync_all().unwrap();
        ReplaceNode.execute(node, ctx).await
    }
}

fn orders(root: &Path, changed: bool) -> WorkflowRuntime {
    let schema = || SchemaDescriptor {
        id: "order".into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    };
    let node = |id: &str, kind: &str, config| {
        NodeSpec {
            id: id.into(),
            kind: kind.into(),
            version: if id == "ship" { "2" } else { "1" }.into(),
            input_schema: schema(),
            output_schema: schema(),
            config,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: Default::default(),
        }
        .with_retry_policy(NodeRetryPolicy {
            effect: Some(match id {
                "ship" => Effect::ExternalWrite,
                "payment" => Effect::ExternalRead,
                _ => Effect::Pure,
            }),
            ..Default::default()
        })
        .unwrap()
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
    let mut catalog = DeploymentCatalog::default();
    let contract = |name: &str, kind, effect| NodeContract {
        implementation_id: name.into(),
        config_schema: SchemaDescriptor::native("config", 1, kind).unwrap(),
        input_schema: schema(),
        output_schema: schema(),
        execution: ExecutionProfile::Inline,
        required_capabilities: Default::default(),
        effect,
    };
    catalog
        .register_executor(
            ACTIVITY,
            "1",
            contract("identity", SchemaKind::Null, Effect::Pure),
            Arc::new(ActivityNode::new(Arc::new(ReplaceNode))),
        )
        .unwrap();
    catalog
        .register_executor(
            ACTIVITY,
            "2",
            contract(
                if changed { "changed" } else { "ship" },
                SchemaKind::Null,
                Effect::ExternalWrite,
            ),
            Arc::new(ActivityNode::new(Arc::new(Ship(root.to_path_buf())))),
        )
        .unwrap();
    catalog
        .register_executor(
            WAIT_EVENT,
            "1",
            contract("payment", SchemaKind::Map, Effect::ExternalRead),
            Arc::new(WaitEventNode {
                event_type: "paid".into(),
                correlation_key: RUN.into(),
                inbox: None,
            }),
        )
        .unwrap();
    catalog.register_flow(&definition.lower().unwrap()).unwrap();
    WorkflowRuntime::new(definition, catalog.into_registry()).unwrap()
}

async fn execute_phase(root: &Path, phase: &str) {
    let changed = phase.starts_with("changed");
    let workflow = orders(root, changed);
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
        .await;
    if changed {
        assert!(
            matches!(result,Err(RuntimeError::InvalidInput(ref reason)) if reason.contains("deployment mismatch")),
            "{result:?}"
        );
        assert_eq!(before.completed, phase == "changed-after");
        assert_eq!(root.join("shipment").exists(), before.completed);
        assert_eq!(checkpoints.load(RUN).await.unwrap(), Some(before));
        return;
    }
    let result = result.unwrap();
    assert_eq!(
        fs::read_to_string(root.join("shipment")).unwrap(),
        format!("{RUN}:ship")
    );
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
    for phase in [
        "start",
        "payment",
        "changed-before",
        "commit",
        "changed-after",
        "recover",
        "recover",
    ] {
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
