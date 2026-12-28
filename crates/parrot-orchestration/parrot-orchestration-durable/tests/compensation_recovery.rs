use async_trait::async_trait;
use parrot_orchestration_core::{NodeContext, NodeOutcome, NodeSpec, OrchestrationValue, RunState};
use parrot_orchestration_durable::{FileCompensationStack, FileCompensationStateStore};
use parrot_orchestration_runtime::{CancellationHandle, NodeError, NodeExecutor, RuntimeError};
use parrot_workflow_core::{
    compensation::{CompensationAction, CompensationReceipt, CompensationScope},
    CompensationEntry, CompensationRunStatus, CompensationStack, CompensationStateStore,
};
use parrot_workflow_runtime::{CompensationFailurePolicy, CompensationRunner};
use std::{io::Write, path::PathBuf, sync::Arc};

fn context() -> NodeContext {
    NodeContext {
        application_id: "workflow".into(),
        runtime_id: "rt".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "order".into(),
        node_id: "undo".into(),
        step_id: "step".into(),
        attempt: 1,
        input: OrchestrationValue::Null,
        state: RunState::new(OrchestrationValue::Null),
        metadata: Default::default(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    }
}

fn entry(id: &str) -> CompensationEntry {
    CompensationEntry {
        source_activity_id: id.into(),
        compensation_node_id: id.into(),
        input: OrchestrationValue::Null,
        completed_sequence: 1,
    }
}

struct Service(PathBuf);

fn completed() -> NodeOutcome {
    NodeOutcome::Completed {
        output: OrchestrationValue::Null,
        state_patch: None,
    }
}

#[async_trait]
impl NodeExecutor for Service {
    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        assert_eq!(node.id, "refund");
        assert_eq!(ctx.step_id, "order:compensate:1");
        let receipt = std::fs::read_to_string(self.0.join("effects")).unwrap();
        assert_eq!(receipt, "refund\n");
        Ok(Some(completed()))
    }
    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.0.join("effects"))
            .unwrap();
        writeln!(file, "{}", node.id).unwrap();
        file.sync_all().unwrap();
        if node.id == "refund" {
            assert_eq!(ctx.step_id, "order:compensate:1");
            assert!(std::env::var_os("PARROT_TEST_REFUND_DIR").is_some());
            std::process::exit(79);
        }
        assert_eq!(ctx.step_id, "order:compensate:2");
        Ok(completed())
    }
}

#[tokio::test]
async fn refund_process_exits_before_receipt() {
    let child = std::env::var_os("PARROT_TEST_REFUND_DIR");
    let dir = tempfile::tempdir().unwrap();
    let root = child
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(|| dir.path().into());
    let stack = Arc::new(FileCompensationStack::new(&root));
    let states = Arc::new(FileCompensationStateStore::new(&root));
    if child.is_none() {
        stack.push("order", entry("release")).await.unwrap();
        stack.push("order", entry("refund")).await.unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "refund_process_exits_before_receipt",
                "--nocapture",
            ])
            .env("PARROT_TEST_REFUND_DIR", &root)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(79));
        assert!(stack.pop("order").await.is_err());
        assert!(stack.clear("order").await.is_err());
        assert!(stack.push("order", entry("late")).await.is_err());
    }
    let runner = CompensationRunner::new(stack, Arc::new(Service(root.clone())))
        .with_state_store(states.clone());
    for _ in 0..2 {
        let report = runner
            .run(
                "order",
                context(),
                &CancellationHandle::new(),
                CompensationFailurePolicy::Stop,
            )
            .await
            .unwrap();
        assert_eq!(report.attempted, 2);
        assert!(report.failures.is_empty());
        assert_eq!(
            std::fs::read_to_string(root.join("effects")).unwrap(),
            "refund\nrelease\n"
        );
        assert_eq!(
            states.get("order").await.unwrap().unwrap().status,
            CompensationRunStatus::Completed
        );
    }
    let mut other = context();
    other.tenant_id = "foreign".into();
    assert!(runner
        .run(
            "order",
            other,
            &CancellationHandle::new(),
            CompensationFailurePolicy::Stop
        )
        .await
        .is_err());
}

#[tokio::test]
async fn concurrent_stacks_grant_one_dispatch_and_reject_stale_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let a = FileCompensationStack::new(dir.path());
    let b = FileCompensationStack::new(dir.path());
    a.push("order", entry("refund")).await.unwrap();
    let scope = CompensationScope {
        application_id: "workflow".into(),
        runtime_id: "rt".into(),
        tenant_id: "tenant".into(),
        run_id: "order".into(),
        flow_version: 1,
        policy: CompensationFailurePolicy::Stop,
    };
    let (one, two) = tokio::join!(a.claim(&scope, true), b.claim(&scope, true));
    let (first, other) = match (one.unwrap().action, two.unwrap().action) {
        (CompensationAction::Dispatch(x), CompensationAction::Reconcile(y))
        | (CompensationAction::Reconcile(y), CompensationAction::Dispatch(x)) => (x, y),
        _ => panic!("expected one exclusive dispatch"),
    };
    assert_eq!(first, other);
    a.record(
        &first,
        CompensationReceipt::Pending {
            operation_id: "payment-42".into(),
            reason: "disconnect".into(),
        },
    )
    .await
    .unwrap();
    assert!(b
        .record(&other, CompensationReceipt::Completed)
        .await
        .is_err());
    let CompensationAction::Reconcile(current) = b.claim(&scope, false).await.unwrap().action
    else {
        panic!()
    };
    assert_eq!(current.pending.as_ref().unwrap().0, "payment-42");
    b.record(&current, CompensationReceipt::Completed)
        .await
        .unwrap();
    assert!(a
        .record(&current, CompensationReceipt::Failed("stale".into()))
        .await
        .is_err());
    assert_eq!(
        a.claim(&scope, false).await.unwrap().action,
        CompensationAction::Finished
    );
}

#[test]
fn missing_claim_field_cannot_reopen_dispatch() {
    use parrot_workflow_core::compensation::CompensationLedger;
    let mut ledger = CompensationLedger::default();
    ledger
        .insert(
            "order",
            parrot_workflow_core::CompensationRegistration {
                step: None,
                entry: entry("refund"),
            },
        )
        .unwrap();
    let scope = CompensationScope {
        application_id: "workflow".into(),
        runtime_id: "rt".into(),
        tenant_id: "tenant".into(),
        run_id: "order".into(),
        flow_version: 1,
        policy: CompensationFailurePolicy::Stop,
    };
    ledger.claim(&scope, true).unwrap();
    let mut saved = serde_json::to_value(&ledger).unwrap();
    assert!(saved.as_object_mut().unwrap().remove("active").is_some());
    assert!(serde_json::from_value::<CompensationLedger>(saved).is_err());
}
