//! Public compensation API with a separate record of business calls.
use async_trait::async_trait;
use parrot_orchestration_core::{
    NodeContext, NodeOutcome, NodeSpec, OrchestrationValue as Value, RunState,
};
use parrot_orchestration_durable::{FileCompensationStack, FileCompensationStateStore};
use parrot_orchestration_runtime::{CancellationHandle, NodeError, NodeExecutor, RuntimeError};
use parrot_workflow_core::{CompensationEntry, CompensationStack};
use parrot_workflow_runtime::{CompensationFailurePolicy as Policy, CompensationRunner};
use std::{io::Write, path::PathBuf, sync::Arc};

struct Merchant(PathBuf);

fn done() -> NodeOutcome {
    NodeOutcome::Completed {
        output: Value::Null,
        state_patch: None,
    }
}

#[async_trait]
impl NodeExecutor for Merchant {
    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        let mut log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.0.join("merchant.log"))
            .unwrap();
        writeln!(log, "{}", node.id).unwrap();
        log.sync_all().unwrap();
        match node.id.as_str() {
            "refund" => {
                assert_eq!(ctx.step_id, "order:compensate:1");
                Ok(NodeOutcome::Unknown {
                    operation_id: "merchant-42".into(),
                    reason: "ack lost".into(),
                })
            }
            "denied" => Err(NodeError::NonRetryable("review required".into())),
            _ => Ok(done()),
        }
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        assert_eq!(node.id, "refund");
        assert_eq!(ctx.step_id, "order:compensate:1");
        assert_eq!(
            std::fs::read_to_string(self.0.join("merchant.log")).unwrap(),
            "refund\n"
        );
        Ok(self.0.join("merchant-42").exists().then(done))
    }
}

struct Order(tempfile::TempDir);

impl Order {
    async fn create(last: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let stack = FileCompensationStack::new(dir.path());
        for (sequence, id) in [(1, "release"), (2, last)] {
            stack
                .push(
                    "order",
                    CompensationEntry {
                        source_activity_id: format!("activity-{sequence}"),
                        compensation_node_id: id.into(),
                        completed_sequence: sequence,
                        input: Value::Null,
                    },
                )
                .await
                .unwrap();
        }
        Self(dir)
    }

    fn runner(&self) -> CompensationRunner {
        CompensationRunner::new(
            Arc::new(FileCompensationStack::new(self.0.path())),
            Arc::new(Merchant(self.0.path().into())),
        )
        .with_state_store(Arc::new(FileCompensationStateStore::new(self.0.path())))
    }

    fn effects(&self) -> String {
        std::fs::read_to_string(self.0.path().join("merchant.log")).unwrap()
    }

    async fn pending(&self) {
        let result = self
            .runner()
            .run("order", context(), &CancellationHandle::new(), Policy::Stop)
            .await;
        assert!(
            matches!(&result, Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == "merchant-42"),
            "{result:?}"
        );
        assert_eq!(self.effects(), "refund\n");
    }
}

fn context() -> NodeContext {
    NodeContext {
        application_id: "shop".into(),
        runtime_id: "workflow".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "order".into(),
        node_id: "cancel".into(),
        step_id: "cancel-order".into(),
        attempt: 1,
        input: Value::Null,
        state: RunState::new(Value::Null),
        metadata: Default::default(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    }
}

#[tokio::test]
async fn compensation_reverses_order_and_replays_without_effects() {
    let order = Order::create("void").await;
    for _ in 0..2 {
        let report = order
            .runner()
            .run("order", context(), &CancellationHandle::new(), Policy::Stop)
            .await
            .unwrap();
        assert_eq!(report.attempted, 2);
        assert!(report.failures.is_empty());
        assert_eq!(order.effects(), "void\nrelease\n");
    }
}

#[tokio::test]
async fn compensation_manual_replay_preserves_the_failed_node() {
    let order = Order::create("denied").await;
    let run = || async {
        order
            .runner()
            .run(
                "order",
                context(),
                &CancellationHandle::new(),
                Policy::ManualIntervention,
            )
            .await
            .unwrap()
    };
    let original = run().await;
    assert!(original.manual_intervention_required);
    assert_eq!(original.failures[0].compensation_node_id, "denied");
    assert_eq!(run().await, original);
    assert_eq!(order.effects(), "denied\n");
}

#[tokio::test]
async fn compensation_resumes_after_merchant_confirmation() {
    let order = Order::create("refund").await;
    order.pending().await;
    std::fs::write(order.0.path().join("merchant-42"), "settled").unwrap();
    let report = order
        .runner()
        .run("order", context(), &CancellationHandle::new(), Policy::Stop)
        .await
        .unwrap();
    assert_eq!(report.attempted, 2);
    assert!(report.failures.is_empty());
    assert_eq!(order.effects(), "refund\nrelease\n");
}

#[tokio::test]
async fn compensation_missing_receipt_never_reissues_or_crosses_tenants() {
    let order = Order::create("refund").await;
    order.pending().await;
    let mut other = context();
    other.tenant_id = "other".into();
    assert!(order
        .runner()
        .run("order", other, &CancellationHandle::new(), Policy::Stop)
        .await
        .is_err());
    order.pending().await;
}
