//! A fresh consumer opens the same journal on every call.
use async_trait::async_trait;
use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeContext, NodeOutcome, NodeSpec,
    OrchestrationValue as Value, SchemaDescriptor, SchemaKind, SchemaSource, TransitionCondition,
    TransitionSpec, WaitHandle,
};
use parrot_orchestration_durable::FileCheckpointStore;
use parrot_orchestration_runtime::{
    ActiveNodeOutcome, CancellationHandle, CheckpointStore, InlineRuntime, NodeError, NodeExecutor,
    NodeRegistry, RunCheckpoint, RunResult, RuntimeError,
};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Calls(Mutex<Vec<String>>);

#[async_trait]
impl NodeExecutor for Calls {
    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.0.lock().unwrap().push(node.id.clone());
        Ok(match node.id.as_str() {
            "approval" => NodeOutcome::Waiting(WaitHandle {
                key: "review".into(),
                reason: "pending approval".into(),
            }),
            "payment" => NodeOutcome::Unknown {
                operation_id: "charge".into(),
                reason: "reply lost".into(),
            },
            "stock" => NodeOutcome::Completed {
                output: Value::text("reserved"),
                state_patch: None,
            },
            "join" => NodeOutcome::Completed {
                output: ctx.input,
                state_patch: None,
            },
            _ => unreachable!(),
        })
    }
}

struct Order {
    root: tempfile::TempDir,
    calls: Arc<Calls>,
}

impl Order {
    fn runtime(&self) -> InlineRuntime {
        let schema = SchemaDescriptor {
            id: "order".into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        };
        let flow = FlowDefinition {
            id: "checkout".into(),
            version: 1,
            input_schema: schema.clone(),
            output_schema: schema.clone(),
            state_schema: schema.clone(),
            policies: ExecutionPolicies::default(),
            nodes: ["approval", "payment", "stock", "join"]
                .into_iter()
                .map(|id| NodeSpec {
                    id: id.into(),
                    kind: "order".into(),
                    version: "1".into(),
                    input_schema: schema.clone(),
                    output_schema: schema.clone(),
                    config: Value::Null,
                    execution: ExecutionProfile::Inline,
                    timeout_ms: None,
                    max_attempts: 1,
                    required_capabilities: Default::default(),
                    metadata: Default::default(),
                })
                .collect(),
            transitions: ["approval", "payment", "stock"]
                .into_iter()
                .map(|from| TransitionSpec {
                    from: from.into(),
                    to: "join".into(),
                    condition: TransitionCondition::Always,
                })
                .collect(),
        };
        InlineRuntime::new(
            "app",
            "orders",
            flow,
            NodeRegistry::default().with_executor("order", self.calls.clone()),
        )
        .unwrap()
    }

    fn store(&self) -> Arc<FileCheckpointStore> {
        Arc::new(FileCheckpointStore::new(self.root.path()))
    }

    async fn load(&self) -> RunCheckpoint {
        self.store().load("run").await.unwrap().unwrap()
    }

    async fn start() -> Self {
        let order = Self {
            root: tempfile::tempdir().unwrap(),
            calls: Arc::default(),
        };
        let status = order
            .runtime()
            .run_with_checkpoint_store(
                "run",
                Value::Null,
                &CancellationHandle::new(),
                true,
                order.store(),
            )
            .await;
        assert!(
            matches!(&status, Err(RuntimeError::Waiting { node, wait }) if node == "approval" && wait.key == "review"),
            "{status:?}"
        );
        let saved = order.load().await;
        assert_eq!(saved.active_nodes.len(), 2);
        assert!(saved.active_nodes.iter().any(|a| a.node.id == "approval"
            && matches!(&a.outcome, ActiveNodeOutcome::Waiting { wait } if wait.key == "review")));
        assert!(saved.active_nodes.iter().any(|a| a.node.id == "payment"
            && matches!(&a.outcome, ActiveNodeOutcome::Unknown { operation_id, .. } if operation_id == "charge")));
        assert!(saved.completed_nodes.contains("stock"));
        order.assert_calls(false);
        order
    }

    async fn resolve(
        &self,
        saved: RunCheckpoint,
        operation: &str,
    ) -> Result<RunResult, RuntimeError> {
        let result = if operation == "charge" {
            "paid"
        } else {
            "approved"
        };
        self.runtime()
            .resume_from_checkpoint_with_resolution(
                saved,
                operation,
                Value::text(result),
                &CancellationHandle::new(),
                true,
                self.store(),
            )
            .await
    }

    fn assert_calls(&self, done: bool) {
        let mut seen = self.calls.0.lock().unwrap().clone();
        seen.sort();
        let mut expected = vec!["approval", "payment", "stock"];
        if done {
            expected.insert(1, "join");
        }
        assert_eq!(seen, expected);
    }

    async fn finish(&self, key: &str) {
        let saved = self.load().await;
        assert_eq!(saved.active_nodes.len(), 1);
        let result = self.resolve(saved, key).await.unwrap();
        // The stock branch completed in the initial wave. Resolutions each
        // form a later logical wave, in the order in which they were applied.
        let expected = match key {
            "charge" => ["reserved", "approved", "paid"],
            "review" => ["reserved", "paid", "approved"],
            _ => unreachable!(),
        };
        assert_eq!(
            result.output,
            Value::List(expected.into_iter().map(Value::text).collect())
        );
        let terminal = self.load().await;
        assert!(terminal.completed);
        assert!(terminal.active_nodes.is_empty());
        let replay = self
            .runtime()
            .resume_from_checkpoint(terminal, &CancellationHandle::new(), true, self.store())
            .await
            .unwrap();
        assert_eq!(replay.output, result.output);
        self.assert_calls(true);
    }
}

#[tokio::test]
async fn join_payment_then_approval_replays_terminal_once() {
    let order = Order::start().await;
    let status = order.resolve(order.load().await, "charge").await;
    assert!(
        matches!(status, Err(RuntimeError::Waiting { .. })),
        "{status:?}"
    );
    order.finish("review").await;
}

#[tokio::test]
async fn join_rejects_unrelated_resolution_without_advancing() {
    let order = Order::start().await;
    let initial = order.load().await;
    assert!(order.resolve(initial.clone(), "other").await.is_err());
    assert_eq!(order.load().await, initial);
    order.assert_calls(false);
}

#[tokio::test]
async fn join_older_snapshot_cannot_replace_a_committed_sibling() {
    let order = Order::start().await;
    let initial = order.load().await;
    let status = order.resolve(initial.clone(), "charge").await;
    assert!(
        matches!(status, Err(RuntimeError::Waiting { .. })),
        "{status:?}"
    );
    let newer = order.load().await;
    assert!(order.resolve(initial, "review").await.is_err());
    assert_eq!(order.load().await, newer);
    order.assert_calls(false);
    order.finish("review").await;
}

#[tokio::test]
async fn join_approval_keeps_unknown_payment_until_receipt() {
    let order = Order::start().await;
    let status = order.resolve(order.load().await, "review").await;
    assert!(
        matches!(&status, Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == "charge"),
        "{status:?}"
    );
    order.assert_calls(false);
    order.finish("charge").await;
}
