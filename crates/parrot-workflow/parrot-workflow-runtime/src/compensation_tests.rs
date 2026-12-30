use super::*;
use parrot_orchestration_core::{NodeFailure, RunState, SuspendReason};
use parrot_workflow_core::{
    CompensationRunStatus, MemoryCompensationStack, MemoryCompensationStateStore,
};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Reply(NodeOutcome, AtomicUsize);
#[async_trait]
impl NodeExecutor for Reply {
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.1.fetch_add(1, Ordering::SeqCst);
        Ok(self.0.clone())
    }
}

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

async fn stack() -> Arc<MemoryCompensationStack> {
    let stack = Arc::new(MemoryCompensationStack::default());
    for id in ["release", "refund"] {
        stack
            .push(
                "order",
                CompensationEntry {
                    source_activity_id: id.into(),
                    compensation_node_id: id.into(),
                    input: OrchestrationValue::Null,
                    completed_sequence: 1,
                },
            )
            .await
            .unwrap();
    }
    stack
}

#[tokio_orchestration::test]
async fn unresolved_refund_cannot_advance_or_be_reported_as_success() {
    for outcome in [
        NodeOutcome::Unknown {
            operation_id: "refund-42".into(),
            reason: "lost ack".into(),
        },
        NodeOutcome::Waiting(WaitHandle {
            key: "receipt".into(),
            reason: "waiting".into(),
        }),
        NodeOutcome::Suspended(SuspendReason {
            reason: "review".into(),
        }),
        NodeOutcome::Cancelled,
    ] {
        let executor = Arc::new(Reply(outcome.clone(), AtomicUsize::new(0)));
        let store = Arc::new(MemoryCompensationStateStore::default());
        let stack = stack().await;
        for _ in 0..2 {
            let runner = CompensationRunner::new(stack.clone(), executor.clone())
                .with_state_store(store.clone());
            let result = runner
                .run(
                    "order",
                    context(),
                    &CancellationHandle::new(),
                    CompensationFailurePolicy::Continue,
                )
                .await;
            assert!(result.is_err(), "{outcome:?} became {result:?}");
            if matches!(outcome, NodeOutcome::Unknown { .. }) {
                assert!(
                    matches!(result, Err(RuntimeError::Unknown {operation_id, ..}) if operation_id == "refund-42")
                );
            }
            assert_ne!(
                store.get("order").await.unwrap().unwrap().status,
                CompensationRunStatus::Completed
            );
            assert_eq!(executor.1.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio_orchestration::test]
async fn failed_outcome_obeys_failure_policy_and_survives_restart() {
    for policy in [
        CompensationFailurePolicy::Stop,
        CompensationFailurePolicy::Continue,
        CompensationFailurePolicy::ManualIntervention,
    ] {
        let executor = Arc::new(Reply(
            NodeOutcome::Failed(NodeFailure {
                code: "denied".into(),
                message: "refund denied".into(),
                retryable: false,
            }),
            AtomicUsize::new(0),
        ));
        let store = Arc::new(MemoryCompensationStateStore::default());
        let stack = stack().await;
        let mut first_report = None;
        for _ in 0..2 {
            let runner = CompensationRunner::new(stack.clone(), executor.clone())
                .with_state_store(store.clone());
            let result = runner
                .run("order", context(), &CancellationHandle::new(), policy)
                .await;
            let record = store.get("order").await.unwrap().unwrap();
            assert_ne!(record.status, CompensationRunStatus::Completed);
            match policy {
                CompensationFailurePolicy::Stop => {
                    assert!(matches!(result, Err(RuntimeError::NodeFailed { .. })))
                }
                CompensationFailurePolicy::Continue => {
                    assert_eq!(result.unwrap().failures.len(), 2)
                }
                CompensationFailurePolicy::ManualIntervention => {
                    let report = result.unwrap();
                    assert!(report.manual_intervention_required);
                    assert_eq!(report.attempted, 1);
                    assert_eq!(report.failures.len(), 1);
                    assert_eq!(report.failures[0].compensation_node_id, "refund");
                    assert_eq!(report.failures[0].reason, "denied: refund denied");
                    if let Some(first) = &first_report {
                        assert_eq!(first, &report);
                    } else {
                        first_report = Some(report);
                    }
                }
            }
            assert_eq!(
                executor.1.load(Ordering::SeqCst),
                if policy == CompensationFailurePolicy::Continue {
                    2
                } else {
                    1
                }
            );
        }
    }
}

#[tokio_orchestration::test]
async fn cancellation_before_dispatch_keeps_the_stack_intact() {
    let stack = stack().await;
    let executor = Arc::new(Reply(NodeOutcome::Cancelled, AtomicUsize::new(0)));
    let runner = CompensationRunner::new(stack.clone(), executor.clone());
    let cancel = CancellationHandle::new();
    cancel.cancel();
    assert!(matches!(
        runner
            .run("order", context(), &cancel, CompensationFailurePolicy::Stop)
            .await,
        Err(RuntimeError::Cancelled(_))
    ));
    assert_eq!(executor.1.load(Ordering::SeqCst), 0);
    assert_eq!(
        stack
            .pop("order")
            .await
            .unwrap()
            .unwrap()
            .compensation_node_id,
        "refund"
    );
}
