use async_trait::async_trait;
use parrot_orchestration_core::{NodeContext, NodeOutcome, NodeSpec, OrchestrationValue, RunState};
use parrot_orchestration_durable::{FileCompensationStack, FileCompensationStateStore};
use parrot_orchestration_runtime::{
    CancellationHandle, DurableNamespace, NodeError, NodeExecutor, RuntimeError,
};
use parrot_workflow_core::{
    compensation::{CompensationAction, CompensationReceipt, CompensationScope},
    CompensationEntry, CompensationRunRecord, CompensationRunStatus, CompensationStack,
    CompensationStateStore, MemoryCompensationStateStore,
};
use parrot_workflow_runtime::{CompensationFailurePolicy, CompensationRunner};
use std::{io::Write, path::PathBuf, sync::Arc};

fn namespace() -> DurableNamespace {
    DurableNamespace::new("workflow", "rt", "tenant", "order")
}

fn claim_scope() -> CompensationScope {
    CompensationScope {
        application_id: "workflow".into(),
        runtime_id: "rt".into(),
        tenant_id: "tenant".into(),
        run_id: "order".into(),
        flow_version: 1,
        policy: CompensationFailurePolicy::Stop,
    }
}

#[tokio::test]
async fn scoped_stack_rejects_foreign_first_claim_and_activity_registration() {
    let dir = tempfile::tempdir().unwrap();
    let stack = FileCompensationStack::new_scoped(dir.path(), &namespace());
    let valid = claim_scope();
    let mut key = parrot_workflow_core::activity::ActivityKey {
        application_id: valid.application_id.clone(),
        runtime_id: valid.runtime_id.clone(),
        tenant_id: valid.tenant_id.clone(),
        run_id: valid.run_id.clone(),
        flow_version: 1,
        activity_id: "refund".into(),
        step_id: "payment".into(),
    };
    key.tenant_id = "foreign".into();
    assert!(stack.register(key.clone(), entry("refund")).await.is_err());
    assert!(stack.registered(&key, &entry("refund")).await.is_err());
    stack.push("order", entry("refund")).await.unwrap();
    for axis in 0..4 {
        let mut other = valid.clone();
        [
            &mut other.application_id,
            &mut other.runtime_id,
            &mut other.tenant_id,
            &mut other.run_id,
        ][axis]
            .push('2');
        assert!(stack.claim(&other, true).await.is_err(), "axis {axis}");
    }
    let CompensationAction::Dispatch(claim) = stack.claim(&valid, true).await.unwrap().action
    else {
        panic!("valid claimant must own first dispatch")
    };
    stack
        .record(&claim, CompensationReceipt::Completed)
        .await
        .unwrap();
    assert_eq!(
        stack.claim(&valid, false).await.unwrap().action,
        CompensationAction::Finished
    );
}

#[tokio::test]
async fn fixed_run_rejects_foreign_run_only_operations() {
    let dir = tempfile::tempdir().unwrap();
    let stack = FileCompensationStack::new_scoped(dir.path(), &namespace());
    let state = FileCompensationStateStore::new_scoped(dir.path(), &namespace());
    assert!(stack.push("other", entry("refund")).await.is_err());
    assert!(stack.pop("other").await.is_err());
    assert!(stack.clear("other").await.is_err());
    let pending = projection(CompensationRunStatus::Pending);
    assert!(state.get(&pending.run_id).await.is_err());
    assert!(state.save(pending).await.is_err());
    assert!(state.get("order").await.unwrap().is_none());
}

#[tokio::test]
async fn mismatched_projection_is_rejected_before_dispatch() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Counter(AtomicUsize);
    #[async_trait]
    impl NodeExecutor for Counter {
        async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(completed())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let stack = Arc::new(FileCompensationStack::new_scoped(dir.path(), &namespace()));
    stack.push("order", entry("refund")).await.unwrap();
    let mut other = namespace();
    other.tenant_id = "foreign".into();
    let state = Arc::new(FileCompensationStateStore::new_scoped(dir.path(), &other));
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let runner =
        CompensationRunner::new(stack.clone(), counter.clone()).with_state_store(state.clone());
    assert!(runner
        .run(
            "order",
            context(),
            &CancellationHandle::new(),
            CompensationFailurePolicy::Stop
        )
        .await
        .is_err());
    assert!(state.get("order").await.unwrap().is_none());
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);
    assert_eq!(stack.pop("order").await.unwrap().unwrap(), entry("refund"));
}

fn projection(status: CompensationRunStatus) -> CompensationRunRecord {
    use CompensationRunStatus::*;
    CompensationRunRecord {
        run_id: format!("order-{status:?}"),
        status,
        original_error: Some("checkout failed".into()),
        attempted: if status == Pending { 0 } else { 2 },
        failures: if matches!(status, Failed | ManualIntervention | Running) {
            vec!["refund refused".into()]
        } else {
            vec![]
        },
        updated_unix_ms: 1,
    }
}

#[tokio::test]
async fn tenant_scoped_store_accepts_multiple_runs_and_rejects_wrong_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let mut tenant = namespace();
    tenant.run_id.clear();
    let stack = FileCompensationStack::new_scoped(dir.path(), &tenant);
    let state = FileCompensationStateStore::new_scoped(dir.path(), &tenant);
    for id in ["order", "order-2"] {
        let mut ctx = context();
        ctx.run_id = id.into();
        stack.validate_stack_context(&ctx).unwrap();
        state.validate_state_context(&ctx).unwrap();
        stack.push(id, entry(id)).await.unwrap();
        let mut saved = projection(CompensationRunStatus::Pending);
        saved.run_id = id.into();
        state.save(saved.clone()).await.unwrap();
        ctx.tenant_id = "other".into();
        assert!(stack.validate_stack_context(&ctx).is_err());
        assert!(state.validate_state_context(&ctx).is_err());
        assert_eq!(state.get(id).await.unwrap(), Some(saved));
    }
    for id in ["order-2", "order"] {
        assert_eq!(stack.pop(id).await.unwrap(), Some(entry(id)));
    }
}

async fn check_projection(store: &dyn CompensationStateStore) {
    use CompensationRunStatus::*;
    for status in [Pending, Running, Failed, ManualIntervention, Completed] {
        let saved = projection(status);
        store.save(saved.clone()).await.unwrap();
        let mut conflict = saved.clone();
        conflict.original_error = Some("another cause".into());
        assert!(store.save(conflict).await.is_err(), "{status:?} lost cause");
        if status != Pending {
            let mut earlier = saved.clone();
            earlier.attempted -= 1;
            assert!(store.save(earlier).await.is_err());
        }
        if !saved.failures.is_empty() {
            let mut changed = saved.clone();
            changed.failures[0] = "other".into();
            assert!(store.save(changed).await.is_err());
        }
        if matches!(status, Failed | ManualIntervention | Completed) {
            let mut retry = saved.clone();
            retry.updated_unix_ms += 100;
            store.save(retry).await.unwrap();
            let mut stale = saved.clone();
            stale.status = Running;
            stale.attempted += 1;
            assert!(store.save(stale).await.is_err());
        }
        assert_eq!(
            store.get(&saved.run_id).await.unwrap().as_ref(),
            Some(&saved)
        );
    }
}

#[tokio::test]
async fn memory_projection_never_replaces_the_original_cause_or_terminal_receipt() {
    check_projection(&MemoryCompensationStateStore::default()).await;
}

#[tokio::test]
async fn file_projection_never_replaces_the_original_cause_or_terminal_receipt() {
    let dir = tempfile::tempdir().unwrap();
    check_projection(&FileCompensationStateStore::new(dir.path())).await;
}

#[tokio::test]
async fn running_projection_only_adds_failures_for_new_receipts() {
    let store = MemoryCompensationStateStore::default();
    let mut running = projection(CompensationRunStatus::Running);
    running.attempted = 3;
    running.failures.clear();
    store.save(running.clone()).await.unwrap();
    running.failures.push("third failed".into());
    assert!(store.save(running.clone()).await.is_err());
    running.status = CompensationRunStatus::Failed;
    running.failures.push("extra failure".into());
    assert!(store.save(running.clone()).await.is_err());
    running.failures.pop();
    store.save(running).await.unwrap();
}

#[tokio::test]
async fn competing_file_writers_cannot_reopen_a_failed_run() {
    let dir = tempfile::tempdir().unwrap();
    let a = FileCompensationStateStore::new(dir.path());
    let b = FileCompensationStateStore::new(dir.path());
    let mut failed = projection(CompensationRunStatus::Failed);
    let mut running = failed.clone();
    running.status = CompensationRunStatus::Running;
    running.failures.clear();
    a.save(running.clone()).await.unwrap();
    let mut other = failed.clone();
    other.failures[0] = "conflicting result".into();
    let (left, right) = tokio::join!(a.save(failed.clone()), b.save(other.clone()));
    assert_ne!(left.is_ok(), right.is_ok());
    if right.is_ok() {
        failed = other;
    }
    assert!(b.save(running).await.is_err());
    let reopened = FileCompensationStateStore::new(dir.path());
    assert_eq!(reopened.get(&failed.run_id).await.unwrap(), Some(failed));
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
fn impossible_failure_history_cannot_be_replayed_or_advance_a_claim() {
    use parrot_workflow_core::compensation::CompensationLedger;
    for policy in [
        CompensationFailurePolicy::ManualIntervention,
        CompensationFailurePolicy::Continue,
    ] {
        let mut ledger = CompensationLedger::default();
        for id in ["release", "refund"] {
            ledger
                .insert(
                    "order",
                    parrot_workflow_core::CompensationRegistration {
                        step: None,
                        entry: entry(id),
                    },
                )
                .unwrap();
        }
        let scope = CompensationScope {
            application_id: "workflow".into(),
            runtime_id: "rt".into(),
            tenant_id: "tenant".into(),
            run_id: "order".into(),
            flow_version: 1,
            policy,
        };
        let mut record = projection(CompensationRunStatus::ManualIntervention);
        record.run_id = "order".into();
        record.attempted = 1;
        if policy == CompensationFailurePolicy::Continue {
            record.status = CompensationRunStatus::Failed;
            record.failures.push("release failed".into());
            record.attempted = 2;
        }
        for reason in &record.failures {
            let CompensationAction::Dispatch(claim) = ledger.claim(&scope, true).unwrap().action
            else {
                panic!("expected exclusive claim")
            };
            ledger
                .record(&claim, CompensationReceipt::Failed(reason.clone()))
                .unwrap();
        }
        ledger.verify_terminal(&scope, &record).unwrap();
        let mut corrupt = ledger.clone();
        let CompensationLedger::Running { failures, .. } = &mut corrupt else {
            unreachable!()
        };
        failures[0].compensation_node_id = "release".into();
        assert!(corrupt.terminal_failures(&scope, &record).is_err());
        assert!(corrupt.claim(&scope, false).is_err());
        record.run_id = "other".into();
        assert!(ledger.terminal_failures(&scope, &record).is_err());
    }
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
