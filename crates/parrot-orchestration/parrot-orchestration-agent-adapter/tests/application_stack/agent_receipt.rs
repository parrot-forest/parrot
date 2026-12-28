use super::*;
use parrot_agent_durable::{FileStore, RunJournal};
use parrot_orchestration_core::NodeOutcome;
use parrot_orchestration_runtime::ResolutionProof;
use parrot_orchestration_runtime::{CheckpointStatus, CheckpointStore, MemoryCheckpointStore};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn context(app: &str) -> NodeContext {
    NodeContext {
        application_id: app.into(),
        runtime_id: "runtime".into(),
        tenant_id: "merchant".into(),
        run_id: "parent".into(),
        node_id: "agent".into(),
        step_id: "one".into(),
        flow_version: 1,
        attempt: 1,
        input: OrchestrationValue::text("order"),
        state: RunState::new(OrchestrationValue::Null),
        metadata: Default::default(),
        capabilities: Default::default(),
        trace: Default::default(),
        budget: BudgetSnapshot::new(10, 10000),
        deadline_unix_ms: None,
    }
}

struct Billed(Arc<AtomicUsize>);
#[async_trait]
impl AgentNodeExecutor for Billed {
    async fn execute(
        &self,
        _: &AgentNodeDefinition,
        ctx: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        parrot_agent_runtime::RunUsage::charge(parrot_agent_core::UsageTotals {
            calls: 2,
            bytes: 32,
            cost_micros: 123,
            ..Default::default()
        })
        .unwrap();
        Ok(NodeResult {
            output: ctx.state.value,
            events: vec![],
        })
    }
}

fn build(
    calls: &Arc<AtomicUsize>,
    journal: Arc<MemoryStore>,
    store: Arc<dyn ChildRunStore>,
) -> WorkflowRuntime {
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_journal(journal)
        .with_child_run_store(store);
    WorkflowRuntime::new(
        workflow_definition(vec![workflow_node("agent", ACTIVITY)], vec![]),
        workflow_registry(Arc::new(activity)),
    )
    .unwrap()
}

#[tokio::test]
async fn unknown_completed_journal_settles_parent_exactly_once() {
    let ledger = Arc::new(MemoryStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let first = build(
        &calls,
        ledger.clone(),
        Arc::new(TerminalCasFailureStore {
            inner: (*ledger).clone(),
        }),
    );
    let store = Arc::new(MemoryCheckpointStore::default());
    let token = CancellationHandle::new();
    let error = first
        .run_with_cancel_and_budget_context_and_checkpoint(
            "order",
            OrchestrationValue::text("paid"),
            &token,
            BudgetSnapshot {
                max_external_calls: 9,
                max_bytes: 250,
                max_cost_micros: 500,
                ..BudgetSnapshot::new(10, 5000)
            },
            RunContextOverrides::default(),
            store.clone(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, RuntimeError::Unknown { .. }), "{error:?}");
    let cp = store.load("order").await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::Unknown { .. }));
    let activity = &cp.active_nodes[0];
    let id = format!("order/agent/agent/{}", activity.context.step_id);
    let op = format!("order:{}", activity.context.step_id);
    let new = build(&calls, ledger.clone(), ledger.clone());
    let rt = new.inline_runtime();
    assert!(
        rt.has_ready_receipt(&cp).await.unwrap(),
        "verified Agent Journal was not discovered"
    );
    assert_eq!(
        ledger.get(&id).await.unwrap().unwrap().status,
        ChildRunStatus::Running
    );
    assert_eq!(ledger.revision(&id).await.unwrap(), 0);
    assert!(rt
        .resume_from_checkpoint_with_resolution(
            cp.clone(),
            &op,
            OrchestrationValue::text("substitute"),
            &token,
            true,
            store.clone()
        )
        .await
        .is_err());
    let result = rt
        .resume_ready_checkpoint(cp.clone(), &token, true, store.clone(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("paid"));
    assert_eq!(result.steps, 2);
    assert_eq!(ledger.revision(&id).await.unwrap(), 1);
    let terminal = store.load("order").await.unwrap().unwrap();
    let saved = terminal.admission.as_ref().unwrap();
    assert!(saved.child_reservations.is_empty());
    assert_eq!(saved.budget.consumed_external_calls, 2);
    assert_eq!(saved.budget.consumed_bytes, 32);
    assert_eq!(saved.budget.consumed_cost_micros, 123);
    assert!(rt
        .resume_ready_checkpoint(cp, &token, true, store.clone(), None)
        .await
        .is_err());
    assert_eq!(store.load("order").await.unwrap().unwrap(), terminal);
    assert_eq!(ledger.revision(&id).await.unwrap(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn file_reopen_checks_output_before_cas_and_rejects_changed_admission() {
    let path = std::env::temp_dir().join(format!("receipt-{}", uuid::Uuid::new_v4()));
    let calls = Arc::new(AtomicUsize::new(0));
    let runner = child_runner(Arc::new(Billed(calls.clone())));
    let ctx = context("shop");
    let node = workflow_node("agent", ACTIVITY);
    let id = "parent/agent/agent/one";
    let op = "parent:one";
    {
        let store = FileStore::open(&path).unwrap();
        let activity = AgentActivity::new(runner.clone())
            .with_journal(Arc::new(store.clone()))
            .with_child_run_store(Arc::new(TerminalCasFailureStore { inner: store }));
        assert!(matches!(
            activity.execute(&node, ctx.clone()).await.unwrap(),
            NodeOutcome::Unknown { .. }
        ));
    }
    let store = Arc::new(FileStore::open_existing(&path).unwrap());
    let activity = AgentActivity::new(runner)
        .with_journal(store.clone())
        .with_child_run_store(store.clone());
    for field in 0..6 {
        let mut changed = ctx.clone();
        match field {
            0 => changed.tenant_id = "other".into(),
            1 => changed.input = OrchestrationValue::text("other"),
            2 => changed.flow_version += 1,
            3 => changed.budget.max_cost_micros = 122,
            4 => changed.application_id = "other".into(),
            _ => changed.runtime_id = "other".into(),
        }
        assert!(activity
            .resolution_proof(&node, &changed, op)
            .await
            .is_err());
    }
    assert!(activity
        .confirm_resolution(&node, &ctx, op, &OrchestrationValue::text("other"))
        .await
        .is_err());
    assert_eq!(store.revision(id).await.unwrap(), 0);
    assert_eq!(
        store.get(id).await.unwrap().unwrap().status,
        ChildRunStatus::Running
    );
    let (a, b) = tokio::join!(
        activity.recover_attempt(&node, &ctx),
        activity.recover_attempt(&node, &ctx)
    );
    for result in [a, b] {
        assert!(
            matches!(result.unwrap(),Some(NodeOutcome::Completed {output,..}) if output == ctx.input)
        );
    }
    let reopened = Arc::new(FileStore::open_existing(&path).unwrap());
    assert_eq!(reopened.revision(id).await.unwrap(), 1);
    let reader = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_journal(reopened.clone())
        .with_child_run_store(reopened);
    assert!(matches!(
        reader.resolution_proof(&node, &ctx, op).await.unwrap(),
        ResolutionProof::Metered { steps: 1, .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn old_unbound_child_and_missing_receipts_never_authorize_recovery() {
    let calls = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(MemoryStore::default());
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_child_run_store(store.clone());
    let node = workflow_node("agent", ACTIVITY);
    let ctx = context("shop");
    let id = "parent/agent/agent/one";
    assert!(matches!(
        activity.recover_attempt(&node, &ctx).await.unwrap(),
        Some(NodeOutcome::Unknown { .. })
    ));
    assert!(store.get(id).await.unwrap().is_none());
    store
        .admit(ChildRunRecord {
            child_run_id: id.into(),
            parent_run_id: ctx.run_id.clone(),
            node_id: ctx.node_id.clone(),
            step_id: ctx.step_id.clone(),
            status: ChildRunStatus::Completed,
            result: Some(AgentValue::Text("unverified".into())),
            error: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        activity
            .resolution_proof(&node, &ctx, "parent:one")
            .await
            .unwrap(),
        ResolutionProof::Pending
    ));
    assert_eq!(store.revision(id).await.unwrap(), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn journal_cannot_expand_or_exceed_admission_or_conflict_with_child() {
    let calls = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(MemoryStore::default());
    let node = workflow_node("agent", ACTIVITY);
    let mut ctx = context("shop");
    ctx.budget.max_cost_micros = 500;
    let runner = child_runner(Arc::new(Billed(calls.clone())));
    let activity = AgentActivity::new(runner.clone())
        .with_journal(store.clone())
        .with_child_run_store(store.clone());
    assert!(matches!(
        activity.execute(&node, ctx.clone()).await.unwrap(),
        NodeOutcome::Completed { .. }
    ));
    let saved = store.restore("parent/agent/agent/one").await.unwrap();
    for field in 0..3 {
        let mut run = saved.clone();
        run.checkpoint.version = 0;
        match field {
            0 => run.usage.as_mut().unwrap().limit.max_cost_micros += 1,
            1 => run.checkpoint.state.version = 0,
            _ => run.checkpoint.state.value = AgentValue::Text("substituted".into()),
        }
        let journal = Arc::new(MemoryStore::default());
        journal.commit(&mut run).await.unwrap();
        let reader = AgentActivity::new(runner.clone())
            .with_journal(journal)
            .with_child_run_store(store.clone());
        assert!(
            reader
                .resolution_proof(&node, &ctx, "parent:one")
                .await
                .is_err(),
            "field {field}"
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
