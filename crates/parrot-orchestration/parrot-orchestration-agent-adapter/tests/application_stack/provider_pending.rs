use super::*;
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError,
};
use parrot_agent_providers::{text_request, MockProvider};
use parrot_agent_runtime::ProviderNodeAdapter;

const CHILD: &str = "parent/agent/agent/one";
const OP: &str = "parent:one";

pub(crate) struct Lost(MockProvider);

#[async_trait]
impl Provider for Lost {
    fn id(&self) -> &str {
        self.0.id()
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        self.0.capabilities()
    }
    fn input_byte_reservation(&self, _: &ModelRequest) -> Result<u64, ProviderError> {
        Ok(12)
    }
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError> {
        self.0.complete(request).await
    }
}

fn report() -> AgentActivityReconciliation {
    AgentActivityReconciliation::Completed {
        output: AgentValue::Text("unconfirmed".into()),
    }
}

fn reader<S: RunJournal + ChildRunStore + 'static>(store: Arc<S>) -> AgentActivity {
    let runner = GraphRunner::new(agent_graph())
        .unwrap()
        .with_journal(store.clone());
    AgentActivity::new(Arc::new(runner)).with_child_run_store(store)
}

async fn pending<S: RunJournal + ChildRunStore + 'static>(store: Arc<S>, app: &str) -> Arc<Lost> {
    pending_with_ledger(store.clone(), store, app).await
}

pub(crate) async fn pending_with_ledger(
    store: Arc<dyn RunJournal>,
    ledger: Arc<dyn ChildRunStore>,
    app: &str,
) -> Arc<Lost> {
    let provider = Arc::new(Lost(MockProvider::new("paid")));
    provider.0.push_response(Err(ProviderError::Timeout));
    let runner = child_runner(Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock")));
    let activity = AgentActivity::new(runner)
        .with_journal(store.clone())
        .with_child_run_store(ledger.clone());
    assert!(
        matches!(activity.execute(&workflow_node("agent", ACTIVITY),context(app)).await.unwrap(),
        NodeOutcome::Unknown { operation_id, .. } if operation_id == OP)
    );
    assert_eq!(
        store
            .restore(CHILD)
            .await
            .unwrap()
            .status
            .pending_provider(),
        Some(("paid", "parent/agent/agent/one:step:1", 12))
    );
    assert_eq!(
        ledger.get(CHILD).await.unwrap().unwrap().status,
        ChildRunStatus::Running
    );
    provider
}

pub(crate) async fn omitted_journal(
    first: Arc<dyn ChildRunStore>,
    peer: Arc<dyn ChildRunStore>,
    app: &str,
) {
    let journal = Arc::new(MemoryStore::default());
    let driver = pending_with_ledger(journal.clone(), first, app).await;
    check_split_recovery(journal, driver, peer, app).await;
}

pub(crate) async fn check_split_recovery(
    journal: Arc<MemoryStore>,
    driver: Arc<Lost>,
    peer: Arc<dyn ChildRunStore>,
    app: &str,
) {
    let runner = Arc::new(GraphRunner::new(agent_graph()).unwrap());
    let missing = AgentActivity::new(runner.clone()).with_child_run_store(peer.clone());
    for outcome in [
        report(),
        AgentActivityReconciliation::Cancelled {
            reason: "unverified".into(),
        },
    ] {
        let result = missing.reconcile_child(CHILD, outcome).await;
        assert!(
            result.is_err(),
            "missing Journal settled pending child: {result:?}"
        );
        assert_eq!(peer.revision(CHILD).await.unwrap(), 0);
    }
    let confirmed = AgentActivity::new(runner)
        .with_journal(journal.clone())
        .with_child_run_store(peer.clone());
    let saved = journal.restore(CHILD).await.unwrap();
    let mut bill = MockProvider::response(
        &text_request(format!("{CHILD}:step:1"), "order"),
        "settled",
        "paid",
    );
    bill.usage.output_bytes = 4;
    confirmed
        .runner()
        .resolve_provider_receipt(CHILD, saved.checkpoint.version, bill)
        .await
        .unwrap();
    let ctx = context(app);
    let node = workflow_node("agent", ACTIVITY);
    assert!(matches!(
        confirmed.recover_attempt(&node, &ctx).await.unwrap(),
        Some(NodeOutcome::Completed { .. })
    ));
    assert_eq!(
        missing.resolution_proof(&node, &ctx, OP).await.unwrap(),
        ResolutionProof::Pending
    );
    assert!(matches!(missing.execute(&node,ctx.clone()).await.unwrap(),
        NodeOutcome::Unknown { operation_id, .. } if operation_id == OP));
    assert!(
        matches!(confirmed.resolution_proof(&node, &ctx, OP).await.unwrap(),
        ResolutionProof::Metered { usage, .. } if usage.bytes == 16 && usage.external_calls == 1)
    );
    assert_eq!(peer.revision(CHILD).await.unwrap(), 1);
    assert_eq!(driver.0.call_count(), 1);
}

#[tokio::test]
async fn omitted_journal_memory() {
    let store = Arc::new(MemoryStore::default());
    omitted_journal(store.clone(), store, "shop").await;
}

async fn legacy_split(prior_default: bool) {
    let root = std::env::temp_dir().join(format!("legacy-ledger-{}", uuid::Uuid::new_v4()));
    let journal = Arc::new(MemoryStore::default());
    let first = Arc::new(FileStore::open(&root).unwrap());
    let driver = pending_with_ledger(journal.clone(), first, "shop").await;
    let path = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "json"))
        .unwrap();
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let mut old = serde_json::json!({
        "record": saved["record"], "revision": saved["revision"], "binding": saved["binding"]
    });
    if prior_default {
        old["journal_required"] = false.into();
    }
    std::fs::write(path, serde_json::to_vec(&old).unwrap()).unwrap();
    let peer = Arc::new(FileStore::open_existing(&root).unwrap());
    check_split_recovery(journal, driver, peer, "shop").await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn legacy_split_file_without_flag() {
    legacy_split(false).await;
}

#[tokio::test]
async fn legacy_split_file_with_old_default() {
    legacy_split(true).await;
}

#[tokio::test]
async fn omitted_journal_file() {
    let root = std::env::temp_dir().join(format!("split-ledger-{}", uuid::Uuid::new_v4()));
    let first = Arc::new(FileStore::open(&root).unwrap());
    let peer = Arc::new(FileStore::open_existing(&root).unwrap());
    omitted_journal(first, peer, "shop").await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn external_report_cannot_settle_a_pending_provider() {
    for outcome in [
        report(),
        AgentActivityReconciliation::Failed {
            reason: "early".into(),
        },
        AgentActivityReconciliation::Cancelled {
            reason: "early".into(),
        },
    ] {
        let store = Arc::new(MemoryStore::default());
        pending(store.clone(), "shop").await;
        let result = reader(store.clone()).reconcile_child(CHILD, outcome).await;
        assert!(
            result.is_err(),
            "external report overrode pending provider: {result:?}"
        );
        assert_eq!(store.revision(CHILD).await.unwrap(), 0);
    }
}

async fn conflicting() -> AgentActivity {
    let store = Arc::new(MemoryStore::default());
    pending(store.clone(), "shop").await;
    // A second writer has only the relationship ledger and no execution Journal.
    let mut record = store.get(CHILD).await.unwrap().unwrap();
    record.status = ChildRunStatus::Completed;
    record.result = Some(AgentValue::Text("unconfirmed".into()));
    store.update_if_revision(record, 0).await.unwrap();
    reader(store)
}

#[tokio::test]
async fn duplicate_dispatch_requires_the_journal() {
    let result = conflicting()
        .await
        .execute(&workflow_node("agent", ACTIVITY), context("shop"))
        .await
        .unwrap();
    assert!(
        matches!(&result,NodeOutcome::Unknown{operation_id,..} if operation_id == OP),
        "duplicate accepted unconfirmed output: {result:?}"
    );
}

#[tokio::test]
async fn checkpoint_inspection_requires_the_journal() {
    let reader = conflicting().await;
    let ctx = context("shop");
    let node = workflow_node("agent", ACTIVITY);
    let proof = reader.resolution_proof(&node, &ctx, OP).await.unwrap();
    assert_eq!(
        proof,
        ResolutionProof::Pending,
        "child ledger replaced pending proof"
    );
    assert!(matches!(reader.recover_attempt(&node,&ctx).await.unwrap(),
        Some(NodeOutcome::Unknown { operation_id, .. }) if operation_id==OP));
    assert!(reader
        .confirm_resolution(&node, &ctx, OP, &OrchestrationValue::text("unconfirmed"))
        .await
        .is_err());
}

pub(crate) async fn settle<S: RunJournal + ChildRunStore + 'static>(
    first: Arc<S>,
    reopened: Arc<S>,
    app: &str,
) {
    let provider = pending(first, app).await;
    let activity = reader(reopened.clone());
    assert!(activity.reconcile_child(CHILD, report()).await.is_err());
    let ctx = context(app);
    let node = workflow_node("agent", ACTIVITY);
    let journal = reopened.restore(CHILD).await.unwrap();
    assert_eq!(
        activity.resolution_proof(&node, &ctx, OP).await.unwrap(),
        ResolutionProof::Pending
    );
    let mut bill = MockProvider::response(
        &text_request(format!("{CHILD}:step:1"), "order"),
        "settled",
        "paid",
    );
    bill.usage.input_bytes = 3;
    bill.usage.output_bytes = 4;
    bill.usage.estimated_cost_micros = 23;
    activity
        .runner()
        .resolve_provider_receipt(CHILD, journal.checkpoint.version, bill)
        .await
        .unwrap();
    let proof = activity.resolution_proof(&node, &ctx, OP).await.unwrap();
    let ResolutionProof::Metered {
        output,
        usage,
        steps,
    } = proof
    else {
        panic!("missing usage")
    };
    assert_eq!(output, OrchestrationValue::text("settled"));
    assert_eq!(
        (usage.bytes, usage.external_calls, usage.cost_micros, steps),
        (16, 1, 23, 1)
    );
    assert_eq!(reopened.revision(CHILD).await.unwrap(), 0);
    assert!(
        matches!(activity.recover_attempt(&node,&ctx).await.unwrap(),
        Some(NodeOutcome::Completed {output: value,..}) if value==output)
    );
    let attempt = activity.child_attempt().unwrap();
    assert!(matches!(attempt.execute(&node,ctx.clone()).await.unwrap(),
        NodeOutcome::Completed {output: value,..} if value==output));
    assert_eq!(attempt.child_steps(), Some(1));
    assert_eq!(
        attempt.usage(&node, &ctx, &output, Default::default()),
        usage
    );
    assert_eq!(reopened.revision(CHILD).await.unwrap(), 1);
    assert_eq!(provider.0.call_count(), 1);
}

#[tokio::test]
async fn verified_receipt_restores_full_meter() {
    let ledger = Arc::new(MemoryStore::default());
    settle(ledger.clone(), ledger, "shop").await;
}

#[tokio::test]
async fn independent_files_restore_full_meter() {
    let root = std::env::temp_dir().join(format!("provider-receipt-{}", uuid::Uuid::new_v4()));
    let first = Arc::new(FileStore::open(&root).unwrap());
    let peer = Arc::new(FileStore::open_existing(&root).unwrap());
    settle(first, peer, "shop").await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn missing_journal_does_not_authorize_a_terminal_ledger() {
    let ledger = Arc::new(MemoryStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let runner = child_runner(Arc::new(Billed(calls.clone())));
    let original = AgentActivity::new(runner.clone()).with_child_run_store(ledger.clone());
    let ctx = context("shop");
    let node = workflow_node("agent", ACTIVITY);
    assert!(matches!(
        original.execute(&node, ctx.clone()).await.unwrap(),
        NodeOutcome::Completed { .. }
    ));
    let restored = AgentActivity::new(runner)
        .with_journal(Arc::new(MemoryStore::default()))
        .with_child_run_store(ledger);
    assert_eq!(
        restored.resolution_proof(&node, &ctx, OP).await.unwrap(),
        ResolutionProof::Pending
    );
    assert!(
        matches!(restored.execute(&node,ctx).await.unwrap(),NodeOutcome::Unknown { operation_id,.. } if operation_id==OP)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn parent_checkpoint_charges_the_original_reservation_once() {
    let ledger = Arc::new(MemoryStore::default());
    let provider = Arc::new(Lost(MockProvider::new("paid")));
    provider.0.push_response(Err(ProviderError::Timeout));
    let build = |activity: Arc<AgentActivity>| {
        WorkflowRuntime::new(
            workflow_definition(vec![workflow_node("agent", ACTIVITY)], vec![]),
            workflow_registry(activity),
        )
        .unwrap()
    };
    let runner = child_runner(Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock")));
    let cp = Arc::new(MemoryCheckpointStore::default());
    let token = CancellationHandle::new();
    let first = build(Arc::new(
        AgentActivity::new(runner)
            .with_journal(ledger.clone())
            .with_child_run_store(ledger.clone()),
    ));
    let result = first
        .run_with_cancel_and_budget_context_and_checkpoint(
            "order",
            OrchestrationValue::text("request"),
            &token,
            BudgetSnapshot {
                max_external_calls: 3,
                max_bytes: 250,
                max_cost_micros: 500,
                ..BudgetSnapshot::new(10, 5000)
            },
            RunContextOverrides::default(),
            cp.clone(),
        )
        .await;
    assert!(
        matches!(result, Err(RuntimeError::Unknown { .. })),
        "{result:?}"
    );
    drop(first);
    let saved = cp.load("order").await.unwrap().unwrap();
    let id = format!(
        "order/agent/agent/{}",
        saved.active_nodes[0].context.step_id
    );
    let journal = ledger.restore(&id).await.unwrap();
    let recovery = Arc::new(reader(ledger.clone()));
    let restored = build(recovery.clone());
    let rt = restored.inline_runtime();
    assert!(!rt.has_ready_receipt(&saved).await.unwrap());
    assert!(recovery.reconcile_child(&id, report()).await.is_err());
    assert_eq!(cp.load("order").await.unwrap().unwrap(), saved);
    let mut bill = MockProvider::response(
        &text_request(format!("{id}:step:1"), "request"),
        "settled",
        "paid",
    );
    bill.usage.input_bytes = 3;
    bill.usage.output_bytes = 4;
    bill.usage.estimated_cost_micros = 23;
    recovery
        .runner()
        .resolve_provider_receipt(&id, journal.checkpoint.version, bill)
        .await
        .unwrap();
    assert!(rt.has_ready_receipt(&saved).await.unwrap());
    assert_eq!(ledger.revision(&id).await.unwrap(), 0);
    let result = rt
        .resume_ready_checkpoint(saved.clone(), &token, true, cp.clone(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("settled"));
    let terminal = cp.load("order").await.unwrap().unwrap();
    let admission = terminal.admission.as_ref().unwrap();
    assert!(admission.child_reservations.is_empty());
    assert_eq!(terminal.steps, 2);
    assert_eq!(admission.budget.consumed_external_calls, 1);
    assert_eq!(admission.budget.consumed_bytes, 16);
    assert_eq!(admission.budget.consumed_cost_micros, 23);
    assert!(rt
        .resume_ready_checkpoint(saved, &token, true, cp.clone(), None)
        .await
        .is_err());
    assert_eq!(cp.load("order").await.unwrap().unwrap(), terminal);
    assert_eq!(ledger.revision(&id).await.unwrap(), 1);
    assert_eq!(provider.0.call_count(), 1);
}
