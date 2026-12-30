use super::*;
use parrot_agent_durable::{FileStore, Journal, JournalStatus, RunJournal};
use parrot_orchestration_core::NodeOutcome;
use parrot_orchestration_runtime::ResolutionProof;
use parrot_orchestration_runtime::{CheckpointStatus, CheckpointStore, MemoryCheckpointStore};
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "deadline.rs"]
mod deadline;

#[path = "child_ack.rs"]
mod child_ack;

#[cfg(feature = "receipt-http")]
#[path = "provider_pending.rs"]
pub(super) mod provider_pending;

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

struct BilledStop {
    calls: Arc<AtomicUsize>,
    cancel: bool,
}

#[async_trait]
impl AgentNodeExecutor for BilledStop {
    async fn execute(
        &self,
        node: &AgentNodeDefinition,
        ctx: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        let id = ctx.run_id.clone();
        Billed(self.calls.clone()).execute(node, ctx).await?;
        Err(if self.cancel {
            parrot_agent_runtime::RuntimeError::Cancelled(id)
        } else {
            parrot_agent_runtime::RuntimeError::Node {
                node: node.id.clone(),
                reason: "charged before failure".into(),
            }
        })
    }
}

#[tokio::test]
async fn stopped_journal_direct_settlement_matches_recovered_usage() {
    for cancel in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let ledger = Arc::new(MemoryStore::default());
        let runner = child_runner(Arc::new(BilledStop {
            calls: calls.clone(),
            cancel,
        }));
        let activity = AgentActivity::new(runner)
            .with_journal(ledger.clone())
            .with_child_run_store(ledger);
        let runtime = WorkflowRuntime::new(
            workflow_definition(vec![workflow_node("agent", ACTIVITY)], vec![]),
            workflow_registry(Arc::new(activity)),
        )
        .unwrap();
        let cp = Arc::new(MemoryCheckpointStore::default());
        let result = runtime
            .run_with_cancel_and_budget_context_and_checkpoint(
                "order",
                OrchestrationValue::text("paid"),
                &CancellationHandle::new(),
                BudgetSnapshot {
                    max_external_calls: 9,
                    max_bytes: 250,
                    max_cost_micros: 500,
                    ..BudgetSnapshot::new(10, 5000)
                },
                RunContextOverrides::default(),
                cp.clone(),
            )
            .await;
        if cancel {
            assert!(
                matches!(result, Err(RuntimeError::Cancelled(_))),
                "{result:?}"
            );
        } else {
            assert!(
                matches!(&result, Err(RuntimeError::NodeFailed { message, .. }) if message.contains("charged before failure")),
                "{result:?}"
            );
        }
        let saved = cp.load("order").await.unwrap().unwrap();
        let admission = saved.admission.unwrap();
        assert_eq!(
            admission.budget.consumed_cost_micros, 123,
            "cancel={cancel}"
        );
        assert_eq!(admission.budget.consumed_bytes, 32);
        assert_eq!(admission.budget.consumed_external_calls, 2);
        assert!(admission.child_reservations.is_empty());
        assert_eq!(saved.steps, 2);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn stopped_journal_recovers_meter_and_child_without_rerunning() {
    for cancel in [false, true] {
        let ledger = Arc::new(MemoryStore::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let build = |store: Arc<dyn ChildRunStore>| {
            let runner = child_runner(Arc::new(BilledStop {
                calls: calls.clone(),
                cancel,
            }));
            let activity = AgentActivity::new(runner)
                .with_journal(ledger.clone())
                .with_child_run_store(store);
            WorkflowRuntime::new(
                workflow_definition(vec![workflow_node("agent", ACTIVITY)], vec![]),
                workflow_registry(Arc::new(activity)),
            )
            .unwrap()
        };
        let cp = Arc::new(MemoryCheckpointStore::default());
        let token = CancellationHandle::new();
        let first = build(Arc::new(TerminalCasFailureStore {
            inner: (*ledger).clone(),
        }));
        let result = first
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
                cp.clone(),
            )
            .await;
        assert!(
            matches!(result, Err(RuntimeError::Unknown { .. })),
            "{result:?}"
        );
        let saved = cp.load("order").await.unwrap().unwrap();
        let id = format!(
            "order/agent/agent/{}",
            saved.active_nodes[0].context.step_id
        );
        let restored = build(ledger.clone());
        let rt = restored.inline_runtime();
        assert!(
            rt.has_ready_receipt(&saved).await.unwrap(),
            "missing stopped proof"
        );
        assert_eq!(ledger.revision(&id).await.unwrap(), 0);
        let result = rt
            .resume_ready_checkpoint(saved.clone(), &token, true, cp.clone(), None)
            .await;
        let status = if cancel {
            assert!(
                matches!(result, Err(RuntimeError::Cancelled(_))),
                "{result:?}"
            );
            ChildRunStatus::Cancelled
        } else {
            assert!(
                matches!(&result, Err(RuntimeError::NodeFailed { message, .. }) if message.contains("charged before failure")),
                "{result:?}"
            );
            ChildRunStatus::Failed
        };
        assert_eq!(ledger.get(&id).await.unwrap().unwrap().status, status);
        let terminal = cp.load("order").await.unwrap().unwrap();
        let admission = terminal.admission.as_ref().unwrap();
        assert!(admission.child_reservations.is_empty());
        assert_eq!(terminal.steps, 2);
        assert_eq!(admission.budget.consumed_external_calls, 2);
        assert_eq!(admission.budget.consumed_bytes, 32);
        assert_eq!(admission.budget.consumed_cost_micros, 123);
        assert!(rt
            .resume_ready_checkpoint(saved, &token, true, cp.clone(), None)
            .await
            .is_err());
        assert_eq!(cp.load("order").await.unwrap().unwrap(), terminal);
        assert_eq!(ledger.revision(&id).await.unwrap(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

pub(super) async fn concurrent_stops<S: RunJournal + ChildRunStore + Clone + 'static>(
    app: &str,
    ledger: Arc<S>,
    other: Arc<S>,
    cancel: bool,
) {
    use parrot_orchestration_runtime::ResolutionStop;
    let calls = Arc::new(AtomicUsize::new(0));
    let runner = child_runner(Arc::new(BilledStop {
        calls: calls.clone(),
        cancel,
    }));
    let node = workflow_node("agent", ACTIVITY);
    let ctx = context(app);
    let op = "parent:one";
    let id = "parent/agent/agent/one";
    let first = AgentActivity::new(runner.clone())
        .with_journal(ledger.clone())
        .with_child_run_store(Arc::new(TerminalCasFailureStore {
            inner: (*ledger).clone(),
        }));
    assert!(matches!(
        first.execute(&node, ctx.clone()).await.unwrap(),
        NodeOutcome::Unknown { .. }
    ));
    let bind = |s: Arc<S>| {
        AgentActivity::new(runner.clone())
            .with_journal(s.clone())
            .with_child_run_store(s)
    };
    let a = bind(ledger.clone());
    let b = bind(other.clone());
    let proof = a.resolution_proof(&node, &ctx, op).await.unwrap();
    let ResolutionProof::Stopped {
        ref cause,
        metering: Some((usage, steps)),
    } = proof
    else {
        panic!("{proof:?}")
    };
    assert_eq!(
        (usage.external_calls, usage.bytes, usage.cost_micros, steps),
        (2, 32, 123, 1)
    );
    for changed in [
        ResolutionProof::Stopped {
            cause: ResolutionStop::Failed("substitute".into()),
            metering: Some((usage, steps)),
        },
        ResolutionProof::Stopped {
            cause: cause.clone(),
            metering: Some((usage, steps + 1)),
        },
        ResolutionProof::Stopped {
            cause: cause.clone(),
            metering: None,
        },
    ] {
        assert!(a.confirm_stop(&node, &ctx, op, &changed).await.is_err());
    }
    assert!(a
        .confirm_resolution(&node, &ctx, op, &ctx.input)
        .await
        .is_err());
    assert_eq!(other.revision(id).await.unwrap(), 0);
    let (x, y) = tokio::join!(
        a.confirm_stop(&node, &ctx, op, &proof),
        b.confirm_stop(&node, &ctx, op, &proof)
    );
    x.unwrap();
    y.unwrap();
    assert_eq!(other.revision(id).await.unwrap(), 1);
    assert_eq!(b.resolution_proof(&node, &ctx, op).await.unwrap(), proof);
    assert_eq!(
        ledger.get(id).await.unwrap().unwrap().status,
        if cancel {
            ChildRunStatus::Cancelled
        } else {
            ChildRunStatus::Failed
        }
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stopped_journal_concurrent_memory_readers_require_exact_proof() {
    for cancel in [false, true] {
        let ledger = Arc::new(MemoryStore::default());
        concurrent_stops("shop", ledger.clone(), ledger, cancel).await;
    }
}

struct InterruptedJournal<S> {
    inner: Arc<S>,
    after_commit: bool,
    pending: Mutex<Option<Journal>>,
    reached: tokio::sync::Notify,
}

#[async_trait]
impl<S: RunJournal> RunJournal for InterruptedJournal<S> {
    fn validate_journal_scope(
        &self,
        app: &str,
        runtime: &str,
        tenant: &str,
    ) -> Result<(), StoreError> {
        self.inner.validate_journal_scope(app, runtime, tenant)
    }

    async fn restore(&self, id: &str) -> Result<Journal, StoreError> {
        self.inner.restore(id).await
    }

    async fn commit(&self, run: &mut Journal) -> Result<(), StoreError> {
        if !matches!(
            run.status,
            JournalStatus::Completed | JournalStatus::Failed | JournalStatus::Cancelled
        ) {
            return self.inner.commit(run).await;
        }
        if self.after_commit {
            self.inner.commit(run).await?;
        } else {
            *self.pending.lock().unwrap() = Some(run.clone());
        }
        self.reached.notify_one();
        std::future::pending().await
    }
}

pub(super) async fn interrupt_journal<S: ChildRunStore + RunJournal + 'static>(
    app: &str,
    ledger: Arc<S>,
    reader: Arc<S>,
    after_commit: bool,
    abort: bool,
    status: ChildRunStatus,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let runner = match status {
        ChildRunStatus::Completed => child_runner(Arc::new(Billed(calls.clone()))),
        ChildRunStatus::Failed | ChildRunStatus::Cancelled => child_runner(Arc::new(BilledStop {
            calls: calls.clone(),
            cancel: status == ChildRunStatus::Cancelled,
        })),
        ChildRunStatus::Running => unreachable!(),
    };
    let fault = Arc::new(InterruptedJournal {
        inner: ledger.clone(),
        after_commit,
        pending: Default::default(),
        reached: Default::default(),
    });
    let activity = Arc::new(
        AgentActivity::new(Arc::new((*runner).clone().with_journal(fault.clone())))
            .with_child_run_store(ledger.clone()),
    );
    let ctx = context(app);
    let node = workflow_node("agent", ACTIVITY);
    let token = CancellationHandle::new();
    let task = tokio::spawn({
        let activity = activity.clone();
        let ctx = ctx.clone();
        let node = node.clone();
        let token = token.clone();
        async move { activity.execute_with_cancel(&node, ctx, &token).await }
    });
    tokio::time::timeout(Duration::from_secs(5), fault.reached.notified())
        .await
        .unwrap();
    if abort {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    } else {
        token.cancel();
        let outcome = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(&outcome, Ok(NodeOutcome::Unknown { operation_id, .. }) if operation_id == "parent:one"),
            "journal write was interrupted: {outcome:?}"
        );
    }
    assert_eq!(
        activity.inspect("parent").unwrap().status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Unknown
    );
    let id = "parent/agent/agent/one";
    let recovery = AgentActivity::new(runner)
        .with_journal(reader.clone())
        .with_child_run_store(reader.clone());
    if !after_commit {
        assert_eq!(
            recovery
                .resolution_proof(&node, &ctx, "parent:one")
                .await
                .unwrap(),
            ResolutionProof::Pending
        );
        assert!(matches!(
            recovery.execute(&node, ctx.clone()).await.unwrap(),
            NodeOutcome::Unknown { .. }
        ));
        // The storage worker can finish after the caller has gone away.
        let mut pending = fault.pending.lock().unwrap().take().unwrap();
        ledger.commit(&mut pending).await.unwrap();
    }
    assert_eq!(reader.revision(id).await.unwrap(), 0);
    assert_eq!(
        reader.get(id).await.unwrap().unwrap().status,
        ChildRunStatus::Running
    );
    for replay in [after_commit, !after_commit, true] {
        let proof = recovery
            .resolution_proof(&node, &ctx, "parent:one")
            .await
            .unwrap();
        let meter = match proof {
            ResolutionProof::Metered { usage, steps, .. } => (usage, steps),
            ResolutionProof::Stopped {
                metering: Some(meter),
                ..
            } => meter,
            other => panic!("no meter: {other:?}"),
        };
        assert_eq!(
            (
                meter.0.external_calls,
                meter.0.bytes,
                meter.0.cost_micros,
                meter.1
            ),
            (2, 32, 123, 1)
        );
        let outcome = if replay {
            let attempt = recovery.child_attempt().unwrap();
            let outcome = attempt.execute(&node, ctx.clone()).await.unwrap();
            assert_eq!(
                attempt.failed_child_usage(),
                Some(meter),
                "replay lost usage for {status:?}: {outcome:?}"
            );
            outcome
        } else {
            recovery
                .recover_attempt(&node, &ctx)
                .await
                .unwrap()
                .unwrap()
        };
        match status {
            ChildRunStatus::Completed => assert!(
                matches!(outcome, NodeOutcome::Completed {output, ..} if output == ctx.input)
            ),
            ChildRunStatus::Cancelled => assert!(matches!(outcome, NodeOutcome::Cancelled)),
            ChildRunStatus::Failed => assert!(
                matches!(outcome, NodeOutcome::Failed(ref failure) if failure.message.contains("charged before failure"))
            ),
            ChildRunStatus::Running => unreachable!(),
        }
        assert_eq!(reader.get(id).await.unwrap().unwrap().status, status);
        assert_eq!(reader.revision(id).await.unwrap(), 1);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

async fn journal_interruptions(abort: bool, after: bool) {
    for status in [
        ChildRunStatus::Completed,
        ChildRunStatus::Failed,
        ChildRunStatus::Cancelled,
    ] {
        let ledger = Arc::new(MemoryStore::default());
        interrupt_journal("shop", ledger.clone(), ledger, after, abort, status).await;
    }
}

#[tokio::test]
async fn journal_interruption_cancel_before_commit() {
    journal_interruptions(false, false).await;
}

#[tokio::test]
async fn journal_interruption_cancel_after_commit() {
    journal_interruptions(false, true).await;
}

#[tokio::test]
async fn journal_interruption_drop_before_commit() {
    journal_interruptions(true, false).await;
}

#[tokio::test]
async fn journal_interruption_drop_after_commit() {
    journal_interruptions(true, true).await;
}

#[tokio::test]
async fn journal_interruption_independent_files() {
    for after in [true, false] {
        for abort in [true, false] {
            for status in [
                ChildRunStatus::Completed,
                ChildRunStatus::Failed,
                ChildRunStatus::Cancelled,
            ] {
                let path = std::env::temp_dir().join(format!("journal-{}", uuid::Uuid::new_v4()));
                let ledger = Arc::new(FileStore::open(&path).unwrap());
                let reader = Arc::new(FileStore::open_existing(&path).unwrap());
                interrupt_journal("shop", ledger, reader, after, abort, status).await;
                std::fs::remove_dir_all(path).unwrap();
            }
        }
    }
}

struct InterruptedCommit<S> {
    inner: Arc<S>,
    after_commit: bool,
    reached: tokio::sync::Notify,
    writes: AtomicUsize,
}

#[async_trait]
impl<S: ChildRunStore> ChildRunStore for InterruptedCommit<S> {
    async fn admit_journaled(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<parrot_agent_durable::ChildRunAdmission, StoreError> {
        self.inner.admit_journaled(record, binding).await
    }
    async fn requires_journal(&self, id: &str) -> Result<bool, StoreError> {
        self.inner.requires_journal(id).await
    }
    fn validate_scope(&self, app: &str, runtime: &str, tenant: &str) -> Result<(), StoreError> {
        self.inner.validate_scope(app, runtime, tenant)
    }
    async fn admit_bound(
        &self,
        row: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<parrot_agent_durable::ChildRunAdmission, StoreError> {
        self.inner.admit_bound(row, binding).await
    }
    async fn admit(&self, row: ChildRunRecord) -> Result<ChildRunRecord, StoreError> {
        self.inner.admit(row).await
    }
    async fn update(&self, row: ChildRunRecord) -> Result<(), StoreError> {
        self.inner.update(row).await
    }
    async fn get(&self, id: &str) -> Result<Option<ChildRunRecord>, StoreError> {
        self.inner.get(id).await
    }
    async fn revision(&self, id: &str) -> Result<u64, StoreError> {
        self.inner.revision(id).await
    }
    async fn update_if_revision(
        &self,
        row: ChildRunRecord,
        revision: u64,
    ) -> Result<u64, StoreError> {
        if self.writes.fetch_add(1, Ordering::SeqCst) == 0 {
            assert_eq!(row.status, ChildRunStatus::Completed);
            if self.after_commit {
                self.inner.update_if_revision(row, revision).await?;
            }
            self.reached.notify_one();
            return std::future::pending().await;
        }
        self.inner.update_if_revision(row, revision).await
    }
}

pub(super) async fn abort_terminal_write<S: ChildRunStore + RunJournal + 'static>(
    app: &str,
    ledger: Arc<S>,
    reader: Arc<S>,
    after_commit: bool,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let runner = child_runner(Arc::new(Billed(calls.clone())));
    let fault = Arc::new(InterruptedCommit {
        inner: ledger.clone(),
        after_commit,
        reached: Default::default(),
        writes: AtomicUsize::new(0),
    });
    let activity = Arc::new(
        AgentActivity::new(runner.clone())
            .with_journal(ledger)
            .with_child_run_store(fault.clone()),
    );
    let ctx = context(app);
    let node = workflow_node("agent", ACTIVITY);
    let task = tokio::spawn({
        let activity = activity.clone();
        let ctx = ctx.clone();
        let node = node.clone();
        async move { activity.execute(&node, ctx).await }
    });
    tokio::time::timeout(Duration::from_secs(5), fault.reached.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::task::yield_now().await;
    let id = "parent/agent/agent/one";
    assert_eq!(
        fault.writes.load(Ordering::SeqCst),
        1,
        "drop issued a second CAS"
    );
    assert_eq!(
        activity.inspect("parent").unwrap().status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Unknown
    );
    assert_eq!(reader.revision(id).await.unwrap(), u64::from(after_commit));
    let recovery = AgentActivity::new(runner)
        .with_journal(reader.clone())
        .with_child_run_store(reader.clone());
    for _ in 0..2 {
        assert!(matches!(
            recovery.resolution_proof(&node, &ctx, "parent:one").await.unwrap(),
            ResolutionProof::Metered { usage, steps: 1, .. }
                if usage.external_calls == 2 && usage.bytes == 32 && usage.cost_micros == 123
        ));
        assert!(
            matches!(recovery.recover_attempt(&node, &ctx).await.unwrap(),
            Some(NodeOutcome::Completed { output, .. }) if output == ctx.input)
        );
    }
    assert_eq!(reader.revision(id).await.unwrap(), 1);
    assert_eq!(
        reader.get(id).await.unwrap().unwrap().status,
        ChildRunStatus::Completed
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn drop_during_terminal_cas_keeps_running_child_recoverable() {
    let ledger = Arc::new(MemoryStore::default());
    abort_terminal_write("shop", ledger.clone(), ledger, false).await;
}

#[tokio::test]
async fn drop_during_terminal_cas_preserves_committed_child() {
    let ledger = Arc::new(MemoryStore::default());
    abort_terminal_write("shop", ledger.clone(), ledger, true).await;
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
    drop(first);
    // The replacement workflow owns only persisted state and the call counter.
    Box::pin(verify_completed_journal(ledger, calls, store, token)).await;
}

async fn verify_completed_journal(
    ledger: Arc<MemoryStore>,
    calls: Arc<AtomicUsize>,
    store: Arc<MemoryCheckpointStore>,
    token: CancellationHandle,
) {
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
async fn journal_replay_rejects_unbound_child_even_with_matching_output() {
    let calls = Arc::new(AtomicUsize::new(0));
    let journal = Arc::new(MemoryStore::default());
    let ledger = Arc::new(MemoryStore::default());
    let runner = child_runner(Arc::new(Billed(calls.clone())));
    let node = workflow_node("agent", ACTIVITY);
    let ctx = context("shop");
    let id = "parent/agent/agent/one";
    let first = AgentActivity::new(runner.clone())
        .with_journal(journal.clone())
        .with_child_run_store(journal.clone());
    assert!(matches!(
        first.execute(&node, ctx.clone()).await.unwrap(),
        NodeOutcome::Completed { .. }
    ));
    ledger
        .admit(journal.get(id).await.unwrap().unwrap())
        .await
        .unwrap();
    let replay = AgentActivity::new(runner)
        .with_journal(journal)
        .with_child_run_store(ledger.clone());
    assert!(
        matches!(replay.execute(&node, ctx).await.unwrap(), NodeOutcome::Unknown { operation_id, .. } if operation_id == "parent:one")
    );
    assert_eq!(replay.failed_child_usage(), None);
    assert_eq!(ledger.revision(id).await.unwrap(), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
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
