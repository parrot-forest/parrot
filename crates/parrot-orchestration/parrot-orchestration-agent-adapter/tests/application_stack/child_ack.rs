use super::*;
use parrot_agent_durable::ChildRunAdmission;
use parrot_orchestration_agent_adapter::AgentActivityStatus;
use tokio::sync::Notify;

const ID: &str = "parent/agent/agent/one";

#[derive(Clone, Copy, Debug)]
enum Fault {
    WrongCreated,
    WrongExisting,
    Revision,
    Settled,
    UnchangedRevision,
    CancelBefore,
    CancelAfter,
    Delay,
}

struct Ledger {
    inner: MemoryStore,
    fault: Fault,
    reached: Notify,
    resume: Notify,
    returned: Notify,
}

impl Ledger {
    fn new(fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::default(),
            fault,
            reached: Notify::new(),
            resume: Notify::new(),
            returned: Notify::new(),
        })
    }
}

#[async_trait]
impl ChildRunStore for Ledger {
    async fn admit_bound(
        &self,
        mut record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        let admission = self.inner.admit_bound(record.clone(), binding).await?;
        match self.fault {
            Fault::WrongCreated => {
                record.child_run_id.push_str("-other");
                return Ok(ChildRunAdmission::Created(record));
            }
            Fault::WrongExisting => {
                record.parent_run_id = "another".into();
                record.status = ChildRunStatus::Completed;
                record.result = Some(AgentValue::Text("unrelated".into()));
                return Ok(ChildRunAdmission::Existing(record));
            }
            Fault::Settled => {
                record.status = ChildRunStatus::Cancelled;
                self.inner.update_if_revision(record, 0).await?;
            }
            _ => {}
        }
        Ok(admission)
    }

    async fn requires_journal(&self, id: &str) -> Result<bool, StoreError> {
        self.inner.requires_journal(id).await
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
        if matches!(self.fault, Fault::Revision) {
            return Err(StoreError::Failure("revision unavailable".into()));
        }
        self.inner.revision(id).await
    }

    async fn update_if_revision(
        &self,
        row: ChildRunRecord,
        revision: u64,
    ) -> Result<u64, StoreError> {
        if matches!(self.fault, Fault::UnchangedRevision) {
            return Ok(revision);
        }
        if row.status != ChildRunStatus::Cancelled {
            return self.inner.update_if_revision(row, revision).await;
        }
        self.reached.notify_one();
        self.resume.notified().await;
        let result = match self.fault {
            Fault::CancelBefore => Err(StoreError::Failure("offline".into())),
            Fault::CancelAfter => {
                self.inner.update_if_revision(row, revision).await?;
                Err(StoreError::CommitUnknown(ID.into()))
            }
            _ => self.inner.update_if_revision(row, revision).await,
        };
        self.returned.notify_one();
        result
    }
}

async fn check_receipt(fault: Fault, expected_calls: usize) {
    let ledger = Ledger::new(fault);
    let calls = Arc::new(AtomicUsize::new(0));
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_child_run_store(ledger.clone());
    let ctx = context("shop");
    let result = activity
        .execute(&workflow_node("agent", ACTIVITY), ctx.clone())
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), expected_calls, "{fault:?}");
    assert!(
        matches!(&result, Ok(NodeOutcome::Unknown { operation_id, .. })
        if operation_id == "parent:one"),
        "{fault:?}: {result:?}"
    );
    assert_eq!(
        activity.inspect_step(&ctx).unwrap().status,
        AgentActivityStatus::Unknown
    );
}

#[tokio::test]
async fn reject_wrong_created_receipt() {
    check_receipt(Fault::WrongCreated, 0).await;
}

#[tokio::test]
async fn reject_wrong_existing_receipt() {
    check_receipt(Fault::WrongExisting, 0).await;
}

#[tokio::test]
async fn missing_revision_after_admission_is_unknown() {
    check_receipt(Fault::Revision, 0).await;
}

#[tokio::test]
async fn settlement_during_admission_prevents_start() {
    check_receipt(Fault::Settled, 0).await;
}

#[tokio::test]
async fn unchanged_terminal_revision_cannot_confirm_success() {
    check_receipt(Fault::UnchangedRevision, 1).await;
}

#[tokio::test]
async fn unchanged_revision_cannot_confirm_remote_settlement() {
    let ledger = Ledger::new(Fault::UnchangedRevision);
    let calls = Arc::new(AtomicUsize::new(0));
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_child_run_store(ledger.clone());
    let node = workflow_node("agent", ACTIVITY);
    let result = activity.execute(&node, context("shop")).await.unwrap();
    assert!(matches!(result, NodeOutcome::Unknown { .. }));
    let report = AgentActivityReconciliation::Completed {
        output: AgentValue::Text("order".into()),
    };
    assert!(activity.reconcile_child(ID, report).await.is_err());
    assert_eq!(
        activity.inspect("parent").unwrap().status,
        AgentActivityStatus::Unknown
    );
    assert_eq!(
        ledger.get(ID).await.unwrap().unwrap().status,
        ChildRunStatus::Running
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn invalid_completed_result_requires_confirmed_quarantine() {
    let ledger = Ledger::new(Fault::UnchangedRevision);
    ledger
        .admit(ChildRunRecord {
            child_run_id: ID.into(),
            parent_run_id: "parent".into(),
            node_id: "agent".into(),
            step_id: "one".into(),
            status: ChildRunStatus::Completed,
            result: Some(AgentValue::Float(f64::NAN)),
            error: None,
        })
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_child_run_store(ledger.clone());
    let node = workflow_node("agent", ACTIVITY);
    let result = activity.execute(&node, context("shop")).await.unwrap();
    assert!(
        matches!(result, NodeOutcome::Unknown { operation_id, .. } if operation_id == "parent:one")
    );
    assert_eq!(
        ledger.get(ID).await.unwrap().unwrap().status,
        ChildRunStatus::Completed
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

async fn drop_activity(fault: Fault) -> (AgentActivity, Arc<Ledger>) {
    let ledger = Ledger::new(fault);
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_secs(5),
    })))
    .with_child_run_store(ledger.clone());
    let node = workflow_node("agent", ACTIVITY);
    tokio::select! {
        biased;
        result = activity.execute(&node, context("shop")) => panic!("early result: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    tokio::time::timeout(Duration::from_secs(2), ledger.reached.notified())
        .await
        .unwrap();
    (activity, ledger)
}

#[tokio::test]
async fn dropped_waiter_does_not_confirm_cancel_until_ack() {
    for fault in [Fault::CancelBefore, Fault::CancelAfter, Fault::Delay] {
        let (activity, ledger) = drop_activity(fault).await;
        assert_eq!(
            activity.inspect("parent").unwrap().status,
            AgentActivityStatus::Unknown
        );
        ledger.resume.notify_one();
        tokio::time::timeout(Duration::from_secs(2), ledger.returned.notified())
            .await
            .unwrap();
        let expected = if matches!(fault, Fault::Delay) {
            AgentActivityStatus::Cancelled
        } else {
            AgentActivityStatus::Unknown
        };
        assert_eq!(activity.inspect("parent").unwrap().status, expected);
        let row = ledger.get(ID).await.unwrap().unwrap();
        assert_eq!(
            row.status == ChildRunStatus::Running,
            matches!(fault, Fault::CancelBefore)
        );
    }
}

#[tokio::test]
async fn delayed_cancel_ack_cannot_overwrite_a_new_attempt() {
    let (activity, ledger) = drop_activity(Fault::Delay).await;
    let mut ctx = context("shop");
    ctx.attempt += 1;
    let result = activity
        .execute(&workflow_node("agent", ACTIVITY), ctx.clone())
        .await
        .unwrap();
    assert!(matches!(result, NodeOutcome::Unknown { .. }));
    ledger.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(2), ledger.returned.notified())
        .await
        .unwrap();
    assert_eq!(
        activity.inspect_step(&ctx).unwrap().status,
        AgentActivityStatus::Unknown
    );
    assert_eq!(
        ledger.get(ID).await.unwrap().unwrap().status,
        ChildRunStatus::Cancelled
    );
}

#[tokio::test(start_paused = true)]
async fn cancellation_write_expires_with_parent() {
    let (activity, ledger) = drop_activity(Fault::Delay).await;
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::task::yield_now().await;
    ledger.resume.notify_one();
    tokio::task::yield_now().await;
    assert_eq!(
        activity.inspect("parent").unwrap().status,
        AgentActivityStatus::Unknown
    );
    assert_eq!(
        ledger.get(ID).await.unwrap().unwrap().status,
        ChildRunStatus::Running
    );
}
