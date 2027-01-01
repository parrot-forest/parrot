use super::*;
use parrot_orchestration_agent_adapter::AgentActivityStatus;
use parrot_orchestration_runtime::NodeError;
use tokio::time::{sleep, timeout, Instant};

const ID: &str = "parent/agent/agent/one";

fn limited() -> NodeContext {
    let mut ctx = context("shop");
    ctx.budget.max_wall_time_ms = 500;
    ctx.budget.consumed_wall_time_ms = 450;
    ctx
}

fn media_context() -> NodeContext {
    let mut ctx = limited();
    ctx.input = OrchestrationValue::Media(parrot_orchestration_core::MediaValue {
        media_type: "image/png".into(),
        uri: Some("media://photo".into()),
        bytes: None,
        reference: None,
        metadata: Default::default(),
    });
    ctx
}

struct DelayedMedia;

#[async_trait]
impl MediaStore for DelayedMedia {
    async fn put(&self, _: &str, _: Vec<u8>) -> Result<MediaRef, MediaError> {
        unreachable!()
    }
    async fn open(&self, _: &MediaRef) -> Result<MediaReader, MediaError> {
        unreachable!()
    }
    async fn delete(&self, _: &MediaRef) -> Result<(), MediaError> {
        unreachable!()
    }
    async fn authorize_uri(
        &self,
        _: &str,
        uri: &str,
        media: &str,
        _: &BTreeMap<String, String>,
    ) -> Result<MediaRef, MediaError> {
        sleep(Duration::from_millis(35)).await;
        Ok(MediaRef {
            source: parrot_agent_core::MediaSource::Uri {
                value: uri.into(),
                allowlisted: true,
            },
            media_type: media.into(),
            size_bytes: None,
            duration_ms: None,
            width: None,
            height: None,
            checksum: None,
            version: None,
            expires_at_ms: None,
        })
    }
}

async fn expect_expiry(activity: &AgentActivity, ctx: NodeContext) {
    let start = Instant::now();
    let node = workflow_node("agent", ACTIVITY);
    let result = timeout(Duration::from_millis(150), activity.execute(&node, ctx))
        .await
        .expect("activity exceeded the caller budget");
    assert!(
        matches!(&result, Ok(NodeOutcome::Unknown {operation_id, ..}) if operation_id == "parent:one"),
        "unexpected outcome at {:?}: {result:?}",
        start.elapsed()
    );
    assert!(
        start.elapsed() <= Duration::from_millis(52),
        "budget restarted: {:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn exhausted_budget_does_not_authorize_media() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_media_uri_policy(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            true
        });
    for steps in [false, true] {
        let mut ctx = media_context();
        if steps {
            ctx.budget.consumed_steps = ctx.budget.max_steps;
        } else {
            ctx.budget.consumed_wall_time_ms = ctx.budget.max_wall_time_ms;
        }
        assert!(matches!(
            activity
                .execute(&workflow_node("agent", ACTIVITY), ctx)
                .await,
            Err(NodeError::NonRetryable(_))
        ));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn media_time_is_deducted_from_execution() {
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_millis(30),
    })))
    .with_media_store(Arc::new(DelayedMedia));
    expect_expiry(&activity, media_context()).await;
}

#[tokio::test(start_paused = true)]
async fn authorization_cannot_admit_after_budget_expires() {
    let ledger = Arc::new(MemoryStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_media_store(Arc::new(DelayedMedia))
        .with_child_run_store(ledger.clone());
    let mut ctx = media_context();
    ctx.budget.consumed_wall_time_ms = 480;
    expect_expiry(&activity, ctx).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(ledger.get(ID).await.unwrap().is_none());
    assert!(activity.inspect("parent").is_none());
}

struct DelayedRestore(Arc<MemoryStore>);
#[async_trait]
impl RunJournal for DelayedRestore {
    async fn restore(&self, id: &str) -> Result<Journal, StoreError> {
        sleep(Duration::from_millis(80)).await;
        self.0.restore(id).await
    }
    async fn commit(&self, run: &mut Journal) -> Result<(), StoreError> {
        self.0.commit(run).await
    }
}

struct BlockingRestore(Arc<MemoryStore>);

#[async_trait]
impl RunJournal for BlockingRestore {
    async fn restore(&self, id: &str) -> Result<Journal, StoreError> {
        // A synchronous filesystem driver can return Ready after the timer
        // has expired without giving the caller a chance to poll it again.
        std::thread::sleep(Duration::from_millis(80));
        self.0.restore(id).await
    }

    async fn commit(&self, run: &mut Journal) -> Result<(), StoreError> {
        self.0.commit(run).await
    }
}

#[tokio::test]
async fn blocking_restore_cannot_reset_parent_clock() {
    let ledger = Arc::new(MemoryStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_journal(Arc::new(BlockingRestore(ledger.clone())))
        .with_child_run_store(ledger.clone());
    let result = activity
        .execute(&workflow_node("agent", ACTIVITY), limited())
        .await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "expired executor ran: {result:?}"
    );
    assert!(
        matches!(result, Ok(NodeOutcome::Unknown { operation_id, .. }) if operation_id == "parent:one")
    );
    assert_eq!(ledger.revision(ID).await.unwrap(), 0);
}

#[tokio::test(start_paused = true)]
async fn slow_journal_restore_cannot_start_an_expired_child() {
    let ledger = Arc::new(MemoryStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
        .with_journal(Arc::new(DelayedRestore(ledger.clone())))
        .with_child_run_store(ledger.clone());
    expect_expiry(&activity, limited()).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        activity.inspect("parent").unwrap().status,
        AgentActivityStatus::Unknown
    );
    assert_eq!(ledger.revision(ID).await.unwrap(), 0);
}

#[tokio::test(start_paused = true)]
async fn delayed_journal_ack_preserves_metered_recovery() {
    let ledger = Arc::new(MemoryStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let runner = child_runner(Arc::new(Billed(calls.clone())));
    let activity = AgentActivity::new(runner.clone())
        .with_journal(Arc::new(InterruptedJournal {
            inner: ledger.clone(),
            after_commit: true,
            pending: Default::default(),
            reached: Default::default(),
        }))
        .with_child_run_store(ledger.clone());
    expect_expiry(&activity, limited()).await;
    assert_eq!(
        activity.inspect("parent").unwrap().status,
        AgentActivityStatus::Unknown
    );
    assert_eq!(ledger.revision(ID).await.unwrap(), 0);
    let reader = AgentActivity::new(runner)
        .with_journal(ledger.clone())
        .with_child_run_store(ledger.clone());
    let node = workflow_node("agent", ACTIVITY);
    assert!(
        matches!(reader.resolution_proof(&node, &context("shop"), "parent:one").await.unwrap(),
        ResolutionProof::Metered{usage, steps:1,..} if usage.cost_micros == 123)
    );
    assert!(matches!(
        reader
            .recover_attempt(&node, &context("shop"))
            .await
            .unwrap(),
        Some(NodeOutcome::Completed { .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(ledger.revision(ID).await.unwrap(), 1);
}

#[tokio::test(start_paused = true)]
async fn shorter_execution_within_remaining_media_budget_succeeds() {
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_millis(5),
    })))
    .with_media_store(Arc::new(DelayedMedia));
    assert!(matches!(
        activity
            .execute(&workflow_node("agent", ACTIVITY), media_context())
            .await
            .unwrap(),
        NodeOutcome::Completed { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn node_timeout_and_parent_deadline_each_cap_admission() {
    for parent in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
            .with_media_store(Arc::new(DelayedMedia));
        let mut node = workflow_node("agent", ACTIVITY);
        let mut ctx = limited();
        ctx.input = media_context().input;
        if parent {
            ctx.deadline_unix_ms = Some(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
                    + 20,
            );
        } else {
            node.timeout_ms = Some(20);
        }
        let start = Instant::now();
        assert!(matches!(
            activity.execute(&node, ctx).await.unwrap(),
            NodeOutcome::Unknown { .. }
        ));
        assert!(start.elapsed() <= Duration::from_millis(22));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(activity.inspect("parent").is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_and_expiry_never_overwrite_a_journal_receipt() {
    for wait in [20, 50] {
        let ledger = Arc::new(MemoryStore::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let fault = Arc::new(InterruptedJournal {
            inner: ledger.clone(),
            after_commit: true,
            pending: Default::default(),
            reached: Default::default(),
        });
        let activity = AgentActivity::new(child_runner(Arc::new(Billed(calls.clone()))))
            .with_journal(fault.clone())
            .with_child_run_store(ledger.clone());
        let node = workflow_node("agent", ACTIVITY);
        let cancel = CancellationHandle::new();
        let mut execution = activity.execute_with_cancel(&node, limited(), &cancel);
        tokio::select! {
            _ = fault.reached.notified() => {}
            early = &mut execution => panic!("unexpected early result {early:?}"),
        }
        tokio::time::advance(Duration::from_millis(wait)).await;
        cancel.cancel();
        assert!(
            matches!(execution.await.unwrap(), NodeOutcome::Unknown {operation_id,..} if operation_id == "parent:one")
        );
        assert_eq!(
            activity.inspect("parent").unwrap().status,
            AgentActivityStatus::Unknown
        );
        assert_eq!(
            ledger.restore(ID).await.unwrap().status,
            JournalStatus::Completed
        );
        assert_eq!(ledger.revision(ID).await.unwrap(), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn missing_child_ack_keeps_one_terminal_write() {
    for after_commit in [false, true] {
        let ledger = Arc::new(MemoryStore::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let runner = child_runner(Arc::new(Billed(calls.clone())));
        let fault = Arc::new(InterruptedCommit {
            inner: ledger.clone(),
            after_commit,
            reached: Default::default(),
            writes: AtomicUsize::new(0),
        });
        let activity = AgentActivity::new(runner.clone())
            .with_journal(ledger.clone())
            .with_child_run_store(fault.clone());
        expect_expiry(&activity, limited()).await;
        assert_eq!(
            activity.inspect("parent").unwrap().status,
            AgentActivityStatus::Unknown
        );
        assert_eq!(fault.writes.load(Ordering::SeqCst), 1);
        assert_eq!(ledger.revision(ID).await.unwrap(), u64::from(after_commit));
        let reader = AgentActivity::new(runner)
            .with_journal(ledger.clone())
            .with_child_run_store(ledger.clone());
        let node = workflow_node("agent", ACTIVITY);
        assert!(matches!(
            reader
                .recover_attempt(&node, &context("shop"))
                .await
                .unwrap(),
            Some(NodeOutcome::Completed { .. })
        ));
        assert_eq!(ledger.revision(ID).await.unwrap(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
