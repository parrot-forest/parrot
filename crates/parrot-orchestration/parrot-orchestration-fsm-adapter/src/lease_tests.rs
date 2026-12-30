use super::*;
use parrot_orchestration_core::BudgetSnapshot;
use parrot_orchestration_runtime::MemoryIdempotencyStore;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

fn request() -> FsmRequest {
    FsmRequest {
        operation: FsmOperation::Transition,
        machine_id: "orders".into(),
        definition_version: "v1".into(),
        instance_id: "order-1".into(),
        input: serde_json::json!({"$type":"null"}),
        tenant_id: "tenant-a".into(),
        trace_id: "trace-1".into(),
        span_id: "span-1".into(),
        deadline_unix_ms: None,
        budget: BudgetSnapshot::new(10, 1000),
        idempotency_key: "operation-1".into(),
        metadata: serde_json::json!({}),
    }
}

#[derive(Default)]
struct Probe {
    executions: AtomicUsize,
    lookups: AtomicUsize,
}

#[async_trait]
impl FsmBackend for Probe {
    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        Ok(DurableFsmBackend::unknown(&request, "probe"))
    }

    async fn reconcile(
        &self,
        _request: &FsmRequest,
    ) -> Result<Option<FsmResponse>, FsmAdapterError> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        Ok(None)
    }
}

#[derive(Clone, Copy)]
enum Handoff {
    HoldConfirmation,
    HoldNextRenewal,
    HoldRelease,
    LostIntentAck,
    LateFinalRenewal,
    LostTerminalAck,
    AfterIntent,
    BeforeClaimReturns,
    WrongKey,
    WrongToken,
    Expired,
    Unavailable,
    NoTransfer,
}

// Transfer ownership before the async store call completes, while the caller's
// local copy of the old token still has plenty of time left.
struct HandoffStore {
    inner: MemoryIdempotencyStore,
    phase: Handoff,
    original: OnceLock<IdempotencyLease>,
    successor: OnceLock<IdempotencyLease>,
    first_ttl: OnceLock<u64>,
}

impl HandoffStore {
    fn new(phase: Handoff) -> Self {
        Self {
            inner: MemoryIdempotencyStore::default(),
            phase,
            original: OnceLock::new(),
            successor: OnceLock::new(),
            first_ttl: OnceLock::new(),
        }
    }

    async fn transfer(&self) {
        let lease = self.original.get().unwrap();
        self.inner.release_lease(lease).await.unwrap();
        let next = self.inner.claim_lease(&lease.key).await.unwrap().unwrap();
        assert_ne!(lease.token, next.token);
        self.successor.set(next).unwrap();
    }
}

#[async_trait]
impl IdempotencyStore for HandoffStore {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        self.inner.get(key).await
    }

    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError> {
        self.inner.put(key, result).await
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        let result = self.inner.claim_lease(key).await?;
        if let Some(lease) = &result {
            if !key.starts_with("fsm-intent:")
                && self.original.set(lease.clone()).is_ok()
                && matches!(self.phase, Handoff::BeforeClaimReturns)
            {
                self.transfer().await;
            }
        }
        Ok(result)
    }

    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), DurableError> {
        self.inner.put_lease(lease, result).await?;
        if matches!(self.phase, Handoff::LostIntentAck) && lease.key.starts_with("fsm-intent:") {
            std::future::pending::<()>().await;
        }
        if matches!(self.phase, Handoff::LostTerminalAck) && !lease.key.starts_with("fsm-intent:") {
            std::future::pending::<()>().await;
        }
        if lease.key.starts_with("fsm-intent:") && matches!(self.phase, Handoff::AfterIntent) {
            self.transfer().await;
        }
        Ok(())
    }

    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        if self.first_ttl.set(ttl_ms).is_err() {
            match self.phase {
                Handoff::LateFinalRenewal => std::thread::sleep(Duration::from_millis(180)),
                Handoff::HoldNextRenewal => std::future::pending::<()>().await,
                _ => {}
            }
        }
        if matches!(self.phase, Handoff::HoldConfirmation) {
            std::future::pending::<()>().await;
        }
        let mut result = self.inner.renew_lease(lease, ttl_ms).await?;
        match self.phase {
            Handoff::WrongKey => result.key.push_str("-wrong"),
            Handoff::WrongToken => result.token.push_str("-wrong"),
            Handoff::Expired => result.expires_unix_ms = now_unix_ms(),
            Handoff::Unavailable => return Err(DurableError::Store("lost reply".into())),
            _ => {}
        }
        Ok(result)
    }

    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        if matches!(self.phase, Handoff::HoldRelease) {
            std::future::pending::<()>().await;
        }
        self.inner.release_lease(lease).await
    }
}

#[tokio_orchestration::test]
async fn dispatch_deadline_bounds_store_confirmation() {
    let store = Arc::new(HandoffStore::new(Handoff::HoldConfirmation));
    let probe = Arc::new(Probe::default());
    let backend = DurableFsmBackend::new(probe.clone(), store, "decision");
    let mut req = request();
    req.deadline_unix_ms = Some(now_unix_ms() + 80);
    let response = tokio::time::timeout(Duration::from_secs(2), backend.execute(req.clone()))
        .await
        .expect("confirmation exceeded dispatch deadline")
        .unwrap();
    assert!(response.unknown);
    assert_eq!(response.operation_id.as_ref(), Some(&req.idempotency_key));
    assert_eq!(probe.executions.load(Ordering::SeqCst), 0);
    assert!(backend.admitted(&req, &backend.key(&req)).await.unwrap());
}

#[tokio_orchestration::test]
async fn dispatch_deadline_stops_renewal_without_redispatch() {
    let store = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(120));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let inner = FnFsmBackend::new(move |_: FsmRequest| {
        seen.fetch_add(1, Ordering::SeqCst);
        std::future::pending()
    });
    let backend =
        DurableFsmBackend::new(Arc::new(inner), store.clone(), "decision").with_lease_ttl_ms(120);
    let mut req = request();
    req.deadline_unix_ms = Some(now_unix_ms() + 240);
    let response = tokio::time::timeout(Duration::from_secs(2), backend.execute(req.clone()))
        .await
        .expect("unbounded renewal")
        .unwrap();
    assert!(response.unknown);
    assert_eq!(response.operation_id.as_ref(), Some(&req.idempotency_key));
    tokio::time::sleep(Duration::from_millis(180)).await;
    let lease = store
        .claim_lease(&backend.key(&req))
        .await
        .unwrap()
        .unwrap();
    store.release_lease(&lease).await.unwrap();
    req.deadline_unix_ms = None;
    assert!(backend.execute(req).await.unwrap().unknown);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio_orchestration::test]
async fn dispatch_deadline_discards_synchronous_late_receipt() {
    let inner = FnFsmBackend::new(|request: FsmRequest| async move {
        std::thread::sleep(Duration::from_millis(120));
        let mut receipt = DurableFsmBackend::unknown(&request, "late");
        receipt.unknown = false;
        Ok(receipt)
    });
    let backend = DurableFsmBackend::new(
        Arc::new(inner),
        Arc::new(MemoryIdempotencyStore::default()),
        "decision",
    );
    let mut req = request();
    req.deadline_unix_ms = Some(now_unix_ms() + 60);
    let response = backend.execute(req.clone()).await.unwrap();
    assert!(response.unknown);
    assert_eq!(response.operation_id.as_ref(), Some(&req.idempotency_key));
    assert!(backend.lookup_terminal(&req).await.unwrap().is_none());
}

fn stalled_backend() -> Arc<dyn FsmBackend> {
    Arc::new(FnFsmBackend::new(|_: FsmRequest| std::future::pending()))
}

const SHORT_LEASE: u64 = 160;

fn short_store(phase: Handoff) -> Arc<HandoffStore> {
    let mut store = HandoffStore::new(phase);
    store.inner = store.inner.with_lease_ttl_ms(SHORT_LEASE);
    Arc::new(store)
}

async fn dispatch_without_deadline(
    phase: Handoff,
    heartbeat: bool,
    stall: bool,
    expected_calls: usize,
) {
    let store = short_store(phase);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let inner = FnFsmBackend::new(move |req: FsmRequest| {
        seen.fetch_add(1, Ordering::SeqCst);
        async move {
            if stall {
                return std::future::pending().await;
            }
            let mut receipt = DurableFsmBackend::unknown(&req, "confirmed");
            receipt.unknown = false;
            Ok(receipt)
        }
    });
    let mut backend = DurableFsmBackend::new(Arc::new(inner), store, "decision");
    if heartbeat {
        backend = backend.with_lease_ttl_ms(SHORT_LEASE);
    }
    let req = request();
    let result = tokio::time::timeout(Duration::from_secs(2), backend.execute(req.clone()))
        .await
        .expect("operation exceeded the live lease")
        .unwrap();
    assert!(result.unknown);
    assert_eq!(result.operation_id.as_ref(), Some(&req.idempotency_key));
    assert!(backend.admitted(&req, &backend.key(&req)).await.unwrap());
    let committed = matches!(phase, Handoff::LostTerminalAck);
    assert_eq!(
        backend.lookup_terminal(&req).await.unwrap().is_some(),
        committed
    );
    let replay = tokio::time::timeout(Duration::from_secs(2), backend.execute(req))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replay.unknown, !committed);
    assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
}

#[tokio_orchestration::test]
async fn lease_bound_first_confirmation() {
    dispatch_without_deadline(Handoff::HoldConfirmation, false, false, 0).await;
}

#[tokio_orchestration::test]
async fn lease_bound_one_shot_dispatch() {
    dispatch_without_deadline(Handoff::NoTransfer, false, true, 1).await;
}

#[tokio_orchestration::test]
async fn lease_bound_blocked_heartbeat() {
    dispatch_without_deadline(Handoff::HoldNextRenewal, true, true, 1).await;
}

#[tokio_orchestration::test]
async fn lease_bound_last_confirmation() {
    dispatch_without_deadline(Handoff::HoldNextRenewal, true, false, 1).await;
}

#[tokio_orchestration::test]
async fn lease_bound_terminal_reply_lost() {
    dispatch_without_deadline(Handoff::LostTerminalAck, true, false, 1).await;
}

#[tokio_orchestration::test]
async fn lease_bound_dispatch_intent_reply_lost() {
    dispatch_without_deadline(Handoff::LostIntentAck, true, false, 0).await;
}

#[tokio_orchestration::test]
async fn lease_bound_recovery_release() {
    let probe = Arc::new(Probe::default());
    let backend =
        DurableFsmBackend::new(probe.clone(), short_store(Handoff::HoldRelease), "decision");
    let req = request();
    assert!(backend
        .record_dispatch(&req, &backend.key(&req))
        .await
        .unwrap());
    let result = tokio::time::timeout(Duration::from_secs(2), backend.reconcile(&req))
        .await
        .expect("inconclusive recovery blocked in cleanup")
        .unwrap();
    assert!(result.unknown);
    assert_eq!(probe.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(probe.executions.load(Ordering::SeqCst), 0);
}

async fn terminal_deadline(phase: Handoff, committed: bool) {
    let store = Arc::new(HandoffStore::new(phase));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let inner = FnFsmBackend::new(move |req: FsmRequest| {
        seen.fetch_add(1, Ordering::SeqCst);
        async move {
            let mut receipt = DurableFsmBackend::unknown(&req, "confirmed");
            receipt.unknown = false;
            Ok(receipt)
        }
    });
    let backend =
        DurableFsmBackend::new(Arc::new(inner), store, "decision").with_lease_ttl_ms(5_000);
    let mut req = request();
    req.deadline_unix_ms = Some(now_unix_ms() + 100);
    let result = tokio::time::timeout(Duration::from_secs(2), backend.execute(req.clone()))
        .await
        .expect("terminal write exceeded deadline")
        .unwrap();
    assert!(result.unknown);
    assert_eq!(result.operation_id.as_ref(), Some(&req.idempotency_key));
    assert_eq!(
        backend.lookup_terminal(&req).await.unwrap().is_some(),
        committed
    );
    assert_eq!(
        backend.execute(req.clone()).await.unwrap().unknown,
        !committed
    );
    assert_eq!(backend.reconcile(&req).await.unwrap().unknown, !committed);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio_orchestration::test]
async fn dispatch_deadline_rechecks_after_completion_renewal() {
    terminal_deadline(Handoff::LateFinalRenewal, false).await;
}

#[tokio_orchestration::test]
async fn dispatch_deadline_recovers_lost_terminal_ack() {
    terminal_deadline(Handoff::LostTerminalAck, true).await;
}

#[tokio_orchestration::test]
async fn dispatch_deadline_bounds_inline_node() {
    let mut ctx = super::tests::context();
    ctx.deadline_unix_ms = Some(now_unix_ms() + 80);
    let node = FsmNode::new(stalled_backend());
    let outcome = tokio::time::timeout(
        Duration::from_secs(2),
        node.execute(&super::tests::node(), ctx),
    )
    .await
    .expect("node exceeded deadline")
    .unwrap();
    assert!(
        matches!(outcome, NodeOutcome::Unknown { operation_id, .. } if operation_id == "run:fsm:step")
    );
}

#[tokio_orchestration::test]
async fn dispatch_deadline_bounds_decision_probability() {
    let policy = FsmProbabilityBackend::new(stalled_backend(), "orders", "v1");
    let mut ctx =
        parrot_decision_core::ProbabilityRequestContext::for_policy("credit", "v1", None, 1);
    ctx.deadline_unix_ms = Some(now_unix_ms() + 80);
    ctx.idempotency_key = Some("credit-1".into());
    let request = parrot_decision_core::ProbabilityRequest {
        policy_id: "credit".into(),
        policy_version: "v1".into(),
        input: OrchestrationValue::Null,
        seed: None,
        max_samples: 1,
    };
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        policy.evaluate_with_context(request, ctx, ProbabilityCall::Execute),
    )
    .await
    .expect("probability exceeded deadline");
    assert!(
        matches!(result, Err(DecisionError::OutcomeUnknown { operation_id: Some(id), .. }) if id == "credit-1")
    );
}

async fn check_handoff(phase: Handoff) {
    for renew in [false, true] {
        let request = request();
        let probe = Arc::new(Probe::default());
        let store = Arc::new(HandoffStore::new(phase));
        let mut backend = DurableFsmBackend::new(probe.clone(), store.clone(), "decision");
        if renew {
            backend = backend.with_lease_ttl_ms(10_000);
        }
        let response = match phase {
            Handoff::BeforeClaimReturns => {
                assert!(backend
                    .record_dispatch(&request, &backend.key(&request))
                    .await
                    .unwrap());
                backend.reconcile(&request).await.unwrap()
            }
            _ => backend.execute(request.clone()).await.unwrap(),
        };
        assert!(response.unknown);
        assert_eq!(
            response.operation_id.as_ref(),
            Some(&request.idempotency_key)
        );
        assert_eq!(probe.executions.load(Ordering::SeqCst), 0, "stale dispatch");
        assert_eq!(probe.lookups.load(Ordering::SeqCst), 0, "stale lookup");
        assert!(backend
            .admitted(&request, &backend.key(&request))
            .await
            .unwrap());
        assert!(backend.lookup_terminal(&request).await.unwrap().is_none());
        let owner = if matches!(phase, Handoff::AfterIntent | Handoff::BeforeClaimReturns) {
            store.successor.get().unwrap()
        } else {
            store.original.get().unwrap()
        };
        assert!(store.inner.claim_lease(&owner.key).await.unwrap().is_none());
        store.release_lease(owner).await.unwrap();
        assert!(backend.execute(request.clone()).await.unwrap().unknown);
        assert_eq!(probe.executions.load(Ordering::SeqCst), 0);
    }
}

#[tokio_orchestration::test]
async fn handoff_after_intent_fences_dispatch() {
    check_handoff(Handoff::AfterIntent).await;
}

#[tokio_orchestration::test]
async fn handoff_before_recovery_claim_returns_fences_lookup() {
    check_handoff(Handoff::BeforeClaimReturns).await;
}

#[tokio_orchestration::test]
async fn ambiguous_or_invalid_confirmation_never_dispatches() {
    for phase in [
        Handoff::WrongKey,
        Handoff::WrongToken,
        Handoff::Expired,
        Handoff::Unavailable,
    ] {
        check_handoff(phase).await;
    }
}

#[tokio_orchestration::test]
async fn initial_confirmation_uses_remaining_or_configured_ttl() {
    for ttl in [None, Some(120_000)] {
        let store = Arc::new(HandoffStore::new(Handoff::NoTransfer));
        let probe = Arc::new(Probe::default());
        let mut backend = DurableFsmBackend::new(probe.clone(), store.clone(), "decision");
        if let Some(ms) = ttl {
            backend = backend.with_lease_ttl_ms(ms);
        }
        assert!(backend.execute(request()).await.unwrap().unknown);
        assert_eq!(probe.executions.load(Ordering::SeqCst), 1);
        let actual = *store.first_ttl.get().unwrap();
        match ttl {
            Some(expected) => assert_eq!(actual, expected),
            None => assert!((1..=60_000).contains(&actual)),
        }
    }
}

#[tokio_orchestration::test]
async fn expired_dispatch_allows_only_existing_ledger_recovery() {
    let mut request = request();
    request.deadline_unix_ms = Some(now_unix_ms());
    let probe = Arc::new(Probe::default());
    let store = Arc::new(MemoryIdempotencyStore::default());
    let backend = DurableFsmBackend::new(probe.clone(), store.clone(), "decision");
    assert!(backend.execute(request.clone()).await.unwrap().unknown);
    assert!(!backend
        .admitted(&request, &backend.key(&request))
        .await
        .unwrap());
    assert!(backend
        .record_dispatch(&request, &backend.key(&request))
        .await
        .unwrap());
    assert!(backend.reconcile(&request).await.unwrap().unknown);
    assert_eq!(probe.lookups.load(Ordering::SeqCst), 1);
    let mut lease = store
        .claim_lease(&backend.key(&request))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        backend
            .with_renewal(
                &mut lease,
                request.deadline_unix_ms,
                probe.execute(request.clone())
            )
            .await,
        Err(DurableError::Fenced)
    ));
    assert_eq!(probe.executions.load(Ordering::SeqCst), 0);
}
