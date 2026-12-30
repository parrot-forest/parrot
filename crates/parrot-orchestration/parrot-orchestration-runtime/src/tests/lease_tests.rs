use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_orchestration::time::timeout;

const TTL: u64 = 200;
const LIMIT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
enum Fault {
    ForeignClaim,
    BlankClaim,
    ExpiredClaim,
    Admission,
    Finish,
    LostReceipt,
    WrongKey,
    WrongToken,
    Expired,
    StuckRelease,
}

struct FaultStore {
    inner: MemoryIdempotencyStore,
    fault: Fault,
    renewals: AtomicUsize,
}

impl FaultStore {
    fn new(fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryIdempotencyStore::default().with_lease_ttl_ms(TTL),
            fault,
            renewals: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl IdempotencyStore for FaultStore {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        self.inner.get(key).await
    }
    async fn put(&self, _: String, _: RunResult) -> Result<(), DurableError> {
        panic!("unfenced write");
    }
    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        let mut claim = self.inner.claim_lease(key).await?;
        if let Some(lease) = &mut claim {
            match self.fault {
                Fault::ForeignClaim => lease.key.push_str("-foreign"),
                Fault::BlankClaim => lease.token = " ".into(),
                Fault::ExpiredClaim => lease.expires_unix_ms = 0,
                _ => {}
            }
        }
        Ok(claim)
    }
    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        let index = self.renewals.fetch_add(1, Ordering::SeqCst);
        if matches!(
            (self.fault, index),
            (Fault::Admission, 0) | (Fault::Finish, 1)
        ) {
            return std::future::pending().await;
        }
        let mut response = self.inner.renew_lease(lease, ttl).await?;
        match self.fault {
            Fault::WrongKey => response.key.push_str("-other"),
            Fault::WrongToken => response.token.push_str("-other"),
            Fault::Expired => response.expires_unix_ms = 0,
            _ => {}
        }
        Ok(response)
    }
    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        value: RunResult,
    ) -> Result<(), DurableError> {
        self.inner.put_lease(lease, value).await?;
        if matches!(self.fault, Fault::LostReceipt) {
            return std::future::pending().await;
        }
        Ok(())
    }
    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        if matches!(self.fault, Fault::StuckRelease) {
            return std::future::pending().await;
        }
        self.inner.release_lease(lease).await
    }
}

#[derive(Default)]
struct KeyOnly(AtomicUsize);

#[async_trait]
impl IdempotencyStore for KeyOnly {
    async fn get(&self, _: &str) -> Result<Option<RunResult>, DurableError> {
        Ok(None)
    }
    async fn put(&self, _: String, _: RunResult) -> Result<(), DurableError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio_orchestration::test]
async fn lease_boundary_cannot_infer_ownership_from_missing_result() {
    let keys = KeyOnly::default();
    let (a, b) = tokio_orchestration::join!(keys.claim_lease("key"), keys.claim_lease("key"));
    assert!(a.is_err() && b.is_err(), "unfenced owners: {a:?} {b:?}");
    assert!(keys.claim("key").await.is_err());
    assert!(keys.release("key").await.is_err());
}

#[tokio_orchestration::test]
async fn lease_boundary_rejects_key_only_publication_and_release() {
    let keys = KeyOnly::default();
    let lease = IdempotencyLease {
        key: "key".into(),
        token: "owner".into(),
        expires_unix_ms: u64::MAX,
    };
    let result = runtime()
        .run("run", OrchestrationValue::Null)
        .await
        .unwrap();
    assert!(
        keys.put_lease(&lease, result).await.is_err(),
        "unfenced put succeeded"
    );
    assert_eq!(keys.0.load(Ordering::SeqCst), 0);
    assert!(keys.release_lease(&lease).await.is_err());
    assert!(keys
        .renew_lease(&IdempotencyLease::legacy("key"), 100)
        .await
        .is_err());
}

#[tokio_orchestration::test]
async fn lease_boundary_rejects_invalid_initial_claim_before_checkpoint() {
    for fault in [Fault::ForeignClaim, Fault::BlankClaim, Fault::ExpiredClaim] {
        let cp = Arc::new(MemoryCheckpointStore::default());
        let keys = FaultStore::new(fault);
        let durable = DurableRuntime::new(runtime(), cp.clone(), keys.clone());
        let result = durable.run("key", "run", OrchestrationValue::Null).await;
        assert!(result.is_err());
        assert!(
            cp.load("run").await.unwrap().is_none(),
            "invalid claim reached checkpoint"
        );
        assert_eq!(keys.renewals.load(Ordering::SeqCst), 0);
    }
}

fn runtime() -> InlineRuntime {
    InlineRuntime::new(
        "app",
        "runtime",
        flow(vec![node("echo")], vec![]),
        NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
    )
    .unwrap()
}

#[tokio_orchestration::test]
async fn fixed_lease_expired_start_cannot_write_after_takeover() {
    let cp = Arc::new(MemoryCheckpointStore::default());
    let keys = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(TTL));
    let durable = DurableRuntime::new(runtime(), cp.clone(), keys.clone());
    let blocked = cp.entries.write().await;
    let mut start = Box::pin(durable.run("key", "run", OrchestrationValue::Null));
    assert!(futures::poll!(&mut start).is_pending());
    tokio_orchestration::time::sleep(Duration::from_millis(TTL + 20)).await;
    let next = keys.claim_lease("key").await.unwrap().unwrap();
    drop(blocked);
    let result = timeout(LIMIT, start).await;
    assert!(
        cp.load("run").await.unwrap().is_none(),
        "stale start wrote a checkpoint"
    );
    assert!(
        matches!(result, Ok(Err(RuntimeError::Unknown { .. }))),
        "{result:?}"
    );
    assert_eq!(keys.claims.read().await["key"], next);
}

#[tokio_orchestration::test]
async fn fixed_lease_late_synchronous_load_cannot_enter_execution() {
    #[derive(Default)]
    struct SlowCheckpoint(AtomicUsize);
    #[async_trait]
    impl CheckpointStore for SlowCheckpoint {
        async fn load(&self, _: &str) -> Result<Option<RunCheckpoint>, DurableError> {
            std::thread::sleep(Duration::from_millis(TTL + 20));
            Ok(None)
        }
        async fn save(&self, _: RunCheckpoint) -> Result<(), DurableError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn compare_and_set_fenced(
            &self,
            _: &str,
            _: u64,
            _: u64,
            cp: RunCheckpoint,
        ) -> Result<(), DurableError> {
            self.save(cp).await
        }
    }
    let cp = Arc::new(SlowCheckpoint::default());
    let keys = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(TTL));
    let durable = DurableRuntime::new(runtime(), cp.clone(), keys);
    let result = durable.run("key", "run", OrchestrationValue::Null).await;
    assert!(matches!(result, Err(RuntimeError::Unknown { .. })));
    assert_eq!(cp.0.load(Ordering::SeqCst), 0, "late load admitted a write");
}

#[tokio_orchestration::test]
async fn fixed_lease_expired_resolution_cannot_advance_after_takeover() {
    use super::resolution_tests::{setup, step};
    let (rt, store, cp) = setup(false).await;
    let keys = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(TTL));
    let durable = DurableRuntime::new(rt, store.clone(), keys.clone());
    let blocked = store.entries.write().await;
    let mut resolve = Box::pin(durable.resolve_step("review", "shared", step(&cp, 1)));
    assert!(futures::poll!(&mut resolve).is_pending());
    tokio_orchestration::time::sleep(Duration::from_millis(TTL + 20)).await;
    let next = keys.claim_lease("review").await.unwrap().unwrap();
    drop(blocked);
    let result = timeout(LIMIT, resolve).await;
    assert!(
        store.load("shared").await.unwrap() == Some(cp),
        "stale resolution changed checkpoint"
    );
    assert!(
        matches!(result, Ok(Err(RuntimeError::Unknown { .. }))),
        "{result:?}"
    );
    assert_eq!(keys.claims.read().await["review"], next);
}

#[tokio_orchestration::test]
async fn fixed_lease_bounds_lost_receipt_and_replays_checkpoint() {
    let cp = Arc::new(MemoryCheckpointStore::default());
    let keys = FaultStore::new(Fault::LostReceipt);
    let durable = DurableRuntime::new(runtime(), cp.clone(), keys.clone());
    let invoke = || durable.run("key", "run", OrchestrationValue::text("paid"));
    let result = timeout(LIMIT, invoke()).await;
    assert!(
        matches!(result, Ok(Err(RuntimeError::Unknown { .. }))),
        "{result:?}"
    );
    let saved = cp.load("run").await.unwrap().unwrap();
    assert!(saved.completed);
    assert!(keys.get("key").await.unwrap().is_some());
    assert_eq!(
        invoke().await.unwrap().output,
        OrchestrationValue::text("paid")
    );
    assert_eq!(cp.load("run").await.unwrap(), Some(saved));
    assert_eq!(keys.renewals.load(Ordering::SeqCst), 0);
}

#[tokio_orchestration::test]
async fn fixed_lease_bounds_cleanup_without_masking_original_error() {
    let keys = FaultStore::new(Fault::StuckRelease);
    let durable = DurableRuntime::new(
        runtime(),
        Arc::new(MemoryCheckpointStore::default()),
        keys.clone(),
    );
    let result = timeout(
        LIMIT,
        durable.resolve("missing", "run", "op", OrchestrationValue::Null),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(RuntimeError::NodeFailed { message, .. })) if message.contains("no checkpoint"))
    );
    assert_eq!(keys.renewals.load(Ordering::SeqCst), 0);
    assert!(keys.claim_lease("missing").await.unwrap().is_some());
}

#[tokio_orchestration::test]
async fn durable_renewal_loss_interrupts_checkpoint_load() {
    let cp = Arc::new(MemoryCheckpointStore::default());
    let keys = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(TTL));
    let durable =
        DurableRuntime::new(runtime(), cp.clone(), keys.clone()).with_idempotency_lease_ttl_ms(TTL);
    let blocked = cp.entries.write().await;
    let mut run = Box::pin(durable.run("key", "run", OrchestrationValue::Null));
    assert!(futures::poll!(&mut run).is_pending());
    keys.claims
        .write()
        .await
        .get_mut("key")
        .unwrap()
        .expires_unix_ms = 0;
    let next = keys.claim_lease("key").await.unwrap().unwrap();
    let result = timeout(LIMIT, run).await;
    assert!(
        matches!(result, Ok(Err(RuntimeError::Unknown { .. }))),
        "{result:?}"
    );
    assert_eq!(keys.claims.read().await["key"], next);
    assert!(blocked.is_empty());
}

#[tokio_orchestration::test]
async fn durable_renewal_bounds_admission_confirmation() {
    let cp = Arc::new(MemoryCheckpointStore::default());
    let keys = FaultStore::new(Fault::Admission);
    let durable =
        DurableRuntime::new(runtime(), cp.clone(), keys.clone()).with_idempotency_lease_ttl_ms(TTL);
    let result = timeout(LIMIT, durable.run("key", "run", OrchestrationValue::Null)).await;
    assert!(matches!(result, Ok(Err(_))), "{result:?}");
    assert_eq!(keys.renewals.load(Ordering::SeqCst), 1);
    assert!(cp.load("run").await.unwrap().is_none());
}

async fn check_commit_timeout(fault: Fault) {
    let cp = Arc::new(MemoryCheckpointStore::default());
    let keys = FaultStore::new(fault);
    let durable =
        DurableRuntime::new(runtime(), cp.clone(), keys.clone()).with_idempotency_lease_ttl_ms(TTL);
    let invoke = || durable.run("key", "run", OrchestrationValue::text("paid"));
    let result = timeout(LIMIT, invoke()).await;
    assert!(
        matches!(result, Ok(Err(RuntimeError::Unknown { .. }))),
        "{result:?}"
    );
    let saved = cp.load("run").await.unwrap().unwrap();
    assert!(saved.completed);
    assert_eq!(
        keys.get("key").await.unwrap().is_some(),
        matches!(fault, Fault::LostReceipt)
    );
    let recovered = timeout(LIMIT, invoke()).await.unwrap().unwrap();
    assert_eq!(recovered.output, OrchestrationValue::text("paid"));
    assert_eq!(cp.load("run").await.unwrap(), Some(saved));
}

#[tokio_orchestration::test]
async fn durable_renewal_bounds_final_confirmation() {
    check_commit_timeout(Fault::Finish).await;
}

#[tokio_orchestration::test]
async fn durable_renewal_bounds_lost_commit_receipt() {
    check_commit_timeout(Fault::LostReceipt).await;
}

#[tokio_orchestration::test]
async fn durable_renewal_replays_only_the_committed_resolution_on_receipt_timeout() {
    use super::resolution_tests::{setup, step};
    let (rt, store, cp) = setup(false).await;
    let keys = FaultStore::new(Fault::LostReceipt);
    let durable = DurableRuntime::new(rt, store.clone(), keys).with_idempotency_lease_ttl_ms(TTL);
    let submit = |i| durable.resolve_step("review", "shared", step(&cp, i));
    let result = timeout(LIMIT, submit(1)).await;
    assert!(
        matches!(result, Ok(Err(RuntimeError::Unknown { .. }))),
        "{result:?}"
    );
    let saved = store.load("shared").await.unwrap().unwrap();
    assert_eq!(saved.checkpoint_version, cp.checkpoint_version + 1);
    assert!(matches!(
        submit(0).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert!(matches!(submit(1).await, Err(RuntimeError::Waiting { .. })));
    assert_eq!(store.load("shared").await.unwrap(), Some(saved));
}

#[tokio_orchestration::test]
async fn durable_renewal_rejects_invalid_confirmations_before_dispatch() {
    for fault in [Fault::WrongKey, Fault::WrongToken, Fault::Expired] {
        let cp = Arc::new(MemoryCheckpointStore::default());
        let keys = FaultStore::new(fault);
        let durable = DurableRuntime::new(runtime(), cp.clone(), keys.clone())
            .with_idempotency_lease_ttl_ms(TTL);
        let result = durable.run("key", "run", OrchestrationValue::Null).await;
        assert!(matches!(result, Err(RuntimeError::NodeFailed { .. })));
        assert!(cp.load("run").await.unwrap().is_none());
        assert!(keys.get("key").await.unwrap().is_none());
    }
}

#[tokio_orchestration::test]
async fn durable_renewal_bounds_failed_resolution_cleanup() {
    let keys = FaultStore::new(Fault::StuckRelease);
    let durable = DurableRuntime::new(
        runtime(),
        Arc::new(MemoryCheckpointStore::default()),
        keys.clone(),
    )
    .with_idempotency_lease_ttl_ms(TTL);
    let result = timeout(
        LIMIT,
        durable.resolve("missing", "run", "op", OrchestrationValue::Null),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(RuntimeError::NodeFailed { message, .. })) if message.contains("no checkpoint"))
    );
    assert!(keys.claim_lease("missing").await.unwrap().is_some());
}

#[tokio_orchestration::test]
async fn durable_renewal_control_recovers_after_lost_receipt() {
    let (control, mut command) = control_plane_fixture();
    let keys = FaultStore::new(Fault::LostReceipt);
    let control = control
        .with_idempotency_store(keys.clone())
        .with_idempotency_lease_ttl_ms(TTL);
    assert_eq!(
        control.submit(command.clone()).await.unwrap().status,
        RunStatus::Accepted
    );
    timeout(LIMIT, async {
        while control
            .cancellations
            .lock()
            .await
            .contains_key("control-run")
        {
            tokio_orchestration::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(keys
        .get(&scoped_idempotency_key("tenant", "idem-1"))
        .await
        .unwrap()
        .is_some());
    let saved = control.checkpoints.load("control-run").await.unwrap();
    command.command_id = "retry".into();
    assert_eq!(
        control.submit(command).await.unwrap().status,
        RunStatus::Completed
    );
    assert_eq!(
        control.checkpoints.load("control-run").await.unwrap(),
        saved
    );
}

#[tokio_orchestration::test]
async fn durable_renewal_control_stops_before_admission_on_lease_loss() {
    let (control, command) = control_plane_fixture();
    let keys = FaultStore::new(Fault::WrongToken);
    let control = control
        .with_idempotency_store(keys)
        .with_idempotency_lease_ttl_ms(TTL);
    let blocked = control.tenants.lock().await;
    let result = timeout(LIMIT, control.submit(command)).await;
    drop(blocked);
    assert!(
        matches!(result, Ok(Err(ControlPlaneError::Durable(_)))),
        "{result:?}"
    );
    assert!(control.cancellations.lock().await.is_empty());
    assert!(control
        .checkpoints
        .load("control-run")
        .await
        .unwrap()
        .is_none());
}
