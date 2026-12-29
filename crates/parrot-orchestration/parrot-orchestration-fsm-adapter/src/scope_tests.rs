use super::receipt_tests::{receipt, request};
use super::*;
use parrot_orchestration_durable::FileIdempotencyStore;
use parrot_orchestration_runtime::MemoryIdempotencyStore;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};

fn pair() -> (FsmRequest, FsmRequest) {
    let mut a = request(FsmOperation::Transition);
    a.tenant_id = "shop:eu".into();
    let mut b = a.clone();
    b.tenant_id = "shop".into();
    b.machine_id = "eu:orders".into();
    (a, b)
}

// Reproduce the pre-migration keys independently of the current key builder.
const OLD: &str = "app:shop:eu:orders:v1:Transition:order-1:operation-1";

fn old_intent() -> (String, RunResult) {
    let (a, _) = pair();
    let key = format!("fsm-intent:v1:{:x}", Sha256::digest(OLD.as_bytes()));
    let data = serde_json::to_vec(&(
        "app",
        a.tenant_id,
        a.machine_id,
        a.definition_version,
        a.operation,
        a.instance_id,
        a.idempotency_key,
        a.input,
        a.metadata,
    ))
    .unwrap();
    let result = RunResult {
        run_id: key.clone(),
        output: OrchestrationValue::Bytes(Sha256::digest(data).to_vec()),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        steps: 0,
        events: vec![],
    };
    (key, result)
}

#[derive(Default)]
struct Engine {
    calls: AtomicUsize,
    lookups: AtomicUsize,
}

fn success(request: &FsmRequest) -> FsmResponse {
    FsmResponse {
        output: serde_json::json!({"$type":"text","value":request.tenant_id}),
        ..receipt(Some(&request.idempotency_key), false)
    }
}

#[async_trait]
impl FsmBackend for Engine {
    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(success(&request))
    }

    async fn reconcile(
        &self,
        request: &FsmRequest,
    ) -> Result<Option<FsmResponse>, FsmAdapterError> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        Ok(Some(success(request)))
    }
}

#[tokio_orchestration::test]
async fn distinct_scopes_survive_file_reopen() {
    let root = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::default());
    let open = || {
        DurableFsmBackend::new(
            engine.clone(),
            Arc::new(FileIdempotencyStore::new(root.path())),
            "app",
        )
    };
    let (a, b) = pair();
    let writer = open();
    for item in [&a, &b] {
        assert_eq!(writer.execute(item.clone()).await.unwrap(), success(item));
    }
    drop(writer);
    let reader = open();
    for item in [&b, &a] {
        assert_eq!(
            reader.lookup_terminal(item).await.unwrap(),
            Some(success(item))
        );
        assert_eq!(reader.reconcile(item).await.unwrap(), success(item));
        let mut changed = item.clone();
        changed.input = Value::Null;
        assert!(matches!(
            reader.execute(changed).await,
            Err(FsmAdapterError::Configuration(_))
        ));
    }
    assert_eq!(engine.calls.load(Ordering::SeqCst), 2);
    assert_eq!(engine.lookups.load(Ordering::SeqCst), 0);
}

#[tokio_orchestration::test]
async fn old_intent_claim_blocks_new_dispatch_until_released() {
    let engine = Arc::new(Engine::default());
    let store = Arc::new(MemoryIdempotencyStore::default());
    let backend = DurableFsmBackend::new(engine.clone(), store.clone(), "app");
    let (a, b) = pair();
    let (key, _) = old_intent();
    let old = store.claim_lease(&key).await.unwrap().unwrap();
    assert!(backend.execute(a.clone()).await.unwrap().unknown);
    assert_eq!(engine.calls.load(Ordering::SeqCst), 0);
    store.release_lease(&old).await.unwrap();
    assert_eq!(backend.execute(a.clone()).await.unwrap(), success(&a));
    assert!(store.claim_lease(&key).await.unwrap().is_none());
    assert_eq!(backend.execute(b.clone()).await.unwrap(), success(&b));
    assert_eq!(engine.calls.load(Ordering::SeqCst), 2);
}

#[tokio_orchestration::test]
async fn old_intent_replays_or_recovers_only_original_operation() {
    for terminal in [false, true] {
        let engine = Arc::new(Engine::default());
        let store = Arc::new(MemoryIdempotencyStore::default());
        let backend = DurableFsmBackend::new(engine.clone(), store.clone(), "app");
        let (a, b) = pair();
        let (key, intent) = old_intent();
        store.put(key.clone(), intent.clone()).await.unwrap();
        if terminal {
            store
                .put(
                    OLD.into(),
                    DurableFsmBackend::encode_response(&success(&a)).unwrap(),
                )
                .await
                .unwrap();
        }
        assert!(matches!(
            backend.execute(b.clone()).await,
            Err(FsmAdapterError::Configuration(_))
        ));
        assert!(matches!(
            backend.reconcile(&b).await,
            Err(FsmAdapterError::Configuration(_))
        ));
        let first = backend.execute(a.clone()).await.unwrap();
        assert_eq!(first.unknown, !terminal);
        assert_eq!(backend.reconcile(&a).await.unwrap(), success(&a));
        assert_eq!(
            backend.lookup_terminal(&a).await.unwrap(),
            Some(success(&a))
        );
        assert_eq!(store.get(&key).await.unwrap(), Some(intent));
        assert_eq!(engine.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            engine.lookups.load(Ordering::SeqCst),
            usize::from(!terminal)
        );
    }
}

#[tokio_orchestration::test]
async fn old_result_without_intent_never_dispatches() {
    let engine = Arc::new(Engine::default());
    let store = Arc::new(MemoryIdempotencyStore::default());
    let backend = DurableFsmBackend::new(engine.clone(), store.clone(), "app");
    let (a, b) = pair();
    store
        .put(
            OLD.into(),
            DurableFsmBackend::encode_response(&success(&a)).unwrap(),
        )
        .await
        .unwrap();
    for item in [a, b] {
        assert!(backend.execute(item.clone()).await.unwrap().unknown);
        assert!(backend.lookup_terminal(&item).await.unwrap().is_none());
        assert!(backend.reconcile(&item).await.unwrap().unknown);
    }
    assert!(store.get(&old_intent().0).await.unwrap().is_none());
    assert_eq!(engine.calls.load(Ordering::SeqCst), 0);
    assert_eq!(engine.lookups.load(Ordering::SeqCst), 0);
}

#[tokio_orchestration::test]
async fn reads_and_expired_attempts_do_not_reserve_old_slot() {
    let engine = Arc::new(Engine::default());
    let store = Arc::new(MemoryIdempotencyStore::default());
    let backend = DurableFsmBackend::new(engine.clone(), store.clone(), "app");
    let (mut a, _) = pair();
    assert!(backend.lookup_terminal(&a).await.unwrap().is_none());
    assert!(backend.reconcile(&a).await.unwrap().unknown);
    a.deadline_unix_ms = Some(1);
    assert!(backend.execute(a).await.unwrap().unknown);
    assert_eq!(engine.calls.load(Ordering::SeqCst), 0);
    assert_eq!(engine.lookups.load(Ordering::SeqCst), 0);
    assert!(store.claim_lease(&old_intent().0).await.unwrap().is_some());
}

#[tokio_orchestration::test]
async fn process_exit_after_marker_does_not_consume_the_operation() {
    const DIRECTORY: &str = "PARROT_FSM_TEST_EXIT_AFTER_MARKER_DIR";
    let (a, _) = pair();
    let engine = Arc::new(Engine::default());
    if let Some(dir) = std::env::var_os(DIRECTORY) {
        let backend =
            DurableFsmBackend::new(engine, Arc::new(FileIdempotencyStore::new(dir)), "app");
        let key = backend.ledger_key(&a, true).await.unwrap().unwrap();
        assert!(key.starts_with("fsm-result:v2:"));
        std::process::exit(44);
    }
    let root = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "scope_tests::process_exit_after_marker_does_not_consume_the_operation",
        ])
        .env(DIRECTORY, root.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(44), "{output:?}");
    let store = Arc::new(FileIdempotencyStore::new(root.path()));
    assert!(store.claim_lease(&old_intent().0).await.unwrap().is_none());
    let backend = DurableFsmBackend::new(engine.clone(), store, "app");
    assert!(backend.lookup_terminal(&a).await.unwrap().is_none());
    assert!(backend.reconcile(&a).await.unwrap().unknown);
    for _ in 0..2 {
        assert_eq!(backend.execute(a.clone()).await.unwrap(), success(&a));
    }
    assert_eq!(engine.calls.load(Ordering::SeqCst), 1);
    assert_eq!(engine.lookups.load(Ordering::SeqCst), 0);
}
