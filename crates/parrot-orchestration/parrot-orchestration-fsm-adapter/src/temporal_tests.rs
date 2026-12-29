use super::*;
use parrot_decision_core::{
    InMemoryTemporalStateStore, ProbabilityRequestContext, TemporalRule, TemporalStateStore,
};
use parrot_orchestration_durable::FileIdempotencyStore;
use parrot_orchestration_runtime::MemoryIdempotencyStore;
use std::sync::atomic::{AtomicUsize, Ordering};

fn state(sequence: u64) -> TemporalState {
    TemporalState {
        sequence,
        count: sequence,
        last_event_at: Some(sequence),
    }
}

fn response(request: &FsmRequest, value: OrchestrationValue) -> FsmResponse {
    FsmResponse {
        output: to_tagged_json(&value).unwrap(),
        operation_id: Some(request.idempotency_key.clone()),
        unknown: false,
        seed: None,
        samples: None,
        replay_digest: None,
    }
}

fn durable() -> (FsmTemporalStateBridge, Arc<AtomicUsize>) {
    let store = Arc::new(InMemoryTemporalStateStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let backend = FnFsmBackend::new(move |req: FsmRequest| {
        let store = store.clone();
        let seen = seen.clone();
        async move {
            seen.fetch_add(1, Ordering::SeqCst);
            let key = &req.instance_id;
            let value = match req.operation {
                FsmOperation::Evaluate => store
                    .load(key)
                    .unwrap()
                    .as_ref()
                    .map(|s| temporal_state_value(s).unwrap())
                    .unwrap_or(OrchestrationValue::Null),
                FsmOperation::Transition => {
                    let OrchestrationValue::Map(args) = from_tagged_json(&req.input).unwrap()
                    else {
                        panic!("expected tagged temporal input")
                    };
                    let expected = req.metadata["expected_sequence"].as_u64().unwrap();
                    let next = parse_temporal_state(args["state"].clone()).unwrap();
                    OrchestrationValue::Bool(store.compare_and_set(key, expected, next).unwrap())
                }
                _ => panic!("unexpected operation"),
            };
            Ok(response(&req, value))
        }
    });
    let ledger = Arc::new(MemoryIdempotencyStore::default());
    let backend = DurableFsmBackend::new(Arc::new(backend), ledger, "test");
    (
        FsmTemporalStateBridge::new(Arc::new(backend), "risk", "v1"),
        calls,
    )
}

#[tokio_orchestration::test]
#[cfg(feature = "actor")]
async fn native_temporal_reopen_evict_and_verify_definition() {
    use parrot_fsm_actor::TypedEngineAdapter;
    use parrot_fsm_core::{ExecutionOptions, FilePersistence};
    let dir = tempfile::tempdir().unwrap();
    let open = |version: Option<&str>| {
        let engine = temporal_machine("windows")
            .persistence(Arc::new(FilePersistence::new(dir.path())))
            .execution_options(ExecutionOptions {
                max_dedup_window: 1,
                ..Default::default()
            })
            .build_engine()
            .unwrap();
        let version = version
            .unwrap_or(engine.definition().definition_version())
            .to_owned();
        let backend = DynEngineBackend::new(Arc::new(TypedEngineAdapter::new(Arc::new(engine))));
        FsmTemporalStateBridge::new(Arc::new(backend), "windows", version)
    };
    let ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
    assert!(open(Some("wrong"))
        .compare_and_set("key", 0, state(1), &ctx)
        .await
        .is_err());
    assert_eq!(open(None).load("key", &ctx).await.unwrap(), None);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    assert!(open(None)
        .compare_and_set("key", 0, state(1), &ctx)
        .await
        .unwrap());
    assert_eq!(open(None).load("key", &ctx).await.unwrap(), Some(state(1)));
    assert!(open(None)
        .reconcile_compare_and_set("key", 0, &state(1), &ctx)
        .await
        .unwrap());
    let mut later = ctx.clone();
    later.idempotency_key = Some("next".into());
    assert!(open(None)
        .compare_and_set("key", 1, state(2), &later)
        .await
        .unwrap());
    assert!(matches!(
        open(None)
            .reconcile_compare_and_set("key", 0, &state(1), &ctx)
            .await,
        Err(DecisionError::OutcomeUnknown { .. })
    ));
    assert_eq!(open(None).load("key", &ctx).await.unwrap(), Some(state(2)));
}

#[tokio_orchestration::test]
async fn temporal_parent_deadline_includes_async_backend_waits() {
    let store = FsmTemporalStateBridge::new(
        Arc::new(FnFsmBackend::new(|_request: FsmRequest| async {
            std::future::pending().await
        })),
        "risk",
        "v1",
    );
    let mut ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
    for write in [false, true] {
        ctx.deadline_unix_ms = Some(now_unix_ms() + 50);
        let result = tokio::time::timeout(Duration::from_secs(1), async {
            if write {
                store
                    .compare_and_set("risk", 0, state(1), &ctx)
                    .await
                    .map(|_| ())
            } else {
                store.load("risk", &ctx).await.map(|_| ())
            }
        })
        .await
        .expect("backend outlived temporal deadline");
        let Err(DecisionError::OutcomeUnknown {
            operation_id: Some(id),
            ..
        }) = result
        else {
            panic!("missing temporal operation identity");
        };
        if write {
            assert_eq!(Some(id), ctx.idempotency_key);
        } else {
            assert!(id.starts_with("temporal-read:"));
        }
    }
}

#[tokio_orchestration::test]
async fn loads_observe_new_state_across_a_durable_backend() {
    let (store, _) = durable();
    let ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
    assert_eq!(store.load("risk", &ctx).await.unwrap(), None);
    assert!(store
        .compare_and_set("risk", 0, state(1), &ctx)
        .await
        .unwrap());
    assert_eq!(
        store.load("risk", &ctx).await.unwrap(),
        Some(state(1)),
        "stale temporal load"
    );
}

#[tokio_orchestration::test]
async fn independent_cas_attempts_have_only_one_winner() {
    let (store, _) = durable();
    let update = || AsyncTemporalStateStore::compare_and_set(&store, "risk", 0, state(1));
    assert!(update().await.unwrap());
    assert!(
        !update().await.unwrap(),
        "stale attempt replayed a prior success"
    );
}

#[tokio_orchestration::test]
async fn subsequent_revisions_do_not_conflict_with_first_intent() {
    let (store, _) = durable();
    for seq in 0..4 {
        let result =
            AsyncTemporalStateStore::compare_and_set(&store, "risk", seq, state(seq + 1)).await;
        assert!(
            matches!(result, Ok(true)),
            "revision {seq} failed: {result:?}"
        );
    }
    assert_eq!(
        AsyncTemporalStateStore::load(&store, "risk").await.unwrap(),
        Some(state(4))
    );
}

#[tokio_orchestration::test]
async fn rejected_sequence_never_dispatches_to_an_unchecked_target() {
    let backend = FnFsmBackend::new(|req: FsmRequest| async move {
        panic!(
            "invalid temporal sequence reached backend: {:?}",
            req.operation
        )
    });
    let store = FsmTemporalStateBridge::new(Arc::new(backend), "risk", "v1");
    assert!(
        !AsyncTemporalStateStore::compare_and_set(&store, "risk", 0, state(2))
            .await
            .unwrap()
    );
}

#[tokio_orchestration::test]
async fn wrong_receipt_preserves_original_operation() {
    let backend = FnFsmBackend::new(|req: FsmRequest| async move {
        let mut reply = response(&req, OrchestrationValue::Bool(true));
        reply.operation_id = Some("foreign".into());
        Ok(reply)
    });
    let store = FsmTemporalStateBridge::new(Arc::new(backend), "risk", "v1");
    let ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
    let result = store.compare_and_set("risk", 0, state(1), &ctx).await;
    assert!(
        matches!(&result, Err(DecisionError::OutcomeUnknown {operation_id, ..})
        if operation_id == &ctx.idempotency_key),
        "foreign temporal receipt accepted: {result:?}"
    );
}

#[test]
fn cooldown_never_shortens_on_time_overflow() {
    let rule = TemporalRule {
        valid_from: None,
        valid_until: None,
        cooldown_ms: Some(2),
        max_count: None,
    };
    let mut current = TemporalState {
        last_event_at: Some(u64::MAX - 1),
        ..state(1)
    };
    let before = current.clone();
    assert!(
        !rule.apply(&mut current, u64::MAX).unwrap(),
        "cooldown shortened by overflow"
    );
    assert_eq!(current, before);
    current.last_event_at = Some(u64::MAX - 2);
    assert!(rule.apply(&mut current, u64::MAX).unwrap());
}

#[tokio_orchestration::test]
async fn competing_identical_writes_observe_one_success() {
    let (store, calls) = durable();
    let start = Arc::new(tokio::sync::Barrier::new(16));
    let mut workers = Vec::new();
    for _ in 0..16 {
        let peer = store.clone();
        let gate = start.clone();
        workers.push(tokio::spawn(async move {
            gate.wait().await;
            AsyncTemporalStateStore::compare_and_set(&peer, "balance", 0, state(1))
                .await
                .unwrap()
        }));
    }
    let mut winners = 0;
    for worker in workers {
        winners += usize::from(worker.await.unwrap());
    }
    assert_eq!(winners, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 16);
}

#[tokio_orchestration::test]
async fn explicit_retry_and_expired_reconciliation_reopen_the_same_ledger() {
    let root = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let open = || {
        let seen = calls.clone();
        let backend = FnFsmBackend::new(move |req: FsmRequest| {
            assert_eq!(seen.fetch_add(1, Ordering::SeqCst), 0);
            async move { Ok(response(&req, OrchestrationValue::Bool(true))) }
        });
        let ledger = DurableFsmBackend::new(
            Arc::new(backend),
            Arc::new(FileIdempotencyStore::new(root.path())),
            "audit",
        );
        FsmTemporalStateBridge::new(Arc::new(ledger), "risk", "v1")
    };
    let mut ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
    ctx.idempotency_key = Some("payment-1".into());
    assert!(open()
        .compare_and_set("risk", 0, state(1), &ctx)
        .await
        .unwrap());
    assert!(open()
        .compare_and_set("risk", 0, state(1), &ctx)
        .await
        .unwrap());
    assert!(open()
        .compare_and_set("risk", 1, state(2), &ctx)
        .await
        .is_err());
    ctx.deadline_unix_ms = Some(1);
    assert!(open()
        .compare_and_set("risk", 0, state(1), &ctx)
        .await
        .is_err());
    assert!(open()
        .reconcile_compare_and_set("risk", 0, &state(1), &ctx)
        .await
        .unwrap());
    ctx.tenant_id = "another".into();
    assert!(matches!(
        open()
            .reconcile_compare_and_set("risk", 0, &state(1), &ctx)
            .await,
        Err(DecisionError::OutcomeUnknown { .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio_orchestration::test]
async fn malformed_write_reply_is_not_a_terminal_ledger_entry() {
    let ledger = Arc::new(MemoryIdempotencyStore::default());
    let inner =
        FnFsmBackend::new(
            |req: FsmRequest| async move { Ok(response(&req, OrchestrationValue::Null)) },
        );
    let backend = Arc::new(DurableFsmBackend::new(
        Arc::new(inner),
        ledger.clone(),
        "test",
    ));
    let store = FsmTemporalStateBridge::new(backend.clone(), "risk", "v1");
    let ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
    let request = store
        .request(
            FsmOperation::Transition,
            "risk",
            Some(0),
            Some(&state(1)),
            &ctx,
        )
        .unwrap();
    assert!(
        matches!(store.compare_and_set("risk", 0, state(1), &ctx).await,
        Err(DecisionError::OutcomeUnknown {operation_id, retryable: false, ..})
        if operation_id == ctx.idempotency_key)
    );
    let key = backend.ledger_key(&request, false).await.unwrap().unwrap();
    assert!(backend.admitted(&request, &key).await.unwrap());
    assert!(ledger.get(&key).await.unwrap().is_none());
}
