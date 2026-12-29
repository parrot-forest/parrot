use super::*;
use parrot_orchestration_core::BudgetSnapshot;
use parrot_orchestration_durable::FileIdempotencyStore;
use parrot_orchestration_runtime::MemoryIdempotencyStore;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn request(operation: FsmOperation) -> FsmRequest {
    FsmRequest {
        operation,
        machine_id: "orders".into(),
        definition_version: "v1".into(),
        instance_id: "order-1".into(),
        input: serde_json::json!({"$type":"null"}),
        tenant_id: "tenant-a".into(),
        trace_id: "trace".into(),
        span_id: "span".into(),
        deadline_unix_ms: None,
        budget: BudgetSnapshot::new(10, 1000),
        idempotency_key: "operation-1".into(),
        metadata: serde_json::json!({}),
    }
}

pub(super) fn receipt(id: Option<&str>, unknown: bool) -> FsmResponse {
    FsmResponse {
        output: serde_json::json!({"$type":"text","value":"accepted"}),
        operation_id: id.map(str::to_owned),
        unknown,
        seed: None,
        samples: None,
        replay_digest: None,
    }
}

fn assert_unconfirmed(response: &FsmResponse, request: &FsmRequest) {
    assert!(
        response.unknown,
        "unexpected terminal receipt: {response:?}"
    );
    assert_eq!(
        response.operation_id.as_ref(),
        Some(&request.idempotency_key)
    );
    assert_eq!(response.output, serde_json::json!({"$type":"null"}));
}

async fn check_live_receipt(response: FsmResponse) {
    for operation in [
        FsmOperation::Transition,
        FsmOperation::Evaluate,
        FsmOperation::Distribution,
        FsmOperation::Belief,
        FsmOperation::Simulate,
        FsmOperation::Replay,
        FsmOperation::Actor,
    ] {
        let request = request(operation);
        let store = Arc::new(MemoryIdempotencyStore::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let value = response.clone();
        let inner = FnFsmBackend::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(value.clone()))
        });
        let backend = DurableFsmBackend::new(Arc::new(inner), store.clone(), "orders");
        for _ in 0..2 {
            assert_unconfirmed(&backend.execute(request.clone()).await.unwrap(), &request);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(backend
            .admitted(&request, &backend.key(&request))
            .await
            .unwrap());
        assert!(store.get(&backend.key(&request)).await.unwrap().is_none());
    }
}

#[tokio_orchestration::test]
async fn foreign_success_never_becomes_terminal() {
    for id in ["other", "", "operation-1 "] {
        check_live_receipt(receipt(Some(id), false)).await;
    }
}

#[tokio_orchestration::test]
async fn unknown_always_reports_original_operation() {
    for id in [Some("other"), None, Some("operation-1")] {
        check_live_receipt(receipt(id, true)).await;
    }
}

fn offline(root: &std::path::Path) -> DurableFsmBackend {
    DurableFsmBackend::new(
        Arc::new(FnFsmBackend::new(|_| async {
            panic!("existing intent must never be sent again")
        })),
        Arc::new(FileIdempotencyStore::new(root)),
        "orders",
    )
}

async fn check_reopen(stored: RunResult) {
    let root = tempfile::tempdir().unwrap();
    let request = request(FsmOperation::Transition);
    {
        let writer = offline(root.path());
        assert!(writer
            .record_dispatch(&request, &writer.key(&request))
            .await
            .unwrap());
        writer
            .idempotency
            .put(writer.key(&request), stored.clone())
            .await
            .unwrap();
    }
    let reader = offline(root.path());
    assert_unconfirmed(&reader.execute(request.clone()).await.unwrap(), &request);
    assert_unconfirmed(&reader.reconcile(&request).await.unwrap(), &request);
    assert!(reader.lookup_terminal(&request).await.unwrap().is_none());
    assert_eq!(
        reader.idempotency.get(&reader.key(&request)).await.unwrap(),
        Some(stored)
    );
}

#[tokio_orchestration::test]
async fn reopened_ledger_rejects_foreign_receipt() {
    check_reopen(DurableFsmBackend::encode_response(&receipt(Some("other"), false)).unwrap()).await;
}

#[tokio_orchestration::test]
async fn reopened_ledger_rejects_mismatched_envelope() {
    let mut stored =
        DurableFsmBackend::encode_response(&receipt(Some("operation-1"), false)).unwrap();
    stored.run_id = "foreign".into();
    check_reopen(stored).await;
}

#[tokio_orchestration::test]
async fn reopened_ledger_rejects_unreadable_or_nonterminal_payload() {
    let mut stored =
        DurableFsmBackend::encode_response(&receipt(Some("operation-1"), true)).unwrap();
    check_reopen(stored.clone()).await;
    stored.output = OrchestrationValue::Bytes(b"{".to_vec());
    check_reopen(stored.clone()).await;
    stored.output = OrchestrationValue::Null;
    check_reopen(stored).await;
}

#[tokio_orchestration::test]
async fn replay_preserves_legacy_synchronous_receipts_without_claiming_confirmation() {
    for id in [None, Some("operation-1")] {
        let root = tempfile::tempdir().unwrap();
        let request = request(FsmOperation::Transition);
        let expected = receipt(id, false);
        let writer = DurableFsmBackend::new(
            Arc::new(FnFsmBackend::new(move |_| {
                std::future::ready(Ok(receipt(id, false)))
            })),
            Arc::new(FileIdempotencyStore::new(root.path())),
            "orders",
        );
        assert_eq!(writer.execute(request.clone()).await.unwrap(), expected);
        drop(writer);
        let reader = offline(root.path());
        assert_eq!(reader.execute(request.clone()).await.unwrap(), expected);
        assert_eq!(
            reader.lookup_terminal(&request).await.unwrap(),
            id.map(|_| expected)
        );
    }
}
