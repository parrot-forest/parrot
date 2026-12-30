use super::super::tests::{id, LoseReply};
use super::*;
use parrot_orchestration_runtime::MemoryAtomicDurableStore;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn imported_summary_checks_every_page_and_recovers_lost_ack() {
    let store = Arc::new(LoseReply::default());
    let journal = ActorStreamJournal::new(store.clone());
    let id = id();
    journal.begin(&id, u64::MAX).await.unwrap();
    let mut manifest = ActorStreamManifest::new(&id).unwrap();
    let mut changed = manifest.clone();
    for i in 0..130 {
        let value = Value::Integer(i);
        manifest.record(&value).unwrap();
        changed
            .record(&Value::Integer(if i == 64 { 999 } else { i }))
            .unwrap();
        journal.append(&id, i as u64, value, false).await.unwrap();
    }
    let end = ActorStreamOutcome::Completed(Value::Bytes(vec![1, 2]));
    let receipt = manifest.clone().receipt("commit-23", end.clone()).unwrap();
    let wrong = changed.receipt("commit-23", end.clone()).unwrap();
    assert!(journal.reconcile(&id, &wrong).await.is_err());
    let mut bad = receipt.clone();
    bad.summary = Some(Value::Null);
    assert!(journal.reconcile(&id, &bad).await.is_err());
    bad = receipt.clone();
    bad.seal.frames = u64::MAX;
    assert!(journal.reconcile(&id, &bad).await.is_err());
    assert!(journal.progress(&id).await.unwrap().summary.is_none());
    store.lose.store(true, Ordering::SeqCst);
    journal.reconcile(&id, &receipt).await.unwrap();
    journal.reconcile(&id, &receipt).await.unwrap();
    assert!(journal
        .reconcile(&id, &manifest.receipt("other", end).unwrap())
        .await
        .is_err());
    assert_eq!(store.read(&stream_key(&id)).await.unwrap().len(), 131);
    assert_eq!(
        journal.progress(&id).await.unwrap().summary,
        receipt.summary
    );
    let mut row = store.load(&stream_key(&id)).await.unwrap().unwrap();
    row.input = None;
    store.save(row.clone()).await.unwrap();
    assert!(journal.progress(&id).await.is_err());
    row.input = Some(Value::Bytes(vec![0]));
    store.save(row).await.unwrap();
    assert!(journal.progress(&id).await.is_err());
}

#[tokio::test]
async fn imported_stop_fences_late_completion_and_conflicting_recovery() {
    let store = Arc::new(MemoryAtomicDurableStore::default());
    let journal = ActorStreamJournal::new(store.clone());
    let id = id();
    let manifest = ActorStreamManifest::new(&id).unwrap();
    let cancelled = manifest
        .clone()
        .receipt("cancel", ActorStreamOutcome::Cancelled)
        .unwrap();
    let failed = manifest
        .receipt(
            "failed",
            ActorStreamOutcome::Failed {
                code: "declined".into(),
            },
        )
        .unwrap();
    assert!(journal.reconcile(&id, &cancelled).await.is_err());
    journal.begin(&id, u64::MAX).await.unwrap();
    let (cancel, fail) = tokio::join!(
        journal.reconcile(&id, &cancelled),
        journal.reconcile(&id, &failed)
    );
    assert_ne!(cancel.is_ok(), fail.is_ok());
    assert!(journal.append(&id, 0, Value::Null, true).await.is_err());
    let cause = if cancel.is_ok() {
        ResolutionStop::Cancelled
    } else {
        ResolutionStop::Failed("declined".into())
    };
    assert!(
        matches!(journal.producer(&id).await.unwrap(),Some(Producer::Stopped(actual)) if actual==cause)
    );
    assert_eq!(store.read(&stream_key(&id)).await.unwrap().len(), 1);
}

#[tokio::test]
async fn producer_and_recovery_cannot_replace_one_another_or_use_foreign_receipts() {
    let journal = ActorStreamJournal::new(Arc::new(MemoryAtomicDurableStore::default()));
    let id = id();
    journal.begin(&id, u64::MAX).await.unwrap();
    let mut other = id.clone();
    other.tenant_id.push('x');
    let end = ActorStreamOutcome::Completed(Value::Null);
    let wrong = ActorStreamManifest::new(&other)
        .unwrap()
        .receipt("wrong", end.clone())
        .unwrap();
    assert!(journal.reconcile(&id, &wrong).await.is_err());
    let mut manifest = ActorStreamManifest::new(&id).unwrap();
    assert!(manifest.clone().receipt("", end.clone()).is_err());
    assert!(manifest
        .clone()
        .receipt("ref", ActorStreamOutcome::Failed { code: "x\n".into() })
        .is_err());
    assert!(manifest.record(&Value::Number(f64::NAN)).is_err());
    let stale = manifest.clone().receipt("old", end.clone()).unwrap();
    manifest.record(&Value::Integer(10)).unwrap();
    let receipt = manifest.receipt("new", end).unwrap();
    assert!(journal.reconcile(&id, &receipt).await.is_err());
    journal
        .append(&id, 0, Value::Integer(10), false)
        .await
        .unwrap();
    assert!(journal.reconcile(&id, &stale).await.is_err());
    journal
        .append(&id, 1, Value::Integer(11), true)
        .await
        .unwrap();
    assert!(journal.reconcile(&id, &receipt).await.is_err());
    assert_eq!(
        journal.progress(&id).await.unwrap().summary,
        Some(Value::Integer(11))
    );
}
