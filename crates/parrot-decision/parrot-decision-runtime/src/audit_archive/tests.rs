use super::*;
use crate::{
    DecisionAuditRecord, DecisionAuditSink, DurableDecisionAuditCursorStore,
    EventStoreDecisionAuditSink, HmacSha256DecisionAuditSigner, MemoryDecisionAuditCursorStore,
};
use parrot_orchestration_core::{OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_runtime::{MemoryAtomicDurableStore, MemoryEventStore};
use std::{collections::BTreeMap, sync::Mutex};

const RUN: &str = "source";
const UNTIL: u64 = 4102444800000;

#[derive(Default)]
struct Store(Mutex<BTreeMap<String, ArchiveObject>>);

#[async_trait]
impl ArchiveStore for Store {
    async fn create_if_absent(
        &self,
        key: &str,
        bytes: &[u8],
        retain_until_ms: u64,
    ) -> Result<(), Error> {
        self.0
            .lock()
            .unwrap()
            .entry(key.into())
            .or_insert_with(|| ArchiveObject {
                version: "1".into(),
                retain_until_ms,
                bytes: bytes.to_vec(),
            });
        Ok(())
    }

    async fn read(&self, key: &str) -> Result<Option<ArchiveObject>, Error> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }
}

fn archiver(source: &Arc<MemoryEventStore>, store: &Arc<Store>) -> DecisionAuditArchiver {
    let signer = Arc::new(HmacSha256DecisionAuditSigner::new("key", b"test").unwrap());
    DecisionAuditArchiver::new(
        ArchiveScope {
            source: "app/runtime".into(),
            tenant: "tenant".into(),
            consumer: "consumer".into(),
        },
        source.clone(),
        store.clone(),
        signer.clone(),
        signer,
        UNTIL,
    )
    .unwrap()
}

async fn source(tenant: &str) -> Arc<MemoryEventStore> {
    let source = Arc::new(MemoryEventStore::default());
    source
        .append(OrchestrationEvent {
            event_id: "other".into(),
            run_id: RUN.into(),
            step_id: None,
            node_id: None,
            kind: EventKind::NodeCompleted,
            payload: Some(OrchestrationValue::text("not-for-archive")),
        })
        .await
        .unwrap();
    EventStoreDecisionAuditSink::new(source.clone(), RUN, None, None)
        .append(DecisionAuditRecord {
            tenant_id: tenant.into(),
            trace_id: "trace".into(),
            policy_id: "policy".into(),
            policy_version: "1".into(),
            policy_digest: "policy".into(),
            input_digest: "input".into(),
            output_digest: "output".into(),
            snapshot_digest: None,
            redacted_fields: vec![],
            logical_time: 1,
        })
        .await
        .unwrap();
    source
}

#[tokio::test]
async fn subscription_reset_invalidates_old_receipt_and_new_revision_uses_new_key() {
    let store = Arc::new(Store::default());
    let archive = archiver(&source("tenant").await, &store);
    let cursors = DurableDecisionAuditCursorStore::new(
        Arc::new(MemoryAtomicDurableStore::default()),
        "tenant",
        "consumer",
    )
    .unwrap();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let prior = archive
        .archive_page(RUN, &start, 10)
        .await
        .unwrap()
        .unwrap();
    archive.acknowledge(&prior, &cursors).await.unwrap();
    let current = cursors.load_snapshot(RUN).await.unwrap();
    cursors
        .compare_and_set_snapshot(RUN, current, None)
        .await
        .unwrap();
    let reset = cursors.load_snapshot(RUN).await.unwrap();
    assert_eq!(start.position, reset.position);
    assert_ne!(start.version, reset.version);
    assert!(archive.acknowledge(&prior, &cursors).await.is_err());
    assert_eq!(cursors.load_snapshot(RUN).await.unwrap(), reset);
    let fresh = archive
        .archive_page(RUN, &reset, 10)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(prior.operation_id, fresh.operation_id);
    archive.acknowledge(&fresh, &cursors).await.unwrap();
}

#[tokio::test]
async fn non_decision_page_advances_without_persisting_raw_payload() {
    let store = Arc::new(Store::default());
    let archive = archiver(&source("tenant").await, &store);
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let skipped = archive.archive_page(RUN, &start, 1).await.unwrap().unwrap();
    assert_eq!(skipped.end.offset, 1);
    assert!(skipped.manifest.is_none());
    let raw = store
        .read(&skipped.operation_id)
        .await
        .unwrap()
        .unwrap()
        .bytes;
    assert!(!String::from_utf8(raw).unwrap().contains("not-for-archive"));
    archive.acknowledge(&skipped, &cursors).await.unwrap();
    let next = cursors.load_snapshot(RUN).await.unwrap();
    let decision = archive.archive_page(RUN, &next, 3).await.unwrap().unwrap();
    assert_eq!(decision.end.offset, 2);
    assert_eq!(archive.load(&decision).await.unwrap().len(), 1);
}

#[tokio::test]
async fn receipt_field_substitution_and_revoked_signatures_never_advance_cursor() {
    let store = Arc::new(Store::default());
    let mut archive = archiver(&source("tenant").await, &store);
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let original = archive.archive_page(RUN, &start, 3).await.unwrap().unwrap();
    for i in 0..10 {
        let mut changed = original.clone();
        match i {
            0 => changed.operation_id.push('x'),
            1 => changed.version.push('x'),
            2 => changed.scope.consumer.push('x'),
            3 => changed.end.offset += 1,
            4 => changed.object_sha256.push('x'),
            5 => changed.retain_until_ms += 1,
            6 => changed.start.version = Some("changed".into()),
            7 => changed.manifest = None,
            8 => changed.scope.tenant.push('x'),
            _ => changed.scope.source.push('x'),
        }
        assert!(archive.load(&changed).await.is_err());
        assert!(archive.acknowledge(&changed, &cursors).await.is_err());
    }
    archive.verifier = Arc::new(BTreeMap::<String, HmacSha256DecisionAuditSigner>::new());
    assert!(archive.load(&original).await.is_err());
    assert!(archive.acknowledge(&original, &cursors).await.is_err());
    assert_eq!(cursors.load_snapshot(RUN).await.unwrap(), start);
}

#[tokio::test]
async fn archive_rejects_storage_substitution_and_changed_source_before_cas() {
    let store = Arc::new(Store::default());
    let archive = archiver(&source("tenant").await, &store);
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let receipt = archive.archive_page(RUN, &start, 3).await.unwrap().unwrap();
    let key = &receipt.operation_id;
    let original = store.read(key).await.unwrap().unwrap();
    for i in 0..5 {
        let mut changed = original.clone();
        let mut page: Page = serde_json::from_slice(&changed.bytes).unwrap();
        match i {
            0 => changed.retain_until_ms -= 1,
            1 => changed.version.clear(),
            2 => page.segment = None,
            3 => page.event_sequence_sha256.clear(),
            _ => page.end.offset = usize::MAX,
        }
        changed.bytes = encode(&page).unwrap();
        store.0.lock().unwrap().insert(key.clone(), changed);
        assert!(archive.reconcile(RUN, &start).await.is_err());
        assert!(archive.acknowledge(&receipt, &cursors).await.is_err());
    }
    store.0.lock().unwrap().insert(key.clone(), original);
    let changed = archiver(&source("other").await, &store);
    assert!(changed.reconcile(RUN, &start).await.is_err());
    assert!(changed.acknowledge(&receipt, &cursors).await.is_err());
    let offline = archiver(&Arc::new(MemoryEventStore::default()), &store);
    assert_eq!(offline.load(&receipt).await.unwrap().len(), 1);
    assert!(offline.acknowledge(&receipt, &cursors).await.is_err());
    assert_eq!(cursors.load_snapshot(RUN).await.unwrap(), start);
}

#[tokio::test]
async fn historical_read_uses_receipt_but_ack_requires_current_retention() {
    let store = Arc::new(Store::default());
    let mut archive = archiver(&source("tenant").await, &store);
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let receipt = archive.archive_page(RUN, &start, 2).await.unwrap().unwrap();
    archive.retain_until_ms += 1;
    assert_eq!(archive.load(&receipt).await.unwrap().len(), 1);
    assert!(archive.acknowledge(&receipt, &cursors).await.is_err());
    assert_eq!(cursors.load_snapshot(RUN).await.unwrap(), start);
}

#[tokio::test]
async fn revocation_during_source_read_prevents_ack() {
    use parrot_orchestration_runtime::DurableError;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct LiveTrust {
        source: Arc<MemoryEventStore>,
        active: AtomicBool,
    }
    impl DecisionAuditVerifier for LiveTrust {
        fn verify(
            &self,
            _: &str,
            _: &DecisionAuditRecord,
            _: &crate::DecisionAuditSignature,
        ) -> Result<bool, Error> {
            Ok(self.active.load(Ordering::SeqCst))
        }
    }
    #[async_trait]
    impl EventStore for LiveTrust {
        async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
            self.source.append(event).await
        }
        async fn read(&self, run: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
            self.active.store(false, Ordering::SeqCst);
            self.source.read(run).await
        }
    }
    let source = source("tenant").await;
    let mut archive = archiver(&source, &Arc::new(Store::default()));
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let receipt = archive.archive_page(RUN, &start, 2).await.unwrap().unwrap();
    let live = Arc::new(LiveTrust {
        source,
        active: AtomicBool::new(true),
    });
    archive.source = live.clone();
    archive.verifier = live.clone();
    assert!(archive.acknowledge(&receipt, &cursors).await.is_err());
    assert!(!live.active.load(Ordering::SeqCst));
    assert_eq!(cursors.load_snapshot(RUN).await.unwrap(), start);
}

#[tokio::test]
async fn invalid_run_limits_or_tenant_never_write_an_object() {
    let store = Arc::new(Store::default());
    let archive = archiver(&source("other").await, &store);
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    for limit in [0, MAX_ARCHIVE_EVENTS + 1, 2] {
        assert!(archive.archive_page(RUN, &start, limit).await.is_err());
    }
    assert!(archive.archive_page("", &start, 1).await.is_err());
    let wrong_run = DecisionAuditCursorSnapshot {
        position: Some(EventCursor {
            run_id: "other".into(),
            offset: 0,
        }),
        version: None,
    };
    assert!(archive.archive_page(RUN, &wrong_run, 1).await.is_err());
    assert!(store.0.lock().unwrap().is_empty());
}
