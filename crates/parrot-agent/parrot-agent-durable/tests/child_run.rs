use parrot_agent_core::AgentValue;
use parrot_agent_durable::{
    ChildJournalMode, ChildRunAdmission, ChildRunRecord, ChildRunStatus, ChildRunStore, FileStore,
    MemoryStore, StoreError,
};

fn record() -> ChildRunRecord {
    ChildRunRecord {
        child_run_id: "parent/agent/node/step".into(),
        parent_run_id: "parent".into(),
        node_id: "node".into(),
        step_id: "step".into(),
        status: ChildRunStatus::Running,
        error: None,
        result: None,
    }
}

// A legacy store can insert idempotently but cannot say who inserted a row.
#[derive(Default)]
struct LegacyStore {
    inner: MemoryStore,
    writes: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl ChildRunStore for LegacyStore {
    async fn admit(&self, row: ChildRunRecord) -> Result<ChildRunRecord, StoreError> {
        self.inner.admit(row).await
    }

    async fn get(&self, id: &str) -> Result<Option<ChildRunRecord>, StoreError> {
        let snapshot = self.inner.get(id).await?;
        tokio::task::yield_now().await;
        Ok(snapshot)
    }

    async fn update(&self, row: ChildRunRecord) -> Result<(), StoreError> {
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.update(row).await
    }
}

#[tokio::test]
async fn legacy_defaults_cannot_grant_duplicate_execution() {
    let store = LegacyStore::default();
    let (a, b) = tokio::join!(
        store.admit_with_status(record()),
        store.admit_with_status(record())
    );
    let owners = [a, b]
        .into_iter()
        .filter(|r| matches!(r, Ok(ChildRunAdmission::Created(_))))
        .count();
    assert_eq!(owners, 0, "legacy admission granted execution");
    assert!(store.get(&record().child_run_id).await.unwrap().is_none());
}

#[tokio::test]
async fn legacy_defaults_cannot_drop_request_binding() {
    let store = LegacyStore::default();
    let (a, b) = tokio::join!(
        store.admit_bound(record(), [1; 32]),
        store.admit_bound(record(), [2; 32])
    );
    assert!(
        a.is_err() && b.is_err(),
        "unbound store accepted bound admission: {a:?} {b:?}"
    );
    assert!(store.get(&record().child_run_id).await.unwrap().is_none());
}

#[tokio::test]
async fn legacy_defaults_cannot_report_an_unconditional_write_as_cas() {
    let store = LegacyStore::default();
    let row = store.admit(record()).await.unwrap();
    let (a, b) = tokio::join!(
        store.update_if_revision(row.clone(), 0),
        store.update_if_revision(row.clone(), 0)
    );
    assert!(a.is_err() && b.is_err(), "false CAS successes: {a:?} {b:?}");
    assert!(store.revision(&row.child_run_id).await.is_err());
    assert_eq!(store.writes.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(store.inner.revision(&row.child_run_id).await.unwrap(), 0);
}

#[tokio::test]
async fn memory_child_run_admission_is_idempotent_and_identity_scoped() {
    let store = MemoryStore::default();
    let first = store.admit(record()).await.unwrap();
    let second = store.admit(record()).await.unwrap();
    assert_eq!(first, second);
    let mut completed = first.clone();
    completed.status = ChildRunStatus::Completed;
    completed.result = Some(AgentValue::Text("done".into()));
    store.update(completed.clone()).await.unwrap();
    assert_eq!(
        store.get(&completed.child_run_id).await.unwrap(),
        Some(completed)
    );
}

#[tokio::test]
async fn file_child_run_survives_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let store = FileStore::open(directory.path()).unwrap();
    store.admit(record()).await.unwrap();
    let mut completed = store.get("parent/agent/node/step").await.unwrap().unwrap();
    completed.status = ChildRunStatus::Failed;
    completed.error = Some("boom".into());
    store.update(completed.clone()).await.unwrap();
    let reopened = FileStore::open_existing(directory.path()).unwrap();
    assert_eq!(
        reopened.get(&completed.child_run_id).await.unwrap(),
        Some(completed)
    );
}

#[tokio::test]
async fn child_run_revision_fences_stale_workers_and_terminal_regression() {
    let store = MemoryStore::default();
    let admitted = store.admit(record()).await.unwrap();
    assert_eq!(store.revision(&admitted.child_run_id).await.unwrap(), 0);

    let mut completed = admitted.clone();
    completed.status = ChildRunStatus::Completed;
    completed.result = Some(AgentValue::Text("done".into()));
    let next = store
        .update_if_revision(completed.clone(), 0)
        .await
        .unwrap();
    assert_eq!(next, 1);

    let mut stale = admitted;
    stale.status = ChildRunStatus::Failed;
    let error = store.update_if_revision(stale, 0).await.unwrap_err();
    assert!(matches!(
        error,
        parrot_agent_durable::StoreError::VersionConflict {
            expected: 0,
            actual: 1
        }
    ));

    let mut regression = completed;
    regression.status = ChildRunStatus::Running;
    let error = store.update(regression).await.unwrap_err();
    assert!(matches!(
        error,
        parrot_agent_durable::StoreError::Failure(_)
    ));
}

#[tokio::test]
async fn file_child_run_revision_survives_reopen_and_fences_stale_update() {
    let directory = tempfile::tempdir().unwrap();
    let store = FileStore::open(directory.path()).unwrap();
    let admitted = store.admit(record()).await.unwrap();
    let mut completed = admitted.clone();
    completed.status = ChildRunStatus::Completed;
    completed.result = Some(AgentValue::Text("done".into()));
    assert_eq!(
        store
            .update_if_revision(completed.clone(), 0)
            .await
            .unwrap(),
        1
    );
    let reopened = FileStore::open_existing(directory.path()).unwrap();
    assert_eq!(reopened.revision(&completed.child_run_id).await.unwrap(), 1);
    let mut stale = admitted;
    stale.status = ChildRunStatus::Failed;
    assert!(matches!(
        reopened.update_if_revision(stale, 0).await,
        Err(parrot_agent_durable::StoreError::VersionConflict { .. })
    ));
}

#[tokio::test]
async fn file_child_run_reads_legacy_bare_record_format() {
    let directory = tempfile::tempdir().unwrap();
    let legacy = ChildRunRecord {
        child_run_id: "legacy".into(),
        parent_run_id: "parent".into(),
        node_id: "node".into(),
        step_id: "step".into(),
        status: ChildRunStatus::Running,
        error: None,
        result: None,
    };
    let bytes = serde_json::to_vec(&legacy).unwrap();
    std::fs::write(directory.path().join("child-run-6c6567616379.json"), bytes).unwrap();
    let store = FileStore::open_existing(directory.path()).unwrap();
    assert!(store.requires_journal("legacy").await.unwrap());
    assert_eq!(store.get("legacy").await.unwrap(), Some(legacy.clone()));
    assert_eq!(store.revision("legacy").await.unwrap(), 0);
    assert_eq!(
        store
            .migrate_child_journal_mode(&legacy, None, 0, ChildJournalMode::Unjournaled)
            .unwrap(),
        1
    );
    assert!(!store.requires_journal("legacy").await.unwrap());
    assert!(store.read_bound("legacy", [1; 32]).await.unwrap().is_none());
}

#[tokio::test]
async fn legacy_mode_file_migration_fences_stale_writers_and_survives_reopen() {
    use ChildJournalMode::*;
    for mode in [Required, Unjournaled] {
        let directory = tempfile::tempdir().unwrap();
        let mut original = record();
        original.child_run_id = "legacy".into();
        let old = serde_json::json!({
            "record":original, "binding":vec![8u8; 32], "revision":7,
            "journal_required":false
        });
        std::fs::write(
            directory.path().join("child-run-6c6567616379.json"),
            serde_json::to_vec(&old).unwrap(),
        )
        .unwrap();
        let db = FileStore::open_existing(directory.path()).unwrap();
        let digest = Some([8; 32]);
        let mut changed = original.clone();
        changed.step_id = "different".into();
        assert!(db
            .migrate_child_journal_mode(&changed, digest, 7, mode)
            .is_err());
        for wrong in [None, Some([9; 32])] {
            assert!(db
                .migrate_child_journal_mode(&original, wrong, 7, mode)
                .is_err());
        }
        assert!(db.requires_journal("legacy").await.unwrap());
        assert_eq!(
            db.migrate_child_journal_mode(&original, digest, 7, mode)
                .unwrap(),
            8
        );
        let peer = FileStore::open_existing(directory.path()).unwrap();
        assert_eq!(
            peer.migrate_child_journal_mode(&original, digest, 8, mode)
                .unwrap(),
            8
        );
        let other = if mode == Required {
            Unjournaled
        } else {
            Required
        };
        assert!(peer
            .migrate_child_journal_mode(&original, digest, 8, other)
            .is_err());
        assert!(matches!(
            db.migrate_child_journal_mode(&original, digest, 7, mode),
            Err(StoreError::VersionConflict {
                expected: 7,
                actual: 8
            })
        ));
        assert!(db.update_if_revision(original.clone(), 7).await.is_err());
        assert_eq!(
            peer.read_bound("legacy", [8; 32]).await.unwrap(),
            Some((original.clone(), 8))
        );
        assert_eq!(peer.update_if_revision(original, 8).await.unwrap(), 9);
        assert_eq!(
            db.requires_journal("legacy").await.unwrap(),
            mode == Required
        );
    }
}

#[tokio::test]
async fn legacy_mode_file_rejects_unjournaled_with_local_history_or_exhausted_revision() {
    let directory = tempfile::tempdir().unwrap();
    let mut original = record();
    original.child_run_id = "legacy".into();
    let db = FileStore::open_existing(directory.path()).unwrap();
    for rev in [u64::MAX, 0] {
        if rev == 0 {
            std::fs::write(directory.path().join("run-6c6567616379.json"), b"{}").unwrap();
        }
        let saved = serde_json::json!({"record":original, "revision":rev});
        std::fs::write(
            directory.path().join("child-run-6c6567616379.json"),
            serde_json::to_vec(&saved).unwrap(),
        )
        .unwrap();
        assert!(db
            .migrate_child_journal_mode(&original, None, rev, ChildJournalMode::Unjournaled)
            .is_err());
        assert_eq!(db.revision("legacy").await.unwrap(), rev);
        assert!(db.requires_journal("legacy").await.unwrap());
    }
}

async fn admission_mode(store: &dyn ChildRunStore) {
    use parrot_agent_durable::ChildRunAdmission;
    let id = &record().child_run_id;
    assert!(store.requires_journal(id).await.is_err());
    assert!(matches!(
        store.admit_journaled(record(), [4; 32]).await.unwrap(),
        ChildRunAdmission::Created(_)
    ));
    assert!(store.requires_journal(id).await.unwrap());
    assert!(matches!(
        store.admit_bound(record(), [4; 32]).await.unwrap(),
        ChildRunAdmission::Existing(_)
    ));
    assert!(store.admit_bound(record(), [5; 32]).await.is_err());
    assert!(store.requires_journal(id).await.unwrap());
    let mut finished = record();
    finished.status = ChildRunStatus::Completed;
    finished.result = Some(AgentValue::Text("confirmed".into()));
    assert_eq!(
        store.update_if_revision(finished.clone(), 0).await.unwrap(),
        1
    );
    assert_eq!(
        store.read_bound(id, [4; 32]).await.unwrap(),
        Some((finished, 1))
    );
    assert!(store.requires_journal(id).await.unwrap());
}

#[tokio::test]
async fn journal_admission_is_immutable_in_memory() {
    admission_mode(&MemoryStore::default()).await;
}

#[tokio::test]
async fn journal_admission_survives_reopen_and_cas() {
    let directory = tempfile::tempdir().unwrap();
    admission_mode(&FileStore::open(directory.path()).unwrap()).await;
    let reopened = FileStore::open_existing(directory.path()).unwrap();
    assert!(reopened
        .requires_journal(&record().child_run_id)
        .await
        .unwrap());
}

#[tokio::test]
async fn completed_child_can_only_be_quarantined_with_revision_cas() {
    let store = MemoryStore::default();
    let admitted = store.admit(record()).await.unwrap();
    let mut completed = admitted.clone();
    completed.status = ChildRunStatus::Completed;
    completed.result = Some(AgentValue::Text("done".into()));
    store.update(completed.clone()).await.unwrap();
    let mut failed = completed;
    failed.status = ChildRunStatus::Failed;
    failed.result = None;
    failed.error = Some("invalid persisted output".into());
    assert!(matches!(
        store
            .quarantine_completed_if_revision(failed.clone(), 0)
            .await,
        Err(parrot_agent_durable::StoreError::VersionConflict { .. })
    ));
    assert_eq!(
        store
            .quarantine_completed_if_revision(failed, 1)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .get("parent/agent/node/step")
            .await
            .unwrap()
            .unwrap()
            .status,
        ChildRunStatus::Failed
    );
}

async fn check_terminal_payload(store: &dyn ChildRunStore) {
    let mut done = store.admit(record()).await.unwrap();
    done.status = ChildRunStatus::Completed;
    done.result = Some(AgentValue::Text("verified".into()));
    assert_eq!(store.update_if_revision(done.clone(), 0).await.unwrap(), 1);
    let mut other = done.clone();
    other.result = Some(AgentValue::Text("changed".into()));
    assert!(store.update_if_revision(other.clone(), 1).await.is_err());
    assert!(store.update(other).await.is_err());
    assert_eq!(
        store.get(&done.child_run_id).await.unwrap(),
        Some(done.clone())
    );
    assert_eq!(store.revision(&done.child_run_id).await.unwrap(), 1);
}
#[tokio::test]
async fn memory_terminal_payload_is_immutable() {
    check_terminal_payload(&MemoryStore::default()).await;
}
#[tokio::test]
async fn file_terminal_payload_is_immutable() {
    let dir = tempfile::tempdir().unwrap();
    check_terminal_payload(&FileStore::open(dir.path()).unwrap()).await;
}

#[tokio::test]
async fn exhausted_child_revision_cannot_be_reused() {
    let dir = tempfile::tempdir().unwrap();
    let mut initial = record();
    initial.child_run_id = "legacy".into();
    let envelope = serde_json::json!({"revision":u64::MAX,"record":initial});
    std::fs::write(
        dir.path().join("child-run-6c6567616379.json"),
        serde_json::to_vec(&envelope).unwrap(),
    )
    .unwrap();
    let store = FileStore::open_existing(dir.path()).unwrap();
    let mut done = initial.clone();
    done.status = ChildRunStatus::Cancelled;
    assert!(store
        .update_if_revision(done.clone(), u64::MAX)
        .await
        .is_err());
    assert!(store.update(done).await.is_err());
    assert_eq!(store.revision("legacy").await.unwrap(), u64::MAX);
    assert_eq!(store.get("legacy").await.unwrap(), Some(initial));
}
