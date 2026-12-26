use parrot_agent_core::AgentValue;
use parrot_agent_durable::{ChildRunRecord, ChildRunStatus, ChildRunStore, FileStore, MemoryStore};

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
    assert_eq!(store.get("legacy").await.unwrap(), Some(legacy));
    assert_eq!(store.revision("legacy").await.unwrap(), 0);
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
