use parrot_agent_core::{AgentEvent, AgentValue, RunState};
use parrot_agent_durable::{
    Checkpoint, CheckpointStore, EventStore, FileStore, IdempotencyClaim, IdempotencyStore,
    MemoryStore, StoreError,
};

#[tokio::test]
async fn memory_store_enforces_checkpoint_versions_and_keeps_event_order() {
    let store = MemoryStore::default();
    let checkpoint = Checkpoint {
        run_id: "r".into(),
        graph_version: 1,
        version: 1,
        state: RunState {
            value: AgentValue::Integer(1),
            version: 1,
            updated_by: None,
        },
        last_event_id: None,
    };
    store.save(checkpoint.clone(), Some(0)).await.unwrap();
    assert!(matches!(
        store.save(checkpoint.clone(), Some(0)).await,
        Err(StoreError::VersionConflict { .. })
    ));
    store
        .append(
            "r",
            AgentEvent::Checkpoint {
                event_id: "e1".into(),
                run_id: "r".into(),
                version: 1,
            },
        )
        .await
        .unwrap();
    store
        .append(
            "r",
            AgentEvent::Checkpoint {
                event_id: "e2".into(),
                run_id: "r".into(),
                version: 2,
            },
        )
        .await
        .unwrap();
    let events = store.read("r").await.unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(store.load("r").await.unwrap().version, 1);
}

#[tokio::test]
async fn file_store_roundtrips_checkpoint_and_events() {
    let root = std::env::temp_dir().join(format!("parrot-agent-file-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let store = FileStore::open(&root).unwrap();
    let checkpoint = Checkpoint {
        run_id: "run/file".into(),
        graph_version: 1,
        version: 1,
        state: RunState {
            value: AgentValue::Integer(4),
            version: 1,
            updated_by: Some("step".into()),
        },
        last_event_id: Some("e1".into()),
    };
    store.save(checkpoint.clone(), Some(0)).await.unwrap();
    assert_eq!(store.load("run/file").await.unwrap(), checkpoint);
    store
        .append(
            "run/file",
            AgentEvent::Checkpoint {
                event_id: "e1".into(),
                run_id: "run/file".into(),
                version: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(store.read("run/file").await.unwrap().len(), 1);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn file_store_persists_idempotency_claims_and_results() {
    let root =
        std::env::temp_dir().join(format!("parrot-agent-idempotency-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let store = FileStore::open(&root).unwrap();
    assert_eq!(
        store.claim("call-1", "fingerprint").await.unwrap(),
        IdempotencyClaim::New
    );
    assert_eq!(
        store.claim("call-1", "fingerprint").await.unwrap(),
        IdempotencyClaim::Existing
    );
    store
        .complete("call-1", AgentValue::Text("done".into()))
        .await
        .unwrap();
    assert_eq!(
        store.result("call-1").await.unwrap(),
        Some(AgentValue::Text("done".into()))
    );
    assert!(store.claim("call-1", "different").await.is_err());
    let _ = std::fs::remove_dir_all(root);
}
