use parrot_agent_core::{AgentEvent, AgentValue, RunState};
use parrot_agent_durable::{
    recover, Checkpoint, CheckpointStore, EventStore, FileStore, IdempotencyClaim,
    IdempotencyStore, MemoryIdempotencyStore, MemoryStore,
};

fn snapshot(version: u64) -> Checkpoint {
    Checkpoint {
        run_id: "r".into(),
        graph_version: 1,
        version,
        state: RunState {
            value: AgentValue::Null,
            version,
            updated_by: None,
        },
        last_event_id: None,
    }
}

async fn check_replay<S: CheckpointStore + EventStore>(store: &S) {
    store.save(snapshot(2), Some(0)).await.unwrap();
    store.save(snapshot(5), Some(2)).await.unwrap();
    assert!(store.save(snapshot(6), Some(2)).await.is_err());
    assert!(store.save(snapshot(5), Some(5)).await.is_err());
    assert!(store.save(snapshot(3), None).await.is_err());
    assert_eq!(store.load("r").await.unwrap(), snapshot(5));
    let first = AgentEvent::Checkpoint {
        run_id: "r".into(),
        event_id: "e1".into(),
        version: 7,
    };
    store.append("r", first).await.unwrap();
    let mut cp = snapshot(7);
    cp.last_event_id = Some("e1".into());
    store.save(cp, Some(5)).await.unwrap();
    let node = AgentEvent::NodeCompleted {
        run_id: "r".into(),
        event_id: "opaque".into(),
        node_id: "business".into(),
        output: AgentValue::Integer(42),
    };
    store.append("r", node.clone()).await.unwrap();
    store.append("r", node).await.unwrap();
    let replay = recover(store, "r").await.unwrap();
    assert_eq!(replay.events_replayed, 1);
    assert_eq!(replay.last_event_id.as_deref(), Some("opaque"));
    assert_eq!(
        replay.checkpoint.state.updated_by.as_deref(),
        Some("business")
    );
    assert_eq!(replay.checkpoint.state.value, AgentValue::Integer(42));
    assert_eq!(replay.checkpoint.state.version, 8);
}

#[tokio::test]
async fn replay_uses_the_event_cursor_and_the_actual_node_identity() {
    check_replay(&MemoryStore::default()).await;
    let root = std::env::temp_dir().join(format!("agent-cas-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    check_replay(&FileStore::open(&root).unwrap()).await;
    let gate = std::sync::Arc::new(std::sync::Barrier::new(2));
    let writers = [9, 11].map(|version| {
        let store = FileStore::open(&root).unwrap();
        let gate = gate.clone();
        std::thread::spawn(move || {
            gate.wait();
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(store.save(snapshot(version), Some(7)))
                .map(|_| version)
        })
    });
    let results = writers.map(|w| w.join().unwrap());
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    let winner = results.into_iter().flatten().next().unwrap();
    assert_eq!(
        FileStore::open(&root).unwrap().load("r").await.unwrap(),
        snapshot(winner)
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn recovery_reports_last_event_and_idempotency_is_fenced() {
    let store = MemoryStore::default();
    store
        .save(
            Checkpoint {
                run_id: "r".into(),
                graph_version: 1,
                version: 2,
                state: RunState {
                    value: AgentValue::Text("state".into()),
                    version: 2,
                    updated_by: Some("step".into()),
                },
                last_event_id: None,
            },
            Some(0),
        )
        .await
        .unwrap();
    store
        .append(
            "r",
            AgentEvent::Checkpoint {
                event_id: "e".into(),
                run_id: "r".into(),
                version: 2,
            },
        )
        .await
        .unwrap();
    let recovered = recover(&store, "r").await.unwrap();
    assert_eq!(recovered.events_replayed, 1);
    assert_eq!(recovered.last_event_id.as_deref(), Some("e"));
    let idempotency = MemoryIdempotencyStore::default();
    assert_eq!(
        idempotency.claim("k", "fingerprint").await.unwrap(),
        IdempotencyClaim::New
    );
    assert_eq!(
        idempotency.claim("k", "fingerprint").await.unwrap(),
        IdempotencyClaim::Existing
    );
    idempotency
        .complete("k", AgentValue::Integer(3))
        .await
        .unwrap();
    assert_eq!(
        idempotency.result("k").await.unwrap(),
        Some(AgentValue::Integer(3))
    );
    assert!(idempotency.claim("k", "other").await.is_err());
}
