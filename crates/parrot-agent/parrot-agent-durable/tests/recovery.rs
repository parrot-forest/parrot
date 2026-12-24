use parrot_agent_core::{AgentEvent, AgentValue, RunState};
use parrot_agent_durable::{
    recover, Checkpoint, CheckpointStore, EventStore, IdempotencyClaim, IdempotencyStore, Journal,
    MemoryIdempotencyStore, MemoryStore, RunJournal, StoreError,
};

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

fn snapshot() -> Checkpoint {
    Checkpoint {
        run_id: "r".into(),
        graph_version: 1,
        version: 1,
        state: RunState {
            value: AgentValue::Null,
            version: 0,
            updated_by: None,
        },
        last_event_id: Some("e0".into()),
    }
}

#[tokio::test]
async fn cursor_requires_history_and_applies_only_new_events() {
    let store = MemoryStore::default();
    store.save(snapshot(), Some(0)).await.unwrap();
    assert!(recover(&store, "r").await.is_err());
    let marker = |id: &str, v| AgentEvent::Checkpoint {
        run_id: "r".into(),
        event_id: id.into(),
        version: v,
    };
    store.append("r", marker("e0", 2)).await.unwrap();
    assert!(store.append("r", marker("e1", 1)).await.is_err());
    assert!(store.append("r", marker("e0", 4)).await.is_err());
    assert!(store.append("wrong", marker("e2", 5)).await.is_err());
    let event = AgentEvent::NodeCompleted {
        event_id: "e3".into(),
        run_id: "r".into(),
        node_id: "b".into(),
        output: AgentValue::Integer(7),
    };
    store.append("r", event.clone()).await.unwrap();
    store.append("r", event).await.unwrap();
    let replay = recover(&store, "r").await.unwrap();
    assert_eq!(replay.events_replayed, 1);
    assert_eq!(replay.checkpoint.state.value, AgentValue::Integer(7));
    assert_eq!(replay.last_event_id.as_deref(), Some("e3"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_file_handles_serialize_writers_and_ignore_abandoned_temp() {
    use parrot_agent_durable::FileStore;
    let root = std::env::temp_dir().join(format!(
        "agent-cas-{}-{:?}",
        std::process::id(),
        std::time::SystemTime::now()
    ));
    let mut tasks = vec![];
    for i in 0..12 {
        let store = FileStore::open(&root).unwrap();
        tasks.push(tokio::spawn(async move {
            let ok = store.save(snapshot(), Some(0)).await.is_ok();
            store
                .append(
                    "r",
                    AgentEvent::Progress {
                        event_id: format!("p{i}"),
                        run_id: "r".into(),
                        completed: i,
                        total: None,
                        message: None,
                    },
                )
                .await
                .unwrap();
            ok
        }));
    }
    let mut winners = 0;
    for t in tasks {
        winners += usize::from(t.await.unwrap());
    }
    assert_eq!(winners, 1);
    for kind in ["checkpoint", "events"] {
        std::fs::write(root.join(format!("{kind}-72.json.tmp-999")), "{").unwrap();
    }
    let reopened = FileStore::open(&root).unwrap();
    assert_eq!(reopened.load("r").await.unwrap(), snapshot());
    assert_eq!(reopened.read("r").await.unwrap().len(), 12);
    let existing = FileStore::open_existing(&root).unwrap();
    assert_eq!(existing.load("r").await.unwrap(), snapshot());
    let missing = root.with_file_name("missing-existing-store");
    assert!(matches!(
        FileStore::open_existing(&missing),
        Err(StoreError::NotFound(_))
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn memory_run_journal_commits_and_restores_with_cas() {
    let store = MemoryStore::default();
    let schema = parrot_agent_core::AgentSchema::from_scheme_datum(
        "memory",
        1,
        b"(any)".to_vec(),
        parrot_agent_core::CanonicalSchema::Any,
    )
    .unwrap();
    let graph = parrot_agent_core::GraphDefinition {
        id: "memory".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![parrot_agent_core::NodeDefinition {
            id: "entry".into(),
            kind: parrot_agent_core::NodeKind::Transform,
            input_schema: parrot_agent_core::AgentSchema::from_scheme_datum(
                "entry",
                1,
                b"(any)".to_vec(),
                parrot_agent_core::CanonicalSchema::Any,
            )
            .unwrap(),
            output_schema: parrot_agent_core::AgentSchema::from_scheme_datum(
                "entry-output",
                1,
                b"(any)".to_vec(),
                parrot_agent_core::CanonicalSchema::Any,
            )
            .unwrap(),
            state_reads: vec![],
            state_writes: vec![],
            timeout_ms: None,
            metadata: Default::default(),
        }],
        edges: vec![],
        budgets: Default::default(),
        metadata: Default::default(),
    };
    let mut run = Journal::create(graph, "memory-run".into(), AgentValue::Null).unwrap();
    store.commit(&mut run).await.unwrap();
    assert_eq!(store.restore("memory-run").await.unwrap(), run);

    let mut newer = run.clone();
    store.commit(&mut newer).await.unwrap();
    assert!(matches!(
        store.commit(&mut run).await,
        Err(StoreError::VersionConflict { .. })
    ));
}
