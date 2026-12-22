use parrot_agent_core::{AgentEvent, AgentValue, RunState};
use parrot_agent_durable::{
    recover, Checkpoint, CheckpointStore, EventStore, IdempotencyClaim, IdempotencyStore,
    MemoryIdempotencyStore, MemoryStore,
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
