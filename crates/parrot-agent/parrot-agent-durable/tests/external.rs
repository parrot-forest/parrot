use parrot_agent_core::{AgentEvent, AgentValue, RunState};
use parrot_agent_durable::*;
use std::sync::Arc;

#[tokio::test]
async fn external_store_adapter_matches_the_three_store_contracts() {
    let checkpoints = Arc::new(MemoryStore::default());
    let events = Arc::new(MemoryStore::default());
    let ledger = Arc::new(MemoryIdempotencyStore::default());
    let store = ExternalStoreAdapter::new(checkpoints.clone(), events.clone(), ledger.clone());
    let checkpoint = Checkpoint {
        run_id: "external".into(),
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
    assert_eq!(store.load("external").await.unwrap(), checkpoint);
    store
        .append(
            "external",
            AgentEvent::Checkpoint {
                event_id: "e".into(),
                run_id: "external".into(),
                version: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(store.read("external").await.unwrap().len(), 1);
    assert_eq!(store.claim("k", "fp").await.unwrap(), IdempotencyClaim::New);
    store
        .complete("k", AgentValue::Text("done".into()))
        .await
        .unwrap();
    assert_eq!(
        store.result("k").await.unwrap(),
        Some(AgentValue::Text("done".into()))
    );
}
