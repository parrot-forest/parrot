//! Parrot Actor federation example: both Deployment Mode 1 (Actor-per-Instance)
//! and Mode 2 (`/user/parrot-fsm` Wire 1.0 JSON + `+datum` service).
//!
//! Run with: `cargo run --offline -p parrot-fsm-actor --example actor_federation`

use parrot::thread::ThreadActorSystem;
use parrot_api::address::ActorRef;
use parrot_fsm_actor::*;
use parrot_fsm_core::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum CanaryState {
    Incoming,
    Stable,
    Canary,
}

#[tokio::main]
async fn main() {
    let engine = Arc::new(
        StateMachine::builder::<CanaryState>("canary-router")
            .initial_state(CanaryState::Incoming)
            .state(CanaryState::Incoming)
            .done()
            .state(CanaryState::Stable)
            .final_state()
            .done()
            .state(CanaryState::Canary)
            .final_state()
            .done()
            .probabilistic_transition(CanaryState::Incoming)
            .id("canary-split")
            .on("route")
            .remainder(RemainderPolicy::Fail)
            .branch(CanaryState::Stable, Prob::rational(9, 10))
            .id("v1")
            .done()
            .branch(CanaryState::Canary, Prob::rational(1, 10))
            .id("v2")
            .done()
            .done()
            .build_engine()
            .unwrap(),
    );

    let registry = FsmEngineRegistry::new();
    registry.register(engine);
    let mut allowed = BTreeSet::new();
    allowed.insert("canary-router".to_owned());

    let system = ThreadActorSystem::shared(Default::default());
    let service = system
        .spawn_at(
            FsmServiceActor::new(registry).with_allowed_machines(allowed),
            "/user/parrot-fsm",
            None,
            Default::default(),
        )
        .await
        .unwrap();

    // Create via JSON Wire 1.0
    let _ = service
        .send(Box::new(FsmWireRequest {
            type_key: TYPE_CREATE.into(),
            payload: serde_json::to_vec(&json!({
                "machineId": "canary-router",
                "instanceId": "req-1"
            }))
            .unwrap(),
            trace_context: None,
        }))
        .await
        .unwrap();

    // Fire via +datum S-Expr Wire 1.0
    let reply = (*service
        .send(Box::new(FsmWireRequest {
            type_key: format!("{}+datum", TYPE_FIRE),
            payload: br#"((machineId . "canary-router") (instanceId . "req-1") (event . "route") (rngMode . "seeded") (seed . 2026))"#.to_vec(),
            trace_context: None,
        }))
        .await
        .unwrap()
        .downcast::<Result<WireReply, WireError>>()
        .unwrap())
    .unwrap();

    println!(
        "Wire reply typeKey={} body={}",
        reply.type_key,
        String::from_utf8_lossy(&reply.payload)
    );

    system.shutdown_internal().await.unwrap();
}
