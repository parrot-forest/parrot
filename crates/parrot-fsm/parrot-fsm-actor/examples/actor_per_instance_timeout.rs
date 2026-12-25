//! Example 5: Actor-per-Instance with automatic deadline timeout scheduling & cancellation.
//!
//! Run with: `cargo run --offline -p parrot-fsm-actor --example actor_per_instance_timeout`

use parrot::thread::ThreadActorSystem;
use parrot_api::address::ActorRef;
use parrot_fsm_actor::*;
use parrot_fsm_core::prelude::*;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum SessionState {
    Pending,
    Confirmed,
    Expired,
}

#[tokio::main]
async fn main() {
    let engine = Arc::new(
        StateMachine::builder::<SessionState>("session-timeout")
            .initial_state(SessionState::Pending)
            .state(SessionState::Pending)
            .timeout(Duration::from_millis(80))
            .done()
            .state(SessionState::Confirmed)
            .final_state()
            .done()
            .state(SessionState::Expired)
            .final_state()
            .done()
            .transition(SessionState::Pending, SessionState::Expired)
            .on_timeout()
            .done()
            .transition(SessionState::Pending, SessionState::Confirmed)
            .on("confirm")
            .done()
            .build_engine()
            .unwrap(),
    );

    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_at(
            FsmInstanceActor::new(engine.clone(), "sess-42"),
            "/user/sessions/sess-42",
            None,
            Default::default(),
        )
        .await
        .unwrap();

    let _ = actor
        .send(Box::new(FsmInstanceCmd::<SessionState>::Create {
            context: ContextMap::new(),
        }))
        .await
        .unwrap();
    println!("Created sess-42 in Pending (80ms auto-timeout armed)...");

    tokio::time::sleep(Duration::from_millis(160)).await;
    let snap = engine.get_instance("sess-42").unwrap().unwrap();
    println!(
        "After 160ms without external polling -> state={:?}, status={:?}",
        snap.current_state, snap.status
    );

    system.shutdown_internal().await.unwrap();
}
