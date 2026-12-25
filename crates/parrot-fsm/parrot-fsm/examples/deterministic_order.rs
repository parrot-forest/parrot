//! Pure deterministic FSM example: zero probability boilerplate, fast path active.
//!
//! Run with: `cargo run --offline -p parrot-fsm --example deterministic_order`

use parrot_fsm::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum OrderState {
    Created,
    Paid,
    Shipped,
    Completed,
    Cancelled,
}

fn main() -> Result<(), FsmError> {
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));

    let engine = StateMachine::builder::<OrderState>("order-flow")
        .initial_state(OrderState::Created)
        .state(OrderState::Created)
        .timeout(Duration::from_secs(1800))
        .done()
        .state(OrderState::Paid)
        .on_entry("reserve_inventory")
        .done()
        .state(OrderState::Shipped)
        .done()
        .state(OrderState::Completed)
        .final_state()
        .done()
        .state(OrderState::Cancelled)
        .final_state()
        .done()
        .transition(OrderState::Created, OrderState::Paid)
        .id("pay-order")
        .on("pay")
        .guard(Guard::ctx_gt("amount", 0))
        .action("charge_payment")
        .done()
        .transition(OrderState::Created, OrderState::Cancelled)
        .id("expire-order")
        .on_timeout()
        .done()
        .transition(OrderState::Paid, OrderState::Shipped)
        .id("ship-order")
        .on("ship")
        .done()
        .transition(OrderState::Shipped, OrderState::Completed)
        .id("confirm-order")
        .on("confirm")
        .done()
        .action_handler("charge_payment", |ctx| {
            let amt = ctx.context.get("amount").cloned().unwrap_or(json!(0));
            Ok(ActionOutput::ok()
                .with_output(format!("charged={}", amt))
                .with_context("paid", true))
        })
        .action_handler("reserve_inventory", |_ctx| {
            Ok(ActionOutput::ok().with_output("inventory-reserved"))
        })
        .clock(clock)
        .build_engine()?;

    println!(
        "Engine '{}' deterministic fast-path: {}",
        engine.definition().machine_id(),
        engine.definition().is_purely_deterministic()
    );

    let mut ctx = ContextMap::new();
    ctx.insert("amount".into(), json!(499));
    engine.create("order-1001", ctx)?;

    let r1 = engine.fire_with_id("order-1001", "evt-pay-1", "pay", InputMap::new())?;
    println!(
        "After pay: {:?} -> {:?}, outputs={:?}",
        r1.from_state, r1.to_state, r1.outputs
    );

    let r1_dup = engine.fire_with_id("order-1001", "evt-pay-1", "pay", InputMap::new())?;
    println!(
        "Retry pay: duplicate={}, to_state={:?}",
        r1_dup.duplicate, r1_dup.to_state
    );

    let r2 = engine.fire("order-1001", "ship", InputMap::new())?;
    let r3 = engine.fire("order-1001", "confirm", InputMap::new())?;
    println!(
        "Final state: {:?} -> {:?}, completed={}",
        r2.to_state, r3.to_state, r3.completed
    );

    Ok(())
}
