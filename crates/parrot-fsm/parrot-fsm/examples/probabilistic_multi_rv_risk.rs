//! Multi-RV probabilistic FSM example: conditional RV DAG, logical composition (And/Or/AtLeast),
//! direct StochasticBranchGroup, exact Belief-State inference, Monte Carlo simulation & replay.
//!
//! Run with: `cargo run --offline -p parrot-fsm --example probabilistic_multi_rv_risk`

use parrot_fsm::prelude::*;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum RiskState {
    Submitted,
    AutoApproved,
    Challenge,
    ManualAudit,
    Rejected,
}

fn main() -> Result<(), FsmError> {
    let engine = StateMachine::builder::<RiskState>("risk-review")
        .initial_state(RiskState::Submitted)
        .state(RiskState::Submitted)
        .done()
        .state(RiskState::AutoApproved)
        .final_state()
        .done()
        .state(RiskState::Challenge)
        .done()
        .state(RiskState::ManualAudit)
        .final_state()
        .done()
        .state(RiskState::Rejected)
        .final_state()
        .done()
        // Named RVs forming an acyclic Bayesian DAG
        .random_var(
            "risk_tier",
            Distribution::categorical_rational([
                ("low", (7, 10)),
                ("med", (2, 10)),
                ("high", (1, 10)),
            ]),
        )
        .random_var(
            "model_a",
            Distribution::conditional("risk_tier")
                .when_eq("high", Distribution::bernoulli_rational(4, 5))
                .when_eq("med", Distribution::bernoulli_rational(2, 5))
                .otherwise(Distribution::bernoulli_rational(1, 20)),
        )
        .random_var("model_b", Distribution::bernoulli_rational(1, 5))
        .random_var("random_spot_check", Distribution::bernoulli_rational(1, 20))
        // High-priority deterministic circuit breaker
        .transition(RiskState::Submitted, RiskState::Rejected)
        .id("hard-blacklist")
        .on("evaluate")
        .priority(100)
        .guard(Guard::ctx_eq("blacklisted", true))
        .done()
        // Multi-RV quorum: AtLeast(2, [model_a, model_b, random_spot_check])
        .transition(RiskState::Submitted, RiskState::ManualAudit)
        .id("quorum-audit")
        .on("evaluate")
        .priority(50)
        .guard(Guard::at_least(
            2,
            [
                Guard::rv_bool("model_a"),
                Guard::rv_bool("model_b"),
                Guard::rv_bool("random_spot_check"),
            ],
        ))
        .done()
        // Shared TrialScope: reuses exact same realized `risk_tier`!
        .transition(RiskState::Submitted, RiskState::Challenge)
        .id("tier-challenge")
        .on("evaluate")
        .priority(20)
        .guard(Guard::rv_in("risk_tier", ["med", "high"]))
        .done()
        .transition(RiskState::Submitted, RiskState::AutoApproved)
        .id("default-approve")
        .on("evaluate")
        .priority(0)
        .done()
        // Direct stochastic branch group with exact rationals + Stay remainder
        .probabilistic_transition(RiskState::Challenge)
        .id("challenge-retry")
        .on("retry")
        .remainder(RemainderPolicy::Stay)
        .branch(RiskState::AutoApproved, Prob::rational(7, 10))
        .id("pass")
        .done()
        .branch(RiskState::ManualAudit, Prob::rational(2, 10))
        .id("escalate")
        .done()
        .done()
        .random_source(Arc::new(DerivedDeterministicSource::new(b"demo-salt")))
        .build_engine()?;

    // 1. Exact analytical single-step & 2-step Belief-State distribution
    let step1 = engine.step_distribution(
        &RiskState::Submitted,
        "evaluate",
        &ContextMap::new(),
        &InputMap::new(),
        ExactInferenceBudget::default(),
    )?;
    println!("=== Exact 1-step distribution (exact={}) ===", step1.exact);
    for (st, p) in &step1.probabilities {
        println!("  {:?}: {:?} ({:.4})", st, p, p.to_f64());
    }

    let belief2 = engine.evolve_belief(
        &BeliefState::point(RiskState::Submitted),
        &[EventStep::new("evaluate"), EventStep::new("retry")],
        &ContextMap::new(),
        ExactInferenceBudget::default(),
    )?;
    println!(
        "=== Exact 2-step belief distribution (exact={}) ===",
        belief2.exact
    );
    for (st, p) in &belief2.distribution {
        println!("  {:?}: {:?} ({:.4})", st, p, p.to_f64());
    }

    // 2. Parallel Monte Carlo simulation
    let sim = engine.simulate(
        &RiskState::Submitted,
        &SimulationPlan::Sequence {
            steps: vec![EventStep::new("evaluate"), EventStep::new("retry")],
        },
        &ContextMap::new(),
        SimulationConfig {
            trials: 10_000,
            seed: 42,
            max_trace_samples: 2,
            parallel: true,
            action_mode: SimActionMode::DryRunNoActions,
        },
    )?;
    println!(
        "=== Monte Carlo ({} trials in {} ms) ===",
        sim.trials, sim.elapsed_ms
    );
    for (st, est) in &sim.final_distribution {
        println!(
            "  {:?}: {:.4} (95% CI [{:.4}, {:.4}])",
            st, est.probability, est.ci95_low, est.ci95_high
        );
    }

    // 3. Online execution + idempotent retry + bit-exact DecisionRecord replay
    let pre = engine.create("case-77", ContextMap::new())?;
    let res = engine.fire_with_id("case-77", "evt-77-1", "evaluate", InputMap::new())?;
    let replayed = engine.replay_step(&pre, "evaluate", &InputMap::new(), &res.decisions[0])?;
    println!(
        "Online -> {:?}, Replayed -> {:?} (identical={})",
        res.to_state,
        replayed.to_state,
        res.to_state == replayed.to_state
    );

    Ok(())
}
