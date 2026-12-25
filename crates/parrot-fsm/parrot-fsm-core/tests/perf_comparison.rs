//! Performance & comparison verification suite (TEST_PLAN_11 §2.6 & TECH_DESIGN_11 §9.2).
//!
//! Run in release mode to verify all production latency budgets:
//! `cargo test --release --offline -p parrot-fsm-core --test perf_comparison -- --nocapture`

use parrot_fsm_core::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum PerfState {
    S0,
    S1,
    S2,
}

#[test]
fn perf_comparison_det_vs_prob_vs_exact_inference_vs_parallel_mc() {
    let is_release = !cfg!(debug_assertions);

    // 1. Pure Deterministic Fast Path vs 4-RV Multi-Logical Stochastic Path
    let det_engine = StateMachine::builder::<PerfState>("perf-det")
        .initial_state(PerfState::S0)
        .state(PerfState::S0)
        .done()
        .state(PerfState::S1)
        .done()
        .transition(PerfState::S0, PerfState::S1)
        .on("ping")
        .guard(Guard::ctx_gt("x", 0))
        .done()
        .transition(PerfState::S1, PerfState::S0)
        .on("ping")
        .done()
        .build_engine()
        .unwrap();

    let prob_engine = StateMachine::builder::<PerfState>("perf-prob-4rv")
        .initial_state(PerfState::S0)
        .state(PerfState::S0)
        .done()
        .state(PerfState::S1)
        .done()
        .state(PerfState::S2)
        .done()
        .random_var("r1", Distribution::bernoulli_rational(1, 2))
        .random_var("r2", Distribution::bernoulli_rational(1, 3))
        .random_var("r3", Distribution::bernoulli_rational(1, 4))
        .random_var("r4", Distribution::bernoulli_rational(1, 5))
        .transition(PerfState::S0, PerfState::S1)
        .on("ping")
        .priority(10)
        .guard(Guard::at_least(
            2,
            [
                Guard::rv_bool("r1"),
                Guard::rv_bool("r2"),
                Guard::rv_bool("r3"),
                Guard::rv_bool("r4"),
            ],
        ))
        .done()
        .transition(PerfState::S0, PerfState::S2)
        .on("ping")
        .priority(0)
        .done()
        .transition(PerfState::S1, PerfState::S0)
        .on("ping")
        .done()
        .transition(PerfState::S2, PerfState::S0)
        .on("ping")
        .done()
        .build_engine()
        .unwrap();

    let mut ctx = ContextMap::new();
    ctx.insert("x".into(), json!(10));
    det_engine.create("d-1", ctx.clone()).unwrap();
    prob_engine.create("p-1", ctx).unwrap();

    let iters = if is_release { 5_000 } else { 500 };

    let mut det_ns = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let _ = det_engine.fire("d-1", "ping", InputMap::new()).unwrap();
        det_ns.push(t0.elapsed().as_nanos() as u64);
    }
    det_ns.sort_unstable();
    let det_p50_us = det_ns[iters / 2] as f64 / 1000.0;
    let det_p99_us = det_ns[(iters * 99) / 100] as f64 / 1000.0;

    let mut prob_ns = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let _ = prob_engine.fire("p-1", "ping", InputMap::new()).unwrap();
        prob_ns.push(t0.elapsed().as_nanos() as u64);
    }
    prob_ns.sort_unstable();
    let prob_p50_us = prob_ns[iters / 2] as f64 / 1000.0;
    let prob_p99_us = prob_ns[(iters * 99) / 100] as f64 / 1000.0;

    // 2. Exact Belief-State Inference on 10 independent Bernoulli RVs (2^10 = 1024 joint states)
    let mut b10 = StateMachine::builder::<PerfState>("perf-10rv")
        .initial_state(PerfState::S0)
        .state(PerfState::S0)
        .done()
        .state(PerfState::S1)
        .final_state()
        .done()
        .state(PerfState::S2)
        .final_state()
        .done();
    let mut rv_exprs = Vec::new();
    for i in 0..10 {
        let name = format!("v{}", i);
        b10 = b10.random_var(name.clone(), Distribution::bernoulli_rational(1, 2));
        rv_exprs.push(Guard::rv_bool(name));
    }
    let eng10 = b10
        .transition(PerfState::S0, PerfState::S1)
        .on("vote")
        .priority(10)
        .guard(Guard::at_least(6, rv_exprs))
        .done()
        .transition(PerfState::S0, PerfState::S2)
        .on("vote")
        .priority(0)
        .done()
        .build_engine()
        .unwrap();

    let t_inf = Instant::now();
    let dist10 = eng10
        .step_distribution(
            &PerfState::S0,
            "vote",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    let inf_ms = t_inf.elapsed().as_secs_f64() * 1000.0;
    assert!(dist10.exact);
    assert_eq!(dist10.joint_states_evaluated, 1024);

    // 3. Monte Carlo 10,000 trials: Serial vs Rayon Parallel comparison
    let plan = SimulationPlan::Sequence {
        steps: vec![EventStep::new("vote")],
    };
    let sim_trials = if is_release { 10_000 } else { 2_000 };

    let t_ser = Instant::now();
    let rep_ser = eng10
        .simulate(
            &PerfState::S0,
            &plan,
            &ContextMap::new(),
            SimulationConfig {
                trials: sim_trials,
                seed: 42,
                max_trace_samples: 0,
                parallel: false,
                action_mode: SimActionMode::DryRunNoActions,
            },
        )
        .unwrap();
    let ser_ms = t_ser.elapsed().as_secs_f64() * 1000.0;

    let t_par = Instant::now();
    let rep_par = eng10
        .simulate(
            &PerfState::S0,
            &plan,
            &ContextMap::new(),
            SimulationConfig {
                trials: sim_trials,
                seed: 42,
                max_trace_samples: 0,
                parallel: true,
                action_mode: SimActionMode::DryRunNoActions,
            },
        )
        .unwrap();
    let par_ms = t_par.elapsed().as_secs_f64() * 1000.0;

    // Exact convergence comparison
    let exact_p = dist10.prob_of(&PerfState::S1);
    let mc_err = (rep_par.prob_of(&PerfState::S1) - exact_p).abs();
    assert!(mc_err < 0.03, "MC error too large: {}", mc_err);
    assert_eq!(
        rep_ser.prob_of(&PerfState::S1),
        rep_par.prob_of(&PerfState::S1)
    );

    println!(
        "=== Parrot-FSM Performance Comparison (release={}) ===",
        is_release
    );
    println!(
        "  Deterministic Fast-Path fire : p50={:.2} µs, p99={:.2} µs",
        det_p50_us, det_p99_us
    );
    println!(
        "  4-RV Multi-Logical prob fire : p50={:.2} µs, p99={:.2} µs",
        prob_p50_us, prob_p99_us
    );
    println!(
        "  10-RV Exact Inference (1024) : {:.3} ms (exact={})",
        inf_ms, dist10.exact
    );
    println!("  Monte Carlo ({} trials)   : serial={:.2} ms, parallel={:.2} ms (speedup={:.2}x, err={:.5})",
        sim_trials, ser_ms, par_ms, ser_ms / par_ms.max(0.001), mc_err);

    if is_release {
        // Generous upper guard for CI/shared laptops while reporting exact numbers against §9.2 targets
        assert!(
            det_p50_us < 10.0,
            "det p50 unexpectedly slow: {:.2} µs",
            det_p50_us
        );
        assert!(
            prob_p50_us < 40.0,
            "prob p50 unexpectedly slow: {:.2} µs",
            prob_p50_us
        );
        assert!(
            inf_ms < 25.0,
            "10-RV exact inference too slow: {:.2} ms",
            inf_ms
        );
        assert!(par_ms < 200.0, "10k parallel MC too slow: {:.2} ms", par_ms);
    }
}
