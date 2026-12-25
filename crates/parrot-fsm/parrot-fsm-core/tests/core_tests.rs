use parrot_fsm_core::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum RiskState {
    Submitted,
    AutoApproved,
    Challenge,
    ManualAudit,
    Rejected,
}

#[test]
fn deterministic_order_flow_happy_path_and_fast_path() {
    let clock = Arc::new(ManualClock::new(1_000));
    let charged = Arc::new(AtomicUsize::new(0));
    let charged_c = charged.clone();

    let engine = StateMachine::builder::<OrderState>("order-flow")
        .initial_state(OrderState::Created)
        .state(OrderState::Created)
        .timeout(Duration::from_secs(60))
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
        .id("pay")
        .on("pay")
        .guard(Guard::ctx_gt("amount", 0))
        .action("charge_payment")
        .done()
        .transition(OrderState::Created, OrderState::Cancelled)
        .id("expire")
        .on_timeout()
        .done()
        .transition(OrderState::Paid, OrderState::Shipped)
        .id("ship")
        .on("ship")
        .done()
        .transition(OrderState::Shipped, OrderState::Completed)
        .id("confirm")
        .on("confirm")
        .done()
        .action_handler("charge_payment", move |_ctx| {
            charged_c.fetch_add(1, Ordering::SeqCst);
            Ok(ActionOutput::ok()
                .with_output("charged")
                .with_context("paid", true))
        })
        .action_handler("reserve_inventory", |_ctx| {
            Ok(ActionOutput::ok().with_output("reserved"))
        })
        .clock(clock)
        .build_engine()
        .expect("build deterministic engine");

    // Verify deterministic fast path is active!
    assert!(engine.definition().is_purely_deterministic());

    let mut ctx = ContextMap::new();
    ctx.insert("amount".into(), json!(199));
    let snap = engine.create("ord-1", ctx).unwrap();
    assert_eq!(snap.current_state, OrderState::Created);
    assert_eq!(snap.deadline_ms, Some(61_000));

    // Fire with event_id for idempotency
    let r1 = engine
        .fire_with_id("ord-1", "evt-pay-1", "pay", InputMap::new())
        .unwrap();
    assert!(r1.transitioned);
    assert!(!r1.duplicate);
    assert_eq!(r1.to_state, OrderState::Paid);
    assert_eq!(r1.outputs, vec!["charged", "reserved"]);
    assert!(
        r1.decisions.is_empty(),
        "deterministic fast path emits no DecisionRecord"
    );
    assert_eq!(charged.load(Ordering::SeqCst), 1);

    // Retry with same event_id -> idempotent, zero re-execution
    let r1_dup = engine
        .fire_with_id("ord-1", "evt-pay-1", "pay", InputMap::new())
        .unwrap();
    assert!(r1_dup.duplicate);
    assert_eq!(r1_dup.to_state, OrderState::Paid);
    assert_eq!(charged.load(Ordering::SeqCst), 1);

    // Ship -> Confirm -> Completed (terminal state)
    assert_eq!(
        engine
            .fire("ord-1", "ship", InputMap::new())
            .unwrap()
            .to_state,
        OrderState::Shipped
    );
    let done = engine.fire("ord-1", "confirm", InputMap::new()).unwrap();
    assert_eq!(done.to_state, OrderState::Completed);
    assert!(done.completed);

    // Terminal state refuses fire until reopen
    let err = engine.fire("ord-1", "ship", InputMap::new()).unwrap_err();
    assert!(matches!(err, FsmError::TerminalState { .. }));

    // Reopen works
    let reopened = engine
        .reopen("ord-1", OrderState::Paid, "manual-reship")
        .unwrap();
    assert_eq!(reopened.status, InstanceStatus::Running);
    assert_eq!(reopened.current_state, OrderState::Paid);
}

#[test]
fn deterministic_pause_restore_timeout_stale_guard_and_fail_stop() {
    let clock = Arc::new(ManualClock::new(10_000));
    let engine = StateMachine::builder::<OrderState>("order-timeout")
        .initial_state(OrderState::Created)
        .state(OrderState::Created)
        .timeout(Duration::from_secs(30))
        .done()
        .state(OrderState::Paid)
        .on_entry("failing_entry")
        .done()
        .state(OrderState::Cancelled)
        .final_state()
        .done()
        .transition(OrderState::Created, OrderState::Cancelled)
        .on_timeout()
        .done()
        .transition(OrderState::Created, OrderState::Paid)
        .on("pay")
        .action("pre_charge")
        .done()
        .action_handler("pre_charge", |_ctx| {
            Ok(ActionOutput::ok()
                .with_output("pre-charged")
                .with_context("stage", "pre_charged"))
        })
        .action_handler("failing_entry", |_ctx| Err("inventory unavailable".into()))
        .clock(clock.clone())
        .build_engine()
        .unwrap();

    // Pause shifts deadline upon restore
    let s0 = engine.create("ord-t1", ContextMap::new()).unwrap();
    assert_eq!(s0.deadline_ms, Some(40_000));
    clock.advance(Duration::from_secs(5));
    let paused = engine.pause("ord-t1").unwrap();
    assert_eq!(paused.status, InstanceStatus::Paused);
    clock.advance(Duration::from_secs(10));
    let resumed = engine.restore("ord-t1").unwrap().unwrap();
    assert_eq!(resumed.status, InstanceStatus::Running);
    assert_eq!(resumed.deadline_ms, Some(50_000));

    // Stale version timeout is ignored safely
    let stale = engine
        .handle_timeout("ord-t1", 1, &OrderState::Created)
        .unwrap();
    assert!(!stale.transitioned);

    // Matching version + state timeout fires
    let timed = engine
        .handle_timeout("ord-t1", resumed.version, &OrderState::Created)
        .unwrap();
    assert!(timed.transitioned);
    assert_eq!(timed.to_state, OrderState::Cancelled);
    assert!(timed.completed);

    // Fail-stop diagnostics on action failure
    engine.create("ord-fail", ContextMap::new()).unwrap();
    let fail_res = engine.fire("ord-fail", "pay", InputMap::new()).unwrap();
    assert_eq!(fail_res.failed_phase, Some(FailurePhase::Entry));
    assert!(fail_res
        .error_message
        .unwrap()
        .contains("inventory unavailable"));
    let snap = engine.get_instance("ord-fail").unwrap().unwrap();
    assert_eq!(snap.status, InstanceStatus::Failed);
    let diag = snap.last_failure.unwrap();
    assert_eq!(diag.phase, FailurePhase::Entry);
    assert_eq!(diag.completed_actions, vec!["pre_charge"]);
    assert_eq!(diag.partial_outputs, vec!["pre-charged"]);
}

#[test]
fn multi_rv_shared_trial_scope_kolmogorov_consistency_and_exact_inference() {
    // Two independent Bernoulli RVs: A ~ Bernoulli(1/2), B ~ Bernoulli(1/3)
    // Rule 1 (prio 30): A ∧ B         -> ManualAudit    (exact prob = 1/6)
    // Rule 2 (prio 20): A ∧ ¬B        -> Challenge      (exact prob = 2/6 = 1/3)
    // Rule 3 (prio 10): ¬A ∨ B        -> AutoApproved   (remaining: ¬A, exact prob = 1/2)
    // Because TrialScope samples A and B at most once, probabilities MUST sum to exact 1
    // with exact rationals: ManualAudit = 1/6, Challenge = 1/3, AutoApproved = 1/2!
    let engine = StateMachine::builder::<RiskState>("kolmogorov-check")
        .initial_state(RiskState::Submitted)
        .state(RiskState::Submitted)
        .done()
        .state(RiskState::ManualAudit)
        .final_state()
        .done()
        .state(RiskState::Challenge)
        .final_state()
        .done()
        .state(RiskState::AutoApproved)
        .final_state()
        .done()
        .state(RiskState::Rejected)
        .final_state()
        .done()
        .random_var("a", Distribution::bernoulli_rational(1, 2))
        .random_var("b", Distribution::bernoulli_rational(1, 3))
        .transition(RiskState::Submitted, RiskState::ManualAudit)
        .id("a-and-b")
        .on("eval")
        .priority(30)
        .guard(Guard::rv_bool("a").and(Guard::rv_bool("b")))
        .done()
        .transition(RiskState::Submitted, RiskState::Challenge)
        .id("a-and-not-b")
        .on("eval")
        .priority(20)
        .guard(Guard::rv_bool("a").and(Guard::rv_bool("b").not()))
        .done()
        .transition(RiskState::Submitted, RiskState::AutoApproved)
        .id("not-a-or-b")
        .on("eval")
        .priority(10)
        .guard(Guard::rv_bool("a").not().or(Guard::rv_bool("b")))
        .done()
        .build_engine()
        .unwrap();

    assert!(!engine.definition().is_purely_deterministic());

    // 1. Exact analytical belief-state inference (exact rationals!)
    let dist = engine
        .step_distribution(
            &RiskState::Submitted,
            "eval",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();

    assert!(dist.exact);
    assert_eq!(dist.joint_states_evaluated, 4);
    assert_eq!(
        dist.exact_prob_of(&RiskState::ManualAudit),
        ExactProb::from_rational(Rational::reduced(1, 6))
    );
    assert_eq!(
        dist.exact_prob_of(&RiskState::Challenge),
        ExactProb::from_rational(Rational::reduced(1, 3))
    );
    assert_eq!(
        dist.exact_prob_of(&RiskState::AutoApproved),
        ExactProb::from_rational(Rational::reduced(1, 2))
    );
    assert_eq!(dist.prob_of(&RiskState::Submitted), 0.0);

    // 2. Monte Carlo simulation converges tightly to exact rationals
    let sim = engine
        .simulate(
            &RiskState::Submitted,
            &SimulationPlan::Sequence {
                steps: vec![EventStep::new("eval")],
            },
            &ContextMap::new(),
            SimulationConfig {
                trials: 20_000,
                seed: 2026,
                max_trace_samples: 3,
                parallel: true,
                action_mode: SimActionMode::DryRunNoActions,
            },
        )
        .unwrap();

    assert!((sim.prob_of(&RiskState::ManualAudit) - (1.0 / 6.0)).abs() < 0.015);
    assert!((sim.prob_of(&RiskState::Challenge) - (1.0 / 3.0)).abs() < 0.015);
    assert!((sim.prob_of(&RiskState::AutoApproved) - 0.5).abs() < 0.015);
    assert_eq!(sim.sample_traces.len(), 3);
}

#[test]
fn multi_rv_quorum_conditional_dag_idempotency_and_bit_exact_replay() {
    // 3-of-3 quorum AtLeast(2, [m1, m2, m3]) + conditional RV DAG + StochasticBranchGroup
    let engine = StateMachine::builder::<RiskState>("risk-dag")
        .initial_state(RiskState::Submitted)
        .state(RiskState::Submitted)
        .done()
        .state(RiskState::ManualAudit)
        .final_state()
        .done()
        .state(RiskState::Challenge)
        .done()
        .state(RiskState::AutoApproved)
        .final_state()
        .done()
        .state(RiskState::Rejected)
        .final_state()
        .done()
        .random_var(
            "tier",
            Distribution::categorical_rational([("low", (1, 2)), ("high", (1, 2))]),
        )
        // Conditional RV depending on `tier`
        .random_var(
            "m1",
            Distribution::conditional("tier")
                .when_eq("high", Distribution::bernoulli_rational(4, 5))
                .otherwise(Distribution::bernoulli_rational(1, 5)),
        )
        .random_var("m2", Distribution::bernoulli_rational(1, 2))
        .random_var("m3", Distribution::bernoulli_rational(1, 2))
        .transition(RiskState::Submitted, RiskState::ManualAudit)
        .id("quorum-2-of-3")
        .on("eval")
        .priority(50)
        .guard(Guard::at_least(
            2,
            [
                Guard::rv_bool("m1"),
                Guard::rv_bool("m2"),
                Guard::rv_bool("m3"),
            ],
        ))
        .done()
        .transition(RiskState::Submitted, RiskState::Challenge)
        .id("high-tier-challenge")
        .on("eval")
        .priority(20)
        .guard(Guard::rv_eq("tier", "high"))
        .done()
        .transition(RiskState::Submitted, RiskState::AutoApproved)
        .id("approve")
        .on("eval")
        .priority(0)
        .done()
        .probabilistic_transition(RiskState::Challenge)
        .id("retry-split")
        .on("retry")
        .remainder(RemainderPolicy::Stay)
        .branch(RiskState::AutoApproved, Prob::rational(7, 10))
        .id("pass")
        .done()
        .branch(RiskState::ManualAudit, Prob::rational(2, 10))
        .id("escalate")
        .done()
        .done()
        .random_source(Arc::new(DerivedDeterministicSource::new(b"cluster-salt")))
        .build_engine()
        .unwrap();

    // Check exact probability of AtLeast(2, [m1, m2, m3]) given conditional DAG:
    // P(m1=1) = 1/2*(4/5) + 1/2*(1/5) = 1/2
    // Since m2, m3 ~ Bern(1/2) independent of tier & m1, by symmetry P(>=2 of 3) = 1/2!
    let dist = engine
        .step_distribution(
            &RiskState::Submitted,
            "eval",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(dist.exact);
    assert_eq!(
        dist.exact_prob_of(&RiskState::ManualAudit),
        ExactProb::from_rational(Rational::reduced(1, 2))
    );

    // Check Challenge -> retry exact probabilities (7/10 AutoApproved, 2/10 ManualAudit, 1/10 Stay)
    let retry_dist = engine
        .step_distribution(
            &RiskState::Challenge,
            "retry",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(retry_dist.exact);
    assert_eq!(
        retry_dist.exact_prob_of(&RiskState::AutoApproved),
        ExactProb::from_rational(Rational::reduced(7, 10))
    );
    assert_eq!(
        retry_dist.exact_prob_of(&RiskState::ManualAudit),
        ExactProb::from_rational(Rational::reduced(2, 10))
    );
    assert_eq!(
        retry_dist.exact_prob_of(&RiskState::Challenge),
        ExactProb::from_rational(Rational::reduced(1, 10))
    );

    // Check 2-step belief evolution: Submitted --eval--> --retry-->
    let belief2 = engine
        .evolve_belief(
            &BeliefState::point(RiskState::Submitted),
            &[EventStep::new("eval"), EventStep::new("retry")],
            &ContextMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(belief2.exact);
    let sum: f64 = belief2.distribution.values().map(ExactProb::to_f64).sum();
    assert!((sum - 1.0).abs() < 1e-12);

    // Check idempotency: retrying same event_id NEVER re-rolls RNG
    let pre_snap = engine.create("inst-99", ContextMap::new()).unwrap();
    let r1 = engine
        .fire_with_id("inst-99", "evt-1", "eval", InputMap::new())
        .unwrap();
    assert!(!r1.decisions.is_empty());
    let r2 = engine
        .fire_with_id("inst-99", "evt-1", "eval", InputMap::new())
        .unwrap();
    assert!(r2.duplicate);
    assert_eq!(r1.to_state, r2.to_state);
    assert_eq!(r1.decisions, r2.decisions);

    // Check bit-for-bit offline replay from DecisionRecord
    let replayed = engine
        .replay_step(&pre_snap, "eval", &InputMap::new(), &r1.decisions[0])
        .unwrap();
    assert_eq!(replayed.to_state, r1.to_state);
    assert_eq!(replayed.transition_id, r1.transition_id);
}

#[test]
fn validation_rejects_rv_cycle_bad_kinds_and_probability_overflow() {
    // 1. Cyclic RV dependency
    let err = StateMachine::builder::<RiskState>("bad-cycle")
        .initial_state(RiskState::Submitted)
        .state(RiskState::Submitted)
        .done()
        .random_var(
            "x",
            Distribution::conditional("y")
                .when_eq(true, Distribution::bernoulli(0.5))
                .otherwise(Distribution::bernoulli(0.5)),
        )
        .random_var(
            "y",
            Distribution::conditional("x")
                .when_eq(true, Distribution::bernoulli(0.5))
                .otherwise(Distribution::bernoulli(0.5)),
        )
        .build_engine()
        .err()
        .unwrap();
    assert!(err.to_string().contains("RV_DEPENDENCY_CYCLE"));

    // 2. Probability sum > 1 under RemainderPolicy::Stay
    let err2 = StateMachine::builder::<RiskState>("bad-prob")
        .initial_state(RiskState::Submitted)
        .state(RiskState::Submitted)
        .done()
        .state(RiskState::AutoApproved)
        .final_state()
        .done()
        .state(RiskState::Rejected)
        .final_state()
        .done()
        .probabilistic_transition(RiskState::Submitted)
        .on("go")
        .remainder(RemainderPolicy::Stay)
        .branch(RiskState::AutoApproved, Prob::rational(7, 10))
        .done()
        .branch(RiskState::Rejected, Prob::rational(5, 10))
        .done()
        .done()
        .build_engine()
        .err()
        .unwrap();
    assert!(err2.to_string().contains("PROBABILITY_SUM_EXCEEDS_ONE"));

    // 3. Kind mismatch: RvBool on Categorical (Symbol) RV
    let err3 = StateMachine::builder::<RiskState>("bad-kind")
        .initial_state(RiskState::Submitted)
        .state(RiskState::Submitted)
        .done()
        .state(RiskState::AutoApproved)
        .final_state()
        .done()
        .random_var(
            "tier",
            Distribution::categorical([("a", 1u64), ("b", 1u64)]),
        )
        .transition(RiskState::Submitted, RiskState::AutoApproved)
        .on("go")
        .guard(Guard::rv_bool("tier"))
        .done()
        .build_engine()
        .err()
        .unwrap();
    assert!(err3.to_string().contains("INVALID_GUARD"));
}

#[test]
fn continuous_rv_with_ctx_threshold_and_simulation() {
    let engine = StateMachine::builder::<RiskState>("continuous-sla")
        .initial_state(RiskState::Submitted)
        .state(RiskState::Submitted)
        .done()
        .state(RiskState::ManualAudit)
        .final_state()
        .done()
        .state(RiskState::AutoApproved)
        .final_state()
        .done()
        .random_var("latency", Distribution::normal(100.0, 20.0))
        .random_var("beta_score", Distribution::beta(2.0, 5.0))
        .transition(RiskState::Submitted, RiskState::ManualAudit)
        .id("slow-or-high-score")
        .on("check")
        .priority(10)
        .guard(Guard::rv_gt_ctx("latency", "sla_ms").or(Guard::rv_gt("beta_score", 0.6)))
        .done()
        .transition(RiskState::Submitted, RiskState::AutoApproved)
        .id("ok")
        .on("check")
        .priority(0)
        .done()
        .build_engine()
        .unwrap();

    let mut ctx = ContextMap::new();
    ctx.insert("sla_ms".into(), json!(100.0));

    // Exact inference reports unsupported cleanly for Normal/Beta
    let exact_err = engine
        .step_distribution(
            &RiskState::Submitted,
            "check",
            &ctx,
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap_err();
    assert!(matches!(exact_err, FsmError::InferenceUnsupported(_)));

    // Monte Carlo simulation works smoothly (P(Normal(100,20) > 100) = 0.5, union with Beta(2,5)>0.6 is slightly > 0.5)
    let sim = engine
        .simulate(
            &RiskState::Submitted,
            &SimulationPlan::Sequence {
                steps: vec![EventStep::new("check")],
            },
            &ctx,
            SimulationConfig {
                trials: 5_000,
                seed: 7,
                max_trace_samples: 2,
                parallel: true,
                action_mode: SimActionMode::DryRunNoActions,
            },
        )
        .unwrap();
    let p_audit = sim.prob_of(&RiskState::ManualAudit);
    assert!(
        p_audit > 0.48 && p_audit < 0.60,
        "unexpected p_audit={}",
        p_audit
    );

    // Unused BTreeMap import check
    let _ = BTreeMap::<String, serde_json::Value>::new();
}
