use parrot_fsm_core::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::thread;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum EdgeState {
    S0,
    S1,
    S2,
    Fallback,
    Done,
}

#[test]
fn temporal_snapshot_is_never_absent_during_an_update() {
    use std::sync::{mpsc, Barrier};
    use std::time::Duration;

    let barrier = Arc::new(Barrier::new(2));
    let during = barrier.clone();
    let engine = Arc::new(
        StateMachine::builder::<EdgeState>("atomic-read")
            .initial_state(EdgeState::S0)
            .state(EdgeState::S0)
            .done()
            .state(EdgeState::S1)
            .done()
            .transition(EdgeState::S0, EdgeState::S1)
            .on("advance")
            .action("hold")
            .done()
            .action_handler("hold", move |_| {
                during.wait();
                during.wait();
                Ok(ActionOutput::ok())
            })
            .build_engine()
            .unwrap(),
    );
    engine.create("instance", ContextMap::new()).unwrap();
    let writer = engine.clone();
    let update = thread::spawn(move || writer.fire("instance", "advance", InputMap::new()));
    barrier.wait();
    let (tx, rx) = mpsc::channel();
    let read = thread::spawn(move || tx.send(engine.get_instance("instance")).unwrap());
    let early = rx.recv_timeout(Duration::from_millis(100));
    barrier.wait();
    update.join().unwrap().unwrap();
    read.join().unwrap();
    let value = early.unwrap_or_else(|_| rx.recv().unwrap()).unwrap();
    assert!(
        value.is_some(),
        "existing instance disappeared during a transition"
    );
}

#[test]
fn inference_limit_is_shared_by_automatic_steps_and_belief_events() {
    let engine = StateMachine::builder::<EdgeState>("bounded")
        .initial_state(EdgeState::S0)
        .state(EdgeState::S0)
        .done()
        .state(EdgeState::S1)
        .done()
        .state(EdgeState::Done)
        .final_state()
        .done()
        .transition(EdgeState::S0, EdgeState::S1)
        .on("advance")
        .done()
        .transition(EdgeState::S1, EdgeState::Done)
        .on_auto()
        .done()
        .build_engine()
        .unwrap();
    let ctx = ContextMap::new();
    let step = |max_joint_states| {
        engine.step_distribution(
            &EdgeState::S0,
            "advance",
            &ctx,
            &InputMap::new(),
            ExactInferenceBudget {
                max_joint_states,
                ..Default::default()
            },
        )
    };
    assert!(matches!(step(1), Err(FsmError::InferenceBudgetExceeded(_))));
    assert_eq!(step(2).unwrap().joint_states_evaluated, 2);
    let evolve = |max_joint_states| {
        engine.evolve_belief(
            &BeliefState::point(EdgeState::S0),
            &[EventStep::new("wait"), EventStep::new("advance")],
            &ctx,
            ExactInferenceBudget {
                max_joint_states,
                ..Default::default()
            },
        )
    };
    assert!(matches!(
        evolve(2),
        Err(FsmError::InferenceBudgetExceeded(_))
    ));
    assert_eq!(
        evolve(3).unwrap().exact_prob_of(&EdgeState::Done),
        ExactProb::ONE
    );
}

#[test]
fn xor_implies_rv_cmp_rv_between_and_bind_to_context() {
    // Test Xor, Implies, RvCmpRv, RvBetween, and bind_to_context together
    let engine = StateMachine::builder::<EdgeState>("logic-algebra")
        .initial_state(EdgeState::S0)
        .state(EdgeState::S0)
        .done()
        .state(EdgeState::S1)
        .final_state()
        .done()
        .state(EdgeState::S2)
        .final_state()
        .done()
        .state(EdgeState::Fallback)
        .final_state()
        .done()
        .state(EdgeState::Done)
        .final_state()
        .done()
        .random_var_bound("x", Distribution::discrete_uniform(1, 4), "drawn_x")
        .random_var("y", Distribution::discrete_uniform(1, 4))
        .random_var("p", Distribution::bernoulli_rational(1, 2))
        .random_var("q", Distribution::bernoulli_rational(1, 2))
        // Rule 1: (p XOR q) AND (x > y)
        .transition(EdgeState::S0, EdgeState::S1)
        .id("xor-and-gt")
        .on("go")
        .priority(30)
        .guard(
            Guard::rv_bool("p")
                .xor(Guard::rv_bool("q"))
                .and(Guard::rv_cmp_rv("x", CmpOp::Gt, "y")),
        )
        .done()
        // Rule 2: (p IMPLIES q) AND (x between 2..=3)
        .transition(EdgeState::S0, EdgeState::S2)
        .id("implies-and-between")
        .on("go")
        .priority(20)
        .guard(
            Guard::rv_bool("p")
                .implies(Guard::rv_bool("q"))
                .and(Guard::rv_between("x", 2, 3)),
        )
        .done()
        .transition(EdgeState::S0, EdgeState::Fallback)
        .id("fallback")
        .on("go")
        .priority(0)
        .done()
        .build_engine()
        .unwrap();

    // Exact inference across 4 * 4 * 2 * 2 = 64 joint states in exact rationals!
    let dist = engine
        .step_distribution(
            &EdgeState::S0,
            "go",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(dist.exact);
    assert_eq!(dist.joint_states_evaluated, 64);
    // P(p XOR q) = 1/2, P(x > y) = 6/16 = 3/8 -> P(S1) = 3/16!
    assert_eq!(
        dist.exact_prob_of(&EdgeState::S1),
        ExactProb::from_rational(Rational::reduced(3, 16))
    );
    let total = dist
        .probabilities
        .values()
        .copied()
        .fold(ExactProb::ZERO, ExactProb::add);
    assert_eq!(total, ExactProb::ONE);

    // Check bind_to_context persisted `drawn_x` into instance snapshot context
    engine.create("logic-1", ContextMap::new()).unwrap();
    let _ = engine
        .fire_with_options("logic-1", FireRequest::new("go").with_seed(55))
        .unwrap();
    let snap = engine.get_instance("logic-1").unwrap().unwrap();
    let drawn = snap
        .context
        .get("drawn_x")
        .and_then(|v| v.as_i64())
        .unwrap();
    assert!((1..=4).contains(&drawn));
}

#[test]
fn stochastic_branch_group_all_remainder_policies_and_dynamic_weights() {
    // 1. RemainderPolicy::Fallback + guarded branch + exact inference
    let eng_fb = StateMachine::builder::<EdgeState>("fb-group")
        .initial_state(EdgeState::S0)
        .state(EdgeState::S0)
        .done()
        .state(EdgeState::S1)
        .final_state()
        .done()
        .state(EdgeState::S2)
        .final_state()
        .done()
        .state(EdgeState::Fallback)
        .final_state()
        .done()
        .probabilistic_transition(EdgeState::S0)
        .id("split")
        .on("go")
        .remainder(RemainderPolicy::Fallback(EdgeState::Fallback))
        .branch(EdgeState::S1, Prob::rational(3, 10))
        .id("b1")
        .guard(Guard::ctx_eq("enable_s1", true))
        .done()
        .branch(EdgeState::S2, Prob::rational(2, 10))
        .id("b2")
        .done()
        .done()
        .build_engine()
        .unwrap();

    // When enable_s1=false, S1 is ineligible -> S2 gets 2/10, Fallback gets 8/10!
    let d_off = eng_fb
        .step_distribution(
            &EdgeState::S0,
            "go",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(d_off.exact);
    assert_eq!(
        d_off.exact_prob_of(&EdgeState::S2),
        ExactProb::from_rational(Rational::reduced(1, 5))
    );
    assert_eq!(
        d_off.exact_prob_of(&EdgeState::Fallback),
        ExactProb::from_rational(Rational::reduced(4, 5))
    );

    // 2. RemainderPolicy::Renormalize with dynamic branch weight evaluator
    let eng_renorm = StateMachine::builder::<EdgeState>("renorm-dyn")
        .initial_state(EdgeState::S0)
        .state(EdgeState::S0)
        .done()
        .state(EdgeState::S1)
        .final_state()
        .done()
        .state(EdgeState::S2)
        .final_state()
        .done()
        .probabilistic_transition(EdgeState::S0)
        .id("dyn-split")
        .on("go")
        .remainder(RemainderPolicy::Renormalize)
        .dynamic_branch(EdgeState::S1, "w_s1")
        .id("b1")
        .done()
        .weighted_branch(EdgeState::S2, 1u64)
        .id("b2")
        .done()
        .done()
        .branch_weight_evaluator("w_s1", |ctx| {
            Ok(ctx
                .context
                .get("boost")
                .and_then(|v| v.as_f64())
                .unwrap_or(1.0))
        })
        .build_engine()
        .unwrap();

    let mut ctx = ContextMap::new();
    ctx.insert("boost".into(), json!(3.0));
    let d_ren = eng_renorm
        .step_distribution(
            &EdgeState::S0,
            "go",
            &ctx,
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!((d_ren.prob_of(&EdgeState::S1) - 0.75).abs() < 1e-12);
    assert!((d_ren.prob_of(&EdgeState::S2) - 0.25).abs() < 1e-12);

    // Replay of StochasticBranchGroup works bit-for-bit!
    let pre = eng_renorm.create("sg-1", ctx).unwrap();
    let res = eng_renorm
        .fire_with_options("sg-1", FireRequest::new("go").with_seed(777))
        .unwrap();
    let replayed = eng_renorm
        .replay_step(&pre, "go", &InputMap::new(), &res.decisions[0])
        .unwrap();
    assert_eq!(replayed.to_state, res.to_state);
    assert_eq!(replayed.transition_id, res.transition_id);
}

#[test]
fn auto_chain_steps_and_reentrancy_guard() {
    // 1. AUTO chain S0 --go--> S1 --AUTO--> S2 --AUTO--> Done
    let auto_eng = StateMachine::builder::<EdgeState>("auto-chain")
        .initial_state(EdgeState::S0)
        .state(EdgeState::S0)
        .done()
        .state(EdgeState::S1)
        .done()
        .state(EdgeState::S2)
        .done()
        .state(EdgeState::Done)
        .final_state()
        .done()
        .transition(EdgeState::S0, EdgeState::S1)
        .on("go")
        .done()
        .transition(EdgeState::S1, EdgeState::S2)
        .on_auto()
        .done()
        .transition(EdgeState::S2, EdgeState::Done)
        .on_auto()
        .done()
        .build_engine()
        .unwrap();

    auto_eng.create("auto-1", ContextMap::new()).unwrap();
    let r = auto_eng.fire("auto-1", "go", InputMap::new()).unwrap();
    assert_eq!(r.to_state, EdgeState::Done);
    assert!(r.completed);
    assert_eq!(r.steps.len(), 3);

    // Exact inference expands AUTO closure cleanly to Done with P=1
    let dist = auto_eng
        .step_distribution(
            &EdgeState::S0,
            "go",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert_eq!(dist.exact_prob_of(&EdgeState::Done), ExactProb::ONE);

    // 2. Anti-reentrancy guard prevents action handler from mutating executing instance
    let engine_slot: Arc<parking_lot::RwLock<Option<Arc<StateMachineEngine<EdgeState>>>>> =
        Arc::new(parking_lot::RwLock::new(None));
    let slot_c = engine_slot.clone();

    let eng = Arc::new(
        StateMachine::builder::<EdgeState>("reentrant-test")
            .initial_state(EdgeState::S0)
            .state(EdgeState::S0)
            .done()
            .state(EdgeState::S1)
            .done()
            .state(EdgeState::Done)
            .final_state()
            .done()
            .transition(EdgeState::S0, EdgeState::S1)
            .on("go")
            .action("try_reenter")
            .done()
            .transition(EdgeState::S1, EdgeState::Done)
            .on("finish")
            .done()
            .action_handler("try_reenter", move |ctx| {
                if let Some(e) = slot_c.read().as_ref() {
                    match e.fire(ctx.instance_id, "finish", InputMap::new()) {
                        Err(FsmError::ReentrantMutation { .. }) => {
                            return Ok(ActionOutput::ok().with_output("reentrancy-blocked"));
                        }
                        other => {
                            return Err(format!("expected ReentrantMutation, got {:?}", other))
                        }
                    }
                }
                Ok(ActionOutput::ok())
            })
            .build_engine()
            .unwrap(),
    );
    *engine_slot.write() = Some(eng.clone());
    eng.create("re-1", ContextMap::new()).unwrap();
    let res = eng.fire("re-1", "go", InputMap::new()).unwrap();
    assert_eq!(res.to_state, EdgeState::S1);
    assert_eq!(res.outputs, vec!["reentrancy-blocked"]);
}

#[test]
fn concurrent_threads_same_event_id_never_double_roll_rng() {
    let engine = Arc::new(
        StateMachine::builder::<EdgeState>("concurrent-idemp")
            .initial_state(EdgeState::S0)
            .state(EdgeState::S0)
            .done()
            .state(EdgeState::S1)
            .final_state()
            .done()
            .state(EdgeState::S2)
            .final_state()
            .done()
            .probabilistic_transition(EdgeState::S0)
            .on("roll")
            .remainder(RemainderPolicy::Renormalize)
            .weighted_branch(EdgeState::S1, 1u64)
            .done()
            .weighted_branch(EdgeState::S2, 1u64)
            .done()
            .done()
            .build_engine()
            .unwrap(),
    );
    engine.create("c-1", ContextMap::new()).unwrap();

    let handles: Vec<_> = (0..16)
        .map(|_| {
            let e = engine.clone();
            thread::spawn(move || {
                e.fire_with_id("c-1", "same-evt-id", "roll", InputMap::new())
                    .unwrap()
            })
        })
        .collect();

    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let first_target = results[0].to_state;
    let first_decisions = &results[0].decisions;
    let non_dup_count = results.iter().filter(|r| !r.duplicate).count();
    assert_eq!(
        non_dup_count, 1,
        "exactly one thread must roll RNG and commit"
    );
    for r in &results {
        assert_eq!(r.to_state, first_target);
        assert_eq!(&r.decisions, first_decisions);
    }
}
