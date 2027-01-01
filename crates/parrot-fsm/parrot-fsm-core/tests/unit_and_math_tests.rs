//! Comprehensive Unit, Mathematical, Statistical, Boundary, and Scenario QA tests
//! implementing TEST_PLAN_11 §2.1 & §2.2 & §2.4 (U-01..U-08, B-01..B-06, S-01..S-03).

use parrot_fsm_core::prelude::*;
use rand::SeedableRng;
use rand_chacha::ChaCha20Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum TestState {
    Start,
    Mid,
    Retry,
    BranchA,
    BranchB,
    Done,
    Failed,
    Unreachable,
}

// =========================================================================
// U-01: Rational / Prob / Weight / ExactProb exact math & graceful overflow
// =========================================================================
#[test]
fn u01_exact_rational_arithmetic_and_overflow_fallback() {
    let r1 = Rational::new(2, 6).unwrap();
    assert_eq!(r1, Rational { num: 1, den: 3 });
    let r2 = Rational::new(1, 6).unwrap();
    assert_eq!(r1.checked_add(r2), Some(Rational { num: 1, den: 2 }));
    assert_eq!(r1.checked_sub(r2), Some(Rational { num: 1, den: 6 }));
    assert_eq!(r1.checked_mul(r2), Some(Rational { num: 1, den: 18 }));
    assert_eq!(r1.checked_div(r2), Some(Rational { num: 2, den: 1 }));
    assert_eq!(r1.checked_pow(3), Some(Rational { num: 1, den: 27 }));
    assert!(Rational::new(1, 0).is_err());

    // Overflowing denominator gracefully degrades ExactProb to Approx
    let huge1 = ExactProb::Exact {
        num: 1,
        den: u64::MAX - 58, // prime-like large den
    };
    let huge2 = ExactProb::Exact {
        num: 1,
        den: u64::MAX - 82,
    };
    let sum = huge1.add(huge2);
    assert!(!sum.is_exact());
    assert!(sum.to_f64() > 0.0 && sum.to_f64().is_finite());
}

// =========================================================================
// U-02: Statistical verification of ALL 10 probability distribution families
// =========================================================================
#[test]
fn u02_all_ten_distributions_statistical_mean_variance_bounds() {
    const N: usize = 25_000;
    let mut rng = ChaCha20Rng::seed_from_u64(20261225);

    // 1. Bernoulli(0.3) -> mean 0.3, var 0.21
    {
        let d = Distribution::bernoulli_rational(3, 10);
        let mut hits = 0.0;
        for _ in 0..N {
            if let (RvValue::Bool(true), _) = d.sample_concrete(&mut rng).unwrap() {
                hits += 1.0;
            }
        }
        let mean = hits / N as f64;
        assert!((mean - 0.3).abs() < 0.015, "Bernoulli mean={}", mean);
    }

    // 2. Categorical([a:1, b:2, c:7]) -> 0.1 / 0.2 / 0.7
    {
        let d = Distribution::categorical([("a", 1u64), ("b", 2u64), ("c", 7u64)]);
        let mut counts = [0usize; 3];
        for _ in 0..N {
            match d.sample_concrete(&mut rng).unwrap().0 {
                RvValue::Symbol(s) if s == "a" => counts[0] += 1,
                RvValue::Symbol(s) if s == "b" => counts[1] += 1,
                RvValue::Symbol(s) if s == "c" => counts[2] += 1,
                other => panic!("unexpected {:?}", other),
            }
        }
        assert!(((counts[0] as f64 / N as f64) - 0.1).abs() < 0.012);
        assert!(((counts[1] as f64 / N as f64) - 0.2).abs() < 0.015);
        assert!(((counts[2] as f64 / N as f64) - 0.7).abs() < 0.015);
    }

    // 3. DiscreteUniform(1..=6) -> mean 3.5, all in [1,6]
    {
        let d = Distribution::discrete_uniform(1, 6);
        let mut sum = 0.0;
        for _ in 0..N {
            let RvValue::Int(v) = d.sample_concrete(&mut rng).unwrap().0 else {
                panic!()
            };
            assert!((1..=6).contains(&v));
            sum += v as f64;
        }
        let mean = sum / N as f64;
        assert!((mean - 3.5).abs() < 0.06, "DiscreteUniform mean={}", mean);
    }

    // 4. Binomial(n=10, p=0.4) -> mean 4.0, var 2.4
    {
        let d = Distribution::binomial(10, Prob::rational(2, 5));
        let (mean, var) = sample_mean_var(&d, N, &mut rng);
        assert!((mean - 4.0).abs() < 0.06, "Binomial mean={}", mean);
        assert!((var - 2.4).abs() < 0.12, "Binomial var={}", var);
    }

    // 5. Geometric(p=0.25) -> mean 4.0, var 12.0, all >= 1
    {
        let d = Distribution::geometric(Prob::rational(1, 4));
        let (mean, var) = sample_mean_var(&d, N, &mut rng);
        assert!((mean - 4.0).abs() < 0.12, "Geometric mean={}", mean);
        assert!((var - 12.0).abs() < 0.8, "Geometric var={}", var);
    }

    // 6. Poisson(lambda=3.5) -> mean 3.5, var 3.5
    {
        let d = Distribution::poisson(3.5);
        let (mean, var) = sample_mean_var(&d, N, &mut rng);
        assert!((mean - 3.5).abs() < 0.08, "Poisson mean={}", mean);
        assert!((var - 3.5).abs() < 0.18, "Poisson var={}", var);
    }

    // 7. Uniform(-2.0, 6.0) -> mean 2.0, var 64/12 = 5.333
    {
        let d = Distribution::uniform(-2.0, 6.0);
        let (mean, var) = sample_mean_var(&d, N, &mut rng);
        assert!((mean - 2.0).abs() < 0.08, "Uniform mean={}", mean);
        assert!((var - (64.0 / 12.0)).abs() < 0.25, "Uniform var={}", var);
    }

    // 8. Normal(mean=50.0, stddev=8.0) -> mean 50, var 64
    {
        let d = Distribution::normal(50.0, 8.0);
        let (mean, var) = sample_mean_var(&d, N, &mut rng);
        assert!((mean - 50.0).abs() < 0.25, "Normal mean={}", mean);
        assert!((var - 64.0).abs() < 2.5, "Normal var={}", var);
    }

    // 9. Exponential(rate=0.5) -> mean 2.0, var 4.0
    {
        let d = Distribution::exponential(0.5);
        let (mean, var) = sample_mean_var(&d, N, &mut rng);
        assert!((mean - 2.0).abs() < 0.08, "Exponential mean={}", mean);
        assert!((var - 4.0).abs() < 0.3, "Exponential var={}", var);
    }

    // 10. Beta(alpha=2.0, beta=6.0) -> mean 0.25, var 12/(64*9)=0.02083
    {
        let d = Distribution::beta(2.0, 6.0);
        let (mean, var) = sample_mean_var(&d, N, &mut rng);
        assert!((mean - 0.25).abs() < 0.01, "Beta mean={}", mean);
        assert!((var - 0.02083).abs() < 0.002, "Beta var={}", var);
    }
}

fn sample_mean_var(dist: &DistributionSpec, n: usize, rng: &mut ChaCha20Rng) -> (f64, f64) {
    let mut sum = 0.0;
    let mut sum_sq = 0.0;
    for _ in 0..n {
        let v = dist.sample_concrete(rng).unwrap().0.as_f64().unwrap();
        sum += v;
        sum_sq += v * v;
    }
    let mean = sum / n as f64;
    let var = (sum_sq / n as f64) - mean * mean;
    (mean, var)
}

// =========================================================================
// U-05: Group-Scoped RVs (local_random_var) + shadowing fail-fast check
// =========================================================================
#[test]
fn u05_group_scoped_random_vars_and_shadowing_rejection() {
    // 1. Valid group-scoped RV depending on machine-level RV + exact inference
    let engine = StateMachine::builder::<TestState>("group-scoped-rv")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::BranchA)
        .final_state()
        .done()
        .state(TestState::BranchB)
        .final_state()
        .done()
        .random_var("global_flag", Distribution::bernoulli_rational(1, 2))
        .transition(TestState::Start, TestState::BranchA)
        .id("local-cond")
        .on("decide")
        .priority(10)
        .local_random_var(
            "local_coin",
            Distribution::conditional("global_flag")
                .when_eq(true, Distribution::bernoulli_rational(1, 2))
                .otherwise(Distribution::bernoulli_rational(0, 1)),
        )
        .guard(Guard::rv_bool("global_flag").and(Guard::rv_bool("local_coin")))
        .done()
        .transition(TestState::Start, TestState::BranchB)
        .id("fallback")
        .on("decide")
        .priority(0)
        .done()
        .build_engine()
        .unwrap();

    // P(global_flag=1 AND local_coin=1) = (1/2) * (1/2) = 1/4 exact!
    let dist = engine
        .step_distribution(
            &TestState::Start,
            "decide",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(dist.exact);
    assert_eq!(
        dist.exact_prob_of(&TestState::BranchA),
        ExactProb::from_rational(Rational::reduced(1, 4))
    );
    assert_eq!(
        dist.exact_prob_of(&TestState::BranchB),
        ExactProb::from_rational(Rational::reduced(3, 4))
    );

    // Online fire with local RV works cleanly
    engine.create("g-1", ContextMap::new()).unwrap();
    let res = engine
        .fire_with_options("g-1", FireRequest::new("decide").with_seed(11))
        .unwrap();
    assert!(res.transitioned);

    // 2. Shadowing machine-level RV must fail-fast at `.build_engine()`
    let shadow_err = StateMachine::builder::<TestState>("shadow-fail")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .random_var("dup_var", Distribution::bernoulli(0.5))
        .transition(TestState::Start, TestState::Done)
        .on("go")
        .local_random_var("dup_var", Distribution::bernoulli(0.3))
        .done()
        .build_engine()
        .err()
        .unwrap();
    assert!(shadow_err.to_string().contains("SHADOWED_RV_ID"));
}

// =========================================================================
// U-06 & U-07 & U-08: Lifecycle order (exit -> transition -> entry), during,
// fail-stop at every phase, AnyEvent, custom typed FsmContext, MetricsListener
// =========================================================================
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TypedOrderCtx {
    amount: i64,
    attempts: i64,
    last_trace: String,
}

impl FsmContext for TypedOrderCtx {
    fn get_value(&self, key: &str) -> Option<Value> {
        match key {
            "amount" => Some(json!(self.amount)),
            "attempts" => Some(json!(self.attempts)),
            "last_trace" => Some(json!(self.last_trace)),
            _ => None,
        }
    }

    fn apply_delta(&mut self, delta: &BTreeMap<String, Value>) -> Result<(), FsmError> {
        if let Some(a) = delta.get("amount").and_then(Value::as_i64) {
            self.amount = a;
        }
        if let Some(t) = delta.get("attempts").and_then(Value::as_i64) {
            self.attempts = t;
        }
        if let Some(tr) = delta.get("last_trace").and_then(Value::as_str) {
            self.last_trace = tr.to_owned();
        }
        Ok(())
    }

    fn to_map(&self) -> Result<ContextMap, FsmError> {
        let mut m = ContextMap::new();
        m.insert("amount".into(), json!(self.amount));
        m.insert("attempts".into(), json!(self.attempts));
        m.insert("last_trace".into(), json!(self.last_trace));
        Ok(m)
    }

    fn from_map(map: ContextMap) -> Result<Self, FsmError> {
        Ok(Self {
            amount: map.get("amount").and_then(Value::as_i64).unwrap_or(0),
            attempts: map.get("attempts").and_then(Value::as_i64).unwrap_or(0),
            last_trace: map
                .get("last_trace")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
        })
    }
}

#[test]
fn u06_u07_u08_lifecycle_order_during_any_event_typed_context_and_metrics() {
    let metrics = Arc::new(MetricsExecutionListener::new());

    let engine = StateMachine::builder_with_context::<TestState, TypedOrderCtx>("typed-lifecycle")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .on_exit("exit_start")
        .on_during("during_start")
        .done()
        .state(TestState::Mid)
        .on_entry("entry_mid")
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .transition(TestState::Start, TestState::Mid)
        .id("go-mid")
        .on("advance")
        .priority(10)
        .guard(Guard::ctx_gt("amount", 0))
        .action("trans_act")
        .done()
        // Trigger::AnyEvent catch-all on Mid
        .transition(TestState::Mid, TestState::Done)
        .id("any-finish")
        .on_any_event()
        .done()
        .action_handler("during_start", |ctx| {
            ctx.context.attempts += 1;
            Ok(ActionOutput::ok().with_output("during"))
        })
        .action_handler("exit_start", |ctx| {
            let tp = ctx.trace_parent.unwrap_or("none").to_owned();
            Ok(ActionOutput::ok()
                .with_output("exit")
                .with_context("last_trace", tp))
        })
        .action_handler("trans_act", |_ctx| {
            Ok(ActionOutput::ok().with_output("trans"))
        })
        .action_handler("entry_mid", |_ctx| {
            Ok(ActionOutput::ok().with_output("entry"))
        })
        .execution_listener(metrics.clone())
        .build_engine()
        .unwrap();

    engine
        .create(
            "t-1",
            TypedOrderCtx {
                amount: 0,
                attempts: 0,
                last_trace: String::new(),
            },
        )
        .unwrap();

    // Guard fails -> stays in Start and executes `during_actions`!
    let stay = engine.fire("t-1", "advance", InputMap::new()).unwrap();
    assert!(!stay.transitioned);
    assert_eq!(stay.outputs, vec!["during"]);
    assert_eq!(
        engine
            .get_instance("t-1")
            .unwrap()
            .unwrap()
            .context
            .attempts,
        1
    );

    // Create valid instance and verify strict exit -> transition -> entry order + trace_parent
    engine
        .create(
            "t-2",
            TypedOrderCtx {
                amount: 100,
                attempts: 0,
                last_trace: String::new(),
            },
        )
        .unwrap();
    let res = engine
        .fire_with_options(
            "t-2",
            FireRequest::new("advance")
                .with_trace_parent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        )
        .unwrap();
    assert_eq!(res.outputs, vec!["exit", "trans", "entry"]);
    assert_eq!(
        engine
            .get_instance("t-2")
            .unwrap()
            .unwrap()
            .context
            .last_trace,
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    );

    // Trigger::AnyEvent matches arbitrary event name on Mid
    let done = engine
        .fire("t-2", "any-random-event", InputMap::new())
        .unwrap();
    assert_eq!(done.to_state, TestState::Done);
    assert!(done.completed);

    // Check MetricsExecutionListener
    let snap = metrics.snapshot();
    assert_eq!(snap.deterministic_transitions, 2);
    assert_eq!(snap.stay_count, 1);
    assert_eq!(snap.transition_id_counts.get("go-mid"), Some(&1));
    assert_eq!(snap.transition_id_counts.get("any-finish"), Some(&1));
}

#[test]
fn u06b_fail_stop_in_exit_and_transition_phases() {
    let eng = StateMachine::builder::<TestState>("fail-phases")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .on_exit("maybe_fail_exit")
        .done()
        .state(TestState::Mid)
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .transition(TestState::Start, TestState::Mid)
        .on("go")
        .action("fail_trans")
        .done()
        .action_handler("maybe_fail_exit", |ctx| {
            if ctx.context.get("fail_exit") == Some(&json!(true)) {
                Err("exit boom".into())
            } else {
                Ok(ActionOutput::ok().with_output("exit-ok"))
            }
        })
        .action_handler("fail_trans", |_ctx| Err("trans boom".into()))
        .build_engine()
        .unwrap();

    // Fail in exit phase -> state stays Start, status Failed
    let mut c1 = ContextMap::new();
    c1.insert("fail_exit".into(), json!(true));
    eng.create("f-exit", c1).unwrap();
    let r1 = eng.fire("f-exit", "go", InputMap::new()).unwrap();
    assert_eq!(r1.failed_phase, Some(FailurePhase::Exit));
    assert_eq!(
        eng.get_instance("f-exit").unwrap().unwrap().status,
        InstanceStatus::Failed
    );
    assert!(matches!(
        eng.fire("f-exit", "go", InputMap::new()),
        Err(FsmError::InstanceFailed { .. })
    ));

    // Fail in transition phase -> exit succeeded, transition halted
    eng.create("f-trans", ContextMap::new()).unwrap();
    let r2 = eng.fire("f-trans", "go", InputMap::new()).unwrap();
    assert_eq!(r2.failed_phase, Some(FailurePhase::Transition));
    let diag = eng
        .get_instance("f-trans")
        .unwrap()
        .unwrap()
        .last_failure
        .unwrap();
    assert_eq!(diag.completed_actions, vec!["maybe_fail_exit"]);
    assert_eq!(diag.partial_outputs, vec!["exit-ok"]);
}

// =========================================================================
// B-01..B-04: Validator errors/warnings, bounded queues, CAS conflict, ReplayMismatch
// =========================================================================
#[test]
fn b01_b02_b03_b04_validation_bounds_and_persistence_errors() {
    // 1. AUTO_CYCLE rejection
    let cyc = StateMachine::builder::<TestState>("auto-cyc")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Mid)
        .done()
        .transition(TestState::Start, TestState::Mid)
        .on_auto()
        .done()
        .transition(TestState::Mid, TestState::Start)
        .on_auto()
        .done()
        .build_engine()
        .err()
        .unwrap();
    assert!(cyc.to_string().contains("AUTO_CYCLE"));

    // 2. SHADOWED_RULE + UNREACHABLE_STATE warnings
    let warn_eng = StateMachine::builder::<TestState>("warn-check")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .state(TestState::Unreachable)
        .done()
        .transition(TestState::Start, TestState::Done)
        .id("always-high")
        .on("go")
        .priority(10)
        .done()
        .transition(TestState::Start, TestState::Done)
        .id("shadowed-low")
        .on("go")
        .priority(1)
        .done()
        .build_engine()
        .unwrap();
    let codes: Vec<&str> = warn_eng
        .validation_warnings()
        .iter()
        .map(|w| w.code.as_str())
        .collect();
    assert!(codes.contains(&"SHADOWED_RULE"));
    assert!(codes.contains(&"UNREACHABLE_STATE"));

    // 3. GUARD_DEPTH_EXCEEDED + AtLeast invalid k
    let mut deep = Guard::ctx_exists("a");
    for _ in 0..40 {
        deep = deep.not();
    }
    let deep_err = StateMachine::builder::<TestState>("deep-guard")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .transition(TestState::Start, TestState::Done)
        .on("go")
        .guard(deep)
        .done()
        .build_engine()
        .err()
        .unwrap();
    assert!(deep_err.to_string().contains("GUARD_DEPTH_EXCEEDED"));

    let bad_k = StateMachine::builder::<TestState>("bad-k")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .transition(TestState::Start, TestState::Done)
        .on("go")
        .guard(Guard::at_least(3, [Guard::always(), Guard::always()]))
        .done()
        .build_engine()
        .err()
        .unwrap();
    assert!(bad_k.to_string().contains("INVALID_GUARD"));

    // 4. Bounded history / outputs / dedup window & MaxAutoStepsExceeded
    let bounded_persist = Arc::new(InMemoryPersistence::<TestState, ContextMap>::new());
    let bounded = StateMachine::builder::<TestState>("bounded-mem")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Mid)
        .done()
        .transition(TestState::Start, TestState::Start)
        .on("tick")
        .action("emit")
        .done()
        .action_handler("emit", |_ctx| Ok(ActionOutput::ok().with_output("out")))
        .persistence(bounded_persist.clone())
        .execution_options(ExecutionOptions {
            max_history: 3,
            max_outputs: 3,
            max_dedup_window: 2,
            max_auto_steps: 4,
            ..Default::default()
        })
        .build_engine()
        .unwrap();

    bounded.create("b-1", ContextMap::new()).unwrap();
    for i in 0..10 {
        bounded
            .fire_with_id("b-1", &format!("e-{}", i), "tick", InputMap::new())
            .unwrap();
    }
    let snap = bounded.get_instance("b-1").unwrap().unwrap();
    assert_eq!(snap.history.len(), 3);
    assert_eq!(snap.outputs.len(), 3);
    assert_eq!(snap.dedup_window.len(), 2);

    // find_by_machine_and_status & delete
    let running = bounded_persist
        .find_by_machine_and_status("bounded-mem", InstanceStatus::Running)
        .unwrap();
    assert_eq!(running.len(), 1);
    assert!(bounded.delete("b-1").unwrap());
    assert!(bounded.get_instance("b-1").unwrap().is_none());

    // 5. Conditional AUTO loop hits MaxAutoStepsExceeded
    let loop_eng = StateMachine::builder::<TestState>("auto-loop")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Mid)
        .done()
        .transition(TestState::Start, TestState::Mid)
        .on_auto()
        .guard(Guard::ctx_eq("spin", true))
        .done()
        .transition(TestState::Mid, TestState::Start)
        .on_auto()
        .guard(Guard::ctx_eq("spin", true))
        .done()
        .execution_options(ExecutionOptions {
            max_auto_steps: 5,
            ..Default::default()
        })
        .build_engine()
        .unwrap();
    let mut spin_ctx = ContextMap::new();
    spin_ctx.insert("spin".into(), json!(true));
    let loop_err = loop_eng.create("spin-1", spin_ctx).unwrap_err();
    assert!(matches!(
        loop_err,
        FsmError::MaxAutoStepsExceeded { limit: 5, .. }
    ));

    // 6. CAS VersionConflict via custom failing persistence wrapper
    struct ConflictOncePersistence {
        inner: InMemoryPersistence<TestState, ContextMap>,
        fail_next_cas: AtomicBool,
    }
    impl PersistenceProvider<TestState, ContextMap> for ConflictOncePersistence {
        fn load(
            &self,
            id: &str,
        ) -> Result<Option<InstanceSnapshot<TestState, ContextMap>>, FsmError> {
            self.inner.load(id)
        }
        fn create_if_absent(
            &self,
            s: InstanceSnapshot<TestState, ContextMap>,
        ) -> Result<bool, FsmError> {
            self.inner.create_if_absent(s)
        }
        fn compare_and_set(
            &self,
            v: u64,
            s: InstanceSnapshot<TestState, ContextMap>,
        ) -> Result<bool, FsmError> {
            if self.fail_next_cas.swap(false, Ordering::SeqCst) {
                return Ok(false);
            }
            self.inner.compare_and_set(v, s)
        }
        fn delete(&self, id: &str) -> Result<bool, FsmError> {
            self.inner.delete(id)
        }
        fn find_by_machine_and_status(
            &self,
            m: &str,
            st: InstanceStatus,
        ) -> Result<Vec<InstanceSnapshot<TestState, ContextMap>>, FsmError> {
            self.inner.find_by_machine_and_status(m, st)
        }
        fn with_instance_lock(
            &self,
            id: &str,
            f: &mut dyn FnMut() -> Result<(), FsmError>,
        ) -> Result<(), FsmError> {
            self.inner.with_instance_lock(id, f)
        }
    }

    let conflict_p = Arc::new(ConflictOncePersistence {
        inner: InMemoryPersistence::new(),
        fail_next_cas: AtomicBool::new(true),
    });
    let cas_eng = StateMachine::builder::<TestState>("cas-test")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .transition(TestState::Start, TestState::Done)
        .on("go")
        .done()
        .persistence(conflict_p)
        .build_engine()
        .unwrap();
    cas_eng.create("cas-1", ContextMap::new()).unwrap();
    assert!(matches!(
        cas_eng.fire("cas-1", "go", InputMap::new()),
        Err(FsmError::VersionConflict { .. })
    ));
}

// =========================================================================
// B-05 & S-03: RepeatUntilTerminal + PureContextActions + P50/P95/P99
// =========================================================================
#[test]
fn b05_s03_repeat_until_terminal_and_pure_context_actions_simulation() {
    // Retry chain: each `attempt` succeeds with prob 1/2 -> Done, or stays in Retry and
    // increments `retries`; if `retries >= 3`, deterministic circuit breaker -> Failed!
    let engine = StateMachine::builder::<TestState>("retry-backoff")
        .initial_state(TestState::Retry)
        .state(TestState::Retry)
        .done()
        .state(TestState::Done)
        .final_state()
        .done()
        .state(TestState::Failed)
        .final_state()
        .done()
        .random_var("succeed", Distribution::bernoulli_rational(1, 2))
        // Hard limit after 3 retries (context-driven!)
        .transition(TestState::Retry, TestState::Failed)
        .id("max-retries")
        .on("attempt")
        .priority(50)
        .guard(Guard::ctx_ge("retries", 3))
        .done()
        .transition(TestState::Retry, TestState::Done)
        .id("attempt-ok")
        .on("attempt")
        .priority(20)
        .guard(Guard::rv_bool("succeed"))
        .done()
        .transition(TestState::Retry, TestState::Retry)
        .id("attempt-retry")
        .on("attempt")
        .priority(0)
        .action("inc_retries")
        .done()
        .action_handler("inc_retries", |ctx| {
            let cur = ctx
                .context
                .get("retries")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            Ok(ActionOutput::ok().with_context("retries", cur + 1))
        })
        .build_engine()
        .unwrap();

    // Analytical probability of eventually succeeding within 3 retries (retries=0,1,2):
    // 1 - (1/2)^3 = 7/8 = 0.875! Failed = 1/8 = 0.125!
    let sim = engine
        .simulate(
            &TestState::Retry,
            &SimulationPlan::RepeatUntilTerminal {
                event: EventStep::new("attempt"),
                max_steps: 20,
            },
            &ContextMap::new(),
            SimulationConfig {
                trials: 10_000,
                seed: 31415,
                max_trace_samples: 3,
                parallel: true,
                action_mode: SimActionMode::PureContextActions,
            },
        )
        .unwrap();

    let p_done = sim.prob_of(&TestState::Done);
    let p_fail = sim.prob_of(&TestState::Failed);
    assert!((p_done - 0.875).abs() < 0.015, "p_done={}", p_done);
    assert!((p_fail - 0.125).abs() < 0.015, "p_fail={}", p_fail);

    // Check per-terminal absorbing stats & P50/P95/P99 step percentiles!
    let fail_stats = sim.absorbing_stats.get(&TestState::Failed).unwrap();
    // To reach Failed: 3 retry steps + 1 max-retries step = 4 steps exactly!
    assert_eq!(fail_stats.step_percentiles.p50, 4.0);
    assert_eq!(fail_stats.step_percentiles.p99, 4.0);
    assert!(sim.step_percentiles.p50 >= 1.0 && sim.step_percentiles.p99 <= 4.0);
}

#[test]
fn b03b_replay_mismatch_rejected() {
    let eng = StateMachine::builder::<TestState>("replay-mismatch")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::BranchA)
        .final_state()
        .done()
        .state(TestState::BranchB)
        .final_state()
        .done()
        .random_var("coin", Distribution::bernoulli_rational(1, 2))
        .transition(TestState::Start, TestState::BranchA)
        .id("heads")
        .on("flip")
        .priority(10)
        .guard(Guard::rv_bool("coin"))
        .done()
        .transition(TestState::Start, TestState::BranchB)
        .id("tails")
        .on("flip")
        .priority(0)
        .done()
        .build_engine()
        .unwrap();

    let snap = eng.create("rm-1", ContextMap::new()).unwrap();
    let res = eng
        .fire_with_options("rm-1", FireRequest::new("flip").with_seed(1))
        .unwrap();
    let mut tampered = res.decisions[0].clone();
    tampered.chosen_transition_id = Some("non-matching-id".into());
    assert!(matches!(
        eng.replay_step(&snap, "flip", &InputMap::new(), &tampered),
        Err(FsmError::ReplayMismatch(_))
    ));
    let bound = eng.with_handler_revision(7).unwrap();
    assert!(matches!(
        bound.replay_step(&snap, "flip", &InputMap::new(), &res.decisions[0]),
        Err(FsmError::DefinitionMismatch { .. })
    ));
    let current = bound.create("rm-2", ContextMap::new()).unwrap();
    let current_result = bound
        .fire_with_options("rm-2", FireRequest::new("flip").with_seed(1))
        .unwrap();
    bound
        .replay_step(
            &current,
            "flip",
            &InputMap::new(),
            &current_result.decisions[0],
        )
        .unwrap();
    let next = bound.with_handler_revision(8).unwrap();
    assert!(matches!(
        next.replay_step(
            &current,
            "flip",
            &InputMap::new(),
            &current_result.decisions[0]
        ),
        Err(FsmError::DefinitionMismatch { .. })
    ));
    assert!(next.with_handler_revision(0).is_err());
}

#[test]
fn b06_parallel_multi_instance_stress_and_clock_check() {
    let clock = Arc::new(ManualClock::new(500));
    clock.advance(Duration::from_millis(250));
    assert_eq!(clock.now_ms(), 750);

    let eng = Arc::new(
        StateMachine::builder::<TestState>("multi-inst-stress")
            .initial_state(TestState::Start)
            .state(TestState::Start)
            .done()
            .state(TestState::Done)
            .final_state()
            .done()
            .transition(TestState::Start, TestState::Done)
            .on("go")
            .done()
            .clock(clock)
            .build_engine()
            .unwrap(),
    );

    let handles: Vec<_> = (0..32)
        .map(|i| {
            let e = eng.clone();
            std::thread::spawn(move || {
                let id = format!("stress-{}", i);
                e.create(&id, ContextMap::new()).unwrap();
                let r = e.fire(&id, "go", InputMap::new()).unwrap();
                assert_eq!(r.to_state, TestState::Done);
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

// =========================================================================
// U-03: Full GuardExpr predicates (CtxIn, PayloadEq, PayloadCmp, Custom(params))
//       & StateDefinition::completion_delay (output_available_at_ms)
// =========================================================================
#[test]
fn u03_full_guard_expr_predicates_and_completion_delay() {
    let clock = Arc::new(ManualClock::new(10_000));
    let mut custom_params = BTreeMap::new();
    custom_params.insert("min_score".into(), json!(80));

    let engine = StateMachine::builder::<TestState>("guard-all")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::Done)
        .final_state()
        .completion_delay(Duration::from_millis(250))
        .done()
        .transition(TestState::Start, TestState::Done)
        .id("all-predicates")
        .on("submit")
        .guard(
            Guard::ctx_exists("tier")
                .and(Guard::ctx_in("tier", [json!("gold"), json!("platinum")]))
                .and(Guard::payload_eq("channel", "web"))
                .and(Guard::payload_cmp("amount", CmpOp::Ge, 100))
                .and(Guard::custom_with_params("score_check", custom_params)),
        )
        .done()
        .condition_evaluator("score_check", |ctx| {
            let min = ctx
                .params
                .get("min_score")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let score = ctx.input.get("score").and_then(Value::as_i64).unwrap_or(0);
            Ok(ConditionOutcome::matched(score >= min))
        })
        .clock(clock)
        .build_engine()
        .unwrap();

    let mut ctx = ContextMap::new();
    ctx.insert("tier".into(), json!("gold"));
    engine.create("g-all", ctx).unwrap();

    // Missing payload or low score -> stays
    let mut bad_in = InputMap::new();
    bad_in.insert("channel".into(), json!("web"));
    bad_in.insert("amount".into(), json!(120));
    bad_in.insert("score".into(), json!(50));
    assert!(!engine.fire("g-all", "submit", bad_in).unwrap().transitioned);

    // All predicates satisfied -> transitions & populates output_available_at_ms = 10_000 + 250
    let mut good_in = InputMap::new();
    good_in.insert("channel".into(), json!("web"));
    good_in.insert("amount".into(), json!(120));
    good_in.insert("score".into(), json!(95));
    let res = engine.fire("g-all", "submit", good_in).unwrap();
    assert!(res.transitioned);
    assert_eq!(res.to_state, TestState::Done);
    assert_eq!(res.output_available_at_ms, Some(10_250));
}

// =========================================================================
// U-04: TrialScope keyed substream isolation under short-circuit evaluation
// =========================================================================
#[test]
fn u04_trial_scope_short_circuit_substream_isolation() {
    // Machine 1 evaluates `a` then `b` (`a OR b`).
    // Machine 2 skips `a` completely and evaluates only `b` (`b`).
    // Using DerivedDeterministicSource keyed by DrawCoordinate (machine_id, ..., var_id),
    // with same machine_id & def_ver? Even better: inside ONE machine with two rules controlled by
    // deterministic ctx flag `check_a`:
    //   when check_a=true:  evals `a` (always sampled) AND `b`
    //   when check_a=false: short-circuits `a` and evals ONLY `b`!
    // Under DerivedDeterministicSource, the realized value of `b` MUST be 100% bit-identical
    // across 100 instances regardless of whether `a` was sampled before `b`!
    let engine = StateMachine::builder::<TestState>("substream-iso")
        .initial_state(TestState::Start)
        .state(TestState::Start)
        .done()
        .state(TestState::BranchA)
        .final_state()
        .done()
        .state(TestState::BranchB)
        .final_state()
        .done()
        .random_var("a", Distribution::normal(0.0, 1.0))
        .random_var("b", Distribution::normal(0.0, 1.0))
        // When check_a=true: evaluates `a > -1e9` (forces sampling `a`) AND `b > 0.0`
        .transition(TestState::Start, TestState::BranchA)
        .id("with-a")
        .on("go")
        .priority(20)
        .guard(
            Guard::ctx_eq("check_a", true)
                .and(Guard::rv_gt("a", -1e9))
                .and(Guard::rv_gt("b", 0.0)),
        )
        .done()
        // When check_a=false: short-circuits `with-a` without sampling `a`, directly evaluates `b > 0.0`
        .transition(TestState::Start, TestState::BranchA)
        .id("without-a")
        .on("go")
        .priority(10)
        .guard(Guard::ctx_eq("check_a", false).and(Guard::rv_gt("b", 0.0)))
        .done()
        .transition(TestState::Start, TestState::BranchB)
        .id("else")
        .on("go")
        .priority(0)
        .done()
        .random_source(Arc::new(DerivedDeterministicSource::new(b"iso-salt")))
        .build_engine()
        .unwrap();

    for idx in 0..50 {
        let inst_id = format!("same-coord-{}", idx);
        // Run 1: check_a = true (samples `a`, then `b`)
        let mut c1 = ContextMap::new();
        c1.insert("check_a".into(), json!(true));
        engine.create(&inst_id, c1).unwrap();
        let r1 = engine
            .fire_with_id(&inst_id, "ev-iso", "go", InputMap::new())
            .unwrap();
        let b1 = r1.decisions[0]
            .realizations
            .iter()
            .find(|d| d.var_id == "b")
            .unwrap()
            .value
            .clone();
        assert!(r1.decisions[0].realizations.iter().any(|d| d.var_id == "a"));
        engine.delete(&inst_id).unwrap();

        // Run 2: SAME instance_id, SAME version=1, SAME event_id, check_a = false (NEVER samples `a`)
        let mut c2 = ContextMap::new();
        c2.insert("check_a".into(), json!(false));
        engine.create(&inst_id, c2).unwrap();
        let r2 = engine
            .fire_with_id(&inst_id, "ev-iso", "go", InputMap::new())
            .unwrap();
        let b2 = r2.decisions[0]
            .realizations
            .iter()
            .find(|d| d.var_id == "b")
            .unwrap()
            .value
            .clone();
        assert!(!r2.decisions[0].realizations.iter().any(|d| d.var_id == "a"));
        assert_eq!(
            b1, b2,
            "short-circuiting `a` MUST NOT perturb realized value of `b`"
        );
        assert_eq!(r1.to_state, r2.to_state);
    }
}
