use parrot_fsm_actor::FsmEngineRegistry;
use parrot_fsm_core::prelude::*;
use parrot_fsm_scheme::*;
use parrot_scheme::Datum;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum RustOrderState {
    Created,
    Paid,
    Completed,
}

#[test]
fn direction1_l0_deterministic_sexp_with_scheme_spi() {
    let sexp = r#"
    (fsm-definition
      (id "order-sexp")
      (initial created)
      (states
        (state created (timeout-ms 60000))
        (state paid    (on-entry "reserve"))
        (state completed (final #t))
        (state cancelled (final #t)))
      (transitions
        (transition (id "pay-order")
          (from created) (to paid) (on "pay")
          (guard (and (> (ctx amount) 0) (custom "vip-or-normal")))
          (actions "charge"))
        (transition (id "complete-order")
          (from paid) (to completed) (on "confirm"))
        (transition (id "expire")
          (from created) (to cancelled) (on-timeout))))
    "#;

    let def = SchemeFsmLoader::load_l0_sexp(sexp).expect("load L0 sexp");
    let engine = StateMachine::from_definition::<String, ContextMap>(def)
        .condition_evaluator_arc(
            "vip-or-normal",
            Arc::new(SchemeConditionEvaluator::new(
                r#"(lambda (ctx input rvs)
                     (let ((amt (cdr (assq 'amount ctx))))
                       (>= amt 10)))"#,
            )),
        )
        .action_handler_arc(
            "charge",
            Arc::new(SchemeActionHandler::new(
                r#"(lambda (ctx input rvs)
                     (let ((amt (cdr (assq 'amount ctx))))
                       `((outputs . ("charged-by-scheme"))
                         (context-delta . ((charged-amount . ,amt))))))"#,
            )),
        )
        .action_handler_arc(
            "reserve",
            Arc::new(SchemeActionHandler::new(
                r#"(lambda (ctx input rvs)
                     '((outputs . ("reserved-by-scheme"))))"#,
            )),
        )
        .build_engine()
        .expect("build engine from L0 sexp");

    // Deterministic fast path stays active!
    assert!(engine.definition().is_purely_deterministic());

    let mut ctx = ContextMap::new();
    ctx.insert("amount".into(), json!(250));
    engine.create("o-1", ctx).unwrap();

    let res = engine.fire("o-1", "pay", InputMap::new()).unwrap();
    assert!(res.transitioned);
    assert_eq!(res.to_state, "paid");
    assert_eq!(res.outputs, vec!["charged-by-scheme", "reserved-by-scheme"]);
    assert!(res.decisions.is_empty());

    let snap = engine.get_instance("o-1").unwrap().unwrap();
    assert_eq!(snap.context.get("charged-amount"), Some(&json!(250)));
}

#[test]
fn direction1_l1_programmable_multi_rv_dsl_and_scheme_distribution_spi() {
    // Programmable L1 .ss DSL using `let` bindings and exact rationals!
    let l1_dsl = r#"
    (let ((p-high 1/5)
          (p-low  4/5))
      `(fsm-definition
         (id "l1-risk-flow")
         (initial submitted)
         (random-vars
           (rv tier (categorical (low ,p-low) (high ,p-high)))
           (rv m1   (conditional tier
                      ((eq high) (bernoulli 3/4))
                      (else      (bernoulli 1/4))))
           (rv m2   (bernoulli 1/2))
           (rv dyn-flag (dynamic "scheme-dyn-dist" bool (tier))))
         (states
           (state submitted)
           (state audit (final #t))
           (state challenge)
           (state approved (final #t)))
         (transitions
           (transition (id "quorum-audit") (priority 50)
             (from submitted) (to audit) (on "eval")
             (guard (at-least 2 (rv? m1) (rv? m2) (rv? dyn-flag))))
           (transition (id "tier-challenge") (priority 20)
             (from submitted) (to challenge) (on "eval")
             (guard (rv= tier high)))
           (transition (id "default-approve") (priority 0)
             (from submitted) (to approved) (on "eval"))
           (probabilistic-transition (id "retry-split")
             (from challenge) (on "retry")
             (remainder stay)
             (branch (id "b-ok") (to approved) (prob 7/10))
             (branch (id "b-esc") (to audit) (prob 1/5))))))
    "#;

    let def = SchemeFsmLoader::load_l1_scheme(l1_dsl).expect("load L1 scheme DSL");
    let engine = StateMachine::from_definition::<String, ContextMap>(def)
        .distribution_evaluator_arc(
            "scheme-dyn-dist",
            Arc::new(SchemeDistributionEvaluator::new(
                r#"(lambda (ctx input rvs)
                     (let ((tier (cdr (assq 'tier rvs))))
                       (if (eq? tier 'high)
                           '(bernoulli 1/2)
                           '(bernoulli 1/10))))"#,
            )),
        )
        .build_engine()
        .expect("build multi-RV engine with SchemeDistributionEvaluator");

    assert!(!engine.definition().is_purely_deterministic());

    // Exact Belief-State inference works seamlessly even through SchemeDistributionEvaluator!
    let dist = engine
        .step_distribution(
            &"submitted".to_owned(),
            "eval",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(dist.exact);
    let total: f64 = dist.probabilities.values().map(ExactProb::to_f64).sum();
    assert!((total - 1.0).abs() < 1e-12);

    // Challenge -> retry exact rational probabilities: 7/10 approved, 1/5 audit, 1/10 stay
    let retry = engine
        .step_distribution(
            &"challenge".to_owned(),
            "retry",
            &ContextMap::new(),
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert!(retry.exact);
    assert_eq!(
        retry.exact_prob_of(&"approved".to_owned()),
        ExactProb::from_rational(Rational::reduced(7, 10))
    );
    assert_eq!(
        retry.exact_prob_of(&"audit".to_owned()),
        ExactProb::from_rational(Rational::reduced(1, 5))
    );
    assert_eq!(
        retry.exact_prob_of(&"challenge".to_owned()),
        ExactProb::from_rational(Rational::reduced(1, 10))
    );
}

#[test]
fn direction2_pure_scheme_host_library_exact_rationals_idempotency_and_rust_interop() {
    // Register a Rust-built strongly-typed enum FSM so Scheme host can ALSO look it up & drive it!
    let rust_engine = Arc::new(
        StateMachine::builder::<RustOrderState>("rust-order")
            .initial_state(RustOrderState::Created)
            .state(RustOrderState::Created)
            .done()
            .state(RustOrderState::Paid)
            .done()
            .state(RustOrderState::Completed)
            .final_state()
            .done()
            .transition(RustOrderState::Created, RustOrderState::Paid)
            .on("pay")
            .done()
            .transition(RustOrderState::Paid, RustOrderState::Completed)
            .on("confirm")
            .done()
            .build_engine()
            .unwrap(),
    );

    let registry = FsmEngineRegistry::new();
    registry.register(rust_engine);

    let host_ctx = FsmHostContext::new(registry);
    let host = SchemeFsmHost::new(host_ctx).expect("init SchemeFsmHost");

    let scheme_program = r#"
    (import (rnrs) (parrot fsm))

    ;; 1. Drive pre-registered Rust enum FSM from pure Scheme
    (define rust-fsm (fsm-lookup-engine "rust-order"))
    (fsm-create rust-fsm "rust-1" '((customer . "alice")))
    (define r-pay (fsm-fire rust-fsm "rust-1" "pay"))
    (define rust-paid-ok (string=? (cdr (assq 'to-state r-pay)) "Paid"))
    (define rust-det-ok (fsm-deterministic? rust-fsm))

    ;; 2. Define a multi-RV probabilistic FSM directly in pure Scheme
    (define prob-fsm
      (fsm-define
        '(fsm-definition
           (id "scheme-kolmogorov")
           (initial s0)
           (random-vars
             (rv a (bernoulli 1/2))
             (rv b (bernoulli 1/3)))
           (states
             (state s0)
             (state both (final #t))
             (state a-only (final #t))
             (state other (final #t)))
           (transitions
             (transition (id "t-both") (priority 30)
               (from s0) (to both) (on "go")
               (guard (and (rv? a) (rv? b))))
             (transition (id "t-a-only") (priority 20)
               (from s0) (to a-only) (on "go")
               (guard (and (rv? a) (not (rv? b)))))
             (transition (id "t-other") (priority 10)
               (from s0) (to other) (on "go"))))))

    ;; 3. Exact belief distribution returns genuine R6RS exact rationals!
    (define dist (fsm-distribution prob-fsm 's0 "go"))
    (define probs (cdr (assq 'probabilities dist)))
    (define p-both   (cdr (assq 'both probs)))
    (define p-a-only (cdr (assq 'a-only probs)))
    (define p-other  (cdr (assq 'other probs)))

    (define exact-ok
      (and (exact? p-both)
           (exact? p-a-only)
           (exact? p-other)
           (= p-both 1/6)
           (= p-a-only 1/3)
           (= p-other 1/2)
           (= (+ p-both p-a-only p-other) 1)))

    ;; 4. Idempotent fire-id never re-rolls RNG
    (fsm-create prob-fsm "inst-s1" '())
    (define f1 (fsm-fire-id prob-fsm "inst-s1" "evt-fixed-1" "go"))
    (define f2 (fsm-fire-id prob-fsm "inst-s1" "evt-fixed-1" "go"))
    (define idemp-ok
      (and (cdr (assq 'duplicate f2))
           (string=? (cdr (assq 'to-state f1))
                     (cdr (assq 'to-state f2)))))

    ;; 5. Monte Carlo simulation from Scheme
    (define sim (fsm-simulate prob-fsm 's0 '("go") '() '((trials . 2000) (seed . 42))))
    (define sim-ok (= (cdr (assq 'trials sim)) 2000))

    (and rust-paid-ok rust-det-ok exact-ok idemp-ok sim-ok)
    "#;

    let result = host
        .eval_program(scheme_program)
        .expect("eval Scheme host program");
    assert_eq!(result, Datum::Boolean(true));
}

#[test]
fn l1_sandbox_blocks_forbidden_io_and_reentrant_fsm_calls() {
    // L1 DSL attempting to import (parrot fsm) or filesystem I/O must be rejected
    let malicious_l1 = r#"
    (import (rnrs io simple))
    (open-input-file "/etc/passwd")
    "#;
    assert!(SchemeFsmLoader::load_l1_scheme(malicious_l1).is_err());

    // SchemeActionHandler running in L1 sandbox cannot invoke fsm-fire (physically absent!)
    let bad_action = SchemeActionHandler::new(r#"(lambda (ctx input rvs) (fsm-fire "x" "y" "z"))"#);
    let mut ctx = ContextMap::new();
    let input = InputMap::new();
    let rvs = std::collections::BTreeMap::new();
    let mut act_ctx = ActionContext {
        machine_id: "m",
        instance_id: "i",
        phase: "transition",
        action_name: "bad",
        event: Some("go"),
        context: &mut ctx,
        input: &input,
        realized_rvs: &rvs,
        trace_parent: None,
    };
    assert!(bad_action.execute(&mut act_ctx).is_err());
}
