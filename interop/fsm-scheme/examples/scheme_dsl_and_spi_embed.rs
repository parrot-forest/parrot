//! Example 6: Rust host embedding L0 `.sexp` / L1 `.ss` declarative state machines
//! with sandboxed Scheme Condition / Action / Distribution SPI implementations.
//!
//! Run with: `cargo run --offline --manifest-path interop/fsm-scheme/Cargo.toml --example scheme_dsl_and_spi_embed`

use parrot_fsm_core::prelude::*;
use parrot_fsm_scheme::*;
use serde_json::json;
use std::sync::Arc;

fn main() {
    let l1_dsl = r#"
    (let ((base-threshold 100))
      `(fsm-definition
         (id "embedded-scheme-spi")
         (initial submitted)
         (random-vars
           (rv tier (dynamic "scheme-tier-dist" symbol ())))
         (states
           (state submitted)
           (state vip-lane (final #t))
           (state standard-lane (final #t)))
         (transitions
           (transition (id "route-vip") (priority 10)
             (from submitted) (to vip-lane) (on "route")
             (guard (and (rv= tier high) (custom "above-threshold")))
             (actions "tag-vip"))
           (transition (id "route-std") (priority 0)
             (from submitted) (to standard-lane) (on "route")))))
    "#;

    let def = SchemeFsmLoader::load_l1_scheme(l1_dsl).expect("compile L1 .ss DSL");
    let engine = StateMachine::from_definition::<String, ContextMap>(def)
        .distribution_evaluator_arc(
            "scheme-tier-dist",
            Arc::new(SchemeDistributionEvaluator::new(
                r#"(lambda (ctx input rvs)
                     (if (> (cdr (assq 'amount ctx)) 500)
                         '(categorical (high 4/5) (low 1/5))
                         '(categorical (high 1/5) (low 4/5))))"#,
            )),
        )
        .condition_evaluator_arc(
            "above-threshold",
            Arc::new(SchemeConditionEvaluator::new(
                r#"(lambda (ctx input rvs) (>= (cdr (assq 'amount ctx)) 100))"#,
            )),
        )
        .action_handler_arc(
            "tag-vip",
            Arc::new(SchemeActionHandler::new(
                r#"(lambda (ctx input rvs)
                     '((outputs . ("routed-to-vip"))
                       (context-delta . ((lane . "vip")))))"#,
            )),
        )
        .build_engine()
        .expect("build engine");

    let mut ctx = ContextMap::new();
    ctx.insert("amount".into(), json!(800));
    let dist = engine
        .step_distribution(
            &"submitted".to_owned(),
            "route",
            &ctx,
            &InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    println!(
        "Exact distribution for amount=800: {:?}",
        dist.probabilities
    );

    engine.create("case-800", ctx).unwrap();
    let res = engine
        .fire_with_options("case-800", FireRequest::new("route").with_seed(42))
        .unwrap();
    println!("Fired -> {}, outputs={:?}", res.to_state, res.outputs);
}
