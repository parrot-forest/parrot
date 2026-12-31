use parrot_fsm_core::prelude::*;
use parrot_fsm_scheme::{SchemeConditionEvaluator, SchemeExecutionPolicy};
use parrot_scheme::Limits;
use std::collections::BTreeMap;

#[test]
fn pure_cache_reuses_compiled_code_but_not_input_or_execution_budget() {
    let policy = SchemeExecutionPolicy {
        cache_capacity: 1,
        cache_source_bytes: 2048,
        ..Default::default()
    };
    policy.install().unwrap();
    assert!(policy.install().is_err());
    let source = "(lambda (ctx input rvs) (> (cdr (assq 'amount ctx)) 100))";
    let condition = SchemeConditionEvaluator::new(source);
    let evaluate = |amount: i64, cond: &SchemeConditionEvaluator| {
        let mut ctx = ContextMap::new();
        ctx.insert("amount".into(), serde_json::json!(amount));
        cond.evaluate(&EvalContext {
            machine_id: "m",
            instance_id: "i",
            event: Some("go"),
            context: &ctx,
            input: &InputMap::new(),
            params: &BTreeMap::new(),
            realized_rvs: &BTreeMap::new(),
        })
    };
    assert!(evaluate(200, &condition).unwrap().matched);
    assert!(!evaluate(50, &condition).unwrap().matched);
    let tightened = SchemeConditionEvaluator::new(source).with_limits(Limits {
        instructions: 1,
        ..Default::default()
    });
    assert!(evaluate(200, &tightened).is_err());
    assert!(evaluate(200, &condition).unwrap().matched);
    let usage = SchemeExecutionPolicy::cache_usage();
    assert_eq!(
        (usage.stats.misses, usage.stats.hits, usage.stats.entries),
        (1, 3, 1)
    );
    assert_eq!(usage.source_bytes, source.len() + "fsm-spi.ss".len());
}
