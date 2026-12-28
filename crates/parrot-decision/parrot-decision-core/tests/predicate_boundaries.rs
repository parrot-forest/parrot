use parrot_decision_core::{
    object, ConflictStrategy, DecisionError, Predicate, PredicateTruth, Rule, RuleSet,
};
use parrot_orchestration_core::{OrchestrationValue as V, SchemaDescriptor, SchemaKind};
use serde_json::json;

fn rules(predicate: Predicate) -> RuleSet {
    RuleSet {
        id: "risk".into(),
        version: "1".into(),
        input_schema: SchemaDescriptor::any("in").unwrap(),
        output_schema: SchemaDescriptor::any("out").unwrap(),
        rules: vec![Rule {
            id: "allow".into(),
            priority: 1,
            predicate,
            output: V::text("allow"),
        }],
        default_output: V::text("review"),
    }
}

fn decide(predicate: Predicate, input: V) -> V {
    rules(predicate).evaluate(&input).unwrap().output
}

#[test]
fn prior_boolean_evaluation_cache_entries_are_not_reused() {
    use parrot_decision_core::{DecisionInput, InputAdaptationContext};
    use sha2::{Digest, Sha256};
    let input = DecisionInput {
        value: V::Null,
        schema: SchemaDescriptor::any("in").unwrap(),
        context: InputAdaptationContext {
            tenant_id: "tenant".into(),
            source: "local".into(),
            request_id: "42".into(),
            logical_time: 1,
        },
        digest: "same-input".into(),
    };
    let strategy = ConflictStrategy::FirstMatch;
    let key = |domain: &str| {
        let bytes = serde_json::to_vec(&(domain, "policy", strategy, &input.digest)).unwrap();
        format!("{:x}", Sha256::digest(bytes))
    };
    let digest = input.evaluation_digest("policy", strategy).unwrap();
    assert_ne!(digest, key("parrot.decision.cache.v2"));
    assert_eq!(digest, key("parrot.decision.cache.v3"));
}

#[test]
fn missing_risk_must_not_authorize() {
    let predicate = Predicate::Not(Box::new(Predicate::Equals {
        path: "risk".into(),
        value: V::text("blocked"),
    }));
    let input = object([("other", V::Null)]);
    assert_ne!(decide(predicate, input), V::text("allow"));
}

#[test]
fn unknown_short_circuit_preserves_budget_and_explicit_absence() {
    use Predicate::{All, Always, Any, Equals, Exists, Not};
    use PredicateTruth::{False, True, Unknown};
    let unknown = Equals {
        path: "missing".into(),
        value: V::Null,
    };
    let no = Exists {
        path: "missing".into(),
    };
    let input = object([("present", V::Null)]);
    let evaluate = |p: Predicate| p.evaluate_truth(&input, 8, 8).unwrap();
    assert_eq!(evaluate(Not(Box::new(no.clone()))), True);
    assert_eq!(
        evaluate(Equals {
            path: "present".into(),
            value: V::Null
        }),
        True
    );
    assert_eq!(evaluate(Not(Box::new(unknown.clone()))), Unknown);
    assert_eq!(evaluate(All(vec![unknown.clone(), Always])), Unknown);
    assert_eq!(evaluate(Any(vec![unknown.clone(), no.clone()])), Unknown);
    assert_eq!(evaluate(All(vec![unknown.clone(), no.clone()])), False);
    assert_eq!(evaluate(Any(vec![unknown.clone(), Always])), True);
    let costly = Not(Box::new(unknown.clone()));
    assert_eq!(
        All(vec![no, costly.clone()]).evaluate_truth(&input, 2, 1),
        Ok(False)
    );
    assert_eq!(
        Any(vec![Always, costly.clone()]).evaluate_truth(&input, 2, 1),
        Ok(True)
    );
    assert_eq!(
        Any(vec![unknown, Always]).evaluate_truth(&input, 2, 1),
        Err(DecisionError::PredicateBudgetExceeded)
    );
    assert_eq!(
        costly.evaluate_truth(&input, 2, 0),
        Err(DecisionError::PredicateBudgetExceeded)
    );
}

#[test]
fn replay_rejects_obsolete_approval() {
    let policy = rules(Predicate::Not(Box::new(Predicate::LessThan {
        path: "risk".into(),
        value: V::Integer(42),
    })));
    let strategy = ConflictStrategy::FirstMatch;
    let input = object([("risk", V::text("invalid"))]);
    let mut rec = policy.record(&input, strategy).unwrap();
    assert_eq!(rec.result.output, V::text("review"));
    assert_eq!(policy.replay(&rec, strategy).unwrap(), rec.result);
    rec.result.output = V::text("allow");
    assert_eq!(
        policy.replay(&rec, strategy),
        Err(DecisionError::ReplayMismatch)
    );
}

#[test]
fn compare_signed_unsigned_fractional_and_extreme_bounds() {
    use std::cmp::Ordering::{Equal, Greater, Less};
    for (i, f, expected) in [
        (i64::MAX, 9223372036854775808.0, Less),
        (i64::MIN, -9223372036854775808.0, Equal),
        (i64::MIN + 1, -9223372036854775808.0, Greater),
        (i64::MAX, f64::MAX, Less),
        (i64::MIN, -f64::MAX, Greater),
        (0, -0.0, Equal),
        (-1, -1.25, Greater),
        (1, 1.25, Less),
        (0, f64::from_bits(1), Less),
    ] {
        assert_eq!(V::Integer(i).numeric_cmp(&V::Number(f)), Some(expected));
        assert_eq!(
            V::Number(f).numeric_cmp(&V::Integer(i)),
            Some(expected.reverse())
        );
    }
    for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(V::Number(invalid).numeric_cmp(&V::Integer(0)), None);
    }
    let limit = SchemaDescriptor::json_projection(
        "limit",
        1,
        json!({"maximum": u64::MAX}),
        SchemaKind::Number,
    )
    .unwrap();
    assert!(limit.validate(&V::Number(18446744073709551616.0)).is_err());
    assert!(limit.validate(&V::Integer(i64::MAX)).is_ok());
}

#[test]
fn integer_just_above_float_threshold_must_match() {
    let predicate = Predicate::GreaterThan {
        path: "value".into(),
        value: V::Number(9_007_199_254_740_992.0),
    };
    let input = object([("value", V::Integer(9_007_199_254_740_993))]);
    assert_eq!(decide(predicate, input), V::text("allow"));
}

#[test]
fn json_bounds_must_not_round_neighbors_together() {
    let schema = SchemaDescriptor::json_projection(
        "limit",
        1,
        json!({"maximum": 9007199254740992.0}),
        SchemaKind::Number,
    )
    .unwrap();
    assert!(schema.validate(&V::Integer(9_007_199_254_740_993)).is_err());
    assert!(SchemaDescriptor::json_projection(
        "inverted",
        1,
        json!({"minimum": 9007199254740993_i64, "maximum": 9007199254740992.0}),
        SchemaKind::Number,
    )
    .is_err());
}
