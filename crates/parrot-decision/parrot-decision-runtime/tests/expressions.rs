use parrot_decision_core::{
    object, Arithmetic as Op, Comparison as C, CompiledRuleSet, ConflictStrategy as Strategy,
    DateExpr as D, DecisionError, DecisionPolicyRegistry, NumericExpr as N, PolicyExample,
    PolicyStatus, Predicate as P,
    PredicateTruth::{False, True, Unknown},
    Rule, RuleSet,
};
use parrot_decision_runtime::DecisionNodeExecutor;
use parrot_orchestration_core::{OrchestrationValue as V, SchemaDescriptor, SchemaRegistry};

fn math(left: N, op: Op, right: N) -> N {
    N::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}
fn compare(left: N, op: C, right: N) -> P {
    P::Numeric { left, op, right }
}
fn date(s: &str) -> D {
    D::Literal(s.into())
}
fn reference(id: &str) -> P {
    P::RuleRef { rule_id: id.into() }
}
fn rules(items: Vec<(&str, P)>) -> RuleSet {
    let schema = SchemaDescriptor::any("any").unwrap();
    RuleSet {
        id: "orders".into(),
        version: "v1".into(),
        input_schema: schema.clone(),
        output_schema: schema,
        rules: items
            .into_iter()
            .map(|(id, predicate)| Rule {
                id: id.into(),
                priority: 1,
                predicate,
                output: V::text(id),
            })
            .collect(),
        default_output: V::text("manual"),
    }
}

#[test]
fn float_literals_survive_policy_roundtrip() {
    let mut bits = 17_u64;
    for _ in 0..4096 {
        bits = bits.wrapping_mul(6364136223846793005).wrapping_add(1);
        let n = N::Number(f64::from_bits(bits & 0xffef_ffff_ffff_ffff));
        let decoded: N = serde_json::from_slice(&serde_json::to_vec(&n).unwrap()).unwrap();
        assert_eq!(n, decoded);
    }
    for f in [
        f64::MIN_POSITIVE,
        f64::from_bits(1),
        0.12345678901234568,
        1.2345678901234567,
        f64::MAX,
        -0.0,
    ] {
        let policy = rules(vec![(
            "cutoff",
            compare(N::Path("x".into()), C::Equal, N::Number(f)),
        )]);
        let decoded: RuleSet =
            serde_json::from_slice(&serde_json::to_vec(&policy).unwrap()).unwrap();
        assert_eq!(
            decoded.canonical_digest().unwrap(),
            policy.canonical_digest().unwrap(),
            "value {f:e}"
        );
        assert_eq!(
            decoded
                .evaluate(&object([("x", V::Number(f))]))
                .unwrap()
                .output,
            V::text("cutoff")
        );
    }
}

#[test]
fn checked_arithmetic_preserves_integer_precision_and_unknowns() {
    use N::{Integer as I, Number as F};
    for (left, op, right, expected) in [
        (
            math(I(9007199254740992), Op::Add, I(1)),
            C::Greater,
            F(9007199254740992.0),
            True,
        ),
        (
            math(I(i64::MAX), Op::Divide, I(1)),
            C::Equal,
            I(i64::MAX),
            True,
        ),
        (math(I(3), Op::Divide, I(2)), C::Equal, F(1.5), True),
        (math(I(-7), Op::Subtract, I(2)), C::LessOrEqual, I(-9), True),
        (
            math(F(-0.5), Op::Multiply, I(2)),
            C::GreaterOrEqual,
            I(0),
            False,
        ),
        (math(I(12), Op::Multiply, I(5)), C::NotEqual, I(59), True),
        (math(I(i64::MAX), Op::Add, I(1)), C::Greater, I(0), Unknown),
        (
            math(I(i64::MIN), Op::Subtract, I(1)),
            C::Less,
            I(0),
            Unknown,
        ),
        (math(I(i64::MIN), Op::Divide, I(-1)), C::Less, I(0), Unknown),
        (
            math(I(i64::MAX), Op::Multiply, I(2)),
            C::Less,
            I(0),
            Unknown,
        ),
        (math(I(5), Op::Divide, I(0)), C::Less, I(0), Unknown),
        (math(I(5), Op::Divide, F(-0.0)), C::Less, I(0), Unknown),
        (
            math(F(f64::MAX), Op::Add, F(f64::MAX)),
            C::Less,
            I(0),
            Unknown,
        ),
        (
            math(I(i64::MAX), Op::Add, F(0.0)),
            C::Equal,
            I(i64::MAX),
            Unknown,
        ),
        (N::Path("missing".into()), C::NotEqual, I(0), Unknown),
    ] {
        let p = compare(left, op, right);
        assert_eq!(p.evaluate_truth(&V::Null, 8, 4).unwrap(), expected, "{p:?}");
        if expected == Unknown {
            assert_eq!(
                P::Not(Box::new(p)).evaluate_truth(&V::Null, 9, 5).unwrap(),
                Unknown
            )
        }
    }
}

#[test]
fn timestamp_comparison_and_half_open_windows_use_only_recorded_time() {
    for (a, b) in [
        (date("2024-02-29"), date("2024-02-29T08:00:00+08:00")),
        (date("1969-12-31T23:59:59.999Z"), D::UnixMillis(-1)),
        (date("1970-01-01"), D::UnixMillis(0)),
    ] {
        let eq = P::Date {
            left: a,
            op: C::Equal,
            right: b,
        };
        assert_eq!(eq.evaluate_truth(&V::Null, 3, 1), Ok(True));
        assert_eq!(
            eq.evaluate_truth(&V::Null, 2, 1),
            Err(DecisionError::PredicateBudgetExceeded)
        );
    }
    let window = P::DateWindow {
        value: D::Path("at".into()),
        start: date("1970-01-01"),
        end: D::Path("end".into()),
    };
    for (at, result) in [
        (V::Integer(0), True),
        (V::Integer(-1), False),
        (V::Integer(1), False),
        (V::text("1970-01-01T00:00:00.000999999Z"), True),
        (V::text("2023-02-29"), Unknown),
        (V::text("1970-01-01T00:00:00"), Unknown),
        (V::Null, Unknown),
    ] {
        let input = object([("at", at), ("end", V::Integer(1))]);
        let steps = if result == Unknown { 2 } else { 4 };
        assert_eq!(window.evaluate_truth(&input, steps, 1), Ok(result));
        assert_eq!(
            window.evaluate_truth(&input, steps - 1, 1),
            Err(DecisionError::PredicateBudgetExceeded)
        );
    }
    assert_eq!(
        window.evaluate_truth(
            &object([("at", V::Integer(0)), ("end", V::Integer(0))]),
            4,
            1
        ),
        Ok(Unknown)
    );
}

#[test]
fn validation_rejects_invalid_literals_and_cycles_even_in_cold_rules() {
    let schemas = SchemaRegistry::default();
    for s in [
        "2023-02-29",
        "2024-04-31",
        "2024-13-01",
        "not-a-date",
        "2024-01-01T00:00:00",
        "2016-12-31T23:59:60Z",
        "2024-01-01T00:00:00-00:00",
        "2024-01-01T00:00:00.0000000001Z",
    ] {
        let policy = rules(vec![(
            "cold",
            P::Date {
                left: date(s),
                op: C::Less,
                right: D::UnixMillis(1),
            },
        )]);
        assert!(policy.validate().is_err(), "{s}");
    }
    for p in [
        P::DateWindow {
            value: D::Path("t".into()),
            start: D::UnixMillis(2),
            end: D::UnixMillis(2),
        },
        compare(N::Number(f64::NAN), C::Equal, N::Integer(0)),
        reference("missing"),
        reference("b"),
        reference("a"),
    ] {
        let policy = rules(vec![
            ("a", P::Any(vec![P::Always, reference("b")])),
            ("b", p),
        ]);
        assert!(policy.canonical_digest().is_err());
        assert!(CompiledRuleSet::compile(policy, &schemas).is_err());
    }
    assert!(reference("cold").evaluate_truth(&V::Null, 10, 2).is_err());
}

fn orders() -> RuleSet {
    rules(vec![
        (
            "ship",
            P::All(vec![
                P::Equals {
                    path: "paid".into(),
                    value: V::Bool(true),
                },
                reference("amount"),
                P::DateWindow {
                    value: D::Path("placed".into()),
                    start: date("2024-02-01"),
                    end: date("2024-03-01"),
                },
            ]),
        ),
        (
            "amount",
            compare(
                math(
                    N::Path("price".into()),
                    Op::Multiply,
                    N::Path("count".into()),
                ),
                C::GreaterOrEqual,
                N::Integer(100),
            ),
        ),
    ])
}

#[test]
fn compiled_paths_refs_budget_and_replay_agree() {
    let policy = orders();
    let schemas = SchemaRegistry::default();
    let plan = CompiledRuleSet::compile(policy.clone(), &schemas).unwrap();
    let input = object([
        ("paid", V::Bool(true)),
        ("placed", V::text("2024-02-29")),
        ("price", V::Integer(25)),
        ("count", V::Integer(4)),
    ]);
    let replay: RuleSet = serde_json::from_slice(&serde_json::to_vec(&policy).unwrap()).unwrap();
    assert_eq!(replay.canonical_digest().unwrap(), plan.digest());
    for strategy in [
        Strategy::FirstMatch,
        Strategy::MostSpecific,
        Strategy::ErrorOnTie,
        Strategy::Collect,
    ] {
        for value in [&input, &V::Null, &object([("paid", V::Bool(false))])] {
            for steps in 0..20 {
                for depth in 1..6 {
                    assert_eq!(
                        plan.evaluate(value, strategy, steps, depth, &schemas),
                        policy.evaluate_with_budget(value, strategy, steps, depth)
                    );
                }
            }
        }
    }
    let strategy = Strategy::FirstMatch;
    let record = policy.record(&input, strategy).unwrap();
    assert_eq!(record.result.output, V::text("ship"));
    assert_eq!(record.result.explanation.evaluated_rules, ["ship"]);
    assert_eq!(record.result.explanation.matched.len(), 1);
    assert_eq!(replay.replay(&record, strategy).unwrap(), record.result);
    assert_eq!(
        plan.evaluate(&input, strategy, 11, 4, &schemas),
        Err(DecisionError::PredicateBudgetExceeded)
    );
    assert_eq!(
        plan.evaluate(&input, strategy, 12, 4, &schemas).unwrap(),
        record.result
    );
    assert_eq!(
        plan.evaluate(&input, strategy, 12, 3, &schemas),
        Err(DecisionError::PredicateBudgetExceeded)
    );
    let executor = DecisionNodeExecutor::new(policy.clone())
        .unwrap()
        .with_strategy(strategy);
    assert_eq!(executor.evaluate(&input).unwrap(), record.result);
    DecisionPolicyRegistry::production()
        .register_verified(
            policy,
            PolicyStatus::Active,
            strategy,
            &schemas,
            &[PolicyExample {
                id: "order".into(),
                input,
                expected: record.result,
            }],
        )
        .unwrap();
}

#[test]
fn accepted_depth_limit_runs_with_the_shared_budget() {
    let p = (0..128).fold(P::Always, |p, _| P::Not(Box::new(p)));
    let policy = rules(vec![("deep", p)]);
    let schemas = SchemaRegistry::default();
    let plan = CompiledRuleSet::compile(policy, &schemas).unwrap();
    assert_eq!(
        plan.evaluate(&V::Null, Strategy::FirstMatch, 129, 128, &schemas)
            .unwrap()
            .output,
        V::text("deep")
    );
    assert_eq!(
        plan.evaluate(&V::Null, Strategy::FirstMatch, 129, 127, &schemas),
        Err(DecisionError::PredicateBudgetExceeded)
    );
}

#[test]
fn repeated_references_and_deep_arithmetic_cannot_amplify_work() {
    let mut chain = rules(vec![("root", P::Always)]);
    for i in 0..12 {
        let id = chain.rules.last().unwrap().id.clone();
        chain.rules.push(Rule {
            id: format!("r{i}"),
            predicate: P::All(vec![reference(&id), reference(&id)]),
            priority: 1,
            output: V::Null,
        });
    }
    assert_eq!(
        chain.validate(),
        Err(DecisionError::PredicateBudgetExceeded)
    );
    let expr = (0..129).fold(N::Integer(0), |left, _| math(left, Op::Add, N::Integer(1)));
    let deep = compare(expr, C::Equal, N::Integer(129));
    assert_eq!(
        rules(vec![("deep", deep)]).validate(),
        Err(DecisionError::PredicateBudgetExceeded)
    );
}
