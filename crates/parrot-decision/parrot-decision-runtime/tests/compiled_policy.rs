use parrot_decision_core::*;
#[cfg(feature = "postgres")]
#[path = "compiled_policy/postgres.rs"]
mod postgres;
use parrot_decision_runtime::DecisionNodeExecutor;
use parrot_orchestration_core::{OrchestrationValue as V, SchemaDescriptor, SchemaRegistry};

fn rules(version: &str) -> RuleSet {
    let eq = |value| Predicate::Equals {
        path: "customer.rank".into(),
        value,
    };
    let items = [
        eq(V::Integer(1)),
        eq(V::Number(1.0)),
        eq(V::Text("vip".into())),
        eq(V::Number(-0.0)),
        eq(V::Null),
        eq(V::Bool(false)),
        Predicate::All(vec![
            eq(V::Integer(1)),
            Predicate::Not(Box::new(Predicate::Exists {
                path: "rejected".into(),
            })),
        ]),
        Predicate::All(vec![
            eq(V::Bool(false)),
            Predicate::Exists {
                path: "other".into(),
            },
        ]),
        Predicate::Equals {
            path: String::new(),
            value: V::Integer(1),
        },
        Predicate::Always,
    ];
    RuleSet {
        id: "risk".into(),
        version: version.into(),
        input_schema: SchemaDescriptor::any("in").unwrap(),
        output_schema: SchemaDescriptor::any("out").unwrap(),
        rules: items
            .into_iter()
            .enumerate()
            .map(|(i, predicate)| Rule {
                id: format!("r{i}"),
                priority: if i == 0 || i == 6 { 10 } else { 0 },
                predicate,
                output: if i == 0 {
                    V::text("permit")
                } else {
                    V::text("deny")
                },
            })
            .collect(),
        default_output: V::text("review"),
    }
}

fn rank(value: V) -> V {
    object([("customer", object([("rank", value)]))])
}

#[test]
fn indexed_ranges_sets_prefixes_and_unknowns_match_linear_semantics() {
    let path = || "customer.rank".to_string();
    let mut predicates = vec![
        Predicate::StartsWith {
            path: path(),
            prefix: "\u{98ce}\u{96e8}".into(),
        },
        Predicate::StartsWith {
            path: path(),
            prefix: "\u{98ce}".into(),
        },
        Predicate::StartsWith {
            path: path(),
            prefix: String::new(),
        },
        Predicate::StartsWith {
            path: path(),
            prefix: "\u{98ce}x".into(),
        },
        Predicate::In {
            path: path(),
            values: vec![V::Integer(1), V::Null, V::Integer(1), V::text("name")],
        },
        Predicate::In {
            path: path(),
            values: vec![],
        },
        Predicate::Length {
            path: path(),
            min: Some(1),
            max: Some(2),
        },
        Predicate::Length {
            path: path(),
            min: None,
            max: Some(0),
        },
        Predicate::Exists { path: path() },
        Predicate::In {
            path: path(),
            values: vec![V::List(vec![])],
        },
    ];
    let bounds = [
        V::Number(0.0),
        V::Integer(0),
        V::Integer(1),
        V::Number(-1.5),
        V::Integer(9_007_199_254_740_993),
        V::Number(9_007_199_254_740_992.0),
        V::Integer(i64::MAX),
        V::Integer(i64::MIN),
        V::text("name"),
        V::text("\u{98ce}"),
    ];
    for bound in &bounds {
        predicates.push(Predicate::LessThan {
            path: path(),
            value: bound.clone(),
        });
        predicates.push(Predicate::GreaterThan {
            path: path(),
            value: bound.clone(),
        });
    }
    let mut data = rules("range");
    data.rules = predicates
        .into_iter()
        .enumerate()
        .map(|(i, p)| Rule {
            id: format!("r{i}"),
            priority: (i % 3) as i32,
            predicate: if i % 3 == 0 {
                Predicate::All(vec![
                    p,
                    Predicate::Not(Box::new(Predicate::Exists {
                        path: "missing".into(),
                    })),
                ])
            } else {
                p
            },
            output: V::Integer(i as i64),
        })
        .collect();
    let schemas = SchemaRegistry::default();
    let compiled = CompiledRuleSet::compile(data.clone(), &schemas).unwrap();
    assert_eq!(compiled.indexed_paths(), 1);
    let mut inputs = vec![V::Null, object([("customer", V::Null)])];
    inputs.extend(
        bounds
            .into_iter()
            .chain([
                V::Number(-0.0),
                V::Number(1.0),
                V::Bool(false),
                V::Null,
                V::List(vec![]),
                V::Bytes(vec![1, 2]),
                V::Map(Default::default()),
                V::text("\u{98ce}\u{96e8}"),
                V::text("\u{98ce}x"),
                V::text(""),
            ])
            .map(rank),
    );
    use ConflictStrategy::*;
    let mut comparisons = 0;
    for strategy in [
        HighestPriority,
        FirstMatch,
        MostSpecific,
        Collect,
        ErrorOnTie,
        DenyOverrides,
        PermitOverrides,
    ] {
        for input in &inputs {
            for depth in [0, 1, 2, 128] {
                for budget in [
                    0, 1, 2, 3, 4, 5, 16, 28, 31, 39, 40, 41, 48, 49, 50, 51, 60, 4096,
                ] {
                    assert_eq!(
                        compiled.evaluate(input, strategy, budget, depth, &schemas),
                        data.evaluate_registered(input, strategy, budget, depth, &schemas),
                        "{input:?} {strategy:?} {budget} {depth}"
                    );
                    comparisons += 1;
                }
            }
        }
    }
    assert_eq!(comparisons, 11088);
}

#[test]
fn incompatible_range_in_all_must_still_charge_the_tail() {
    let mut data = rules("unknown");
    data.rules.truncate(1);
    data.rules[0].predicate = Predicate::All(vec![
        Predicate::LessThan {
            path: String::new(),
            value: V::Integer(0),
        },
        Predicate::Always,
    ]);
    let schemas = SchemaRegistry::default();
    let compiled = CompiledRuleSet::compile(data, &schemas).unwrap();
    for input in [V::Null, V::text("1"), V::List(vec![])] {
        assert_eq!(
            compiled.evaluate(&input, ConflictStrategy::FirstMatch, 2, 1, &schemas),
            Err(DecisionError::PredicateBudgetExceeded)
        );
    }
    assert!(compiled
        .evaluate(&V::Integer(1), ConflictStrategy::FirstMatch, 2, 1, &schemas)
        .is_ok());
}

#[test]
fn indexed_and_linear_agree_on_every_explanation_conflict_and_budget_boundary() {
    let policy = rules("1");
    let schemas = SchemaRegistry::default();
    let compiled = CompiledRuleSet::compile(policy.clone(), &schemas).unwrap();
    assert_eq!(compiled.indexed_paths(), 2);
    let mut inputs = vec![
        V::Null,
        V::Integer(1),
        object([("customer", V::Bool(false))]),
    ];
    inputs.extend(
        [
            V::Number(1.0),
            V::Integer(1),
            V::Number(0.0),
            V::Bool(false),
            V::Null,
            V::text("vip"),
            V::text("unknown"),
            V::List(vec![]),
        ]
        .into_iter()
        .map(rank),
    );
    use ConflictStrategy::*;
    for strategy in [
        HighestPriority,
        FirstMatch,
        MostSpecific,
        Collect,
        ErrorOnTie,
        DenyOverrides,
        PermitOverrides,
    ] {
        for input in &inputs {
            for nodes in 0..=17 {
                for depth in [0, 1, 2, 128] {
                    let linear =
                        policy.evaluate_registered(input, strategy, nodes, depth, &schemas);
                    assert_eq!(
                        compiled.evaluate(input, strategy, nodes, depth, &schemas),
                        linear,
                        "{input:?} {strategy:?} {nodes} {depth}"
                    );
                }
            }
        }
    }
}

fn example(version: &str) -> PolicyExample {
    PolicyExample {
        id: "eligible".into(),
        input: rank(V::Integer(1)),
        expected: DecisionResult {
            output: V::text("permit"),
            explanation: DecisionExplanation {
                matched: vec![RuleMatch {
                    rule_id: "r0".into(),
                    priority: 10,
                }],
                evaluated_rules: vec!["r0".into()],
                policy_version: version.into(),
            },
        },
    }
}

fn publish(
    registry: &DecisionPolicyRegistry,
    version: &str,
    status: PolicyStatus,
) -> RegisteredPolicy {
    registry
        .register_verified(
            rules(version),
            status,
            ConflictStrategy::FirstMatch,
            &SchemaRegistry::default(),
            &[example(version)],
        )
        .unwrap()
}

fn rollout(version: &str) -> PolicyRollout {
    PolicyRollout {
        policy_id: "risk".into(),
        version: version.into(),
        target: RolloutTarget::Allowlist([("shop".to_string(), "app".to_string())].into()),
        salt: "s".into(),
    }
}
fn select(registry: &DecisionPolicyRegistry, version: &str) -> PolicySelection {
    registry
        .select("risk", "shop", "app", &rollout(version))
        .unwrap()
}
fn admit(
    registry: &DecisionPolicyRegistry,
    selection: &PolicySelection,
) -> Result<VerifiedPolicy, DecisionError> {
    registry.admit_verified("shop", "app", &rollout(&selection.version), selection)
}

#[test]
fn rejected_publication_preserves_the_live_version_and_never_leaves_a_draft() {
    let registry = DecisionPolicyRegistry::production();
    let current = publish(&registry, "v1", PolicyStatus::Active);
    let schemas = SchemaRegistry::default();
    let valid = example("v2");
    let mut wrong = valid.clone();
    wrong
        .expected
        .explanation
        .evaluated_rules
        .push("extra".into());
    let mut output = valid.clone();
    output.expected.output = V::text("deny");
    for status in [
        PolicyStatus::Canary,
        PolicyStatus::Active,
        PolicyStatus::Draft,
        PolicyStatus::Retired,
    ] {
        assert!(registry.register(rules("v2"), status).is_err());
        for cases in [
            vec![],
            vec![wrong.clone()],
            vec![output.clone()],
            vec![valid.clone(), valid.clone()],
        ] {
            assert!(registry
                .register_verified(
                    rules("v2"),
                    status,
                    ConflictStrategy::FirstMatch,
                    &schemas,
                    &cases
                )
                .is_err());
        }
        assert!(registry.get("risk", "v2").is_none());
        assert!(registry.set_status("risk", "v2", status).is_err());
        assert!(registry.rollback("risk", "v2").is_err());
        assert_eq!(registry.active("risk").unwrap(), current);
    }
    assert_eq!(
        registry.register_verified(
            rules("v2"),
            PolicyStatus::Active,
            ConflictStrategy::ErrorOnTie,
            &schemas,
            &[valid]
        ),
        Err(DecisionError::Conflict(10))
    );
    assert_eq!(registry.active("risk").unwrap(), current);
}

#[test]
fn admission_pins_verified_strategy_schema_and_version() {
    let registry = DecisionPolicyRegistry::production();
    publish(&registry, "1", PolicyStatus::Active);
    let one = select(&registry, "1");
    let verified = admit(&registry, &one).unwrap();
    assert_eq!(verified.example_count(), 1);
    assert_eq!(verified.examples_digest().len(), 64);
    let executor = DecisionNodeExecutor::from_verified(&verified);
    let mut bad = one.clone();
    bad.digest.clear();
    assert!(admit(&registry, &bad).is_err());
    publish(&registry, "2", PolicyStatus::Canary);
    let two = select(&registry, "2");
    assert!(registry
        .admit_verified("other", "app", &rollout("2"), &two)
        .is_err());
    assert!(registry
        .admit_verified("shop", "other", &rollout("2"), &two)
        .is_err());
    let mut changed = rollout("2");
    changed.target = RolloutTarget::Percentage(0);
    assert!(registry
        .admit_verified("shop", "app", &changed, &two)
        .is_err());
    changed.target = RolloutTarget::Percentage(101);
    assert!(registry.select("risk", "shop", "app", &changed).is_err());
    assert!(admit(&registry, &two).is_ok());
    registry
        .set_status("risk", "2", PolicyStatus::Active)
        .unwrap();
    assert!(admit(&registry, &one).is_err());
    let case = example("1");
    assert_eq!(executor.evaluate(&case.input).unwrap(), case.expected);
    assert!(executor
        .with_strategy(ConflictStrategy::HighestPriority)
        .evaluate(&case.input)
        .is_err());
    registry.rollback("risk", "1").unwrap();
    assert_eq!(
        admit(&registry, &one).unwrap().examples_digest(),
        verified.examples_digest()
    );
    registry.set_kill_switch("risk", true).unwrap();
    assert!(admit(&registry, &one).is_err());
    assert_eq!(verified.evaluate(&case.input).unwrap(), case.expected);
}

#[test]
fn concurrent_publishers_cannot_replace_a_verified_version() {
    let registry = DecisionPolicyRegistry::production();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|i| {
            let r = registry.clone();
            let b = barrier.clone();
            std::thread::spawn(move || {
                let mut p = rules("1");
                p.default_output = V::Integer(i);
                b.wait();
                r.register_verified(
                    p,
                    PolicyStatus::Active,
                    ConflictStrategy::FirstMatch,
                    &SchemaRegistry::default(),
                    &[example("1")],
                )
            })
        })
        .collect();
    let winners: Vec<_> = handles
        .into_iter()
        .filter_map(|h| h.join().unwrap().ok())
        .collect();
    assert_eq!(winners.len(), 1);
    assert_eq!(registry.active("risk").unwrap(), winners[0]);
    assert_eq!(
        admit(&registry, &select(&registry, "1"))
            .unwrap()
            .compiled()
            .digest(),
        winners[0].digest
    );
}

#[test]
fn invalid_cold_predicates_fail_before_any_example_runs() {
    let deep = (0..129).fold(Predicate::Always, |p, _| Predicate::Not(Box::new(p)));
    for bad in [
        deep,
        Predicate::All(vec![Predicate::Always; 4096]),
        Predicate::Length {
            path: "a".into(),
            min: Some(2),
            max: Some(1),
        },
        Predicate::Equals {
            path: "a".into(),
            value: V::Number(f64::NAN),
        },
    ] {
        let mut policy = rules("1");
        policy.rules[7].predicate = bad;
        assert!(CompiledRuleSet::compile(policy, &SchemaRegistry::default()).is_err());
    }
}
