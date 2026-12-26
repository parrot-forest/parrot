use parrot_decision_core::{
    ActionProposal, ActionRisk, ConflictStrategy, DecisionOutcome, DefaultInputAdapter,
    FactSnapshot, GovernanceDecision, GovernancePolicy, InputAdaptationContext, Predicate, Rule,
    RuleSet, SchemaChecker, TemporalRule, TemporalState,
};
use parrot_decision_runtime::DecisionNodeExecutor;
use parrot_orchestration_core::{OrchestrationValue, SchemaDescriptor, SchemaKind, SchemaSource};
use std::collections::BTreeMap;

fn any_schema(id: &str) -> SchemaDescriptor {
    SchemaDescriptor {
        id: id.into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    }
}

#[test]
fn decision_components_compose_with_snapshot_cache_temporal_and_governance() {
    let rules = RuleSet {
        id: "risk-policy".into(),
        version: "v4".into(),
        input_schema: any_schema("risk-input"),
        output_schema: any_schema("risk-output"),
        rules: vec![Rule {
            id: "high-risk".into(),
            priority: 10,
            predicate: Predicate::GreaterThan {
                path: "score".into(),
                value: OrchestrationValue::Integer(80),
            },
            output: OrchestrationValue::text("review"),
        }],
        default_output: OrchestrationValue::text("allow"),
    };
    let executor = DecisionNodeExecutor::new(rules).unwrap();
    let raw = OrchestrationValue::Map(BTreeMap::from([(
        "score".into(),
        OrchestrationValue::Integer(95),
    )]));
    let input = executor
        .adapt_input(
            &DefaultInputAdapter,
            raw,
            InputAdaptationContext {
                tenant_id: "tenant-a".into(),
                source: "scenario".into(),
                request_id: "run-1".into(),
                logical_time: 100,
            },
        )
        .unwrap();
    let snapshot = FactSnapshot::new(
        "snapshot-1",
        "tenant-a",
        7,
        100,
        BTreeMap::from([("device_trust".into(), OrchestrationValue::Integer(2))]),
        BTreeMap::from([("device_trust".into(), "device-service@v3".into())]),
    )
    .unwrap();
    let cache = parrot_decision_core::InMemoryDecisionCache::default();
    let first = executor.evaluate_cached(&input, Some(&snapshot), &cache, 100, 500);
    let second = executor.evaluate_cached(&input, Some(&snapshot), &cache, 101, 500);
    assert_eq!(first, second);
    assert!(matches!(first, DecisionOutcome::Decided { .. }));

    let checker = SchemaChecker::new(any_schema("input"), any_schema("output"));
    checker.check_input(&input.value).unwrap();
    let mut temporal = TemporalState::default();
    let cooldown = TemporalRule {
        valid_from: Some(100),
        valid_until: Some(1_000),
        cooldown_ms: Some(50),
        max_count: Some(2),
    };
    assert!(cooldown.apply(&mut temporal, 100).unwrap());
    assert!(!cooldown.apply(&mut temporal, 101).unwrap());

    let action = ActionProposal {
        action_id: "risk-review".into(),
        kind: "human.review".into(),
        arguments: input.value.clone(),
        risk: ActionRisk::High,
        requires_approval: false,
        idempotency_key: "run-1:risk-review".into(),
    };
    assert!(matches!(
        (GovernancePolicy {
            high_risk_requires_approval: true,
            allowed_action_kinds: vec!["human.review".into()],
        })
        .authorize(&action),
        GovernanceDecision::RequireApproval { .. }
    ));
    assert_eq!(executor.strategy(), ConflictStrategy::HighestPriority);
}
