use parrot_decision_core::{
    ConflictStrategy, DecisionHistorySample, DecisionInputAdapter, DefaultInputAdapter,
    FactSnapshot, InputAdaptationContext, Predicate, Rule, RuleSet,
};
use parrot_orchestration_core::{OrchestrationValue as V, SchemaDescriptor, SchemaRegistry};

fn baseline() -> RuleSet {
    RuleSet {
        id: "review".into(),
        version: "1".into(),
        input_schema: SchemaDescriptor::any("input").unwrap(),
        output_schema: SchemaDescriptor::any("output").unwrap(),
        rules: ["one", "two"]
            .into_iter()
            .map(|id| Rule {
                id: id.into(),
                priority: 0,
                predicate: Predicate::Always,
                output: V::text(id),
            })
            .collect(),
        default_output: V::Null,
    }
}

fn sample(rules: &RuleSet) -> DecisionHistorySample {
    let input = DefaultInputAdapter
        .adapt(
            V::text("private-value"),
            rules.input_schema.clone(),
            InputAdaptationContext {
                tenant_id: "tenant".into(),
                source: "test".into(),
                request_id: "private-id".into(),
                logical_time: 20,
            },
        )
        .unwrap();
    let facts =
        FactSnapshot::new("f", "tenant", 3, 19, Default::default(), Default::default()).unwrap();
    DecisionHistorySample::capture(
        rules,
        input,
        Some(facts),
        ConflictStrategy::FirstMatch,
        &SchemaRegistry::default(),
    )
    .unwrap()
}

#[test]
fn historical_first_match_replays_after_serialization_without_disclosing_input() {
    let old = baseline();
    let mut new = old.clone();
    new.version = "2".into();
    new.rules.reverse();
    let schemas = SchemaRegistry::default();
    let encoded = serde_json::to_vec(&vec![sample(&old)]).unwrap();
    let samples: Vec<DecisionHistorySample> = serde_json::from_slice(&encoded).unwrap();
    let report = old
        .diff_history(&new, "tenant", &samples, &schemas)
        .unwrap();
    assert!(report.declaration_order_changed);
    assert!(report.rules.changed_rules.is_empty());
    assert!(report.samples[0].evaluation_order_changed);
    assert!(report.samples[0].output_changed);
    assert!(report.samples[0].matches_changed);
    assert_eq!(
        report,
        old.diff_history(&new, "tenant", &samples, &schemas)
            .unwrap()
    );
    assert!(!serde_json::to_string(&report).unwrap().contains("private-"));
    new.rules.pop();
    let diff = old.diff(&new).unwrap();
    assert_eq!(diff.removed_rules, ["one"]);
    assert!(diff.changed_rules.is_empty());
    new.rules[0].output = V::text("one");
    let same = old
        .diff_history(&new, "tenant", &samples, &schemas)
        .unwrap();
    assert!(!same.samples[0].output_changed);
    assert!(!same.declaration_order_changed);
    assert!(same.samples[0].matches_changed);
}

#[test]
fn invalid_history_is_rejected_as_a_whole() {
    let old = baseline();
    let sample = sample(&old);
    let schemas = SchemaRegistry::default();
    let verify = |s: &[DecisionHistorySample]| old.diff_history(&old, "tenant", s, &schemas);
    assert!(verify(&[]).is_err());
    assert!(verify(&[sample.clone(), sample.clone()]).is_err());
    assert!(old
        .diff_history(&old, "other", std::slice::from_ref(&sample), &schemas)
        .is_err());
    let mut changed = old.clone();
    changed.rules.reverse();
    assert!(old
        .diff_history(&changed, "tenant", std::slice::from_ref(&sample), &schemas)
        .is_err());
    let mut corrupt = sample.clone();
    corrupt.input.context.logical_time += 1;
    assert!(verify(&[corrupt]).is_err());
    let mut corrupt = sample.clone();
    corrupt.facts.as_mut().unwrap().version += 1;
    assert!(verify(&[corrupt]).is_err());
    let mut corrupt = sample.clone();
    corrupt.expected.output = V::Null;
    assert!(verify(&[corrupt]).is_err());
    let mut corrupt = sample.clone();
    corrupt.input.value = V::Null;
    assert!(verify(&[corrupt]).is_err());
    for (tenant, clock) in [("other", 18), ("tenant", 21)] {
        let facts = FactSnapshot::new(
            "f",
            tenant,
            3,
            clock,
            Default::default(),
            Default::default(),
        )
        .unwrap();
        assert!(DecisionHistorySample::capture(
            &old,
            sample.input.clone(),
            Some(facts),
            sample.strategy,
            &schemas
        )
        .is_err());
    }
}
