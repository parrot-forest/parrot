use parrot_decision_core::{
    ConflictStrategy, DecisionExperiment, DecisionHistorySample, DecisionInputAdapter,
    DefaultInputAdapter, ExperimentArm, ExperimentSample, FactSnapshot, InputAdaptationContext,
    Predicate, Rule, RuleSet,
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

fn experiment(left: u32, right: u32) -> DecisionExperiment {
    DecisionExperiment {
        id: "choice".into(),
        salt: "v1".into(),
        arms: [("left", left), ("right", right)]
            .into_iter()
            .map(|(name, weight)| ExperimentArm {
                id: name.into(),
                policy_id: name.into(),
                policy_version: "1".into(),
                weight,
            })
            .collect(),
    }
}

#[test]
fn explicit_draw_observes_exact_half_open_intervals_and_survives_serialization() {
    let schemas = SchemaRegistry::default();
    let history = sample(&baseline());
    let distribution = experiment(1, 1);
    let half = 1_u64 << 63;
    for (draw, expected) in [(0, 0), (half - 1, 0), (half, 1), (u64::MAX, 1)] {
        let sampled = distribution
            .sample(
                1,
                draw,
                history.input.clone(),
                history.facts.clone(),
                &schemas,
            )
            .unwrap();
        let record: ExperimentSample =
            serde_json::from_slice(&serde_json::to_vec(&sampled).unwrap()).unwrap();
        assert_eq!(sampled, record);
        assert_eq!(record.interval, expected..expected + 1);
        assert_eq!(
            record
                .replay("tenant", &distribution, 1, &schemas)
                .unwrap()
                .bucket,
            expected
        );
    }
    let wide = experiment(u32::MAX - 1, 1);
    let last = wide
        .sample(3, u64::MAX, history.input, history.facts, &schemas)
        .unwrap();
    assert_eq!(last.interval, u32::MAX - 1..u32::MAX);
}

#[test]
fn historical_comparison_preserves_draw_and_rejects_invalid_provenance() {
    let schemas = SchemaRegistry::default();
    let history = sample(&baseline());
    let old = experiment(1, 1);
    let new = experiment(3, 1);
    let record = old
        .sample(1, 1_u64 << 63, history.input, history.facts, &schemas)
        .unwrap();
    let changed = record.compare("tenant", &old, &new, 2, &schemas).unwrap();
    assert_eq!(record.selection.arm_id, "right");
    assert_eq!(changed.selection.arm_id, "left");
    assert_eq!(changed.selection.bucket, 2);
    assert_eq!(changed.draw, record.draw);
    assert_eq!(changed.facts, record.facts);
    assert_eq!(changed.input, record.input);
    assert!(changed.replay("tenant", &new, 2, &schemas).is_ok());
    assert!(record.replay("different", &old, 1, &schemas).is_err());
    assert!(record.replay("tenant", &old, 2, &schemas).is_err());
    assert!(record.replay("tenant", &new, 1, &schemas).is_err());
    assert!(record.compare("tenant", &old, &new, 1, &schemas).is_err());
    let mut other = new.clone();
    other.id.push('x');
    assert!(record.compare("tenant", &old, &other, 2, &schemas).is_err());
    let mut corrupt = record.clone();
    corrupt.draw += 1;
    assert!(corrupt.compare("tenant", &old, &new, 2, &schemas).is_err());
    let mut corrupt = record.clone();
    corrupt.interval.start = 0;
    assert!(corrupt.replay("tenant", &old, 1, &schemas).is_err());
    let mut corrupt = record.clone();
    corrupt.selection.policy_version = "2".into();
    assert!(corrupt.replay("tenant", &old, 1, &schemas).is_err());
    for (tenant, time) in [("tenant", 21), ("other", 19)] {
        let facts = FactSnapshot::new("f", tenant, 3, time, Default::default(), Default::default())
            .unwrap();
        assert!(old
            .sample(1, 0, record.input.clone(), Some(facts), &schemas)
            .is_err());
    }
    for invalid in [experiment(0, 1), experiment(u32::MAX, 1)] {
        assert!(invalid
            .sample(1, 0, record.input.clone(), None, &schemas)
            .is_err());
    }
    assert!(old.sample(0, 0, record.input, None, &schemas).is_err());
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
