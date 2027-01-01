//! Offline replay of already materialized decision inputs. No live fact
//! source, tool runner or action dispatcher participates in this path.
use super::*;

/// Keep samples in the same trusted storage as other unredacted decision
/// records. The digest detects inconsistent records, not the writer's identity.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionHistorySample {
    pub input: DecisionInput,
    pub facts: Option<FactSnapshot>,
    pub strategy: ConflictStrategy,
    pub policy_digest: String,
    pub expected: DecisionResult,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HistoricalChange {
    pub sample_digest: String,
    pub output_changed: bool,
    pub matches_changed: bool,
    pub evaluation_order_changed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionHistoryDiff {
    pub rules: DecisionDiff,
    pub baseline_digest: String,
    pub candidate_digest: String,
    pub declaration_order_changed: bool,
    pub samples: Vec<HistoricalChange>,
}

impl DecisionHistorySample {
    /// The input must already include any features derived from the snapshot.
    /// Facts are frozen provenance and are never fetched again during replay.
    pub fn capture(
        policy: &RuleSet,
        input: DecisionInput,
        facts: Option<FactSnapshot>,
        strategy: ConflictStrategy,
        schemas: &SchemaRegistry,
    ) -> Result<Self, DecisionError> {
        Self::validate_input(policy, &input, facts.as_ref(), schemas)?;
        let mut sample = Self {
            policy_digest: policy.canonical_digest_with_registry(schemas)?,
            expected: policy.evaluate_registered(&input.value, strategy, 4096, 128, schemas)?,
            input,
            facts,
            strategy,
            digest: String::new(),
        };
        sample.digest = sample.binding()?;
        Ok(sample)
    }

    fn validate_input(
        rules: &RuleSet,
        input: &DecisionInput,
        facts: Option<&FactSnapshot>,
        schemas: &SchemaRegistry,
    ) -> Result<(), DecisionError> {
        input.validate_registered(&rules.input_schema, schemas)?;
        if let Some(snapshot) = facts {
            snapshot.validate()?;
            if snapshot.tenant_id != input.context.tenant_id
                || snapshot.logical_time > input.context.logical_time
            {
                return Err(DecisionError::ReplayMismatch);
            }
        }
        Ok(())
    }

    fn binding(&self) -> Result<String, DecisionError> {
        canonical_digest(&(
            "parrot.decision.history.v1",
            &self.input.context,
            &self.input.schema,
            &self.input.digest,
            self.facts.as_ref().map(|f| &f.digest),
            self.strategy,
            &self.policy_digest,
            &self.expected,
        ))
    }
}

impl RuleSet {
    /// Compare a bounded historical cohort in input order. A failed baseline
    /// replay invalidates the report rather than silently excluding a sample.
    pub fn diff_history(
        &self,
        candidate: &Self,
        tenant: &str,
        history: &[DecisionHistorySample],
        schemas: &SchemaRegistry,
    ) -> Result<DecisionHistoryDiff, DecisionError> {
        if tenant.trim().is_empty() || !(1..=4096).contains(&history.len()) {
            return Err(DecisionError::InvalidInput(
                "expected tenant and 1..=4096 historical samples".into(),
            ));
        }
        let rules = self.diff_with_registry(candidate, schemas)?;
        let baseline_digest = self.canonical_digest_with_registry(schemas)?;
        let candidate_digest = candidate.canonical_digest_with_registry(schemas)?;
        if self.version == candidate.version && baseline_digest != candidate_digest {
            return Err(DecisionError::ReplayMismatch);
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut samples = Vec::with_capacity(history.len());
        for sample in history {
            if sample.input.context.tenant_id != tenant
                || sample.policy_digest != baseline_digest
                || !seen.insert(&sample.digest)
                || sample.binding()? != sample.digest
            {
                return Err(DecisionError::ReplayMismatch);
            }
            DecisionHistorySample::validate_input(
                self,
                &sample.input,
                sample.facts.as_ref(),
                schemas,
            )?;
            let old =
                self.evaluate_registered(&sample.input.value, sample.strategy, 4096, 128, schemas)?;
            if old != sample.expected {
                return Err(DecisionError::ReplayMismatch);
            }
            let new = candidate.evaluate_registered(
                &sample.input.value,
                sample.strategy,
                4096,
                128,
                schemas,
            )?;
            samples.push(HistoricalChange {
                sample_digest: sample.digest.clone(),
                output_changed: old.output != new.output,
                matches_changed: old.explanation.matched != new.explanation.matched,
                evaluation_order_changed: old.explanation.evaluated_rules
                    != new.explanation.evaluated_rules,
            });
        }
        let declaration_order_changed = self
            .rules
            .iter()
            .map(|r| &r.id)
            .filter(|id| rules.removed_rules.binary_search(id).is_err())
            .ne(candidate
                .rules
                .iter()
                .map(|r| &r.id)
                .filter(|id| rules.added_rules.binary_search(id).is_err()));
        Ok(DecisionHistoryDiff {
            rules,
            baseline_digest,
            candidate_digest,
            declaration_order_changed,
            samples,
        })
    }
}
