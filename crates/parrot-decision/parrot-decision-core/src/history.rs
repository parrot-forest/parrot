//! Offline replay of already materialized decision inputs. No live fact
//! source, tool runner or action dispatcher participates in this path.
use super::*;

/// One stateless weighted choice with frozen input and provenance. Store in a
/// trusted history store. This record includes the unredacted decision input.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentSample {
    pub distribution_version: u64,
    pub distribution_digest: String,
    pub input: DecisionInput,
    pub facts: Option<FactSnapshot>,
    pub draw: u64,
    pub interval: std::ops::Range<u32>,
    pub selection: ExperimentSelection,
    pub digest: String,
}

impl DecisionExperiment {
    /// Map the caller's uniform 64-bit draw to a half-open weight interval.
    /// Keeping the original draw permits comparing different weight totals.
    pub fn sample(
        &self,
        distribution_version: u64,
        draw: u64,
        input: DecisionInput,
        facts: Option<FactSnapshot>,
        schemas: &SchemaRegistry,
    ) -> Result<ExperimentSample, DecisionError> {
        if distribution_version == 0 {
            return Err(DecisionError::InvalidInput(
                "missing distribution version".into(),
            ));
        }
        self.validate()?;
        input.validate_registered(&input.schema, schemas)?;
        validate_frozen_facts(&input, facts.as_ref())?;
        // validate() has already checked the non-zero u32 sum. Multiplying
        // before scaling avoids rounding near a boundary or at u64::MAX.
        let total = self.arms.iter().map(|a| a.weight).sum::<u32>();
        let bucket = ((u128::from(draw) * u128::from(total)) >> 64) as u32;
        let (selection, interval) = self.select_bucket(bucket, total)?;
        let distribution_digest = canonical_digest(&(distribution_version, self))?;
        let digest = canonical_digest(&(
            "parrot.decision.experiment.v1",
            &distribution_digest,
            &input.context,
            &input.schema,
            &input.digest,
            facts.as_ref().map(|f| &f.digest),
            draw,
            &interval,
            &selection,
        ))?;
        Ok(ExperimentSample {
            distribution_version,
            distribution_digest,
            input,
            facts,
            draw,
            interval,
            selection,
            digest,
        })
    }
}

impl ExperimentSample {
    /// Check against the caller's pinned distribution and tenant, without
    /// calling a sampler, fact source or policy execution backend.
    pub fn replay(
        &self,
        tenant: &str,
        baseline: &DecisionExperiment,
        version: u64,
        schemas: &SchemaRegistry,
    ) -> Result<&ExperimentSelection, DecisionError> {
        if tenant != self.input.context.tenant_id || self.distribution_version != version {
            return Err(DecisionError::ReplayMismatch);
        }
        let expected = baseline.sample(
            version,
            self.draw,
            self.input.clone(),
            self.facts.clone(),
            schemas,
        )?;
        if expected != *self {
            return Err(DecisionError::ReplayMismatch);
        }
        Ok(&self.selection)
    }

    /// Re-evaluate a verified observation under a newer distribution with
    /// the same experiment identity. Neither selected policy is executed.
    pub fn compare(
        &self,
        tenant: &str,
        baseline: &DecisionExperiment,
        candidate: &DecisionExperiment,
        candidate_version: u64,
        schemas: &SchemaRegistry,
    ) -> Result<Self, DecisionError> {
        self.replay(tenant, baseline, self.distribution_version, schemas)?;
        if baseline.id != candidate.id || candidate_version <= self.distribution_version {
            return Err(DecisionError::ReplayMismatch);
        }
        candidate.sample(
            candidate_version,
            self.draw,
            self.input.clone(),
            self.facts.clone(),
            schemas,
        )
    }
}

fn validate_frozen_facts(
    input: &DecisionInput,
    facts: Option<&FactSnapshot>,
) -> Result<(), DecisionError> {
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
        validate_frozen_facts(input, facts)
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
