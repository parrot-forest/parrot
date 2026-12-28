//! Verified publication keeps the schema snapshot, evaluator and sample evidence together.
use super::*;

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyExample {
    pub id: String,
    pub input: OrchestrationValue,
    pub expected: DecisionResult,
}

#[derive(Clone)]
pub struct VerifiedPolicy {
    compiled: CompiledRuleSet,
    schemas: Arc<SchemaRegistry>,
    strategy: ConflictStrategy,
    examples_digest: String,
    example_count: usize,
}

impl VerifiedPolicy {
    pub fn compiled(&self) -> &CompiledRuleSet {
        &self.compiled
    }
    pub fn schemas(&self) -> &Arc<SchemaRegistry> {
        &self.schemas
    }
    pub fn strategy(&self) -> ConflictStrategy {
        self.strategy
    }
    pub fn examples_digest(&self) -> &str {
        &self.examples_digest
    }
    pub fn example_count(&self) -> usize {
        self.example_count
    }
    pub fn evaluate(&self, input: &OrchestrationValue) -> Result<DecisionResult, DecisionError> {
        self.compiled
            .evaluate(input, self.strategy, 4096, 128, &self.schemas)
    }
}

pub(super) struct PolicyEntry {
    pub(super) registration: RegisteredPolicy,
    pub(super) verified: Option<VerifiedPolicy>,
}

impl DecisionPolicyRegistry {
    /// Reject unverified versions in every state, including Draft and Retired.
    pub fn production() -> Self {
        Self {
            require_examples: true,
            ..Self::default()
        }
    }

    /// Run examples outside the registry lock. Neither the version nor a
    /// transition of the current active version is visible on failure.
    pub fn register_verified(
        &self,
        rules: RuleSet,
        status: PolicyStatus,
        strategy: ConflictStrategy,
        schemas: &SchemaRegistry,
        examples: &[PolicyExample],
    ) -> Result<RegisteredPolicy, DecisionError> {
        if examples.is_empty() || examples.len() > 4096 {
            return Err(DecisionError::PolicyConflict(
                "expected 1..=4096 policy examples".into(),
            ));
        }
        let compiled = CompiledRuleSet::compile(rules, schemas)?;
        let mut seen = std::collections::BTreeSet::new();
        for (index, example) in examples.iter().enumerate() {
            if example.id.trim().is_empty() || !seen.insert(&example.id) {
                return Err(DecisionError::PolicyConflict(format!(
                    "invalid example id at index {index}"
                )));
            }
            let reference = compiled.rules().evaluate_registered(
                &example.input,
                strategy,
                4096,
                128,
                schemas,
            )?;
            let result = compiled.evaluate(&example.input, strategy, 4096, 128, schemas)?;
            if result != reference || result != example.expected {
                return Err(DecisionError::PolicyConflict(format!(
                    "policy example {index} mismatch"
                )));
            }
        }
        let examples_digest = canonical_digest(&(
            "decision-examples-v1",
            compiled.digest(),
            strategy,
            examples,
        ))?;
        let registration = RegisteredPolicy {
            rules: compiled.rules().as_ref().clone(),
            status,
            digest: compiled.digest().into(),
        };
        let verified = VerifiedPolicy {
            compiled,
            schemas: Arc::new(schemas.clone()),
            strategy,
            examples_digest,
            example_count: examples.len(),
        };
        self.publish(registration, Some(verified))
    }

    /// Admit new work only while the selected immutable version remains eligible.
    /// Running nodes retain their own verified snapshot across a rollout.
    pub fn admit_verified(
        &self,
        tenant: &str,
        application: &str,
        rollout: &PolicyRollout,
        selection: &PolicySelection,
    ) -> Result<VerifiedPolicy, DecisionError> {
        if &self.select(&selection.policy_id, tenant, application, rollout)? != selection {
            return Err(DecisionError::PolicyConflict(
                "selection differs from rollout".into(),
            ));
        }
        let switches = self
            .kill_switches
            .read()
            .map_err(|_| DecisionError::PolicyConflict("registry lock poisoned".into()))?;
        let policies = self
            .policies
            .read()
            .map_err(|_| DecisionError::PolicyConflict("registry lock poisoned".into()))?;
        let entry = policies
            .get(&(selection.policy_id.clone(), selection.version.clone()))
            .ok_or_else(|| DecisionError::PolicyNotFound(selection.policy_id.clone()))?;
        if switches.contains(&selection.policy_id)
            || entry.registration.digest != selection.digest
            || !matches!(
                entry.registration.status,
                PolicyStatus::Canary | PolicyStatus::Active
            )
        {
            return Err(DecisionError::PolicyConflict(
                "inactive or mismatched selection".into(),
            ));
        }
        entry
            .verified
            .clone()
            .ok_or_else(|| DecisionError::PolicyConflict("missing policy evidence".into()))
    }
}
