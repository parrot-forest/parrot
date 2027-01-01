//! Deterministic decision contracts built on the orchestration value model.

use parrot_orchestration_core::{
    BudgetSnapshot, OrchestrationValue, SchemaDescriptor, SchemaRegistry,
};
use serde::de::DeserializeOwned;
use sha2::Digest;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;
mod compiled;
mod expression;
mod history;
pub use expression::{Arithmetic, Comparison, DateExpr, NumericExpr};
pub use history::{DecisionHistoryDiff, DecisionHistorySample, ExperimentSample, HistoricalChange};
mod publication;
pub use compiled::CompiledRuleSet;
use publication::PolicyEntry;
pub use publication::{PolicyExample, VerifiedPolicy};

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Predicate {
    Always,
    Equals {
        path: String,
        value: OrchestrationValue,
    },
    LessThan {
        path: String,
        value: OrchestrationValue,
    },
    GreaterThan {
        path: String,
        value: OrchestrationValue,
    },
    Exists {
        path: String,
    },
    In {
        path: String,
        values: Vec<OrchestrationValue>,
    },
    Contains {
        path: String,
        value: OrchestrationValue,
    },
    StartsWith {
        path: String,
        prefix: String,
    },
    Length {
        path: String,
        min: Option<u64>,
        max: Option<u64>,
    },
    Numeric {
        left: NumericExpr,
        op: Comparison,
        right: NumericExpr,
    },
    Date {
        left: DateExpr,
        op: Comparison,
        right: DateExpr,
    },
    /// Half-open interval [start, end). All time comes from the recorded input or policy.
    DateWindow {
        value: DateExpr,
        start: DateExpr,
        end: DateExpr,
    },
    /// Evaluate another predicate in this version, without copying its output.
    RuleRef {
        rule_id: String,
    },
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Rule {
    pub id: String,
    pub priority: i32,
    pub predicate: Predicate,
    pub output: OrchestrationValue,
}

/// A declarative decision table. Each row maps the ordered column paths to
/// exact input values and lowers to the same deterministic RuleSet contract as
/// hand-written predicates.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionTable {
    pub id: String,
    pub version: String,
    pub input_schema: SchemaDescriptor,
    pub output_schema: SchemaDescriptor,
    pub columns: Vec<String>,
    pub rows: Vec<DecisionTableRow>,
    pub default_output: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionTableRow {
    pub id: String,
    pub priority: i32,
    pub values: Vec<OrchestrationValue>,
    pub output: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RuleSet {
    pub id: String,
    pub version: String,
    pub input_schema: SchemaDescriptor,
    pub output_schema: SchemaDescriptor,
    pub rules: Vec<Rule>,
    pub default_output: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RuleMatch {
    pub rule_id: String,
    pub priority: i32,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionExplanation {
    pub matched: Vec<RuleMatch>,
    pub evaluated_rules: Vec<String>,
    pub policy_version: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionResult {
    pub output: OrchestrationValue,
    pub explanation: DecisionExplanation,
}

/// Read-only comparison of a primary and candidate policy evaluation.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ShadowEvaluation {
    pub primary_policy_id: String,
    pub primary_policy_version: String,
    pub candidate_policy_id: String,
    pub candidate_policy_version: String,
    pub primary: DecisionResult,
    pub candidate: DecisionResult,
    pub output_equal: bool,
    pub matched_rules_equal: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionRecord {
    pub policy_id: String,
    pub policy_version: String,
    pub input: OrchestrationValue,
    pub result: DecisionResult,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionDiff {
    pub policy_id: String,
    pub from_version: String,
    pub to_version: String,
    pub added_rules: Vec<String>,
    pub removed_rules: Vec<String>,
    pub changed_rules: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionAuditRecord {
    pub tenant_id: String,
    pub trace_id: String,
    pub policy_id: String,
    pub policy_version: String,
    pub policy_digest: String,
    pub input_digest: String,
    pub snapshot_digest: Option<String>,
    pub output_digest: String,
    pub redacted_fields: Vec<String>,
    pub logical_time: u64,
}

impl DecisionAuditRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn from_evaluation(
        tenant_id: impl Into<String>,
        trace_id: impl Into<String>,
        input: &DecisionInput,
        snapshot: Option<&FactSnapshot>,
        rules: &RuleSet,
        output: &OrchestrationValue,
        logical_time: u64,
        redaction: &RedactionPolicy,
    ) -> Result<Self, DecisionError> {
        Self::from_evaluation_with_registry(
            tenant_id,
            trace_id,
            input,
            snapshot,
            rules,
            output,
            logical_time,
            redaction,
            &SchemaRegistry::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_evaluation_with_registry(
        tenant_id: impl Into<String>,
        trace_id: impl Into<String>,
        input: &DecisionInput,
        snapshot: Option<&FactSnapshot>,
        rules: &RuleSet,
        output: &OrchestrationValue,
        logical_time: u64,
        redaction: &RedactionPolicy,
        schemas: &SchemaRegistry,
    ) -> Result<Self, DecisionError> {
        input.validate_registered(&rules.input_schema, schemas)?;
        schemas
            .validate(&rules.output_schema, output)
            .map_err(|e| DecisionError::InvalidOutput(e.to_string()))?;
        let (redacted_output, redacted_fields) = redaction.redact(output);
        Ok(Self {
            tenant_id: tenant_id.into(),
            trace_id: trace_id.into(),
            policy_id: rules.id.clone(),
            policy_version: rules.version.clone(),
            policy_digest: rules.canonical_digest_with_registry(schemas)?,
            input_digest: input.digest.clone(),
            snapshot_digest: snapshot.map(|snapshot| snapshot.digest.clone()),
            output_digest: canonical_value_digest(&redacted_output)?,
            redacted_fields,
            logical_time,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RedactionPolicy {
    pub fields: Vec<String>,
    pub replacement: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemaChecker {
    pub input: SchemaDescriptor,
    pub output: SchemaDescriptor,
    pub action_arguments: Option<SchemaDescriptor>,
}

impl SchemaChecker {
    pub fn new(input: SchemaDescriptor, output: SchemaDescriptor) -> Self {
        Self {
            input,
            output,
            action_arguments: None,
        }
    }

    pub fn with_action_arguments(mut self, schema: SchemaDescriptor) -> Self {
        self.action_arguments = Some(schema);
        self
    }

    pub fn check_input(&self, value: &OrchestrationValue) -> Result<(), DecisionError> {
        self.check_input_registered(value, &SchemaRegistry::default())
    }
    pub fn check_input_registered(
        &self,
        value: &OrchestrationValue,
        schemas: &SchemaRegistry,
    ) -> Result<(), DecisionError> {
        schemas
            .validate(&self.input, value)
            .map_err(|error| DecisionError::InvalidInput(error.to_string()))
    }

    pub fn check_output(&self, value: &OrchestrationValue) -> Result<(), DecisionError> {
        self.check_output_registered(value, &SchemaRegistry::default())
    }
    pub fn check_output_registered(
        &self,
        value: &OrchestrationValue,
        schemas: &SchemaRegistry,
    ) -> Result<(), DecisionError> {
        schemas
            .validate(&self.output, value)
            .map_err(|error| DecisionError::InvalidOutput(error.to_string()))
    }

    pub fn check_action(&self, value: &OrchestrationValue) -> Result<(), DecisionError> {
        self.check_action_registered(value, &SchemaRegistry::default())
    }
    pub fn check_action_registered(
        &self,
        value: &OrchestrationValue,
        schemas: &SchemaRegistry,
    ) -> Result<(), DecisionError> {
        let schema = self.action_arguments.as_ref().ok_or_else(|| {
            DecisionError::InvalidOutput("action schema is not configured".into())
        })?;
        schemas
            .validate(schema, value)
            .map_err(|error| DecisionError::InvalidOutput(error.to_string()))
    }
}

impl Default for RedactionPolicy {
    fn default() -> Self {
        Self {
            fields: Vec::new(),
            replacement: "[REDACTED]".into(),
        }
    }
}

impl RedactionPolicy {
    pub fn redact(&self, value: &OrchestrationValue) -> (OrchestrationValue, Vec<String>) {
        let fields = self
            .fields
            .iter()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>();
        redact_value(value, "", &fields, &self.replacement)
    }
}

/// Stable metadata supplied by an application boundary before evaluation.
/// The adapter never invents tenant or source identity, which keeps replay and
/// audit records attributable to the original ingress.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InputAdaptationContext {
    pub tenant_id: String,
    pub source: String,
    pub request_id: String,
    pub logical_time: u64,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionInput {
    pub value: OrchestrationValue,
    pub schema: SchemaDescriptor,
    pub context: InputAdaptationContext,
    pub digest: String,
}

impl DecisionInput {
    /// Versioned cache domain, independent of the input digest used for audit.
    pub fn evaluation_digest(
        &self,
        policy_digest: &str,
        strategy: ConflictStrategy,
    ) -> Result<String, DecisionError> {
        canonical_digest(&(
            "parrot.decision.cache.v3",
            policy_digest,
            strategy,
            &self.digest,
        ))
    }

    /// Recheck the ingress binding before trusting a deserialized cache key.
    pub fn validate_for(&self, schema: &SchemaDescriptor) -> Result<(), DecisionError> {
        self.validate_registered(schema, &SchemaRegistry::default())
    }

    pub fn validate_registered(
        &self,
        schema: &SchemaDescriptor,
        schemas: &SchemaRegistry,
    ) -> Result<(), DecisionError> {
        if &self.schema != schema
            || self.context.tenant_id.trim().is_empty()
            || self.context.source.trim().is_empty()
            || self.context.request_id.trim().is_empty()
            || self.digest != canonical_value_digest(&self.value)?
        {
            return Err(DecisionError::InvalidInput(
                "invalid decision input binding".into(),
            ));
        }
        schemas
            .validate(schema, &self.value)
            .map_err(|error| DecisionError::InvalidInput(error.to_string()))
    }
}

pub trait DecisionInputAdapter: Send + Sync {
    fn adapt_registered(
        &self,
        value: OrchestrationValue,
        schema: SchemaDescriptor,
        context: InputAdaptationContext,
        schemas: &SchemaRegistry,
    ) -> Result<DecisionInput, DecisionError> {
        let input = self.adapt(value, schema.clone(), context)?;
        input.validate_registered(&schema, schemas)?;
        Ok(input)
    }

    fn adapt(
        &self,
        value: OrchestrationValue,
        schema: SchemaDescriptor,
        context: InputAdaptationContext,
    ) -> Result<DecisionInput, DecisionError>;
}

/// The default adapter performs only schema checking and canonical digesting.
/// Provider-specific decoding belongs in an application adapter that calls
/// this boundary, so the Decision core remains provider neutral.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultInputAdapter;

impl DecisionInputAdapter for DefaultInputAdapter {
    fn adapt(
        &self,
        value: OrchestrationValue,
        schema: SchemaDescriptor,
        context: InputAdaptationContext,
    ) -> Result<DecisionInput, DecisionError> {
        self.adapt_registered(value, schema, context, &SchemaRegistry::default())
    }

    fn adapt_registered(
        &self,
        value: OrchestrationValue,
        schema: SchemaDescriptor,
        context: InputAdaptationContext,
        schemas: &SchemaRegistry,
    ) -> Result<DecisionInput, DecisionError> {
        if context.tenant_id.trim().is_empty()
            || context.source.trim().is_empty()
            || context.request_id.trim().is_empty()
        {
            return Err(DecisionError::InvalidInput(
                "tenant, source and request_id are required".into(),
            ));
        }
        schemas
            .validate(&schema, &value)
            .map_err(|error| DecisionError::InvalidInput(error.to_string()))?;
        let digest = canonical_value_digest(&value)?;
        Ok(DecisionInput {
            value,
            schema,
            context,
            digest,
        })
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FactSnapshot {
    pub snapshot_id: String,
    pub tenant_id: String,
    pub version: u64,
    pub logical_time: u64,
    pub facts: BTreeMap<String, OrchestrationValue>,
    pub sources: BTreeMap<String, String>,
    pub digest: String,
}

impl FactSnapshot {
    pub fn new(
        snapshot_id: impl Into<String>,
        tenant_id: impl Into<String>,
        version: u64,
        logical_time: u64,
        facts: BTreeMap<String, OrchestrationValue>,
        sources: BTreeMap<String, String>,
    ) -> Result<Self, DecisionError> {
        let snapshot_id = snapshot_id.into();
        let tenant_id = tenant_id.into();
        if snapshot_id.trim().is_empty() || tenant_id.trim().is_empty() || version == 0 {
            return Err(DecisionError::InvalidInput(
                "snapshot id, tenant and non-zero version are required".into(),
            ));
        }
        if facts.keys().any(|key| key.trim().is_empty()) {
            return Err(DecisionError::InvalidInput(
                "fact names must not be empty".into(),
            ));
        }
        let mut snapshot = Self {
            snapshot_id,
            tenant_id,
            version,
            logical_time,
            facts,
            sources,
            digest: String::new(),
        };
        snapshot.digest = snapshot.canonical_digest()?;
        Ok(snapshot)
    }

    pub fn canonical_digest(&self) -> Result<String, DecisionError> {
        let mut copy = self.clone();
        copy.digest.clear();
        let bytes = serde_json::to_vec(&copy).map_err(|error| {
            DecisionError::Snapshot(format!("snapshot serialization failed: {error}"))
        })?;
        Ok(sha256_hex(&bytes))
    }

    pub fn validate(&self) -> Result<(), DecisionError> {
        if self.snapshot_id.trim().is_empty()
            || self.tenant_id.trim().is_empty()
            || self.version == 0
            || self.facts.keys().any(|name| name.trim().is_empty())
            || self.digest != self.canonical_digest()?
        {
            return Err(DecisionError::Snapshot(
                "invalid fact snapshot binding".into(),
            ));
        }
        Ok(())
    }

    pub fn get(&self, name: &str) -> Option<&OrchestrationValue> {
        self.facts.get(name)
    }
}

pub trait FactSnapshotStore: Send + Sync {
    fn put_if_absent(&self, snapshot: FactSnapshot) -> Result<FactSnapshot, DecisionError>;
    fn get(&self, snapshot_id: &str) -> Option<FactSnapshot>;
}

#[derive(Clone, Default)]
pub struct InMemoryFactSnapshotStore {
    snapshots: Arc<RwLock<BTreeMap<String, FactSnapshot>>>,
}

impl FactSnapshotStore for InMemoryFactSnapshotStore {
    fn put_if_absent(&self, snapshot: FactSnapshot) -> Result<FactSnapshot, DecisionError> {
        snapshot.validate()?;
        let mut snapshots = self
            .snapshots
            .write()
            .map_err(|_| DecisionError::Snapshot("snapshot store lock poisoned".into()))?;
        if let Some(existing) = snapshots.get(&snapshot.snapshot_id) {
            if existing.digest != snapshot.digest {
                return Err(DecisionError::SnapshotCas {
                    snapshot_id: snapshot.snapshot_id,
                });
            }
            return Ok(existing.clone());
        }
        snapshots.insert(snapshot.snapshot_id.clone(), snapshot.clone());
        Ok(snapshot)
    }

    fn get(&self, snapshot_id: &str) -> Option<FactSnapshot> {
        self.snapshots
            .read()
            .ok()
            .and_then(|snapshots| snapshots.get(snapshot_id).cloned())
    }
}

/// File-backed fact snapshots for process restart and cross-process replay.
///
/// Each snapshot is stored as one atomically replaced JSON record. The lock is
/// scoped to the snapshot id, and the stored digest is checked before a value
/// is returned. This implementation is intended for local durable deployments
/// and conformance tests. A company database adapter can implement the same
/// [`FactSnapshotStore`] contract without changing Decision code.
#[derive(Clone)]
pub struct FileFactSnapshotStore {
    root: Arc<PathBuf>,
}

impl FileFactSnapshotStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::new_in_namespace(root, "default")
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            root: Arc::new(namespace_path(root.into(), "snapshots", namespace)),
        }
    }

    fn path_for(&self, snapshot_id: &str) -> PathBuf {
        self.root
            .join(format!("{}.json", sha256_hex(snapshot_id.as_bytes())))
    }
}

impl FactSnapshotStore for FileFactSnapshotStore {
    fn put_if_absent(&self, snapshot: FactSnapshot) -> Result<FactSnapshot, DecisionError> {
        snapshot.validate()?;
        fs::create_dir_all(self.root.as_ref())
            .map_err(|error| DecisionError::Snapshot(format!("snapshot directory: {error}")))?;
        let path = self.path_for(&snapshot.snapshot_id);
        let _lock = FileDecisionLock::acquire(&path)
            .map_err(|error| DecisionError::Snapshot(format!("snapshot lock: {error}")))?;
        if let Some(existing) = read_json_record::<FactSnapshot>(&path)
            .map_err(|error| DecisionError::Snapshot(format!("snapshot read: {error}")))?
        {
            existing.validate()?;
            if existing.digest != snapshot.digest {
                return Err(DecisionError::SnapshotCas {
                    snapshot_id: snapshot.snapshot_id,
                });
            }
            return Ok(existing);
        }
        atomic_write_json(&path, &snapshot)
            .map_err(|error| DecisionError::Snapshot(format!("snapshot write: {error}")))?;
        Ok(snapshot)
    }

    fn get(&self, snapshot_id: &str) -> Option<FactSnapshot> {
        let path = self.path_for(snapshot_id);
        let snapshot = read_json_record::<FactSnapshot>(&path).ok().flatten()?;
        (snapshot.snapshot_id == snapshot_id)
            .then_some(snapshot)
            .filter(|snapshot| snapshot.validate().is_ok())
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum UnknownReason {
    MissingFact {
        name: String,
    },
    ExternalUnavailable {
        provider: String,
    },
    ExternalOutcomeUnknown {
        provider: String,
        operation_id: Option<String>,
    },
    DeadlineExceeded,
    BudgetExceeded,
    SchemaMismatch,
    PolicyUnavailable,
    Conflict,
    Cancelled,
    Other(String),
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct UnknownOutcome {
    pub reason: UnknownReason,
    pub retryable: bool,
    pub explanation: String,
    pub input_digest: Option<String>,
    pub snapshot_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ActionRisk {
    Low,
    Medium,
    High,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ActionProposal {
    pub action_id: String,
    pub kind: String,
    pub arguments: OrchestrationValue,
    pub risk: ActionRisk,
    pub requires_approval: bool,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum DecisionOutcome {
    Decided {
        result: DecisionResult,
        actions: Vec<ActionProposal>,
    },
    Unknown(UnknownOutcome),
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ScoredOption {
    pub option: OrchestrationValue,
    pub score: f64,
    pub probability: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ScoringResult {
    pub options: Vec<ScoredOption>,
    pub selected: Option<usize>,
    /// All top-score eligible option indexes in declaration order. This is
    /// populated for every strategy so `Collect` can expose the actual tie set
    /// without inventing a single winner.
    #[serde(default)]
    pub selected_candidates: Vec<usize>,
    pub calibration: Option<CalibrationReport>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CalibrationReport {
    pub sample_count: u64,
    pub brier_score: f64,
    pub method: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ScorePolicy {
    pub threshold: Option<f64>,
    pub tie_break: ConflictStrategy,
}

impl Default for ScorePolicy {
    fn default() -> Self {
        Self {
            threshold: None,
            tie_break: ConflictStrategy::FirstMatch,
        }
    }
}

impl ScorePolicy {
    fn validate(&self) -> Result<(), DecisionError> {
        if self
            .threshold
            .is_some_and(|threshold| !threshold.is_finite())
        {
            return Err(DecisionError::InvalidScore);
        }
        Ok(())
    }

    pub fn evaluate(
        &self,
        options: Vec<(OrchestrationValue, f64)>,
        probabilities: Option<Vec<f64>>,
    ) -> Result<ScoringResult, DecisionError> {
        self.validate()?;
        if options.is_empty() {
            return Err(DecisionError::InvalidScore);
        }
        if probabilities
            .as_ref()
            .is_some_and(|values| values.len() != options.len())
        {
            return Err(DecisionError::InvalidScore);
        }
        let mut scored = options
            .into_iter()
            .enumerate()
            .map(|(index, (option, score))| ScoredOption {
                option,
                score,
                probability: probabilities.as_ref().map(|values| values[index]),
            })
            .collect::<Vec<_>>();
        scored.iter_mut().try_for_each(|option| {
            if !option.score.is_finite()
                || option.probability.is_some_and(|probability| {
                    !probability.is_finite() || !(0.0..=1.0).contains(&probability)
                })
            {
                return Err(DecisionError::InvalidScore);
            }
            Ok(())
        })?;
        let eligible = scored
            .iter()
            .enumerate()
            .filter(|(_, option)| {
                self.threshold
                    .is_none_or(|threshold| option.score >= threshold)
            })
            .collect::<Vec<_>>();
        let best_score = eligible
            .iter()
            .map(|(_, option)| option.score)
            .max_by(f64::total_cmp);
        let top = best_score.map(|score| {
            eligible
                .iter()
                .filter(|(_, option)| option.score.total_cmp(&score).is_eq())
                .map(|(index, _)| *index)
                .collect::<Vec<_>>()
        });
        if matches!(self.tie_break, ConflictStrategy::ErrorOnTie)
            && top.as_ref().is_some_and(|indexes| indexes.len() > 1)
        {
            return Err(DecisionError::Conflict(0));
        }
        let selected = match self.tie_break {
            ConflictStrategy::Collect if top.as_ref().is_some_and(|indexes| indexes.len() > 1) => {
                None
            }
            _ => top.as_ref().and_then(|indexes| indexes.first().copied()),
        };
        let result = ScoringResult {
            options: scored,
            selected,
            selected_candidates: top.unwrap_or_default(),
            calibration: None,
        };
        result.validate()?;
        Ok(result)
    }
}

pub fn calibrate_probabilities(
    predictions: &[f64],
    outcomes: &[bool],
    method: impl Into<String>,
) -> Result<CalibrationReport, DecisionError> {
    if predictions.is_empty() || predictions.len() != outcomes.len() {
        return Err(DecisionError::InvalidScore);
    }
    let mut brier_score = 0.0;
    for (prediction, outcome) in predictions.iter().zip(outcomes) {
        if !prediction.is_finite() || !(0.0..=1.0).contains(prediction) {
            return Err(DecisionError::InvalidScore);
        }
        let target = f64::from(*outcome);
        brier_score += (prediction - target).powi(2);
    }
    Ok(CalibrationReport {
        sample_count: predictions.len() as u64,
        brier_score: brier_score / predictions.len() as f64,
        method: method.into(),
    })
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TemporalRule {
    pub valid_from: Option<u64>,
    pub valid_until: Option<u64>,
    pub cooldown_ms: Option<u64>,
    pub max_count: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TemporalState {
    pub sequence: u64,
    pub count: u64,
    pub last_event_at: Option<u64>,
}

/// Durable storage boundary for temporal counters, cooldowns and windows.
/// Implementations use `sequence` as the optimistic concurrency version.
pub trait TemporalStateStore: Send + Sync {
    fn load(&self, key: &str) -> Result<Option<TemporalState>, DecisionError>;
    fn compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
    ) -> Result<bool, DecisionError>;
}

/// Async form of the temporal state contract for remote FSM or Durable
/// services. Local stores implement it without spawning a blocking thread.
#[async_trait::async_trait]
pub trait AsyncTemporalStateStore: Send + Sync {
    async fn load(&self, key: &str) -> Result<Option<TemporalState>, DecisionError>;
    async fn compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
    ) -> Result<bool, DecisionError>;
}

#[derive(Clone, Default)]
pub struct InMemoryTemporalStateStore {
    entries: Arc<RwLock<BTreeMap<String, TemporalState>>>,
}

impl TemporalStateStore for InMemoryTemporalStateStore {
    fn load(&self, key: &str) -> Result<Option<TemporalState>, DecisionError> {
        self.entries
            .read()
            .map(|entries| entries.get(key).cloned())
            .map_err(|_| DecisionError::Temporal("temporal state lock poisoned".into()))
    }

    fn compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
    ) -> Result<bool, DecisionError> {
        let mut entries = self
            .entries
            .write()
            .map_err(|_| DecisionError::Temporal("temporal state lock poisoned".into()))?;
        if entries.get(key).map(|value| value.sequence).unwrap_or(0) != expected_sequence
            || Some(state.sequence) != expected_sequence.checked_add(1)
        {
            return Ok(false);
        }
        entries.insert(key.to_owned(), state);
        Ok(true)
    }
}

/// File-backed temporal state with restart recovery, per-key stale-lock
/// protection and sequence CAS. It is suitable for single-host multi-process
/// Decision workers. A multi-host deployment must provide the same contract
/// through the Orchestration Durable Service.
#[derive(Clone)]
pub struct FileTemporalStateStore {
    root: Arc<PathBuf>,
}

impl FileTemporalStateStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::new_in_namespace(root, "default")
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            root: Arc::new(namespace_path(root.into(), "temporal", namespace)),
        }
    }

    fn path_for(&self, key: &str) -> PathBuf {
        self.root
            .join(format!("{}.json", sha256_hex(key.as_bytes())))
    }
}

impl TemporalStateStore for FileTemporalStateStore {
    fn load(&self, key: &str) -> Result<Option<TemporalState>, DecisionError> {
        let path = self.path_for(key);
        read_json_record(&path)
            .map_err(|error| DecisionError::Temporal(format!("temporal state read: {error}")))
    }

    fn compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
    ) -> Result<bool, DecisionError> {
        if Some(state.sequence) != expected_sequence.checked_add(1) {
            return Ok(false);
        }
        let path = self.path_for(key);
        let _lock = FileDecisionLock::acquire(&path)
            .map_err(|error| DecisionError::Temporal(format!("temporal state lock: {error}")))?;
        let current: Option<TemporalState> = read_json_record(&path)
            .map_err(|error| DecisionError::Temporal(format!("temporal state read: {error}")))?;
        if current.map(|value| value.sequence).unwrap_or(0) != expected_sequence {
            return Ok(false);
        }
        atomic_write_json(&path, &state)
            .map_err(|error| DecisionError::Temporal(format!("temporal state write: {error}")))?;
        Ok(true)
    }
}

impl TemporalRule {
    pub fn validate(&self) -> Result<(), DecisionError> {
        if self
            .valid_from
            .zip(self.valid_until)
            .is_some_and(|(from, until)| from > until)
        {
            return Err(DecisionError::Temporal(
                "valid_from is after valid_until".into(),
            ));
        }
        Ok(())
    }

    pub fn admit(&self, state: &TemporalState, now: u64) -> Result<bool, DecisionError> {
        self.validate()?;
        if self.valid_from.is_some_and(|from| now < from)
            || self.valid_until.is_some_and(|until| now >= until)
        {
            return Ok(false);
        }
        if self
            .cooldown_ms
            .zip(state.last_event_at)
            .is_some_and(|(cooldown, last)| {
                now.checked_sub(last)
                    .is_none_or(|elapsed| elapsed < cooldown)
            })
        {
            return Ok(false);
        }
        if self.max_count.is_some_and(|maximum| state.count >= maximum) {
            return Ok(false);
        }
        Ok(true)
    }

    pub fn apply(&self, state: &mut TemporalState, now: u64) -> Result<bool, DecisionError> {
        if !self.admit(state, now)? {
            return Ok(false);
        }
        let next_sequence = state
            .sequence
            .checked_add(1)
            .ok_or_else(|| DecisionError::Temporal("sequence exhausted".into()))?;
        let next_count = state
            .count
            .checked_add(1)
            .ok_or_else(|| DecisionError::Temporal("counter exhausted".into()))?;
        state.sequence = next_sequence;
        state.count = next_count;
        state.last_event_at = Some(now);
        Ok(true)
    }
}

impl ScoringResult {
    pub fn validate(&self) -> Result<(), DecisionError> {
        if self.options.iter().any(|option| {
            !option.score.is_finite()
                || option.probability.is_some_and(|probability| {
                    !probability.is_finite() || !(0.0..=1.0).contains(&probability)
                })
        }) {
            return Err(DecisionError::InvalidScore);
        }
        if let Some(index) = self.selected {
            if index >= self.options.len() {
                return Err(DecisionError::InvalidScore);
            }
        }
        if self
            .selected_candidates
            .iter()
            .any(|index| *index >= self.options.len())
        {
            return Err(DecisionError::InvalidScore);
        }
        if self
            .selected
            .is_some_and(|selected| !self.selected_candidates.contains(&selected))
        {
            return Err(DecisionError::InvalidScore);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RolloutTarget {
    Tenant(String),
    Application(String),
    Percentage(u8),
    /// Explicit (tenant, application) pairs.
    Allowlist(std::collections::BTreeSet<(String, String)>),
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PolicyRollout {
    pub policy_id: String,
    pub version: String,
    pub target: RolloutTarget,
    pub salt: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PolicySelection {
    pub policy_id: String,
    pub version: String,
    pub digest: String,
    pub bucket: u8,
}

/// A weighted, deterministic experiment arm that points at a fixed policy version.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExperimentArm {
    pub id: String,
    pub policy_id: String,
    pub policy_version: String,
    pub weight: u32,
}

/// A stable experiment definition. It does not collect exposure metrics or execute effects.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionExperiment {
    pub id: String,
    pub salt: String,
    pub arms: Vec<ExperimentArm>,
}

/// The replayable result of selecting an experiment arm.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExperimentSelection {
    pub experiment_id: String,
    pub arm_id: String,
    pub policy_id: String,
    pub policy_version: String,
    pub bucket: u32,
    pub total_weight: u32,
}

impl DecisionExperiment {
    pub fn validate(&self) -> Result<(), DecisionError> {
        if self.id.trim().is_empty() || self.salt.trim().is_empty() {
            return Err(DecisionError::EmptyId);
        }
        if self.arms.is_empty() {
            return Err(DecisionError::PolicyConflict(
                "experiment must contain at least one arm".into(),
            ));
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut total = 0_u32;
        for arm in &self.arms {
            if arm.id.trim().is_empty()
                || arm.policy_id.trim().is_empty()
                || arm.policy_version.trim().is_empty()
                || arm.weight == 0
            {
                return Err(DecisionError::PolicyConflict(
                    "experiment arm must have ids and a positive weight".into(),
                ));
            }
            if !ids.insert(arm.id.clone()) {
                return Err(DecisionError::PolicyConflict(format!(
                    "duplicate experiment arm {}",
                    arm.id
                )));
            }
            total = total.checked_add(arm.weight).ok_or_else(|| {
                DecisionError::PolicyConflict("experiment weight overflow".into())
            })?;
        }
        if total == 0 {
            return Err(DecisionError::PolicyConflict(
                "experiment total weight must be positive".into(),
            ));
        }
        Ok(())
    }

    pub fn select(
        &self,
        tenant_id: &str,
        subject_id: &str,
    ) -> Result<ExperimentSelection, DecisionError> {
        self.validate()?;
        if tenant_id.trim().is_empty() || subject_id.trim().is_empty() {
            return Err(DecisionError::EmptyId);
        }
        let total_weight = self.arms.iter().try_fold(0_u32, |total, arm| {
            total
                .checked_add(arm.weight)
                .ok_or_else(|| DecisionError::PolicyConflict("experiment weight overflow".into()))
        })?;
        let key = format!("{}:{}:{}:{}", self.salt, self.id, tenant_id, subject_id);
        let digest = sha2::Sha256::digest(key.as_bytes());
        let prefix: [u8; 4] = digest[..4].try_into().map_err(|_| {
            DecisionError::PolicyConflict("experiment digest is shorter than four bytes".into())
        })?;
        let bucket = u32::from_le_bytes(prefix) % total_weight;
        self.select_bucket(bucket, total_weight)
            .map(|(selection, _)| selection)
    }

    fn select_bucket(
        &self,
        bucket: u32,
        total_weight: u32,
    ) -> Result<(ExperimentSelection, std::ops::Range<u32>), DecisionError> {
        let mut offset = 0_u32;
        let arm = self
            .arms
            .iter()
            .find(|arm| {
                offset = offset.saturating_add(arm.weight);
                bucket < offset
            })
            .ok_or_else(|| {
                DecisionError::PolicyConflict("experiment bucket has no matching arm".into())
            })?;
        Ok((
            ExperimentSelection {
                experiment_id: self.id.clone(),
                arm_id: arm.id.clone(),
                policy_id: arm.policy_id.clone(),
                policy_version: arm.policy_version.clone(),
                bucket,
                total_weight,
            },
            offset - arm.weight..offset,
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FactRequest {
    pub provider: String,
    pub fact_name: String,
    pub tenant_id: String,
    pub request_id: String,
    pub deadline: u64,
    pub now_unix_ms: u64,
    pub required_capability: String,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FactResponse {
    pub value: Option<OrchestrationValue>,
    pub source_version: String,
    pub unknown: Option<UnknownOutcome>,
}

impl FactResponse {
    /// A structurally valid, confirmed fact. The provider must also allow reuse.
    /// The source version must be nonblank, at most 256 bytes, and contain no
    /// control characters. An explicit null value is distinct from a missing fact.
    ///
    /// ```
    /// use parrot_decision_core::FactResponse;
    /// use parrot_orchestration_core::OrchestrationValue;
    ///
    /// let mut fact = FactResponse {
    ///     source_version: "catalog-v2".into(),
    ///     value: Some(OrchestrationValue::Null),
    ///     unknown: None,
    /// };
    /// assert!(fact.is_cacheable());
    /// fact.value = None;
    /// assert!(!fact.is_cacheable());
    /// ```
    pub fn is_cacheable(&self) -> bool {
        self.unknown.is_none()
            && !self.source_version.trim().is_empty()
            && self.source_version.len() <= 256
            && !self.source_version.chars().any(char::is_control)
            && self
                .value
                .as_ref()
                .is_some_and(|v| v.validate(Default::default()).is_ok())
    }
}

/// Cache boundary for external facts. The key is derived from the request's
/// tenant, provider, fact name, capability and idempotency key. Implementations must not
/// reuse a response across those dimensions. Report conflicting live fills as
/// `DecisionError::OutcomeUnknown` with the original idempotency key.
pub trait FactCache: Send + Sync {
    fn get(&self, request: &FactRequest, now_unix_ms: u64) -> Option<FactResponse>;
    fn put(
        &self,
        request: &FactRequest,
        response: FactResponse,
        expires_at_unix_ms: u64,
    ) -> Result<(), DecisionError>;
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct FactCacheEntry {
    request: FactRequest,
    response: FactResponse,
    expires_at_unix_ms: u64,
}

impl FactCacheEntry {
    fn new(
        request: &FactRequest,
        response: FactResponse,
        expires_at_unix_ms: u64,
    ) -> Result<Self, DecisionError> {
        if expires_at_unix_ms <= request.now_unix_ms || !response.is_cacheable() {
            return Err(DecisionError::InvalidCache("invalid fact or expiry".into()));
        }
        Ok(Self {
            request: request.clone(),
            response,
            expires_at_unix_ms,
        })
    }

    fn valid_for(&self, request: &FactRequest) -> bool {
        self.request.now_unix_ms < self.expires_at_unix_ms
            && fact_cache_key(&self.request) == fact_cache_key(request)
            && self.response.is_cacheable()
    }

    // Check under the writer lock. An identical concurrent answer must not
    // extend the original TTL, and a stale writer must not replace a newer fact.
    fn may_replace(&self, old: &Self) -> Result<bool, DecisionError> {
        if old.expires_at_unix_ms <= self.request.now_unix_ms || !old.valid_for(&self.request) {
            return Ok(true);
        }
        if old.response != self.response {
            return Err(DecisionError::OutcomeUnknown {
                operation_id: Some(self.request.idempotency_key.clone()),
                reason: "conflicting external fact for the same operation".into(),
                retryable: false,
            });
        }
        Ok(false)
    }
}

#[derive(Clone, Default)]
pub struct InMemoryFactCache {
    entries: Arc<RwLock<BTreeMap<String, FactCacheEntry>>>,
}

impl FactCache for InMemoryFactCache {
    fn get(&self, request: &FactRequest, now_unix_ms: u64) -> Option<FactResponse> {
        let key = fact_cache_key(request);
        let mut entries = self.entries.write().ok()?;
        let entry = entries.get(&key)?;
        if entry.expires_at_unix_ms <= now_unix_ms {
            entries.remove(&key);
            return None;
        }
        (entry.request.now_unix_ms <= now_unix_ms).then(|| entry.response.clone())
    }

    fn put(
        &self,
        request: &FactRequest,
        response: FactResponse,
        expires_at_unix_ms: u64,
    ) -> Result<(), DecisionError> {
        let entry = FactCacheEntry::new(request, response, expires_at_unix_ms)?;
        let key = fact_cache_key(request);
        let mut entries = self
            .entries
            .write()
            .map_err(|_| DecisionError::InvalidCache("fact cache lock poisoned".into()))?;
        if let Some(old) = entries.get(&key) {
            if !entry.may_replace(old)? {
                return Ok(());
            }
        }
        entries.insert(key, entry);
        Ok(())
    }
}

/// File-backed fact cache for process restart and single-host multi-process
/// reuse. Corrupt entries are treated as misses and replaced by the next
/// successful provider response.
#[derive(Clone)]
pub struct FileFactCache {
    root: Arc<PathBuf>,
}

impl FileFactCache {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::new_in_namespace(root, "default")
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            root: Arc::new(namespace_path(root.into(), "fact-cache", namespace)),
        }
    }

    fn path_for(&self, request: &FactRequest) -> PathBuf {
        self.root.join(format!(
            "{}.json",
            sha256_hex(fact_cache_key(request).as_bytes())
        ))
    }
}

impl FactCache for FileFactCache {
    fn get(&self, request: &FactRequest, now_unix_ms: u64) -> Option<FactResponse> {
        let path = self.path_for(request);
        let entry = read_json_record::<FactCacheEntry>(&path).ok().flatten()?;
        // An unlocked reader must not unlink a replacement written after its read.
        if entry.expires_at_unix_ms <= now_unix_ms
            || entry.request.now_unix_ms > now_unix_ms
            || !entry.valid_for(request)
        {
            return None;
        }
        Some(entry.response)
    }

    fn put(
        &self,
        request: &FactRequest,
        response: FactResponse,
        expires_at_unix_ms: u64,
    ) -> Result<(), DecisionError> {
        let entry = FactCacheEntry::new(request, response, expires_at_unix_ms)?;
        let path = self.path_for(request);
        let _lock = FileDecisionLock::acquire(&path)
            .map_err(|error| DecisionError::InvalidCache(format!("fact cache lock: {error}")))?;
        match fs::read(&path) {
            Ok(bytes) => {
                // A malformed legacy entry is a miss. An I/O failure is not.
                if let Ok(old) = serde_json::from_slice::<FactCacheEntry>(&bytes) {
                    if !entry.may_replace(&old)? {
                        return Ok(());
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(DecisionError::InvalidCache(e.to_string())),
        }
        atomic_write_json(&path, &entry)
            .map_err(|error| DecisionError::InvalidCache(format!("fact cache write: {error}")))
    }
}

#[async_trait::async_trait]
pub trait ExternalFactProvider: Send + Sync {
    /// Providers backed by an authoritative operation journal must recheck
    /// admission and consult that journal even if a gateway cache is warm.
    fn allows_gateway_cache(&self) -> bool {
        true
    }

    async fn fetch(&self, request: FactRequest) -> Result<FactResponse, DecisionError>;
}

#[async_trait::async_trait]
pub trait FactGateway: Send + Sync {
    async fn fetch(&self, request: FactRequest) -> DecisionOutcome;
}

pub struct ProviderFactGateway<P> {
    provider: Arc<P>,
    capabilities: std::collections::BTreeSet<String>,
    cache: Arc<dyn FactCache>,
    cache_ttl_ms: u64,
    metrics: Option<Arc<DecisionMetrics>>,
}

impl<P> ProviderFactGateway<P> {
    pub fn new(provider: Arc<P>, capabilities: impl IntoIterator<Item = String>) -> Self {
        Self {
            provider,
            capabilities: capabilities.into_iter().collect(),
            cache: Arc::new(InMemoryFactCache::default()),
            cache_ttl_ms: 30_000,
            metrics: None,
        }
    }

    pub fn with_cache(mut self, cache: Arc<dyn FactCache>) -> Self {
        self.cache = cache;
        self
    }

    pub fn with_cache_ttl_ms(mut self, cache_ttl_ms: u64) -> Self {
        self.cache_ttl_ms = cache_ttl_ms;
        self
    }

    pub fn with_metrics(mut self, metrics: Arc<DecisionMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }
}

fn fact_cache_key(request: &FactRequest) -> String {
    fn component(value: &str) -> String {
        format!("{}:{value}", value.len())
    }
    [
        component(&request.tenant_id),
        component(&request.provider),
        component(&request.fact_name),
        component(&request.required_capability),
        component(&request.idempotency_key),
    ]
    .join("|")
}

#[async_trait::async_trait]
impl<P> FactGateway for ProviderFactGateway<P>
where
    P: ExternalFactProvider + 'static,
{
    async fn fetch(&self, request: FactRequest) -> DecisionOutcome {
        let unknown = |reason: UnknownReason, retryable: bool, explanation: String| {
            DecisionOutcome::Unknown(UnknownOutcome {
                reason,
                retryable,
                explanation,
                input_digest: None,
                snapshot_id: None,
            })
        };
        if request.provider.trim().is_empty()
            || request.fact_name.trim().is_empty()
            || request.tenant_id.trim().is_empty()
            || request.request_id.trim().is_empty()
            || request.idempotency_key.trim().is_empty()
        {
            return unknown(
                UnknownReason::Other("tenant, request and idempotency key are required".into()),
                false,
                "invalid fact request identity".into(),
            );
        }
        if request.required_capability.trim().is_empty()
            || !self.capabilities.contains(&request.required_capability)
        {
            return unknown(
                UnknownReason::Other("fact capability denied".into()),
                false,
                "provider capability is not allowlisted".into(),
            );
        }
        if request.deadline <= request.now_unix_ms {
            return unknown(
                UnknownReason::DeadlineExceeded,
                true,
                "fact request deadline has elapsed".into(),
            );
        }
        let use_cache = self.provider.allows_gateway_cache() && self.cache_ttl_ms > 0;
        if let Some(response) = use_cache
            .then(|| self.cache.get(&request, request.now_unix_ms))
            .flatten()
            .filter(FactResponse::is_cacheable)
        {
            if let Some(metrics) = &self.metrics {
                increment(&metrics.fact_cache_hits, 1);
            }
            return fact_outcome(response, &request.fact_name);
        }
        if let Some(metrics) = &self.metrics {
            if use_cache {
                increment(&metrics.fact_cache_misses, 1);
            }
        }
        let start = self.metrics.as_ref().map(|_| std::time::Instant::now());
        let response = self.provider.fetch(request.clone()).await;
        if let (Some(metrics), Some(start)) = (&self.metrics, start) {
            increment(&metrics.fact_calls, 1);
            increment(
                &metrics.fact_latency_us,
                start.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
            );
        }
        let response = response.and_then(|response| {
            if response.unknown.is_none() && response.value.is_some() {
                if !response.is_cacheable() {
                    return Err(DecisionError::InvalidOutput("invalid external fact".into()));
                }
                if use_cache {
                    // Cache I/O is best effort, but conflicting answers cannot
                    // be presented as a confirmed decision.
                    if let Err(error @ DecisionError::OutcomeUnknown { .. }) = self.cache.put(
                        &request,
                        response.clone(),
                        request.now_unix_ms.saturating_add(self.cache_ttl_ms),
                    ) {
                        return Err(error);
                    }
                }
            }
            Ok(response)
        });
        let outcome = match response {
            Ok(response) => fact_outcome(response, &request.fact_name),
            Err(DecisionError::OutcomeUnknown {
                reason,
                retryable,
                operation_id,
            }) => unknown(
                UnknownReason::ExternalOutcomeUnknown {
                    provider: request.provider,
                    operation_id,
                },
                retryable,
                reason,
            ),
            Err(DecisionError::InvalidInput(_) | DecisionError::InvalidOutput(_)) => unknown(
                UnknownReason::SchemaMismatch,
                false,
                "invalid external fact input or output".into(),
            ),
            Err(error) => DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::ExternalUnavailable {
                    provider: request.provider,
                },
                retryable: true,
                explanation: error.to_string(),
                input_digest: None,
                snapshot_id: None,
            }),
        };
        if let (Some(metrics), DecisionOutcome::Unknown(_)) = (&self.metrics, &outcome) {
            metrics.record_external_unknown();
        }
        outcome
    }
}

fn fact_outcome(response: FactResponse, name: &str) -> DecisionOutcome {
    if let Some(unknown) = response.unknown {
        return DecisionOutcome::Unknown(unknown);
    }
    match response.value {
        Some(output) => DecisionOutcome::Decided {
            result: DecisionResult {
                output,
                explanation: DecisionExplanation {
                    matched: Vec::new(),
                    evaluated_rules: Vec::new(),
                    policy_version: response.source_version,
                },
            },
            actions: Vec::new(),
        },
        None => DecisionOutcome::Unknown(UnknownOutcome {
            reason: UnknownReason::MissingFact { name: name.into() },
            retryable: false,
            explanation: "provider returned no fact value".into(),
            input_digest: None,
            snapshot_id: None,
        }),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionCacheKey {
    pub tenant_id: String,
    pub policy_id: String,
    pub policy_version: String,
    /// Opaque evaluation digest. Use the executor's cache_key method for
    /// executor entries. Audit records retain the original input digest.
    pub input_digest: String,
    pub snapshot_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CachedDecision {
    pub outcome: DecisionOutcome,
    pub expires_at: u64,
}

pub trait DecisionCache: Send + Sync {
    fn get(&self, key: &DecisionCacheKey, now: u64) -> Option<CachedDecision>;
    fn put(&self, key: DecisionCacheKey, value: CachedDecision) -> Result<(), DecisionError>;
    fn invalidate_policy(&self, policy_id: &str, version: &str);
}

#[derive(Clone, Default)]
pub struct InMemoryDecisionCache {
    entries: Arc<RwLock<BTreeMap<String, (DecisionCacheKey, CachedDecision)>>>,
}

impl DecisionCache for InMemoryDecisionCache {
    fn get(&self, key: &DecisionCacheKey, now: u64) -> Option<CachedDecision> {
        let digest = canonical_digest(key).ok()?;
        let mut entries = self.entries.write().ok()?;
        let value = entries.get(&digest)?.1.clone();
        if value.expires_at <= now {
            entries.remove(&digest);
            None
        } else {
            Some(value)
        }
    }

    fn put(&self, key: DecisionCacheKey, value: CachedDecision) -> Result<(), DecisionError> {
        if value.expires_at == 0 {
            return Err(DecisionError::InvalidCache(
                "expiry must be non-zero".into(),
            ));
        }
        let digest = canonical_digest(&key)?;
        self.entries
            .write()
            .map_err(|_| DecisionError::InvalidCache("cache lock poisoned".into()))?
            .insert(digest, (key, value));
        Ok(())
    }

    fn invalidate_policy(&self, policy_id: &str, version: &str) {
        if let Ok(mut entries) = self.entries.write() {
            entries.retain(|_, (key, _)| {
                !(key.policy_id == policy_id && key.policy_version == version)
            });
        }
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct FileDecisionCacheEntry {
    key: DecisionCacheKey,
    value: CachedDecision,
}

/// File-backed Decision cache with restart recovery and cross-process reads.
/// Writes are committed through a synced temporary file and rename. Cache
/// corruption is treated as a miss, while policy invalidation removes only
/// entries for the requested policy version.
#[derive(Clone)]
pub struct FileDecisionCache {
    root: Arc<PathBuf>,
}

impl FileDecisionCache {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::new_in_namespace(root, "default")
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            root: Arc::new(namespace_path(root.into(), "cache", namespace)),
        }
    }

    fn path_for(&self, key: &DecisionCacheKey) -> Option<PathBuf> {
        let digest = canonical_digest(key).ok()?;
        Some(self.root.join(format!("{digest}.json")))
    }
}

impl DecisionCache for FileDecisionCache {
    fn get(&self, key: &DecisionCacheKey, now: u64) -> Option<CachedDecision> {
        let path = self.path_for(key)?;
        let entry = read_json_record::<FileDecisionCacheEntry>(&path)
            .ok()
            .flatten()?;
        if &entry.key != key {
            return None;
        }
        if entry.value.expires_at <= now {
            let _ = fs::remove_file(path);
            return None;
        }
        Some(entry.value)
    }

    fn put(&self, key: DecisionCacheKey, value: CachedDecision) -> Result<(), DecisionError> {
        if value.expires_at == 0 {
            return Err(DecisionError::InvalidCache(
                "expiry must be non-zero".into(),
            ));
        }
        fs::create_dir_all(self.root.as_ref())
            .map_err(|error| DecisionError::InvalidCache(format!("cache directory: {error}")))?;
        let path = self
            .path_for(&key)
            .ok_or_else(|| DecisionError::InvalidCache("cache key serialization failed".into()))?;
        let _lock = FileDecisionLock::acquire(&path)
            .map_err(|error| DecisionError::InvalidCache(format!("cache lock: {error}")))?;
        atomic_write_json(&path, &FileDecisionCacheEntry { key, value })
            .map_err(|error| DecisionError::InvalidCache(format!("cache write: {error}")))
    }

    fn invalidate_policy(&self, policy_id: &str, version: &str) {
        let Ok(entries) = fs::read_dir(self.root.as_ref()) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|extension| extension.to_str()) != Some("json") {
                continue;
            }
            let Ok(Some(record)) = read_json_record::<FileDecisionCacheEntry>(&path) else {
                continue;
            };
            if record.key.policy_id == policy_id && record.key.policy_version == version {
                let Ok(_lock) = FileDecisionLock::acquire(&path) else {
                    continue;
                };
                let _ = fs::remove_file(path);
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GovernanceDecision {
    Allow,
    RequireApproval { approver_role: String },
    Deny { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GovernancePolicy {
    pub high_risk_requires_approval: bool,
    pub allowed_action_kinds: Vec<String>,
}

impl GovernancePolicy {
    pub fn authorize(&self, action: &ActionProposal) -> GovernanceDecision {
        if !self.allowed_action_kinds.is_empty()
            && !self
                .allowed_action_kinds
                .iter()
                .any(|kind| kind == &action.kind)
        {
            return GovernanceDecision::Deny {
                reason: "action kind is not allowlisted".into(),
            };
        }
        if self.high_risk_requires_approval && action.risk == ActionRisk::High {
            return GovernanceDecision::RequireApproval {
                approver_role: "decision-approver".into(),
            };
        }
        if action.requires_approval {
            GovernanceDecision::RequireApproval {
                approver_role: "decision-approver".into(),
            }
        } else {
            GovernanceDecision::Allow
        }
    }
}

#[derive(Default)]
pub struct DecisionMetrics {
    evaluations: AtomicU64,
    unknowns: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    conflicts: AtomicU64,
    budget_exceeded: AtomicU64,
    external_unknowns: AtomicU64,
    latency_ms: AtomicU64,
    fact_calls: AtomicU64,
    fact_latency_us: AtomicU64,
    fact_cache_hits: AtomicU64,
    fact_cache_misses: AtomicU64,
}

/// Cumulative provider completions, independent of rule evaluation and admission.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExternalFactMetricsSnapshot {
    pub calls: u64,
    pub unknowns: u64,
    pub latency_us: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionMetricsSnapshot {
    pub evaluations: u64,
    pub unknowns: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub conflicts: u64,
    pub budget_exceeded: u64,
    pub external_unknowns: u64,
    pub latency_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionHealthPolicy {
    /// Rates use parts per million and avoid floating point policy decisions.
    pub max_unknown_rate_ppm: u64,
    pub max_conflict_rate_ppm: u64,
    pub max_budget_rate_ppm: u64,
    pub max_external_unknown_rate_ppm: u64,
    pub max_average_latency_ms: u64,
    pub max_external_average_latency_us: u64,
}

impl Default for DecisionHealthPolicy {
    fn default() -> Self {
        Self {
            max_unknown_rate_ppm: 100_000,
            max_conflict_rate_ppm: 100_000,
            max_budget_rate_ppm: 10_000,
            max_external_unknown_rate_ppm: 100_000,
            max_average_latency_ms: 1_000,
            max_external_average_latency_us: 500_000,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DecisionHealthStatus {
    Ready,
    Degraded,
    NotReady,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DecisionHealthSnapshot {
    pub status: DecisionHealthStatus,
    pub metrics: DecisionMetricsSnapshot,
    pub external: ExternalFactMetricsSnapshot,
    pub reasons: Vec<String>,
}

impl DecisionMetrics {
    /// Produce a bounded-cardinality readiness result from a single metric view.
    pub fn health(&self, policy: &DecisionHealthPolicy) -> DecisionHealthSnapshot {
        let metrics = self.snapshot();
        let external = self.external_snapshot();
        let mut reasons = Vec::new();
        let rate = |value: u64, total: u64| -> u64 {
            if total == 0 {
                0
            } else {
                value.saturating_mul(1_000_000).saturating_div(total)
            }
        };
        if rate(metrics.unknowns, metrics.evaluations) > policy.max_unknown_rate_ppm {
            reasons.push("decision unknown rate exceeded".into());
        }
        if rate(metrics.conflicts, metrics.evaluations) > policy.max_conflict_rate_ppm {
            reasons.push("decision conflict rate exceeded".into());
        }
        if rate(metrics.budget_exceeded, metrics.evaluations) > policy.max_budget_rate_ppm {
            reasons.push("decision budget rate exceeded".into());
        }
        if rate(external.unknowns, external.calls) > policy.max_external_unknown_rate_ppm {
            reasons.push("external fact unknown rate exceeded".into());
        }
        if metrics.evaluations > 0
            && metrics.latency_ms.saturating_div(metrics.evaluations)
                > policy.max_average_latency_ms
        {
            reasons.push("decision average latency exceeded".into());
        }
        if external.calls > 0
            && external.latency_us.saturating_div(external.calls)
                > policy.max_external_average_latency_us
        {
            reasons.push("external fact average latency exceeded".into());
        }
        let status = if reasons.is_empty() {
            DecisionHealthStatus::Ready
        } else {
            DecisionHealthStatus::NotReady
        };
        DecisionHealthSnapshot {
            status,
            metrics,
            external,
            reasons,
        }
    }

    pub fn external_snapshot(&self) -> ExternalFactMetricsSnapshot {
        ExternalFactMetricsSnapshot {
            calls: self.fact_calls.load(Ordering::Relaxed),
            unknowns: self.external_unknowns.load(Ordering::Relaxed),
            latency_us: self.fact_latency_us.load(Ordering::Relaxed),
            cache_hits: self.fact_cache_hits.load(Ordering::Relaxed),
            cache_misses: self.fact_cache_misses.load(Ordering::Relaxed),
        }
    }

    /// Record actual rule executions. Hits and rejected cache bindings do not execute rules.
    pub fn record_evaluation(&self, result: &Result<DecisionResult, DecisionError>) {
        increment(&self.evaluations, 1);
        if let Err(error) = result {
            increment(&self.unknowns, 1);
            match error {
                DecisionError::Conflict(_) => self.record_conflict(),
                DecisionError::PredicateBudgetExceeded => self.record_budget_exceeded(),
                _ => {}
            }
        }
    }

    pub fn record_outcome(&self, outcome: &DecisionOutcome) {
        increment(&self.evaluations, 1);
        if matches!(outcome, DecisionOutcome::Unknown(_)) {
            increment(&self.unknowns, 1);
        }
    }

    pub fn record_cache_hit(&self) {
        increment(&self.cache_hits, 1);
    }

    pub fn record_cache_miss(&self) {
        increment(&self.cache_misses, 1);
    }

    pub fn record_latency(&self, elapsed_ms: u64) {
        increment(&self.latency_ms, elapsed_ms);
    }

    pub fn record_conflict(&self) {
        increment(&self.conflicts, 1);
    }

    pub fn record_budget_exceeded(&self) {
        increment(&self.budget_exceeded, 1);
    }

    pub fn record_external_unknown(&self) {
        increment(&self.external_unknowns, 1);
    }

    pub fn snapshot(&self) -> DecisionMetricsSnapshot {
        DecisionMetricsSnapshot {
            evaluations: self.evaluations.load(Ordering::Relaxed),
            unknowns: self.unknowns.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            conflicts: self.conflicts.load(Ordering::Relaxed),
            budget_exceeded: self.budget_exceeded.load(Ordering::Relaxed),
            external_unknowns: self.external_unknowns.load(Ordering::Relaxed),
            latency_ms: self.latency_ms.load(Ordering::Relaxed),
        }
    }
}

fn increment(counter: &AtomicU64, delta: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        Some(n.saturating_add(delta))
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PolicyStatus {
    Draft,
    Canary,
    Active,
    Retired,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RegisteredPolicy {
    pub rules: RuleSet,
    pub status: PolicyStatus,
    pub digest: String,
}

#[derive(Clone, Default)]
pub struct DecisionPolicyRegistry {
    policies: Arc<RwLock<BTreeMap<(String, String), PolicyEntry>>>,
    require_examples: bool,
    kill_switches: Arc<RwLock<std::collections::BTreeSet<String>>>,
}

impl DecisionPolicyRegistry {
    pub fn register(
        &self,
        rules: RuleSet,
        status: PolicyStatus,
    ) -> Result<RegisteredPolicy, DecisionError> {
        self.register_with_registry(rules, status, &SchemaRegistry::default())
    }
    pub fn register_with_registry(
        &self,
        rules: RuleSet,
        status: PolicyStatus,
        schemas: &SchemaRegistry,
    ) -> Result<RegisteredPolicy, DecisionError> {
        let digest = rules.canonical_digest_with_registry(schemas)?;
        self.publish(
            RegisteredPolicy {
                rules,
                status,
                digest,
            },
            None,
        )
    }

    fn publish(
        &self,
        policy: RegisteredPolicy,
        verified: Option<VerifiedPolicy>,
    ) -> Result<RegisteredPolicy, DecisionError> {
        if self.require_examples && verified.is_none() {
            return Err(DecisionError::PolicyConflict(
                "production registration requires verified examples".into(),
            ));
        }
        let key = (policy.rules.id.clone(), policy.rules.version.clone());
        let mut policies = self
            .policies
            .write()
            .map_err(|_| DecisionError::PolicyConflict("registry lock poisoned".into()))?;
        if policies.contains_key(&key) {
            return Err(DecisionError::PolicyConflict(format!(
                "policy {}@{} already registered",
                key.0, key.1
            )));
        }
        if policy.status == PolicyStatus::Active {
            for entry in policies.values_mut() {
                let existing = &mut entry.registration;
                if existing.rules.id == policy.rules.id && existing.status == PolicyStatus::Active {
                    existing.status = PolicyStatus::Retired;
                }
            }
        }
        policies.insert(
            key,
            PolicyEntry {
                registration: policy.clone(),
                verified,
            },
        );
        Ok(policy)
    }

    pub fn get(&self, policy_id: &str, version: &str) -> Option<RegisteredPolicy> {
        self.policies.read().ok().and_then(|policies| {
            policies
                .get(&(policy_id.into(), version.into()))
                .map(|entry| entry.registration.clone())
        })
    }

    pub fn active(&self, policy_id: &str) -> Option<RegisteredPolicy> {
        let switches = self.kill_switches.read().ok()?;
        if switches.contains(policy_id) {
            return None;
        }
        self.policies.read().ok().and_then(|policies| {
            policies
                .values()
                .map(|entry| &entry.registration)
                .find(|policy| {
                    policy.rules.id == policy_id && policy.status == PolicyStatus::Active
                })
                .cloned()
        })
    }

    pub fn set_status(
        &self,
        policy_id: &str,
        version: &str,
        status: PolicyStatus,
    ) -> Result<RegisteredPolicy, DecisionError> {
        let mut policies = self
            .policies
            .write()
            .map_err(|_| DecisionError::PolicyConflict("registry lock poisoned".into()))?;
        let key = (policy_id.to_owned(), version.to_owned());
        let target = policies
            .get_mut(&key)
            .ok_or_else(|| DecisionError::PolicyNotFound(format!("{policy_id}@{version}")))?;
        if self.require_examples && target.verified.is_none() {
            return Err(DecisionError::PolicyConflict(
                "missing policy evidence".into(),
            ));
        }
        target.registration.status = status;
        let updated = target.registration.clone();
        if status == PolicyStatus::Active {
            for entry in policies.values_mut() {
                let policy = &mut entry.registration;
                if policy.rules.id == policy_id
                    && policy.rules.version != version
                    && policy.status == PolicyStatus::Active
                {
                    policy.status = PolicyStatus::Retired;
                }
            }
        }
        Ok(updated)
    }

    pub fn rollback(
        &self,
        policy_id: &str,
        version: &str,
    ) -> Result<RegisteredPolicy, DecisionError> {
        self.set_status(policy_id, version, PolicyStatus::Active)
    }

    pub fn set_kill_switch(&self, policy_id: &str, enabled: bool) -> Result<(), DecisionError> {
        if policy_id.trim().is_empty() {
            return Err(DecisionError::EmptyId);
        }
        let mut switches = self
            .kill_switches
            .write()
            .map_err(|_| DecisionError::PolicyConflict("registry lock poisoned".into()))?;
        if enabled {
            switches.insert(policy_id.into());
        } else {
            switches.remove(policy_id);
        }
        Ok(())
    }

    pub fn is_killed(&self, policy_id: &str) -> bool {
        self.kill_switches
            .read()
            .ok()
            .is_some_and(|switches| switches.contains(policy_id))
    }

    /// Selects a fixed policy version using an explicit rollout. The bucket is
    /// derived only from stable identifiers, so retries and recovery select the
    /// same version without relying on wall-clock randomness.
    pub fn select(
        &self,
        policy_id: &str,
        tenant_id: &str,
        application_id: &str,
        rollout: &PolicyRollout,
    ) -> Result<PolicySelection, DecisionError> {
        if tenant_id.trim().is_empty()
            || application_id.trim().is_empty()
            || matches!(rollout.target, RolloutTarget::Percentage(101..))
        {
            return Err(DecisionError::PolicyConflict(
                "invalid rollout scope or percentage".into(),
            ));
        }
        if rollout.policy_id != policy_id {
            return Err(DecisionError::PolicyNotFound(policy_id.into()));
        }
        if self.is_killed(policy_id) {
            return Err(DecisionError::PolicyConflict(
                "policy kill switch is enabled".into(),
            ));
        }
        let policy = self.get(policy_id, &rollout.version).ok_or_else(|| {
            DecisionError::PolicyNotFound(format!("{policy_id}@{}", rollout.version))
        })?;
        if !matches!(policy.status, PolicyStatus::Canary | PolicyStatus::Active) {
            return Err(DecisionError::PolicyConflict(
                "policy is not rolloutable".into(),
            ));
        }
        let key = format!(
            "{}:{}:{}:{}",
            rollout.salt, tenant_id, application_id, policy_id
        );
        let digest = sha2::Sha256::digest(key.as_bytes());
        let prefix: [u8; 8] = digest[..8].try_into().map_err(|_| {
            DecisionError::PolicyConflict("rollout digest is shorter than eight bytes".into())
        })?;
        let bucket = (u64::from_le_bytes(prefix) % 100) as u8;
        let eligible = match &rollout.target {
            RolloutTarget::Tenant(target) => target == tenant_id,
            RolloutTarget::Application(target) => target == application_id,
            RolloutTarget::Percentage(percent) => bucket < *percent,
            RolloutTarget::Allowlist(entries) => {
                entries.contains(&(tenant_id.to_owned(), application_id.to_owned()))
            }
        };
        if !eligible {
            let active = self
                .active(policy_id)
                .ok_or_else(|| DecisionError::PolicyNotFound(policy_id.into()))?;
            return Ok(PolicySelection {
                policy_id: policy_id.into(),
                version: active.rules.version,
                digest: active.digest,
                bucket,
            });
        }
        Ok(PolicySelection {
            policy_id: policy_id.into(),
            version: policy.rules.version,
            digest: policy.digest,
            bucket,
        })
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ProbabilityRequest {
    pub policy_id: String,
    pub policy_version: String,
    pub input: OrchestrationValue,
    pub seed: Option<u64>,
    pub max_samples: u32,
}

/// Request-scoped identity and resource limits propagated to a probability
/// backend. The legacy `ProbabilityRequest` remains intentionally small so
/// existing backend implementations keep compiling. New callers should use
/// `DecisionProbabilityBackend::evaluate_probability_with_context` whenever
/// the operation is part of an orchestration run.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ProbabilityRequestContext {
    pub tenant_id: String,
    pub request_id: String,
    pub trace_id: String,
    pub span_id: String,
    pub deadline_unix_ms: Option<u64>,
    pub budget: BudgetSnapshot,
    pub idempotency_key: Option<String>,
    pub replay_digest: Option<String>,
}

impl ProbabilityRequestContext {
    pub fn for_policy(
        policy_id: &str,
        policy_version: &str,
        seed: Option<u64>,
        max_samples: u32,
    ) -> Self {
        Self {
            tenant_id: "decision".into(),
            request_id: format!("decision:{policy_id}"),
            trace_id: format!("decision:{policy_id}"),
            span_id: policy_version.into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(max_samples.max(1), 60_000),
            idempotency_key: Some(format!("{policy_id}:{policy_version}:{seed:?}")),
            replay_digest: Some(format!("{policy_id}:{policy_version}")),
        }
    }

    /// Validate the request identity before a probability backend can admit
    /// work. These fields bind receipts and replay records to their original
    /// tenant and orchestration request.
    pub fn validate(&self) -> Result<(), DecisionError> {
        if self.tenant_id.trim().is_empty()
            || self.request_id.trim().is_empty()
            || self.trace_id.trim().is_empty()
            || self.span_id.trim().is_empty()
            || self
                .idempotency_key
                .as_deref()
                .is_some_and(|key| key.trim().is_empty())
            || self
                .replay_digest
                .as_deref()
                .is_some_and(|digest| digest.trim().is_empty())
        {
            return Err(DecisionError::InvalidInput(
                "probability request context identity must not be empty".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ProbabilityResult {
    pub output: OrchestrationValue,
    pub seed: Option<u64>,
    pub samples: u32,
    pub replay_digest: String,
}

impl ProbabilityResult {
    /// Checks the response against the request that admitted it. This keeps
    /// sample accounting and replay identity consistent across local and
    /// remote FSM backends.
    pub fn validate_for(&self, request: &ProbabilityRequest) -> Result<(), DecisionError> {
        if request.max_samples == 0 || self.samples == 0 || self.samples > request.max_samples {
            return Err(DecisionError::Probability(
                "probability response exceeds the admitted sample budget".into(),
            ));
        }
        if self.seed != request.seed {
            return Err(DecisionError::Probability(
                "probability response seed differs from the admitted seed".into(),
            ));
        }
        if self.replay_digest.trim().is_empty() {
            return Err(DecisionError::Probability(
                "probability response is missing replay identity".into(),
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait DecisionProbabilityBackend: Send + Sync {
    async fn evaluate_probability(
        &self,
        request: ProbabilityRequest,
    ) -> Result<ProbabilityResult, DecisionError>;

    async fn evaluate_probability_with_context(
        &self,
        request: ProbabilityRequest,
        _context: ProbabilityRequestContext,
    ) -> Result<ProbabilityResult, DecisionError> {
        self.evaluate_probability(request).await
    }

    /// Look up the original operation without sampling again. A missing
    /// receipt is inconclusive even if the original worker has disappeared.
    async fn reconcile_probability_with_context(
        &self,
        _request: ProbabilityRequest,
        context: ProbabilityRequestContext,
    ) -> Result<ProbabilityResult, DecisionError> {
        Err(DecisionError::OutcomeUnknown {
            reason: "probability backend has no receipt lookup".into(),
            retryable: false,
            operation_id: context.idempotency_key,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConflictStrategy {
    HighestPriority,
    FirstMatch,
    Collect,
    ErrorOnTie,
    DenyOverrides,
    PermitOverrides,
    MostSpecific,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DecisionError {
    #[error("decision id must not be empty")]
    EmptyId,
    #[error("decision version must not be empty")]
    EmptyVersion,
    #[error("rule id must not be empty")]
    EmptyRuleId,
    #[error("duplicate rule id {0}")]
    DuplicateRule(String),
    #[error("decision table column path must not be empty")]
    EmptyTableColumn,
    #[error("duplicate decision table column {0}")]
    DuplicateTableColumn(String),
    #[error("decision table row id must not be empty")]
    EmptyTableRowId,
    #[error("duplicate decision table row id {0}")]
    DuplicateTableRow(String),
    #[error("decision table row {row} has {actual} values, expected {expected}")]
    TableRowWidth {
        row: String,
        actual: usize,
        expected: usize,
    },
    #[error("input validation failed: {0}")]
    InvalidInput(String),
    #[error("output validation failed: {0}")]
    InvalidOutput(String),
    #[error("decision has conflicting matches at priority {0}")]
    Conflict(i32),
    #[error("predicate evaluation budget exceeded")]
    PredicateBudgetExceeded,
    #[error("decision replay does not match the recorded result")]
    ReplayMismatch,
    #[error("probability backend failed: {0}")]
    Probability(String),
    #[error("decision outcome is unknown: {reason}")]
    OutcomeUnknown {
        reason: String,
        retryable: bool,
        operation_id: Option<String>,
    },
    #[error("policy registry conflict: {0}")]
    PolicyConflict(String),
    #[error("policy not found: {0}")]
    PolicyNotFound(String),
    #[error("fact snapshot error: {0}")]
    Snapshot(String),
    #[error("fact snapshot compare-and-set conflict for {snapshot_id}")]
    SnapshotCas { snapshot_id: String },
    #[error("invalid score")]
    InvalidScore,
    #[error("invalid decision cache: {0}")]
    InvalidCache(String),
    #[error("invalid temporal rule: {0}")]
    Temporal(String),
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn canonical_digest<T: serde::Serialize>(value: &T) -> Result<String, DecisionError> {
    let bytes = serde_json::to_vec(value).map_err(|error| {
        DecisionError::Snapshot(format!("canonical serialization failed: {error}"))
    })?;
    Ok(sha256_hex(&bytes))
}

fn canonical_value_digest(value: &OrchestrationValue) -> Result<String, DecisionError> {
    canonical_digest(value)
}

static FILE_WRITE_SEQUENCE: AtomicU64 = AtomicU64::new(1);

fn namespace_path(root: PathBuf, kind: &str, namespace: &str) -> PathBuf {
    root.join("decision")
        .join(kind)
        .join(sha256_hex(namespace.as_bytes()))
}

fn read_json_record<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, String> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|error| error.to_string())
}

fn atomic_write_json<T: serde::Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let bytes = serde_json::to_vec(value).map_err(|error| error.to_string())?;
    let parent = path
        .parent()
        .ok_or_else(|| "file path has no parent".to_owned())?;
    fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    let sequence = FILE_WRITE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let temporary = parent.join(format!(
        ".{}.{}.{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("record"),
        std::process::id(),
        sequence
    ));
    let result = (|| {
        let mut file = File::create(&temporary).map_err(|error| error.to_string())?;
        file.write_all(&bytes).map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        fs::rename(&temporary, path).map_err(|error| error.to_string())?;
        sync_directory(parent).map_err(|error| error.to_string())
    })();
    let _ = fs::remove_file(&temporary);
    result
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

struct FileDecisionLock {
    // Keep the descriptor open. Removing a lock file would let a contender
    // lock a different inode while a previous waiter still holds this one.
    _file: File,
}

impl FileDecisionLock {
    fn acquire(target: &Path) -> Result<Self, String> {
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        if target
            .with_extension("lock")
            .try_exists()
            .map_err(|e| e.to_string())?
        {
            return Err("legacy decision lock present; drain old writers before migration".into());
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(target.with_extension("lck"))
            .map_err(|error| error.to_string())?;
        for _ in 0..500 {
            match file.try_lock() {
                Ok(()) => return Ok(Self { _file: file }),
                Err(std::fs::TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(10)),
                Err(std::fs::TryLockError::Error(error)) => return Err(error.to_string()),
            }
        }
        Err("timed out waiting for decision file lock".into())
    }
}

fn redact_value(
    value: &OrchestrationValue,
    path: &str,
    fields: &std::collections::BTreeSet<&str>,
    replacement: &str,
) -> (OrchestrationValue, Vec<String>) {
    if !path.is_empty() && fields.contains(path) {
        return (OrchestrationValue::text(replacement), vec![path.into()]);
    }
    match value {
        OrchestrationValue::Map(values) => {
            let mut redacted_fields = Vec::new();
            let mapped = values
                .iter()
                .map(|(key, child)| {
                    let child_path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    let (value, mut fields) = redact_value(child, &child_path, fields, replacement);
                    redacted_fields.append(&mut fields);
                    (key.clone(), value)
                })
                .collect();
            (OrchestrationValue::Map(mapped), redacted_fields)
        }
        OrchestrationValue::List(values) => {
            let mut redacted_fields = Vec::new();
            let mapped = values
                .iter()
                .enumerate()
                .map(|(index, child)| {
                    let child_path = if path.is_empty() {
                        index.to_string()
                    } else {
                        format!("{path}.{index}")
                    };
                    let (value, mut fields) = redact_value(child, &child_path, fields, replacement);
                    redacted_fields.append(&mut fields);
                    value
                })
                .collect();
            (OrchestrationValue::List(mapped), redacted_fields)
        }
        _ => (value.clone(), Vec::new()),
    }
}

impl DecisionTable {
    pub fn validate(&self) -> Result<(), DecisionError> {
        self.validate_with_registry(&SchemaRegistry::default())
    }
    pub fn validate_with_registry(&self, schemas: &SchemaRegistry) -> Result<(), DecisionError> {
        schemas
            .admit(&self.input_schema)
            .map_err(|e| DecisionError::InvalidInput(e.to_string()))?;
        if self.id.trim().is_empty() {
            return Err(DecisionError::EmptyId);
        }
        if self.version.trim().is_empty() {
            return Err(DecisionError::EmptyVersion);
        }
        let mut columns = std::collections::BTreeSet::new();
        for column in &self.columns {
            if column.trim().is_empty() {
                return Err(DecisionError::EmptyTableColumn);
            }
            if !columns.insert(column) {
                return Err(DecisionError::DuplicateTableColumn(column.clone()));
            }
        }
        let mut rows = std::collections::BTreeSet::new();
        for row in &self.rows {
            if row.id.trim().is_empty() {
                return Err(DecisionError::EmptyTableRowId);
            }
            if !rows.insert(row.id.clone()) {
                return Err(DecisionError::DuplicateTableRow(row.id.clone()));
            }
            if row.values.len() != self.columns.len() {
                return Err(DecisionError::TableRowWidth {
                    row: row.id.clone(),
                    actual: row.values.len(),
                    expected: self.columns.len(),
                });
            }
            schemas
                .validate(&self.output_schema, &row.output)
                .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?;
        }
        schemas
            .validate(&self.output_schema, &self.default_output)
            .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?;
        Ok(())
    }

    /// Lowers the table into the canonical RuleSet representation. This keeps
    /// conflict resolution, predicate budgets, explanations and replay
    /// behavior identical for tables and hand-authored rules.
    pub fn to_ruleset(&self) -> Result<RuleSet, DecisionError> {
        self.to_ruleset_with_registry(&SchemaRegistry::default())
    }

    pub fn to_ruleset_with_registry(
        &self,
        schemas: &SchemaRegistry,
    ) -> Result<RuleSet, DecisionError> {
        self.validate_with_registry(schemas)?;
        let rules = self
            .rows
            .iter()
            .map(|row| {
                let predicates = self
                    .columns
                    .iter()
                    .zip(row.values.iter())
                    .map(|(path, value)| Predicate::Equals {
                        path: path.clone(),
                        value: value.clone(),
                    })
                    .collect();
                Rule {
                    id: row.id.clone(),
                    priority: row.priority,
                    predicate: Predicate::All(predicates),
                    output: row.output.clone(),
                }
            })
            .collect();
        Ok(RuleSet {
            id: self.id.clone(),
            version: self.version.clone(),
            input_schema: self.input_schema.clone(),
            output_schema: self.output_schema.clone(),
            rules,
            default_output: self.default_output.clone(),
        })
    }

    pub fn evaluate_with(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
    ) -> Result<DecisionResult, DecisionError> {
        self.to_ruleset()?.evaluate_with(input, strategy)
    }
}

impl RuleSet {
    /// Stable digest of the validated policy. The digest is based on the
    /// canonical JSON representation and is suitable for replay/audit keys.
    pub fn canonical_digest(&self) -> Result<String, DecisionError> {
        self.canonical_digest_with_registry(&SchemaRegistry::default())
    }

    pub fn canonical_digest_with_registry(
        &self,
        schemas: &SchemaRegistry,
    ) -> Result<String, DecisionError> {
        self.validate_with_registry(schemas)?;
        let bytes = serde_json::to_vec(self).map_err(|error| {
            DecisionError::Probability(format!("policy serialization failed: {error}"))
        })?;
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(bytes);
        Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    pub fn validate(&self) -> Result<(), DecisionError> {
        self.validate_with_registry(&SchemaRegistry::default())
    }
    pub fn validate_with_registry(&self, schemas: &SchemaRegistry) -> Result<(), DecisionError> {
        schemas
            .admit(&self.input_schema)
            .map_err(|e| DecisionError::InvalidInput(e.to_string()))?;
        if self.id.trim().is_empty() {
            return Err(DecisionError::EmptyId);
        }
        if self.version.trim().is_empty() {
            return Err(DecisionError::EmptyVersion);
        }
        let mut ids = std::collections::BTreeSet::new();
        for rule in &self.rules {
            if rule.id.trim().is_empty() {
                return Err(DecisionError::EmptyRuleId);
            }
            if !ids.insert(rule.id.clone()) {
                return Err(DecisionError::DuplicateRule(rule.id.clone()));
            }
            schemas
                .validate(&self.output_schema, &rule.output)
                .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?;
        }
        schemas
            .validate(&self.output_schema, &self.default_output)
            .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?;
        compiled::validate_predicates(self)
    }

    pub fn evaluate(&self, input: &OrchestrationValue) -> Result<DecisionResult, DecisionError> {
        self.evaluate_with(input, ConflictStrategy::HighestPriority)
    }

    pub fn evaluate_with(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
    ) -> Result<DecisionResult, DecisionError> {
        self.evaluate_with_budget(input, strategy, 4096, 128)
    }

    pub fn evaluate_with_budget(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
        max_predicate_nodes: usize,
        max_predicate_depth: usize,
    ) -> Result<DecisionResult, DecisionError> {
        self.evaluate_registered(
            input,
            strategy,
            max_predicate_nodes,
            max_predicate_depth,
            &SchemaRegistry::default(),
        )
    }

    pub fn evaluate_registered(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
        max_predicate_nodes: usize,
        max_predicate_depth: usize,
        schemas: &SchemaRegistry,
    ) -> Result<DecisionResult, DecisionError> {
        self.validate_with_registry(schemas)?;
        let references = RuleLookup::new(&self.rules);
        let mut rules = self.rules.iter().collect::<Vec<_>>();
        if !matches!(strategy, ConflictStrategy::FirstMatch) {
            rules.sort_by(|left, right| {
                let ordering = if matches!(strategy, ConflictStrategy::MostSpecific) {
                    predicate_specificity(&right.predicate)
                        .cmp(&predicate_specificity(&left.predicate))
                } else {
                    std::cmp::Ordering::Equal
                };
                ordering
                    .then(right.priority.cmp(&left.priority))
                    .then(left.id.cmp(&right.id))
            });
        }
        self.evaluate_ordered(
            input,
            strategy,
            schemas,
            (max_predicate_nodes, max_predicate_depth),
            rules.into_iter().enumerate(),
            |_, rule, remaining| {
                Ok(predicate_matches_budget(
                    &rule.predicate,
                    input,
                    0,
                    remaining,
                    max_predicate_depth,
                    Some((&references, &self.rules)),
                )? == Some(true))
            },
        )
    }

    fn evaluate_ordered<'a>(
        &'a self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
        schemas: &SchemaRegistry,
        budget: (usize, usize),
        order: impl ExactSizeIterator<Item = (usize, &'a Rule)>,
        matches_rule: impl Fn(usize, &Rule, &mut usize) -> Result<bool, DecisionError>,
    ) -> Result<DecisionResult, DecisionError> {
        let (mut remaining_nodes, depth) = budget;
        if remaining_nodes == 0 || depth == 0 {
            return Err(DecisionError::PredicateBudgetExceeded);
        }
        schemas
            .validate(&self.input_schema, input)
            .map_err(|e| DecisionError::InvalidInput(e.to_string()))?;
        let mut evaluated_rules = Vec::with_capacity(order.len());
        let mut matched = Vec::new();
        let mut output = None;
        for (i, rule) in order {
            evaluated_rules.push(rule.id.clone());
            if matches_rule(i, rule, &mut remaining_nodes)? {
                matched.push(RuleMatch {
                    rule_id: rule.id.clone(),
                    priority: rule.priority,
                });
                if output.is_none() {
                    output = Some(rule.output.clone());
                }
                if matches!(strategy, ConflictStrategy::FirstMatch) {
                    break;
                }
            }
        }
        let output = match strategy {
            ConflictStrategy::HighestPriority
            | ConflictStrategy::FirstMatch
            | ConflictStrategy::MostSpecific => {
                output.unwrap_or_else(|| self.default_output.clone())
            }
            ConflictStrategy::Collect => {
                if matched.is_empty() {
                    self.default_output.clone()
                } else {
                    let matched_ids = matched
                        .iter()
                        .map(|entry| entry.rule_id.as_str())
                        .collect::<std::collections::BTreeSet<_>>();
                    OrchestrationValue::List(
                        self.rules
                            .iter()
                            .filter(|rule| matched_ids.contains(rule.id.as_str()))
                            .map(|rule| rule.output.clone())
                            .collect(),
                    )
                }
            }
            ConflictStrategy::ErrorOnTie => {
                if matched.len() > 1 && matched[0].priority == matched[1].priority {
                    return Err(DecisionError::Conflict(matched[0].priority));
                }
                output.unwrap_or_else(|| self.default_output.clone())
            }
            ConflictStrategy::DenyOverrides => select_override_output(
                &matched,
                &self.rules,
                output,
                &["deny", "denied", "reject"],
                &self.default_output,
            ),
            ConflictStrategy::PermitOverrides => select_override_output(
                &matched,
                &self.rules,
                output,
                &["permit", "permitted", "allow", "approve"],
                &self.default_output,
            ),
        };
        schemas
            .validate(&self.output_schema, &output)
            .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?;
        Ok(DecisionResult {
            output,
            explanation: DecisionExplanation {
                matched,
                evaluated_rules,
                policy_version: self.version.clone(),
            },
        })
    }

    /// Runs a candidate policy in read-only shadow mode. Neither policy may
    /// execute an action here. The caller can persist the comparison as an
    /// audit record or use it to drive an explicitly authorized experiment.
    pub fn shadow_evaluate(
        &self,
        candidate: &Self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
    ) -> Result<ShadowEvaluation, DecisionError> {
        self.shadow_with_registry(candidate, input, strategy, &SchemaRegistry::default())
    }
    pub fn shadow_with_registry(
        &self,
        candidate: &Self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
        schemas: &SchemaRegistry,
    ) -> Result<ShadowEvaluation, DecisionError> {
        let primary = self.evaluate_registered(input, strategy, 4096, 128, schemas)?;
        let candidate_result =
            candidate.evaluate_registered(input, strategy, 4096, 128, schemas)?;
        Ok(ShadowEvaluation {
            primary_policy_id: self.id.clone(),
            primary_policy_version: self.version.clone(),
            candidate_policy_id: candidate.id.clone(),
            candidate_policy_version: candidate.version.clone(),
            output_equal: primary.output == candidate_result.output,
            matched_rules_equal: primary.explanation.matched
                == candidate_result.explanation.matched,
            primary,
            candidate: candidate_result,
        })
    }

    pub fn record(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
    ) -> Result<DecisionRecord, DecisionError> {
        self.record_with_registry(input, strategy, &SchemaRegistry::default())
    }
    pub fn record_with_registry(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
        schemas: &SchemaRegistry,
    ) -> Result<DecisionRecord, DecisionError> {
        Ok(DecisionRecord {
            policy_id: self.id.clone(),
            policy_version: self.version.clone(),
            input: input.clone(),
            result: self.evaluate_registered(input, strategy, 4096, 128, schemas)?,
        })
    }

    pub fn replay(
        &self,
        record: &DecisionRecord,
        strategy: ConflictStrategy,
    ) -> Result<DecisionResult, DecisionError> {
        self.replay_with_registry(record, strategy, &SchemaRegistry::default())
    }
    pub fn replay_with_registry(
        &self,
        record: &DecisionRecord,
        strategy: ConflictStrategy,
        schemas: &SchemaRegistry,
    ) -> Result<DecisionResult, DecisionError> {
        if record.policy_id != self.id || record.policy_version != self.version {
            return Err(DecisionError::ReplayMismatch);
        }
        let result = self.evaluate_registered(&record.input, strategy, 4096, 128, schemas)?;
        if result != record.result {
            return Err(DecisionError::ReplayMismatch);
        }
        Ok(result)
    }

    pub fn diff(&self, other: &Self) -> Result<DecisionDiff, DecisionError> {
        self.diff_with_registry(other, &SchemaRegistry::default())
    }
    pub fn diff_with_registry(
        &self,
        other: &Self,
        schemas: &SchemaRegistry,
    ) -> Result<DecisionDiff, DecisionError> {
        self.validate_with_registry(schemas)?;
        other.validate_with_registry(schemas)?;
        if self.id != other.id {
            return Err(DecisionError::ReplayMismatch);
        }
        let left = self
            .rules
            .iter()
            .map(|rule| (rule.id.as_str(), rule))
            .collect::<BTreeMap<_, _>>();
        let right = other
            .rules
            .iter()
            .map(|rule| (rule.id.as_str(), rule))
            .collect::<BTreeMap<_, _>>();
        let added_rules = right
            .keys()
            .filter(|id| !left.contains_key(*id))
            .map(|id| (*id).into())
            .collect();
        let removed_rules = left
            .keys()
            .filter(|id| !right.contains_key(*id))
            .map(|id| (*id).into())
            .collect();
        let changed_rules = left
            .keys()
            .filter(|id| right.contains_key(*id) && right.get(*id) != left.get(*id))
            .map(|id| (*id).into())
            .collect();
        Ok(DecisionDiff {
            policy_id: self.id.clone(),
            from_version: self.version.clone(),
            to_version: other.version.clone(),
            added_rules,
            removed_rules,
            changed_rules,
        })
    }
}

fn predicate_specificity(predicate: &Predicate) -> usize {
    match predicate {
        Predicate::Always => 0,
        Predicate::All(predicates) | Predicate::Any(predicates) => {
            predicates.iter().map(predicate_specificity).sum()
        }
        Predicate::Not(predicate) => predicate_specificity(predicate),
        _ => 1,
    }
}

fn select_override_output(
    matched: &[RuleMatch],
    rules: &[Rule],
    fallback: Option<OrchestrationValue>,
    labels: &[&str],
    default_output: &OrchestrationValue,
) -> OrchestrationValue {
    let selected = matched.iter().find_map(|matched| {
        rules
            .iter()
            .find(|rule| rule.id == matched.rule_id)
            .and_then(|rule| match &rule.output {
                OrchestrationValue::Text(text)
                    if labels.iter().any(|label| text.eq_ignore_ascii_case(label)) =>
                {
                    Some(rule.output.clone())
                }
                OrchestrationValue::Map(values) => {
                    values.get("decision").and_then(|value| match value {
                        OrchestrationValue::Text(text)
                            if labels.iter().any(|label| text.eq_ignore_ascii_case(label)) =>
                        {
                            Some(rule.output.clone())
                        }
                        _ => None,
                    })
                }
                _ => None,
            })
    });
    selected
        .or(fallback)
        .unwrap_or_else(|| default_output.clone())
}

/// A missing fact or unsupported ordering is not a negative answer.
/// Only True selects a rule. Use Exists for explicit absence checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PredicateTruth {
    True,
    False,
    Unknown,
}

impl Predicate {
    pub fn evaluate_truth(
        &self,
        input: &OrchestrationValue,
        max_nodes: usize,
        max_depth: usize,
    ) -> Result<PredicateTruth, DecisionError> {
        let mut remaining = max_nodes;
        Ok(
            match predicate_matches_budget(self, input, 0, &mut remaining, max_depth, None)? {
                Some(true) => PredicateTruth::True,
                Some(false) => PredicateTruth::False,
                None => PredicateTruth::Unknown,
            },
        )
    }
}

struct RuleLookup(BTreeMap<String, usize>);
impl RuleLookup {
    fn new(rules: &[Rule]) -> Self {
        Self(
            rules
                .iter()
                .enumerate()
                .map(|(i, r)| (r.id.clone(), i))
                .collect(),
        )
    }
    fn find<'a>(&self, id: &str, rules: &'a [Rule]) -> Option<&'a Predicate> {
        rules.get(*self.0.get(id)?).map(|r| &r.predicate)
    }
}

fn predicate_matches_budget(
    predicate: &Predicate,
    input: &OrchestrationValue,
    depth: usize,
    remaining_nodes: &mut usize,
    max_depth: usize,
    refs: Option<(&RuleLookup, &[Rule])>,
) -> Result<Option<bool>, DecisionError> {
    expression::charge(depth, remaining_nodes, max_depth)?;
    let mut child = |p: &Predicate| {
        predicate_matches_budget(p, input, depth + 1, remaining_nodes, max_depth, refs)
    };
    Ok(match predicate {
        Predicate::RuleRef { rule_id } => {
            let target = refs
                .and_then(|(r, rules)| r.find(rule_id, rules))
                .ok_or_else(|| DecisionError::InvalidInput("unresolved rule reference".into()))?;
            child(target)?
        }
        Predicate::Numeric { left, op, right } => {
            let Some(a) = left.eval(input, depth + 1, remaining_nodes, max_depth)? else {
                return Ok(None);
            };
            let Some(b) = right.eval(input, depth + 1, remaining_nodes, max_depth)? else {
                return Ok(None);
            };
            a.numeric_cmp(&b).map(|order| op.accepts(order))
        }
        Predicate::Date { left, op, right } => {
            let Some(a) = left.eval(input, depth + 1, remaining_nodes, max_depth)? else {
                return Ok(None);
            };
            let Some(b) = right.eval(input, depth + 1, remaining_nodes, max_depth)? else {
                return Ok(None);
            };
            Some(op.accepts(a.cmp(&b)))
        }
        Predicate::DateWindow { value, start, end } => {
            let Some(v) = value.eval(input, depth + 1, remaining_nodes, max_depth)? else {
                return Ok(None);
            };
            let Some(lo) = start.eval(input, depth + 1, remaining_nodes, max_depth)? else {
                return Ok(None);
            };
            let Some(hi) = end.eval(input, depth + 1, remaining_nodes, max_depth)? else {
                return Ok(None);
            };
            (lo < hi).then_some(lo <= v && v < hi)
        }
        Predicate::Always => Some(true),
        Predicate::Equals { path, value } => value_at_path(input, path).map(|v| v == value),
        Predicate::LessThan { path, value } => value_at_path(input, path)
            .and_then(|v| compare_values(v, value))
            .map(|order| order.is_lt()),
        Predicate::GreaterThan { path, value } => value_at_path(input, path)
            .and_then(|v| compare_values(v, value))
            .map(|order| order.is_gt()),
        Predicate::Exists { path } => Some(value_at_path(input, path).is_some()),
        Predicate::In { path, values } => {
            value_at_path(input, path).map(|actual| values.contains(actual))
        }
        Predicate::Contains { path, value } => {
            value_at_path(input, path).and_then(|actual| match (actual, value) {
                (OrchestrationValue::List(values), needle) => Some(values.contains(needle)),
                (OrchestrationValue::Text(text), OrchestrationValue::Text(needle)) => {
                    Some(text.contains(needle))
                }
                _ => None,
            })
        }
        Predicate::StartsWith { path, prefix } => {
            value_at_path(input, path).and_then(|actual| match actual {
                OrchestrationValue::Text(text) => Some(text.starts_with(prefix)),
                _ => None,
            })
        }
        Predicate::Length { path, min, max } => value_at_path(input, path).and_then(|actual| {
            let length = match actual {
                OrchestrationValue::Text(text) => text.chars().count() as u64,
                OrchestrationValue::Bytes(bytes) => bytes.len() as u64,
                OrchestrationValue::List(values) => values.len() as u64,
                OrchestrationValue::Map(values) => values.len() as u64,
                _ => return None,
            };
            Some(
                min.is_none_or(|minimum| length >= minimum)
                    && max.is_none_or(|maximum| length <= maximum),
            )
        }),
        Predicate::All(predicates) | Predicate::Any(predicates) => {
            let all = matches!(predicate, Predicate::All(_));
            let mut result = Some(all);
            for p in predicates {
                match child(p)? {
                    Some(value) if value != all => return Ok(Some(value)),
                    None => result = None,
                    _ => {}
                }
            }
            result
        }
        Predicate::Not(predicate) => child(predicate)?.map(|b| !b),
    })
}

fn compare_values(
    left: &OrchestrationValue,
    right: &OrchestrationValue,
) -> Option<std::cmp::Ordering> {
    match (left, right) {
        (OrchestrationValue::Text(left), OrchestrationValue::Text(right)) => Some(left.cmp(right)),
        _ => left.numeric_cmp(right),
    }
}

fn value_at_path<'a>(value: &'a OrchestrationValue, path: &str) -> Option<&'a OrchestrationValue> {
    if path.is_empty() {
        return Some(value);
    }
    let mut current = value;
    for segment in path.split('.') {
        let OrchestrationValue::Map(map) = current else {
            return None;
        };
        current = map.get(segment)?;
    }
    Some(current)
}

pub fn object(
    entries: impl IntoIterator<Item = (impl Into<String>, OrchestrationValue)>,
) -> OrchestrationValue {
    OrchestrationValue::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect::<BTreeMap<_, _>>(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{SchemaDescriptor, SchemaKind, SchemaSource};
    use std::sync::atomic::{AtomicU64, Ordering};

    fn any(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    struct TestFactProvider {
        calls: AtomicU64,
    }

    #[async_trait::async_trait]
    impl ExternalFactProvider for TestFactProvider {
        async fn fetch(&self, request: FactRequest) -> Result<FactResponse, DecisionError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(FactResponse {
                value: Some(OrchestrationValue::text(request.fact_name)),
                source_version: "provider-v1".into(),
                unknown: None,
            })
        }
    }

    #[test]
    fn evaluates_highest_priority_rule_and_explains_matches() {
        let rules = RuleSet {
            id: "eligibility".into(),
            version: "2026-12-24".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![
                Rule {
                    id: "default".into(),
                    priority: 0,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("review"),
                },
                Rule {
                    id: "vip".into(),
                    priority: 10,
                    predicate: Predicate::Equals {
                        path: "customer.tier".into(),
                        value: OrchestrationValue::text("vip"),
                    },
                    output: OrchestrationValue::text("approve"),
                },
            ],
            default_output: OrchestrationValue::text("reject"),
        };
        let result = rules
            .evaluate(&object([(
                "customer",
                object([("tier", OrchestrationValue::text("vip"))]),
            )]))
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("approve"));
        assert_eq!(result.explanation.matched[0].rule_id, "vip");
        assert_eq!(result.explanation.policy_version, "2026-12-24");
    }

    #[test]
    fn conflict_policy_is_explicit_and_deterministic() {
        let rules = RuleSet {
            id: "policy".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![
                Rule {
                    id: "a".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("a"),
                },
                Rule {
                    id: "b".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("b"),
                },
            ],
            default_output: OrchestrationValue::text("default"),
        };
        assert!(matches!(
            rules.evaluate_with(&OrchestrationValue::Null, ConflictStrategy::ErrorOnTie),
            Err(DecisionError::Conflict(1))
        ));
        let collected = rules
            .evaluate_with(&OrchestrationValue::Null, ConflictStrategy::Collect)
            .unwrap();
        assert_eq!(
            collected.output,
            OrchestrationValue::List(vec![
                OrchestrationValue::text("a"),
                OrchestrationValue::text("b")
            ])
        );
    }

    #[test]
    fn first_match_uses_declaration_order_and_replay_is_strict() {
        let rules = RuleSet {
            id: "ordered".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![
                Rule {
                    id: "first".into(),
                    priority: 0,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("first"),
                },
                Rule {
                    id: "second".into(),
                    priority: 100,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("second"),
                },
            ],
            default_output: OrchestrationValue::text("default"),
        };
        let input = OrchestrationValue::Null;
        let result = rules
            .evaluate_with(&input, ConflictStrategy::FirstMatch)
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("first"));
        assert_eq!(result.explanation.evaluated_rules, vec!["first"]);
        let record = rules.record(&input, ConflictStrategy::FirstMatch).unwrap();
        assert!(rules.replay(&record, ConflictStrategy::FirstMatch).is_ok());
        let tampered = DecisionRecord {
            result: DecisionResult {
                output: OrchestrationValue::text("tampered"),
                ..record.result.clone()
            },
            ..record
        };
        assert_eq!(
            rules.replay(&tampered, ConflictStrategy::FirstMatch),
            Err(DecisionError::ReplayMismatch)
        );
    }

    #[test]
    fn restricted_expression_predicates_and_policy_digest_are_deterministic() {
        let rules = RuleSet {
            id: "expressions".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![Rule {
                id: "match".into(),
                priority: 1,
                predicate: Predicate::All(vec![
                    Predicate::GreaterThan {
                        path: "score".into(),
                        value: OrchestrationValue::Integer(10),
                    },
                    Predicate::In {
                        path: "tier".into(),
                        values: vec![
                            OrchestrationValue::text("gold"),
                            OrchestrationValue::text("vip"),
                        ],
                    },
                    Predicate::StartsWith {
                        path: "email".into(),
                        prefix: "ops@".into(),
                    },
                    Predicate::Length {
                        path: "tags".into(),
                        min: Some(1),
                        max: Some(3),
                    },
                ]),
                output: OrchestrationValue::text("allow"),
            }],
            default_output: OrchestrationValue::text("deny"),
        };
        let input = object([
            ("score", OrchestrationValue::Integer(11)),
            ("tier", OrchestrationValue::text("vip")),
            ("email", OrchestrationValue::text("ops@example.com")),
            (
                "tags",
                OrchestrationValue::List(vec![OrchestrationValue::text("oncall")]),
            ),
        ]);
        assert_eq!(
            rules.evaluate(&input).unwrap().output,
            OrchestrationValue::text("allow")
        );
        assert_eq!(
            rules.canonical_digest().unwrap(),
            rules.canonical_digest().unwrap()
        );
    }

    #[test]
    fn decision_table_lowers_to_rules_and_keeps_first_match_order() {
        let table = DecisionTable {
            id: "routing".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            columns: vec!["region".into(), "tier".into()],
            rows: vec![
                DecisionTableRow {
                    id: "eu-vip".into(),
                    priority: 1,
                    values: vec![
                        OrchestrationValue::text("eu"),
                        OrchestrationValue::text("vip"),
                    ],
                    output: OrchestrationValue::text("green"),
                },
                DecisionTableRow {
                    id: "eu-any".into(),
                    priority: 0,
                    values: vec![
                        OrchestrationValue::text("eu"),
                        OrchestrationValue::text("any"),
                    ],
                    output: OrchestrationValue::text("blue"),
                },
            ],
            default_output: OrchestrationValue::text("gray"),
        };
        let lowered = table.to_ruleset().unwrap();
        assert!(matches!(
            lowered.rules[0].predicate,
            Predicate::All(ref predicates) if predicates.len() == 2
        ));
        let result = table
            .evaluate_with(
                &object([
                    ("region", OrchestrationValue::text("eu")),
                    ("tier", OrchestrationValue::text("vip")),
                ]),
                ConflictStrategy::FirstMatch,
            )
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("green"));
        assert_eq!(result.explanation.evaluated_rules, vec!["eu-vip"]);
    }

    #[test]
    fn decision_table_rejects_duplicate_columns_and_wrong_row_width() {
        let table = DecisionTable {
            id: "invalid-table".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            columns: vec!["region".into(), "region".into()],
            rows: vec![DecisionTableRow {
                id: "row".into(),
                priority: 0,
                values: vec![OrchestrationValue::text("eu")],
                output: OrchestrationValue::Null,
            }],
            default_output: OrchestrationValue::Null,
        };
        assert_eq!(
            table.validate(),
            Err(DecisionError::DuplicateTableColumn("region".into()))
        );
        let mut width = table;
        width.columns = vec!["region".into(), "tier".into()];
        assert_eq!(
            width.validate(),
            Err(DecisionError::TableRowWidth {
                row: "row".into(),
                actual: 1,
                expected: 2,
            })
        );
    }

    #[test]
    fn policy_validation_rejects_outputs_that_do_not_match_the_declared_schema() {
        let text_output = SchemaDescriptor::native("output", 1, SchemaKind::Text).unwrap();
        let invalid_rule = RuleSet {
            id: "typed-policy".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: text_output.clone(),
            rules: vec![Rule {
                id: "invalid-rule".into(),
                priority: 0,
                predicate: Predicate::Always,
                output: OrchestrationValue::Null,
            }],
            default_output: OrchestrationValue::text("fallback"),
        };
        assert!(matches!(
            invalid_rule.validate(),
            Err(DecisionError::InvalidOutput(_))
        ));

        let invalid_default = RuleSet {
            id: "typed-policy".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: text_output.clone(),
            rules: vec![],
            default_output: OrchestrationValue::Null,
        };
        assert!(matches!(
            invalid_default.validate(),
            Err(DecisionError::InvalidOutput(_))
        ));

        let table = DecisionTable {
            id: "typed-table".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: text_output,
            columns: vec!["kind".into()],
            rows: vec![DecisionTableRow {
                id: "row".into(),
                priority: 0,
                values: vec![OrchestrationValue::text("x")],
                output: OrchestrationValue::Null,
            }],
            default_output: OrchestrationValue::text("fallback"),
        };
        assert!(matches!(
            table.validate(),
            Err(DecisionError::InvalidOutput(_))
        ));
    }

    #[test]
    fn activating_a_policy_retires_the_previous_version_even_across_v9_and_v10() {
        let registry = DecisionPolicyRegistry::default();
        let rule_set = |version: &str| RuleSet {
            id: "rollout".into(),
            version: version.into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![],
            default_output: OrchestrationValue::text(version),
        };
        let old = registry
            .register(rule_set("v9"), PolicyStatus::Active)
            .unwrap();
        let before = old
            .rules
            .record(&OrchestrationValue::Null, ConflictStrategy::FirstMatch)
            .unwrap();
        registry
            .register(rule_set("v10"), PolicyStatus::Canary)
            .unwrap();
        assert!(registry
            .set_status("rollout", "missing", PolicyStatus::Active)
            .is_err());
        assert_eq!(registry.active("rollout").unwrap(), old);
        let active = registry
            .set_status("rollout", "v10", PolicyStatus::Active)
            .unwrap();
        assert_eq!(registry.active("rollout").unwrap().rules.version, "v10");
        assert_eq!(
            registry.get("rollout", "v9").unwrap().status,
            PolicyStatus::Retired
        );
        assert!(active
            .rules
            .replay(&before, ConflictStrategy::FirstMatch)
            .is_err());
        assert_eq!(registry.rollback("rollout", "v9").unwrap(), old);
        assert_eq!(
            registry.get("rollout", "v10").unwrap().status,
            PolicyStatus::Retired
        );
        assert_eq!(
            old.rules
                .replay(&before, ConflictStrategy::FirstMatch)
                .unwrap(),
            before.result
        );
    }

    #[test]
    fn policy_switch_keeps_consistent_snapshots_under_concurrent_reads() {
        let registry = DecisionPolicyRegistry::default();
        let mut published = Vec::new();
        for version in ["v9", "v10"] {
            let policy = RuleSet {
                id: "rollout".into(),
                version: version.into(),
                input_schema: any("input"),
                output_schema: any("output"),
                rules: vec![Rule {
                    id: format!("rule-{version}"),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text(version),
                }],
                default_output: OrchestrationValue::Null,
            };
            let record = policy
                .record(&OrchestrationValue::Null, ConflictStrategy::FirstMatch)
                .unwrap();
            let entry = registry.register(policy, PolicyStatus::Active).unwrap();
            published.push((entry, record));
        }
        let start = std::sync::Barrier::new(5);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..512 {
                        let current = registry.active("rollout").unwrap();
                        let (expected, record) = published
                            .iter()
                            .find(|(entry, _)| entry.rules.version == current.rules.version)
                            .unwrap();
                        assert_eq!(&current, expected);
                        assert_eq!(
                            current
                                .rules
                                .replay(record, ConflictStrategy::FirstMatch)
                                .unwrap(),
                            record.result
                        );
                    }
                });
            }
            start.wait();
            for index in 0..512 {
                let version = &published[index % 2].0.rules.version;
                registry
                    .set_status("rollout", version, PolicyStatus::Active)
                    .unwrap();
                assert_eq!(&registry.active("rollout").unwrap().rules.version, version);
            }
        });
    }

    #[test]
    fn policy_registry_requires_explicit_promotion_and_keeps_digest() {
        let registry = DecisionPolicyRegistry::default();
        let rules = RuleSet {
            id: "rollout".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![],
            default_output: OrchestrationValue::text("deny"),
        };
        let draft = registry
            .register(rules.clone(), PolicyStatus::Draft)
            .unwrap();
        assert_eq!(draft.status, PolicyStatus::Draft);
        assert!(registry.active("rollout").is_none());
        let active = registry
            .set_status("rollout", "v1", PolicyStatus::Active)
            .unwrap();
        assert_eq!(registry.active("rollout"), Some(active.clone()));
        assert_eq!(active.digest, rules.canonical_digest().unwrap());
        assert!(matches!(
            registry.register(rules, PolicyStatus::Canary),
            Err(DecisionError::PolicyConflict(_))
        ));
    }

    #[test]
    fn input_adapter_and_snapshot_are_replay_stable_and_cas_protected() {
        let schema = any("input");
        let input = DefaultInputAdapter
            .adapt(
                object([("amount", OrchestrationValue::Integer(10))]),
                schema,
                InputAdaptationContext {
                    tenant_id: "tenant-a".into(),
                    source: "api".into(),
                    request_id: "request-1".into(),
                    logical_time: 42,
                },
            )
            .unwrap();
        assert_eq!(input.digest, canonical_value_digest(&input.value).unwrap());

        let snapshot = FactSnapshot::new(
            "snapshot-1",
            "tenant-a",
            1,
            42,
            BTreeMap::from([("risk".into(), OrchestrationValue::Integer(3))]),
            BTreeMap::from([("risk".into(), "risk-service@v2".into())]),
        )
        .unwrap();
        let store = InMemoryFactSnapshotStore::default();
        assert_eq!(store.put_if_absent(snapshot.clone()).unwrap(), snapshot);
        let mut conflicting = snapshot.clone();
        conflicting
            .facts
            .insert("risk".into(), OrchestrationValue::Integer(9));
        conflicting.digest = conflicting.canonical_digest().unwrap();
        assert!(matches!(
            store.put_if_absent(conflicting),
            Err(DecisionError::SnapshotCas { .. })
        ));
    }

    #[test]
    fn rollout_cache_governance_unknown_and_metrics_are_explicit() {
        let registry = DecisionPolicyRegistry::default();
        let rules = RuleSet {
            id: "policy".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![],
            default_output: OrchestrationValue::text("deny"),
        };
        registry.register(rules, PolicyStatus::Active).unwrap();
        let selection = registry
            .select(
                "policy",
                "tenant-a",
                "app",
                &PolicyRollout {
                    policy_id: "policy".into(),
                    version: "v1".into(),
                    target: RolloutTarget::Percentage(100),
                    salt: "stable".into(),
                },
            )
            .unwrap();
        assert_eq!(selection.version, "v1");

        let action = ActionProposal {
            action_id: "send".into(),
            kind: "email.send".into(),
            arguments: OrchestrationValue::Null,
            risk: ActionRisk::High,
            requires_approval: false,
            idempotency_key: "run-1:send".into(),
        };
        assert!(matches!(
            GovernancePolicy {
                high_risk_requires_approval: true,
                allowed_action_kinds: vec!["email.send".into()],
            }
            .authorize(&action),
            GovernanceDecision::RequireApproval { .. }
        ));

        let cache = InMemoryDecisionCache::default();
        let key = DecisionCacheKey {
            tenant_id: "tenant-a".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            input_digest: "input".into(),
            snapshot_digest: None,
        };
        let outcome = DecisionOutcome::Unknown(UnknownOutcome {
            reason: UnknownReason::DeadlineExceeded,
            retryable: true,
            explanation: "deadline".into(),
            input_digest: Some("input".into()),
            snapshot_id: None,
        });
        cache
            .put(
                key.clone(),
                CachedDecision {
                    outcome: outcome.clone(),
                    expires_at: 10,
                },
            )
            .unwrap();
        assert_eq!(cache.get(&key, 9).unwrap().outcome, outcome);
        assert!(cache.get(&key, 10).is_none());

        let metrics = DecisionMetrics::default();
        metrics.record_outcome(&outcome);
        metrics.record_cache_hit();
        metrics.record_conflict();
        metrics.record_budget_exceeded();
        metrics.record_external_unknown();
        metrics.record_latency(4);
        let metrics = metrics.snapshot();
        assert_eq!(metrics.unknowns, 1);
        assert_eq!(metrics.conflicts, 1);
        assert_eq!(metrics.budget_exceeded, 1);
        assert_eq!(metrics.external_unknowns, 1);
        assert_eq!(metrics.latency_ms, 4);
    }

    #[test]
    fn score_policy_and_calibration_are_deterministic() {
        let result = ScorePolicy {
            threshold: Some(0.5),
            tie_break: ConflictStrategy::FirstMatch,
        }
        .evaluate(
            vec![
                (OrchestrationValue::text("a"), 0.5),
                (OrchestrationValue::text("b"), 0.8),
            ],
            Some(vec![0.4, 0.8]),
        )
        .unwrap();
        assert_eq!(result.selected, Some(1));
        let report =
            calibrate_probabilities(&[0.0, 1.0, 0.5], &[false, true, true], "brier").unwrap();
        assert_eq!(report.sample_count, 3);
        assert!((report.brier_score - (0.25 / 3.0)).abs() < f64::EPSILON);
    }

    #[test]
    fn score_policy_enforces_probability_bounds_and_error_on_tie() {
        let policy = ScorePolicy {
            threshold: Some(0.0),
            tie_break: ConflictStrategy::ErrorOnTie,
        };
        assert!(matches!(
            policy.evaluate(
                vec![
                    (OrchestrationValue::text("a"), 1.0),
                    (OrchestrationValue::text("b"), 1.0),
                ],
                Some(vec![0.5, 0.5]),
            ),
            Err(DecisionError::Conflict(0))
        ));
        assert!(matches!(
            ScorePolicy::default()
                .evaluate(vec![(OrchestrationValue::text("a"), 1.0)], Some(vec![1.1]),),
            Err(DecisionError::InvalidScore)
        ));
        assert!(matches!(
            ScorePolicy {
                threshold: Some(f64::NAN),
                ..ScorePolicy::default()
            }
            .evaluate(vec![(OrchestrationValue::text("a"), 1.0)], None),
            Err(DecisionError::InvalidScore)
        ));
    }

    #[test]
    fn score_policy_first_match_keeps_declaration_order_for_ties() {
        let result = ScorePolicy {
            tie_break: ConflictStrategy::FirstMatch,
            ..ScorePolicy::default()
        }
        .evaluate(
            vec![
                (OrchestrationValue::text("first"), 1.0),
                (OrchestrationValue::text("second"), 1.0),
            ],
            None,
        )
        .unwrap();
        assert_eq!(result.selected, Some(0));

        let collected = ScorePolicy {
            tie_break: ConflictStrategy::Collect,
            ..ScorePolicy::default()
        }
        .evaluate(
            vec![
                (OrchestrationValue::text("first"), 1.0),
                (OrchestrationValue::text("second"), 1.0),
            ],
            None,
        )
        .unwrap();
        assert_eq!(collected.selected, None);
        assert_eq!(collected.selected_candidates, vec![0, 1]);
    }

    #[test]
    fn experiment_selection_is_stable_and_validates_arms() {
        let experiment = DecisionExperiment {
            id: "checkout-copy".into(),
            salt: "salt-v1".into(),
            arms: vec![
                ExperimentArm {
                    id: "control".into(),
                    policy_id: "checkout".into(),
                    policy_version: "v1".into(),
                    weight: 1,
                },
                ExperimentArm {
                    id: "candidate".into(),
                    policy_id: "checkout".into(),
                    policy_version: "v2".into(),
                    weight: 3,
                },
            ],
        };
        let first = experiment.select("tenant-a", "user-1").unwrap();
        let second = experiment.select("tenant-a", "user-1").unwrap();
        assert_eq!(first, second);
        assert!(first.bucket < first.total_weight);
        assert!(matches!(
            DecisionExperiment {
                arms: vec![ExperimentArm {
                    id: "control".into(),
                    policy_id: "checkout".into(),
                    policy_version: "v1".into(),
                    weight: 0,
                }],
                ..experiment
            }
            .validate(),
            Err(DecisionError::PolicyConflict(_))
        ));
    }

    #[test]
    fn shadow_evaluation_is_read_only_and_reports_differences() {
        let primary = RuleSet {
            id: "risk".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![Rule {
                id: "allow".into(),
                priority: 1,
                predicate: Predicate::Always,
                output: OrchestrationValue::text("allow"),
            }],
            default_output: OrchestrationValue::text("deny"),
        };
        let candidate = RuleSet {
            id: "risk".into(),
            version: "v2".into(),
            rules: vec![Rule {
                id: "deny".into(),
                priority: 1,
                predicate: Predicate::Always,
                output: OrchestrationValue::text("deny"),
            }],
            ..primary.clone()
        };
        let comparison = primary
            .shadow_evaluate(
                &candidate,
                &OrchestrationValue::Null,
                ConflictStrategy::FirstMatch,
            )
            .unwrap();
        assert!(!comparison.output_equal);
        assert!(!comparison.matched_rules_equal);
        assert_eq!(comparison.primary_policy_version, "v1");
        assert_eq!(comparison.candidate_policy_version, "v2");
    }

    #[test]
    fn temporal_rule_enforces_window_cooldown_and_count() {
        let rule = TemporalRule {
            valid_from: Some(10),
            valid_until: Some(100),
            cooldown_ms: Some(5),
            max_count: Some(2),
        };
        let mut state = TemporalState::default();
        assert!(!rule.apply(&mut state, 9).unwrap());
        assert!(rule.apply(&mut state, 10).unwrap());
        assert!(!rule.apply(&mut state, 12).unwrap());
        assert!(rule.apply(&mut state, 15).unwrap());
        assert!(!rule.apply(&mut state, 20).unwrap());
        assert_eq!(state.sequence, 2);
    }

    #[test]
    fn temporal_state_process_recovery_and_contention() {
        const ROOT: &str = "PARROT_TEMPORAL_TEST_DIR";
        const WORKER: &str = "PARROT_TEMPORAL_TEST_WORKER";
        if let Some(root) = std::env::var_os(ROOT) {
            let worker = std::env::var(WORKER).unwrap();
            let store = FileTemporalStateStore::new(&root);
            if worker == "owner" {
                let path = store.path_for("risk");
                let _guard = FileDecisionLock::acquire(&path).unwrap();
                atomic_write_json(
                    &path,
                    &TemporalState {
                        sequence: 1,
                        count: 1,
                        last_event_at: Some(1),
                    },
                )
                .unwrap();
                // Exit with the descriptor still locked and without running destructors.
                std::process::exit(0);
            }
            let state = TemporalState {
                sequence: 2,
                count: 2,
                last_event_at: Some(worker.parse().unwrap()),
            };
            if store.compare_and_set("risk", 1, state).unwrap() {
                File::create_new(PathBuf::from(root).join("winner")).unwrap();
            }
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let spawn = |worker: &str| {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::temporal_state_process_recovery_and_contention",
                ])
                .env(ROOT, root.path())
                .env(WORKER, worker)
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap()
        };
        assert!(spawn("owner").wait().unwrap().success());
        let store = FileTemporalStateStore::new(root.path());
        assert_eq!(store.load("risk").unwrap().unwrap().sequence, 1);
        let children: Vec<_> = (2..10).map(|id| spawn(&id.to_string())).collect();
        let statuses: Vec<_> = children
            .into_iter()
            .map(|mut c| c.wait().unwrap())
            .collect();
        assert!(statuses.iter().all(|status| status.success()));
        assert!(root.path().join("winner").is_file());
        let recovered = FileTemporalStateStore::new(root.path())
            .load("risk")
            .unwrap()
            .unwrap();
        assert_eq!((recovered.sequence, recovered.count), (2, 2));
        assert!((2..10).contains(&recovered.last_event_at.unwrap()));
    }

    #[test]
    fn temporal_legacy_writer_marker_blocks_migration_without_removal() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileTemporalStateStore::new(dir.path());
        let path = store.path_for("key");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let marker = path.with_extension("lock");
        fs::write(&marker, "pid=legacy").unwrap();
        let next = TemporalState {
            sequence: 1,
            ..Default::default()
        };
        assert!(matches!(
            store.compare_and_set("key", 0, next),
            Err(DecisionError::Temporal(_))
        ));
        assert_eq!(fs::read_to_string(marker).unwrap(), "pid=legacy");
        assert_eq!(store.load("key").unwrap(), None);
    }

    #[test]
    fn temporal_overflow_leaves_the_entire_state_unchanged() {
        let rule = TemporalRule {
            valid_from: None,
            valid_until: None,
            max_count: None,
            cooldown_ms: None,
        };
        for (sequence, count) in [(u64::MAX, 1), (1, u64::MAX)] {
            let mut state = TemporalState {
                sequence,
                count,
                last_event_at: Some(7),
            };
            let original = state.clone();
            assert!(matches!(
                rule.apply(&mut state, 8),
                Err(DecisionError::Temporal(_))
            ));
            assert_eq!(state, original);
        }
    }

    #[test]
    fn temporal_state_stores_enforce_sequence_cas_and_file_recovery() {
        let memory = InMemoryTemporalStateStore::default();
        assert!(memory
            .compare_and_set(
                "risk:tenant-a",
                0,
                TemporalState {
                    sequence: 1,
                    count: 1,
                    last_event_at: Some(10),
                },
            )
            .unwrap());
        assert!(!memory
            .compare_and_set(
                "risk:tenant-a",
                0,
                TemporalState {
                    sequence: 1,
                    count: 2,
                    last_event_at: Some(11),
                },
            )
            .unwrap());

        let directory = tempfile::tempdir().unwrap();
        let first = FileTemporalStateStore::new_in_namespace(directory.path(), "tenant-a");
        assert!(first
            .compare_and_set(
                "risk",
                0,
                TemporalState {
                    sequence: 1,
                    count: 1,
                    last_event_at: Some(10),
                },
            )
            .unwrap());
        let reopened = FileTemporalStateStore::new_in_namespace(directory.path(), "tenant-a");
        assert_eq!(reopened.load("risk").unwrap().unwrap().count, 1);
        assert!(!reopened
            .compare_and_set(
                "risk",
                0,
                TemporalState {
                    sequence: 1,
                    count: 2,
                    last_event_at: Some(11),
                },
            )
            .unwrap());
        assert!(reopened
            .compare_and_set(
                "risk",
                1,
                TemporalState {
                    sequence: 2,
                    count: 2,
                    last_event_at: Some(11),
                },
            )
            .unwrap());
    }

    #[test]
    fn external_unknown_retains_operation_and_never_promotes_retry() {
        struct Uncertain;
        #[async_trait::async_trait]
        impl ExternalFactProvider for Uncertain {
            fn allows_gateway_cache(&self) -> bool {
                false
            }
            async fn fetch(&self, request: FactRequest) -> Result<FactResponse, DecisionError> {
                if request.provider == "wrong" {
                    return Err(DecisionError::InvalidInput("private metadata".into()));
                }
                Err(DecisionError::OutcomeUnknown {
                    reason: "lost receipt".into(),
                    retryable: false,
                    operation_id: Some("original-operation".into()),
                })
            }
        }
        let metrics = Arc::new(DecisionMetrics::default());
        let gateway = ProviderFactGateway::new(Arc::new(Uncertain), ["read".into()])
            .with_metrics(metrics.clone());
        let mut request = FactRequest {
            provider: "risk".into(),
            fact_name: "score".into(),
            tenant_id: "tenant".into(),
            request_id: "request".into(),
            deadline: 10,
            now_unix_ms: 10,
            required_capability: "read".into(),
            idempotency_key: "stable".into(),
        };
        let fetch = |r| futures::executor::block_on(gateway.fetch(r));
        assert!(matches!(
            fetch(request.clone()),
            DecisionOutcome::Unknown(_)
        ));
        assert_eq!(
            metrics.external_snapshot(),
            ExternalFactMetricsSnapshot::default()
        );
        request.deadline += 1;
        assert!(
            matches!(fetch(request.clone()), DecisionOutcome::Unknown(UnknownOutcome {
            reason: UnknownReason::ExternalOutcomeUnknown { provider, operation_id: Some(id) },
            retryable: false, ..
        }) if provider == "risk" && id == "original-operation")
        );
        request.provider = "wrong".into();
        assert!(
            matches!(fetch(request), DecisionOutcome::Unknown(UnknownOutcome {
            reason: UnknownReason::SchemaMismatch, retryable: false, explanation, ..
        }) if !explanation.contains("private metadata"))
        );
        let s = metrics.external_snapshot();
        assert_eq!(
            (s.calls, s.unknowns, s.cache_hits, s.cache_misses),
            (2, 2, 0, 0)
        );
        assert_eq!(metrics.snapshot().external_unknowns, 2);
        assert_eq!(metrics.snapshot().evaluations, 0);
    }

    #[test]
    fn fact_gateway_enforces_capability_deadline_and_idempotency() {
        let provider = Arc::new(TestFactProvider {
            calls: AtomicU64::new(0),
        });
        let metrics = Arc::new(DecisionMetrics::default());
        let gateway = ProviderFactGateway::new(provider.clone(), ["facts.read".into()])
            .with_metrics(metrics.clone());
        let request = FactRequest {
            provider: "risk".into(),
            fact_name: "risk_score".into(),
            tenant_id: "tenant-a".into(),
            request_id: "req-1".into(),
            deadline: 100,
            now_unix_ms: 10,
            required_capability: "facts.read".into(),
            idempotency_key: "req-1:risk_score".into(),
        };
        let first = futures::executor::block_on(gateway.fetch(request.clone()));
        let second = futures::executor::block_on(gateway.fetch(request));
        assert!(matches!(first, DecisionOutcome::Decided { .. }));
        assert_eq!(first, second);
        let s = metrics.external_snapshot();
        assert_eq!(
            (s.calls, s.cache_hits, s.cache_misses, s.unknowns),
            (1, 1, 1, 0)
        );
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);

        let different_fact = futures::executor::block_on(gateway.fetch(FactRequest {
            fact_name: "credit_limit".into(),
            ..FactRequest {
                provider: "risk".into(),
                fact_name: "risk_score".into(),
                tenant_id: "tenant-a".into(),
                request_id: "req-1".into(),
                deadline: 100,
                now_unix_ms: 10,
                required_capability: "facts.read".into(),
                idempotency_key: "req-1:risk_score".into(),
            }
        }));
        assert!(matches!(
            different_fact,
            DecisionOutcome::Decided { result, .. }
                if result.output == OrchestrationValue::text("credit_limit")
        ));
        assert_eq!(provider.calls.load(Ordering::Relaxed), 2);

        let different_tenant = futures::executor::block_on(gateway.fetch(FactRequest {
            tenant_id: "tenant-b".into(),
            ..FactRequest {
                provider: "risk".into(),
                fact_name: "risk_score".into(),
                tenant_id: "tenant-a".into(),
                request_id: "req-1".into(),
                deadline: 100,
                now_unix_ms: 10,
                required_capability: "facts.read".into(),
                idempotency_key: "req-1:risk_score".into(),
            }
        }));
        assert!(matches!(
            different_tenant,
            DecisionOutcome::Decided { result, .. }
                if result.output == OrchestrationValue::text("risk_score")
        ));
        assert_eq!(provider.calls.load(Ordering::Relaxed), 3);

        let denied = futures::executor::block_on(gateway.fetch(FactRequest {
            required_capability: "facts.write".into(),
            ..FactRequest {
                provider: "risk".into(),
                fact_name: "risk_score".into(),
                tenant_id: "tenant-a".into(),
                request_id: "req-2".into(),
                deadline: 100,
                now_unix_ms: 10,
                required_capability: String::new(),
                idempotency_key: "req-2:risk_score".into(),
            }
        }));
        assert!(matches!(
            denied,
            DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::Other(_),
                ..
            })
        ));
        let timeout = futures::executor::block_on(gateway.fetch(FactRequest {
            deadline: 10,
            now_unix_ms: 10,
            idempotency_key: "req-3:risk_score".into(),
            ..FactRequest {
                provider: "risk".into(),
                fact_name: "risk_score".into(),
                tenant_id: "tenant-a".into(),
                request_id: "req-3".into(),
                deadline: 100,
                now_unix_ms: 0,
                required_capability: "facts.read".into(),
                idempotency_key: "unused".into(),
            }
        }));
        assert!(matches!(
            timeout,
            DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::DeadlineExceeded,
                retryable: true,
                ..
            })
        ));
    }

    #[test]
    fn fact_cache_checks_capability_and_rejects_misfiled_records() {
        let directory = tempfile::tempdir().unwrap();
        let file = FileFactCache::new(directory.path());
        let memory = InMemoryFactCache::default();
        let request = FactRequest {
            tenant_id: "a".into(),
            provider: "risk".into(),
            fact_name: "score".into(),
            request_id: "attempt-1".into(),
            idempotency_key: "operation".into(),
            required_capability: "private".into(),
            now_unix_ms: 1,
            deadline: 50,
        };
        let public = FactRequest {
            required_capability: "public".into(),
            ..request.clone()
        };
        let response = FactResponse {
            value: Some(OrchestrationValue::Integer(8)),
            source_version: "v1".into(),
            unknown: None,
        };
        for cache in [&memory as &dyn FactCache, &file] {
            cache.put(&request, response.clone(), 20).unwrap();
            assert_eq!(cache.get(&request, 2), Some(response.clone()));
            assert!(cache.get(&public, 2).is_none());
        }
        fs::copy(file.path_for(&request), file.path_for(&public)).unwrap();
        assert!(file.get(&public, 2).is_none());
        assert!(file.get(&request, 20).is_none());
    }

    #[test]
    fn file_fact_cache_survives_gateway_restart_and_expires_by_logical_time() {
        let directory = tempfile::tempdir().unwrap();
        let provider = Arc::new(TestFactProvider {
            calls: AtomicU64::new(0),
        });
        let cache = Arc::new(FileFactCache::new_in_namespace(
            directory.path(),
            "tenant-a",
        ));
        let gateway = ProviderFactGateway::new(provider.clone(), ["facts.read".into()])
            .with_cache(cache.clone())
            .with_cache_ttl_ms(50);
        let request = FactRequest {
            provider: "risk".into(),
            fact_name: "risk_score".into(),
            tenant_id: "tenant-a".into(),
            request_id: "req-1".into(),
            deadline: 1_000,
            now_unix_ms: 100,
            required_capability: "facts.read".into(),
            idempotency_key: "req-1:risk_score".into(),
        };
        let first = futures::executor::block_on(gateway.fetch(request.clone()));
        assert!(matches!(first, DecisionOutcome::Decided { .. }));
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);

        let restarted = ProviderFactGateway::new(provider.clone(), ["facts.read".into()])
            .with_cache(Arc::new(FileFactCache::new_in_namespace(
                directory.path(),
                "tenant-a",
            )))
            .with_cache_ttl_ms(50);
        let replay = futures::executor::block_on(restarted.fetch(FactRequest {
            request_id: "req-2".into(),
            now_unix_ms: 120,
            deadline: 1_000,
            ..request.clone()
        }));
        assert_eq!(replay, first);
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);

        let expired = futures::executor::block_on(restarted.fetch(FactRequest {
            request_id: "req-3".into(),
            now_unix_ms: 151,
            deadline: 1_000,
            ..request
        }));
        assert!(matches!(expired, DecisionOutcome::Decided { .. }));
        assert_eq!(provider.calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn policy_diff_rollback_kill_switch_and_redaction_are_auditable() {
        let mut old = RuleSet {
            id: "policy".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![Rule {
                id: "allow".into(),
                priority: 1,
                predicate: Predicate::Always,
                output: OrchestrationValue::text("yes"),
            }],
            default_output: OrchestrationValue::text("no"),
        };
        let mut newer = old.clone();
        newer.version = "v2".into();
        newer.rules[0].output = OrchestrationValue::text("review");
        let diff = old.diff(&newer).unwrap();
        assert_eq!(diff.changed_rules, vec!["allow"]);
        old.version = "v0".into();

        let registry = DecisionPolicyRegistry::default();
        registry
            .register(newer.clone(), PolicyStatus::Active)
            .unwrap();
        registry.register(old, PolicyStatus::Retired).unwrap();
        assert_eq!(
            registry.rollback("policy", "v0").unwrap().status,
            PolicyStatus::Active
        );
        assert_eq!(registry.active("policy").unwrap().rules.version, "v0");
        registry.set_kill_switch("policy", true).unwrap();
        assert!(registry.active("policy").is_none());
        assert!(registry.is_killed("policy"));

        let (redacted, fields) = RedactionPolicy {
            fields: vec!["customer.email".into()],
            replacement: "<hidden>".into(),
        }
        .redact(&object([(
            "customer",
            object([("email", OrchestrationValue::text("secret@example.test"))]),
        )]));
        assert_eq!(fields, vec!["customer.email"]);
        assert_eq!(
            value_at_path(&redacted, "customer.email"),
            Some(&OrchestrationValue::text("<hidden>"))
        );

        let input = DefaultInputAdapter
            .adapt(
                OrchestrationValue::text("input"),
                any("input"),
                InputAdaptationContext {
                    tenant_id: "tenant-a".into(),
                    source: "test".into(),
                    request_id: "request".into(),
                    logical_time: 1,
                },
            )
            .unwrap();
        let audit = DecisionAuditRecord::from_evaluation(
            "tenant-a",
            "trace-1",
            &input,
            None,
            &newer,
            &object([("email", OrchestrationValue::text("secret@example.test"))]),
            1,
            &RedactionPolicy {
                fields: vec!["email".into()],
                replacement: "<hidden>".into(),
            },
        )
        .unwrap();
        assert_eq!(audit.tenant_id, "tenant-a");
        assert_eq!(audit.redacted_fields, vec!["email"]);
        assert_ne!(
            audit.output_digest,
            canonical_value_digest(&OrchestrationValue::text("secret@example.test")).unwrap()
        );
    }

    #[test]
    fn cache_invalidation_is_scoped_to_policy_and_version() {
        let cache = InMemoryDecisionCache::default();
        let key_a = DecisionCacheKey {
            tenant_id: "tenant".into(),
            policy_id: "a".into(),
            policy_version: "v1".into(),
            input_digest: "x".into(),
            snapshot_digest: None,
        };
        let key_b = DecisionCacheKey {
            policy_id: "b".into(),
            ..key_a.clone()
        };
        let value = CachedDecision {
            outcome: DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::Other("test".into()),
                retryable: false,
                explanation: "test".into(),
                input_digest: None,
                snapshot_id: None,
            }),
            expires_at: 100,
        };
        cache.put(key_a.clone(), value.clone()).unwrap();
        cache.put(key_b.clone(), value).unwrap();
        cache.invalidate_policy("a", "v1");
        assert!(cache.get(&key_a, 1).is_none());
        assert!(cache.get(&key_b, 1).is_some());
    }

    #[test]
    fn schema_checker_and_extended_conflict_strategies_are_explicit() {
        let checker = SchemaChecker::new(
            SchemaDescriptor::native("input", 1, SchemaKind::Map).unwrap(),
            SchemaDescriptor::native("output", 1, SchemaKind::Text).unwrap(),
        )
        .with_action_arguments(SchemaDescriptor::native("action", 1, SchemaKind::Map).unwrap());
        assert!(checker
            .check_input(&OrchestrationValue::Map(BTreeMap::new()))
            .is_ok());
        assert!(checker
            .check_output(&OrchestrationValue::text("allow"))
            .is_ok());
        assert!(checker
            .check_action(&OrchestrationValue::Map(BTreeMap::new()))
            .is_ok());
        assert!(checker
            .check_output(&OrchestrationValue::Integer(1))
            .is_err());

        let rules = RuleSet {
            id: "access".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![
                Rule {
                    id: "broad-allow".into(),
                    priority: 10,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("allow"),
                },
                Rule {
                    id: "specific-deny".into(),
                    priority: 1,
                    predicate: Predicate::Equals {
                        path: "role".into(),
                        value: OrchestrationValue::text("blocked"),
                    },
                    output: OrchestrationValue::text("deny"),
                },
            ],
            default_output: OrchestrationValue::text("deny"),
        };
        let input = object([("role", OrchestrationValue::text("blocked"))]);
        assert_eq!(
            rules
                .evaluate_with(&input, ConflictStrategy::DenyOverrides)
                .unwrap()
                .output,
            OrchestrationValue::text("deny")
        );
        assert_eq!(
            rules
                .evaluate_with(&input, ConflictStrategy::PermitOverrides)
                .unwrap()
                .output,
            OrchestrationValue::text("allow")
        );
        assert_eq!(
            rules
                .evaluate_with(&input, ConflictStrategy::MostSpecific)
                .unwrap()
                .output,
            OrchestrationValue::text("deny")
        );
    }

    #[test]
    fn file_cache_survives_a_new_instance_and_invalidates_by_policy_version() {
        let directory = tempfile::tempdir().unwrap();
        let first = FileDecisionCache::new(directory.path());
        let key = DecisionCacheKey {
            tenant_id: "tenant-a".into(),
            policy_id: "policy-a".into(),
            policy_version: "v1".into(),
            input_digest: "input-digest".into(),
            snapshot_digest: Some("snapshot-digest".into()),
        };
        let value = CachedDecision {
            outcome: DecisionOutcome::Decided {
                result: DecisionResult {
                    output: OrchestrationValue::text("allow"),
                    explanation: DecisionExplanation {
                        matched: Vec::new(),
                        evaluated_rules: Vec::new(),
                        policy_version: "v1".into(),
                    },
                },
                actions: Vec::new(),
            },
            expires_at: 100,
        };
        first.put(key.clone(), value.clone()).unwrap();

        let second = FileDecisionCache::new(directory.path());
        assert_eq!(second.get(&key, 99), Some(value));
        assert!(second.get(&key, 100).is_none());
        first
            .put(
                key.clone(),
                CachedDecision {
                    outcome: DecisionOutcome::Unknown(UnknownOutcome {
                        reason: UnknownReason::Other("cached".into()),
                        retryable: false,
                        explanation: "cached".into(),
                        input_digest: None,
                        snapshot_id: None,
                    }),
                    expires_at: 200,
                },
            )
            .unwrap();
        second.invalidate_policy("policy-a", "v1");
        assert!(first.get(&key, 101).is_none());
    }

    #[test]
    fn file_cache_serializes_same_key_writers_without_corrupting_records() {
        let directory = tempfile::tempdir().unwrap();
        let cache = FileDecisionCache::new(directory.path());
        let key = DecisionCacheKey {
            tenant_id: "tenant-a".into(),
            policy_id: "policy".into(),
            policy_version: "v1".into(),
            input_digest: "input".into(),
            snapshot_digest: None,
        };
        let handles = (0..12)
            .map(|index| {
                let cache = cache.clone();
                let key = key.clone();
                std::thread::spawn(move || {
                    cache
                        .put(
                            key,
                            CachedDecision {
                                outcome: DecisionOutcome::Unknown(UnknownOutcome {
                                    reason: UnknownReason::Other(format!("writer-{index}")),
                                    retryable: true,
                                    explanation: "concurrent writer".into(),
                                    input_digest: None,
                                    snapshot_id: None,
                                }),
                                expires_at: 1_000,
                            },
                        )
                        .unwrap();
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            handle.join().unwrap();
        }
        let value = cache.get(&key, 1).expect("a complete cache record");
        assert!(matches!(value.outcome, DecisionOutcome::Unknown(_)));
    }

    #[test]
    fn snapshot_cas_rejects_changed_contents_with_unchanged_digest() {
        let dir = tempfile::tempdir().unwrap();
        let file = FileFactSnapshotStore::new(dir.path());
        let memory = InMemoryFactSnapshotStore::default();
        let valid =
            FactSnapshot::new("s", "tenant", 1, 1, BTreeMap::new(), BTreeMap::new()).unwrap();
        let mut corrupt = valid.clone();
        corrupt.version = 2;
        assert!(memory.put_if_absent(corrupt.clone()).is_err());
        assert!(file.put_if_absent(corrupt.clone()).is_err());
        file.put_if_absent(valid.clone()).unwrap();
        atomic_write_json(&file.path_for("s"), &corrupt).unwrap();
        assert!(file.get("s").is_none());
        assert!(file.put_if_absent(valid).is_err());
    }

    #[test]
    fn metrics_never_wrap_or_double_count_budgets() {
        let metrics = DecisionMetrics::default();
        metrics.record_evaluation(&Err(DecisionError::PredicateBudgetExceeded));
        metrics.record_latency(u64::MAX);
        metrics.record_latency(1);
        let sample = metrics.snapshot();
        assert_eq!(sample.evaluations, 1);
        assert_eq!(sample.unknowns, 1);
        assert_eq!(sample.budget_exceeded, 1);
        assert_eq!(sample.latency_ms, u64::MAX);
    }

    #[test]
    fn health_snapshot_uses_integer_rates_and_stable_reasons() {
        let metrics = DecisionMetrics::default();
        for _ in 0..2 {
            metrics.record_outcome(&DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::Other("test".into()),
                retryable: true,
                explanation: "test".into(),
                input_digest: None,
                snapshot_id: None,
            }));
        }
        metrics.record_outcome(&DecisionOutcome::Decided {
            result: DecisionResult {
                output: OrchestrationValue::Null,
                explanation: DecisionExplanation {
                    matched: Vec::new(),
                    evaluated_rules: Vec::new(),
                    policy_version: "v1".into(),
                },
            },
            actions: Vec::new(),
        });
        let health = metrics.health(&DecisionHealthPolicy {
            max_unknown_rate_ppm: 500_000,
            ..DecisionHealthPolicy::default()
        });
        assert_eq!(health.status, DecisionHealthStatus::NotReady);
        assert_eq!(health.reasons, vec!["decision unknown rate exceeded"]);
        assert_eq!(health.metrics.evaluations, 3);
    }

    #[test]
    fn file_snapshot_store_replays_and_rejects_same_id_with_changed_digest() {
        let directory = tempfile::tempdir().unwrap();
        let first = FileFactSnapshotStore::new_in_namespace(directory.path(), "tenant-a");
        let snapshot = FactSnapshot::new(
            "snapshot-1",
            "tenant-a",
            1,
            42,
            BTreeMap::from([("risk".into(), OrchestrationValue::Integer(3))]),
            BTreeMap::from([("risk".into(), "feature-service@v2".into())]),
        )
        .unwrap();
        first.put_if_absent(snapshot.clone()).unwrap();

        let second = FileFactSnapshotStore::new_in_namespace(directory.path(), "tenant-a");
        assert_eq!(second.get("snapshot-1"), Some(snapshot.clone()));
        assert_eq!(second.put_if_absent(snapshot.clone()).unwrap(), snapshot);

        let changed = FactSnapshot::new(
            "snapshot-1",
            "tenant-a",
            2,
            43,
            BTreeMap::from([("risk".into(), OrchestrationValue::Integer(9))]),
            BTreeMap::from([("risk".into(), "feature-service@v3".into())]),
        )
        .unwrap();
        assert!(matches!(
            first.put_if_absent(changed),
            Err(DecisionError::SnapshotCas { snapshot_id }) if snapshot_id == "snapshot-1"
        ));
    }

    #[test]
    fn file_snapshot_store_serializes_concurrent_same_id_cas_writes() {
        let directory = tempfile::tempdir().unwrap();
        let store = FileFactSnapshotStore::new_in_namespace(directory.path(), "tenant-a");
        let mut handles = Vec::new();
        for version in 1..=4 {
            let store = store.clone();
            handles.push(std::thread::spawn(move || {
                let snapshot = FactSnapshot::new(
                    "snapshot-concurrent",
                    "tenant-a",
                    version,
                    version,
                    BTreeMap::from([("risk".into(), OrchestrationValue::Integer(version as i64))]),
                    BTreeMap::from([("risk".into(), format!("feature-service@v{version}"))]),
                )
                .unwrap();
                store.put_if_absent(snapshot)
            }));
        }
        let results = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(DecisionError::SnapshotCas { .. })))
                .count(),
            3
        );
        assert!(store.get("snapshot-concurrent").is_some());
    }
}
