use crate::distribution::DistributionSpec;
use crate::error::FsmError;
use crate::guard::GuardExpr;
use crate::rng::hex_encode;
use crate::types::{Prob, StateKey, VarId, Weight};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// Event trigger for a transition or stochastic branch group.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "event", rename_all = "snake_case")]
pub enum Trigger {
    Event(String),
    Auto,
    Timeout,
    AnyEvent,
}

/// Declaration of a single state in the FSM.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct StateDefinition<S: StateKey> {
    pub state: S,
    #[serde(default)]
    pub final_state: bool,
    #[serde(default)]
    pub entry_actions: Vec<String>,
    #[serde(default)]
    pub exit_actions: Vec<String>,
    #[serde(default)]
    pub during_actions: Vec<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub completion_delay_ms: Option<u64>,
    #[serde(default)]
    pub description: Option<String>,
}

impl<S: StateKey> StateDefinition<S> {
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout_ms.map(Duration::from_millis)
    }

    pub fn completion_delay(&self) -> Option<Duration> {
        self.completion_delay_ms.map(Duration::from_millis)
    }
}

/// Declaration of a named random variable (machine-scoped).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RandomVarSpec {
    pub id: VarId,
    pub distribution: DistributionSpec,
    /// Optional context key to copy realized values into after a transition commits.
    #[serde(default)]
    pub bind_to_context: Option<String>,
}

/// Standard transition rule (deterministic by default, or governed by a multi-RV `GuardExpr`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct TransitionDefinition<S: StateKey> {
    pub id: String,
    pub from: S,
    pub to: S,
    pub trigger: Trigger,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_guard")]
    pub guard: GuardExpr,
    #[serde(default)]
    pub local_random_vars: Vec<RandomVarSpec>,
    #[serde(default)]
    pub actions: Vec<String>,
    #[serde(default)]
    pub description: Option<String>,
}

fn default_guard() -> GuardExpr {
    GuardExpr::Always
}

/// Weight or probability specification for one branch of a `StochasticBranchGroup`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BranchWeight {
    /// Explicit probability in `[0, 1]` (checked for conservation under Stay/Fallback/Fail).
    Prob(Prob),
    /// Non-negative relative weight (normalized across eligible branches).
    Weight(Weight),
    /// Dynamic evaluator returning a `Categorical` or scalar weight (uses `DistributionEvaluator`).
    Dynamic { evaluator: String },
}

/// Explicit policy for handling remaining probability mass when `sum(p_i) < 1` or some guards fail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", content = "fallback", rename_all = "snake_case")]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub enum RemainderPolicy<S: StateKey> {
    /// Normalize eligible branches so their weights sum to 1 (stay if 0 branches eligible).
    Renormalize,
    /// Remaining probability `1 - sum(eligible p_i)` stays in the current state (`transitioned = false`).
    Stay,
    /// Remaining probability routes to the given fallback state.
    Fallback(S),
    /// Fail immediately if eligible branches do not conserve total probability 1 or sum to 0.
    Fail,
}

/// One outcome branch inside a `StochasticBranchGroup`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct StochasticBranch<S: StateKey> {
    pub id: String,
    pub to: S,
    pub weight: BranchWeight,
    #[serde(default = "default_guard")]
    pub guard: GuardExpr,
    #[serde(default)]
    pub actions: Vec<String>,
}

/// Direct stochastic fan-out group (Form A sugar over an implicit conditional Categorical RV).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct StochasticBranchGroup<S: StateKey> {
    pub id: String,
    pub from: S,
    pub trigger: Trigger,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_guard")]
    pub guard: GuardExpr,
    #[serde(default)]
    pub local_random_vars: Vec<RandomVarSpec>,
    pub remainder: RemainderPolicy<S>,
    pub branches: Vec<StochasticBranch<S>>,
    #[serde(default)]
    pub description: Option<String>,
}

/// Serializable, declarative state machine definition (before compilation/freezing).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct StateMachineDefinition<S: StateKey> {
    pub machine_id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    pub initial_state: S,
    pub states: Vec<StateDefinition<S>>,
    #[serde(default)]
    pub random_vars: Vec<RandomVarSpec>,
    #[serde(default)]
    pub transitions: Vec<TransitionDefinition<S>>,
    #[serde(default)]
    pub stochastic_groups: Vec<StochasticBranchGroup<S>>,
}

/// Unified priority-sorted rule entry inside a compiled routing bucket.
#[derive(Debug, Clone)]
pub(crate) enum CompiledRule<S: StateKey> {
    Transition(TransitionDefinition<S>),
    StochasticGroup(StochasticBranchGroup<S>),
}

impl<S: StateKey> CompiledRule<S> {
    #[allow(dead_code)]
    pub fn id(&self) -> &str {
        match self {
            Self::Transition(t) => &t.id,
            Self::StochasticGroup(g) => &g.id,
        }
    }

    pub fn priority(&self) -> i32 {
        match self {
            Self::Transition(t) => t.priority,
            Self::StochasticGroup(g) => g.priority,
        }
    }

    pub fn is_stochastic(&self) -> bool {
        match self {
            Self::Transition(t) => t.guard.references_any_rv() || !t.local_random_vars.is_empty(),
            Self::StochasticGroup(_) => true,
        }
    }

    pub fn collect_vars(&self, out: &mut BTreeSet<VarId>) {
        match self {
            Self::Transition(t) => t.guard.collect_vars(out),
            Self::StochasticGroup(g) => {
                g.guard.collect_vars(out);
                for b in &g.branches {
                    b.guard.collect_vars(out);
                }
            }
        }
    }
}

/// Frozen, statically validated, pre-indexed state machine definition.
#[derive(Debug, Clone)]
pub struct CompiledMachine<S: StateKey> {
    definition: StateMachineDefinition<S>,
    definition_version: String,
    is_purely_deterministic: bool,
    states_by_key: BTreeMap<S, StateDefinition<S>>,
    rvs_by_id: BTreeMap<VarId, RandomVarSpec>,
    rv_topo_order: Vec<VarId>,
    /// Group-scoped local RVs indexed by `(from_state, trigger)`.
    bucket_local_rvs: BTreeMap<(S, Trigger), BTreeMap<VarId, RandomVarSpec>>,
    /// Combined topological order (machine + bucket local RVs) per `(from_state, trigger)`.
    bucket_rv_topo: BTreeMap<(S, Trigger), Vec<VarId>>,
    /// Pre-indexed rules grouped by `(from_state, trigger)` sorted by descending priority.
    routing_table: BTreeMap<(S, Trigger), Vec<CompiledRule<S>>>,
    /// Per-bucket flag indicating whether any rule in `(from_state, trigger)` is stochastic.
    bucket_stochastic: BTreeMap<(S, Trigger), bool>,
}

impl<S: StateKey> CompiledMachine<S> {
    pub fn compile(
        definition: StateMachineDefinition<S>,
        max_expr_depth: usize,
        max_rvs_per_step: usize,
    ) -> Result<(Self, crate::error::ValidationReport), FsmError> {
        let (report, rv_topo_order, bucket_rv_topo) =
            crate::validator::validate_definition(&definition, max_expr_depth, max_rvs_per_step);
        if !report.is_valid() {
            return Err(FsmError::Validation(report));
        }

        let definition_version = compute_fingerprint(&definition)?;

        let mut states_by_key = BTreeMap::new();
        for st in &definition.states {
            states_by_key.insert(st.state.clone(), st.clone());
        }

        let mut rvs_by_id = BTreeMap::new();
        for rv in &definition.random_vars {
            rvs_by_id.insert(rv.id.clone(), rv.clone());
        }

        let mut bucket_local_rvs: BTreeMap<(S, Trigger), BTreeMap<VarId, RandomVarSpec>> =
            BTreeMap::new();
        type RawBucketMap<T> = BTreeMap<(T, Trigger), Vec<(usize, CompiledRule<T>)>>;
        let mut raw_buckets: RawBucketMap<S> = BTreeMap::new();
        let mut seq = 0usize;
        for t in &definition.transitions {
            if !t.local_random_vars.is_empty() {
                let entry = bucket_local_rvs
                    .entry((t.from.clone(), t.trigger.clone()))
                    .or_default();
                for rv in &t.local_random_vars {
                    entry.insert(rv.id.clone(), rv.clone());
                }
            }
            raw_buckets
                .entry((t.from.clone(), t.trigger.clone()))
                .or_default()
                .push((seq, CompiledRule::Transition(t.clone())));
            seq += 1;
        }
        for g in &definition.stochastic_groups {
            if !g.local_random_vars.is_empty() {
                let entry = bucket_local_rvs
                    .entry((g.from.clone(), g.trigger.clone()))
                    .or_default();
                for rv in &g.local_random_vars {
                    entry.insert(rv.id.clone(), rv.clone());
                }
            }
            raw_buckets
                .entry((g.from.clone(), g.trigger.clone()))
                .or_default()
                .push((seq, CompiledRule::StochasticGroup(g.clone())));
            seq += 1;
        }

        let mut routing_table = BTreeMap::new();
        let mut bucket_stochastic = BTreeMap::new();
        let mut any_stochastic = !definition.random_vars.is_empty()
            || !definition.stochastic_groups.is_empty()
            || !bucket_local_rvs.is_empty();

        for (key, mut entries) in raw_buckets {
            // Higher priority wins; ties break deterministically by declaration order.
            entries.sort_by(|(seq_a, a), (seq_b, b)| {
                b.priority()
                    .cmp(&a.priority())
                    .then_with(|| seq_a.cmp(seq_b))
            });
            let rules: Vec<CompiledRule<S>> = entries.into_iter().map(|(_, r)| r).collect();
            let is_stoch = rules.iter().any(CompiledRule::is_stochastic);
            if is_stoch {
                any_stochastic = true;
            }
            bucket_stochastic.insert(key.clone(), is_stoch);
            routing_table.insert(key, rules);
        }

        Ok((
            Self {
                definition,
                definition_version,
                is_purely_deterministic: !any_stochastic,
                states_by_key,
                rvs_by_id,
                rv_topo_order,
                bucket_local_rvs,
                bucket_rv_topo,
                routing_table,
                bucket_stochastic,
            },
            report,
        ))
    }

    pub fn definition(&self) -> &StateMachineDefinition<S> {
        &self.definition
    }

    pub fn machine_id(&self) -> &str {
        &self.definition.machine_id
    }

    pub fn definition_version(&self) -> &str {
        &self.definition_version
    }

    pub(crate) fn bind_handler_revision(&mut self, revision: u64) -> Result<(), FsmError> {
        if revision == 0 {
            return Err(FsmError::InvalidArgument(
                "handler revision must be positive".into(),
            ));
        }
        let mut digest = Sha256::new();
        digest.update(b"parrot.fsm.handlers.v1");
        digest.update(compute_fingerprint(&self.definition)?.as_bytes());
        digest.update(revision.to_be_bytes());
        self.definition_version = hex_encode(&digest.finalize()[..16]);
        Ok(())
    }

    pub fn initial_state(&self) -> &S {
        &self.definition.initial_state
    }

    /// Returns `true` when the machine declares zero random variables and zero stochastic groups,
    /// enabling the zero-RNG, zero-TrialScope deterministic fast path.
    pub fn is_purely_deterministic(&self) -> bool {
        self.is_purely_deterministic
    }

    pub fn state_def(&self, state: &S) -> Option<&StateDefinition<S>> {
        self.states_by_key.get(state)
    }

    pub fn all_states(&self) -> impl Iterator<Item = &S> {
        self.states_by_key.keys()
    }

    pub fn rv_spec(&self, var_id: &str) -> Option<&RandomVarSpec> {
        self.rvs_by_id.get(var_id)
    }

    pub fn rv_spec_in_bucket(
        &self,
        from: &S,
        trigger: &Trigger,
        var_id: &str,
    ) -> Option<&RandomVarSpec> {
        if let Some(local) = self
            .bucket_local_rvs
            .get(&(from.clone(), trigger.clone()))
            .and_then(|m| m.get(var_id))
        {
            return Some(local);
        }
        if matches!(trigger, Trigger::Event(_)) {
            if let Some(local) = self
                .bucket_local_rvs
                .get(&(from.clone(), Trigger::AnyEvent))
                .and_then(|m| m.get(var_id))
            {
                return Some(local);
            }
        }
        self.rvs_by_id.get(var_id)
    }

    pub fn rv_topo_order(&self) -> &[VarId] {
        &self.rv_topo_order
    }

    pub fn rv_topo_order_for_bucket(&self, from: &S, trigger: &Trigger) -> &[VarId] {
        self.bucket_rv_topo
            .get(&(from.clone(), trigger.clone()))
            .map(Vec::as_slice)
            .unwrap_or(&self.rv_topo_order)
    }

    pub(crate) fn exact_rules_slice(&self, from: &S, trigger: &Trigger) -> &[CompiledRule<S>] {
        self.routing_table
            .get(&(from.clone(), trigger.clone()))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub(crate) fn rules_for(&self, from: &S, trigger: &Trigger) -> Vec<&CompiledRule<S>> {
        let mut out = Vec::new();
        if let Some(exact) = self.routing_table.get(&(from.clone(), trigger.clone())) {
            out.extend(exact.iter());
        }
        if matches!(trigger, Trigger::Event(_)) {
            if let Some(any) = self.routing_table.get(&(from.clone(), Trigger::AnyEvent)) {
                out.extend(any.iter());
            }
            // Keep unified descending priority across exact event + AnyEvent
            if out.len() > 1 {
                out.sort_by_key(|a| std::cmp::Reverse(a.priority()));
            }
        }
        out
    }

    pub(crate) fn is_bucket_stochastic(&self, from: &S, trigger: &Trigger) -> bool {
        if self.is_purely_deterministic {
            return false;
        }
        let exact = self
            .bucket_stochastic
            .get(&(from.clone(), trigger.clone()))
            .copied()
            .unwrap_or(false);
        if exact {
            return true;
        }
        if matches!(trigger, Trigger::Event(_)) {
            return self
                .bucket_stochastic
                .get(&(from.clone(), Trigger::AnyEvent))
                .copied()
                .unwrap_or(false);
        }
        false
    }

    pub fn required_action_names(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for st in &self.definition.states {
            names.extend(st.entry_actions.iter().cloned());
            names.extend(st.exit_actions.iter().cloned());
            names.extend(st.during_actions.iter().cloned());
        }
        for t in &self.definition.transitions {
            names.extend(t.actions.iter().cloned());
        }
        for g in &self.definition.stochastic_groups {
            for b in &g.branches {
                names.extend(b.actions.iter().cloned());
            }
        }
        names
    }

    pub fn required_condition_evaluators(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for t in &self.definition.transitions {
            t.guard.collect_custom_evaluators(&mut names);
        }
        for g in &self.definition.stochastic_groups {
            g.guard.collect_custom_evaluators(&mut names);
            for b in &g.branches {
                b.guard.collect_custom_evaluators(&mut names);
            }
        }
        names
    }

    pub fn required_distribution_evaluators(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for rv in &self.definition.random_vars {
            collect_dist_evaluators(&rv.distribution, &mut names);
        }
        for t in &self.definition.transitions {
            for rv in &t.local_random_vars {
                collect_dist_evaluators(&rv.distribution, &mut names);
            }
        }
        for g in &self.definition.stochastic_groups {
            for rv in &g.local_random_vars {
                collect_dist_evaluators(&rv.distribution, &mut names);
            }
            for b in &g.branches {
                if let BranchWeight::Dynamic { evaluator } = &b.weight {
                    names.insert(evaluator.clone());
                }
            }
        }
        names
    }
}

fn collect_dist_evaluators(dist: &DistributionSpec, out: &mut BTreeSet<String>) {
    match dist {
        DistributionSpec::Dynamic { evaluator, .. } => {
            out.insert(evaluator.clone());
        }
        DistributionSpec::Conditional {
            branches, default, ..
        } => {
            for (_, d) in branches {
                collect_dist_evaluators(d, out);
            }
            collect_dist_evaluators(default, out);
        }
        _ => {}
    }
}

fn compute_fingerprint<S: StateKey>(def: &StateMachineDefinition<S>) -> Result<String, FsmError> {
    let bytes = serde_json::to_vec(def)
        .map_err(|e| FsmError::Internal(format!("failed to fingerprint definition: {}", e)))?;
    let digest = Sha256::digest(&bytes);
    Ok(hex_encode(&digest[..16]))
}
