use crate::definition::{
    BranchWeight, CompiledRule, RemainderPolicy, StochasticBranchGroup, Trigger,
};
use crate::engine::StateMachineEngine;
use crate::error::FsmError;
use crate::rng::{DecisionRecord, SeededSource};
use crate::snapshot::{InstanceSnapshot, InstanceStatus};
use crate::spi::EvalContext;
use crate::types::{ExactProb, FsmContext, InputMap, Rational, RvValue, StateKey, VarId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Instant;

#[cfg(feature = "sim-parallel")]
use rayon::prelude::*;

/// Resource budget for exact analytical Belief-State inference.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExactInferenceBudget {
    pub max_joint_states: usize,
    pub max_rv_support: usize,
    pub expand_auto_steps: bool,
    pub max_auto_iterations: usize,
}

impl Default for ExactInferenceBudget {
    fn default() -> Self {
        Self {
            max_joint_states: 65_536,
            max_rv_support: 1_024,
            expand_auto_steps: true,
            max_auto_iterations: 64,
        }
    }
}

/// Exact probability distribution over next states for a single `(state, event)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct StepDistribution<S: StateKey> {
    pub from_state: S,
    pub event: String,
    pub exact: bool,
    pub joint_states_evaluated: usize,
    pub probabilities: BTreeMap<S, ExactProb>,
}

impl<S: StateKey> StepDistribution<S> {
    pub fn prob_of(&self, state: &S) -> f64 {
        self.probabilities
            .get(state)
            .map(ExactProb::to_f64)
            .unwrap_or(0.0)
    }

    pub fn exact_prob_of(&self, state: &S) -> ExactProb {
        self.probabilities
            .get(state)
            .copied()
            .unwrap_or(ExactProb::ZERO)
    }
}

/// Belief state: probability distribution vector over states `S`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct BeliefState<S: StateKey> {
    pub exact: bool,
    pub distribution: BTreeMap<S, ExactProb>,
}

impl<S: StateKey> BeliefState<S> {
    pub fn point(state: S) -> Self {
        let mut distribution = BTreeMap::new();
        distribution.insert(state, ExactProb::ONE);
        Self {
            exact: true,
            distribution,
        }
    }

    pub fn prob_of(&self, state: &S) -> f64 {
        self.distribution
            .get(state)
            .map(ExactProb::to_f64)
            .unwrap_or(0.0)
    }

    pub fn exact_prob_of(&self, state: &S) -> ExactProb {
        self.distribution
            .get(state)
            .copied()
            .unwrap_or(ExactProb::ZERO)
    }
}

/// One event step for belief-state evolution or Monte Carlo simulation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventStep {
    pub event: String,
    #[serde(default)]
    pub input: InputMap,
}

impl EventStep {
    pub fn new(event: impl Into<String>) -> Self {
        Self {
            event: event.into(),
            input: InputMap::new(),
        }
    }

    pub fn with_input(mut self, input: InputMap) -> Self {
        self.input = input;
        self
    }
}

/// Simulation plan: either a fixed sequence of events or a repeated event until absorption.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum SimulationPlan {
    Sequence { steps: Vec<EventStep> },
    RepeatUntilTerminal { event: EventStep, max_steps: usize },
}

/// Side-effect policy during simulation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SimActionMode {
    /// Do not execute action handlers (pure routing + RV sampling; fastest & zero side effects).
    DryRunNoActions,
    /// Execute exit/transition/entry action handlers against each trial's isolated cloned context
    /// (enables multi-step context-evolving simulations without touching real persistence).
    PureContextActions,
}

/// Step-count quantiles (`P50`, `P95`, `P99`) for Monte Carlo simulation rollouts.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StepPercentiles {
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
}

/// Per-terminal absorbing state statistics: probability estimate + step distribution to reach it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AbsorbingStateStats {
    pub estimate: StateEstimate,
    pub mean_steps: f64,
    pub step_percentiles: StepPercentiles,
}

/// Configuration for Monte Carlo simulation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationConfig {
    pub trials: usize,
    pub seed: u64,
    pub max_trace_samples: usize,
    pub parallel: bool,
    pub action_mode: SimActionMode,
}

impl Default for SimulationConfig {
    fn default() -> Self {
        Self {
            trials: 10_000,
            seed: 42,
            max_trace_samples: 5,
            parallel: true,
            action_mode: SimActionMode::DryRunNoActions,
        }
    }
}

/// Estimated probability + 95% Wilson Score confidence interval for one state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StateEstimate {
    pub count: usize,
    pub probability: f64,
    pub ci95_low: f64,
    pub ci95_high: f64,
}

/// Sampled trace captured during simulation for visual inspection/debugging.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct SimulatedTrace<S: StateKey> {
    pub trial_index: usize,
    pub states: Vec<S>,
    pub decisions: Vec<DecisionRecord>,
}

/// Aggregated statistical report from Monte Carlo simulation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct SimulationReport<S: StateKey> {
    pub trials: usize,
    pub seed: u64,
    pub elapsed_ms: u64,
    pub final_distribution: BTreeMap<S, StateEstimate>,
    pub absorbing_distribution: BTreeMap<S, StateEstimate>,
    pub absorbing_stats: BTreeMap<S, AbsorbingStateStats>,
    pub transition_counts: BTreeMap<String, usize>,
    pub mean_steps: f64,
    pub step_percentiles: StepPercentiles,
    pub sample_traces: Vec<SimulatedTrace<S>>,
}

impl<S: StateKey> SimulationReport<S> {
    pub fn prob_of(&self, state: &S) -> f64 {
        self.final_distribution
            .get(state)
            .map(|e| e.probability)
            .unwrap_or(0.0)
    }
}

impl<S: StateKey, C: FsmContext> StateMachineEngine<S, C> {
    /// Computes the exact analytical next-state probability distribution for `(state, event)`
    /// over discrete RV DAGs and arbitrary multi-RV logical `GuardExpr` combinations.
    pub fn step_distribution(
        &self,
        state: &S,
        event: &str,
        ctx: &C,
        input: &InputMap,
        budget: ExactInferenceBudget,
    ) -> Result<StepDistribution<S>, FsmError> {
        if self.compiled.state_def(state).is_none() {
            return Err(FsmError::StateNotFound(state.as_wire_str().into_owned()));
        }
        let trigger = Trigger::Event(event.to_owned());
        let (mut dist, mut exact, mut evaluated) =
            self.exact_bucket_distribution(state, &trigger, Some(event), ctx, input, budget)?;

        if budget.expand_auto_steps {
            let mut remaining = budget;
            remaining.max_joint_states = budget.max_joint_states.saturating_sub(evaluated);
            let (expanded, auto_exact, auto_evals) =
                self.expand_auto_closure(dist, ctx, input, remaining)?;
            dist = expanded;
            exact &= auto_exact;
            evaluated += auto_evals;
        }

        Ok(StepDistribution {
            from_state: state.clone(),
            event: event.to_owned(),
            exact,
            joint_states_evaluated: evaluated,
            probabilities: dist,
        })
    }

    /// Propagates a `BeliefState<S>` through a sequence of events: `pi_{t+1} = pi_t * P(e_t)`.
    pub fn evolve_belief(
        &self,
        initial: &BeliefState<S>,
        events: &[EventStep],
        ctx: &C,
        budget: ExactInferenceBudget,
    ) -> Result<BeliefState<S>, FsmError> {
        let mut current = initial.clone();
        let mut remaining = budget;
        for ev in events {
            let mut next_dist: BTreeMap<S, ExactProb> = BTreeMap::new();
            let mut all_exact = current.exact;

            for (state, state_prob) in &current.distribution {
                if state_prob.to_f64() <= 0.0 {
                    continue;
                }
                let is_final = self
                    .compiled
                    .state_def(state)
                    .map(|d| d.final_state)
                    .unwrap_or(false);
                if is_final {
                    add_mass(&mut next_dist, state.clone(), *state_prob);
                    continue;
                }
                let step = self.step_distribution(state, &ev.event, ctx, &ev.input, remaining)?;
                remaining.max_joint_states -= step.joint_states_evaluated;
                all_exact &= step.exact;
                for (to_state, trans_prob) in step.probabilities {
                    let prod = state_prob.mul(trans_prob);
                    all_exact &= prod.is_exact();
                    add_mass(&mut next_dist, to_state, prod);
                }
            }

            current = BeliefState {
                exact: all_exact,
                distribution: next_dist,
            };
        }
        Ok(current)
    }

    /// Runs `config.trials` side-effect-free Monte Carlo rollouts from `initial_state`.
    pub fn simulate(
        &self,
        initial_state: &S,
        plan: &SimulationPlan,
        ctx: &C,
        config: SimulationConfig,
    ) -> Result<SimulationReport<S>, FsmError> {
        if self.compiled.state_def(initial_state).is_none() {
            return Err(FsmError::StateNotFound(
                initial_state.as_wire_str().into_owned(),
            ));
        }
        if config.trials == 0 {
            return Err(FsmError::InvalidArgument("trials must be > 0".into()));
        }

        let started = Instant::now();
        let run_one = |trial_idx: usize| -> Result<SingleTrialOutcome<S>, FsmError> {
            self.run_single_sim_trial(
                initial_state,
                plan,
                ctx,
                config.seed,
                trial_idx,
                trial_idx < config.max_trace_samples,
                config.action_mode,
            )
        };

        let outcomes: Vec<SingleTrialOutcome<S>> = {
            #[cfg(feature = "sim-parallel")]
            if config.parallel && config.trials >= 256 {
                (0..config.trials)
                    .into_par_iter()
                    .map(run_one)
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                (0..config.trials)
                    .map(run_one)
                    .collect::<Result<Vec<_>, _>>()?
            }

            #[cfg(not(feature = "sim-parallel"))]
            {
                (0..config.trials)
                    .map(run_one)
                    .collect::<Result<Vec<_>, _>>()?
            }
        };

        let mut final_counts: BTreeMap<S, usize> = BTreeMap::new();
        let mut absorbing_counts: BTreeMap<S, usize> = BTreeMap::new();
        let mut absorbing_steps: BTreeMap<S, Vec<usize>> = BTreeMap::new();
        let mut transition_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut all_step_counts: Vec<usize> = Vec::with_capacity(config.trials);
        let mut total_steps = 0usize;
        let mut sample_traces = Vec::new();

        for (idx, out) in outcomes.into_iter().enumerate() {
            *final_counts.entry(out.final_state.clone()).or_insert(0) += 1;
            if out.absorbed {
                *absorbing_counts.entry(out.final_state.clone()).or_insert(0) += 1;
                absorbing_steps
                    .entry(out.final_state.clone())
                    .or_default()
                    .push(out.steps_taken);
            }
            for tid in out.transitions_taken {
                *transition_counts.entry(tid).or_insert(0) += 1;
            }
            total_steps += out.steps_taken;
            all_step_counts.push(out.steps_taken);
            if let Some(trace) = out.trace {
                sample_traces.push(SimulatedTrace {
                    trial_index: idx,
                    states: trace.0,
                    decisions: trace.1,
                });
            }
        }

        let n = config.trials;
        let final_distribution = final_counts
            .into_iter()
            .map(|(s, c)| (s, wilson_estimate(c, n)))
            .collect();
        let absorbing_distribution: BTreeMap<S, StateEstimate> = absorbing_counts
            .into_iter()
            .map(|(s, c)| (s, wilson_estimate(c, n)))
            .collect();
        let absorbing_stats = absorbing_distribution
            .iter()
            .map(|(s, est)| {
                let mut steps = absorbing_steps.remove(s).unwrap_or_default();
                let mean = if steps.is_empty() {
                    0.0
                } else {
                    (steps.iter().sum::<usize>() as f64) / (steps.len() as f64)
                };
                let pcts = compute_step_percentiles(&mut steps);
                (
                    s.clone(),
                    AbsorbingStateStats {
                        estimate: est.clone(),
                        mean_steps: mean,
                        step_percentiles: pcts,
                    },
                )
            })
            .collect();
        let step_percentiles = compute_step_percentiles(&mut all_step_counts);

        Ok(SimulationReport {
            trials: n,
            seed: config.seed,
            elapsed_ms: started.elapsed().as_millis() as u64,
            final_distribution,
            absorbing_distribution,
            absorbing_stats,
            transition_counts,
            mean_steps: (total_steps as f64) / (n as f64),
            step_percentiles,
            sample_traces,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn run_single_sim_trial(
        &self,
        initial_state: &S,
        plan: &SimulationPlan,
        ctx: &C,
        base_seed: u64,
        trial_idx: usize,
        capture_trace: bool,
        action_mode: SimActionMode,
    ) -> Result<SingleTrialOutcome<S>, FsmError> {
        // Mix base_seed and trial_idx with SplitMix64 for independent streams
        let trial_seed = splitmix64(base_seed.wrapping_add(trial_idx as u64));
        let rng = SeededSource::new(trial_seed);

        let mut snap = InstanceSnapshot {
            instance_id: format!("sim-{}", trial_idx),
            machine_id: self.compiled.machine_id().to_owned(),
            definition_version: self.compiled.definition_version().to_owned(),
            version: 1,
            status: InstanceStatus::Running,
            current_state: initial_state.clone(),
            context: ctx.clone(),
            created_at_ms: 0,
            entered_at_ms: 0,
            deadline_ms: None,
            paused_at_ms: None,
            resumed_at_ms: None,
            history: VecDeque::new(),
            dedup_window: VecDeque::new(),
            outputs: VecDeque::new(),
            last_failure: None,
        };

        let mut transitions_taken = Vec::new();
        let mut steps_taken = 0usize;
        let mut trace_states = if capture_trace {
            vec![initial_state.clone()]
        } else {
            Vec::new()
        };
        let mut trace_decisions = Vec::new();

        let step_iter: Vec<&EventStep> = match plan {
            SimulationPlan::Sequence { steps } => steps.iter().collect(),
            SimulationPlan::RepeatUntilTerminal { event, max_steps } => {
                vec![event; *max_steps]
            }
        };

        for (ev_idx, ev) in step_iter.into_iter().enumerate() {
            if self
                .compiled
                .state_def(&snap.current_state)
                .map(|d| d.final_state)
                .unwrap_or(false)
            {
                break;
            }
            let trigger = Trigger::Event(ev.event.clone());
            let outcome = self.route_single_step(
                &snap,
                &trigger,
                Some(&ev.event),
                &ev.input,
                None,
                (ev_idx as u32) * 256,
                &rng,
            )?;
            if capture_trace {
                if let Some(dec) = outcome.decision {
                    trace_decisions.push(dec);
                }
            }
            if outcome.matched {
                if let Some(tid) = outcome.transition_id {
                    transitions_taken.push(tid);
                }
                if action_mode == SimActionMode::PureContextActions {
                    let prev_state = snap.current_state.clone();
                    self.apply_sim_context_actions(
                        &mut snap,
                        &prev_state,
                        &outcome.target,
                        &trigger,
                        Some(&ev.event),
                        &ev.input,
                        &outcome.actions,
                        &outcome.realized_rvs,
                    )?;
                }
                snap.current_state = outcome.target;
                snap.version += 1;
                steps_taken += 1;
                if capture_trace {
                    trace_states.push(snap.current_state.clone());
                }

                // Follow AUTO steps in simulation too
                let mut auto_steps = 0usize;
                while auto_steps < self.options.max_auto_steps {
                    if self
                        .compiled
                        .state_def(&snap.current_state)
                        .map(|d| d.final_state)
                        .unwrap_or(false)
                    {
                        break;
                    }
                    let auto_rules = self.compiled.rules_for(&snap.current_state, &Trigger::Auto);
                    if auto_rules.is_empty() {
                        break;
                    }
                    let auto_out = self.route_single_step(
                        &snap,
                        &Trigger::Auto,
                        Some("__auto"),
                        &ev.input,
                        None,
                        (ev_idx as u32) * 256 + (auto_steps as u32) + 1,
                        &rng,
                    )?;
                    if capture_trace {
                        if let Some(dec) = auto_out.decision {
                            trace_decisions.push(dec);
                        }
                    }
                    if !auto_out.matched {
                        break;
                    }
                    if let Some(tid) = auto_out.transition_id {
                        transitions_taken.push(tid);
                    }
                    if action_mode == SimActionMode::PureContextActions {
                        let prev_state = snap.current_state.clone();
                        self.apply_sim_context_actions(
                            &mut snap,
                            &prev_state,
                            &auto_out.target,
                            &Trigger::Auto,
                            Some("__auto"),
                            &ev.input,
                            &auto_out.actions,
                            &auto_out.realized_rvs,
                        )?;
                    }
                    snap.current_state = auto_out.target;
                    snap.version += 1;
                    steps_taken += 1;
                    auto_steps += 1;
                    if capture_trace {
                        trace_states.push(snap.current_state.clone());
                    }
                }
            } else if action_mode == SimActionMode::PureContextActions {
                let during = self
                    .compiled
                    .state_def(&snap.current_state)
                    .map(|d| d.during_actions.clone())
                    .unwrap_or_default();
                if !during.is_empty() {
                    self.run_sim_actions(
                        &mut snap,
                        &during,
                        "during",
                        Some(&ev.event),
                        &ev.input,
                        &outcome.realized_rvs,
                    )?;
                }
            }
        }

        let absorbed = self
            .compiled
            .state_def(&snap.current_state)
            .map(|d| d.final_state)
            .unwrap_or(false);

        Ok(SingleTrialOutcome {
            final_state: snap.current_state,
            absorbed,
            transitions_taken,
            steps_taken,
            trace: if capture_trace {
                Some((trace_states, trace_decisions))
            } else {
                None
            },
        })
    }

    fn exact_bucket_distribution(
        &self,
        state: &S,
        trigger: &Trigger,
        event_label: Option<&str>,
        ctx: &C,
        input: &InputMap,
        budget: ExactInferenceBudget,
    ) -> Result<(BTreeMap<S, ExactProb>, bool, usize), FsmError> {
        if budget.max_joint_states == 0 {
            return Err(FsmError::InferenceBudgetExceeded(
                "no joint states remaining".into(),
            ));
        }
        let rules = self.compiled.rules_for(state, trigger);
        if rules.is_empty() {
            let mut m = BTreeMap::new();
            m.insert(state.clone(), ExactProb::ONE);
            return Ok((m, true, 1));
        }

        // Collect active RVs and all their transitive dependencies, ordered topologically
        let mut active_set: BTreeSet<VarId> = BTreeSet::new();
        for rule in &rules {
            rule.collect_vars(&mut active_set);
        }
        let mut stack: Vec<VarId> = active_set.iter().cloned().collect();
        while let Some(var) = stack.pop() {
            if let Some(spec) = self.compiled.rv_spec_in_bucket(state, trigger, &var) {
                let mut deps = Vec::new();
                spec.distribution.collect_dependencies(&mut deps);
                for dep in deps {
                    if active_set.insert(dep.clone()) {
                        stack.push(dep);
                    }
                }
            }
        }

        let ordered_vars: Vec<VarId> = self
            .compiled
            .rv_topo_order_for_bucket(state, trigger)
            .iter()
            .filter(|v| active_set.contains(*v))
            .cloned()
            .collect();

        let mut assignment = BTreeMap::new();
        let mut accum: BTreeMap<S, ExactProb> = BTreeMap::new();
        let mut exact_all = true;
        let mut evaluated = 0usize;

        self.enumerate_joint_rec(
            state,
            trigger,
            event_label,
            ctx,
            input,
            &rules,
            &ordered_vars,
            0,
            ExactProb::ONE,
            &mut assignment,
            &mut accum,
            &mut exact_all,
            &mut evaluated,
            budget,
        )?;

        Ok((accum, exact_all, evaluated))
    }

    #[allow(clippy::too_many_arguments)]
    fn enumerate_joint_rec(
        &self,
        state: &S,
        trigger: &Trigger,
        event_label: Option<&str>,
        ctx: &C,
        input: &InputMap,
        rules: &[&CompiledRule<S>],
        ordered_vars: &[VarId],
        var_idx: usize,
        joint_prob: ExactProb,
        assignment: &mut BTreeMap<VarId, RvValue>,
        accum: &mut BTreeMap<S, ExactProb>,
        exact_all: &mut bool,
        evaluated: &mut usize,
        budget: ExactInferenceBudget,
    ) -> Result<(), FsmError> {
        if var_idx == ordered_vars.len() {
            *evaluated += 1;
            if *evaluated > budget.max_joint_states {
                return Err(FsmError::InferenceBudgetExceeded(format!(
                    "joint RV state space exceeded budget {}",
                    budget.max_joint_states
                )));
            }
            return self.eval_rules_at_assignment(
                state,
                event_label,
                ctx,
                input,
                rules,
                joint_prob,
                assignment,
                accum,
                exact_all,
            );
        }

        let var_id = &ordered_vars[var_idx];
        let spec = self
            .compiled
            .rv_spec_in_bucket(state, trigger, var_id)
            .ok_or_else(|| FsmError::Internal(format!("missing RV spec '{}'", var_id)))?;

        let resolved = spec.distribution.resolve_conditional(assignment)?;
        let owned_dynamic;
        let concrete = match resolved {
            crate::distribution::DistributionSpec::Dynamic { evaluator, .. } => {
                let ev = self.distribution_evaluators.get(evaluator).ok_or_else(|| {
                    FsmError::DistributionFailed {
                        evaluator: evaluator.clone(),
                        message: "distribution evaluator not registered".into(),
                    }
                })?;
                let empty_params = BTreeMap::new();
                let eval_ctx = EvalContext {
                    machine_id: self.compiled.machine_id(),
                    instance_id: "__inference",
                    event: event_label,
                    context: ctx,
                    input,
                    params: &empty_params,
                    realized_rvs: assignment,
                };
                owned_dynamic =
                    ev.distribution(&eval_ctx)
                        .map_err(|msg| FsmError::DistributionFailed {
                            evaluator: evaluator.clone(),
                            message: msg,
                        })?;
                &owned_dynamic
            }
            other => other,
        };

        let pmf = concrete.enumerate_pmf(budget.max_rv_support)?;
        for (val, prob) in pmf {
            let next_joint = joint_prob.mul(prob);
            if next_joint.to_f64() <= 0.0 {
                continue;
            }
            *exact_all &= next_joint.is_exact();
            assignment.insert(var_id.clone(), val);
            self.enumerate_joint_rec(
                state,
                trigger,
                event_label,
                ctx,
                input,
                rules,
                ordered_vars,
                var_idx + 1,
                next_joint,
                assignment,
                accum,
                exact_all,
                evaluated,
                budget,
            )?;
            assignment.remove(var_id);
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_rules_at_assignment(
        &self,
        state: &S,
        event_label: Option<&str>,
        ctx: &C,
        input: &InputMap,
        rules: &[&CompiledRule<S>],
        joint_prob: ExactProb,
        assignment: &BTreeMap<VarId, RvValue>,
        accum: &mut BTreeMap<S, ExactProb>,
        exact_all: &mut bool,
    ) -> Result<(), FsmError> {
        for rule in rules {
            match rule {
                CompiledRule::Transition(t) => {
                    let matched = self.eval_deterministic_guard(
                        &t.guard,
                        "__inference",
                        event_label,
                        ctx,
                        input,
                        assignment,
                    )?;
                    if matched {
                        add_mass_exact(accum, t.to.clone(), joint_prob, exact_all);
                        return Ok(());
                    }
                }
                CompiledRule::StochasticGroup(group) => {
                    let group_ok = self.eval_deterministic_guard(
                        &group.guard,
                        "__inference",
                        event_label,
                        ctx,
                        input,
                        assignment,
                    )?;
                    if !group_ok {
                        continue;
                    }
                    self.split_mass_for_group(
                        group,
                        state,
                        event_label,
                        ctx,
                        input,
                        joint_prob,
                        assignment,
                        accum,
                        exact_all,
                    )?;
                    return Ok(());
                }
            }
        }
        add_mass_exact(accum, state.clone(), joint_prob, exact_all);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn split_mass_for_group(
        &self,
        group: &StochasticBranchGroup<S>,
        current_state: &S,
        event_label: Option<&str>,
        ctx: &C,
        input: &InputMap,
        joint_prob: ExactProb,
        assignment: &BTreeMap<VarId, RvValue>,
        accum: &mut BTreeMap<S, ExactProb>,
        exact_all: &mut bool,
    ) -> Result<(), FsmError> {
        let mut eligible_rat: Vec<(S, Option<Rational>, f64)> = Vec::new();
        for b in &group.branches {
            let ok = self.eval_deterministic_guard(
                &b.guard,
                "__inference",
                event_label,
                ctx,
                input,
                assignment,
            )?;
            if !ok {
                continue;
            }
            match &b.weight {
                BranchWeight::Prob(p) => {
                    let f = p.to_f64();
                    if f > 0.0 {
                        eligible_rat.push((b.to.clone(), p.as_rational(), f));
                    }
                }
                BranchWeight::Weight(w) => {
                    let f = w.to_f64();
                    if f > 0.0 {
                        eligible_rat.push((b.to.clone(), w.as_rational(), f));
                    }
                }
                BranchWeight::Dynamic { evaluator } => {
                    let ev = self.distribution_evaluators.get(evaluator).ok_or_else(|| {
                        FsmError::DistributionFailed {
                            evaluator: evaluator.clone(),
                            message: "distribution evaluator not registered".into(),
                        }
                    })?;
                    let empty_params = BTreeMap::new();
                    let eval_ctx = EvalContext {
                        machine_id: self.compiled.machine_id(),
                        instance_id: "__inference",
                        event: event_label,
                        context: ctx,
                        input,
                        params: &empty_params,
                        realized_rvs: assignment,
                    };
                    let f = ev.branch_weight(&eval_ctx).map_err(|msg| {
                        FsmError::DistributionFailed {
                            evaluator: evaluator.clone(),
                            message: msg,
                        }
                    })?;
                    if f > 0.0 {
                        eligible_rat.push((b.to.clone(), None, f));
                    }
                }
            }
        }

        let total_f: f64 = eligible_rat.iter().map(|(_, _, f)| *f).sum();
        let all_rational = eligible_rat.iter().all(|(_, r, _)| r.is_some());
        let total_rat: Option<Rational> = if all_rational {
            eligible_rat
                .iter()
                .try_fold(Rational::ZERO, |acc, (_, r, _)| acc.checked_add(r.unwrap()))
        } else {
            None
        };

        match &group.remainder {
            RemainderPolicy::Renormalize => {
                if total_f <= 0.0 {
                    add_mass_exact(accum, current_state.clone(), joint_prob, exact_all);
                    return Ok(());
                }
                for (to, rat, f) in eligible_rat {
                    let bp = match (rat, total_rat) {
                        (Some(r), Some(tot)) if !tot.is_zero() => r
                            .checked_div(tot)
                            .map(ExactProb::from_rational)
                            .unwrap_or(ExactProb::Approx { value: f / total_f }),
                        _ => ExactProb::Approx { value: f / total_f },
                    };
                    let mass = joint_prob.mul(bp);
                    add_mass_exact(accum, to, mass, exact_all);
                }
            }
            RemainderPolicy::Stay | RemainderPolicy::Fallback(_) => {
                if total_f > 1.0 + 1e-9 {
                    return Err(FsmError::StochasticFailure {
                        group_id: group.id.clone(),
                        message: format!("branch probability sum {:.6} > 1.0", total_f),
                    });
                }
                let mut used = ExactProb::ZERO;
                for (to, rat, f) in eligible_rat {
                    let bp = rat
                        .map(ExactProb::from_rational)
                        .unwrap_or(ExactProb::Approx { value: f });
                    used = used.add(bp);
                    let mass = joint_prob.mul(bp);
                    add_mass_exact(accum, to, mass, exact_all);
                }
                let rem = ExactProb::ONE.sub_clamped(used);
                if rem.to_f64() > 0.0 {
                    let rem_target = match &group.remainder {
                        RemainderPolicy::Fallback(fb) => fb.clone(),
                        _ => current_state.clone(),
                    };
                    let mass = joint_prob.mul(rem);
                    add_mass_exact(accum, rem_target, mass, exact_all);
                }
            }
            RemainderPolicy::Fail => {
                if total_f <= 0.0 || (total_f - 1.0).abs() > 1e-6 {
                    return Err(FsmError::StochasticFailure {
                        group_id: group.id.clone(),
                        message: format!(
                            "branch probability sum {:.6} != 1.0 under RemainderPolicy::Fail",
                            total_f
                        ),
                    });
                }
                for (to, rat, f) in eligible_rat {
                    let bp = match (rat, total_rat) {
                        (Some(r), Some(tot)) if !tot.is_zero() => r
                            .checked_div(tot)
                            .map(ExactProb::from_rational)
                            .unwrap_or(ExactProb::Approx { value: f / total_f }),
                        _ => ExactProb::Approx { value: f / total_f },
                    };
                    let mass = joint_prob.mul(bp);
                    add_mass_exact(accum, to, mass, exact_all);
                }
            }
        }
        Ok(())
    }

    fn expand_auto_closure(
        &self,
        mut frontier: BTreeMap<S, ExactProb>,
        ctx: &C,
        input: &InputMap,
        budget: ExactInferenceBudget,
    ) -> Result<(BTreeMap<S, ExactProb>, bool, usize), FsmError> {
        let mut exact = true;
        let mut evals = 0usize;
        let mut remaining = budget;

        for _ in 0..budget.max_auto_iterations {
            let mut next_frontier: BTreeMap<S, ExactProb> = BTreeMap::new();
            let mut moved = false;

            for (st, mass) in frontier {
                if mass.to_f64() <= 0.0 {
                    continue;
                }
                let is_final = self
                    .compiled
                    .state_def(&st)
                    .map(|d| d.final_state)
                    .unwrap_or(false);
                if is_final || self.compiled.rules_for(&st, &Trigger::Auto).is_empty() {
                    add_mass_exact(&mut next_frontier, st, mass, &mut exact);
                    continue;
                }
                let (auto_dist, auto_exact, auto_evals) = self.exact_bucket_distribution(
                    &st,
                    &Trigger::Auto,
                    Some("__auto"),
                    ctx,
                    input,
                    remaining,
                )?;
                remaining.max_joint_states -= auto_evals;
                exact &= auto_exact;
                evals += auto_evals;

                for (to_st, p) in auto_dist {
                    if to_st != st && p.to_f64() > 0.0 {
                        moved = true;
                    }
                    let prod = mass.mul(p);
                    add_mass_exact(&mut next_frontier, to_st, prod, &mut exact);
                }
            }

            frontier = next_frontier;
            if !moved {
                break;
            }
        }

        Ok((frontier, exact, evals))
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_sim_context_actions(
        &self,
        snap: &mut InstanceSnapshot<S, C>,
        from: &S,
        to: &S,
        trigger: &Trigger,
        event_label: Option<&str>,
        input: &InputMap,
        transition_actions: &[String],
        realized_rvs: &BTreeMap<VarId, RvValue>,
    ) -> Result<(), FsmError> {
        for (var_id, val) in realized_rvs {
            if let Some(spec) = self.compiled.rv_spec_in_bucket(from, trigger, var_id) {
                if let Some(ctx_key) = &spec.bind_to_context {
                    let mut delta = BTreeMap::new();
                    delta.insert(ctx_key.clone(), val.to_json_value());
                    snap.context.apply_delta(&delta)?;
                }
            }
        }
        let is_self_loop = from == to;
        if !is_self_loop {
            if let Some(fdef) = self.compiled.state_def(from) {
                self.run_sim_actions(
                    snap,
                    &fdef.exit_actions,
                    "exit",
                    event_label,
                    input,
                    realized_rvs,
                )?;
            }
        }
        self.run_sim_actions(
            snap,
            transition_actions,
            "transition",
            event_label,
            input,
            realized_rvs,
        )?;
        if let Some(tdef) = self.compiled.state_def(to) {
            let post = if is_self_loop {
                &tdef.during_actions
            } else {
                &tdef.entry_actions
            };
            let phase = if is_self_loop { "during" } else { "entry" };
            self.run_sim_actions(snap, post, phase, event_label, input, realized_rvs)?;
        }
        Ok(())
    }

    fn run_sim_actions(
        &self,
        snap: &mut InstanceSnapshot<S, C>,
        actions: &[String],
        phase: &str,
        event_label: Option<&str>,
        input: &InputMap,
        realized_rvs: &BTreeMap<VarId, RvValue>,
    ) -> Result<(), FsmError> {
        if actions.is_empty() {
            return Ok(());
        }
        let mut outputs = Vec::new();
        let mut completed = Vec::new();
        let mut delta = BTreeMap::new();
        self.run_action_list(
            snap,
            actions,
            phase,
            event_label,
            input,
            realized_rvs,
            None,
            &mut outputs,
            &mut completed,
            &mut delta,
        )
        .map_err(|(action, message)| FsmError::ActionFailed {
            phase: phase.to_owned(),
            action,
            message,
        })
    }
}

fn compute_step_percentiles(steps: &mut [usize]) -> StepPercentiles {
    if steps.is_empty() {
        return StepPercentiles {
            p50: 0.0,
            p95: 0.0,
            p99: 0.0,
        };
    }
    steps.sort_unstable();
    let pct = |p: f64| -> f64 {
        let idx = ((steps.len() as f64 - 1.0) * p).round() as usize;
        steps[idx.min(steps.len() - 1)] as f64
    };
    StepPercentiles {
        p50: pct(0.50),
        p95: pct(0.95),
        p99: pct(0.99),
    }
}

struct SingleTrialOutcome<S: StateKey> {
    final_state: S,
    absorbed: bool,
    transitions_taken: Vec<String>,
    steps_taken: usize,
    trace: Option<(Vec<S>, Vec<DecisionRecord>)>,
}

fn add_mass<S: StateKey>(map: &mut BTreeMap<S, ExactProb>, key: S, mass: ExactProb) {
    if mass.to_f64() <= 0.0 {
        return;
    }
    map.entry(key)
        .and_modify(|cur| *cur = cur.add(mass))
        .or_insert(mass);
}

fn add_mass_exact<S: StateKey>(
    map: &mut BTreeMap<S, ExactProb>,
    key: S,
    mass: ExactProb,
    exact_all: &mut bool,
) {
    if mass.to_f64() <= 0.0 {
        return;
    }
    *exact_all &= mass.is_exact();
    map.entry(key)
        .and_modify(|cur| {
            *cur = cur.add(mass);
            *exact_all &= cur.is_exact();
        })
        .or_insert(mass);
}

/// 95% Wilson Score confidence interval for binomial proportion `count / n`.
fn wilson_estimate(count: usize, n: usize) -> StateEstimate {
    let nf = n as f64;
    let p = (count as f64) / nf;
    const Z: f64 = 1.959963984540054;
    let z2 = Z * Z;
    let denom = 1.0 + z2 / nf;
    let center = (p + z2 / (2.0 * nf)) / denom;
    let half = (Z / denom) * ((p * (1.0 - p) / nf) + z2 / (4.0 * nf * nf)).sqrt();
    StateEstimate {
        count,
        probability: p,
        ci95_low: (center - half).clamp(0.0, 1.0),
        ci95_high: (center + half).clamp(0.0, 1.0),
    }
}

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
