use crate::definition::{
    BranchWeight, CompiledMachine, RandomVarSpec, RemainderPolicy, StateDefinition,
    StateMachineDefinition, StochasticBranch, StochasticBranchGroup, TransitionDefinition, Trigger,
};
use crate::distribution::DistributionSpec;
use crate::engine::StateMachineEngine;
use crate::error::FsmError;
use crate::guard::GuardExpr;
use crate::rng::RandomSource;
use crate::snapshot::ExecutionOptions;
use crate::spi::{
    ActionContext, ActionHandler, ActionOutput, Clock, ConditionEvaluator, ConditionOutcome,
    DistributionEvaluator, EvalContext, ExecutionListener, FnBranchWeightEvaluator,
    FnDistributionEvaluator, PersistenceProvider,
};
use crate::types::{ContextMap, FsmContext, Prob, StateKey, VarId, Weight};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Entry point for building deterministic or probabilistic state machines.
pub struct StateMachine;

impl StateMachine {
    /// Start building a new state machine with the default `ContextMap`.
    pub fn builder<S: StateKey>(
        machine_id: impl Into<String>,
    ) -> StateMachineBuilder<S, ContextMap> {
        StateMachineBuilder::new(machine_id)
    }

    /// Start building a new state machine with a custom `FsmContext` type `C`.
    pub fn builder_with_context<S: StateKey, C: FsmContext>(
        machine_id: impl Into<String>,
    ) -> StateMachineBuilder<S, C> {
        StateMachineBuilder::new(machine_id)
    }

    /// Resume assembly from an existing `StateMachineDefinition` (e.g., loaded from JSON or Scheme DSL).
    pub fn from_definition<S: StateKey, C: FsmContext>(
        definition: StateMachineDefinition<S>,
    ) -> StateMachineBuilder<S, C> {
        StateMachineBuilder::from_definition(definition)
    }
}

/// Fluent builder for state machine definitions and engines.
///
/// Deterministic FSMs use `.state(...)` and `.transition(from, to)` with zero probability boilerplate.
/// Probabilistic FSMs layer `.random_var(...)`, multi-RV `GuardExpr`, and `.probabilistic_transition(...)`.
pub struct StateMachineBuilder<S: StateKey, C: FsmContext = ContextMap> {
    machine_id: String,
    name: Option<String>,
    description: Option<String>,
    initial_state: Option<S>,
    states: Vec<StateDefinition<S>>,
    random_vars: Vec<RandomVarSpec>,
    transitions: Vec<TransitionDefinition<S>>,
    stochastic_groups: Vec<StochasticBranchGroup<S>>,
    action_handlers: HashMap<String, Arc<dyn ActionHandler<C>>>,
    condition_evaluators: HashMap<String, Arc<dyn ConditionEvaluator<C>>>,
    distribution_evaluators: HashMap<String, Arc<dyn DistributionEvaluator<C>>>,
    persistence: Option<Arc<dyn PersistenceProvider<S, C>>>,
    random_source: Option<Arc<dyn RandomSource>>,
    clock: Option<Arc<dyn Clock>>,
    listener: Option<Arc<dyn ExecutionListener<S>>>,
    options: ExecutionOptions,
    auto_id_seq: usize,
}

impl<S: StateKey, C: FsmContext> StateMachineBuilder<S, C> {
    pub fn new(machine_id: impl Into<String>) -> Self {
        Self {
            machine_id: machine_id.into(),
            name: None,
            description: None,
            initial_state: None,
            states: Vec::new(),
            random_vars: Vec::new(),
            transitions: Vec::new(),
            stochastic_groups: Vec::new(),
            action_handlers: HashMap::new(),
            condition_evaluators: HashMap::new(),
            distribution_evaluators: HashMap::new(),
            persistence: None,
            random_source: None,
            clock: None,
            listener: None,
            options: ExecutionOptions::default(),
            auto_id_seq: 0,
        }
    }

    pub fn from_definition(def: StateMachineDefinition<S>) -> Self {
        Self {
            machine_id: def.machine_id,
            name: def.name,
            description: def.description,
            initial_state: Some(def.initial_state),
            states: def.states,
            random_vars: def.random_vars,
            transitions: def.transitions,
            stochastic_groups: def.stochastic_groups,
            action_handlers: HashMap::new(),
            condition_evaluators: HashMap::new(),
            distribution_evaluators: HashMap::new(),
            persistence: None,
            random_source: None,
            clock: None,
            listener: None,
            options: ExecutionOptions::default(),
            auto_id_seq: 0,
        }
    }

    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    pub fn initial_state(mut self, state: S) -> Self {
        self.initial_state = Some(state);
        self
    }

    /// Declare a state with optional entry/exit/during actions, timeout, or final flag.
    pub fn state(self, state: S) -> StateBuilder<S, C> {
        StateBuilder {
            parent: self,
            def: StateDefinition {
                state,
                final_state: false,
                entry_actions: Vec::new(),
                exit_actions: Vec::new(),
                during_actions: Vec::new(),
                timeout_ms: None,
                completion_delay_ms: None,
                description: None,
            },
        }
    }

    /// Declare a standard transition (deterministic by default, or governed by multi-RV `GuardExpr`).
    pub fn transition(mut self, from: S, to: S) -> TransitionBuilder<S, C> {
        self.auto_id_seq += 1;
        let auto_id = format!("t-{}", self.auto_id_seq);
        TransitionBuilder {
            parent: self,
            def: TransitionDefinition {
                id: auto_id,
                from,
                to,
                trigger: Trigger::Auto,
                priority: 0,
                guard: GuardExpr::Always,
                local_random_vars: Vec::new(),
                actions: Vec::new(),
                description: None,
            },
        }
    }

    /// Declare a named machine-scoped random variable (discrete, continuous, conditional, or dynamic).
    pub fn random_var(mut self, id: impl Into<VarId>, distribution: DistributionSpec) -> Self {
        self.random_vars.push(RandomVarSpec {
            id: id.into(),
            distribution,
            bind_to_context: None,
        });
        self
    }

    /// Declare a named random variable whose realized value is automatically copied into `ctx[ctx_key]`
    /// whenever a transition using it commits.
    pub fn random_var_bound(
        mut self,
        id: impl Into<VarId>,
        distribution: DistributionSpec,
        ctx_key: impl Into<String>,
    ) -> Self {
        self.random_vars.push(RandomVarSpec {
            id: id.into(),
            distribution,
            bind_to_context: Some(ctx_key.into()),
        });
        self
    }

    /// Declare a direct stochastic fan-out branch group from `from` (Form A syntax sugar).
    pub fn probabilistic_transition(mut self, from: S) -> StochasticTransitionBuilder<S, C> {
        self.auto_id_seq += 1;
        let auto_id = format!("sg-{}", self.auto_id_seq);
        StochasticTransitionBuilder {
            parent: self,
            def: StochasticBranchGroup {
                id: auto_id,
                from,
                trigger: Trigger::Auto,
                priority: 0,
                guard: GuardExpr::Always,
                local_random_vars: Vec::new(),
                remainder: RemainderPolicy::Renormalize,
                branches: Vec::new(),
                description: None,
            },
            branch_seq: 0,
        }
    }

    /// Register an `ActionHandler` using a simple closure.
    pub fn action_handler<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&mut ActionContext<'_, C>) -> Result<ActionOutput, String> + Send + Sync + 'static,
    {
        self.action_handlers.insert(name.into(), Arc::new(f));
        self
    }

    /// Register a boxed/Arc `ActionHandler` SPI implementation.
    pub fn action_handler_arc(
        mut self,
        name: impl Into<String>,
        handler: Arc<dyn ActionHandler<C>>,
    ) -> Self {
        self.action_handlers.insert(name.into(), handler);
        self
    }

    /// Register a `ConditionEvaluator` using a simple closure.
    pub fn condition_evaluator<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&EvalContext<'_, C>) -> Result<ConditionOutcome, String> + Send + Sync + 'static,
    {
        self.condition_evaluators.insert(name.into(), Arc::new(f));
        self
    }

    /// Register an Arc `ConditionEvaluator` SPI implementation.
    pub fn condition_evaluator_arc(
        mut self,
        name: impl Into<String>,
        evaluator: Arc<dyn ConditionEvaluator<C>>,
    ) -> Self {
        self.condition_evaluators.insert(name.into(), evaluator);
        self
    }

    /// Register a dynamic `DistributionEvaluator` closure returning a `DistributionSpec`.
    pub fn distribution_evaluator<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&EvalContext<'_, C>) -> Result<DistributionSpec, String> + Send + Sync + 'static,
    {
        self.distribution_evaluators
            .insert(name.into(), Arc::new(FnDistributionEvaluator(f)));
        self
    }

    /// Register a dynamic scalar branch-weight evaluator closure for `BranchWeight::Dynamic`.
    pub fn branch_weight_evaluator<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&EvalContext<'_, C>) -> Result<f64, String> + Send + Sync + 'static,
    {
        self.distribution_evaluators
            .insert(name.into(), Arc::new(FnBranchWeightEvaluator(f)));
        self
    }

    /// Register an Arc `DistributionEvaluator` SPI implementation.
    pub fn distribution_evaluator_arc(
        mut self,
        name: impl Into<String>,
        evaluator: Arc<dyn DistributionEvaluator<C>>,
    ) -> Self {
        self.distribution_evaluators.insert(name.into(), evaluator);
        self
    }

    pub fn persistence(mut self, provider: Arc<dyn PersistenceProvider<S, C>>) -> Self {
        self.persistence = Some(provider);
        self
    }

    pub fn random_source(mut self, source: Arc<dyn RandomSource>) -> Self {
        self.random_source = Some(source);
        self
    }

    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    pub fn execution_listener(mut self, listener: Arc<dyn ExecutionListener<S>>) -> Self {
        self.listener = Some(listener);
        self
    }

    pub fn execution_options(mut self, options: ExecutionOptions) -> Self {
        self.options = options;
        self
    }

    pub fn build_definition(self) -> Result<StateMachineDefinition<S>, FsmError> {
        let initial_state = self
            .initial_state
            .or_else(|| self.states.first().map(|s| s.state.clone()))
            .ok_or_else(|| FsmError::InvalidArgument("initial_state is required".into()))?;
        Ok(StateMachineDefinition {
            machine_id: self.machine_id,
            name: self.name,
            description: self.description,
            initial_state,
            states: self.states,
            random_vars: self.random_vars,
            transitions: self.transitions,
            stochastic_groups: self.stochastic_groups,
        })
    }

    pub fn build_compiled(self) -> Result<CompiledMachine<S>, FsmError> {
        let opts = self.options;
        let def = self.build_definition()?;
        let (compiled, _) =
            CompiledMachine::compile(def, opts.max_expr_depth, opts.max_rvs_per_step)?;
        Ok(compiled)
    }

    pub fn build_engine(self) -> Result<StateMachineEngine<S, C>, FsmError> {
        let action_handlers = self.action_handlers;
        let condition_evaluators = self.condition_evaluators;
        let distribution_evaluators = self.distribution_evaluators;
        let persistence = self.persistence;
        let random_source = self.random_source;
        let clock = self.clock;
        let listener = self.listener;
        let options = self.options;

        let initial_state = self
            .initial_state
            .or_else(|| self.states.first().map(|s| s.state.clone()))
            .ok_or_else(|| FsmError::InvalidArgument("initial_state is required".into()))?;

        let def = StateMachineDefinition {
            machine_id: self.machine_id,
            name: self.name,
            description: self.description,
            initial_state,
            states: self.states,
            random_vars: self.random_vars,
            transitions: self.transitions,
            stochastic_groups: self.stochastic_groups,
        };

        StateMachineEngine::new(
            def,
            action_handlers,
            condition_evaluators,
            distribution_evaluators,
            persistence,
            random_source,
            clock,
            listener,
            options,
        )
    }
}

pub struct StateBuilder<S: StateKey, C: FsmContext> {
    parent: StateMachineBuilder<S, C>,
    def: StateDefinition<S>,
}

impl<S: StateKey, C: FsmContext> StateBuilder<S, C> {
    pub fn final_state(mut self) -> Self {
        self.def.final_state = true;
        self
    }

    pub fn on_entry(mut self, action: impl Into<String>) -> Self {
        self.def.entry_actions.push(action.into());
        self
    }

    pub fn on_exit(mut self, action: impl Into<String>) -> Self {
        self.def.exit_actions.push(action.into());
        self
    }

    pub fn on_during(mut self, action: impl Into<String>) -> Self {
        self.def.during_actions.push(action.into());
        self
    }

    pub fn timeout(mut self, duration: Duration) -> Self {
        self.def.timeout_ms = Some(duration.as_millis() as u64);
        self
    }

    pub fn completion_delay(mut self, duration: Duration) -> Self {
        self.def.completion_delay_ms = Some(duration.as_millis() as u64);
        self
    }

    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.def.description = Some(desc.into());
        self
    }

    pub fn done(mut self) -> StateMachineBuilder<S, C> {
        self.parent.states.push(self.def);
        self.parent
    }
}

pub struct TransitionBuilder<S: StateKey, C: FsmContext> {
    parent: StateMachineBuilder<S, C>,
    def: TransitionDefinition<S>,
}

impl<S: StateKey, C: FsmContext> TransitionBuilder<S, C> {
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.def.id = id.into();
        self
    }

    pub fn on(mut self, event: impl Into<String>) -> Self {
        self.def.trigger = Trigger::Event(event.into());
        self
    }

    pub fn on_auto(mut self) -> Self {
        self.def.trigger = Trigger::Auto;
        self
    }

    pub fn on_timeout(mut self) -> Self {
        self.def.trigger = Trigger::Timeout;
        self
    }

    pub fn on_any_event(mut self) -> Self {
        self.def.trigger = Trigger::AnyEvent;
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.def.priority = priority;
        self
    }

    pub fn guard(mut self, guard: GuardExpr) -> Self {
        self.def.guard = guard;
        self
    }

    /// Declare a group-scoped random variable visible only to this `(from, trigger)` bucket.
    /// Shadowing a machine-level RV is rejected fail-fast at `.build()`.
    pub fn local_random_var(
        mut self,
        id: impl Into<VarId>,
        distribution: DistributionSpec,
    ) -> Self {
        self.def.local_random_vars.push(RandomVarSpec {
            id: id.into(),
            distribution,
            bind_to_context: None,
        });
        self
    }

    pub fn local_random_var_bound(
        mut self,
        id: impl Into<VarId>,
        distribution: DistributionSpec,
        ctx_key: impl Into<String>,
    ) -> Self {
        self.def.local_random_vars.push(RandomVarSpec {
            id: id.into(),
            distribution,
            bind_to_context: Some(ctx_key.into()),
        });
        self
    }

    pub fn action(mut self, action: impl Into<String>) -> Self {
        self.def.actions.push(action.into());
        self
    }

    pub fn actions<I, A>(mut self, actions: I) -> Self
    where
        I: IntoIterator<Item = A>,
        A: Into<String>,
    {
        self.def.actions.extend(actions.into_iter().map(Into::into));
        self
    }

    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.def.description = Some(desc.into());
        self
    }

    pub fn done(mut self) -> StateMachineBuilder<S, C> {
        self.parent.transitions.push(self.def);
        self.parent
    }
}

pub struct StochasticTransitionBuilder<S: StateKey, C: FsmContext> {
    parent: StateMachineBuilder<S, C>,
    def: StochasticBranchGroup<S>,
    branch_seq: usize,
}

impl<S: StateKey, C: FsmContext> StochasticTransitionBuilder<S, C> {
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.def.id = id.into();
        self
    }

    pub fn on(mut self, event: impl Into<String>) -> Self {
        self.def.trigger = Trigger::Event(event.into());
        self
    }

    pub fn on_auto(mut self) -> Self {
        self.def.trigger = Trigger::Auto;
        self
    }

    pub fn on_timeout(mut self) -> Self {
        self.def.trigger = Trigger::Timeout;
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.def.priority = priority;
        self
    }

    pub fn guard(mut self, guard: GuardExpr) -> Self {
        self.def.guard = guard;
        self
    }

    /// Declare a group-scoped random variable visible only to this `(from, trigger)` bucket.
    pub fn local_random_var(
        mut self,
        id: impl Into<VarId>,
        distribution: DistributionSpec,
    ) -> Self {
        self.def.local_random_vars.push(RandomVarSpec {
            id: id.into(),
            distribution,
            bind_to_context: None,
        });
        self
    }

    pub fn remainder(mut self, policy: RemainderPolicy<S>) -> Self {
        self.def.remainder = policy;
        self
    }

    /// Add a branch with an explicit probability in `[0, 1]` (exact `Prob::rational` or float).
    pub fn branch(mut self, to: S, prob: impl Into<Prob>) -> BranchBuilder<S, C> {
        self.branch_seq += 1;
        let id = format!("b-{}", self.branch_seq);
        BranchBuilder {
            parent: self,
            branch: StochasticBranch {
                id,
                to,
                weight: BranchWeight::Prob(prob.into()),
                guard: GuardExpr::Always,
                actions: Vec::new(),
            },
        }
    }

    /// Add a branch with a relative non-negative weight.
    pub fn weighted_branch(mut self, to: S, weight: impl Into<Weight>) -> BranchBuilder<S, C> {
        self.branch_seq += 1;
        let id = format!("b-{}", self.branch_seq);
        BranchBuilder {
            parent: self,
            branch: StochasticBranch {
                id,
                to,
                weight: BranchWeight::Weight(weight.into()),
                guard: GuardExpr::Always,
                actions: Vec::new(),
            },
        }
    }

    /// Add a branch whose non-negative weight is computed dynamically by a `DistributionEvaluator`.
    pub fn dynamic_branch(mut self, to: S, evaluator: impl Into<String>) -> BranchBuilder<S, C> {
        self.branch_seq += 1;
        let id = format!("b-{}", self.branch_seq);
        BranchBuilder {
            parent: self,
            branch: StochasticBranch {
                id,
                to,
                weight: BranchWeight::Dynamic {
                    evaluator: evaluator.into(),
                },
                guard: GuardExpr::Always,
                actions: Vec::new(),
            },
        }
    }

    pub fn done(mut self) -> StateMachineBuilder<S, C> {
        self.parent.stochastic_groups.push(self.def);
        self.parent
    }
}

pub struct BranchBuilder<S: StateKey, C: FsmContext> {
    parent: StochasticTransitionBuilder<S, C>,
    branch: StochasticBranch<S>,
}

impl<S: StateKey, C: FsmContext> BranchBuilder<S, C> {
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.branch.id = id.into();
        self
    }

    pub fn guard(mut self, guard: GuardExpr) -> Self {
        self.branch.guard = guard;
        self
    }

    pub fn action(mut self, action: impl Into<String>) -> Self {
        self.branch.actions.push(action.into());
        self
    }

    pub fn actions<I, A>(mut self, actions: I) -> Self
    where
        I: IntoIterator<Item = A>,
        A: Into<String>,
    {
        self.branch
            .actions
            .extend(actions.into_iter().map(Into::into));
        self
    }

    pub fn done(mut self) -> StochasticTransitionBuilder<S, C> {
        self.parent.def.branches.push(self.branch);
        self.parent
    }
}
