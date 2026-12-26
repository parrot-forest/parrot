//! `parrot-fsm-core` — Deterministic-first & probabilistic state machine engine with
//! multi-random-variable logical composition, exact belief-state inference, and Monte Carlo simulation.

pub mod builder;
pub mod definition;
pub mod distribution;
pub mod engine;
pub mod error;
pub mod guard;
pub mod inference;
pub mod rng;
pub mod snapshot;
pub mod spi;
pub mod types;
pub mod validator;

pub use builder::{
    BranchBuilder, StateBuilder, StateMachine, StateMachineBuilder, StochasticTransitionBuilder,
    TransitionBuilder,
};
pub use definition::{
    BranchWeight, CompiledMachine, RandomVarSpec, RemainderPolicy, StateDefinition,
    StateMachineDefinition, StochasticBranch, StochasticBranchGroup, TransitionDefinition, Trigger,
};
pub use distribution::{
    CmpOp, ConditionalDistBuilder, Distribution, DistributionSpec, RvBranchMatcher,
};
pub use engine::{FireRequest, StateMachineEngine};
pub use error::{FsmError, ValidationIssue, ValidationReport};
pub use guard::{Guard, GuardExpr};
pub use inference::{
    AbsorbingStateStats, BeliefState, EventStep, ExactInferenceBudget, SimActionMode,
    SimulatedTrace, SimulationConfig, SimulationPlan, SimulationReport, StateEstimate,
    StepDistribution, StepPercentiles,
};
pub use rng::{
    CsprngSource, DecisionRecord, DerivedDeterministicSource, DrawCoordinate, EvaluatedBranch,
    RandomSource, RealizedDraw, ReplaySource, RuleEvalTrace, SeededSource,
};
pub use snapshot::{
    DedupEntry, ExecutionOptions, FailureDiagnostics, FailurePhase, InstanceSnapshot,
    InstanceStatus, StepRecord, TransitionResult,
};
pub use spi::{
    ActionContext, ActionHandler, ActionOutput, Clock, ConditionEvaluator, ConditionOutcome,
    DistributionEvaluator, EvalContext, ExecutionListener, FilePersistence,
    FnBranchWeightEvaluator, FnDistributionEvaluator, InMemoryPersistence, ManualClock,
    MetricsExecutionListener, MetricsSnapshot, NoopListener, PersistenceProvider, SystemClock,
};
pub use types::{
    ContextMap, ExactProb, FsmContext, InputMap, Prob, Rational, RvKind, RvNumber, RvValue,
    StateKey, VarId, Weight,
};

pub mod prelude {
    pub use crate::{
        AbsorbingStateStats, ActionContext, ActionHandler, ActionOutput, BeliefState, BranchWeight,
        Clock, CmpOp, CompiledMachine, ConditionEvaluator, ConditionOutcome, ContextMap,
        CsprngSource, DecisionRecord, DerivedDeterministicSource, Distribution,
        DistributionEvaluator, DistributionSpec, EvalContext, EventStep, ExactInferenceBudget,
        ExactProb, ExecutionListener, ExecutionOptions, FailurePhase, FilePersistence, FireRequest,
        FsmContext, FsmError, Guard, GuardExpr, InMemoryPersistence, InputMap, InstanceSnapshot,
        InstanceStatus, ManualClock, MetricsExecutionListener, MetricsSnapshot,
        PersistenceProvider, Prob, RandomSource, RandomVarSpec, Rational, RemainderPolicy,
        ReplaySource, RvBranchMatcher, RvKind, RvNumber, RvValue, SeededSource, SimActionMode,
        SimulationConfig, SimulationPlan, SimulationReport, StateDefinition, StateKey,
        StateMachine, StateMachineBuilder, StateMachineDefinition, StateMachineEngine,
        StepDistribution, StepPercentiles, StochasticBranch, StochasticBranchGroup,
        TransitionDefinition, TransitionResult, Trigger, VarId, Weight,
    };
}
