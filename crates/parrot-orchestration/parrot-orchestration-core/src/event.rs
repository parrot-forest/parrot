use crate::{NodeId, OrchestrationValue, RunId, StepId};

pub type EventId = String;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EventKind {
    RunCreated,
    NodeScheduled,
    NodeStarted,
    NodeCompleted,
    NodeSkipped,
    NodeWaiting,
    NodeUnknown,
    NodeSuspended,
    ExternalEventAccepted,
    TimerScheduled,
    RunPaused,
    RunResumed,
    NodeFailed,
    RunCancelled,
    RunCompleted,
    DecisionEvaluated,
    MigrationApplied,
    GraphDeployed,
    CommandClaimed,
    CommandSettled,
    NodeRetryScheduled,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct OrchestrationEvent {
    pub event_id: EventId,
    pub run_id: RunId,
    pub step_id: Option<StepId>,
    pub node_id: Option<NodeId>,
    pub kind: EventKind,
    pub payload: Option<OrchestrationValue>,
}
