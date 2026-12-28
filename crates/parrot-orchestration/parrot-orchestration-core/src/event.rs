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

/// External lifecycle events. The original recovery enum keeps its binary layout.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[non_exhaustive]
pub enum EventType {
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
    RunAdmitted,
    RunQueued,
    RunStarted,
    RunCancelling,
    RunFailed,
    RunUnknown,
    ExternalEventRejected,
    TimerClaimed,
    TimerDelivered,
    TimerRescheduled,
    HumanTaskCreated,
    HumanTaskCompleted,
    HumanTaskCancelled,
    CompensationStarted,
    CompensationCompleted,
    CompensationFailed,
    CompensationManualIntervention,
    CheckpointWritten,
    LeaseAcquired,
    LeaseLost,
    LeaseReleased,
}

impl From<&EventKind> for EventType {
    fn from(kind: &EventKind) -> Self {
        match kind {
            EventKind::RunCreated => Self::RunCreated,
            EventKind::NodeScheduled => Self::NodeScheduled,
            EventKind::NodeStarted => Self::NodeStarted,
            EventKind::NodeCompleted => Self::NodeCompleted,
            EventKind::NodeSkipped => Self::NodeSkipped,
            EventKind::NodeWaiting => Self::NodeWaiting,
            EventKind::NodeUnknown => Self::NodeUnknown,
            EventKind::NodeSuspended => Self::NodeSuspended,
            EventKind::ExternalEventAccepted => Self::ExternalEventAccepted,
            EventKind::TimerScheduled => Self::TimerScheduled,
            EventKind::RunPaused => Self::RunPaused,
            EventKind::RunResumed => Self::RunResumed,
            EventKind::NodeFailed => Self::NodeFailed,
            EventKind::RunCancelled => Self::RunCancelled,
            EventKind::RunCompleted => Self::RunCompleted,
            EventKind::DecisionEvaluated => Self::DecisionEvaluated,
            EventKind::MigrationApplied => Self::MigrationApplied,
            EventKind::GraphDeployed => Self::GraphDeployed,
            EventKind::CommandClaimed => Self::CommandClaimed,
            EventKind::CommandSettled => Self::CommandSettled,
            EventKind::NodeRetryScheduled => Self::NodeRetryScheduled,
        }
    }
}

/// Versioned, tenant-scoped subscription record. Sequence starts at one.
/// The default publisher supplies a digest and omits the original payload.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct EventEnvelope {
    pub schema_version: u32,
    pub event_id: EventId,
    pub application_id: String,
    pub runtime_id: String,
    pub tenant_id: String,
    pub run_id: RunId,
    pub sequence: u64,
    pub occurred_unix_ms: u64,
    pub event_type: EventType,
    pub step_id: Option<StepId>,
    pub node_id: Option<NodeId>,
    pub attempt: Option<u32>,
    pub worker_id: Option<String>,
    pub fencing_token: Option<u64>,
    pub checkpoint_version: Option<u64>,
    pub trace: crate::TraceContext,
    pub payload: Option<OrchestrationValue>,
    pub payload_digest: [u8; 32],
    pub correlation_digest: [u8; 32],
}
