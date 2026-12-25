use crate::rng::DecisionRecord;
use crate::types::{FsmContext, StateKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};

/// Lifecycle status of a state machine instance (aligned with `merak-fsm`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InstanceStatus {
    Running,
    Paused,
    Completed,
    Failed,
}

/// Execution phase where a fail-stop error occurred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailurePhase {
    Entry,
    Exit,
    During,
    Transition,
    Routing,
}

/// Structured diagnostics preserved on fail-stop action errors.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FailureDiagnostics {
    pub phase: FailurePhase,
    pub failed_action: Option<String>,
    pub reason: String,
    pub completed_actions: Vec<String>,
    pub partial_outputs: Vec<String>,
    pub context_delta: BTreeMap<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision: Option<DecisionRecord>,
    pub timestamp_ms: u64,
}

/// Record of one micro-step (event transition, AUTO step, or timeout transition).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct StepRecord<S: StateKey> {
    pub step_index: u32,
    pub from_state: S,
    pub to_state: S,
    pub event: Option<String>,
    pub transition_id: Option<String>,
    pub timestamp_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision: Option<DecisionRecord>,
}

/// Bounded idempotency entry storing the exact committed `TransitionResult` (including its
/// `DecisionRecord`) so retries never re-roll RNG or re-execute actions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct DedupEntry<S: StateKey> {
    pub event_id: String,
    pub result: TransitionResult<S>,
}

/// Immutable committed snapshot of a state machine instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize, C: Serialize",
    deserialize = "S: serde::de::DeserializeOwned, C: serde::de::DeserializeOwned"
))]
pub struct InstanceSnapshot<S: StateKey, C: FsmContext> {
    pub instance_id: String,
    pub machine_id: String,
    pub definition_version: String,
    pub version: u64,
    pub status: InstanceStatus,
    pub current_state: S,
    pub context: C,
    pub created_at_ms: u64,
    pub entered_at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumed_at_ms: Option<u64>,
    #[serde(default)]
    pub history: VecDeque<StepRecord<S>>,
    #[serde(default)]
    pub dedup_window: VecDeque<DedupEntry<S>>,
    #[serde(default)]
    pub outputs: VecDeque<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<FailureDiagnostics>,
}

impl<S: StateKey, C: FsmContext> InstanceSnapshot<S, C> {
    pub fn is_running(&self) -> bool {
        self.status == InstanceStatus::Running
    }

    pub fn is_completed(&self) -> bool {
        self.status == InstanceStatus::Completed
    }
}

/// Result returned from `fire`, `evaluate`, `handle_timeout`, and `replay_step`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "S: Serialize",
    deserialize = "S: serde::de::DeserializeOwned"
))]
pub struct TransitionResult<S: StateKey> {
    pub execution_id: String,
    pub transitioned: bool,
    pub duplicate: bool,
    pub from_state: S,
    pub to_state: S,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transition_id: Option<String>,
    pub snapshot_version: u64,
    pub completed: bool,
    #[serde(default)]
    pub outputs: Vec<String>,
    #[serde(default)]
    pub steps: Vec<StepRecord<S>>,
    /// Auditable stochastic decision records for this call (empty for deterministic fast path).
    #[serde(default)]
    pub decisions: Vec<DecisionRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_available_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed_phase: Option<FailurePhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

/// Runtime boundedness & safety options (aligned with `merak-fsm` defaults).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionOptions {
    pub max_history: usize,
    pub max_outputs: usize,
    pub max_dedup_window: usize,
    pub max_auto_steps: usize,
    pub max_expr_depth: usize,
    pub max_rvs_per_step: usize,
}

impl Default for ExecutionOptions {
    fn default() -> Self {
        Self {
            max_history: 1000,
            max_outputs: 1000,
            max_dedup_window: 256,
            max_auto_steps: 128,
            max_expr_depth: 32,
            max_rvs_per_step: 64,
        }
    }
}
