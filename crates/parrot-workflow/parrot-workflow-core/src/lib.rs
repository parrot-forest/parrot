//! Workflow-specific contracts layered on the generic graph engine.

use parrot_orchestration_core::{FlowDefinition, NodeSpec, OrchestrationValue};
use std::collections::BTreeMap;

pub const ACTIVITY: &str = "workflow.activity";
pub const TIMER: &str = "workflow.timer";
pub const WAIT_EVENT: &str = "workflow.wait_event";
pub const HUMAN_TASK: &str = "workflow.human_task";
pub const SUBFLOW: &str = "workflow.subflow";
pub const COMPENSATION: &str = "workflow.compensation";

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ActivitySpec {
    pub id: String,
    pub name: String,
    pub input: OrchestrationValue,
    pub retry_policy: RetryPolicy,
    pub compensation: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            backoff_ms: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TimerSpec {
    pub id: String,
    pub duration_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WaitEventSpec {
    pub id: String,
    pub event_type: String,
    pub correlation_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HumanTaskSpec {
    pub id: String,
    pub assignee: String,
    pub title: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorkflowDefinition {
    pub id: String,
    pub version: u64,
    pub flow: FlowDefinition,
    pub activities: Vec<ActivitySpec>,
    pub timers: Vec<TimerSpec>,
    pub wait_events: Vec<WaitEventSpec>,
    pub human_tasks: Vec<HumanTaskSpec>,
    pub compensation: BTreeMap<String, String>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkflowError {
    #[error("workflow id must not be empty")]
    EmptyId,
    #[error("workflow version must be non-zero")]
    ZeroVersion,
    #[error("duplicate workflow resource id {0}")]
    DuplicateResource(String),
    #[error("workflow resource id must not be empty")]
    EmptyResource,
    #[error("workflow graph error: {0}")]
    Graph(String),
    #[error("workflow version {workflow} does not match graph version {graph}")]
    VersionMismatch { workflow: u64, graph: u64 },
}

impl WorkflowDefinition {
    pub fn validate(&self) -> Result<(), WorkflowError> {
        if self.id.trim().is_empty() {
            return Err(WorkflowError::EmptyId);
        }
        if self.version == 0 {
            return Err(WorkflowError::ZeroVersion);
        }
        if self.flow.version != self.version {
            return Err(WorkflowError::VersionMismatch {
                workflow: self.version,
                graph: self.flow.version,
            });
        }
        self.flow
            .validate()
            .map_err(|e| WorkflowError::Graph(e.to_string()))?;
        let mut ids = std::collections::BTreeSet::new();
        for id in self
            .activities
            .iter()
            .map(|v| &v.id)
            .chain(self.timers.iter().map(|v| &v.id))
            .chain(self.wait_events.iter().map(|v| &v.id))
            .chain(self.human_tasks.iter().map(|v| &v.id))
        {
            if id.trim().is_empty() {
                return Err(WorkflowError::EmptyResource);
            }
            if !ids.insert(id) {
                return Err(WorkflowError::DuplicateResource(id.clone()));
            }
        }
        if self
            .compensation
            .iter()
            .any(|(source, target)| source.trim().is_empty() || target.trim().is_empty())
        {
            return Err(WorkflowError::EmptyResource);
        }
        Ok(())
    }

    pub fn node(&self, id: &str) -> Option<&NodeSpec> {
        self.flow.node(id)
    }
}
