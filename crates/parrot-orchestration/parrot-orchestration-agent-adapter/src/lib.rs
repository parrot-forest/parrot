//! Adapter that exposes an existing Agent graph as an orchestration node.
//! Agent remains a peer application. This crate owns only the conversion and
//! lifecycle boundary, so Provider, MCP, media and Agent budgets stay in the
//! Agent crates.

use async_trait::async_trait;
use parrot_agent_core::{AgentValue, Metadata as AgentMetadata, TraceContext as AgentTraceContext};
use parrot_agent_runtime::{CancellationFlag as AgentCancellationFlag, GraphRunner, RunOverrides};
use parrot_orchestration_core::{NodeContext, NodeOutcome, NodeSpec, OrchestrationValue};
use parrot_orchestration_runtime::{CancellationHandle, NodeError, NodeExecutor};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, thiserror::Error)]
pub enum AgentActivityError {
    #[error("agent value conversion failed: {0}")]
    Conversion(String),
    #[error("agent run failed: {0}")]
    Agent(String),
    #[error("agent activity run not found: {0}")]
    RunNotFound(String),
    #[error("agent activity run is already active: {0}")]
    RunAlreadyActive(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentActivityStatus {
    Running,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentActivityInspection {
    pub run_id: String,
    pub status: AgentActivityStatus,
    pub last_error: Option<String>,
}

struct AgentActivityControl {
    cancellation: AgentCancellationFlag,
    inspection: AgentActivityInspection,
}

pub struct AgentActivity {
    runner: Arc<GraphRunner>,
    controls: Arc<Mutex<BTreeMap<String, AgentActivityControl>>>,
}

impl AgentActivity {
    pub fn new(runner: Arc<GraphRunner>) -> Self {
        Self {
            runner,
            controls: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }
    pub fn runner(&self) -> &Arc<GraphRunner> {
        &self.runner
    }

    /// Pauses an in-flight child run at the next Agent node boundary.
    pub fn pause(&self, run_id: &str, reason: impl Into<String>) -> Result<(), AgentActivityError> {
        let mut controls = self.controls.lock().expect("agent activity control lock");
        let control = controls
            .get_mut(run_id)
            .ok_or_else(|| AgentActivityError::RunNotFound(run_id.into()))?;
        control.cancellation.pause();
        control.inspection.status = AgentActivityStatus::Paused;
        control.inspection.last_error = Some(reason.into());
        Ok(())
    }

    /// Resumes a child run paused by [`Self::pause`].
    pub fn resume(&self, run_id: &str) -> Result<(), AgentActivityError> {
        let mut controls = self.controls.lock().expect("agent activity control lock");
        let control = controls
            .get_mut(run_id)
            .ok_or_else(|| AgentActivityError::RunNotFound(run_id.into()))?;
        control.cancellation.resume();
        if control.inspection.status == AgentActivityStatus::Paused {
            control.inspection.status = AgentActivityStatus::Running;
            control.inspection.last_error = None;
        }
        Ok(())
    }

    /// Cancels an in-flight child run and lets the orchestration node observe
    /// the cancellation as a structured `NodeError::Cancelled`.
    pub fn cancel(
        &self,
        run_id: &str,
        reason: impl Into<String>,
    ) -> Result<(), AgentActivityError> {
        let mut controls = self.controls.lock().expect("agent activity control lock");
        let control = controls
            .get_mut(run_id)
            .ok_or_else(|| AgentActivityError::RunNotFound(run_id.into()))?;
        control.cancellation.cancel();
        control.inspection.status = AgentActivityStatus::Cancelled;
        control.inspection.last_error = Some(reason.into());
        Ok(())
    }

    /// Returns the last observed lifecycle state for a child run.
    pub fn inspect(&self, run_id: &str) -> Option<AgentActivityInspection> {
        self.controls
            .lock()
            .expect("agent activity control lock")
            .get(run_id)
            .map(|control| control.inspection.clone())
    }

    fn register_run(
        &self,
        run_id: &str,
        cancellation: AgentCancellationFlag,
    ) -> Result<(), NodeError> {
        let mut controls = self.controls.lock().expect("agent activity control lock");
        if controls.get(run_id).is_some_and(|control| {
            matches!(
                control.inspection.status,
                AgentActivityStatus::Running | AgentActivityStatus::Paused
            )
        }) {
            return Err(NodeError::NonRetryable(
                AgentActivityError::RunAlreadyActive(run_id.into()).to_string(),
            ));
        }
        controls.insert(
            run_id.into(),
            AgentActivityControl {
                cancellation,
                inspection: AgentActivityInspection {
                    run_id: run_id.into(),
                    status: AgentActivityStatus::Running,
                    last_error: None,
                },
            },
        );
        Ok(())
    }

    fn finish_run(&self, run_id: &str, status: AgentActivityStatus, last_error: Option<String>) {
        if let Some(control) = self
            .controls
            .lock()
            .expect("agent activity control lock")
            .get_mut(run_id)
        {
            control.inspection.status = status;
            control.inspection.last_error = last_error;
        }
    }
}

#[async_trait]
impl NodeExecutor for AgentActivity {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let input = to_agent_value(context.input).map_err(|e| NodeError::Failed(e.to_string()))?;
        let mut metadata = context
            .metadata
            .into_iter()
            .map(|(key, value)| to_agent_value(value).map(|value| (key, value)))
            .collect::<Result<AgentMetadata, _>>()
            .map_err(|error| NodeError::Failed(error.to_string()))?;
        metadata.insert(
            "parrot.application_id".into(),
            AgentValue::Text(context.application_id),
        );
        metadata.insert(
            "parrot.runtime_id".into(),
            AgentValue::Text(context.runtime_id),
        );
        metadata.insert(
            "parrot.tenant_id".into(),
            AgentValue::Text(context.tenant_id),
        );
        metadata.insert("parrot.node_id".into(), AgentValue::Text(context.node_id));
        metadata.insert("parrot.step_id".into(), AgentValue::Text(context.step_id));

        let now_ms = now_unix_ms();
        let remaining_steps = context
            .budget
            .max_steps
            .checked_sub(context.budget.consumed_steps);
        let remaining_budget_ms = context
            .budget
            .max_wall_time_ms
            .checked_sub(context.budget.consumed_wall_time_ms);
        let remaining_deadline_ms = context
            .deadline_unix_ms
            .map(|deadline| deadline.saturating_sub(now_ms));
        let remaining_wall_time_ms = match (remaining_budget_ms, remaining_deadline_ms) {
            (Some(budget), Some(deadline)) => Some(budget.min(deadline)),
            (Some(budget), None) => Some(budget),
            (None, Some(deadline)) => Some(deadline),
            (None, None) => None,
        };
        if remaining_steps == Some(0) || remaining_wall_time_ms == Some(0) {
            return Err(NodeError::NonRetryable(
                AgentActivityError::Agent("orchestration budget exhausted".into()).to_string(),
            ));
        }

        let overrides = RunOverrides {
            trace: Some(AgentTraceContext {
                trace_id: context.trace.trace_id,
                span_id: context.trace.span_id,
                // The Agent graph is a child of the current orchestration
                // node. GraphRunner will use this span as the child node's
                // parent, preserving the full application trace hierarchy.
                parent_span_id: None,
            }),
            metadata,
            max_steps: remaining_steps,
            max_wall_time_ms: remaining_wall_time_ms,
        };
        let agent_cancellation = AgentCancellationFlag::new();
        self.register_run(&context.run_id, agent_cancellation.clone())?;
        let run = self.runner.run_with_context(
            context.run_id.clone(),
            input,
            &agent_cancellation,
            overrides,
        );
        tokio::pin!(run);
        let mut cancellation_signal = cancellation.subscribe();
        let result = tokio::select! {
            result = &mut run => result,
            _ = cancellation_signal.wait_for(|cancelled| *cancelled) => {
                agent_cancellation.cancel();
                self.finish_run(
                    &context.run_id,
                    AgentActivityStatus::Cancelled,
                    Some("orchestration cancellation".into()),
                );
                return Err(NodeError::Cancelled);
            }
        };
        let result = match result {
            Ok(result) => {
                self.finish_run(&context.run_id, AgentActivityStatus::Completed, None);
                result
            }
            Err(error) => {
                let node_error = map_agent_error(error);
                let status = if matches!(node_error, NodeError::Cancelled) {
                    AgentActivityStatus::Cancelled
                } else {
                    AgentActivityStatus::Failed
                };
                self.finish_run(&context.run_id, status, Some(node_error.to_string()));
                return Err(node_error);
            }
        };
        let output =
            from_agent_value(result.output).map_err(|e| NodeError::Failed(e.to_string()))?;
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
}

fn map_agent_error(error: parrot_agent_runtime::RuntimeError) -> NodeError {
    match error {
        parrot_agent_runtime::RuntimeError::Cancelled(_) => NodeError::Cancelled,
        e @ (parrot_agent_runtime::RuntimeError::StepBudgetExceeded
        | parrot_agent_runtime::RuntimeError::WallTimeExceeded
        | parrot_agent_runtime::RuntimeError::InvalidInput(_)
        | parrot_agent_runtime::RuntimeError::Graph(_)) => {
            NodeError::NonRetryable(AgentActivityError::Agent(e.to_string()).to_string())
        }
        error => NodeError::Failed(AgentActivityError::Agent(error.to_string()).to_string()),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn to_agent_value(value: OrchestrationValue) -> Result<AgentValue, AgentActivityError> {
    Ok(match value {
        OrchestrationValue::Null => AgentValue::Null,
        OrchestrationValue::Bool(v) => AgentValue::Bool(v),
        OrchestrationValue::Integer(v) => AgentValue::Integer(v),
        OrchestrationValue::Number(v) if v.is_finite() => AgentValue::Float(v),
        OrchestrationValue::Number(_) => {
            return Err(AgentActivityError::Conversion("non-finite number".into()))
        }
        OrchestrationValue::Text(v) => AgentValue::Text(v),
        OrchestrationValue::Bytes(v) => AgentValue::Bytes(v),
        OrchestrationValue::Media(v) => AgentValue::Media(parrot_agent_core::MediaRef {
            source: match (v.uri, v.bytes) {
                (Some(uri), _) => parrot_agent_core::MediaSource::Uri {
                    value: uri,
                    allowlisted: true,
                },
                (None, Some(bytes)) => parrot_agent_core::MediaSource::Inline(bytes),
                (None, None) => {
                    return Err(AgentActivityError::Conversion(
                        "media has neither uri nor bytes".into(),
                    ))
                }
            },
            media_type: v.media_type,
            size_bytes: None,
            duration_ms: None,
            width: None,
            height: None,
            checksum: None,
        }),
        OrchestrationValue::List(v) => AgentValue::List(
            v.into_iter()
                .map(to_agent_value)
                .collect::<Result<_, _>>()?,
        ),
        OrchestrationValue::Map(v) => AgentValue::Map(
            v.into_iter()
                .map(|(key, value)| Ok((key, to_agent_value(value)?)))
                .collect::<Result<_, AgentActivityError>>()?,
        ),
    })
}

fn from_agent_value(value: AgentValue) -> Result<OrchestrationValue, AgentActivityError> {
    match value {
        AgentValue::Null => Ok(OrchestrationValue::Null),
        AgentValue::Bool(v) => Ok(OrchestrationValue::Bool(v)),
        AgentValue::Integer(v) => Ok(OrchestrationValue::Integer(v)),
        AgentValue::Float(v) if v.is_finite() => Ok(OrchestrationValue::Number(v)),
        AgentValue::Float(_) => Err(AgentActivityError::Conversion("non-finite float".into())),
        AgentValue::Text(v) | AgentValue::Symbol(v) => Ok(OrchestrationValue::Text(v)),
        AgentValue::Bytes(v) => Ok(OrchestrationValue::Bytes(v)),
        AgentValue::Media(v) => Ok(OrchestrationValue::Media(
            parrot_orchestration_core::MediaValue {
                media_type: v.media_type,
                uri: match &v.source {
                    parrot_agent_core::MediaSource::Uri { value, .. } => Some(value.clone()),
                    _ => None,
                },
                bytes: match v.source {
                    parrot_agent_core::MediaSource::Inline(data) => Some(data),
                    _ => None,
                },
                metadata: Default::default(),
            },
        )),
        AgentValue::Reference { namespace, key } => Ok(OrchestrationValue::Map(
            [
                (
                    String::from("namespace"),
                    OrchestrationValue::Text(namespace),
                ),
                (String::from("key"), OrchestrationValue::Text(key)),
            ]
            .into_iter()
            .collect(),
        )),
        AgentValue::List(values) => Ok(OrchestrationValue::List(
            values
                .into_iter()
                .map(from_agent_value)
                .collect::<Result<_, _>>()?,
        )),
        AgentValue::Map(values) => Ok(OrchestrationValue::Map(
            values
                .into_iter()
                .map(|(key, value)| Ok((key, from_agent_value(value)?)))
                .collect::<Result<_, AgentActivityError>>()?,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::MediaValue;

    #[test]
    fn media_value_round_trips_without_losing_inline_bytes() {
        let value = OrchestrationValue::Media(MediaValue {
            media_type: "audio/wav".into(),
            uri: None,
            bytes: Some(vec![1, 2, 3]),
            metadata: Default::default(),
        });
        let agent = to_agent_value(value.clone()).unwrap();
        assert!(matches!(agent, AgentValue::Media(_)));
        assert_eq!(from_agent_value(agent).unwrap(), value);
    }
}
