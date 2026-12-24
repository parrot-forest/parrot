//! Adapter that exposes an existing Agent graph as an orchestration node.
//! Agent remains a peer application. This crate owns only the conversion and
//! lifecycle boundary, so Provider, MCP, media and Agent budgets stay in the
//! Agent crates.

use async_trait::async_trait;
use parrot_agent_core::AgentValue;
use parrot_agent_runtime::GraphRunner;
use parrot_orchestration_core::{NodeContext, NodeOutcome, NodeSpec, OrchestrationValue};
use parrot_orchestration_runtime::{NodeError, NodeExecutor};
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum AgentActivityError {
    #[error("agent value conversion failed: {0}")]
    Conversion(String),
    #[error("agent run failed: {0}")]
    Agent(String),
}

pub struct AgentActivity {
    runner: Arc<GraphRunner>,
}

impl AgentActivity {
    pub fn new(runner: Arc<GraphRunner>) -> Self {
        Self { runner }
    }
    pub fn runner(&self) -> &Arc<GraphRunner> {
        &self.runner
    }
}

#[async_trait]
impl NodeExecutor for AgentActivity {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let input = to_agent_value(context.input).map_err(|e| NodeError::Failed(e.to_string()))?;
        let result = self
            .runner
            .run(context.run_id.clone(), input)
            .await
            .map_err(|e| NodeError::Failed(AgentActivityError::Agent(e.to_string()).to_string()))?;
        let output =
            from_agent_value(result.output).map_err(|e| NodeError::Failed(e.to_string()))?;
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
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
