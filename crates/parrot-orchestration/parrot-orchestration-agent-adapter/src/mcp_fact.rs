//! MCP-backed external facts for the Decision application.
//!
//! The adapter intentionally depends on the existing Agent MCP session rather
//! than defining a second protocol client. MCP remains an Agent-side concern,
//! while this module only translates the Decision fact contract at the
//! application boundary.

use async_trait::async_trait;
use parrot_agent_core::{AgentValue, ContentPart};
use parrot_agent_mcp::{McpError, McpResponse, McpSession, McpTransport};
use parrot_decision_core::{
    DecisionError, ExternalFactProvider, FactRequest, FactResponse, UnknownOutcome, UnknownReason,
};
use parrot_orchestration_core::OrchestrationValue;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

mod recovery;

/// A Decision fact provider backed by one initialized MCP session.
///
/// `provider_name` is part of the admission contract. A request for another
/// provider is rejected before the MCP tool is called, which prevents a graph
/// from accidentally routing a fact to the wrong remote service.
#[derive(Clone)]
pub struct McpFactProvider<T> {
    session: Arc<Mutex<McpSession<T>>>,
    provider_name: String,
    journal: Option<recovery::FactJournal>,
}

impl<T> McpFactProvider<T> {
    pub fn new(session: Arc<Mutex<McpSession<T>>>, provider_name: impl Into<String>) -> Self {
        Self {
            session,
            provider_name: provider_name.into(),
            journal: None,
        }
    }

    pub fn session(&self) -> &Arc<Mutex<McpSession<T>>> {
        &self.session
    }

    pub fn provider_name(&self) -> &str {
        &self.provider_name
    }
}

#[async_trait]
impl<T> ExternalFactProvider for McpFactProvider<T>
where
    T: McpTransport + 'static,
{
    fn allows_gateway_cache(&self) -> bool {
        self.journal.is_none()
    }

    async fn fetch(&self, request: FactRequest) -> Result<FactResponse, DecisionError> {
        use parrot_orchestration_runtime::observation::{observe, Outcome};
        observe(
            "orchestration.mcp.fact",
            self.fetch_inner(request),
            |result| match result {
                Ok(fact) if fact.unknown.is_some() => Outcome::Unknown,
                Ok(_) => Outcome::Completed,
                Err(_) => Outcome::Failed,
            },
        )
        .await
    }
}

impl<T: McpTransport + 'static> McpFactProvider<T> {
    async fn fetch_inner(&self, request: FactRequest) -> Result<FactResponse, DecisionError> {
        if request.provider != self.provider_name {
            return Err(DecisionError::InvalidInput(format!(
                "MCP provider mismatch: expected {}, got {}",
                self.provider_name, request.provider
            )));
        }
        if request.fact_name.trim().is_empty() {
            return Err(DecisionError::InvalidInput(
                "MCP fact name must not be empty".into(),
            ));
        }
        if request.deadline <= request.now_unix_ms {
            return Ok(unknown_response(
                UnknownReason::DeadlineExceeded,
                true,
                "MCP fact deadline has elapsed",
            ));
        }

        let arguments = fact_arguments(&request)?;
        let remaining = request.deadline.saturating_sub(now_unix_ms());
        if remaining == 0 {
            return Ok(unknown_response(
                UnknownReason::DeadlineExceeded,
                true,
                "MCP fact deadline elapsed before dispatch",
            ));
        }

        if let Some(journal) = &self.journal {
            let fetch = journal.fetch(self, &request, arguments);
            return tokio::time::timeout(Duration::from_millis(remaining), fetch)
                .await
                .unwrap_or_else(|_| {
                    Ok(unknown_response(
                        UnknownReason::DeadlineExceeded,
                        true,
                        "MCP deadline exceeded; reconcile with the original operation key",
                    ))
                });
        }
        let call = async {
            let session = self.session.lock().await;
            if now_unix_ms() >= request.deadline {
                return None;
            }
            Some(
                session
                    .call_tool(request.fact_name.clone(), arguments)
                    .await,
            )
        };
        let response = match tokio::time::timeout(Duration::from_millis(remaining), call).await {
            Ok(Some(Ok(response))) => response,
            Ok(Some(Err(error))) => return Ok(unknown_from_mcp_error(error, &request.provider)),
            Ok(None) | Err(_) => {
                return Ok(unknown_response(
                    UnknownReason::DeadlineExceeded,
                    true,
                    "MCP fact tool call exceeded its deadline",
                ))
            }
        };

        match response {
            McpResponse::ToolResult {
                content: _,
                structured: _,
                is_error,
            } if is_error => Ok(unknown_response(
                UnknownReason::Other("mcp_tool_error".into()),
                false,
                "MCP tool returned an error result",
            )),
            McpResponse::ToolResult {
                content,
                structured,
                is_error: false,
            } => {
                let value = match structured {
                    Some(value) => agent_value_to_orchestration(value)
                        .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?,
                    None => content_to_orchestration(&content)
                        .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?
                        .ok_or_else(|| {
                            DecisionError::InvalidOutput(
                                "MCP tool result did not contain structured or content data".into(),
                            )
                        })?,
                };
                Ok(FactResponse {
                    value: Some(value),
                    source_version: format!("mcp:{}:{}", request.provider, request.fact_name),
                    unknown: None,
                })
            }
            _ => Err(DecisionError::InvalidOutput(
                "MCP session returned a non-tool response for a fact call".into(),
            )),
        }
    }
}

fn fact_arguments(request: &FactRequest) -> Result<AgentValue, DecisionError> {
    let integer = |name: &str, value: u64| {
        i64::try_from(value).map(AgentValue::Integer).map_err(|_| {
            DecisionError::InvalidInput(format!("MCP fact field {name} exceeds signed range"))
        })
    };
    let mut values = BTreeMap::new();
    values.insert(
        "provider".into(),
        AgentValue::Text(request.provider.clone()),
    );
    values.insert(
        "fact_name".into(),
        AgentValue::Text(request.fact_name.clone()),
    );
    values.insert(
        "tenant_id".into(),
        AgentValue::Text(request.tenant_id.clone()),
    );
    values.insert(
        "request_id".into(),
        AgentValue::Text(request.request_id.clone()),
    );
    values.insert("deadline".into(), integer("deadline", request.deadline)?);
    values.insert(
        "now_unix_ms".into(),
        integer("now_unix_ms", request.now_unix_ms)?,
    );
    values.insert(
        "required_capability".into(),
        AgentValue::Text(request.required_capability.clone()),
    );
    values.insert(
        "idempotency_key".into(),
        AgentValue::Text(request.idempotency_key.clone()),
    );
    Ok(AgentValue::Map(values))
}

fn unknown_response(reason: UnknownReason, retryable: bool, explanation: &str) -> FactResponse {
    FactResponse {
        value: None,
        source_version: "mcp-unknown".into(),
        unknown: Some(UnknownOutcome {
            reason,
            retryable,
            explanation: explanation.into(),
            input_digest: None,
            snapshot_id: None,
        }),
    }
}

fn unknown_from_mcp_error(error: McpError, provider: &str) -> FactResponse {
    if matches!(error, McpError::OutcomeUnknown) {
        if let Some(m) = parrot_orchestration_runtime::metrics::Metrics::current() {
            m.mcp_outcome_unknown();
        }
    }
    let explanation = error.to_string();
    let (reason, retryable) = match &error {
        McpError::OutcomeUnknown => (UnknownReason::Other("mcp_outcome_unknown".into()), true),
        McpError::Disconnected => (
            UnknownReason::ExternalUnavailable {
                provider: provider.into(),
            },
            true,
        ),
        McpError::Cancelled => (UnknownReason::Cancelled, false),
        McpError::NotInitialized => (
            UnknownReason::Other("mcp_session_not_initialized".into()),
            false,
        ),
        McpError::Unsupported(capability) => (
            UnknownReason::Other(format!("mcp_capability_unsupported:{capability}")),
            false,
        ),
        McpError::Protocol(_) => (UnknownReason::Other("mcp_protocol_error".into()), false),
    };
    unknown_response(reason, retryable, &explanation)
}

#[tokio::test]
async fn metrics_mcp_distinguishes_unknown_from_request_rejection() {
    let m = parrot_orchestration_runtime::metrics::Metrics::default();
    m.scope(async {
        let _ = unknown_from_mcp_error(McpError::OutcomeUnknown, "secret");
        let _ = unknown_from_mcp_error(McpError::NotInitialized, "secret");
    })
    .await;
    assert!(m
        .prometheus()
        .contains("orchestration_mcp_outcome_unknown_total 1\n"));
    assert!(!m.prometheus().contains("secret"));
}

fn agent_value_to_orchestration(value: AgentValue) -> Result<OrchestrationValue, ConversionError> {
    match value {
        AgentValue::Null => Ok(OrchestrationValue::Null),
        AgentValue::Bool(value) => Ok(OrchestrationValue::Bool(value)),
        AgentValue::Integer(value) => Ok(OrchestrationValue::Integer(value)),
        AgentValue::Float(value) if value.is_finite() => Ok(OrchestrationValue::Number(value)),
        AgentValue::Float(_) => Err(ConversionError("non-finite MCP float".into())),
        AgentValue::Text(value) | AgentValue::Symbol(value) => Ok(OrchestrationValue::Text(value)),
        AgentValue::Bytes(value) => Ok(OrchestrationValue::Bytes(value)),
        AgentValue::Media(value) => {
            let mut metadata = BTreeMap::new();
            if let Some(size) = value.size_bytes {
                metadata.insert("size_bytes".into(), size.to_string());
            }
            if let Some(duration) = value.duration_ms {
                metadata.insert("duration_ms".into(), duration.to_string());
            }
            if let Some(width) = value.width {
                metadata.insert("width".into(), width.to_string());
            }
            if let Some(height) = value.height {
                metadata.insert("height".into(), height.to_string());
            }
            if let Some(checksum) = value.checksum {
                metadata.insert(
                    "sha256".into(),
                    checksum.iter().map(|byte| format!("{byte:02x}")).collect(),
                );
            }
            Ok(OrchestrationValue::Media(
                parrot_orchestration_core::MediaValue {
                    media_type: value.media_type,
                    uri: match &value.source {
                        parrot_agent_core::MediaSource::Uri { value, .. } => Some(value.clone()),
                        _ => None,
                    },
                    bytes: match &value.source {
                        parrot_agent_core::MediaSource::Inline(bytes) => Some(bytes.clone()),
                        _ => None,
                    },
                    reference: match &value.source {
                        parrot_agent_core::MediaSource::Reference { namespace, key } => {
                            Some(parrot_orchestration_core::MediaReference {
                                namespace: namespace.clone(),
                                key: key.clone(),
                            })
                        }
                        _ => None,
                    },
                    metadata,
                },
            ))
        }
        AgentValue::Reference { namespace, key } => Ok(OrchestrationValue::Map(
            [
                ("namespace".into(), OrchestrationValue::Text(namespace)),
                ("key".into(), OrchestrationValue::Text(key)),
            ]
            .into_iter()
            .collect(),
        )),
        AgentValue::List(values) => Ok(OrchestrationValue::List(
            values
                .into_iter()
                .map(agent_value_to_orchestration)
                .collect::<Result<_, _>>()?,
        )),
        AgentValue::Map(values) => Ok(OrchestrationValue::Map(
            values
                .into_iter()
                .map(|(key, value)| Ok((key, agent_value_to_orchestration(value)?)))
                .collect::<Result<_, ConversionError>>()?,
        )),
    }
}

fn content_to_orchestration(
    content: &[ContentPart],
) -> Result<Option<OrchestrationValue>, ConversionError> {
    let values = content
        .iter()
        .map(|part| match part {
            ContentPart::Text { text } => Ok(OrchestrationValue::Text(text.clone())),
            ContentPart::Data { value, .. } => agent_value_to_orchestration(value.clone()),
            ContentPart::Image { media, .. }
            | ContentPart::Audio { media, .. }
            | ContentPart::Video { media, .. }
            | ContentPart::File { media, .. } => {
                agent_value_to_orchestration(AgentValue::Media(media.clone()))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    match values.as_slice() {
        [value] => Ok(Some(value.clone())),
        [] => Ok(None),
        _ => Ok(Some(OrchestrationValue::List(values))),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("MCP value conversion failed: {0}")]
struct ConversionError(String);

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
