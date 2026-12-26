use super::{
    agent_value_to_orchestration, now_unix_ms, unknown_from_mcp_error, unknown_response,
    AgentValue, DecisionError, FactRequest, FactResponse, McpFactProvider, McpResponse,
    McpTransport, UnknownReason,
};
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue, ValueLimits};
use parrot_orchestration_runtime::{AtomicEventStore, DurableError, DurableNamespace};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct FactJournal {
    events: Arc<dyn AtomicEventStore>,
    scope: DurableNamespace,
    fact: String,
    capability: String,
    status_tool: String,
}

impl<T> McpFactProvider<T> {
    /// Opt into a receipt-aware MCP tool pair. Both tools must return structured
    /// status and echo the supplied operation_id. The status tool must never
    /// dispatch the original operation. Use one trusted binding per fact.
    pub fn with_durable_recovery(
        mut self,
        events: Arc<dyn AtomicEventStore>,
        scope: DurableNamespace,
        fact: impl Into<String>,
        capability: impl Into<String>,
        status_tool: impl Into<String>,
    ) -> Result<Self, DecisionError> {
        let journal = FactJournal {
            events,
            scope,
            fact: fact.into(),
            capability: capability.into(),
            status_tool: status_tool.into(),
        };
        if [
            &journal.scope.application_id,
            &journal.scope.runtime_id,
            &journal.scope.tenant_id,
            &journal.scope.run_id,
            &self.provider_name,
            &journal.fact,
            &journal.capability,
            &journal.status_tool,
        ]
        .iter()
        .any(|s| s.trim().is_empty())
            || journal.fact == journal.status_tool
        {
            return Err(DecisionError::InvalidInput(
                "invalid durable MCP route".into(),
            ));
        }
        self.journal = Some(journal);
        Ok(self)
    }
}

#[derive(Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    scope: DurableNamespace,
    provider: String,
    fact: String,
    capability: String,
    status_tool: String,
    idempotency_key: String,
    original_request_id: String,
}

impl Intent {
    // Permission and reconciliation route are checked against the original
    // intent, never used to turn a changed grant into a fresh dispatch.
    fn operation_id(&self) -> Result<String, DecisionError> {
        let identity = serde_json::to_vec(&(
            &self.scope,
            &self.provider,
            &self.fact,
            &self.idempotency_key,
        ))
        .map_err(|e| DecisionError::InvalidInput(e.to_string()))?;
        Ok(format!("mcp-fact:v1:{:x}", Sha256::digest(identity)))
    }

    fn event(
        &self,
        operation: &str,
        response: Option<&FactResponse>,
    ) -> Result<OrchestrationEvent, DecisionError> {
        let body = serde_json::to_string(&(self, response))
            .map_err(|e| DecisionError::InvalidOutput(e.to_string()))?;
        let decoded: (Self, Option<FactResponse>) =
            serde_json::from_str(&body).map_err(|_| invalid_history())?;
        if decoded.0 != *self || decoded.1.as_ref() != response {
            return Err(invalid_history());
        }
        Ok(OrchestrationEvent {
            run_id: operation.into(),
            // Unique per attempt: the event store accepts identical event-id replays.
            event_id: Uuid::new_v4().to_string(),
            node_id: Some(self.fact.clone()),
            step_id: Some(self.original_request_id.clone()),
            kind: if response.is_some() {
                EventKind::NodeCompleted
            } else {
                EventKind::NodeStarted
            },
            payload: Some(OrchestrationValue::Text(body)),
        })
    }
}

fn invalid_history() -> DecisionError {
    DecisionError::InvalidOutput("invalid durable MCP fact history".into())
}

fn unresolved(reason: &str, retryable: bool) -> FactResponse {
    unknown_response(
        UnknownReason::Other("mcp_outcome_unknown".into()),
        retryable,
        reason,
    )
}

fn storage_error(error: DurableError) -> FactResponse {
    match error {
        DurableError::Fenced => unresolved("MCP fact journal access fenced", false),
        DurableError::Unknown { operation_id, .. } => unresolved(
            &format!("MCP fact journal acknowledgement unknown for {operation_id}"),
            true,
        ),
        _ => unresolved(
            "MCP fact journal unavailable; retry with the same key",
            true,
        ),
    }
}

enum History {
    Empty,
    Started(Intent),
    Completed(FactResponse),
}

impl FactJournal {
    async fn read(&self, operation: &str, expected: &Intent) -> Result<History, Box<FactResponse>> {
        let page = self
            .events
            .read_from(operation, None, 2)
            .await
            .map_err(|error| Box::new(storage_error(error)))?;
        let invalid = || {
            Box::new(unresolved(
                "MCP fact journal identity or history mismatch",
                false,
            ))
        };
        if page.next.is_some() || page.events.len() > 2 {
            return Err(invalid());
        }
        let mut history = History::Empty;
        let mut previous = None;
        for event in page.events {
            let Some(OrchestrationValue::Text(body)) = event.payload else {
                return Err(invalid());
            };
            let (intent, response): (Intent, Option<FactResponse>) =
                serde_json::from_str(&body).map_err(|_| invalid())?;
            let mut binding = expected.clone();
            binding.original_request_id = intent.original_request_id.clone();
            if intent != binding
                || intent.original_request_id.trim().is_empty()
                || event.run_id != operation
                || event.node_id.as_ref() != Some(&intent.fact)
                || event.step_id.as_ref() != Some(&intent.original_request_id)
                || Uuid::parse_str(&event.event_id).is_err()
                || previous.as_ref() == Some(&event.event_id)
            {
                return Err(invalid());
            }
            previous = Some(event.event_id);
            history = match (history, event.kind, response) {
                (History::Empty, EventKind::NodeStarted, None) => History::Started(intent),
                (History::Started(first), EventKind::NodeCompleted, Some(result))
                    if first == intent
                        && result.unknown.is_none()
                        && !result.source_version.trim().is_empty()
                        && result
                            .value
                            .as_ref()
                            .is_some_and(|v| v.validate(ValueLimits::default()).is_ok()) =>
                {
                    History::Completed(result)
                }
                _ => return Err(invalid()),
            };
        }
        Ok(history)
    }

    pub(super) async fn fetch<T: McpTransport>(
        &self,
        provider: &McpFactProvider<T>,
        request: &FactRequest,
        arguments: AgentValue,
    ) -> Result<FactResponse, DecisionError> {
        if self.scope.tenant_id != request.tenant_id
            || self.fact != request.fact_name
            || self.capability != request.required_capability
            || request.request_id.trim().is_empty()
            || request.idempotency_key.trim().is_empty()
        {
            return Ok(unresolved("MCP fact route or grant mismatch", false));
        }
        let expected = Intent {
            scope: self.scope.clone(),
            provider: request.provider.clone(),
            fact: self.fact.clone(),
            capability: self.capability.clone(),
            status_tool: self.status_tool.clone(),
            idempotency_key: request.idempotency_key.clone(),
            original_request_id: request.request_id.clone(),
        };
        let operation = expected.operation_id()?;
        let history = match self.read(&operation, &expected).await {
            Ok(History::Completed(result)) => return Ok(result),
            Ok(history) => history,
            Err(error) => return Ok(*error),
        };
        let session = provider.session.lock().await;
        if !session.capabilities().is_some_and(|c| c.tools) {
            return Ok(unknown_from_mcp_error(
                parrot_agent_mcp::McpError::NotInitialized,
                &request.provider,
            ));
        }
        if now_unix_ms() >= request.deadline {
            return Ok(unknown_response(
                UnknownReason::DeadlineExceeded,
                true,
                "MCP session admission expired",
            ));
        }
        let (intent, tool) = match history {
            History::Started(intent) => (intent, &self.status_tool),
            History::Empty => {
                let start = expected.event(&operation, None)?;
                match self
                    .events
                    .append_batch_if(&operation, 0, vec![start])
                    .await
                {
                    Ok(()) => (expected.clone(), &self.fact),
                    Err(DurableError::Conflict) => match self.read(&operation, &expected).await {
                        Ok(History::Started(intent)) => (intent, &self.status_tool),
                        Ok(History::Completed(value)) => return Ok(value),
                        Ok(History::Empty) => {
                            return Ok(unresolved("MCP admission conflict", true))
                        }
                        Err(error) => return Ok(*error),
                    },
                    Err(error) => return Ok(storage_error(error)),
                }
            }
            History::Completed(result) => return Ok(result),
        };
        let AgentValue::Map(mut fields) = arguments else {
            return Err(invalid_history());
        };
        fields.insert("operation_id".into(), AgentValue::Text(operation.clone()));
        fields.insert(
            "original_request_id".into(),
            AgentValue::Text(intent.original_request_id.clone()),
        );
        if now_unix_ms() >= request.deadline {
            return Ok(unknown_response(
                UnknownReason::DeadlineExceeded,
                true,
                "MCP dispatch expired",
            ));
        }
        let reply = session
            .call_tool(tool.clone(), AgentValue::Map(fields))
            .await;
        drop(session);
        let value = match reply {
            Ok(reply) => receipt(reply, &operation),
            Err(error) => return Ok(unknown_from_mcp_error(error, &request.provider)),
        };
        if value.unknown.is_some() {
            return Ok(value);
        }
        let terminal = intent.event(&operation, Some(&value))?;
        match self
            .events
            .append_batch_if(&operation, 1, vec![terminal])
            .await
        {
            Ok(()) => Ok(value),
            Err(DurableError::Conflict) => match self.read(&operation, &intent).await {
                Ok(History::Completed(existing)) if value == existing => Ok(existing),
                Err(error) => Ok(*error),
                _ => Ok(unresolved("MCP fact receipts disagree", false)),
            },
            Err(error) => Ok(storage_error(error)),
        }
    }
}

fn receipt(response: McpResponse, operation: &str) -> FactResponse {
    let invalid = || unresolved("invalid or mismatched MCP fact receipt", false);
    let McpResponse::ToolResult {
        structured: Some(AgentValue::Map(mut fields)),
        is_error: false,
        ..
    } = response
    else {
        return invalid();
    };
    if !matches!(fields.remove("operation_id"), Some(AgentValue::Text(id)) if id == operation) {
        return invalid();
    }
    match fields.remove("status") {
        Some(AgentValue::Text(status)) if status == "completed" => {}
        Some(AgentValue::Text(status)) if matches!(status.as_str(), "pending" | "not_found") => {
            return unresolved("MCP fact has no confirmed result", true)
        }
        _ => return invalid(),
    }
    let Some(AgentValue::Text(source_version)) = fields.remove("source_version") else {
        return invalid();
    };
    let Some(value) = fields
        .remove("value")
        .and_then(|v| agent_value_to_orchestration(v).ok())
    else {
        return invalid();
    };
    if source_version.trim().is_empty() || value.validate(ValueLimits::default()).is_err() {
        return invalid();
    }
    FactResponse {
        value: Some(value),
        source_version,
        unknown: None,
    }
}
