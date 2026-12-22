use async_trait::async_trait;
use parrot_agent_core::{
    validate_tool_effect, AgentValue, CapabilityPolicy, ToolCall, ToolDefinition, ToolError,
    UsageBudget, UsageTotals,
};
use parrot_api::types::BoxedActorRef;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use thiserror::Error;
use tokio::time::timeout;

#[async_trait]
pub trait ToolExecutor: Send + Sync {
    async fn execute(&self, call: ToolCall) -> Result<AgentValue, ToolError>;
}

#[derive(Debug, Error)]
pub enum ToolRuntimeError {
    #[error("tool {0} is not registered")]
    NotFound(String),
    #[error(transparent)]
    Tool(#[from] ToolError),
    #[error("tool call with idempotency key {0} has a conflicting input")]
    IdempotencyConflict(String),
    #[error("tool {0} is denied by capability policy")]
    PermissionDenied(String),
    #[error("tool usage budget exceeded: {0}")]
    BudgetExceeded(String),
}

#[derive(Clone)]
struct RegisteredTool {
    definition: ToolDefinition,
    executor: Arc<dyn ToolExecutor>,
}

#[derive(Clone, Default)]
pub struct ToolRegistry {
    tools: Arc<Mutex<HashMap<String, RegisteredTool>>>,
}

impl ToolRegistry {
    pub fn register(
        &self,
        definition: ToolDefinition,
        executor: Arc<dyn ToolExecutor>,
    ) -> Result<(), ToolRuntimeError> {
        if definition.name.trim().is_empty() {
            return Err(ToolError::EmptyName.into());
        }
        self.tools
            .lock()
            .expect("tool registry mutex poisoned")
            .insert(
                definition.name.clone(),
                RegisteredTool {
                    definition,
                    executor,
                },
            );
        Ok(())
    }
    pub fn definition(&self, name: &str) -> Option<ToolDefinition> {
        self.tools
            .lock()
            .expect("tool registry mutex poisoned")
            .get(name)
            .map(|tool| tool.definition.clone())
    }
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .tools
            .lock()
            .expect("tool registry mutex poisoned")
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }
}

#[derive(Clone, Debug)]
pub struct ToolPolicy {
    pub capabilities: CapabilityPolicy,
    pub budget: UsageBudget,
}

impl Default for ToolPolicy {
    fn default() -> Self {
        Self {
            capabilities: CapabilityPolicy {
                network: true,
                filesystem: true,
                media: true,
                allowed_tools: Default::default(),
                allowed_providers: Default::default(),
            },
            budget: Default::default(),
        }
    }
}

#[derive(Clone)]
pub struct ToolRunner {
    registry: ToolRegistry,
    completed: Arc<Mutex<HashMap<String, (AgentValue, AgentValue)>>>,
    policy: ToolPolicy,
    usage: Arc<Mutex<UsageTotals>>,
}

impl ToolRunner {
    pub fn new(registry: ToolRegistry) -> Self {
        Self {
            registry,
            completed: Default::default(),
            policy: Default::default(),
            usage: Default::default(),
        }
    }
    pub fn with_policy(mut self, policy: ToolPolicy) -> Self {
        self.policy = policy;
        self
    }
    pub fn usage(&self) -> UsageTotals {
        *self.usage.lock().expect("tool usage mutex poisoned")
    }
    pub async fn call(&self, call: ToolCall) -> Result<AgentValue, ToolRuntimeError> {
        let registered = self
            .registry
            .tools
            .lock()
            .expect("tool registry mutex poisoned")
            .get(&call.tool.name)
            .cloned()
            .ok_or_else(|| ToolRuntimeError::NotFound(call.tool.name.clone()))?;
        if !self.policy.capabilities.allows_tool(&registered.definition)
            || (!self.policy.capabilities.allowed_tools.is_empty()
                && !self
                    .policy
                    .capabilities
                    .allowed_tools
                    .contains(&registered.definition.name))
        {
            return Err(ToolRuntimeError::PermissionDenied(
                registered.definition.name.clone(),
            ));
        }
        registered.definition.validate_input(&call.input)?;
        let input = call.input.clone();
        validate_tool_effect(&registered.definition, call.idempotency_key.is_some())?;
        if let Some(key) = &call.idempotency_key {
            if let Some((input, output)) = self
                .completed
                .lock()
                .expect("tool idempotency mutex poisoned")
                .get(key)
                .cloned()
            {
                if input != call.input {
                    return Err(ToolRuntimeError::IdempotencyConflict(key.clone()));
                }
                return Ok(output);
            }
            let output = match registered.definition.timeout() {
                Some(limit) => timeout(limit, registered.executor.execute(call.clone()))
                    .await
                    .map_err(|_| ToolError::TimedOut)??,
                None => registered.executor.execute(call.clone()).await?,
            };
            registered.definition.validate_output(&output)?;
            let bytes = serde_json::to_vec(&input)
                .map(|value| value.len() as u64)
                .unwrap_or_default()
                .saturating_add(
                    serde_json::to_vec(&output)
                        .map(|value| value.len() as u64)
                        .unwrap_or_default(),
                );
            self.usage
                .lock()
                .expect("tool usage mutex poisoned")
                .charge(self.policy.budget, 0, 0, bytes, 0)
                .map_err(|error| ToolRuntimeError::BudgetExceeded(error.to_string()))?;
            self.completed
                .lock()
                .expect("tool idempotency mutex poisoned")
                .insert(key.clone(), (call.input, output.clone()));
            Ok(output)
        } else {
            let output = match registered.definition.timeout() {
                Some(limit) => timeout(limit, registered.executor.execute(call))
                    .await
                    .map_err(|_| ToolError::TimedOut)??,
                None => registered.executor.execute(call).await?,
            };
            registered.definition.validate_output(&output)?;
            let bytes = serde_json::to_vec(&input)
                .map(|value| value.len() as u64)
                .unwrap_or_default()
                .saturating_add(
                    serde_json::to_vec(&output)
                        .map(|value| value.len() as u64)
                        .unwrap_or_default(),
                );
            self.usage
                .lock()
                .expect("tool usage mutex poisoned")
                .charge(self.policy.budget, 0, 0, bytes, 0)
                .map_err(|error| ToolRuntimeError::BudgetExceeded(error.to_string()))?;
            Ok(output)
        }
    }
}

pub struct ActorToolAdapter {
    actor: BoxedActorRef,
}
impl ActorToolAdapter {
    pub fn new(actor: BoxedActorRef) -> Self {
        Self { actor }
    }
}
#[derive(Clone, Debug)]
pub struct ActorToolRequest {
    pub call_id: String,
    pub tool_name: String,
    pub input: AgentValue,
}
#[derive(Clone, Debug)]
pub struct ActorToolResponse {
    pub output: AgentValue,
}

#[async_trait]
impl ToolExecutor for ActorToolAdapter {
    async fn execute(&self, call: ToolCall) -> Result<AgentValue, ToolError> {
        let request = ActorToolRequest {
            call_id: call.call_id,
            tool_name: call.tool.name,
            input: call.input,
        };
        let reply = self
            .actor
            .send(Box::new(request))
            .await
            .map_err(|error| ToolError::InvalidOutput(error.to_string()))?;
        let response = reply
            .downcast::<ActorToolResponse>()
            .map_err(|_| ToolError::InvalidOutput("actor tool response type mismatch".into()))?;
        Ok(response.output)
    }
}
