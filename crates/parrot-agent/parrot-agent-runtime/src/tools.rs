use async_trait::async_trait;
use parrot_agent_core::{
    validate_tool_effect, AgentValue, ApprovalPolicy, CapabilityPolicy, EffectClass, ToolCall,
    ToolDefinition, ToolError, UsageBudget, UsageTotals,
};
use parrot_agent_durable::{ClaimState, IdempotencyClaim, IdempotencyStore, StoreError};
use parrot_api::types::BoxedActorRef;
use sha2::{Digest, Sha256};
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
    #[error("approval required for {0}")]
    ApprovalRequired(String),
    #[error("effect outcome unknown for {0}, reconcile before retry")]
    OutcomeUnknown(String),
    #[error(transparent)]
    Store(#[from] StoreError),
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

type Key = (String, String, String, String);
type Entry = Arc<tokio::sync::Mutex<Effect>>;
type Approver = Arc<dyn Fn(&str, &ToolCall) -> bool + Send + Sync>;

#[derive(Default)]
enum Effect {
    #[default]
    New,
    Pending(Vec<u8>),
    Done(Vec<u8>, AgentValue),
}

// A cancelled ledger future may have claimed the key, but the local
// executor has not run. Only the ledger can resolve that claim on retry.
struct ToolReservation<'a> {
    usage: &'a Mutex<UsageTotals>,
    bytes: u64,
    dispatched: bool,
}

impl Drop for ToolReservation<'_> {
    fn drop(&mut self) {
        if !self.dispatched {
            let mut usage = self.usage.lock().unwrap();
            usage.calls -= 1;
            usage.bytes -= self.bytes;
        }
    }
}

#[derive(Clone)]
pub struct ToolRunner {
    registry: ToolRegistry,
    entries: Arc<Mutex<HashMap<Key, Entry>>>,
    policy: ToolPolicy,
    usage: Arc<Mutex<UsageTotals>>,
    ledger: Option<Arc<dyn IdempotencyStore>>,
    scope: String,
    approve: Option<Approver>,
}

impl ToolRunner {
    pub(crate) fn snapshot(&self, tools: &[ToolDefinition]) -> Result<Self, ToolRuntimeError> {
        let registry = self.registry.tools.lock().unwrap();
        let mut selected = HashMap::new();
        for def in tools {
            let registered = registry
                .get(&def.name)
                .ok_or_else(|| ToolRuntimeError::NotFound(def.name.clone()))?;
            if registered.definition != *def
                || !self.policy.capabilities.allows_tool(def)
                || selected
                    .insert(def.name.clone(), registered.clone())
                    .is_some()
            {
                return Err(ToolRuntimeError::PermissionDenied(def.name.clone()));
            }
        }
        Ok(Self {
            registry: ToolRegistry {
                tools: Arc::new(Mutex::new(selected)),
            },
            ..self.clone()
        })
    }

    pub fn new(registry: ToolRegistry) -> Self {
        Self {
            registry,
            entries: Default::default(),
            policy: Default::default(),
            usage: Default::default(),
            ledger: None,
            scope: String::new(),
            approve: None,
        }
    }
    pub fn with_ledger(mut self, ledger: Arc<dyn IdempotencyStore>) -> Self {
        self.entries = Default::default();
        self.ledger = Some(ledger);
        self
    }
    fn ledger_key(key: &Key) -> String {
        format!(
            "tool:{:x}",
            Sha256::digest(serde_json::to_vec(key).expect("string tuple"))
        )
    }
    pub fn with_policy(mut self, policy: ToolPolicy) -> Self {
        self.policy = policy;
        self
    }
    /// Set the tenant and principal namespace from authenticated host context.
    pub fn with_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = scope.into();
        self
    }
    /// The host must check approval against the full intent and authenticated scope.
    pub fn with_approval(
        mut self,
        check: impl Fn(&str, &ToolCall) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.approve = Some(Arc::new(check));
        self
    }
    pub fn usage(&self) -> UsageTotals {
        *self.usage.lock().expect("tool usage mutex poisoned")
    }
    fn key(&self, call: &ToolCall) -> Option<Key> {
        call.idempotency_key.as_ref().map(|key| {
            (
                self.scope.clone(),
                call.tool.name.clone(),
                call.tool.version.clone(),
                key.clone(),
            )
        })
    }
    fn intent(call: &ToolCall) -> Result<Vec<u8>, ToolError> {
        serde_json::to_vec(&(&call.input, &call.messages, &call.metadata))
            .map_err(|e| ToolError::InvalidInput(e.to_string()))
    }
    /// Record a verified external result after cancellation, timeout or loss of a reply.
    pub async fn reconcile(
        &self,
        call: &ToolCall,
        output: AgentValue,
    ) -> Result<(), ToolRuntimeError> {
        let conflict = || ToolRuntimeError::IdempotencyConflict(call.call_id.clone());
        let key = self.key(call).ok_or_else(conflict)?;
        let intent = Self::intent(call)?;
        let tool = self
            .registry
            .definition(&call.tool.name)
            .ok_or_else(conflict)?;
        if tool != call.tool
            || (tool.effect_class == EffectClass::ReadOnly
                && !self
                    .ledger
                    .as_ref()
                    .is_some_and(|s| s.requires_tool_claim()))
            || !self.policy.capabilities.allows_tool(&tool)
        {
            return Err(conflict());
        }
        tool.validate_output(&output)?;
        let entry = self
            .entries
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone();
        let mut state = entry.lock().await;
        match &*state {
            Effect::Pending(old) if old == &intent => (),
            Effect::New => {
                let ledger = self.ledger.as_ref().ok_or_else(conflict)?;
                let fingerprint = format!("{:x}", Sha256::digest(&intent));
                match ledger
                    .inspect_claim(&Self::ledger_key(&key), &fingerprint)
                    .await?
                {
                    Some(ClaimState::Pending) => (),
                    Some(ClaimState::Completed(saved)) if saved == output => (),
                    _ => return Err(conflict()),
                }
            }
            Effect::Done(old, saved) if old == &intent && saved == &output => (),
            _ => return Err(conflict()),
        }
        if let Some(ledger) = &self.ledger {
            ledger
                .complete(&Self::ledger_key(&key), output.clone())
                .await?;
        }
        *state = Effect::Done(intent, output);
        Ok(())
    }

    pub async fn call(&self, mut call: ToolCall) -> Result<AgentValue, ToolRuntimeError> {
        let registered = self
            .registry
            .tools
            .lock()
            .unwrap()
            .get(&call.tool.name)
            .cloned()
            .ok_or_else(|| ToolRuntimeError::NotFound(call.tool.name.clone()))?;
        let def = &registered.definition;
        if !self.policy.capabilities.allows_tool(def) || call.tool.version != def.version {
            return Err(ToolRuntimeError::PermissionDenied(def.name.clone()));
        }
        call.tool = def.clone();
        def.validate_input(&call.input)?;
        if call
            .idempotency_key
            .as_ref()
            .is_some_and(|key| key.trim().is_empty())
        {
            return Err(ToolError::InvalidInput("empty idempotency key".into()).into());
        }
        validate_tool_effect(def, call.idempotency_key.is_some())?;
        let write = def.effect_class != EffectClass::ReadOnly;
        let metered = self
            .ledger
            .as_ref()
            .is_some_and(|s| s.requires_tool_claim());
        if metered && call.idempotency_key.is_none() {
            return Err(
                ToolError::InvalidInput("turn tools require an idempotency key".into()).into(),
            );
        }
        let needs_approval = match def.approval_policy {
            ApprovalPolicy::Never => false,
            ApprovalPolicy::BeforeSideEffect => write,
            ApprovalPolicy::BeforeCall => true,
        };
        if needs_approval
            && !self
                .approve
                .as_ref()
                .is_some_and(|approve| approve(&self.scope, &call))
        {
            return Err(ToolRuntimeError::ApprovalRequired(def.name.clone()));
        }
        let intent = Self::intent(&call)?;
        let entry = self
            .key(&call)
            .map(|key| self.entries.lock().unwrap().entry(key).or_default().clone());
        // Only this key is serialized. Cancellation drops the guard but preserves Pending.
        let mut guard = match entry {
            Some(e) => Some(e.lock_owned().await),
            None => None,
        };
        let claim = self
            .ledger
            .as_ref()
            .zip(self.key(&call))
            .filter(|_| write || metered)
            .map(|(ledger, key)| {
                (
                    ledger,
                    Self::ledger_key(&key),
                    format!("{:x}", Sha256::digest(&intent)),
                )
            });
        match guard.as_deref() {
            Some(Effect::Done(old, out)) if old == &intent => {
                if metered {
                    let (ledger, key, fingerprint) = claim.as_ref().unwrap();
                    if ledger.inspect_claim(key, fingerprint).await?
                        != Some(ClaimState::Completed(out.clone()))
                    {
                        return Err(ToolRuntimeError::OutcomeUnknown(call.call_id));
                    }
                }
                return Ok(out.clone());
            }
            Some(Effect::Pending(old)) if old == &intent => {
                if let Some((ledger, key, fingerprint)) = &claim {
                    if let Some(ClaimState::Completed(output)) =
                        ledger.inspect_claim(key, fingerprint).await?
                    {
                        def.validate_output(&output)?;
                        *guard.as_deref_mut().unwrap() = Effect::Done(intent, output.clone());
                        return Ok(output);
                    }
                }
                return Err(ToolRuntimeError::OutcomeUnknown(call.call_id));
            }
            Some(Effect::New) | None => (),
            _ => {
                return Err(ToolRuntimeError::IdempotencyConflict(
                    call.idempotency_key.unwrap(),
                ))
            }
        }
        if let Some((ledger, key, fingerprint)) = &claim {
            if let Some(existing) = ledger.inspect_claim(key, fingerprint).await? {
                let ClaimState::Completed(output) = existing else {
                    return Err(ToolRuntimeError::OutcomeUnknown(call.call_id));
                };
                def.validate_output(&output)?;
                if let Some(state) = guard.as_deref_mut() {
                    *state = Effect::Done(intent, output.clone());
                }
                return Ok(output);
            }
        }
        self.usage
            .lock()
            .unwrap()
            .charge(self.policy.budget, 0, 0, intent.len() as u64, 0)
            .map_err(|e| ToolRuntimeError::BudgetExceeded(e.to_string()))?;
        let mut reservation = ToolReservation {
            usage: &self.usage,
            bytes: intent.len() as u64,
            dispatched: false,
        };
        if let Some((ledger, key, fingerprint)) = &claim {
            if ledger
                .claim_tool(key, fingerprint, self.policy.budget, reservation.bytes)
                .await?
                == IdempotencyClaim::Existing
            {
                drop(reservation);
                let output = ledger
                    .result(key)
                    .await?
                    .ok_or_else(|| ToolRuntimeError::OutcomeUnknown(call.call_id.clone()))?;
                def.validate_output(&output)?;
                if let Some(state) = guard.as_deref_mut() {
                    *state = Effect::Done(intent, output.clone());
                }
                return Ok(output);
            }
        }
        if write || metered {
            if let Some(state) = guard.as_deref_mut() {
                *state = Effect::Pending(intent.clone());
            }
        }
        reservation.dispatched = true;
        let execute = registered.executor.execute(call);
        let output = match def.timeout() {
            Some(limit) => timeout(limit, execute)
                .await
                .map_err(|_| ToolError::TimedOut)??,
            None => execute.await?,
        };
        def.validate_output(&output)?;
        if let Some((ledger, key, _)) = claim {
            ledger.complete(&key, output.clone()).await?;
        }
        let bytes = serde_json::to_vec(&output)
            .map_err(|e| ToolError::InvalidOutput(e.to_string()))?
            .len() as u64;
        self.usage
            .lock()
            .unwrap()
            .accumulate(
                self.policy.budget,
                UsageTotals {
                    bytes,
                    ..Default::default()
                },
            )
            .map_err(|e| ToolRuntimeError::BudgetExceeded(e.to_string()))?;
        if let Some(state) = guard.as_deref_mut() {
            *state = Effect::Done(intent, output.clone());
        }
        Ok(output)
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
    pub metadata: parrot_agent_core::Metadata,
    pub idempotency_key: Option<String>,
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
            metadata: call.metadata,
            idempotency_key: call.idempotency_key,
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

#[derive(Clone)]
pub struct ToolNodeAdapter {
    pub runner: ToolRunner,
    pub name: String,
}
#[async_trait]
impl super::NodeExecutor for ToolNodeAdapter {
    async fn execute(
        &self,
        node: &parrot_agent_core::NodeDefinition,
        context: super::NodeContext,
    ) -> Result<super::NodeResult, super::RuntimeError> {
        use parrot_agent_core::AgentEvent;
        let failure = |reason| super::RuntimeError::Node {
            node: node.id.clone(),
            reason,
        };
        let tool = self
            .runner
            .registry
            .definition(&self.name)
            .ok_or_else(|| failure("tool not found".into()))?;
        let mut metadata = context.metadata;
        metadata.insert("trace_id".into(), AgentValue::Text(context.trace.trace_id));
        metadata.insert("span_id".into(), AgentValue::Text(context.trace.span_id));
        let call_id = context.step_id;
        let input = context.state.value;
        let tool_name = tool.name.clone();
        let call = ToolCall {
            call_id: call_id.clone(),
            tool,
            input: input.clone(),
            messages: vec![],
            metadata,
            idempotency_key: Some(call_id.clone()),
        };
        let output = self
            .runner
            .call(call)
            .await
            .map_err(|e| failure(e.to_string()))?;
        let events = vec![
            AgentEvent::ToolCallRequested {
                event_id: format!("{call_id}:request"),
                run_id: context.run_id.clone(),
                call_id: call_id.clone(),
                tool_name,
                input,
            },
            AgentEvent::ToolCallCompleted {
                event_id: format!("{call_id}:result"),
                run_id: context.run_id,
                call_id,
                output: output.clone(),
            },
        ];
        Ok(super::NodeResult { output, events })
    }
}
