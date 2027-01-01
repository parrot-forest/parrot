//! Bounded streaming tool loop. Scope one executor to a trusted principal.
//! Reuse exactly the same run ID and initial request to resume after approval.
use super::{ToolRunner, ToolRuntimeError, EXECUTION_DEADLINE};
use parrot_agent_core::{
    AgentValue, ChatMessage, ContentPart, MessageRole, ToolCall, ToolDefinition,
};
use parrot_agent_durable::{ClaimState, IdempotencyClaim, IdempotencyStore, StoreError};
use parrot_agent_provider_api::{
    FinishReason, ModelRequest, ModelResponse, Provider, ProviderError, ProviderEvent, RunUsage,
    ToolCallDelta,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};

#[derive(Clone, Copy, Debug)]
pub struct ToolLoopPolicy {
    pub max_rounds: u32,
    pub max_calls: u32,
    pub max_events_per_round: usize,
    pub max_argument_bytes: usize,
    pub max_total_argument_bytes: usize,
    pub timeout: Duration,
}

impl Default for ToolLoopPolicy {
    fn default() -> Self {
        Self {
            max_rounds: 8,
            max_calls: 32,
            max_events_per_round: 4096,
            max_argument_bytes: 64 * 1024,
            max_total_argument_bytes: 256 * 1024,
            timeout: Duration::from_secs(120),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ToolLoopError {
    #[error("tool loop rejected: {0}")]
    Invalid(&'static str),
    #[error("tool loop deadline elapsed")]
    Deadline,
    #[error("provider outcome unknown for {0}")]
    Unknown(String),
    #[error(transparent)]
    Provider(#[from] ProviderError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Tool(#[from] ToolRuntimeError),
    #[error(transparent)]
    Budget(#[from] parrot_agent_core::BudgetError),
}

use ToolLoopError::Invalid;

#[derive(Default)]
struct Assembly {
    slots: BTreeMap<u32, ToolCallDelta>,
    bytes: usize,
}

impl Assembly {
    fn push(&mut self, part: ToolCallDelta, limits: ToolLoopPolicy) -> Result<(), ToolLoopError> {
        if part.index >= limits.max_calls || part.bytes.is_empty() && !part.last {
            return Err(Invalid("tool index or fragment"));
        }
        self.bytes = self
            .bytes
            .checked_add(part.bytes.len())
            .ok_or(Invalid("size overflow"))?;
        if self.bytes > limits.max_total_argument_bytes
            || part.bytes.len() > limits.max_argument_bytes
        {
            return Err(Invalid("tool arguments exceed limit"));
        }
        if let Some(slot) = self.slots.get_mut(&part.index) {
            if slot.last
                || slot.id != part.id
                || slot.name != part.name
                || slot.sequence.checked_add(1) != Some(part.sequence)
                || slot.bytes.len() + part.bytes.len() > limits.max_argument_bytes
            {
                return Err(Invalid("inconsistent tool fragment"));
            }
            slot.sequence = part.sequence;
            slot.last = part.last;
            slot.bytes.extend(part.bytes);
        } else {
            if part.sequence != 0 || self.slots.values().any(|d| d.id == part.id) {
                return Err(Invalid("missing first fragment or duplicate call ID"));
            }
            self.slots.insert(part.index, part);
        }
        Ok(())
    }

    fn finish(self, defs: &[ToolDefinition]) -> Result<Vec<Intent>, ToolLoopError> {
        self.slots
            .into_values()
            .enumerate()
            .map(|(i, slot)| {
                if !slot.last || slot.index as usize != i {
                    return Err(Invalid("incomplete tool call"));
                }
                let input = AgentValue::from_tagged_json(
                    serde_json::from_slice(&slot.bytes).map_err(|_| Invalid("argument JSON"))?,
                )
                .map_err(|_| Invalid("argument value"))?;
                let intent = Intent {
                    id: slot.id,
                    name: slot.name,
                    argument_bytes: slot.bytes.len(),
                    input,
                };
                intent.definition(defs)?;
                Ok(intent)
            })
            .collect()
    }
}

#[derive(Serialize, Deserialize)]
struct Intent {
    id: String,
    name: String,
    argument_bytes: usize,
    input: AgentValue,
}

impl Intent {
    fn definition<'a>(
        &self,
        defs: &'a [ToolDefinition],
    ) -> Result<&'a ToolDefinition, ToolLoopError> {
        let def = defs
            .iter()
            .find(|d| d.name == self.name)
            .ok_or(Invalid("tool not offered"))?;
        self.input
            .validate(Default::default())
            .map_err(|_| Invalid("argument value"))?;
        def.validate_input(&self.input)
            .map_err(|_| Invalid("tool input schema"))?;
        Ok(def)
    }
}

#[derive(Serialize, Deserialize)]
struct Round {
    response: ModelResponse,
    calls: Vec<Intent>,
}

pub struct ToolLoopExecutor {
    provider: Arc<dyn Provider>,
    runner: ToolRunner,
    ledger: Arc<dyn IdempotencyStore>,
    scope: String,
    policy: ToolLoopPolicy,
}

fn digest(data: impl Serialize) -> Result<String, ToolLoopError> {
    let bytes = serde_json::to_vec(&data).map_err(|_| Invalid("invalid loop binding"))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

impl ToolLoopExecutor {
    pub fn new(
        provider: Arc<dyn Provider>,
        runner: ToolRunner,
        ledger: Arc<dyn IdempotencyStore>,
        scope: impl Into<String>,
        policy: ToolLoopPolicy,
    ) -> Self {
        let scope = scope.into();
        let runner = runner.with_scope(scope.clone()).with_ledger(ledger.clone());
        Self {
            provider,
            runner,
            ledger,
            scope,
            policy,
        }
    }

    pub async fn run(
        &self,
        run: &str,
        mut request: ModelRequest,
        sink: Option<&mpsc::Sender<ProviderEvent>>,
    ) -> Result<ModelResponse, ToolLoopError> {
        let now = Instant::now();
        let mut deadline = now
            .checked_add(self.policy.timeout)
            .ok_or(Invalid("deadline overflow"))?;
        if let Ok(parent) = EXECUTION_DEADLINE.try_with(|at| *at) {
            deadline = deadline.min(parent);
        }
        if self.scope.trim().is_empty()
            || run.trim().is_empty()
            || request.request_id.trim().is_empty()
            || request.temperature.is_some_and(|t| !t.is_finite())
        {
            return Err(Invalid("missing identity or invalid temperature"));
        }
        let caps = self.provider.capabilities();
        if !caps.streaming
            || (!request.tools.is_empty() && !caps.tool_calling)
            || (request.output_schema.is_some() && !caps.structured_output)
        {
            return Err(Invalid("unsupported model capability"));
        }
        let runner = self.runner.snapshot(&request.tools)?;
        let base = request.request_id.clone();
        let mut calls = 0usize;
        let mut seen = BTreeSet::new();
        for index in 0..self.policy.max_rounds {
            if Instant::now() >= deadline {
                return Err(ToolLoopError::Deadline);
            }
            if !caps.supports_parts(&request.messages) {
                return Err(Invalid("unsupported message"));
            }
            for message in &request.messages {
                message
                    .validate(Default::default())
                    .map_err(|_| Invalid("invalid message"))?;
            }
            let round_key = digest(("agent-round-v1", &self.scope, run, index))?;
            request.request_id = digest((&base, &round_key))?;
            let round = self.round(&round_key, &request, sink, deadline).await?;
            if Instant::now() >= deadline {
                return Err(ToolLoopError::Deadline);
            }
            round
                .response
                .message
                .validate(Default::default())
                .map_err(|_| Invalid("invalid stored message"))?;
            if let Some(value) = &round.response.structured {
                value
                    .validate(Default::default())
                    .map_err(|_| Invalid("invalid structured output"))?;
            }
            if round.response.request_id != request.request_id
                || round.response.provider_id != self.provider.id()
                || round.response.message.role != MessageRole::Assistant
            {
                return Err(Invalid("round identity"));
            }
            if round.calls.is_empty() {
                if round.response.finish_reason != FinishReason::Stop {
                    return Err(Invalid("incomplete response"));
                }
                if let Some(schema) = &request.output_schema {
                    schema
                        .validate(
                            round
                                .response
                                .structured
                                .as_ref()
                                .ok_or(Invalid("missing structured output"))?,
                        )
                        .map_err(|_| Invalid("output schema"))?;
                }
                return Ok(round.response);
            }
            calls = calls
                .checked_add(round.calls.len())
                .ok_or(Invalid("call count overflow"))?;
            if round.response.finish_reason != FinishReason::ToolCall
                || calls > self.policy.max_calls as usize
                || index + 1 == self.policy.max_rounds
            {
                return Err(Invalid("tool loop limit or finish reason"));
            }
            let mut bytes = 0usize;
            for intent in &round.calls {
                bytes = bytes
                    .checked_add(intent.argument_bytes)
                    .ok_or(Invalid("size overflow"))?;
                if bytes > self.policy.max_total_argument_bytes
                    || intent.argument_bytes > self.policy.max_argument_bytes
                {
                    return Err(Invalid("tool arguments exceed limit"));
                }
                intent.definition(&request.tools)?;
                if !seen.insert(intent.id.clone()) {
                    return Err(Invalid("duplicate tool ID"));
                }
            }
            request.messages.push(round.response.message);
            let history = request.messages.len();
            for intent in round.calls {
                if Instant::now() >= deadline {
                    return Err(ToolLoopError::Deadline);
                }
                let tool = intent.definition(&request.tools)?.clone();
                let key = digest(("agent-tool-v1", &round_key, &intent.id))?;
                let call = ToolCall {
                    call_id: intent.id.clone(),
                    tool,
                    input: intent.input,
                    messages: request.messages[..history].to_vec(),
                    metadata: request.metadata.clone(),
                    idempotency_key: Some(key),
                };
                let result = tokio::time::timeout_at(deadline, runner.call(call))
                    .await
                    .map_err(|_| ToolRuntimeError::OutcomeUnknown(intent.id.clone()))??;
                request.messages.push(ChatMessage {
                    role: MessageRole::Tool,
                    name: Some(intent.name),
                    tool_call_id: Some(intent.id),
                    metadata: Default::default(),
                    parts: vec![ContentPart::Data {
                        media_type: "application/x-parrot-agent-value".into(),
                        value: result,
                    }],
                });
            }
        }
        Err(Invalid("round limit"))
    }

    async fn round(
        &self,
        key: &str,
        request: &ModelRequest,
        sink: Option<&mpsc::Sender<ProviderEvent>>,
        deadline: Instant,
    ) -> Result<Round, ToolLoopError> {
        let fingerprint = digest((self.provider.id(), request))?;
        let key = format!("agent:round:{key}");
        let unknown = || ToolLoopError::Unknown(request.request_id.clone());
        let reserved = self.provider.input_byte_reservation(request)?;
        let replay = |saved| {
            let Some(AgentValue::Bytes(bytes)) = saved else {
                return Err(unknown());
            };
            serde_json::from_slice(&bytes).map_err(|_| Invalid("invalid round receipt"))
        };
        if let Some(existing) =
            tokio::time::timeout_at(deadline, self.ledger.inspect_claim(&key, &fingerprint))
                .await
                .map_err(|_| ToolLoopError::Deadline)??
        {
            return match existing {
                ClaimState::Pending => Err(unknown()),
                ClaimState::Completed(saved) => replay(Some(saved)),
            };
        }
        let at = self
            .provider
            .default_timeout()
            .and_then(|d| Instant::now().checked_add(d))
            .map_or(deadline, |at| at.min(deadline));
        if Instant::now() >= at {
            return Err(ToolLoopError::Deadline);
        }
        let reservation = RunUsage::hold_call_with_input(reserved)?;
        let claim = tokio::time::timeout_at(at, self.ledger.claim(&key, &fingerprint))
            .await
            .map_err(|_| unknown())??;
        if claim == IdempotencyClaim::Existing {
            drop(reservation);
            let saved = tokio::time::timeout_at(at, self.ledger.result(&key))
                .await
                .map_err(|_| unknown())??;
            return replay(saved);
        }
        if Instant::now() >= at {
            return Err(unknown());
        }
        reservation.commit()?;
        let (tx, rx) = mpsc::channel(8);
        let stream = async {
            self.provider
                .stream_into(request.clone(), tx)
                .await
                .map_err(|_| unknown())
        };
        let collect = self.collect(request, rx, sink);
        let (_, round) = tokio::time::timeout_at(at, async { tokio::try_join!(stream, collect) })
            .await
            .map_err(|_| unknown())??;
        if Instant::now() >= at {
            return Err(unknown());
        }
        let mut delta = round.response.usage.clone();
        delta.input_bytes = delta.input_bytes.saturating_sub(reserved);
        RunUsage::account_response(&delta)?;
        let bytes = serde_json::to_vec(&round).map_err(|_| Invalid("cannot encode receipt"))?;
        tokio::time::timeout_at(
            deadline,
            self.ledger.complete(&key, AgentValue::Bytes(bytes)),
        )
        .await
        .map_err(|_| unknown())??;
        Ok(round)
    }

    async fn collect(
        &self,
        request: &ModelRequest,
        mut rx: mpsc::Receiver<ProviderEvent>,
        sink: Option<&mpsc::Sender<ProviderEvent>>,
    ) -> Result<Round, ToolLoopError> {
        let mut assembly = Assembly::default();
        let mut completed = None;
        let mut count = 0;
        while let Some(event) = rx.recv().await {
            count += 1;
            if completed.is_some() || count > self.policy.max_events_per_round {
                return Err(Invalid("trailing or excessive provider events"));
            }
            match &event {
                ProviderEvent::Delta {
                    request_id,
                    content,
                } => {
                    if request_id != &request.request_id {
                        return Err(Invalid("delta identity"));
                    }
                    if let Some(fragment) = ToolCallDelta::from_part(content)? {
                        assembly.push(fragment, self.policy)?;
                        continue;
                    }
                    content
                        .validate(Default::default())
                        .map_err(|_| Invalid("invalid delta"))?;
                }
                ProviderEvent::Completed(response) => {
                    if response.request_id != request.request_id
                        || response.provider_id != self.provider.id()
                        || response.message.role != MessageRole::Assistant
                    {
                        return Err(Invalid("response identity"));
                    }
                    response
                        .message
                        .validate(Default::default())
                        .map_err(|_| Invalid("invalid message"))?;
                    completed = Some(response.clone());
                    continue;
                }
                ProviderEvent::Usage(_) => (),
            }
            if let Some(tx) = sink {
                tx.send(event)
                    .await
                    .map_err(|_| ToolLoopError::Unknown(request.request_id.clone()))?;
            }
        }
        let response =
            completed.ok_or_else(|| ToolLoopError::Unknown(request.request_id.clone()))?;
        let calls = assembly.finish(&request.tools)?;
        if (response.finish_reason == FinishReason::ToolCall) == calls.is_empty() {
            return Err(Invalid("tool call and finish reason disagree"));
        }
        Ok(Round { response, calls })
    }
}
