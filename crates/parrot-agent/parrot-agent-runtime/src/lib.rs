//! Graph execution over Parrot's actor-safe message boundary.

use async_trait::async_trait;
use parrot_agent_core::{
    AgentEvent, AgentValue, ChatMessage, ContentPart, EdgeCondition, GraphDefinition, GraphError,
    MessageRole, NodeDefinition, NodeId, RunState, TraceContext, ValueLimits,
};
use parrot_agent_provider_api::{ModelRequest, Provider};
use parrot_api::types::BoxedActorRef;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;

mod events;
mod session;
mod tools;
pub use events::EventBus;
pub use session::{
    ApprovalDecision, ContextCompactor, InterruptRequest, KeepLastMessages, Session, SessionError,
    SessionId, Turn, TurnId,
};
pub use tools::{
    ActorToolAdapter, ActorToolRequest, ActorToolResponse, ToolExecutor, ToolPolicy, ToolRegistry,
    ToolRunner, ToolRuntimeError,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeContext {
    pub run_id: String,
    pub step_id: String,
    pub state: RunState,
    pub metadata: parrot_agent_core::Metadata,
    pub trace: TraceContext,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeResult {
    pub output: AgentValue,
    pub events: Vec<AgentEvent>,
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error(transparent)]
    Graph(#[from] GraphError),
    #[error("node executor missing for {0}")]
    MissingExecutor(String),
    #[error("node {node} failed: {reason}")]
    Node { node: String, reason: String },
    #[error("graph step budget exceeded")]
    StepBudgetExceeded,
    #[error("graph wall-time budget exceeded")]
    WallTimeExceeded,
    #[error("graph input failed schema validation: {0}")]
    InvalidInput(String),
    #[error("run cancelled: {0}")]
    Cancelled(String),
    #[error("actor request failed: {0}")]
    Actor(String),
}

#[derive(Clone, Default)]
pub struct CancellationFlag(Arc<AtomicBool>);
impl CancellationFlag {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
    pub fn reset(&self) {
        self.0.store(false, Ordering::Release);
    }
}

#[async_trait]
pub trait NodeExecutor: Send + Sync {
    async fn execute(
        &self,
        node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, RuntimeError>;
}

#[derive(Clone)]
pub struct GraphRunner {
    graph: Arc<GraphDefinition>,
    executors: Arc<HashMap<NodeId, Arc<dyn NodeExecutor>>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GraphRunResult {
    pub run_id: String,
    pub output: AgentValue,
    pub state: RunState,
    pub steps: u32,
    pub events: Vec<AgentEvent>,
}

impl GraphRunner {
    pub fn new(graph: GraphDefinition) -> Result<Self, RuntimeError> {
        graph.validate()?;
        Ok(Self {
            graph: Arc::new(graph),
            executors: Arc::new(HashMap::new()),
        })
    }
    pub fn with_executor(
        mut self,
        node_id: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Self {
        Arc::make_mut(&mut self.executors).insert(node_id.into(), executor);
        self
    }
    pub fn graph(&self) -> &GraphDefinition {
        &self.graph
    }

    pub async fn run(
        &self,
        run_id: impl Into<String>,
        input: AgentValue,
    ) -> Result<GraphRunResult, RuntimeError> {
        self.run_with_cancel(run_id, input, &CancellationFlag::new())
            .await
    }
    pub async fn run_with_cancel(
        &self,
        run_id: impl Into<String>,
        input: AgentValue,
        cancellation: &CancellationFlag,
    ) -> Result<GraphRunResult, RuntimeError> {
        let run_id = run_id.into();
        self.graph
            .input_schema
            .validate(&input)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        input
            .validate(ValueLimits {
                max_encoded_bytes: self.graph.budgets.max_input_bytes,
                ..Default::default()
            })
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        let started = Instant::now();
        let mut current = self.graph.entry().ok_or(GraphError::InvalidEntry)?;
        let mut state = RunState {
            value: input.clone(),
            version: 0,
            updated_by: None,
        };
        let mut events = vec![AgentEvent::RunStarted {
            event_id: format!("{run_id}:start"),
            run_id: run_id.clone(),
            input,
            metadata: Default::default(),
        }];
        let mut steps = 0;
        loop {
            if cancellation.is_cancelled() {
                return Err(RuntimeError::Cancelled(run_id.clone()));
            }
            if steps >= self.graph.budgets.max_steps {
                return Err(RuntimeError::StepBudgetExceeded);
            }
            if started.elapsed() > Duration::from_millis(self.graph.budgets.max_wall_time_ms) {
                return Err(RuntimeError::WallTimeExceeded);
            }
            steps += 1;
            let executor = self
                .executors
                .get(&current.id)
                .ok_or_else(|| RuntimeError::MissingExecutor(current.id.clone()))?;
            let step_id = format!("{run_id}:step:{steps}");
            events.push(AgentEvent::NodeStarted {
                event_id: format!("{step_id}:start"),
                run_id: run_id.clone(),
                node_id: current.id.clone(),
                step_id: step_id.clone(),
            });
            let context = NodeContext {
                run_id: run_id.clone(),
                step_id: step_id.clone(),
                state: state.clone(),
                metadata: current.metadata.clone(),
                trace: TraceContext {
                    trace_id: run_id.clone(),
                    span_id: step_id.clone(),
                    parent_span_id: None,
                },
            };
            let execution = executor.execute(current, context);
            let result = match current.timeout() {
                Some(limit) => tokio::time::timeout(limit, execution).await.map_err(|_| {
                    RuntimeError::Node {
                        node: current.id.clone(),
                        reason: "node timeout".into(),
                    }
                })?,
                None => execution.await,
            }
            .map_err(|error| RuntimeError::Node {
                node: current.id.clone(),
                reason: error.to_string(),
            })?;
            current
                .output_schema
                .validate(&result.output)
                .map_err(|error| RuntimeError::Node {
                    node: current.id.clone(),
                    reason: error.to_string(),
                })?;
            state = RunState {
                value: result.output.clone(),
                version: state.version + 1,
                updated_by: Some(step_id),
            };
            events.extend(result.events);
            events.push(AgentEvent::NodeCompleted {
                event_id: format!("{run_id}:node:{}:{steps}", current.id),
                run_id: run_id.clone(),
                node_id: current.id.clone(),
                output: result.output.clone(),
            });
            let next = self
                .graph
                .edges
                .iter()
                .filter(|edge| {
                    edge.from == current.id && condition_matches(&edge.condition, &state.value)
                })
                .find_map(|edge| self.graph.nodes.iter().find(|node| node.id == edge.to));
            match next {
                Some(node) => current = node,
                None => {
                    self.graph
                        .output_schema
                        .validate(&state.value)
                        .map_err(|error| RuntimeError::Node {
                            node: current.id.clone(),
                            reason: error.to_string(),
                        })?;
                    events.push(AgentEvent::RunCompleted {
                        event_id: format!("{run_id}:complete"),
                        run_id: run_id.clone(),
                        output: state.value.clone(),
                    });
                    return Ok(GraphRunResult {
                        run_id,
                        output: state.value.clone(),
                        state,
                        steps,
                        events,
                    });
                }
            }
        }
    }

    /// Execute all currently eligible outgoing nodes concurrently. Their
    /// outputs are joined in stable node-id order, which makes replay and
    /// checkpoint comparison deterministic even when completion order varies.
    /// A graph with one eligible edge has exactly the same result shape as
    /// [`run`]. Multiple outputs are represented as an `AgentValue::List` and
    /// can be consumed by a `NodeKind::Join` node or a custom reducer.
    pub async fn run_parallel(
        &self,
        run_id: impl Into<String>,
        input: AgentValue,
        cancellation: &CancellationFlag,
    ) -> Result<GraphRunResult, RuntimeError> {
        let run_id = run_id.into();
        self.graph
            .input_schema
            .validate(&input)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        input
            .validate(ValueLimits {
                max_encoded_bytes: self.graph.budgets.max_input_bytes,
                ..Default::default()
            })
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        let started = Instant::now();
        let mut frontier = vec![self.graph.entry().ok_or(GraphError::InvalidEntry)?.clone()];
        let mut state = RunState {
            value: input.clone(),
            version: 0,
            updated_by: None,
        };
        let mut events = vec![AgentEvent::RunStarted {
            event_id: format!("{run_id}:start"),
            run_id: run_id.clone(),
            input,
            metadata: Default::default(),
        }];
        let mut steps = 0u32;
        while !frontier.is_empty() {
            if cancellation.is_cancelled() {
                return Err(RuntimeError::Cancelled(run_id));
            }
            if steps.saturating_add(frontier.len() as u32) > self.graph.budgets.max_steps {
                return Err(RuntimeError::StepBudgetExceeded);
            }
            if started.elapsed() > Duration::from_millis(self.graph.budgets.max_wall_time_ms) {
                return Err(RuntimeError::WallTimeExceeded);
            }
            frontier.sort_by(|left, right| left.id.cmp(&right.id));
            let level = frontier.clone();
            let base_state = state.clone();
            let run = run_id.clone();
            let jobs = level.iter().map(|node| {
                let executor = self
                    .executors
                    .get(&node.id)
                    .cloned()
                    .ok_or_else(|| RuntimeError::MissingExecutor(node.id.clone()));
                let node = node.clone();
                let step = steps
                    + 1
                    + level
                        .iter()
                        .position(|item| item.id == node.id)
                        .unwrap_or(0) as u32;
                let run = run.clone();
                let base_state = base_state.clone();
                async move {
                    let executor = executor?;
                    let step_id = format!("{run}:step:{step}:{}", node.id);
                    let context = NodeContext {
                        run_id: run.clone(),
                        step_id: step_id.clone(),
                        state: base_state.clone(),
                        metadata: node.metadata.clone(),
                        trace: TraceContext {
                            trace_id: run.clone(),
                            span_id: step_id.clone(),
                            parent_span_id: None,
                        },
                    };
                    let execution = executor.execute(&node, context);
                    let result = match node.timeout() {
                        Some(limit) => match tokio::time::timeout(limit, execution).await {
                            Ok(result) => result,
                            Err(_) => Err(RuntimeError::Node {
                                node: node.id.clone(),
                                reason: "node timeout".into(),
                            }),
                        },
                        None => execution.await,
                    }
                    .map_err(|error| RuntimeError::Node {
                        node: node.id.clone(),
                        reason: error.to_string(),
                    })?;
                    node.output_schema
                        .validate(&result.output)
                        .map_err(|error| RuntimeError::Node {
                            node: node.id.clone(),
                            reason: error.to_string(),
                        })?;
                    Ok::<_, RuntimeError>((node, step_id, result))
                }
            });
            let mut completed = futures::future::join_all(jobs)
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?;
            completed.sort_by(|left, right| left.0.id.cmp(&right.0.id));
            steps = steps.saturating_add(completed.len() as u32);
            let outputs = completed
                .iter()
                .map(|(_, _, result)| result.output.clone())
                .collect::<Vec<_>>();
            for (node, step_id, result) in &completed {
                events.push(AgentEvent::NodeStarted {
                    event_id: format!("{step_id}:start"),
                    run_id: run_id.clone(),
                    node_id: node.id.clone(),
                    step_id: step_id.clone(),
                });
                events.extend(result.events.clone());
                events.push(AgentEvent::NodeCompleted {
                    event_id: format!("{run_id}:node:{}:{step_id}", node.id),
                    run_id: run_id.clone(),
                    node_id: node.id.clone(),
                    output: result.output.clone(),
                });
            }
            state = RunState {
                value: if outputs.len() == 1 {
                    outputs.into_iter().next().expect("one output")
                } else {
                    AgentValue::List(outputs)
                },
                version: state.version.saturating_add(1),
                updated_by: Some(format!("{run_id}:parallel:{steps}")),
            };
            let mut next = std::collections::BTreeMap::new();
            for (node, _, _) in completed {
                for edge in self.graph.edges.iter().filter(|edge| edge.from == node.id) {
                    if condition_matches(&edge.condition, &state.value) {
                        if let Some(target) =
                            self.graph.nodes.iter().find(|item| item.id == edge.to)
                        {
                            next.insert(target.id.clone(), target.clone());
                        }
                    }
                }
            }
            frontier = next.into_values().collect();
        }
        self.graph
            .output_schema
            .validate(&state.value)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        events.push(AgentEvent::RunCompleted {
            event_id: format!("{run_id}:complete"),
            run_id: run_id.clone(),
            output: state.value.clone(),
        });
        Ok(GraphRunResult {
            run_id,
            output: state.value.clone(),
            state,
            steps,
            events,
        })
    }
}

fn condition_matches(condition: &EdgeCondition, state: &AgentValue) -> bool {
    match condition {
        EdgeCondition::Always => true,
        EdgeCondition::StatePathExists(path) => lookup_path(state, path).is_some(),
        EdgeCondition::StateEquals {
            path,
            value: expected,
        } => lookup_path(state, path)
            .map(|actual| format!("{actual:?}") == *expected)
            .unwrap_or(false),
    }
}

fn lookup_path<'a>(value: &'a AgentValue, path: &str) -> Option<&'a AgentValue> {
    let mut current = value;
    for segment in path.trim_start_matches("$.").split('.') {
        current = match current {
            AgentValue::Map(values) => values.get(segment)?,
            _ => return None,
        };
    }
    Some(current)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActorNodeRequest {
    pub run_id: String,
    pub node_id: String,
    pub input: AgentValue,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActorNodeResponse {
    pub output: AgentValue,
}

/// Adapts a Parrot `ActorRef` without bypassing its mailbox. `execute` uses ask
/// semantics, while callers that need tell semantics should use the actor's
/// own typed API and return a domain receipt from the actor.
pub struct ActorNodeAdapter {
    actor: BoxedActorRef,
    timeout: Option<Duration>,
}
impl ActorNodeAdapter {
    pub fn new(actor: BoxedActorRef) -> Self {
        Self {
            actor,
            timeout: None,
        }
    }
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

#[async_trait]
impl NodeExecutor for ActorNodeAdapter {
    async fn execute(
        &self,
        node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        let request = ActorNodeRequest {
            run_id: context.run_id,
            node_id: node.id.clone(),
            input: context.state.value,
        };
        let reply = self
            .actor
            .send_with_timeout(Box::new(request), self.timeout)
            .await
            .map_err(|error| RuntimeError::Actor(error.to_string()))?;
        let response = reply
            .downcast::<ActorNodeResponse>()
            .map_err(|_| RuntimeError::Actor("actor node response type mismatch".into()))?;
        Ok(NodeResult {
            output: response.output,
            events: Vec::new(),
        })
    }
}

/// Adapts a Provider SPI implementation into a graph node. The node input is
/// carried as a typed data content part, and structured provider output is
/// preferred over a text fallback.
pub struct ProviderNodeAdapter {
    provider: Arc<dyn Provider>,
    model: String,
    timeout: Option<Duration>,
    max_tokens: Option<u32>,
}

impl ProviderNodeAdapter {
    pub fn new(provider: Arc<dyn Provider>, model: impl Into<String>) -> Self {
        Self {
            provider,
            model: model.into(),
            timeout: None,
            max_tokens: None,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn with_max_tokens(mut self, max_tokens: u32) -> Self {
        self.max_tokens = Some(max_tokens);
        self
    }
}

#[async_trait]
impl NodeExecutor for ProviderNodeAdapter {
    async fn execute(
        &self,
        node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        let request_id = context.step_id.clone();
        let request = ModelRequest {
            request_id: request_id.clone(),
            model: self.model.clone(),
            messages: vec![ChatMessage {
                role: MessageRole::User,
                parts: vec![ContentPart::Data {
                    media_type: "application/x-parrot-agent-value".into(),
                    value: context.state.value,
                }],
                name: None,
                tool_call_id: None,
                metadata: context.metadata.clone(),
            }],
            tools: Vec::new(),
            output_schema: Some(node.output_schema.clone()),
            max_tokens: self.max_tokens,
            temperature: None,
            metadata: context.metadata,
        };
        let response = match self.timeout {
            Some(limit) => tokio::time::timeout(limit, self.provider.complete(request))
                .await
                .map_err(|_| RuntimeError::Node {
                    node: node.id.clone(),
                    reason: "provider timeout".into(),
                })?
                .map_err(|error| RuntimeError::Node {
                    node: node.id.clone(),
                    reason: error.to_string(),
                })?,
            None => self
                .provider
                .complete(request)
                .await
                .map_err(|error| RuntimeError::Node {
                    node: node.id.clone(),
                    reason: error.to_string(),
                })?,
        };
        let output = response.structured.unwrap_or_else(|| {
            response
                .message
                .parts
                .iter()
                .find_map(|part| match part {
                    ContentPart::Text { text } => Some(AgentValue::Text(text.clone())),
                    ContentPart::Data { value, .. } => Some(value.clone()),
                    _ => None,
                })
                .unwrap_or(AgentValue::Null)
        });
        let events = match &output {
            AgentValue::Text(text) => vec![AgentEvent::ProviderDelta {
                event_id: format!("{}:provider", context.step_id),
                run_id: context.run_id,
                request_id,
                text: text.clone(),
            }],
            _ => Vec::new(),
        };
        Ok(NodeResult { output, events })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunStatus {
    Created,
    Running,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunInspection {
    pub run_id: String,
    pub status: RunStatus,
    pub state: Option<RunState>,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RunCommand {
    Start { input: AgentValue },
    Pause { reason: String },
    Resume { input: Option<AgentValue> },
    Cancel { reason: String },
    Inspect,
}

/// A logical run state machine. Engine-specific spawning remains outside this
/// crate, so the same state machine can be hosted by Thread or Actix actors.
pub struct RunActor {
    run_id: String,
    runner: GraphRunner,
    status: RunStatus,
    state: Option<RunState>,
    last_error: Option<String>,
    cancellation: CancellationFlag,
}
impl RunActor {
    pub fn new(run_id: impl Into<String>, runner: GraphRunner) -> Self {
        Self {
            run_id: run_id.into(),
            runner,
            status: RunStatus::Created,
            state: None,
            last_error: None,
            cancellation: CancellationFlag::new(),
        }
    }
    pub fn cancellation(&self) -> CancellationFlag {
        self.cancellation.clone()
    }
    pub fn inspect(&self) -> RunInspection {
        RunInspection {
            run_id: self.run_id.clone(),
            status: self.status.clone(),
            state: self.state.clone(),
            last_error: self.last_error.clone(),
        }
    }
    pub fn cancel(&mut self, reason: impl Into<String>) {
        self.cancellation.cancel();
        self.status = RunStatus::Cancelled;
        self.last_error = Some(reason.into());
    }
    pub fn pause(&mut self, reason: impl Into<String>) {
        if self.status == RunStatus::Running {
            self.status = RunStatus::Paused;
            self.last_error = Some(reason.into());
        }
    }
    pub fn resume(&mut self) {
        if self.status == RunStatus::Paused {
            self.status = RunStatus::Running;
            self.last_error = None;
        }
    }
    pub async fn start(&mut self, input: AgentValue) -> Result<GraphRunResult, RuntimeError> {
        if self.cancellation.is_cancelled() {
            return Err(RuntimeError::Cancelled(
                self.last_error
                    .clone()
                    .unwrap_or_else(|| "cancelled".into()),
            ));
        }
        self.status = RunStatus::Running;
        match self
            .runner
            .run_with_cancel(self.run_id.clone(), input, &self.cancellation)
            .await
        {
            Ok(result) => {
                self.state = Some(result.state.clone());
                self.status = RunStatus::Completed;
                Ok(result)
            }
            Err(error) => {
                if matches!(error, RuntimeError::Cancelled(_)) {
                    self.status = RunStatus::Cancelled;
                } else {
                    self.status = RunStatus::Failed;
                }
                self.last_error = Some(error.to_string());
                Err(error)
            }
        }
    }

    pub async fn handle(&mut self, command: RunCommand) -> Result<RunInspection, RuntimeError> {
        match command {
            RunCommand::Start { input } => {
                self.start(input).await?;
            }
            RunCommand::Pause { reason } => self.pause(reason),
            RunCommand::Resume { input } => {
                self.cancellation.reset();
                let next = input.or_else(|| self.state.as_ref().map(|state| state.value.clone()));
                let Some(next) = next else {
                    return Err(RuntimeError::InvalidInput("resume input is missing".into()));
                };
                self.resume();
                self.start(next).await?;
            }
            RunCommand::Cancel { reason } => self.cancel(reason),
            RunCommand::Inspect => {}
        }
        Ok(self.inspect())
    }
}
