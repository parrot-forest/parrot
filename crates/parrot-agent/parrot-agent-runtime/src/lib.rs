//! Graph execution over Parrot's actor-safe message boundary.

use async_trait::async_trait;
use parrot_agent_core::{
    AgentEvent, AgentValue, ChatMessage, ContentPart, EdgeCondition, GraphDefinition, GraphError,
    MessageRole, Metadata, NodeDefinition, NodeId, RunState, TraceContext, ValueLimits,
};
pub use parrot_agent_provider_api::RunUsage;
use parrot_agent_provider_api::{ModelRequest, Provider, ProviderError};
use parrot_api::types::BoxedActorRef;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::time::Instant;

tokio::task_local! {
    // Pass the host's absolute deadline without extending the serialized
    // node context or trusting caller-supplied metadata.
    static EXECUTION_DEADLINE: Instant;
}

mod events;
mod mailbox;
mod persistent;
pub use mailbox::ActixRunActor;
mod session;
mod tool_loop;
mod tools;
pub use events::EventBus;
pub use parrot_agent_core::{
    ContextCompactor, KeepLastMessages, Session, SessionError, SessionId, Turn, TurnId,
};
pub use session::{ApprovalDecision, InterruptRequest};
pub use tool_loop::{ToolLoopError, ToolLoopExecutor, ToolLoopPolicy};
pub use tools::{
    ActorToolAdapter, ActorToolRequest, ActorToolResponse, ToolExecutor, ToolNodeAdapter,
    ToolPolicy, ToolRegistry, ToolRunner, ToolRuntimeError,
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

/// Host-provided context for an Agent child run. Limits are upper bounds and
/// are always intersected with the graph's own budgets.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RunOverrides {
    pub trace: Option<TraceContext>,
    pub metadata: Metadata,
    pub max_steps: Option<u32>,
    pub max_wall_time_ms: Option<u64>,
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("provider {provider_id} request {request_id} requires reconciliation")]
    ProviderOutcomeUnknown {
        provider_id: String,
        request_id: String,
    },
    #[error("run paused pending approval")]
    ApprovalRequired,
    #[error(transparent)]
    Storage(#[from] parrot_agent_durable::StoreError),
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

#[derive(Default, Clone)]
struct Signal {
    cancelled: bool,
    paused: bool,
}
#[derive(Default)]
struct PendingOperations {
    providers: std::collections::BTreeMap<String, String>,
    journal_writes: HashMap<String, usize>,
}

#[derive(Clone)]
pub struct CancellationFlag(
    tokio::sync::watch::Sender<Signal>,
    Arc<std::sync::Mutex<PendingOperations>>,
);
impl Default for CancellationFlag {
    fn default() -> Self {
        Self(
            tokio::sync::watch::channel(Signal::default()).0,
            Default::default(),
        )
    }
}
impl CancellationFlag {
    /// Only track active dispatches. An interrupted request stays unresolved
    /// until its owner handles the returned Unknown or reopens the journal.
    fn dispatch(&self, request: &str, provider: &str) {
        self.1
            .lock()
            .unwrap()
            .providers
            .insert(request.into(), provider.into());
    }
    fn settle(&self, request: &str) {
        self.1.lock().unwrap().providers.remove(request);
    }
    pub fn pending_provider(&self, run: &str) -> Option<RuntimeError> {
        self.1
            .lock()
            .unwrap()
            .providers
            .iter()
            .find(|(id, _)| {
                id.rsplit_once(":step:")
                    .is_some_and(|(parent, _)| parent == run)
            })
            .map(
                |(request_id, provider_id)| RuntimeError::ProviderOutcomeUnknown {
                    provider_id: provider_id.clone(),
                    request_id: request_id.clone(),
                },
            )
    }
    /// An interrupted result write can still commit on the storage side.
    /// Reconcile this run from the journal before recording a competing stop.
    pub fn pending_journal_write(&self, run: &str) -> bool {
        self.1.lock().unwrap().journal_writes.contains_key(run)
    }

    async fn publish_result<F: std::future::Future>(&self, run: &str, write: F) -> F::Output {
        {
            let mut pending = self.1.lock().unwrap();
            *pending.journal_writes.entry(run.to_owned()).or_default() += 1;
        }
        // Deliberately retain the marker when the future is dropped. The
        // activity guard may run after the write future has been destroyed.
        let result = write.await;
        let mut pending = self.1.lock().unwrap();
        let count = pending.journal_writes.get_mut(run).unwrap();
        *count -= 1;
        if *count == 0 {
            pending.journal_writes.remove(run);
        }
        result
    }
    pub fn new() -> Self {
        Self::default()
    }
    pub fn cancel(&self) {
        self.0.send_modify(|s| s.cancelled = true);
    }
    pub fn pause(&self) {
        self.0.send_modify(|s| s.paused = true);
    }
    pub fn resume(&self) {
        self.0.send_modify(|s| s.paused = false);
    }
    pub fn is_paused(&self) -> bool {
        self.0.borrow().paused
    }
    pub fn is_cancelled(&self) -> bool {
        self.0.borrow().cancelled
    }
    pub fn reset(&self) {
        self.0.send_replace(Signal::default());
    }
}

/// A prepared step must perform no external work until its future is polled.
/// The runner commits the input floor together with the pending request.
pub struct JournalExecution<'a> {
    pub provider_input_bytes: u64,
    pub task: futures::future::BoxFuture<'a, Result<NodeResult, RuntimeError>>,
}

#[async_trait]
pub trait NodeExecutor: Send + Sync {
    fn provider_id(&self) -> Option<&str> {
        None
    }
    fn retry_safe(&self) -> bool {
        false
    }
    fn prepare_journal<'a>(
        &'a self,
        node: &'a NodeDefinition,
        context: NodeContext,
    ) -> Result<JournalExecution<'a>, RuntimeError> {
        Ok(JournalExecution {
            provider_input_bytes: 0,
            task: self.execute(node, context),
        })
    }
    async fn execute(
        &self,
        node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, RuntimeError>;
}

#[derive(Clone)]
pub struct GraphRunner {
    journal: Option<Arc<dyn parrot_agent_durable::RunJournal>>,
    graph: Arc<GraphDefinition>,
    retry: Option<(u32, Duration)>,
    bus: Option<EventBus>,
    reducer: Option<Arc<dyn parrot_agent_core::StateReducer>>,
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
            journal: None,
            retry: None,
            bus: None,
            reducer: None,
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
        if let Some(store) = &self.journal {
            let id = run_id.into();
            let overrides = RunOverrides::default();
            let deadline = self.journal_deadline(&overrides)?;
            let mut run = match store.restore(&id).await {
                Ok(r) => {
                    if !matches!(r.events.first(),Some(AgentEvent::RunStarted{input:old,..}) if old==&input)
                    {
                        return Err(RuntimeError::InvalidInput(
                            "run id already bound to a different input".into(),
                        ));
                    }
                    if r.status == parrot_agent_durable::JournalStatus::Paused {
                        return Err(RuntimeError::ApprovalRequired);
                    }
                    r
                }
                Err(parrot_agent_durable::StoreError::NotFound(_)) => {
                    if Instant::now() >= deadline {
                        return Err(RuntimeError::WallTimeExceeded);
                    }
                    let mut r =
                        parrot_agent_durable::Journal::create((*self.graph).clone(), id, input)?;
                    Self::initialize_usage(&mut r)?;
                    store.commit(&mut r).await?;
                    r
                }
                Err(e) => return Err(e.into()),
            };
            return Box::pin(self.run_journal_until(
                &mut run,
                store.as_ref(),
                cancellation,
                overrides,
                deadline,
            ))
            .await;
        }
        self.schedule(run_id.into(), input, cancellation, false)
            .await
    }

    pub async fn run_with_context(
        &self,
        run_id: impl Into<String>,
        input: AgentValue,
        cancellation: &CancellationFlag,
        overrides: RunOverrides,
    ) -> Result<GraphRunResult, RuntimeError> {
        let id = run_id.into();
        if let Some(store) = &self.journal {
            let deadline = self.journal_deadline(&overrides)?;
            let mut run = match store.restore(&id).await {
                Ok(run) => {
                    if !matches!(
                        run.events.first(),
                        Some(AgentEvent::RunStarted { input: old, .. }) if old == &input
                    ) {
                        return Err(RuntimeError::InvalidInput(
                            "run id already bound to a different input".into(),
                        ));
                    }
                    run
                }
                Err(parrot_agent_durable::StoreError::NotFound(_)) => {
                    if Instant::now() >= deadline {
                        return Err(RuntimeError::WallTimeExceeded);
                    }
                    let mut run = parrot_agent_durable::Journal::create_with_metadata(
                        (*self.graph).clone(),
                        id.clone(),
                        input,
                        overrides.metadata.clone(),
                    )?;
                    Self::initialize_usage(&mut run)?;
                    store.commit(&mut run).await?;
                    run
                }
                Err(error) => return Err(error.into()),
            };
            // Nested workflow callers should not carry both scheduler frames.
            return Box::pin(self.run_journal_until(
                &mut run,
                store.as_ref(),
                cancellation,
                overrides,
                deadline,
            ))
            .await;
        }
        Box::pin(self.schedule_with_overrides(id, input, cancellation, false, overrides)).await
    }

    /// Like [`Self::run`], with fan-out and deterministic joins in node ID order.
    pub async fn run_parallel(
        &self,
        run_id: impl Into<String>,
        input: AgentValue,
        cancellation: &CancellationFlag,
    ) -> Result<GraphRunResult, RuntimeError> {
        self.schedule(run_id.into(), input, cancellation, true)
            .await
    }

    pub fn with_retry(mut self, retries: u32, backoff: Duration) -> Self {
        self.retry = Some((retries, backoff));
        self
    }
    pub fn with_events(mut self, bus: EventBus) -> Self {
        self.bus = Some(bus);
        self
    }
    fn record(&self, events: &mut Vec<AgentEvent>, e: AgentEvent) {
        if let Some(bus) = &self.bus {
            let _ = bus.publish(e.clone());
        }
        events.push(e);
    }

    pub fn with_reducer(mut self, reducer: Arc<dyn parrot_agent_core::StateReducer>) -> Self {
        self.reducer = Some(reducer);
        self
    }

    fn combine(&self, mut values: Vec<(String, AgentValue)>) -> Result<AgentValue, RuntimeError> {
        values.sort_by(|a, b| a.0.cmp(&b.0));
        let mut it = values.into_iter().map(|(_, v)| v);
        let first = it.next().ok_or(GraphError::InvalidEntry)?;
        if let Some(reducer) = &self.reducer {
            it.try_fold(first, |acc, v| {
                reducer
                    .reduce(&acc, &v)
                    .map_err(|e| RuntimeError::InvalidInput(e.to_string()))
            })
        } else if it.len() == 0 {
            Ok(first)
        } else {
            Ok(AgentValue::List(std::iter::once(first).chain(it).collect()))
        }
    }

    fn reachable(&self, from: &str, target: &str) -> bool {
        let mut seen = std::collections::HashSet::new();
        let mut stack = vec![from];
        while let Some(id) = stack.pop() {
            if !seen.insert(id) {
                continue;
            }
            for edge in self.graph.edges.iter().filter(|e| e.from == id) {
                if edge.to == target {
                    return true;
                }
                stack.push(&edge.to);
            }
        }
        false
    }

    async fn schedule(
        &self,
        run: String,
        input: AgentValue,
        cancel: &CancellationFlag,
        parallel: bool,
    ) -> Result<GraphRunResult, RuntimeError> {
        self.schedule_with_overrides(run, input, cancel, parallel, RunOverrides::default())
            .await
    }

    async fn schedule_with_overrides(
        &self,
        run: String,
        input: AgentValue,
        cancel: &CancellationFlag,
        parallel: bool,
        overrides: RunOverrides,
    ) -> Result<GraphRunResult, RuntimeError> {
        use std::collections::BTreeMap;
        let max_steps = overrides
            .max_steps
            .unwrap_or(self.graph.budgets.max_steps)
            .min(self.graph.budgets.max_steps);
        let max_wall_time_ms = overrides
            .max_wall_time_ms
            .unwrap_or(self.graph.budgets.max_wall_time_ms)
            .min(self.graph.budgets.max_wall_time_ms);
        if max_steps == 0 || max_wall_time_ms == 0 {
            return Err(RuntimeError::InvalidInput(
                "agent run budget must be non-zero".into(),
            ));
        }
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(max_wall_time_ms))
            .ok_or(RuntimeError::WallTimeExceeded)?;
        let check = || {
            if cancel.is_cancelled() {
                return Err(RuntimeError::Cancelled(run.clone()));
            }
            if Instant::now() >= deadline {
                return Err(RuntimeError::WallTimeExceeded);
            }
            Ok(())
        };
        let validate = |schema: &parrot_agent_core::AgentSchema, v: &AgentValue| {
            schema
                .validate(v)
                .map_err(|e| RuntimeError::InvalidInput(e.to_string()))
        };
        check()?;
        input
            .validate(ValueLimits {
                max_encoded_bytes: self.graph.budgets.max_input_bytes,
                ..Default::default()
            })
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
        validate(&self.graph.input_schema, &input)?;
        validate(&self.graph.state_schema, &input)?;
        let entry = self.graph.entry().ok_or(GraphError::InvalidEntry)?;
        let mut pending =
            BTreeMap::from([(entry.id.clone(), vec![(String::new(), input.clone())])]);
        let mut terminal = vec![];
        let mut events = Vec::new();
        self.record(
            &mut events,
            AgentEvent::RunStarted {
                event_id: format!("{run}:start"),
                run_id: run.clone(),
                input,
                metadata: overrides.metadata.clone(),
            },
        );
        let mut steps = 0u32;
        let mut updated_by = None;
        let mut signals = cancel.0.subscribe();
        while !pending.is_empty() {
            check()?;
            let ready: Vec<_> = pending
                .keys()
                .filter(|id| {
                    !parallel
                        || !pending
                            .keys()
                            .any(|other| other != *id && self.reachable(other, id))
                })
                .cloned()
                .collect();
            if ready.is_empty() {
                return Err(RuntimeError::InvalidInput(
                    "cyclic parallel dependency".into(),
                ));
            }
            if ready.len() > max_steps.saturating_sub(steps) as usize {
                return Err(RuntimeError::StepBudgetExceeded);
            }
            let retries_left =
                std::sync::atomic::AtomicU32::new(max_steps - steps - ready.len() as u32);
            let mut jobs = vec![];
            let mut writers = std::collections::BTreeSet::new();
            for id in ready {
                let node = self
                    .graph
                    .nodes
                    .iter()
                    .find(|n| n.id == id)
                    .ok_or_else(|| GraphError::UnknownNode(id.clone()))?;
                let value = self.combine(pending.remove(&id).unwrap())?;
                validate(&node.input_schema, &value)?;
                validate(&self.graph.state_schema, &value)?;
                if self.reducer.is_none() && node.state_writes.iter().any(|k| !writers.insert(k)) {
                    return Err(RuntimeError::InvalidInput(format!(
                        "concurrent state write by {id} requires a reducer"
                    )));
                }
                let executor = self
                    .executors
                    .get(&id)
                    .ok_or_else(|| RuntimeError::MissingExecutor(id.clone()))?;
                let step = steps + jobs.len() as u32 + 1;
                let step_id = format!("{run}:step:{step}");
                let mut metadata = overrides.metadata.clone();
                metadata.extend(node.metadata.clone());
                let host_trace = overrides.trace.clone().unwrap_or_default();
                let context = NodeContext {
                    run_id: run.clone(),
                    step_id: step_id.clone(),
                    state: RunState {
                        value,
                        version: steps as u64,
                        updated_by: updated_by.clone(),
                    },
                    metadata,
                    trace: TraceContext {
                        trace_id: if host_trace.trace_id.is_empty() {
                            run.clone()
                        } else {
                            host_trace.trace_id
                        },
                        span_id: step_id.clone(),
                        parent_span_id: host_trace.parent_span_id.or_else(|| {
                            (!host_trace.span_id.is_empty()).then_some(host_trace.span_id)
                        }),
                    },
                };
                self.record(
                    &mut events,
                    AgentEvent::NodeStarted {
                        event_id: format!("{step_id}:start"),
                        run_id: run.clone(),
                        node_id: id.clone(),
                        step_id: step_id.clone(),
                    },
                );
                let remaining = &retries_left;
                jobs.push(async move {
                    let (limit, delay) = self
                        .retry
                        .filter(|_| executor.retry_safe())
                        .unwrap_or_default();
                    let mut attempts = 0u32;
                    loop {
                        if let Some(provider) = executor.provider_id() {
                            cancel.dispatch(&step_id, provider);
                        }
                        let execute = executor.execute(node, context.clone());
                        let result = match node.timeout() {
                            Some(limit) => tokio::time::timeout(limit, execute)
                                .await
                                .unwrap_or_else(|_| {
                                    if let Some(provider) = executor.provider_id() {
                                        return Err(RuntimeError::ProviderOutcomeUnknown {
                                            provider_id: provider.into(),
                                            request_id: step_id.clone(),
                                        });
                                    }
                                    Err(RuntimeError::Node {
                                        node: id.clone(),
                                        reason: "node timeout".into(),
                                    })
                                }),
                            None => execute.await,
                        };
                        if executor.provider_id().is_some()
                            && !matches!(result, Err(RuntimeError::ProviderOutcomeUnknown { .. }))
                        {
                            cancel.settle(&step_id);
                        }
                        match result {
                            Ok(result) => {
                                node.output_schema.validate(&result.output).map_err(|e| {
                                    RuntimeError::Node {
                                        node: id.clone(),
                                        reason: e.to_string(),
                                    }
                                })?;
                                return Ok::<_, RuntimeError>((
                                    id, step_id, result, false, attempts,
                                ));
                            }
                            Err(
                                e @ (RuntimeError::Cancelled(_)
                                | RuntimeError::ProviderOutcomeUnknown { .. }
                                | RuntimeError::WallTimeExceeded
                                | RuntimeError::StepBudgetExceeded),
                            ) => return Err(e),
                            Err(_) if attempts < limit => {
                                use std::sync::atomic::Ordering::SeqCst;
                                remaining
                                    .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                                    .map_err(|_| RuntimeError::StepBudgetExceeded)?;
                                attempts += 1;
                                tokio::time::sleep(delay.saturating_mul(attempts)).await;
                            }
                            Err(_)
                                if self.graph.edges.iter().any(|edge| {
                                    edge.from == id && edge.condition == EdgeCondition::OnFailure
                                }) =>
                            {
                                return Ok((
                                    id,
                                    step_id,
                                    NodeResult {
                                        output: context.state.value,
                                        events: vec![],
                                    },
                                    true,
                                    attempts,
                                ))
                            }
                            Err(e @ RuntimeError::Node { .. }) => return Err(e),
                            Err(e) => {
                                return Err(RuntimeError::Node {
                                    node: id,
                                    reason: e.to_string(),
                                })
                            }
                        }
                    }
                });
            }
            check()?;
            let completed = tokio::select! {
                biased;
                _=signals.wait_for(|s|s.cancelled)=>return Err(cancel.pending_provider(&run).unwrap_or_else(||RuntimeError::Cancelled(run.clone()))),
                _=tokio::time::sleep_until(deadline)=>return Err(cancel.pending_provider(&run).unwrap_or(RuntimeError::WallTimeExceeded)),
                result=EXECUTION_DEADLINE.scope(deadline, futures::future::try_join_all(jobs))=>result.map_err(|e|cancel.pending_provider(&run).unwrap_or(e))?,
            };
            if cancel.0.borrow().paused {
                tokio::time::timeout_at(deadline, signals.wait_for(|s| !s.paused || s.cancelled))
                    .await
                    .map_err(|_| RuntimeError::WallTimeExceeded)?
                    .map_err(|_| RuntimeError::Cancelled(run.clone()))?;
            }
            check()?;
            for (id, step_id, result, failed, retries) in completed {
                validate(&self.graph.state_schema, &result.output)?;
                steps += 1 + retries;
                updated_by = Some(step_id.clone());
                for event in result.events {
                    self.record(&mut events, event);
                }
                if !failed {
                    self.record(
                        &mut events,
                        AgentEvent::NodeCompleted {
                            event_id: format!("{step_id}:complete"),
                            run_id: run.clone(),
                            node_id: id.clone(),
                            output: result.output.clone(),
                        },
                    );
                }
                let mut routed = false;
                for edge in self.graph.edges.iter().filter(|e| {
                    e.from == id
                        && if failed {
                            e.condition == EdgeCondition::OnFailure
                        } else {
                            condition_matches(&e.condition, &result.output)
                        }
                }) {
                    self.record(
                        &mut events,
                        AgentEvent::EdgeTaken {
                            event_id: format!("{step_id}:edge:{}", edge.to),
                            run_id: run.clone(),
                            from: id.clone(),
                            to: edge.to.clone(),
                            failed,
                        },
                    );
                    pending
                        .entry(edge.to.clone())
                        .or_default()
                        .push((id.clone(), result.output.clone()));
                    routed = true;
                    if !parallel {
                        break;
                    }
                }
                if !routed {
                    terminal.push((id, result.output));
                }
            }
        }
        let output = self.combine(terminal)?;
        validate(&self.graph.state_schema, &output)?;
        validate(&self.graph.output_schema, &output)?;
        check()?;
        let state = RunState {
            value: output.clone(),
            version: steps as u64,
            updated_by,
        };
        self.record(
            &mut events,
            AgentEvent::RunCompleted {
                event_id: format!("{run}:complete"),
                run_id: run.clone(),
                output: output.clone(),
            },
        );
        Ok(GraphRunResult {
            run_id: run,
            output,
            state,
            steps,
            events,
        })
    }
}

fn condition_matches(condition: &EdgeCondition, state: &AgentValue) -> bool {
    match condition {
        EdgeCondition::OnFailure => false,
        EdgeCondition::Always => true,
        EdgeCondition::StatePathExists(path) => lookup_path(state, path).is_some(),
        EdgeCondition::StateEquals {
            path,
            value: expected,
        } => lookup_path(state, path)
            .map(|actual| {
                let literal = match expected.as_str() {
                    "Bool(true)" => "true",
                    "Bool(false)" => "false",
                    s => s,
                };
                serde_json::from_str(literal)
                    .ok()
                    .and_then(|v| AgentValue::from_tagged_json(v).ok())
                    .as_ref()
                    == Some(actual)
            })
            .unwrap_or(false),
    }
}

fn lookup_path<'a>(value: &'a AgentValue, path: &str) -> Option<&'a AgentValue> {
    if path == "$" {
        return Some(value);
    }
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
    pub step_id: String,
    pub trace: TraceContext,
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
            step_id: context.step_id,
            trace: context.trace,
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
    fn provider_id(&self) -> Option<&str> {
        Some(self.provider.id())
    }
    async fn execute(
        &self,
        node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        self.prepare_journal(node, context)?.task.await
    }

    fn prepare_journal<'a>(
        &'a self,
        node: &'a NodeDefinition,
        context: NodeContext,
    ) -> Result<JournalExecution<'a>, RuntimeError> {
        let started = Instant::now();
        let request_id = context.step_id.clone();
        let request = ModelRequest {
            request_id: request_id.clone(),
            model: self.model.clone(),
            messages: vec![ChatMessage {
                role: MessageRole::User,
                parts: vec![match context.state.value {
                    AgentValue::Text(text) => ContentPart::Text { text },
                    AgentValue::Media(media) if media.media_type.starts_with("image/") => {
                        ContentPart::Image { media, alt: None }
                    }
                    AgentValue::Media(media) if media.media_type.starts_with("audio/") => {
                        ContentPart::Audio {
                            media,
                            transcript: None,
                        }
                    }
                    AgentValue::Media(media) if media.media_type.starts_with("video/") => {
                        ContentPart::Video {
                            media,
                            transcript: None,
                        }
                    }
                    AgentValue::Media(media) => ContentPart::File {
                        media,
                        filename: None,
                    },
                    value => ContentPart::Data {
                        media_type: "application/x-parrot-agent-value".into(),
                        value,
                    },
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
        if !self
            .provider
            .capabilities()
            .supports_parts(&request.messages)
        {
            return Err(RuntimeError::Node {
                node: node.id.clone(),
                reason: "unsupported provider input".into(),
            });
        }
        let provider_id = self.provider.id();
        let deadline = [
            self.timeout,
            self.provider.default_timeout(),
            node.timeout(),
        ]
        .into_iter()
        .flatten()
        .filter_map(|limit| started.checked_add(limit))
        .chain(EXECUTION_DEADLINE.try_with(|at| *at).ok())
        .min();
        let expired = move || deadline.is_some_and(|at| Instant::now() >= at);
        let before_dispatch = move || RuntimeError::Node {
            node: node.id.clone(),
            reason: "provider deadline expired before dispatch".into(),
        };
        if expired() {
            return Err(before_dispatch());
        }
        let reserved = self
            .provider
            .input_byte_reservation(&request)
            .map_err(|err| RuntimeError::Node {
                node: node.id.clone(),
                reason: err.to_string(),
            })?;
        if expired() {
            return Err(before_dispatch());
        }
        let task = Box::pin(async move {
            if expired() {
                return Err(before_dispatch());
            }
            let budget_error = |error: parrot_agent_core::BudgetError| RuntimeError::Node {
                node: node.id.clone(),
                reason: error.to_string(),
            };
            RunUsage::reserve_call_with_input(reserved).map_err(budget_error)?;
            let mut call = self.provider.complete(request);
            let response = match deadline {
                Some(at) => {
                    let guarded = std::future::poll_fn(|cx| {
                        if expired() {
                            return std::task::Poll::Ready(Err(ProviderError::Timeout));
                        }
                        call.as_mut().poll(cx)
                    });
                    tokio::time::timeout_at(at, guarded)
                        .await
                        .unwrap_or(Err(ProviderError::Timeout))
                }
                None => call.await,
            };
            // A synchronous driver may have held the executor past every timer.
            // Preserve the pending journal step for independent reconciliation.
            if expired() {
                return Err(RuntimeError::ProviderOutcomeUnknown {
                    provider_id: provider_id.into(),
                    request_id,
                });
            }
            let response = match response {
                Ok(response)
                    if response.request_id == request_id && response.provider_id == provider_id =>
                {
                    response
                }
                Ok(_) => {
                    return Err(RuntimeError::ProviderOutcomeUnknown {
                        provider_id: provider_id.into(),
                        request_id,
                    })
                }
                Err(error) => {
                    return Err(match error.for_attempt(provider_id, &request_id, false) {
                        ProviderError::OutcomeUnknown {
                            provider_id,
                            request_id,
                        } => RuntimeError::ProviderOutcomeUnknown {
                            provider_id,
                            request_id,
                        },
                        other => RuntimeError::Node {
                            node: node.id.clone(),
                            reason: other.to_string(),
                        },
                    })
                }
            };
            let mut delta = response.usage.clone();
            delta.input_bytes = delta.input_bytes.saturating_sub(reserved);
            RunUsage::account_response(&delta).map_err(budget_error)?;
            Ok(provider_result(context.run_id, response))
        });
        Ok(JournalExecution {
            provider_input_bytes: reserved,
            task,
        })
    }
}

fn provider_result(
    run_id: String,
    response: parrot_agent_provider_api::ModelResponse,
) -> NodeResult {
    let request_id = response.request_id;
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
            event_id: format!("{request_id}:provider"),
            run_id,
            request_id,
            text: text.clone(),
        }],
        _ => Vec::new(),
    };
    NodeResult { output, events }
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
    Approve { operator: String },
    Cancel { reason: String },
    Inspect,
}

/// Thread mailbox entry point. Use [ActixRunActor] on the Actix engine.
pub struct RunActor {
    run_id: String,
    runner: GraphRunner,
    usage: Option<RunUsage>,
    status: RunStatus,
    state: Option<RunState>,
    last_error: Option<String>,
    cancellation: CancellationFlag,
    worker: Option<tokio::task::JoinHandle<Result<GraphRunResult, RuntimeError>>>,
}
impl RunActor {
    /// A run owns the meter of its creator, even when its mailbox and
    /// workers execute on other tasks. An unscoped actor can bind at Start.
    pub fn new(run_id: impl Into<String>, runner: GraphRunner) -> Self {
        Self {
            run_id: run_id.into(),
            runner,
            usage: RunUsage::current(),
            status: RunStatus::Created,
            state: None,
            last_error: None,
            cancellation: CancellationFlag::new(),
            worker: None,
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
            self.cancellation.0.send_modify(|s| s.paused = true);
            self.status = RunStatus::Paused;
            self.last_error = Some(reason.into());
        }
    }
    pub fn resume(&mut self) {
        if self.status == RunStatus::Paused {
            self.cancellation.0.send_modify(|s| s.paused = false);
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
        let run = self
            .runner
            .run_with_cancel(self.run_id.clone(), input, &self.cancellation);
        match Self::with_usage(self.usage.clone(), run).await {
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
        self.dispatch(command).await
    }
}
