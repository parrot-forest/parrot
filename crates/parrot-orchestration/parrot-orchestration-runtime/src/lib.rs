//! Runtime for orchestration graphs that can run without a Parrot Actor System.

use async_trait::async_trait;
use futures::future::join_all;
use parrot_orchestration_core::{
    EventKind, FlowDefinition, FlowError, NodeContext, NodeFailure, NodeOutcome, NodeSpec,
    OrchestrationEvent, OrchestrationValue, RunState, StatePatch, TraceContext,
    TransitionCondition, ValueLimits, WaitHandle,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::{broadcast, watch};

#[derive(Debug, Error)]
pub enum NodeError {
    #[error("node executor failed: {0}")]
    Failed(String),
    #[error("node execution cancelled")]
    Cancelled,
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error(transparent)]
    Flow(#[from] FlowError),
    #[error("flow has no entry node")]
    NoEntry,
    #[error("missing executor for node {0}")]
    MissingExecutor(String),
    #[error("input validation failed: {0}")]
    InvalidInput(String),
    #[error("output validation failed for node {node}: {reason}")]
    InvalidOutput { node: String, reason: String },
    #[error("run cancelled: {0}")]
    Cancelled(String),
    #[error("run wall-time budget exceeded")]
    WallTimeExceeded,
    #[error("run step budget exceeded")]
    StepBudgetExceeded,
    #[error("node {node} timed out")]
    NodeTimeout { node: String },
    #[error("node {node} failed: {message}")]
    NodeFailed { node: String, message: String },
    #[error("node {node} is waiting for {wait:?}")]
    Waiting { node: String, wait: WaitHandle },
    #[error("node {node} suspended: {reason}")]
    Suspended { node: String, reason: String },
}

#[async_trait]
pub trait NodeExecutor: Send + Sync {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError>;
}

#[derive(Clone, Default)]
pub struct NodeRegistry {
    executors: Arc<HashMap<String, Arc<dyn NodeExecutor>>>,
}

impl NodeRegistry {
    pub fn register(
        &mut self,
        kind: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Result<(), RuntimeError> {
        let kind = kind.into();
        let executors = Arc::make_mut(&mut self.executors);
        if executors.insert(kind.clone(), executor).is_some() {
            return Err(RuntimeError::NodeFailed {
                node: kind,
                message: "duplicate node kind registration".into(),
            });
        }
        Ok(())
    }

    pub fn with_executor(
        mut self,
        kind: impl Into<String>,
        executor: Arc<dyn NodeExecutor>,
    ) -> Self {
        let _ = self.register(kind, executor);
        self
    }

    fn get(&self, kind: &str) -> Option<Arc<dyn NodeExecutor>> {
        self.executors.get(kind).cloned()
    }
}

#[derive(Clone)]
pub struct CancellationHandle {
    sender: watch::Sender<bool>,
}

impl Default for CancellationHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl CancellationHandle {
    pub fn new() -> Self {
        Self {
            sender: watch::channel(false).0,
        }
    }

    pub fn cancel(&self) {
        self.sender.send_replace(true);
    }

    pub fn is_cancelled(&self) -> bool {
        *self.sender.borrow()
    }

    fn subscribe(&self) -> watch::Receiver<bool> {
        self.sender.subscribe()
    }
}

#[derive(Clone)]
pub struct EventBus {
    sender: broadcast::Sender<OrchestrationEvent>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(256)
    }
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(1));
        Self { sender }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<OrchestrationEvent> {
        self.sender.subscribe()
    }

    fn publish(&self, event: OrchestrationEvent) {
        let _ = self.sender.send(event);
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunResult {
    pub run_id: String,
    pub output: OrchestrationValue,
    pub state: RunState,
    pub steps: u32,
    pub events: Vec<OrchestrationEvent>,
}

#[derive(Clone)]
pub struct InlineRuntime {
    application_id: String,
    runtime_id: String,
    flow: Arc<FlowDefinition>,
    registry: NodeRegistry,
    event_bus: Option<EventBus>,
    value_limits: ValueLimits,
}

impl InlineRuntime {
    pub fn new(
        application_id: impl Into<String>,
        runtime_id: impl Into<String>,
        flow: FlowDefinition,
        registry: NodeRegistry,
    ) -> Result<Self, RuntimeError> {
        flow.validate()?;
        if flow.entry_nodes().is_empty() {
            return Err(RuntimeError::NoEntry);
        }
        Ok(Self {
            application_id: application_id.into(),
            runtime_id: runtime_id.into(),
            flow: Arc::new(flow),
            registry,
            event_bus: None,
            value_limits: ValueLimits::default(),
        })
    }

    pub fn with_event_bus(mut self, event_bus: EventBus) -> Self {
        self.event_bus = Some(event_bus);
        self
    }

    pub fn with_value_limits(mut self, value_limits: ValueLimits) -> Self {
        self.value_limits = value_limits;
        self
    }

    pub fn flow(&self) -> &FlowDefinition {
        &self.flow
    }

    pub async fn run(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
    ) -> Result<RunResult, RuntimeError> {
        self.run_with_cancel(run_id, input, &CancellationHandle::new(), false)
            .await
    }

    pub async fn run_parallel(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
    ) -> Result<RunResult, RuntimeError> {
        self.run_with_cancel(run_id, input, cancellation, true)
            .await
    }

    pub async fn run_with_cancel(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        parallel: bool,
    ) -> Result<RunResult, RuntimeError> {
        let run_id = run_id.into();
        input
            .validate(self.value_limits)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        self.flow
            .input_schema
            .validate(&input)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
        self.flow
            .state_schema
            .validate(&input)
            .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;

        let deadline = Instant::now()
            .checked_add(Duration::from_millis(self.flow.policies.max_wall_time_ms))
            .ok_or(RuntimeError::WallTimeExceeded)?;
        let mut pending = BTreeMap::<String, Vec<OrchestrationValue>>::new();
        for entry in self.flow.entry_nodes() {
            pending.insert(entry.id.clone(), vec![input.clone()]);
        }
        let mut state = RunState::new(input);
        let mut terminal = Vec::new();
        let mut events = Vec::new();
        self.record(
            &mut events,
            OrchestrationEvent {
                event_id: format!("{run_id}:created"),
                run_id: run_id.clone(),
                step_id: None,
                node_id: None,
                kind: EventKind::RunCreated,
                payload: Some(state.value.clone()),
            },
        );
        let mut steps = 0u32;

        while !pending.is_empty() {
            self.check_limits(&run_id, cancellation, deadline, steps)?;
            let ready = self.ready_nodes(&pending, parallel);
            if ready.is_empty() {
                return Err(RuntimeError::NodeFailed {
                    node: run_id.clone(),
                    message: "no runnable node remains".into(),
                });
            }
            if steps.saturating_add(ready.len() as u32) > self.flow.policies.max_steps {
                return Err(RuntimeError::StepBudgetExceeded);
            }

            let mut jobs = Vec::with_capacity(ready.len());
            for node_id in ready {
                let values = pending.remove(&node_id).unwrap_or_default();
                let node = self
                    .flow
                    .node(&node_id)
                    .ok_or_else(|| RuntimeError::NodeFailed {
                        node: node_id.clone(),
                        message: "node disappeared from flow".into(),
                    })?;
                let input = combine_inputs(values);
                node.input_schema
                    .validate(&input)
                    .map_err(|error| RuntimeError::InvalidInput(error.to_string()))?;
                let executor = self
                    .registry
                    .get(&node.kind)
                    .ok_or_else(|| RuntimeError::MissingExecutor(node.kind.clone()))?;
                let step = steps + jobs.len() as u32 + 1;
                let context = NodeContext {
                    application_id: self.application_id.clone(),
                    runtime_id: self.runtime_id.clone(),
                    tenant_id: String::new(),
                    run_id: run_id.clone(),
                    node_id: node.id.clone(),
                    step_id: format!("{run_id}:step:{step}"),
                    attempt: 1,
                    input: input.clone(),
                    state: state.clone(),
                    metadata: node.metadata.clone(),
                    trace: TraceContext {
                        trace_id: run_id.clone(),
                        span_id: format!("{run_id}:step:{step}"),
                        parent_span_id: None,
                    },
                    deadline_unix_ms: Some(
                        now_unix_ms().saturating_add(self.flow.policies.max_wall_time_ms),
                    ),
                };
                self.record(
                    &mut events,
                    OrchestrationEvent {
                        event_id: format!("{}:scheduled", context.step_id),
                        run_id: run_id.clone(),
                        step_id: Some(context.step_id.clone()),
                        node_id: Some(node.id.clone()),
                        kind: EventKind::NodeScheduled,
                        payload: Some(input),
                    },
                );
                jobs.push((node.clone(), executor, context));
            }

            let outcomes = if parallel {
                join_all(jobs.iter().map(|(node, executor, context)| {
                    self.execute_node(
                        node,
                        executor.clone(),
                        context.clone(),
                        cancellation.clone(),
                    )
                }))
                .await
            } else {
                let (node, executor, context) = jobs.into_iter().next().unwrap();
                vec![
                    self.execute_node(&node, executor, context, cancellation.clone())
                        .await,
                ]
            };

            for outcome in outcomes {
                let (node, context, outcome) = outcome?;
                steps = steps.saturating_add(1);
                match outcome {
                    NodeOutcome::Completed {
                        output,
                        state_patch,
                    } => {
                        node.output_schema.validate(&output).map_err(|error| {
                            RuntimeError::InvalidOutput {
                                node: node.id.clone(),
                                reason: error.to_string(),
                            }
                        })?;
                        let next_state = state_patch
                            .map(|patch| patch.value)
                            .unwrap_or_else(|| output.clone());
                        state = RunState {
                            value: next_state,
                            version: state.version.saturating_add(1),
                            updated_by: Some(node.id.clone()),
                        };
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: format!("{}:completed", context.step_id),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id.clone()),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeCompleted,
                                payload: Some(output.clone()),
                            },
                        );
                        let mut traversed = false;
                        for edge in self
                            .flow
                            .transitions
                            .iter()
                            .filter(|edge| edge.from == node.id)
                        {
                            if condition_matches(&edge.condition, &output) {
                                pending
                                    .entry(edge.to.clone())
                                    .or_default()
                                    .push(output.clone());
                                traversed = true;
                            }
                        }
                        if !traversed {
                            terminal.push((node.id.clone(), output));
                        }
                    }
                    NodeOutcome::Waiting(wait) => {
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: format!("{}:waiting", context.step_id),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeWaiting,
                                payload: None,
                            },
                        );
                        return Err(RuntimeError::Waiting {
                            node: node.id,
                            wait,
                        });
                    }
                    NodeOutcome::Suspended(reason) => {
                        return Err(RuntimeError::Suspended {
                            node: node.id,
                            reason: reason.reason,
                        });
                    }
                    NodeOutcome::Failed(failure) => {
                        self.record(
                            &mut events,
                            OrchestrationEvent {
                                event_id: format!("{}:failed", context.step_id),
                                run_id: run_id.clone(),
                                step_id: Some(context.step_id),
                                node_id: Some(node.id.clone()),
                                kind: EventKind::NodeFailed,
                                payload: None,
                            },
                        );
                        return Err(RuntimeError::NodeFailed {
                            node: node.id,
                            message: failure.message,
                        });
                    }
                    NodeOutcome::Cancelled => {
                        return Err(RuntimeError::Cancelled(run_id.clone()));
                    }
                }
            }
        }

        let output = combine_terminal(terminal, state.value.clone());
        self.flow
            .output_schema
            .validate(&output)
            .map_err(|error| RuntimeError::InvalidOutput {
                node: run_id.clone(),
                reason: error.to_string(),
            })?;
        self.record(
            &mut events,
            OrchestrationEvent {
                event_id: format!("{run_id}:completed"),
                run_id: run_id.clone(),
                step_id: None,
                node_id: None,
                kind: EventKind::RunCompleted,
                payload: Some(output.clone()),
            },
        );
        Ok(RunResult {
            run_id,
            output,
            state,
            steps,
            events,
        })
    }

    async fn execute_node(
        &self,
        node: &NodeSpec,
        executor: Arc<dyn NodeExecutor>,
        context: NodeContext,
        cancellation: CancellationHandle,
    ) -> Result<(NodeSpec, NodeContext, NodeOutcome), RuntimeError> {
        let attempts = node.max_attempts.max(1);
        let mut last_failure = None;
        for attempt in 1..=attempts {
            let mut context = context.clone();
            context.attempt = attempt;
            let mut cancelled = cancellation.subscribe();
            let execute = executor.execute(node, context.clone());
            let result = if let Some(timeout_ms) = node.timeout_ms {
                tokio::time::timeout(Duration::from_millis(timeout_ms), async {
                    tokio::select! {
                        result = execute => result,
                        _ = cancelled.changed() => Err(NodeError::Cancelled),
                    }
                })
                .await
                .map_err(|_| RuntimeError::NodeTimeout {
                    node: node.id.clone(),
                })?
            } else {
                tokio::select! {
                    result = execute => result,
                    _ = cancelled.changed() => Err(NodeError::Cancelled),
                }
            };
            match result {
                Ok(NodeOutcome::Failed(failure)) if failure.retryable && attempt < attempts => {
                    last_failure = Some(failure);
                }
                Ok(outcome) => return Ok((node.clone(), context, outcome)),
                Err(NodeError::Cancelled) => {
                    return Err(RuntimeError::Cancelled(context.run_id));
                }
                Err(error) if attempt < attempts => {
                    last_failure = Some(NodeFailure {
                        code: "executor_error".into(),
                        message: error.to_string(),
                        retryable: true,
                    });
                }
                Err(error) => {
                    return Err(RuntimeError::NodeFailed {
                        node: node.id.clone(),
                        message: error.to_string(),
                    });
                }
            }
        }
        Ok((
            node.clone(),
            context,
            NodeOutcome::Failed(last_failure.unwrap_or(NodeFailure {
                code: "failed".into(),
                message: "node failed".into(),
                retryable: false,
            })),
        ))
    }

    fn ready_nodes(
        &self,
        pending: &BTreeMap<String, Vec<OrchestrationValue>>,
        parallel: bool,
    ) -> Vec<String> {
        let mut ready = Vec::new();
        for node_id in pending.keys() {
            let blocked = self
                .flow
                .transitions
                .iter()
                .any(|edge| edge.to == *node_id && pending.contains_key(&edge.from));
            if !blocked {
                ready.push(node_id.clone());
                if !parallel {
                    break;
                }
            }
        }
        ready
    }

    fn check_limits(
        &self,
        run_id: &str,
        cancellation: &CancellationHandle,
        deadline: Instant,
        steps: u32,
    ) -> Result<(), RuntimeError> {
        if cancellation.is_cancelled() {
            return Err(RuntimeError::Cancelled(run_id.to_owned()));
        }
        if Instant::now() >= deadline {
            return Err(RuntimeError::WallTimeExceeded);
        }
        if steps >= self.flow.policies.max_steps {
            return Err(RuntimeError::StepBudgetExceeded);
        }
        Ok(())
    }

    fn record(&self, events: &mut Vec<OrchestrationEvent>, event: OrchestrationEvent) {
        if let Some(bus) = &self.event_bus {
            bus.publish(event.clone());
        }
        events.push(event);
    }
}

fn combine_inputs(values: Vec<OrchestrationValue>) -> OrchestrationValue {
    match values.as_slice() {
        [single] => single.clone(),
        _ => OrchestrationValue::List(values),
    }
}

fn combine_terminal(
    mut values: Vec<(String, OrchestrationValue)>,
    fallback: OrchestrationValue,
) -> OrchestrationValue {
    values.sort_by(|left, right| left.0.cmp(&right.0));
    match values.len() {
        0 => fallback,
        1 => values.remove(0).1,
        _ => OrchestrationValue::List(values.into_iter().map(|(_, value)| value).collect()),
    }
}

fn condition_matches(condition: &TransitionCondition, output: &OrchestrationValue) -> bool {
    match condition {
        TransitionCondition::Always => true,
        TransitionCondition::OutputEquals(expected) => output == expected,
        TransitionCondition::OutputExists => !matches!(output, OrchestrationValue::Null),
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone)]
pub struct ReplaceNode;

#[async_trait]
impl NodeExecutor for ReplaceNode {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let input = context.input;
        Ok(NodeOutcome::Completed {
            output: input.clone(),
            state_patch: Some(StatePatch { value: input }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{
        ExecutionPolicies, ExecutionProfile, SchemaDescriptor, SchemaKind, SchemaSource,
        TransitionSpec,
    };

    fn schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn node(id: &str) -> NodeSpec {
        NodeSpec {
            id: id.into(),
            kind: "replace".into(),
            version: "1".into(),
            input_schema: schema(id),
            output_schema: schema(id),
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            metadata: BTreeMap::new(),
        }
    }

    fn flow(nodes: Vec<NodeSpec>, transitions: Vec<TransitionSpec>) -> FlowDefinition {
        FlowDefinition {
            id: "test".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes,
            transitions,
            policies: ExecutionPolicies::default(),
        }
    }

    #[tokio::test]
    async fn inline_runtime_executes_and_emits_events() {
        let runtime = InlineRuntime::new(
            "test-app",
            "inline",
            flow(
                vec![node("one"), node("two")],
                vec![TransitionSpec {
                    from: "one".into(),
                    to: "two".into(),
                    condition: TransitionCondition::Always,
                }],
            ),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let result = runtime
            .run("run-1", OrchestrationValue::text("hello"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("hello"));
        assert_eq!(result.steps, 2);
        assert!(result
            .events
            .iter()
            .any(|event| event.kind == EventKind::RunCompleted));
    }

    #[tokio::test]
    async fn parallel_join_is_deterministic() {
        let runtime = InlineRuntime::new(
            "test-app",
            "inline",
            flow(
                vec![node("start"), node("left"), node("right")],
                vec![
                    TransitionSpec {
                        from: "start".into(),
                        to: "left".into(),
                        condition: TransitionCondition::Always,
                    },
                    TransitionSpec {
                        from: "start".into(),
                        to: "right".into(),
                        condition: TransitionCondition::Always,
                    },
                ],
            ),
            NodeRegistry::default().with_executor("replace", Arc::new(ReplaceNode)),
        )
        .unwrap();
        let result = runtime
            .run_parallel(
                "run-2",
                OrchestrationValue::Integer(7),
                &CancellationHandle::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            result.output,
            OrchestrationValue::List(vec![
                OrchestrationValue::Integer(7),
                OrchestrationValue::Integer(7),
            ])
        );
    }
}
