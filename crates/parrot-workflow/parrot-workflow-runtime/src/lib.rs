//! Workflow nodes and runtime adapter.

use async_trait::async_trait;
use parrot_orchestration_core::{
    NodeContext, NodeOutcome, NodeSpec, OrchestrationValue, WaitHandle,
};
use parrot_orchestration_runtime::{
    InlineRuntime, NodeError, NodeExecutor, NodeRegistry, RuntimeError,
};
use parrot_workflow_core::{
    WorkflowDefinition, ACTIVITY, COMPENSATION, HUMAN_TASK, SUBFLOW, TIMER, WAIT_EVENT,
};
use std::sync::Arc;
use std::time::Duration;

pub struct ActivityNode {
    executor: Arc<dyn NodeExecutor>,
}

impl ActivityNode {
    pub fn new(executor: Arc<dyn NodeExecutor>) -> Self {
        Self { executor }
    }
}

#[async_trait]
impl NodeExecutor for ActivityNode {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.executor.execute(node, context).await
    }
}

#[derive(Clone, Default)]
pub struct TimerNode;

#[async_trait]
impl NodeExecutor for TimerNode {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let duration_ms = match &node.config {
            OrchestrationValue::Map(map) => match map.get("duration_ms") {
                Some(OrchestrationValue::Integer(ms)) if *ms >= 0 => *ms as u64,
                _ => 0,
            },
            _ => 0,
        };
        tokio::time::sleep(Duration::from_millis(duration_ms)).await;
        Ok(NodeOutcome::Completed {
            output: context.input,
            state_patch: None,
        })
    }
}

#[derive(Clone)]
pub struct WaitEventNode {
    pub event_type: String,
    pub correlation_key: String,
}

#[async_trait]
impl NodeExecutor for WaitEventNode {
    async fn execute(
        &self,
        node: &NodeSpec,
        _context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let (event_type, correlation_key) = match &node.config {
            OrchestrationValue::Map(map) => (
                match map.get("event_type") {
                    Some(OrchestrationValue::Text(value)) => value.clone(),
                    _ => self.event_type.clone(),
                },
                match map.get("correlation_key") {
                    Some(OrchestrationValue::Text(value)) => value.clone(),
                    _ => self.correlation_key.clone(),
                },
            ),
            _ => (self.event_type.clone(), self.correlation_key.clone()),
        };
        Ok(NodeOutcome::Waiting(WaitHandle {
            key: correlation_key,
            reason: format!("waiting for {}", event_type),
        }))
    }
}

#[derive(Clone)]
pub struct HumanTaskNode {
    pub task_id: String,
}

pub struct SubflowNode {
    runtime: Arc<WorkflowRuntime>,
}

impl SubflowNode {
    pub fn new(runtime: Arc<WorkflowRuntime>) -> Self {
        Self { runtime }
    }
}

#[async_trait]
impl NodeExecutor for SubflowNode {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let result = self
            .runtime
            .run(context.run_id.clone(), context.input)
            .await
            .map_err(|e| NodeError::Failed(e.to_string()))?;
        Ok(NodeOutcome::Completed {
            output: result.output,
            state_patch: None,
        })
    }
}

pub struct CompensationNode {
    executor: ActivityNode,
}

impl CompensationNode {
    pub fn new(executor: Arc<dyn NodeExecutor>) -> Self {
        Self {
            executor: ActivityNode::new(executor),
        }
    }
}

#[async_trait]
impl NodeExecutor for CompensationNode {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.executor.execute(node, context).await
    }
}

#[async_trait]
impl NodeExecutor for HumanTaskNode {
    async fn execute(
        &self,
        node: &NodeSpec,
        _context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let task_id = match &node.config {
            OrchestrationValue::Map(map) => match map.get("task_id") {
                Some(OrchestrationValue::Text(value)) => value.clone(),
                _ => self.task_id.clone(),
            },
            _ => self.task_id.clone(),
        };
        Ok(NodeOutcome::Waiting(WaitHandle {
            key: task_id,
            reason: "human task approval required".into(),
        }))
    }
}

pub struct WorkflowRuntime {
    definition: Arc<WorkflowDefinition>,
    runtime: InlineRuntime,
}

impl WorkflowRuntime {
    pub fn new(
        definition: WorkflowDefinition,
        registry: NodeRegistry,
    ) -> Result<Self, RuntimeError> {
        definition
            .validate()
            .map_err(|error| RuntimeError::NodeFailed {
                node: definition.id.clone(),
                message: error.to_string(),
            })?;
        Ok(Self {
            runtime: InlineRuntime::new(
                "workflow",
                definition.id.clone(),
                definition.flow.clone(),
                registry,
            )?,
            definition: Arc::new(definition),
        })
    }

    pub fn definition(&self) -> &WorkflowDefinition {
        &self.definition
    }
    pub async fn run(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
    ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError> {
        self.runtime.run(run_id, input).await
    }
}

pub fn workflow_registry(activity: Arc<dyn NodeExecutor>) -> NodeRegistry {
    NodeRegistry::default()
        .with_executor(ACTIVITY, Arc::new(ActivityNode::new(activity.clone())))
        .with_executor(TIMER, Arc::new(TimerNode))
        .with_executor(
            WAIT_EVENT,
            Arc::new(WaitEventNode {
                event_type: "event".into(),
                correlation_key: "default".into(),
            }),
        )
        .with_executor(
            HUMAN_TASK,
            Arc::new(HumanTaskNode {
                task_id: "task".into(),
            }),
        )
        .with_executor(COMPENSATION, Arc::new(CompensationNode::new(activity)))
}

/// Builds the standard workflow registry and binds a child workflow as a
/// first-class `workflow.subflow` node. The child runtime can share the same
/// registry or use a dedicated runtime chosen by the application.
pub fn workflow_registry_with_subflow(
    activity: Arc<dyn NodeExecutor>,
    subflow: Arc<WorkflowRuntime>,
) -> NodeRegistry {
    workflow_registry(activity).with_executor(SUBFLOW, Arc::new(SubflowNode::new(subflow)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{
        ExecutionPolicies, ExecutionProfile, FlowDefinition, SchemaDescriptor, SchemaKind,
        SchemaSource, TransitionSpec,
    };
    use std::collections::BTreeMap;

    struct Identity;
    #[async_trait]
    impl NodeExecutor for Identity {
        async fn execute(
            &self,
            _node: &NodeSpec,
            context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            Ok(NodeOutcome::Completed {
                output: context.input,
                state_patch: None,
            })
        }
    }

    fn schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn node(id: &str, kind: &str, config: OrchestrationValue) -> NodeSpec {
        NodeSpec {
            id: id.into(),
            kind: kind.into(),
            version: "1".into(),
            input_schema: schema("input"),
            output_schema: schema("output"),
            config,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }
    }

    #[tokio::test]
    async fn timer_workflow_runs_through_application_runtime() {
        let definition = WorkflowDefinition {
            id: "timer-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "timer-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node(
                    "timer",
                    TIMER,
                    OrchestrationValue::Map(BTreeMap::from([(
                        String::from("duration_ms"),
                        OrchestrationValue::Integer(0),
                    )])),
                )],
                transitions: Vec::<TransitionSpec>::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let workflow =
            WorkflowRuntime::new(definition, workflow_registry(Arc::new(Identity))).unwrap();
        let result = workflow
            .run("timer-run", OrchestrationValue::text("ok"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("ok"));
    }

    #[tokio::test]
    async fn wait_event_uses_node_configuration() {
        let wait_node = WaitEventNode {
            event_type: "default".into(),
            correlation_key: "default".into(),
        };
        let context = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "r".into(),
            flow_version: 1,
            tenant_id: "t".into(),
            run_id: "run".into(),
            node_id: "wait".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::Null,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let spec = node(
            "wait",
            WAIT_EVENT,
            OrchestrationValue::Map(BTreeMap::from([
                (
                    String::from("event_type"),
                    OrchestrationValue::text("approved"),
                ),
                (
                    String::from("correlation_key"),
                    OrchestrationValue::text("order-1"),
                ),
            ])),
        );
        let outcome = wait_node.execute(&spec, context).await.unwrap();
        assert!(
            matches!(outcome, NodeOutcome::Waiting(WaitHandle { key, .. }) if key == "order-1")
        );
    }

    #[tokio::test]
    async fn subflow_node_runs_a_child_workflow() {
        let child_definition = WorkflowDefinition {
            id: "child-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "child-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("child", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let child = Arc::new(
            WorkflowRuntime::new(child_definition, workflow_registry(Arc::new(Identity))).unwrap(),
        );
        let parent_definition = WorkflowDefinition {
            id: "parent-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "parent-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("child", SUBFLOW, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let parent = WorkflowRuntime::new(
            parent_definition,
            workflow_registry_with_subflow(Arc::new(Identity), child),
        )
        .unwrap();
        let result = parent
            .run("parent-run", OrchestrationValue::text("nested"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("nested"));
    }
}
