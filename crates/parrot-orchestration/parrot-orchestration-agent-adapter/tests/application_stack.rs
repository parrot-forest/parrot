use async_trait::async_trait;
use parrot_agent_core::{
    AgentSchema, AgentValue, CanonicalSchema, NodeDefinition as AgentNodeDefinition,
    NodeKind as AgentNodeKind, SchemaCompatibility, SchemaSource as AgentSchemaSource,
};
use parrot_agent_runtime::{
    GraphRunner, NodeContext as AgentNodeContext, NodeExecutor as AgentNodeExecutor, NodeResult,
};
use parrot_decision_core::{Predicate, Rule, RuleSet};
use parrot_decision_runtime::DecisionNodeExecutor;
use parrot_orchestration_agent_adapter::AgentActivity;
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, ExecutionPolicies, ExecutionProfile, FlowDefinition, Metadata,
    NodeSpec, OrchestrationValue, SchemaDescriptor, SchemaKind, SchemaSource, TraceContext,
    TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{CancellationHandle, RunContextOverrides, RuntimeError};
use parrot_workflow_core::{WorkflowDefinition, ACTIVITY};
use parrot_workflow_runtime::{workflow_registry, WorkflowRuntime};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn orchestration_schema(id: &str) -> SchemaDescriptor {
    SchemaDescriptor {
        id: id.into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    }
}

fn agent_schema(id: &str) -> AgentSchema {
    AgentSchema {
        schema_id: id.into(),
        version: 1,
        source: AgentSchemaSource::SchemeDatum(b"(any)".to_vec()),
        canonical: CanonicalSchema::Any,
        json_projection: None,
        compatibility: SchemaCompatibility::Exact,
    }
}

fn agent_graph() -> parrot_agent_core::GraphDefinition {
    parrot_agent_core::GraphDefinition {
        id: "child-agent".into(),
        version: 1,
        input_schema: agent_schema("agent-input"),
        state_schema: agent_schema("agent-state"),
        output_schema: agent_schema("agent-output"),
        nodes: vec![AgentNodeDefinition {
            id: "agent-node".into(),
            kind: AgentNodeKind::Rust,
            input_schema: agent_schema("node-input"),
            output_schema: agent_schema("node-output"),
            state_reads: Vec::new(),
            state_writes: Vec::new(),
            timeout_ms: None,
            metadata: Default::default(),
        }],
        edges: Vec::new(),
        budgets: parrot_agent_core::GraphBudget {
            max_steps: 10,
            max_wall_time_ms: 5_000,
            max_input_bytes: 1_024 * 1_024,
        },
        metadata: Default::default(),
    }
}

fn workflow_node(id: &str, kind: &str) -> NodeSpec {
    NodeSpec {
        id: id.into(),
        kind: kind.into(),
        version: "1".into(),
        input_schema: orchestration_schema("node-input"),
        output_schema: orchestration_schema("node-output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: CapabilitySet::default(),
        metadata: BTreeMap::new(),
    }
}

fn workflow_definition(
    nodes: Vec<NodeSpec>,
    transitions: Vec<TransitionSpec>,
) -> WorkflowDefinition {
    WorkflowDefinition {
        id: "application-stack".into(),
        version: 1,
        flow: FlowDefinition {
            id: "application-stack".into(),
            version: 1,
            input_schema: orchestration_schema("input"),
            state_schema: orchestration_schema("state"),
            output_schema: orchestration_schema("output"),
            nodes,
            transitions,
            policies: ExecutionPolicies {
                max_steps: 10,
                max_wall_time_ms: 5_000,
                allow_cycles: false,
            },
        },
        activities: Vec::new(),
        timers: Vec::new(),
        wait_events: Vec::new(),
        human_tasks: Vec::new(),
        compensation: BTreeMap::new(),
    }
}

struct TransformAgent {
    seen: Arc<Mutex<Option<AgentNodeContext>>>,
}

#[async_trait]
impl AgentNodeExecutor for TransformAgent {
    async fn execute(
        &self,
        _node: &AgentNodeDefinition,
        context: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        *self.seen.lock().expect("capture lock") = Some(context.clone());
        Ok(NodeResult {
            output: AgentValue::Map(BTreeMap::from([(
                "decision".into(),
                AgentValue::Text("approve".into()),
            )])),
            events: Vec::new(),
        })
    }
}

struct SlowAgent {
    delay: Duration,
}

#[async_trait]
impl AgentNodeExecutor for SlowAgent {
    async fn execute(
        &self,
        _node: &AgentNodeDefinition,
        context: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        tokio::time::sleep(self.delay).await;
        Ok(NodeResult {
            output: context.state.value,
            events: Vec::new(),
        })
    }
}

fn child_runner(executor: Arc<dyn AgentNodeExecutor>) -> Arc<GraphRunner> {
    Arc::new(
        GraphRunner::new(agent_graph())
            .expect("valid child agent graph")
            .with_executor("agent-node", executor),
    )
}

fn decision_executor() -> Arc<DecisionNodeExecutor> {
    Arc::new(
        DecisionNodeExecutor::new(RuleSet {
            id: "approval-policy".into(),
            version: "v1".into(),
            input_schema: orchestration_schema("decision-input"),
            output_schema: orchestration_schema("decision-output"),
            rules: vec![Rule {
                id: "approve".into(),
                priority: 10,
                predicate: Predicate::Equals {
                    path: "decision".into(),
                    value: OrchestrationValue::text("approve"),
                },
                output: OrchestrationValue::text("approved"),
            }],
            default_output: OrchestrationValue::text("rejected"),
        })
        .expect("valid decision policy"),
    )
}

#[tokio::test]
async fn workflow_agent_activity_and_decision_share_context() {
    let seen = Arc::new(Mutex::new(None));
    let activity = Arc::new(AgentActivity::new(child_runner(Arc::new(TransformAgent {
        seen: seen.clone(),
    }))));
    let mut activity_node = workflow_node("agent", ACTIVITY);
    activity_node.metadata.insert(
        "activity.source".into(),
        OrchestrationValue::text("workflow"),
    );
    let mut decision_node = workflow_node("decision", "decision");
    decision_node.metadata = BTreeMap::new();
    let workflow = WorkflowRuntime::new(
        workflow_definition(
            vec![activity_node, decision_node],
            vec![TransitionSpec {
                from: "agent".into(),
                to: "decision".into(),
                condition: TransitionCondition::Always,
            }],
        ),
        workflow_registry(activity).with_executor("decision", decision_executor()),
    )
    .expect("valid application stack");

    let mut metadata = Metadata::new();
    metadata.insert("request.kind".into(), OrchestrationValue::text("order"));
    let result = workflow
        .run_with_cancel_and_context(
            "stack-run",
            OrchestrationValue::text("input"),
            &CancellationHandle::new(),
            BudgetSnapshot::new(10, 5_000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                trace: TraceContext {
                    trace_id: "trace-a".into(),
                    span_id: "workflow-span".into(),
                    parent_span_id: Some("root-span".into()),
                },
                deadline_unix_ms: None,
                metadata,
            },
        )
        .await
        .expect("workflow should complete");
    assert_eq!(result.output, OrchestrationValue::text("approved"));

    let context = seen
        .lock()
        .expect("capture lock")
        .clone()
        .expect("agent node should receive context");
    assert_eq!(context.trace.trace_id, "trace-a");
    assert_eq!(
        context.trace.parent_span_id.as_deref(),
        Some("stack-run:step:1")
    );
    assert_eq!(
        context.metadata.get("parrot.tenant_id"),
        Some(&AgentValue::Text("tenant-a".into()))
    );
    assert_eq!(
        context.metadata.get("request.kind"),
        Some(&AgentValue::Text("order".into()))
    );
    assert_eq!(
        context.metadata.get("activity.source"),
        Some(&AgentValue::Text("workflow".into()))
    );
}

#[tokio::test]
async fn cancelling_workflow_cancels_agent_activity() {
    let activity = Arc::new(AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_secs(5),
    }))));
    let workflow = WorkflowRuntime::new(
        workflow_definition(vec![workflow_node("agent", ACTIVITY)], Vec::new()),
        workflow_registry(activity),
    )
    .expect("valid cancellation workflow");
    let cancellation = CancellationHandle::new();
    let task = tokio::spawn({
        let cancellation = cancellation.clone();
        async move {
            workflow
                .run_with_cancel_and_context(
                    "cancel-run",
                    OrchestrationValue::text("input"),
                    &cancellation,
                    BudgetSnapshot::new(10, 5_000),
                    RunContextOverrides {
                        tenant_id: "tenant-a".into(),
                        trace: TraceContext::default(),
                        deadline_unix_ms: None,
                        metadata: BTreeMap::new(),
                    },
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancellation.cancel();
    assert!(matches!(
        task.await.expect("join"),
        Err(RuntimeError::Cancelled(_))
    ));
}

#[tokio::test]
async fn agent_activity_can_pause_resume_and_observe_child_run() {
    let activity = Arc::new(AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_millis(100),
    }))));
    let workflow = WorkflowRuntime::new(
        workflow_definition(vec![workflow_node("agent", ACTIVITY)], Vec::new()),
        workflow_registry(activity.clone()),
    )
    .expect("valid pause workflow");
    let task = tokio::spawn(async move {
        workflow
            .run_with_cancel_and_context(
                "pause-run",
                OrchestrationValue::text("input"),
                &CancellationHandle::new(),
                BudgetSnapshot::new(10, 5_000),
                RunContextOverrides {
                    tenant_id: "tenant-a".into(),
                    trace: TraceContext::default(),
                    deadline_unix_ms: None,
                    metadata: BTreeMap::new(),
                },
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    activity.pause("pause-run", "operator review").unwrap();
    assert_eq!(
        activity.inspect("pause-run").unwrap().status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Paused
    );
    activity.resume("pause-run").unwrap();
    assert_eq!(
        activity.inspect("pause-run").unwrap().status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Running
    );
    let result = task.await.expect("join").expect("resumed workflow");
    assert_eq!(result.output, OrchestrationValue::text("input"));
    assert_eq!(
        activity.inspect("pause-run").unwrap().status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Completed
    );
}
