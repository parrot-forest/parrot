//! Workflow nodes and runtime adapter.

#[cfg(test)]
extern crate tokio_orchestration as tokio;

use async_trait::async_trait;
use parrot_orchestration_core::{
    BudgetSnapshot, NodeContext, NodeOutcome, NodeSpec, OrchestrationValue, WaitHandle,
};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStore, DurableRuntime, IdempotencyStore, InlineRuntime,
    NodeError, NodeExecutor, NodeRegistry, RunCheckpoint, RunContextOverrides, RunResult,
    RuntimeError, TimerRecord, TimerStore,
};
use parrot_workflow_core::{
    WorkflowDefinition, ACTIVITY, COMPENSATION, HUMAN_TASK, SUBFLOW, TIMER, WAIT_EVENT,
};
use std::sync::Arc;
use std::time::Duration;
use tokio_orchestration::sync::RwLock;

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

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.executor
            .execute_with_cancel(node, context, cancellation)
            .await
    }
}

#[derive(Clone, Default)]
pub struct TimerNode {
    timer_store: Option<Arc<dyn TimerStore>>,
}

impl TimerNode {
    pub fn with_timer_store(mut self, timer_store: Arc<dyn TimerStore>) -> Self {
        self.timer_store = Some(timer_store);
        self
    }
}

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
        if let Some(timer_store) = &self.timer_store {
            let timer_id = format!("{}:timer:{}", context.run_id, node.id);
            timer_store
                .schedule(TimerRecord {
                    timer_id: timer_id.clone(),
                    run_id: context.run_id,
                    due_unix_ms: now_unix_ms().saturating_add(duration_ms),
                })
                .await
                .map_err(|error| NodeError::Failed(error.to_string()))?;
            return Ok(NodeOutcome::Waiting(WaitHandle {
                key: timer_id,
                reason: "durable timer is waiting for scheduler delivery".into(),
            }));
        }
        tokio_orchestration::time::sleep(Duration::from_millis(duration_ms)).await;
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
        let child_run_id = format!("{}/subflow/{}", context.run_id, context.node_id);
        let result = self
            .runtime
            .run(child_run_id, context.input)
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

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.executor
            .execute_with_cancel(node, context, cancellation)
            .await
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

/// Versioned workflow lookup used by long-running callers. A caller chooses
/// the version at run admission, so a later deployment cannot silently change
/// the graph for an existing run.
#[derive(Clone, Default)]
pub struct WorkflowVersionRegistry {
    versions: Arc<RwLock<std::collections::BTreeMap<u64, Arc<WorkflowRuntime>>>>,
    migrations: WorkflowMigrationMap,
}

type WorkflowMigrationMap =
    Arc<RwLock<std::collections::BTreeMap<(u64, u64), Arc<dyn WorkflowCheckpointMigration>>>>;

/// Synchronous checkpoint migration boundary for a deployed workflow version.
/// Implementations must preserve the run identity and return a checkpoint
/// whose `flow_version` equals `to_version`.
pub trait WorkflowCheckpointMigration: Send + Sync {
    fn source_version(&self) -> u64;
    fn target_version(&self) -> u64;
    fn migrate(&self, checkpoint: RunCheckpoint) -> Result<RunCheckpoint, String>;
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkflowMigrationError {
    #[error("workflow migration path from version {from} to {to} is not registered")]
    MissingPath { from: u64, to: u64 },
    #[error("workflow migration {from}->{to} returned version {actual}")]
    VersionMismatch { from: u64, to: u64, actual: u64 },
    #[error("workflow migration {from}->{to} failed: {reason}")]
    Failed { from: u64, to: u64, reason: String },
}

impl WorkflowVersionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, workflow: Arc<WorkflowRuntime>) -> Result<(), RuntimeError> {
        let version = workflow.definition().version;
        let mut versions = self.versions.write().await;
        if versions.insert(version, workflow).is_some() {
            return Err(RuntimeError::NodeFailed {
                node: format!("workflow-version-{version}"),
                message: "workflow version already registered".into(),
            });
        }
        Ok(())
    }

    pub async fn get(&self, version: u64) -> Option<Arc<WorkflowRuntime>> {
        self.versions.read().await.get(&version).cloned()
    }

    pub async fn register_migration(
        &self,
        migration: Arc<dyn WorkflowCheckpointMigration>,
    ) -> Result<(), WorkflowMigrationError> {
        let from = migration.source_version();
        let to = migration.target_version();
        if from == 0 || to == 0 || from == to {
            return Err(WorkflowMigrationError::Failed {
                from,
                to,
                reason: "migration versions must be non-zero and different".into(),
            });
        }
        let mut migrations = self.migrations.write().await;
        if migrations.insert((from, to), migration).is_some() {
            return Err(WorkflowMigrationError::Failed {
                from,
                to,
                reason: "migration already registered".into(),
            });
        }
        Ok(())
    }

    /// Migrates a checkpoint through the shortest registered version path.
    /// The breadth-first search uses the ordered map key, so path selection is
    /// deterministic when several migrations are available.
    pub async fn migrate_checkpoint(
        &self,
        checkpoint: RunCheckpoint,
        target_version: u64,
    ) -> Result<RunCheckpoint, WorkflowMigrationError> {
        let source_version = checkpoint.flow_version;
        if source_version == target_version {
            return Ok(checkpoint);
        }
        let migrations = self.migrations.read().await;
        let mut queue = std::collections::VecDeque::from([source_version]);
        let mut previous = std::collections::BTreeMap::<u64, (u64, (u64, u64))>::new();
        while let Some(version) = queue.pop_front() {
            for &(from, to) in migrations.keys().filter(|(from, _)| *from == version) {
                if previous.contains_key(&to) || to == source_version {
                    continue;
                }
                previous.insert(to, (version, (from, to)));
                if to == target_version {
                    break;
                }
                queue.push_back(to);
            }
            if previous.contains_key(&target_version) {
                break;
            }
        }
        if !previous.contains_key(&target_version) {
            return Err(WorkflowMigrationError::MissingPath {
                from: source_version,
                to: target_version,
            });
        }
        let mut path = Vec::new();
        let mut cursor = target_version;
        while cursor != source_version {
            let (previous_version, edge) = previous[&cursor];
            path.push(edge);
            cursor = previous_version;
        }
        path.reverse();
        let mut migrated = checkpoint;
        for (from, to) in path {
            let migration = migrations
                .get(&(from, to))
                .expect("migration path was built from the registry");
            migrated = migration
                .migrate(migrated)
                .map_err(|reason| WorkflowMigrationError::Failed { from, to, reason })?;
            if migrated.flow_version != to {
                return Err(WorkflowMigrationError::VersionMismatch {
                    from,
                    to,
                    actual: migrated.flow_version,
                });
            }
        }
        Ok(migrated)
    }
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

    pub async fn run_durable<S, I>(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        checkpoints: Arc<S>,
        idempotency: Arc<I>,
    ) -> Result<RunResult, RuntimeError>
    where
        S: CheckpointStore + 'static,
        I: IdempotencyStore + 'static,
    {
        DurableRuntime::new(self.runtime.clone(), checkpoints, idempotency)
            .run(idempotency_key, run_id, input)
            .await
    }

    pub async fn resolve_durable<S, I>(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        operation_id: impl Into<String>,
        output: OrchestrationValue,
        checkpoints: Arc<S>,
        idempotency: Arc<I>,
    ) -> Result<RunResult, RuntimeError>
    where
        S: CheckpointStore + 'static,
        I: IdempotencyStore + 'static,
    {
        DurableRuntime::new(self.runtime.clone(), checkpoints, idempotency)
            .resolve(idempotency_key, run_id, operation_id, output)
            .await
    }

    pub async fn run(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
    ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError> {
        self.runtime.run(run_id, input).await
    }

    /// Runs a workflow with host context and an explicit bounded budget. This
    /// is the application-level entry point used when a workflow invokes an
    /// AgentActivity or another child application.
    pub async fn run_with_cancel_and_context(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
    ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError> {
        self.runtime
            .run_with_cancel_and_budget_context(run_id, input, cancellation, false, budget, context)
            .await
    }
}

pub fn workflow_registry(activity: Arc<dyn NodeExecutor>) -> NodeRegistry {
    NodeRegistry::default()
        .with_executor(ACTIVITY, Arc::new(ActivityNode::new(activity.clone())))
        .with_executor(TIMER, Arc::new(TimerNode::default()))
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

pub fn workflow_registry_with_timer_store(
    activity: Arc<dyn NodeExecutor>,
    timer_store: Arc<dyn TimerStore>,
) -> NodeRegistry {
    workflow_registry(activity).with_executor(
        TIMER,
        Arc::new(TimerNode::default().with_timer_store(timer_store)),
    )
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

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{
        ExecutionPolicies, ExecutionProfile, FlowDefinition, SchemaDescriptor, SchemaKind,
        SchemaSource, TransitionSpec,
    };
    use parrot_orchestration_runtime::{
        CheckpointStatus, MemoryCheckpointStore, MemoryIdempotencyStore, MemoryTimerStore,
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

    #[tokio_orchestration::test]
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

    #[tokio_orchestration::test]
    async fn durable_timer_uses_timer_store_and_resumes_after_delivery() {
        let timer_store = Arc::new(MemoryTimerStore::default());
        let definition = WorkflowDefinition {
            id: "durable-timer-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "durable-timer-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node(
                    "timer",
                    TIMER,
                    OrchestrationValue::Map(BTreeMap::from([(
                        String::from("duration_ms"),
                        OrchestrationValue::Integer(10),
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
        let workflow = WorkflowRuntime::new(
            definition,
            workflow_registry_with_timer_store(Arc::new(Identity), timer_store.clone()),
        )
        .unwrap();
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        let idempotency = Arc::new(MemoryIdempotencyStore::default());
        let waiting = workflow
            .run_durable(
                "durable-timer-key",
                "durable-timer-run",
                OrchestrationValue::text("before"),
                checkpoints.clone(),
                idempotency.clone(),
            )
            .await;
        assert!(matches!(waiting, Err(RuntimeError::Waiting { .. })));
        let due = timer_store
            .due(u64::MAX)
            .await
            .expect("timer delivery should succeed");
        assert_eq!(due.len(), 1);
        let result = workflow
            .resolve_durable(
                "durable-timer-resolution",
                "durable-timer-run",
                due[0].timer_id.clone(),
                OrchestrationValue::text("after"),
                checkpoints,
                idempotency,
            )
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("after"));
    }

    #[tokio_orchestration::test]
    async fn workflow_versions_are_selected_explicitly() {
        let definition = WorkflowDefinition {
            id: "versioned-flow".into(),
            version: 2,
            flow: FlowDefinition {
                id: "versioned-flow".into(),
                version: 2,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("activity", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let workflow = Arc::new(
            WorkflowRuntime::new(definition, workflow_registry(Arc::new(Identity))).unwrap(),
        );
        let registry = WorkflowVersionRegistry::default();
        registry.register(workflow.clone()).await.unwrap();
        assert_eq!(registry.get(2).await.unwrap().definition().version, 2);
        assert!(registry.get(1).await.is_none());
    }

    struct BumpVersion;

    impl WorkflowCheckpointMigration for BumpVersion {
        fn source_version(&self) -> u64 {
            1
        }

        fn target_version(&self) -> u64 {
            2
        }

        fn migrate(&self, mut checkpoint: RunCheckpoint) -> Result<RunCheckpoint, String> {
            checkpoint.flow_version = 2;
            checkpoint.state.version = checkpoint.state.version.saturating_add(1);
            Ok(checkpoint)
        }
    }

    #[tokio_orchestration::test]
    async fn workflow_checkpoint_migration_requires_registered_path() {
        let registry = WorkflowVersionRegistry::default();
        let checkpoint = RunCheckpoint {
            run_id: "migration-run".into(),
            flow_id: "versioned-flow".into(),
            flow_version: 1,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::text("value")),
            output: None,
            steps: 3,
            completed: false,
            input: Some(OrchestrationValue::text("value")),
            pending: BTreeMap::new(),
            completed_nodes: std::collections::BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        };
        assert!(matches!(
            registry.migrate_checkpoint(checkpoint.clone(), 2).await,
            Err(WorkflowMigrationError::MissingPath { from: 1, to: 2 })
        ));
        registry
            .register_migration(Arc::new(BumpVersion))
            .await
            .unwrap();
        let migrated = registry.migrate_checkpoint(checkpoint, 2).await.unwrap();
        assert_eq!(migrated.flow_version, 2);
        assert_eq!(migrated.state.version, 1);
    }

    #[tokio_orchestration::test]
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

    #[tokio_orchestration::test]
    async fn activity_compensation_and_human_task_keep_explicit_node_semantics() {
        let context = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "r".into(),
            flow_version: 1,
            tenant_id: "t".into(),
            run_id: "run".into(),
            node_id: "node".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::text("payload"),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let spec = node("activity", ACTIVITY, OrchestrationValue::Null);
        let activity = ActivityNode::new(Arc::new(Identity));
        assert!(matches!(
            activity.execute(&spec, context.clone()).await.unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("payload")
        ));

        let compensation = CompensationNode::new(Arc::new(Identity));
        assert!(matches!(
            compensation.execute(&node("comp", COMPENSATION, OrchestrationValue::Null), context.clone()).await.unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("payload")
        ));

        let human = HumanTaskNode {
            task_id: "fallback-task".into(),
        };
        let outcome = human
            .execute(
                &node(
                    "approval",
                    HUMAN_TASK,
                    OrchestrationValue::Map(BTreeMap::from([(
                        String::from("task_id"),
                        OrchestrationValue::text("approve-order-1"),
                    )])),
                ),
                context,
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Waiting(WaitHandle { key, .. }) if key == "approve-order-1"
        ));
    }

    #[tokio_orchestration::test]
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
