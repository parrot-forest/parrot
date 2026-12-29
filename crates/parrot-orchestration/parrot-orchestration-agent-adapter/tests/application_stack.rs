use async_trait::async_trait;
use parrot_agent_core::{
    AgentSchema, AgentValue, CanonicalSchema, MediaError, MediaReader, MediaRef, MediaStore,
    NodeDefinition as AgentNodeDefinition, NodeKind as AgentNodeKind, SchemaCompatibility,
    SchemaSource as AgentSchemaSource,
};
use parrot_agent_durable::{
    ChildRunRecord, ChildRunStatus, ChildRunStore, MemoryStore, StoreError,
};
use parrot_agent_runtime::{
    GraphRunner, NodeContext as AgentNodeContext, NodeExecutor as AgentNodeExecutor, NodeResult,
};
use parrot_decision_core::{Predicate, Rule, RuleSet};
use parrot_decision_runtime::DecisionNodeExecutor;
use parrot_orchestration_agent_adapter::{AgentActivity, AgentActivityReconciliation};
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, ExecutionPolicies, ExecutionProfile, FlowDefinition, Metadata,
    NodeContext, NodeSpec, OrchestrationValue, RunState, SchemaDescriptor, SchemaKind,
    SchemaSource, TraceContext, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{
    CancellationHandle, NodeExecutor, RunContextOverrides, RuntimeError,
};
use parrot_workflow_core::{WorkflowDefinition, ACTIVITY};
use parrot_workflow_runtime::{workflow_registry, WorkflowRuntime};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "application_stack/agent_receipt.rs"]
mod agent_receipt;
#[cfg(feature = "postgres")]
#[path = "application_stack/postgres.rs"]
mod postgres;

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
        subflows: Vec::new(),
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

struct NonFiniteOutputAgent;

#[async_trait]
impl AgentNodeExecutor for NonFiniteOutputAgent {
    async fn execute(
        &self,
        _node: &AgentNodeDefinition,
        _context: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        Ok(NodeResult {
            output: AgentValue::Float(f64::NAN),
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

#[derive(Clone)]
struct TerminalCasFailureStore<S = MemoryStore> {
    inner: S,
}

#[async_trait]
impl<S: ChildRunStore> ChildRunStore for TerminalCasFailureStore<S> {
    async fn admit_journaled(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<parrot_agent_durable::ChildRunAdmission, StoreError> {
        self.inner.admit_journaled(record, binding).await
    }
    async fn requires_journal(&self, id: &str) -> Result<bool, StoreError> {
        self.inner.requires_journal(id).await
    }
    async fn admit_bound(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<parrot_agent_durable::ChildRunAdmission, StoreError> {
        self.inner.admit_bound(record, binding).await
    }
    async fn admit(&self, record: ChildRunRecord) -> Result<ChildRunRecord, StoreError> {
        self.inner.admit(record).await
    }

    async fn update(&self, record: ChildRunRecord) -> Result<(), StoreError> {
        self.inner.update(record).await
    }

    async fn get(&self, child_run_id: &str) -> Result<Option<ChildRunRecord>, StoreError> {
        self.inner.get(child_run_id).await
    }

    async fn revision(&self, child_run_id: &str) -> Result<u64, StoreError> {
        self.inner.revision(child_run_id).await
    }

    async fn update_if_revision(
        &self,
        _record: ChildRunRecord,
        _expected_revision: u64,
    ) -> Result<u64, StoreError> {
        Err(StoreError::Failure("injected terminal CAS failure".into()))
    }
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
async fn agent_usage_is_scoped_and_settled_in_parent_checkpoint() {
    use parrot_agent_runtime::RunUsage;
    use parrot_orchestration_runtime::{CheckpointStore, MemoryCheckpointStore};
    struct Charge;
    #[async_trait]
    impl AgentNodeExecutor for Charge {
        async fn execute(
            &self,
            _: &AgentNodeDefinition,
            ctx: AgentNodeContext,
        ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
            for _ in 0..2 {
                RunUsage::charge(parrot_agent_core::UsageTotals {
                    calls: 1,
                    bytes: 8,
                    cost_micros: 50,
                    ..Default::default()
                })
                .map_err(|e| parrot_agent_runtime::RuntimeError::Node {
                    node: "agent-node".into(),
                    reason: e.to_string(),
                })?;
            }
            Ok(NodeResult {
                output: ctx.state.value,
                events: Vec::new(),
            })
        }
    }
    let activity = Arc::new(AgentActivity::new(child_runner(Arc::new(Charge))));
    let wf = WorkflowRuntime::new(
        workflow_definition(vec![workflow_node("agent", ACTIVITY)], vec![]),
        workflow_registry(activity),
    )
    .unwrap();
    let execute = |id: &'static str, calls: u32| {
        let wf = &wf;
        async move {
            let store = Arc::new(MemoryCheckpointStore::default());
            let result = wf
                .run_with_cancel_and_budget_context_and_checkpoint(
                    id,
                    OrchestrationValue::text("input"),
                    &CancellationHandle::new(),
                    BudgetSnapshot {
                        max_external_calls: calls,
                        max_bytes: 100,
                        max_cost_micros: 500,
                        ..BudgetSnapshot::new(10, 5000)
                    },
                    RunContextOverrides::default(),
                    store.clone(),
                )
                .await;
            let b = store
                .load(id)
                .await
                .unwrap()
                .unwrap()
                .admission
                .unwrap()
                .budget;
            if result.is_ok() {
                assert_eq!(b.consumed_steps, 2, "Agent node plus its parent activity");
            }
            (
                result.is_ok(),
                b.consumed_external_calls,
                b.consumed_bytes,
                b.consumed_cost_micros,
            )
        }
    };
    let (a, b) = tokio::join!(execute("low", 1), execute("high", 4));
    assert_eq!(a, (false, 1, 100, 500));
    assert_eq!(b, (true, 2, 16, 100));
    assert!(RunUsage::current().is_none());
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
                capabilities: None,
                fencing_token: 0,
                initial_state: None,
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
async fn agent_activity_expired_parent_deadline_is_unknown_before_child_admission() {
    let activity = AgentActivity::new(child_runner(Arc::new(TransformAgent {
        seen: Arc::new(Mutex::new(None)),
    })));
    let node = workflow_node("agent", ACTIVITY);
    let context = NodeContext {
        application_id: "workflow".into(),
        runtime_id: "runtime".into(),
        flow_version: 1,
        tenant_id: "tenant-a".into(),
        run_id: "run-deadline".into(),
        node_id: "agent".into(),
        step_id: "step-1".into(),
        attempt: 1,
        input: OrchestrationValue::text("input"),
        state: RunState::new(OrchestrationValue::Null),
        metadata: Metadata::new(),
        capabilities: CapabilitySet::default(),
        budget: BudgetSnapshot::new(10, 5_000),
        trace: TraceContext::default(),
        deadline_unix_ms: Some(0),
    };
    let outcome = activity
        .execute(&node, context)
        .await
        .expect("expired deadline should produce an Unknown checkpoint");
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown {
            operation_id,
            reason
        } if operation_id == "run-deadline:step-1"
            && reason.contains("deadline")
    ));
}

#[tokio::test]
async fn stalled_media_authorization_obeys_cancellation_and_parent_deadline() {
    struct Stalled(tokio::sync::Notify);
    #[async_trait]
    impl MediaStore for Stalled {
        async fn put(&self, _: &str, _: Vec<u8>) -> Result<MediaRef, MediaError> {
            unreachable!()
        }
        async fn open(&self, _: &MediaRef) -> Result<MediaReader, MediaError> {
            unreachable!()
        }
        async fn delete(&self, _: &MediaRef) -> Result<(), MediaError> {
            unreachable!()
        }
        async fn authorize_uri(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &BTreeMap<String, String>,
        ) -> Result<MediaRef, MediaError> {
            self.0.notify_one();
            std::future::pending().await
        }
    }
    let media = Arc::new(Stalled(tokio::sync::Notify::new()));
    let child_store = Arc::new(MemoryStore::default());
    let seen = Arc::new(Mutex::new(None));
    let activity = AgentActivity::new(child_runner(Arc::new(TransformAgent {
        seen: seen.clone(),
    })))
    .with_media_store(media.clone())
    .with_child_run_store(child_store.clone());
    let node = workflow_node("agent", ACTIVITY);
    for cancel in [true, false] {
        let cancellation = CancellationHandle::new();
        let ctx = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "tenant-a".into(),
            run_id: "blocked".into(),
            node_id: "agent".into(),
            step_id: "step-1".into(),
            attempt: 1,
            input: OrchestrationValue::Media(parrot_orchestration_core::MediaValue {
                media_type: "image/png".into(),
                uri: Some("media://item".into()),
                bytes: None,
                reference: None,
                metadata: Default::default(),
            }),
            state: RunState::new(OrchestrationValue::Null),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(10, 5_000),
            trace: TraceContext::default(),
            deadline_unix_ms: (!cancel).then(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
                    + 100
            }),
        };
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            let mut execution = activity.execute_with_cancel(&node, ctx, &cancellation);
            tokio::select! {
                _ = media.0.notified() => {}
                early = &mut execution => panic!("authorization never started: {early:?}"),
            }
            if cancel {
                cancellation.cancel();
            }
            execution.await
        })
        .await
        .unwrap();
        if cancel {
            assert!(matches!(
                result,
                Err(parrot_orchestration_runtime::NodeError::Cancelled)
            ));
        } else {
            assert!(
                matches!(result, Ok(parrot_orchestration_core::NodeOutcome::Unknown { operation_id, .. })
                if operation_id == "blocked:step-1")
            );
        }
        assert!(seen.lock().unwrap().is_none());
        assert!(child_store
            .get("blocked/agent/agent/step-1")
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn agent_activity_pre_cancelled_request_does_not_admit_or_start_child() {
    let child_store = Arc::new(MemoryStore::default());
    let seen = Arc::new(Mutex::new(None));
    let activity = AgentActivity::new(child_runner(Arc::new(TransformAgent {
        seen: seen.clone(),
    })))
    .with_child_run_store(child_store.clone());
    let cancellation = CancellationHandle::new();
    cancellation.cancel();

    let result = activity
        .execute_with_cancel(
            &workflow_node("agent", ACTIVITY),
            NodeContext {
                application_id: "workflow".into(),
                runtime_id: "runtime".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "pre-cancelled-run".into(),
                node_id: "agent".into(),
                step_id: "step-1".into(),
                attempt: 1,
                input: OrchestrationValue::text("input"),
                state: RunState::new(OrchestrationValue::Null),
                metadata: Metadata::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 5_000),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
            },
            &cancellation,
        )
        .await;

    assert!(matches!(
        result,
        Err(parrot_orchestration_runtime::NodeError::Cancelled)
    ));
    assert!(seen.lock().expect("capture lock").is_none());
    assert!(child_store
        .get("pre-cancelled-run/agent/agent/step-1")
        .await
        .expect("child lookup")
        .is_none());
}

#[tokio::test]
async fn agent_activity_rechecks_deadline_after_slow_media_policy() {
    let seen = Arc::new(Mutex::new(None));
    let activity = AgentActivity::new(child_runner(Arc::new(TransformAgent {
        seen: seen.clone(),
    })))
    .with_media_uri_policy(|_, _| {
        std::thread::sleep(Duration::from_millis(25));
        true
    });
    let node = workflow_node("agent", ACTIVITY);
    let context = NodeContext {
        application_id: "workflow".into(),
        runtime_id: "runtime".into(),
        flow_version: 1,
        tenant_id: "tenant-a".into(),
        run_id: "slow-admission".into(),
        node_id: "agent".into(),
        step_id: "step-1".into(),
        attempt: 1,
        input: OrchestrationValue::Media(parrot_orchestration_core::MediaValue {
            media_type: "image/png".into(),
            uri: Some("media://slow".into()),
            bytes: None,
            reference: None,
            metadata: BTreeMap::new(),
        }),
        state: RunState::new(OrchestrationValue::Null),
        metadata: Metadata::new(),
        capabilities: CapabilitySet::default(),
        budget: BudgetSnapshot::new(10, 5_000),
        trace: TraceContext::default(),
        deadline_unix_ms: Some(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 10,
        ),
    };
    let outcome = activity
        .execute(&node, context)
        .await
        .expect("slow admission should become Unknown");
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown { reason, .. }
            if reason.contains("expired during admission")
    ));
    assert!(seen.lock().expect("capture lock").is_none());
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
                        capabilities: None,
                        fencing_token: 0,
                        initial_state: None,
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
async fn control_lookup_never_uses_a_prefix_or_rewrites_terminal_state() {
    let activity = AgentActivity::new(child_runner(Arc::new(TransformAgent {
        seen: Default::default(),
    })));
    let node = workflow_node("agent", ACTIVITY);
    let mut ctx = agent_receipt::context("shop");
    ctx.run_id = "order:child".into();
    activity.execute(&node, ctx).await.unwrap();
    let before = activity.inspect("order:child").unwrap();
    assert!(activity.inspect("order").is_none());
    assert!(activity.cancel("order", "wrong parent").is_err());
    assert!(activity.pause("order:child", "finished").is_err());
    assert!(activity.resume("order:child").is_err());
    assert!(activity.cancel("order:child", "finished").is_err());
    assert_eq!(activity.inspect("order:child").unwrap(), before);
}

#[tokio::test]
async fn control_lookup_isolates_tenants_and_delimiters_without_duplicate_admission() {
    use parrot_orchestration_agent_adapter::AgentActivityStatus as Status;
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_secs(5),
    })));
    let mut left = agent_receipt::context("shop");
    left.run_id = "parent:branch".into();
    let mut right = left.clone();
    right.run_id = "parent".into();
    right.node_id = "branch:agent".into();
    let mut tenant = left.clone();
    tenant.tenant_id.push('2');
    let left_node = workflow_node(&left.node_id, ACTIVITY);
    let right_node = workflow_node(&right.node_id, ACTIVITY);
    let mut first = activity.execute(&left_node, left.clone());
    let mut second = activity.execute(&right_node, right.clone());
    let mut third = activity.execute(&left_node, tenant.clone());
    tokio::select! {
        biased;
        r = &mut first => panic!("first exited: {r:?}"),
        r = &mut second => panic!("second exited: {r:?}"),
        r = &mut third => panic!("third exited: {r:?}"),
        _ = std::future::ready(()) => (),
    }
    let mut retry = left.clone();
    retry.attempt += 1;
    assert!(activity.execute(&left_node, retry).await.is_err());
    assert!(activity.cancel(&left.run_id, "ambiguous").is_err());
    activity.cancel_step(&tenant, "stop").unwrap();
    activity.pause(&right.run_id, "review").unwrap();
    assert_eq!(
        activity.inspect_step(&left).unwrap().status,
        Status::Running
    );
    assert_eq!(
        activity.inspect_step(&right).unwrap().status,
        Status::Paused
    );
    assert_eq!(
        activity.inspect_step(&tenant).unwrap().status,
        Status::Cancelled
    );
}

#[tokio::test]
async fn control_lookup_rejects_an_ambiguous_parallel_parent() {
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_secs(5),
    })));
    let node = workflow_node("agent", ACTIVITY);
    let left = agent_receipt::context("shop");
    let mut right = left.clone();
    right.step_id = "two".into();
    let mut first = activity.execute(&node, left.clone());
    let mut second = activity.execute(&node, right.clone());
    tokio::select! {
        biased;
        result = &mut first => panic!("left exited: {result:?}"),
        result = &mut second => panic!("right exited: {result:?}"),
        _ = std::future::ready(()) => (),
    }
    assert!(activity.pause("parent", "ambiguous").is_err());
    assert!(activity.cancel("parent", "ambiguous").is_err());
    assert!(activity.inspect("parent").is_none());
    use parrot_orchestration_agent_adapter::AgentActivityStatus as Status;
    activity.pause_step(&left, "review").unwrap();
    assert_eq!(activity.inspect_step(&left).unwrap().status, Status::Paused);
    assert_eq!(
        activity.inspect_step(&right).unwrap().status,
        Status::Running
    );
    for field in 0..5 {
        let mut other = left.clone();
        match field {
            0 => other.tenant_id.push('x'),
            1 => other.application_id.push('x'),
            2 => other.runtime_id.push('x'),
            3 => other.flow_version += 1,
            _ => other.attempt += 1,
        }
        assert!(activity.inspect_step(&other).is_none());
        assert!(activity.cancel_step(&other, "wrong scope").is_err());
    }
    activity.resume_step(&left).unwrap();
    activity.cancel_step(&right, "stop").unwrap();
    assert_eq!(
        activity.inspect_step(&left).unwrap().status,
        Status::Running
    );
    assert_eq!(
        activity.inspect_step(&right).unwrap().status,
        Status::Cancelled
    );
    assert!(activity.resume_step(&right).is_err());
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
                    capabilities: None,
                    fencing_token: 0,
                    initial_state: None,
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

#[tokio::test]
async fn agent_activity_does_not_restart_a_persisted_running_child() {
    let child_store = Arc::new(MemoryStore::default());
    child_store
        .admit(parrot_agent_durable::ChildRunRecord {
            child_run_id: "reconcile-run/agent/agent/step-1".into(),
            parent_run_id: "reconcile-run".into(),
            node_id: "agent".into(),
            step_id: "step-1".into(),
            status: ChildRunStatus::Running,
            error: None,
            result: None,
        })
        .await
        .expect("persist running child");
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_millis(1),
    })))
    .with_child_run_store(child_store.clone());
    let outcome = activity
        .execute(
            &workflow_node("agent", ACTIVITY),
            NodeContext {
                application_id: "workflow".into(),
                runtime_id: "runtime".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "reconcile-run".into(),
                node_id: "agent".into(),
                step_id: "step-1".into(),
                attempt: 1,
                input: OrchestrationValue::text("input"),
                state: RunState::new(OrchestrationValue::Null),
                metadata: Metadata::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 5_000),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
            },
        )
        .await
        .expect("persisted running child should become an Unknown checkpoint");
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, .. }
            if operation_id == "reconcile-run:step-1"
    ));
    assert_eq!(
        activity.inspect("reconcile-run").unwrap().status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Unknown
    );
    assert_eq!(
        child_store
            .get("reconcile-run/agent/agent/step-1")
            .await
            .unwrap()
            .unwrap()
            .status,
        ChildRunStatus::Running
    );
}

#[tokio::test]
async fn remote_agent_completion_reconciles_child_cas_and_replays_output() {
    let child_store = Arc::new(MemoryStore::default());
    let child_id = "remote-reconcile-run/agent/agent/step-1";
    child_store
        .admit(parrot_agent_durable::ChildRunRecord {
            child_run_id: child_id.into(),
            parent_run_id: "remote-reconcile-run".into(),
            node_id: "agent".into(),
            step_id: "step-1".into(),
            status: ChildRunStatus::Running,
            error: None,
            result: None,
        })
        .await
        .expect("persist running child");
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_millis(1),
    })))
    .with_child_run_store(child_store.clone());
    let report = AgentActivityReconciliation::Completed {
        output: AgentValue::Text("remote result".into()),
    };
    let inspection = activity
        .reconcile_child(child_id, report.clone())
        .await
        .expect("remote completion should reconcile");
    assert_eq!(
        inspection.status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Completed
    );
    assert_eq!(child_store.revision(child_id).await.unwrap(), 1);

    let retry = activity
        .reconcile_child(child_id, report)
        .await
        .expect("same terminal report should be idempotent");
    assert_eq!(retry.status, inspection.status);
    assert_eq!(child_store.revision(child_id).await.unwrap(), 1);
    assert!(matches!(
        activity
            .reconcile_child(
                child_id,
                AgentActivityReconciliation::Completed {
                    output: AgentValue::Text("different".into()),
                },
            )
            .await,
        Err(parrot_orchestration_agent_adapter::AgentActivityError::ReconciliationConflict(_))
    ));

    let outcome = activity
        .execute(
            &workflow_node("agent", ACTIVITY),
            NodeContext {
                application_id: "workflow".into(),
                runtime_id: "runtime".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "remote-reconcile-run".into(),
                node_id: "agent".into(),
                step_id: "step-1".into(),
                attempt: 1,
                input: OrchestrationValue::text("input"),
                state: RunState::new(OrchestrationValue::Null),
                metadata: Metadata::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 5_000),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
            },
        )
        .await
        .expect("reconciled child should replay without starting Agent");
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Completed { output, .. }
            if output == OrchestrationValue::text("remote result")
    ));
}

#[tokio::test]
async fn dropped_agent_activity_future_marks_child_run_cancelled_with_revision_cas() {
    let child_store = Arc::new(MemoryStore::default());
    let activity = Arc::new(
        AgentActivity::new(child_runner(Arc::new(SlowAgent {
            delay: Duration::from_secs(5),
        })))
        .with_child_run_store(child_store.clone()),
    );
    let node = workflow_node("agent", ACTIVITY);
    let context = NodeContext {
        application_id: "workflow".into(),
        runtime_id: "runtime".into(),
        flow_version: 1,
        tenant_id: "tenant-a".into(),
        run_id: "drop-run".into(),
        node_id: "agent".into(),
        step_id: "step-1".into(),
        attempt: 1,
        input: OrchestrationValue::text("input"),
        state: RunState::new(OrchestrationValue::Null),
        metadata: Metadata::new(),
        capabilities: CapabilitySet::default(),
        budget: BudgetSnapshot::new(10, 5_000),
        trace: TraceContext::default(),
        deadline_unix_ms: None,
    };
    let task = tokio::spawn({
        let activity = activity.clone();
        async move { activity.execute(&node, context).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    task.abort();
    let _ = task.await;

    let child_id = "drop-run/agent/agent/step-1";
    for _ in 0..20 {
        if let Some(record) = child_store.get(child_id).await.unwrap() {
            if record.status == ChildRunStatus::Cancelled {
                assert_eq!(child_store.revision(child_id).await.unwrap(), 1);
                assert_eq!(
                    activity.inspect("drop-run").unwrap().status,
                    parrot_orchestration_agent_adapter::AgentActivityStatus::Cancelled
                );
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("dropped Activity future did not persist cancellation");
}

#[tokio::test]
async fn terminal_child_cas_failure_returns_unknown_without_restarting_agent() {
    let child_store = Arc::new(TerminalCasFailureStore {
        inner: MemoryStore::default(),
    });
    let seen = Arc::new(Mutex::new(None));
    let activity = AgentActivity::new(child_runner(Arc::new(TransformAgent {
        seen: seen.clone(),
    })))
    .with_child_run_store(child_store.clone());
    let node = workflow_node("agent", ACTIVITY);
    let context = NodeContext {
        application_id: "workflow".into(),
        runtime_id: "runtime".into(),
        flow_version: 1,
        tenant_id: "tenant-a".into(),
        run_id: "cas-failure-run".into(),
        node_id: "agent".into(),
        step_id: "step-1".into(),
        attempt: 1,
        input: OrchestrationValue::text("input"),
        state: RunState::new(OrchestrationValue::Null),
        metadata: Metadata::new(),
        capabilities: CapabilitySet::default(),
        budget: BudgetSnapshot::new(10, 5_000),
        trace: TraceContext::default(),
        deadline_unix_ms: None,
    };

    let first = activity.execute(&node, context.clone()).await.unwrap();
    assert!(matches!(
        first,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason }
            if operation_id == "cas-failure-run:step-1"
                && reason.contains("terminal state could not be persisted")
    ));
    assert_eq!(
        activity.inspect("cas-failure-run").unwrap().status,
        parrot_orchestration_agent_adapter::AgentActivityStatus::Unknown
    );
    let child_id = "cas-failure-run/agent/agent/step-1";
    let record = child_store
        .get(child_id)
        .await
        .unwrap()
        .expect("admission remains available for reconciliation");
    assert_eq!(record.status, ChildRunStatus::Running);

    let second = activity.execute(&node, context).await.unwrap();
    assert!(matches!(
        second,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, .. }
            if operation_id == "cas-failure-run:step-1"
    ));
    assert!(seen.lock().expect("capture lock").is_some());
}

#[tokio::test]
async fn invalid_agent_output_marks_child_failed_before_recovery() {
    let child_store = Arc::new(MemoryStore::default());
    let activity = AgentActivity::new(child_runner(Arc::new(NonFiniteOutputAgent)))
        .with_child_run_store(child_store.clone());
    let node = workflow_node("agent", ACTIVITY);
    let context = NodeContext {
        application_id: "workflow".into(),
        runtime_id: "runtime".into(),
        flow_version: 1,
        tenant_id: "tenant-a".into(),
        run_id: "invalid-output-run".into(),
        node_id: "agent".into(),
        step_id: "step-1".into(),
        attempt: 1,
        input: OrchestrationValue::text("input"),
        state: RunState::new(OrchestrationValue::Null),
        metadata: Metadata::new(),
        capabilities: CapabilitySet::default(),
        budget: BudgetSnapshot::new(10, 5_000),
        trace: TraceContext::default(),
        deadline_unix_ms: None,
    };
    let result = activity.execute(&node, context).await;
    assert!(matches!(
        result,
        Err(parrot_orchestration_runtime::NodeError::Failed(_))
    ));
    let record = child_store
        .get("invalid-output-run/agent/agent/step-1")
        .await
        .unwrap()
        .expect("child record");
    assert_eq!(record.status, ChildRunStatus::Failed);
    assert_eq!(child_store.revision(&record.child_run_id).await.unwrap(), 1);
    assert!(record
        .error
        .as_deref()
        .is_some_and(|error| error.contains("non-finite float")));
}

#[tokio::test]
async fn persisted_invalid_completed_output_is_quarantined_as_failed_on_recovery() {
    let child_store = Arc::new(MemoryStore::default());
    let child_id = "invalid-recovered-run/agent/agent/step-1";
    child_store
        .admit(parrot_agent_durable::ChildRunRecord {
            child_run_id: child_id.into(),
            parent_run_id: "invalid-recovered-run".into(),
            node_id: "agent".into(),
            step_id: "step-1".into(),
            status: ChildRunStatus::Completed,
            error: None,
            result: Some(AgentValue::Float(f64::NAN)),
        })
        .await
        .expect("persist invalid completed child");
    let activity = AgentActivity::new(child_runner(Arc::new(SlowAgent {
        delay: Duration::from_millis(1),
    })))
    .with_child_run_store(child_store.clone());
    let result = activity
        .execute(
            &workflow_node("agent", ACTIVITY),
            NodeContext {
                application_id: "workflow".into(),
                runtime_id: "runtime".into(),
                flow_version: 1,
                tenant_id: "tenant-a".into(),
                run_id: "invalid-recovered-run".into(),
                node_id: "agent".into(),
                step_id: "step-1".into(),
                attempt: 1,
                input: OrchestrationValue::text("input"),
                state: RunState::new(OrchestrationValue::Null),
                metadata: Metadata::new(),
                capabilities: CapabilitySet::default(),
                budget: BudgetSnapshot::new(10, 5_000),
                trace: TraceContext::default(),
                deadline_unix_ms: None,
            },
        )
        .await;
    assert!(
        matches!(
            &result,
            Err(parrot_orchestration_runtime::NodeError::Failed(message))
                if message.contains("non-finite float")
        ),
        "unexpected recovery result: {result:?}"
    );
    let record = child_store
        .get(child_id)
        .await
        .unwrap()
        .expect("quarantined child record");
    assert_eq!(record.status, ChildRunStatus::Failed);
    assert!(record.result.is_none());
    assert_eq!(child_store.revision(child_id).await.unwrap(), 1);
}

#[tokio::test]
async fn pending_provider_survives_cancel_drop_and_reentry() {
    use parrot_orchestration_agent_adapter::AgentActivityStatus;
    use parrot_orchestration_core::NodeOutcome;
    #[derive(Default)]
    struct Pending(tokio::sync::Notify, std::sync::atomic::AtomicUsize);
    #[async_trait]
    impl AgentNodeExecutor for Pending {
        fn provider_id(&self) -> Option<&str> {
            Some("paid")
        }
        async fn execute(
            &self,
            _: &AgentNodeDefinition,
            _: AgentNodeContext,
        ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.0.notify_one();
            std::future::pending().await
        }
    }
    for abort in [false, true] {
        let store = Arc::new(MemoryStore::default());
        let provider = Arc::new(Pending::default());
        let activity = Arc::new(
            AgentActivity::new(child_runner(provider.clone())).with_child_run_store(store.clone()),
        );
        let ctx = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "merchant".into(),
            run_id: "paid".into(),
            node_id: "agent".into(),
            step_id: "one".into(),
            attempt: 1,
            input: OrchestrationValue::text("ask"),
            state: RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: BudgetSnapshot::new(10, 5_000),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let cancel = CancellationHandle::new();
        let task = tokio::spawn({
            let (activity, cancel, ctx) = (activity.clone(), cancel.clone(), ctx.clone());
            async move {
                activity
                    .execute_with_cancel(&workflow_node("agent", ACTIVITY), ctx, &cancel)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), provider.0.notified())
            .await
            .unwrap();
        if abort {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            cancel.cancel();
            assert!(
                matches!(task.await.unwrap().unwrap(),NodeOutcome::Unknown{operation_id,..} if operation_id=="paid:one")
            );
        }
        assert_eq!(
            activity.inspect("paid").unwrap().status,
            AgentActivityStatus::Unknown
        );
        assert_eq!(
            store
                .get("paid/agent/agent/one")
                .await
                .unwrap()
                .unwrap()
                .status,
            ChildRunStatus::Running
        );
        assert!(matches!(
            activity
                .execute(&workflow_node("agent", ACTIVITY), ctx)
                .await
                .unwrap(),
            NodeOutcome::Unknown { .. }
        ));
        assert_eq!(provider.1.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
