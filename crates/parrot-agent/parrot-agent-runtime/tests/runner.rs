use async_trait::async_trait;
use parrot::thread::{ThreadActorSystem, ThreadContext};
use parrot_agent_core::{
    AgentSchema, AgentValue, CanonicalSchema, EdgeCondition, EdgeDefinition, GraphBudget,
    GraphDefinition, NodeDefinition, NodeKind, RunState,
};
use parrot_agent_providers::MockProvider;
use parrot_agent_runtime::{
    ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse, CancellationFlag, GraphRunner,
    NodeContext, NodeExecutor, NodeResult, ProviderNodeAdapter, RunActor, RunStatus, RuntimeError,
};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    address::ActorRef,
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[path = "runner/provider_deadline.rs"]
mod provider_deadline;
#[path = "runner/provider_reservation.rs"]
mod provider_reservation;

fn schema(id: &str) -> AgentSchema {
    AgentSchema::from_scheme_datum(id, 1, b"(any)".to_vec(), CanonicalSchema::Any).unwrap()
}
struct Increment;
#[async_trait]
impl NodeExecutor for Increment {
    async fn execute(
        &self,
        _node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        let output = match context.state.value {
            AgentValue::Integer(value) => AgentValue::Integer(value + 1),
            value => value,
        };
        Ok(NodeResult {
            output,
            events: Vec::new(),
        })
    }
}

fn graph() -> GraphDefinition {
    let s = schema("node");
    GraphDefinition {
        id: "counter".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![
            NodeDefinition {
                id: "a".into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s.clone(),
                state_reads: vec![],
                state_writes: vec![],
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
            NodeDefinition {
                id: "b".into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s,
                state_reads: vec![],
                state_writes: vec![],
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
        ],
        edges: vec![EdgeDefinition {
            from: "a".into(),
            to: "b".into(),
            condition: EdgeCondition::Always,
        }],
        budgets: GraphBudget {
            max_steps: 4,
            ..Default::default()
        },
        metadata: BTreeMap::new(),
    }
}

#[tokio::test]
async fn runner_executes_mailbox_independent_nodes_in_order() {
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", Arc::new(Increment))
        .with_executor("b", Arc::new(Increment));
    let result = runner.run("run-1", AgentValue::Integer(0)).await.unwrap();
    assert_eq!(result.output, AgentValue::Integer(2));
    assert_eq!(result.steps, 2);
}

#[tokio::test]
async fn parallel_runner_fans_out_and_joins_in_stable_node_order() {
    let s = schema("parallel");
    let parallel_graph = GraphDefinition {
        id: "parallel".into(),
        version: 1,
        input_schema: s.clone(),
        state_schema: s.clone(),
        output_schema: s.clone(),
        nodes: ["start", "left", "right"]
            .into_iter()
            .map(|id| NodeDefinition {
                id: id.into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s.clone(),
                state_reads: Vec::new(),
                state_writes: Vec::new(),
                timeout_ms: None,
                metadata: BTreeMap::new(),
            })
            .collect(),
        edges: vec![
            EdgeDefinition {
                from: "start".into(),
                to: "right".into(),
                condition: EdgeCondition::Always,
            },
            EdgeDefinition {
                from: "start".into(),
                to: "left".into(),
                condition: EdgeCondition::Always,
            },
        ],
        budgets: GraphBudget::default(),
        metadata: BTreeMap::new(),
    };
    let runner = GraphRunner::new(parallel_graph)
        .unwrap()
        .with_executor("start", Arc::new(Increment))
        .with_executor("left", Arc::new(Increment))
        .with_executor("right", Arc::new(Increment));
    let result = runner
        .run_parallel(
            "parallel-run",
            AgentValue::Integer(0),
            &CancellationFlag::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        result.output,
        AgentValue::List(vec![AgentValue::Integer(2), AgentValue::Integer(2)])
    );
    assert_eq!(result.steps, 3);
    let completed = result
        .events
        .iter()
        .filter_map(|event| match event {
            parrot_agent_core::AgentEvent::NodeCompleted { node_id, .. } => Some(node_id.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(completed, vec!["start", "left", "right"]);
}

#[tokio::test]
async fn run_actor_tracks_completion_and_cancel_boundary() {
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", Arc::new(Increment))
        .with_executor("b", Arc::new(Increment));
    let mut actor = RunActor::new("run-2", runner);
    actor.start(AgentValue::Integer(1)).await.unwrap();
    assert_eq!(actor.inspect().status, RunStatus::Completed);
    actor.cancel("late cancel");
    assert_eq!(actor.inspect().status, RunStatus::Cancelled);
    let _ = RunState {
        value: AgentValue::Null,
        version: 0,
        updated_by: None,
    };
}

struct EchoActor;
impl Actor for EchoActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let request = message
                .downcast::<ActorNodeRequest>()
                .map_err(|_| ActorError::MessageHandlingError("unexpected agent request".into()))?;
            assert_eq!(request.step_id, "mailbox-run:step:1");
            assert_eq!(request.trace.trace_id, "mailbox-run");
            assert_eq!(request.trace.span_id, "mailbox-run:step:1");
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }
}

#[tokio::test]
async fn actor_node_adapter_uses_real_parrot_mailbox_ask() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let dynamic = actor.clone_boxed();
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", Arc::new(ActorNodeAdapter::new(dynamic)))
        .with_executor("b", Arc::new(Increment));
    let result = runner
        .run("mailbox-run", AgentValue::Integer(9))
        .await
        .unwrap();
    assert_eq!(result.output, AgentValue::Integer(10));
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn response_overrun_blocks_later_dispatch_and_preserves_accepted_totals() {
    use parrot_agent_provider_api::{RunUsage, Usage};
    let meter = RunUsage::new(parrot_agent_core::UsageBudget {
        max_cost_micros: 1,
        ..Default::default()
    });
    meter
        .scope(async {
            RunUsage::reserve_call().unwrap();
            let failure = RunUsage::account_response(&Usage {
                estimated_cost_micros: 2,
                ..Default::default()
            })
            .unwrap_err();
            assert_eq!(RunUsage::reserve_call().unwrap_err(), failure);
            assert_eq!(meter.failure(), Some(failure));
            assert_eq!(meter.totals().calls, 1);
            assert_eq!(meter.totals().cost_micros, 0);
        })
        .await;
    assert!(RunUsage::current().is_none());
}

#[tokio::test]
async fn provider_input_is_reserved_before_dispatch_and_charged_once() {
    use parrot_agent_provider_api::{
        ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError, RunUsage,
    };
    struct SizedInput(MockProvider);
    #[async_trait]
    impl Provider for SizedInput {
        fn id(&self) -> &str {
            self.0.id()
        }
        fn capabilities(&self) -> &ProviderCapabilities {
            self.0.capabilities()
        }
        fn input_byte_reservation(&self, _: &ModelRequest) -> Result<u64, ProviderError> {
            Ok(32)
        }
        async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError> {
            assert_eq!(RunUsage::current().unwrap().totals().bytes, 32);
            let mut response = self.0.complete(request).await?;
            response.usage.input_bytes = 32;
            response.usage.output_bytes = 1;
            Ok(response)
        }
    }
    for durable in [false, true] {
        for limit in [31, 33] {
            let provider = Arc::new(SizedInput(MockProvider::new("mock")));
            let mut runner = GraphRunner::new(graph())
                .unwrap()
                .with_executor(
                    "a",
                    Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock")),
                )
                .with_executor("b", Arc::new(Identity));
            if durable {
                runner =
                    runner.with_journal(Arc::new(parrot_agent_durable::MemoryStore::default()));
            }
            let meter = RunUsage::new(parrot_agent_core::UsageBudget {
                max_bytes: limit,
                ..Default::default()
            });
            let result = meter
                .scope(runner.run("provider-bytes", AgentValue::Integer(3)))
                .await;
            if limit == 31 {
                assert!(result.unwrap_err().to_string().contains("bytes"));
                assert_eq!(provider.0.call_count(), 0);
                assert_eq!(meter.totals().calls, 0);
            } else {
                result.unwrap();
                assert_eq!(provider.0.call_count(), 1);
                assert_eq!(meter.totals().bytes, 33);
            }
        }
    }
}

#[tokio::test]
async fn provider_budget_stops_second_dispatch_in_memory_and_journal() {
    use parrot_agent_provider_api::RunUsage;
    for durable in [false, true] {
        let provider = Arc::new(MockProvider::new("mock"));
        let model = Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock"));
        let mut runner = GraphRunner::new(graph())
            .unwrap()
            .with_executor("a", model.clone())
            .with_executor("b", model);
        if durable {
            runner = runner.with_journal(Arc::new(parrot_agent_durable::MemoryStore::default()));
        }
        let meter = RunUsage::new(parrot_agent_core::UsageBudget {
            max_calls: 1,
            ..Default::default()
        });
        let result = meter
            .scope(runner.run_with_context(
                "limited",
                AgentValue::Integer(3),
                &CancellationFlag::new(),
                Default::default(),
            ))
            .await;
        assert_eq!(provider.call_count(), 1);
        assert_eq!(meter.totals().calls, 1);
        assert!(result.unwrap_err().to_string().contains("calls"));
    }
}

#[tokio::test]
async fn provider_node_adapter_executes_through_provider_spi() {
    let provider = Arc::new(MockProvider::new("mock"));
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", Arc::new(ProviderNodeAdapter::new(provider, "mock")))
        .with_executor("b", Arc::new(Identity));
    let result = runner
        .run("provider-run", AgentValue::Integer(3))
        .await
        .unwrap();
    assert_eq!(result.output, AgentValue::Text("mock".into()));
    assert!(result
        .events
        .iter()
        .any(|event| matches!(event, parrot_agent_core::AgentEvent::ProviderDelta { .. })));
}

struct Slow;
#[async_trait]
impl NodeExecutor for Slow {
    async fn execute(
        &self,
        _node: &NodeDefinition,
        _context: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        Ok(NodeResult {
            output: AgentValue::Null,
            events: Vec::new(),
        })
    }
}

#[tokio::test]
async fn runner_enforces_node_timeout_and_cancellation_flag() {
    let mut graph = graph();
    graph.nodes[0].timeout_ms = Some(1);
    let runner = GraphRunner::new(graph)
        .unwrap()
        .with_executor("a", Arc::new(Slow))
        .with_executor("b", Arc::new(Increment));
    assert!(
        matches!(runner.run("timeout", AgentValue::Integer(0)).await, Err(RuntimeError::Node { reason, .. }) if reason == "node timeout")
    );
    let cancellation = CancellationFlag::new();
    cancellation.cancel();
    assert!(matches!(
        runner
            .run_with_cancel("cancelled", AgentValue::Integer(0), &cancellation)
            .await,
        Err(RuntimeError::Cancelled(_))
    ));
}

#[tokio::test]
async fn journal_persists_cancelled_terminal_state_after_inflight_node() {
    use parrot_agent_durable::{FileStore, JournalStatus, RunJournal};
    let root = std::env::temp_dir().join(format!(
        "agent-cancel-journal-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store = Arc::new(FileStore::open(&root).unwrap());
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", Arc::new(Slow))
        .with_executor("b", Arc::new(Increment))
        .with_journal(store.clone());
    let cancellation = CancellationFlag::new();
    let task = {
        let runner = runner.clone();
        let cancellation = cancellation.clone();
        tokio::spawn(async move {
            runner
                .run_with_cancel("cancelled-journal", AgentValue::Integer(0), &cancellation)
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    cancellation.cancel();
    assert!(matches!(
        task.await.unwrap(),
        Err(RuntimeError::Cancelled(_))
    ));
    let snapshot = store.restore("cancelled-journal").await.unwrap();
    assert_eq!(snapshot.status, JournalStatus::Cancelled);
    assert!(runner
        .terminal_journal(
            "cancelled-journal",
            &AgentValue::Integer(0),
            &Default::default()
        )
        .await
        .unwrap()
        .is_none());
    assert!(snapshot.events.iter().any(|event| {
        matches!(event, parrot_agent_core::AgentEvent::Interrupt { reason, .. } if reason.contains("cancelled"))
    }));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn stopped_journal_rejects_unbound_terminal_events() {
    use parrot_agent_core::AgentEvent;
    use parrot_agent_durable::{Journal, JournalStatus, MemoryStore, RunJournal};
    for field in 0..7 {
        let store = Arc::new(MemoryStore::default());
        let runner = GraphRunner::new(graph())
            .unwrap()
            .with_journal(store.clone());
        let input = AgentValue::Integer(0);
        let mut run = Journal::create(graph(), "job".into(), input.clone()).unwrap();
        run.record(AgentEvent::NodeStarted {
            event_id: "job:step:1:start".into(),
            step_id: "job:step:1".into(),
            run_id: "job".into(),
            node_id: "a".into(),
        })
        .unwrap();
        run.status = JournalStatus::Failed;
        run.record(AgentEvent::RunFailed {
            event_id: "job:failed".into(),
            run_id: "job".into(),
            error: "stopped".into(),
        })
        .unwrap();
        match field {
            0 => run.next = Some("b".into()),
            1 => run.checkpoint.state.version = 1,
            2 => run.checkpoint.last_event_id = Some("job:start".into()),
            3 => run.status = JournalStatus::Cancelled,
            4 => run.events.swap(0, 1),
            5 => {
                if let AgentEvent::NodeStarted { run_id, .. } = &mut run.events[1] {
                    *run_id = "foreign".into()
                }
            }
            _ => (),
        }
        store.commit(&mut run).await.unwrap();
        let result = runner
            .terminal_journal("job", &input, &Default::default())
            .await;
        if field == 6 {
            assert_eq!(result.unwrap(), Some(run));
        } else {
            assert!(result.is_err(), "unexpected acceptance for field {field}");
        }
    }
}

struct Worker;
impl Actor for Worker {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        use parrot_agent_provider_api::ModelRequest;
        use parrot_agent_runtime::{ActorToolRequest, ActorToolResponse};
        Box::pin(async move {
            if let Some(request) = msg.downcast_ref::<ModelRequest>() {
                return Ok(
                    Box::new(MockProvider::response(request, "remote text", "worker"))
                        as BoxedMessage,
                );
            }
            let call = msg
                .downcast::<ActorToolRequest>()
                .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
            assert_eq!(
                call.metadata.get("trace_id"),
                Some(&AgentValue::Text("pipeline".into()))
            );
            assert_eq!(call.idempotency_key.as_deref(), Some("pipeline:step:2"));
            match call.tool_name.as_str() {
                "fail" => return Err(ActorError::MessageHandlingError("business failure".into())),
                "slow" => tokio::time::sleep(Duration::from_millis(100)).await,
                _ => (),
            }
            Ok(Box::new(ActorToolResponse { output: call.input }) as BoxedMessage)
        })
    }
}
#[tokio::test]
async fn remote_provider_to_actor_tool_success_failure_timeout() {
    use parrot_agent_core::{ApprovalPolicy, EffectClass, ToolDefinition};
    use parrot_agent_providers::RemoteProvider;
    use parrot_agent_runtime::{ActorToolAdapter, ToolNodeAdapter, ToolRegistry, ToolRunner};
    for name in ["ok", "fail", "slow"] {
        let sys = ThreadActorSystem::shared(Default::default());
        let worker = sys
            .spawn_root_typed_thread(Worker, EmptyConfig)
            .await
            .unwrap();
        let provider = RemoteProvider {
            id: "worker".into(),
            actor: worker.clone_boxed(),
            capabilities: parrot_agent_provider_api::ProviderCapabilities {
                text_input: true,
                text_output: true,
                ..Default::default()
            },
            timeout: Duration::from_secs(2),
        };
        let reg = ToolRegistry::default();
        reg.register(
            ToolDefinition {
                name: name.into(),
                version: "1".into(),
                description: String::new(),
                input_schema: schema("input"),
                output_schema: Some(schema("output")),
                capabilities: Default::default(),
                timeout_ms: Some(if name == "slow" { 5 } else { 2000 }),
                approval_policy: ApprovalPolicy::Never,
                effect_class: EffectClass::ReadOnly,
            },
            Arc::new(ActorToolAdapter::new(worker.clone_boxed())),
        )
        .unwrap();
        let mut g = graph();
        g.nodes[0].kind = NodeKind::Provider;
        g.nodes[1].kind = NodeKind::Tool;
        let runner = GraphRunner::new(g)
            .unwrap()
            .with_executor(
                "a",
                Arc::new(ProviderNodeAdapter::new(Arc::new(provider), "test")),
            )
            .with_executor(
                "b",
                Arc::new(ToolNodeAdapter {
                    runner: ToolRunner::new(reg),
                    name: name.into(),
                }),
            );
        let result = runner.run("pipeline", AgentValue::Text("q".into())).await;
        match name {
            "ok" => assert_eq!(
                result.unwrap().output,
                AgentValue::Text("remote text".into())
            ),
            "fail" => assert!(result.unwrap_err().to_string().contains("business failure")),
            _ => assert!(result.unwrap_err().to_string().contains("timed out")),
        }
        sys.shutdown_internal().await.unwrap();
    }
}

#[tokio::test]
async fn actor_recovers_paused_journal_and_requires_audited_approval() {
    use parrot_agent_durable::{FileStore, JournalStatus, RunJournal};
    let root = std::env::temp_dir().join(format!(
        "actor-journal-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store = Arc::new(FileStore::open(&root).unwrap());
    let mut g = graph();
    g.nodes[0].kind = NodeKind::HumanApproval;
    let runner = GraphRunner::new(g.clone())
        .unwrap()
        .with_executor("a", Arc::new(Identity))
        .with_executor("b", Arc::new(Increment))
        .with_journal(store.clone());
    assert!(matches!(
        runner.run("r", AgentValue::Integer(3)).await,
        Err(RuntimeError::ApprovalRequired)
    ));
    assert!(matches!(
        runner.run("r", AgentValue::Integer(4)).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    let mut snapshot = store.restore("r").await.unwrap();
    assert_eq!(snapshot.status, JournalStatus::Paused);
    assert!(snapshot.migrate(g.clone(), AgentValue::Integer(2)).is_err());
    g.version = 2;
    snapshot.migrate(g, AgentValue::Integer(2)).unwrap();
    assert_eq!(snapshot.checkpoint.graph_version, 2);
    let mut actor = RunActor::new("r", runner);
    actor
        .handle(RunCommand::Start {
            input: AgentValue::Integer(3),
        })
        .await
        .unwrap();
    async fn settle(actor: &mut RunActor) -> RunInspection {
        timeout(Duration::from_secs(2), async {
            loop {
                let state = actor.handle(RunCommand::Inspect).await.unwrap();
                if state.status != RunStatus::Running {
                    return state;
                }
                tokio::task::yield_now().await
            }
        })
        .await
        .unwrap()
    }
    assert_eq!(settle(&mut actor).await.status, RunStatus::Paused);
    assert!(actor
        .handle(RunCommand::Resume { input: None })
        .await
        .is_err());
    actor
        .handle(RunCommand::Approve {
            operator: "reviewer".into(),
        })
        .await
        .unwrap();
    assert_eq!(
        settle(&mut actor).await.state.unwrap().value,
        AgentValue::Integer(4)
    );
    let stored = store.restore("r").await.unwrap();
    assert_eq!(stored.status, JournalStatus::Completed);
    assert_eq!(stored.checkpoint.state.version, 2);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn asymmetric_join_budget_and_write_conflict() {
    let mut g = graph();
    g.budgets.max_steps = 5;
    for id in ["c", "d", "end"] {
        let mut node = g.nodes[0].clone();
        node.id = id.into();
        g.nodes.push(node);
    }
    for (from, to) in [("a", "c"), ("b", "end"), ("c", "d"), ("d", "end")] {
        g.edges.push(EdgeDefinition {
            from: from.into(),
            to: to.into(),
            condition: EdgeCondition::Always,
        });
    }
    let run = |g| {
        GraphRunner::new(g)
            .unwrap()
            .with_executor("a", Arc::new(Increment))
            .with_executor("b", Arc::new(Increment))
            .with_executor("c", Arc::new(Increment))
            .with_executor("d", Arc::new(Increment))
            .with_executor("end", Arc::new(Identity))
    };
    let flag = CancellationFlag::new();
    let r = run(g.clone())
        .run_parallel("join", AgentValue::Integer(0), &flag)
        .await
        .unwrap();
    assert_eq!(r.steps, 5);
    assert_eq!(
        r.output,
        AgentValue::List(vec![AgentValue::Integer(2), AgentValue::Integer(3)])
    );
    g.nodes[1].state_writes.push("x".into());
    g.nodes[2].state_writes.push("x".into());
    assert!(run(g.clone())
        .run_parallel("conflict", AgentValue::Integer(0), &flag)
        .await
        .is_err());
    let r = run(g.clone())
        .with_reducer(Arc::new(parrot_agent_core::builtin_reducers::numeric_add()))
        .run_parallel("sum", AgentValue::Integer(0), &flag)
        .await
        .unwrap();
    assert_eq!(r.output, AgentValue::Integer(5));
    g.budgets.max_steps = 2;
    assert!(matches!(
        run(g)
            .run_parallel("budget", AgentValue::Integer(0), &flag)
            .await,
        Err(RuntimeError::StepBudgetExceeded)
    ));
}

struct Fail(bool);
#[async_trait]
impl NodeExecutor for Fail {
    fn retry_safe(&self) -> bool {
        self.0
    }
    async fn execute(
        &self,
        _: &NodeDefinition,
        _: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        Err(RuntimeError::Actor("failure".into()))
    }
}
#[tokio::test]
async fn retry_requires_opt_in_and_routes_original_state_to_fallback() {
    use parrot_agent_core::AgentEvent;
    for safe in [false, true] {
        let mut g = graph();
        g.edges[0].condition = EdgeCondition::OnFailure;
        let r = GraphRunner::new(g)
            .unwrap()
            .with_retry(2, Duration::ZERO)
            .with_executor("a", Arc::new(Fail(safe)))
            .with_executor("b", Arc::new(Increment))
            .run("f", AgentValue::Integer(8))
            .await
            .unwrap();
        assert_eq!(r.output, AgentValue::Integer(9));
        assert_eq!(r.steps, if safe { 4 } else { 2 });
        assert!(r
            .events
            .iter()
            .any(|e| matches!(e, AgentEvent::EdgeTaken { failed: true, .. })));
    }
    let r = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", Arc::new(Identity))
        .with_executor("b", Arc::new(Identity))
        .run("success", AgentValue::Null)
        .await
        .unwrap();
    assert!(r
        .events
        .iter()
        .any(|e| matches!(e, AgentEvent::EdgeTaken { failed: false, .. })));
}

use parrot_agent_runtime::{ActixRunActor, EventBus, RunCommand, RunInspection};
use tokio::time::{timeout, Duration};
async fn ask(actor: &dyn ActorRef, cmd: RunCommand) -> RunInspection {
    *timeout(Duration::from_secs(3), actor.send(Box::new(cmd)))
        .await
        .unwrap()
        .unwrap()
        .downcast::<RunInspection>()
        .unwrap()
}
struct Block(Arc<tokio::sync::Notify>);
#[async_trait]
impl NodeExecutor for Block {
    async fn execute(
        &self,
        _: &NodeDefinition,
        ctx: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        self.0.notified().await;
        Ok(NodeResult {
            output: ctx.state.value,
            events: vec![],
        })
    }
}
fn controlled() -> (RunActor, Arc<tokio::sync::Notify>, EventBus) {
    let gate = Arc::new(tokio::sync::Notify::new());
    let bus = EventBus::new(2);
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_events(bus.clone())
        .with_executor("a", Arc::new(Block(gate.clone())))
        .with_executor("b", Arc::new(Increment));
    (RunActor::new("controlled", runner), gate, bus)
}

#[tokio::test]
async fn mailbox_pause_resume_does_not_restart_entry() {
    let system = ThreadActorSystem::shared(Default::default());
    let (run, gate, bus) = controlled();
    let mut slow = bus.subscribe();
    let a = system
        .spawn_root_typed_thread(run, EmptyConfig)
        .await
        .unwrap()
        .clone_boxed();
    assert_eq!(
        ask(
            &*a,
            RunCommand::Start {
                input: AgentValue::Integer(7)
            }
        )
        .await
        .status,
        RunStatus::Running
    );
    assert_eq!(
        ask(
            &*a,
            RunCommand::Pause {
                reason: "hold".into()
            }
        )
        .await
        .status,
        RunStatus::Paused
    );
    gate.notify_one();
    assert_eq!(
        ask(&*a, RunCommand::Inspect).await.status,
        RunStatus::Paused
    );
    ask(&*a, RunCommand::Resume { input: None }).await;
    let done = timeout(Duration::from_secs(3), async {
        loop {
            let reply = ask(&*a, RunCommand::Inspect).await;
            if reply.status != RunStatus::Running {
                break reply;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(done.status, RunStatus::Completed);
    assert_eq!(done.state.unwrap().value, AgentValue::Integer(8));
    assert!(matches!(
        slow.recv().await,
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_))
    ));
    system.shutdown_internal().await.unwrap();
}

#[actix::test]
async fn actix_mailbox_cancels_while_node_is_blocked() {
    let system = parrot::actix::ActixActorSystem::with_settings(Default::default())
        .await
        .unwrap();
    let (run, _gate, _) = controlled();
    let a = system
        .spawn_root_typed(ActixRunActor(run), EmptyConfig)
        .await
        .unwrap();
    assert_eq!(
        ask(
            &*a,
            RunCommand::Start {
                input: AgentValue::Null
            }
        )
        .await
        .status,
        RunStatus::Running
    );
    assert_eq!(
        ask(
            &*a,
            RunCommand::Cancel {
                reason: "test".into()
            }
        )
        .await
        .status,
        RunStatus::Cancelled
    );
    assert_eq!(
        ask(&*a, RunCommand::Inspect).await.status,
        RunStatus::Cancelled
    );
    system.shutdown().await.unwrap();
}

#[tokio::test]
async fn runner_rejects_input_over_graph_byte_budget() {
    let mut graph = graph();
    graph.budgets.max_input_bytes = 4;
    let runner = GraphRunner::new(graph)
        .unwrap()
        .with_executor("a", Arc::new(Increment))
        .with_executor("b", Arc::new(Increment));
    assert!(matches!(
        runner
            .run("oversized", AgentValue::Text("12345".into()))
            .await,
        Err(RuntimeError::InvalidInput(_))
    ));
}

struct StateMap;
#[async_trait]
impl NodeExecutor for StateMap {
    async fn execute(
        &self,
        _node: &NodeDefinition,
        _context: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        let mut values = BTreeMap::new();
        values.insert("ok".into(), AgentValue::Bool(true));
        Ok(NodeResult {
            output: AgentValue::Map(values),
            events: Vec::new(),
        })
    }
}

struct Identity;
#[async_trait]
impl NodeExecutor for Identity {
    async fn execute(
        &self,
        _node: &NodeDefinition,
        context: NodeContext,
    ) -> Result<NodeResult, RuntimeError> {
        Ok(NodeResult {
            output: context.state.value,
            events: Vec::new(),
        })
    }
}

#[tokio::test]
async fn conditional_edges_select_matching_branch_and_loop_budget_stops_cycle() {
    let s = schema("branch");
    let branch_graph = GraphDefinition {
        id: "branch".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: s.clone(),
        output_schema: s.clone(),
        nodes: vec![
            NodeDefinition {
                id: "start".into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s.clone(),
                state_reads: vec![],
                state_writes: vec![],
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
            NodeDefinition {
                id: "false".into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s.clone(),
                state_reads: vec![],
                state_writes: vec![],
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
            NodeDefinition {
                id: "true".into(),
                kind: NodeKind::Transform,
                input_schema: s.clone(),
                output_schema: s,
                state_reads: vec![],
                state_writes: vec![],
                timeout_ms: None,
                metadata: BTreeMap::new(),
            },
        ],
        edges: vec![
            EdgeDefinition {
                from: "start".into(),
                to: "false".into(),
                condition: EdgeCondition::StateEquals {
                    path: "$.ok".into(),
                    value: "Bool(false)".into(),
                },
            },
            EdgeDefinition {
                from: "start".into(),
                to: "true".into(),
                condition: EdgeCondition::StateEquals {
                    path: "$.ok".into(),
                    value: "Bool(true)".into(),
                },
            },
        ],
        budgets: GraphBudget::default(),
        metadata: BTreeMap::new(),
    };
    let branch = GraphRunner::new(branch_graph)
        .unwrap()
        .with_executor("start", Arc::new(StateMap))
        .with_executor("false", Arc::new(Identity))
        .with_executor("true", Arc::new(Identity));
    let result = branch.run("branch-run", AgentValue::Null).await.unwrap();
    assert_eq!(result.steps, 2);

    let mut cycle = graph();
    cycle.nodes.push(NodeDefinition {
        id: "end".into(),
        kind: NodeKind::Transform,
        input_schema: schema("end"),
        output_schema: schema("end"),
        state_reads: vec![],
        state_writes: vec![],
        timeout_ms: None,
        metadata: BTreeMap::new(),
    });
    cycle.edges.push(EdgeDefinition {
        from: "b".into(),
        to: "b".into(),
        condition: EdgeCondition::Always,
    });
    cycle.edges.push(EdgeDefinition {
        from: "b".into(),
        to: "end".into(),
        condition: EdgeCondition::StatePathExists("$.never".into()),
    });
    cycle.budgets.max_steps = 3;
    let cycle = GraphRunner::new(cycle)
        .unwrap()
        .with_executor("a", Arc::new(Increment))
        .with_executor("b", Arc::new(Identity));
    assert!(matches!(
        cycle.run("cycle-run", AgentValue::Integer(0)).await,
        Err(RuntimeError::StepBudgetExceeded)
    ));
}

#[tokio::test]
async fn provider_cancel_without_receipt_keeps_pending_request() {
    use parrot_agent_durable::{JournalStatus, MemoryStore, RunJournal};
    struct CancelProvider;
    #[async_trait]
    impl NodeExecutor for CancelProvider {
        fn provider_id(&self) -> Option<&str> {
            Some("billing")
        }
        async fn execute(
            &self,
            _: &NodeDefinition,
            ctx: NodeContext,
        ) -> Result<NodeResult, RuntimeError> {
            Err(RuntimeError::Cancelled(ctx.run_id))
        }
    }
    let store = Arc::new(MemoryStore::default());
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", Arc::new(CancelProvider))
        .with_journal(store.clone());
    let flag = CancellationFlag::new();
    let input = AgentValue::Integer(1);
    for _ in 0..2 {
        assert!(matches!(
            runner.run_with_cancel("job", input.clone(), &flag).await,
            Err(RuntimeError::ProviderOutcomeUnknown { request_id, .. }) if request_id == "job:step:1"
        ));
        assert!(flag.pending_provider("job").is_some());
        let saved = store.restore("job").await.unwrap();
        assert!(matches!(
            saved.status,
            JournalStatus::ProviderPending { .. }
        ));
        assert_eq!(saved.checkpoint.version, 2);
        assert!(runner
            .terminal_journal("job", &input, &Default::default())
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn provider_lost_reply_survives_journal_reopen_without_redispatch() {
    use parrot_agent_durable::{FileStore, JournalStatus, RunJournal};
    use parrot_agent_provider_api::ProviderError;
    let root = std::env::temp_dir().join(format!(
        "parrot-provider-reopen-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let first = Arc::new(MockProvider::new("original"));
    first.push_response(Err(ProviderError::Timeout));
    let changed = Arc::new(MockProvider::new("changed"));
    for provider in [first.clone(), changed.clone()] {
        let store = Arc::new(FileStore::open(&root).unwrap());
        let runner = GraphRunner::new(graph())
            .unwrap()
            .with_executor("a", Arc::new(ProviderNodeAdapter::new(provider, "mock")))
            .with_executor("b", Arc::new(Identity))
            .with_journal(store.clone());
        let meter = parrot_agent_runtime::RunUsage::new(parrot_agent_core::UsageBudget {
            max_calls: 1,
            max_cost_micros: 60,
            ..Default::default()
        });
        let result = meter
            .scope(runner.run("paid", AgentValue::Integer(1)))
            .await;
        assert!(
            matches!(result,Err(RuntimeError::ProviderOutcomeUnknown{provider_id,request_id}) if provider_id=="original" && request_id=="paid:step:1")
        );
        let mut record = store.restore("paid").await.unwrap();
        assert!(
            matches!(&record.status,JournalStatus::ProviderPending{provider_id,request_id} if provider_id=="original" && request_id=="paid:step:1")
        );
        assert!(record
            .transition(JournalStatus::Cancelled, "cancel")
            .is_err());
    }
    let store = Arc::new(FileStore::open(&root).unwrap());
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_journal(store.clone())
        .with_executor("b", Arc::new(Identity));
    let saved = store.restore("paid").await.unwrap();
    let version = saved.checkpoint.version;
    let mut receipt = MockProvider::response(
        &parrot_agent_providers::text_request("paid:step:1", "query"),
        "settled",
        "original",
    );
    receipt.usage.estimated_cost_micros = 55;
    receipt.usage.input_bytes = 50;
    receipt.usage.output_bytes = 10;
    let mut excessive = receipt.clone();
    excessive.usage.estimated_cost_micros = 61;
    assert!(runner
        .resolve_provider_receipt("paid", version, excessive)
        .await
        .is_err());
    assert_eq!(store.restore("paid").await.unwrap(), saved);
    for (provider, request) in [("changed", "paid:step:1"), ("original", "other:step:1")] {
        let mut wrong = receipt.clone();
        wrong.provider_id = provider.into();
        wrong.request_id = request.into();
        assert!(runner
            .resolve_provider_receipt("paid", version, wrong)
            .await
            .is_err());
        assert_eq!(store.restore("paid").await.unwrap(), saved);
    }
    let (a, b) = tokio::join!(
        runner.resolve_provider_receipt("paid", version, receipt.clone()),
        runner.resolve_provider_receipt("paid", version, receipt)
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let completed = runner.run("paid", AgentValue::Integer(1)).await.unwrap();
    assert_eq!(completed.output, AgentValue::Text("settled".into()));
    assert_eq!(completed.steps, 2);
    let final_usage = store.restore("paid").await.unwrap().usage.unwrap();
    assert_eq!(
        (
            final_usage.totals.calls,
            final_usage.totals.bytes,
            final_usage.totals.cost_micros
        ),
        (1, 60, 55)
    );
    assert_eq!(first.call_count(), 1);
    assert_eq!(changed.call_count(), 0);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn unknown_provider_skips_failure_edge_and_graph_retry() {
    let mut g = graph();
    g.edges[0].condition = parrot_agent_core::EdgeCondition::OnFailure;
    let provider = Arc::new(MockProvider::new("paid"));
    provider.push_response(Err(parrot_agent_provider_api::ProviderError::Unavailable(
        "lost reply".into(),
    )));
    let runner = GraphRunner::new(g)
        .unwrap()
        .with_executor(
            "a",
            Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock")),
        )
        .with_executor("b", Arc::new(Identity))
        .with_retry(3, Duration::ZERO);
    assert!(
        matches!(runner.run("unknown",AgentValue::Integer(1)).await,Err(RuntimeError::ProviderOutcomeUnknown{request_id,..}) if request_id=="unknown:step:1")
    );
    assert_eq!(provider.call_count(), 1);
}

#[tokio::test]
async fn journal_meter_survives_pause_and_rejects_regression() {
    use parrot_agent_core::{UsageBudget, UsageTotals};
    use parrot_agent_durable::{JournalStatus, MemoryStore, RunJournal};
    use parrot_agent_runtime::RunUsage;
    struct Bill;
    #[async_trait]
    impl NodeExecutor for Bill {
        async fn execute(
            &self,
            _: &NodeDefinition,
            ctx: NodeContext,
        ) -> Result<NodeResult, RuntimeError> {
            RunUsage::charge(UsageTotals {
                calls: 1,
                cost_micros: 5,
                input_tokens: 2,
                output_tokens: 3,
                bytes: 7,
            })
            .map_err(|e| RuntimeError::Node {
                node: ctx.step_id,
                reason: e.to_string(),
            })?;
            Ok(NodeResult {
                output: ctx.state.value,
                events: vec![],
            })
        }
    }
    let store = Arc::new(MemoryStore::default());
    let mut g = graph();
    g.nodes[0].kind = NodeKind::HumanApproval;
    let runner = GraphRunner::new(g)
        .unwrap()
        .with_journal(store.clone())
        .with_executor("a", Arc::new(Bill))
        .with_executor("b", Arc::new(Bill));
    let run = || runner.run("meter", AgentValue::Null);
    let meter = RunUsage::new(UsageBudget {
        max_calls: 2,
        max_cost_micros: 10,
        ..Default::default()
    });
    assert!(matches!(
        meter.scope(run()).await,
        Err(RuntimeError::ApprovalRequired)
    ));
    let mut paused = store.restore("meter").await.unwrap();
    assert_eq!(paused.usage.unwrap().totals, meter.totals());
    for index in 0..4 {
        let mut bad = paused.clone();
        match index {
            0 => bad.usage.as_mut().unwrap().totals.calls = 0,
            1 => bad.usage.as_mut().unwrap().limit.max_calls = 4,
            2 => bad.usage = None,
            _ => bad.usage.as_mut().unwrap().totals.bytes = u64::MAX,
        }
        assert!(store.commit(&mut bad).await.is_err());
        assert_eq!(store.restore("meter").await.unwrap(), paused);
    }
    paused.transition(JournalStatus::Ready, "verified").unwrap();
    store.commit(&mut paused).await.unwrap();
    let narrow = RunUsage::new(UsageBudget {
        max_cost_micros: 4,
        ..Default::default()
    });
    assert!(narrow.scope(run()).await.is_err());
    assert_eq!(store.restore("meter").await.unwrap(), paused);
    let next = RunUsage::new(UsageBudget::default());
    for _ in 0..2 {
        assert_eq!(next.scope(run()).await.unwrap().steps, 2);
        assert_eq!(
            next.totals(),
            UsageTotals {
                calls: 2,
                cost_micros: 10,
                bytes: 14,
                input_tokens: 4,
                output_tokens: 6
            }
        );
    }
    let mut done = store.restore("meter").await.unwrap();
    assert_eq!(done.usage.unwrap().limit.max_cost_micros, 10);
    let altered = parrot_agent_runtime::RunOverrides {
        metadata: BTreeMap::from([("parrot.tenant_id".into(), AgentValue::Text("other".into()))]),
        ..Default::default()
    };
    assert!(runner
        .run_with_context("meter", AgentValue::Null, &CancellationFlag::new(), altered)
        .await
        .is_err());
    assert!(store.commit(&mut done).await.is_err());
}

#[tokio::test]
async fn journal_meter_is_bound_before_first_dispatch() {
    use parrot_agent_durable::{MemoryStore, RunJournal};
    use parrot_agent_runtime::RunUsage;
    let store = Arc::new(MemoryStore::default());
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_journal(store.clone());
    let limit = parrot_agent_core::UsageBudget {
        max_calls: 1,
        ..Default::default()
    };
    let meter = RunUsage::new(limit);
    assert!(matches!(
        meter
            .scope(runner.run("initial", AgentValue::Integer(1)))
            .await,
        Err(RuntimeError::MissingExecutor(_))
    ));
    let saved = store.restore("initial").await.unwrap();
    assert_eq!(saved.checkpoint.version, 1);
    assert_eq!(saved.usage.unwrap().limit, limit);
    let provider = Arc::new(MockProvider::new("mock"));
    let model = Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock"));
    let runner = runner
        .with_executor("a", model.clone())
        .with_executor("b", model);
    let resumed = RunUsage::new(Default::default());
    let error = resumed
        .scope(runner.run("initial", AgentValue::Integer(1)))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("calls"), "{error}");
    assert_eq!(provider.call_count(), 1);
    assert_eq!(
        store
            .restore("initial")
            .await
            .unwrap()
            .usage
            .unwrap()
            .totals
            .calls,
        1
    );
}

#[tokio::test]
async fn metering_follows_background_actor_worker() {
    use parrot_agent_runtime::RunUsage;
    let provider = Arc::new(MockProvider::new("mock"));
    let model = Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock"));
    let runner = GraphRunner::new(graph())
        .unwrap()
        .with_executor("a", model.clone())
        .with_executor("b", model);
    let mut actor = RunActor::new("bounded", runner);
    let meter = RunUsage::new(parrot_agent_core::UsageBudget {
        max_calls: 1,
        ..Default::default()
    });
    meter
        .scope(actor.handle(RunCommand::Start {
            input: AgentValue::Integer(1),
        }))
        .await
        .unwrap();
    let state = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let state = actor.handle(RunCommand::Inspect).await.unwrap();
            if state.status != RunStatus::Running {
                break state;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(provider.call_count(), 1);
    assert_eq!(state.status, RunStatus::Failed);
    assert_eq!(meter.totals().calls, 1);
    assert!(meter.failure().is_some());
    assert!(RunUsage::current().is_none());
}

#[tokio::test]
async fn metering_survives_real_mailbox_and_approval() {
    use parrot_agent_durable::{MemoryStore, RunJournal};
    use parrot_agent_runtime::RunUsage;
    let store = Arc::new(MemoryStore::default());
    let mut g = graph();
    g.nodes[0].kind = NodeKind::HumanApproval;
    let provider = Arc::new(MockProvider::new("mock"));
    let model = Arc::new(ProviderNodeAdapter::new(provider.clone(), "mock"));
    let runner = GraphRunner::new(g)
        .unwrap()
        .with_journal(store.clone())
        .with_executor("a", model.clone())
        .with_executor("b", model);
    let meter = RunUsage::new(parrot_agent_core::UsageBudget {
        max_calls: 2,
        ..Default::default()
    });
    let run = meter
        .scope(async { RunActor::new("approval", runner) })
        .await;
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(run, EmptyConfig)
        .await
        .unwrap()
        .clone_boxed();
    for (command, expected, calls) in [
        (
            RunCommand::Start {
                input: AgentValue::Integer(1),
            },
            RunStatus::Paused,
            1,
        ),
        (
            RunCommand::Approve {
                operator: "reviewer".into(),
            },
            RunStatus::Completed,
            2,
        ),
    ] {
        ask(&*actor, command).await;
        let result = timeout(Duration::from_secs(3), async {
            loop {
                let result = ask(&*actor, RunCommand::Inspect).await;
                if result.status != RunStatus::Running {
                    break result;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(result.status, expected, "{result:?}");
        assert_eq!(meter.totals().calls, calls);
        assert_eq!(
            store
                .restore("approval")
                .await
                .unwrap()
                .usage
                .unwrap()
                .totals,
            meter.totals()
        );
    }
    system.shutdown_internal().await.unwrap();
}
