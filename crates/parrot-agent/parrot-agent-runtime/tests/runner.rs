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
