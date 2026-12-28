use super::*;
use async_trait::async_trait;
use parrot_agent_core::{
    AgentSchema, AgentValue, CanonicalSchema, GraphBudget, GraphDefinition, NodeDefinition,
    NodeKind,
};
use parrot_agent_runtime::{
    GraphRunner, NodeContext as AgentContext, NodeExecutor as AgentExecutor, NodeResult,
};
use parrot_decision_core::{Predicate, Rule, RuleSet};
use parrot_decision_runtime::DecisionNodeExecutor;
use parrot_orchestration_agent_adapter::AgentActivity;
use parrot_orchestration_core::{BudgetSnapshot, TransitionCondition, TransitionSpec};
use parrot_orchestration_runtime::{MemoryControlPlane, OrchestrationControlPlane};
use parrot_orchestration_scheme_adapter::{SchemeControl, SchemeOperation};
use parrot_scheme::{Context, Error};
use parrot_workflow_core::{WorkflowDefinition, ACTIVITY};
use parrot_workflow_runtime::{workflow_registry, WorkflowRuntime};
use std::sync::atomic::{AtomicUsize, Ordering};

struct AgentStep(Arc<AtomicUsize>);

#[async_trait]
impl AgentExecutor for AgentStep {
    async fn execute(
        &self,
        _: &NodeDefinition,
        context: AgentContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(NodeResult {
            output: AgentValue::Map(BTreeMap::from([("order".into(), context.state.value)])),
            events: vec![],
        })
    }
}

fn orders(calls: Arc<AtomicUsize>) -> WorkflowRuntime {
    let any =
        AgentSchema::from_scheme_datum("any", 1, b"(any)".to_vec(), CanonicalSchema::Any).unwrap();
    let graph = GraphDefinition {
        id: "agent".into(),
        version: 1,
        input_schema: any.clone(),
        state_schema: any.clone(),
        output_schema: any.clone(),
        nodes: vec![NodeDefinition {
            id: "extract".into(),
            kind: NodeKind::Rust,
            input_schema: any.clone(),
            output_schema: any,
            state_reads: vec![],
            state_writes: vec![],
            timeout_ms: None,
            metadata: Default::default(),
        }],
        edges: vec![],
        budgets: GraphBudget {
            max_steps: 5,
            max_wall_time_ms: 2000,
            max_input_bytes: 4096,
        },
        metadata: Default::default(),
    };
    let agent = GraphRunner::new(graph)
        .unwrap()
        .with_executor("extract", Arc::new(AgentStep(calls)));
    let decision = DecisionNodeExecutor::new(RuleSet {
        id: "orders".into(),
        version: "1".into(),
        input_schema: schema("policy-input"),
        output_schema: schema("policy-output"),
        rules: vec![Rule {
            id: "approve".into(),
            priority: 1,
            predicate: Predicate::Equals {
                path: "order".into(),
                value: OrchestrationValue::text("paid"),
            },
            output: OrchestrationValue::text("approved"),
        }],
        default_output: OrchestrationValue::text("review"),
    })
    .unwrap();
    let definition = WorkflowDefinition {
        id: "orders".into(),
        version: 1,
        flow: FlowDefinition {
            id: "orders".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes: vec![
                NodeSpec {
                    kind: ACTIVITY.into(),
                    ..node("agent")
                },
                NodeSpec {
                    kind: "decision".into(),
                    ..node("decision")
                },
            ],
            transitions: vec![TransitionSpec {
                from: "agent".into(),
                to: "decision".into(),
                condition: TransitionCondition::Always,
            }],
            policies: Default::default(),
        },
        activities: vec![],
        timers: vec![],
        wait_events: vec![],
        human_tasks: vec![],
        subflows: vec![],
        compensation: Default::default(),
    };
    WorkflowRuntime::new(
        definition,
        workflow_registry(Arc::new(AgentActivity::new(Arc::new(agent))))
            .with_executor("decision", Arc::new(decision)),
    )
    .unwrap()
}

fn deploy(control: &Arc<SchemeControl>, tenant: &str) -> (parrot_scheme::Host, Context) {
    deploy_with_profile(control, tenant, parrot_scheme::ProtocolProfile::PortableV1)
}

fn deploy_with_profile(
    control: &Arc<SchemeControl>,
    tenant: &str,
    profile: parrot_scheme::ProtocolProfile,
) -> (parrot_scheme::Host, Context) {
    use SchemeOperation::*;
    let mut registry = Registry::new();
    let mut keys = Vec::new();
    for (name, op) in [
        ("start", Start),
        ("inspect", Inspect),
        ("events", Events),
        ("pause", Pause),
        ("resume", Resume),
        ("cancel", Cancel),
        ("resolve", Resolve),
    ] {
        let service = format!("orders.{name}/v1");
        let script = format!("script.{name}/v1");
        control.bind(&mut registry, &service, op).unwrap();
        let source = format!(
            r#"(import (rnrs) (parrot actor) (parrot component))
            (component-call "{service}" (request))"#
        );
        registry.scheme(&script, &[&service], &source).unwrap();
        keys.extend([service, script]);
    }
    let host = registry
        .for_tenant_with_options(
            tenant,
            parrot_scheme::HostOptions::default().with_protocol_profile(profile),
        )
        .unwrap();
    let ctx = host
        .scope(
            &keys.iter().map(String::as_str).collect::<Vec<_>>(),
            Instant::now() + Duration::from_secs(20),
        )
        .unwrap();
    (host, ctx)
}

fn args(s: &str) -> Datum {
    parrot_scheme::parse_portable_sexpr(s).unwrap()
}

async fn observe(ctx: &Context, expected: &str) -> Datum {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Datum::List(values, None)) =
                ctx.invoke("script.inspect/v1", args(r#"("42")"#)).await
            {
                if values[0] == Datum::String(expected.into()) {
                    return Datum::List(values, None);
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("state never observed")
}

fn bind(runtime: &InlineRuntime) -> (Arc<MemoryControlPlane>, Arc<SchemeControl>) {
    let plane = Arc::new(MemoryControlPlane::new(runtime.clone()));
    let control = Arc::new(
        SchemeControl::new(
            plane.clone(),
            runtime,
            "operator",
            BudgetSnapshot::new(10, 5000),
            CapabilitySet::default(),
        )
        .unwrap(),
    );
    (plane, control)
}

#[tokio::test]
async fn scheme_binds_two_graphs_to_one_authorized_actor_mailbox() {
    use parrot::thread::{ThreadActorSystem, ThreadContext};
    use parrot_api::{
        actor::{Actor, ActorState, EmptyConfig},
        address::ActorRef,
        errors::ActorError,
        types::{ActorResult, BoxedFuture, BoxedMessage},
    };
    use parrot_orchestration_parrot_adapter::{
        ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse,
    };
    use parrot_orchestration_scheme_adapter::SchemeGraphHost;
    struct ProcessOrders(Arc<AtomicUsize>);
    impl Actor for ProcessOrders {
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
            message: BoxedMessage,
            _: &'a mut Self::Context,
        ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
            Box::pin(async move {
                let request = message
                    .downcast::<ActorNodeRequest>()
                    .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
                assert!(!request.idempotency_key.is_empty());
                assert_eq!(request.input, OrchestrationValue::text("paid"));
                let count = self.0.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(Box::new(ActorNodeResponse {
                    output: OrchestrationValue::text(format!("approved-{count}")),
                }) as BoxedMessage)
            })
        }
    }
    let system = ThreadActorSystem::shared(Default::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let actor = system
        .spawn_root_typed_thread(ProcessOrders(calls.clone()), EmptyConfig)
        .await
        .unwrap();
    let adapter = Arc::new(ActorNodeAdapter::new(actor.clone_boxed()));
    let mut flow = runtime(adapter.clone()).flow().clone();
    flow.nodes[0].id = "billing".into();
    flow.nodes[0].kind = "billing.actor".into();
    flow.nodes[0].execution = ExecutionProfile::ParrotActor {
        runtime_id: "shared".into(),
    };
    let template = InlineRuntime::new(
        "shop",
        "shared",
        flow,
        NodeRegistry::default().with_executor("billing.actor", adapter),
    )
    .unwrap();
    let host = Arc::new(
        SchemeGraphHost::new(
            "shop",
            "operator",
            template,
            BudgetSnapshot::new(10, 5000),
            CapabilitySet::default(),
            2,
        )
        .unwrap(),
    );
    let mut registry = Registry::new();
    host.bind_deploy(&mut registry, "billing.deploy/v1")
        .unwrap();
    host.bind_operation(&mut registry, "billing.start/v1", SchemeOperation::Start)
        .unwrap();
    host.bind_operation(
        &mut registry,
        "billing.inspect/v1",
        SchemeOperation::Inspect,
    )
    .unwrap();
    registry
        .scheme(
            "billing.build/v1",
            &["billing.deploy/v1"],
            r#"
        (import (rnrs) (parrot component) (parrot actor))
        (component-call "billing.deploy/v1" (list (request) 1 '(("authorize" "billing")) '()))"#,
        )
        .unwrap();
    let vm = registry
        .for_tenant_with_options(
            "shop",
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let ctx = vm
        .scope(
            &[
                "billing.deploy/v1",
                "billing.build/v1",
                "billing.start/v1",
                "billing.inspect/v1",
            ],
            Instant::now() + Duration::from_secs(20),
        )
        .unwrap();
    assert!(ctx
        .invoke(
            "billing.deploy/v1",
            args(r#"("other" 1 (("a" "billing.actor")) ())"#)
        )
        .await
        .is_err());
    for (index, name) in ["checkout", "renewal"].iter().enumerate() {
        ctx.invoke("billing.build/v1", Datum::String(name.to_string()))
            .await
            .unwrap();
        ctx.invoke(
            "billing.start/v1",
            args(&format!(r#"("{name}" 1 "42" "start" "paid")"#)),
        )
        .await
        .unwrap();
        let inspect = args(&format!(r#"("{name}" 1 "42")"#));
        let expected = args(&format!(r#"("completed" "approved-{}" ())"#, index + 1));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if ctx
                    .invoke("billing.inspect/v1", inspect.clone())
                    .await
                    .ok()
                    .as_ref()
                    == Some(&expected)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn scheme_composes_and_runs_a_tenant_scoped_graph() {
    use parrot_orchestration_scheme_adapter::SchemeGraphHost;
    let calls = Arc::new(AtomicUsize::new(0));
    let template = orders(calls.clone());
    let catalog = Arc::new(
        SchemeGraphHost::new(
            "shop",
            "operator",
            template.inline_runtime().clone(),
            BudgetSnapshot::new(10, 5000),
            CapabilitySet::default(),
            1,
        )
        .unwrap(),
    );
    let make_host = |tenant: &str| {
        let mut registry = Registry::new();
        catalog
            .bind_deploy(&mut registry, "graph.deploy/v1")
            .unwrap();
        catalog
            .bind_operation(&mut registry, "graph.start/v1", SchemeOperation::Start)
            .unwrap();
        catalog
            .bind_operation(&mut registry, "graph.inspect/v1", SchemeOperation::Inspect)
            .unwrap();
        registry
            .scheme(
                "orders.build/v1",
                &["graph.deploy/v1"],
                r#"
            (import (rnrs) (parrot actor) (parrot component))
            (component-call "graph.deploy/v1"
              (list "checkout" 1 '(("extract" "agent") ("review" "decision"))
                    '(("extract" "review" "exists"))))"#,
            )
            .unwrap();
        registry
            .scheme(
                "orders.start/v1",
                &["graph.start/v1"],
                r#"
            (import (rnrs) (parrot actor) (parrot component))
            (component-call "graph.start/v1" (list "checkout" 1 "42" "new" (request)))"#,
            )
            .unwrap();
        let host = registry
            .for_tenant_with_options(
                tenant,
                parrot_scheme::HostOptions::default()
                    .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
            )
            .unwrap();
        let scope = host
            .scope(
                &[
                    "graph.deploy/v1",
                    "graph.start/v1",
                    "graph.inspect/v1",
                    "orders.build/v1",
                    "orders.start/v1",
                ],
                Instant::now() + Duration::from_secs(20),
            )
            .unwrap();
        (host, scope)
    };
    let (_host, ctx) = make_host("shop");
    let (_other, other) = make_host("another");
    let read = ctx.restrict(&["graph.inspect/v1"]).unwrap();
    let inspect = args(r#"("checkout" 1 "42")"#);
    assert!(read
        .invoke("orders.build/v1", Datum::Boolean(false))
        .await
        .is_err());
    assert!(other
        .invoke("orders.build/v1", Datum::Boolean(false))
        .await
        .is_err());
    for invalid in [
        r#"("x" 1 (("a" "root")) ())"#,
        r#"("x" 1 (("a" "agent") ("a" "decision")) ())"#,
        r#"("x" 1 (("a" "agent")) (("a" "a")))"#,
        r#"("x" 1 (("a" "agent")) (("a" "b")))"#,
        r#"("x" 1 (("a" "agent" "admin")) ())"#,
        r#"("x" 0 (("a" "agent")) ())"#,
    ] {
        assert!(
            ctx.invoke("graph.deploy/v1", args(invalid)).await.is_err(),
            "{invalid}"
        );
    }
    assert_eq!(
        ctx.invoke("orders.build/v1", Datum::Boolean(false))
            .await
            .unwrap(),
        Datum::Boolean(true)
    );
    assert!(ctx
        .invoke(
            "graph.deploy/v1",
            args(r#"("checkout" 1 (("a" "agent")) ())"#)
        )
        .await
        .is_err());
    assert!(ctx
        .invoke(
            "graph.deploy/v1",
            args(r#"("checkout" 2 (("a" "agent")) ())"#)
        )
        .await
        .is_err());
    assert_eq!(
        ctx.invoke("orders.start/v1", Datum::String("paid".into()))
            .await
            .unwrap(),
        Datum::String("accepted".into())
    );
    ctx.invoke("orders.build/v1", Datum::Boolean(false))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if read.invoke("graph.inspect/v1", inspect.clone()).await.ok()
                == Some(args(r#"("completed" "approved" ())"#))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(other.invoke("graph.inspect/v1", inspect).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn scheme_drives_workflow_agent_and_decision_without_cross_tenant_access() {
    let calls = Arc::new(AtomicUsize::new(0));
    let workflow = orders(calls.clone());
    let (plane, control) = bind(workflow.inline_runtime());
    let (host_a, a) = deploy(&control, "a");
    let (_host_b, b) = deploy(&control, "b");
    let start = args(r#"("42" "new" "paid")"#);
    let reader = a
        .restrict(&["script.inspect/v1", "orders.inspect/v1"])
        .unwrap();
    assert!(matches!(
        reader.invoke("script.start/v1", start.clone()).await,
        Err(Error::Denied)
    ));
    assert!(a
        .invoke(
            "orders.start/v1",
            args(r#"("42" "new" "paid" "forged-tenant")"#)
        )
        .await
        .is_err());
    for _ in 0..2 {
        assert_eq!(
            a.invoke("script.start/v1", start.clone()).await.unwrap(),
            Datum::String("accepted".into())
        );
    }
    assert_eq!(
        observe(&reader, "completed").await,
        args(r#"("completed" "approved" ())"#)
    );
    assert!(a
        .invoke("orders.start/v1", args(r#"("42" "new" "different")"#))
        .await
        .is_err());
    assert!(b
        .invoke("orders.inspect/v1", args(r#"("42")"#))
        .await
        .is_err());
    let events = a
        .invoke("script.events/v1", args(r#"("42" 0 64)"#))
        .await
        .unwrap();
    assert!(parrot_scheme::render_portable_sexpr(&events)
        .unwrap()
        .contains("RunCompleted"));
    assert!(a
        .invoke("orders.events/v1", args(r#"("42" 0 65)"#))
        .await
        .is_err());
    b.invoke("script.start/v1", args(r#"("42" "new" "pending")"#))
        .await
        .unwrap();
    assert_eq!(
        observe(&b, "completed").await,
        args(r#"("completed" "review" ())"#)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_ne!(control.run_id("a", "42"), control.run_id("b", "42"));
    assert!(plane
        .inspect("b", &control.run_id("a", "42"))
        .await
        .is_err());
    drop(host_a);
    assert!(matches!(
        reader.invoke("script.inspect/v1", args(r#"("42")"#)).await,
        Err(Error::Revoked)
    ));
}

#[tokio::test]
async fn exact_datum_reaches_service_and_roundtrips_through_scheme_node() {
    use parrot_orchestration_scheme_adapter::SchemeProjection::PortableDatum;
    use parrot_scheme::{HostOptions, ProtocolProfile::PortableSExpr1};
    let node_host = Registry::new()
        .build_with_options(HostOptions::default().with_protocol_profile(PortableSExpr1))
        .unwrap();
    let executor = SchemeNode::new(
        context(&node_host),
        "add.ss",
        "(import (rnrs) (parrot actor)) (+ (request) 1/3)",
    )
    .with_projection(PortableDatum, PortableDatum);
    let runtime = runtime(Arc::new(executor));
    let plane = Arc::new(MemoryControlPlane::new(runtime.clone()));
    let binding = Arc::new(
        SchemeControl::new(
            plane,
            &runtime,
            "operator",
            BudgetSnapshot::new(10, 5000),
            CapabilitySet::default(),
        )
        .unwrap()
        .with_projection(PortableDatum),
    );
    let (_host, ctx) = deploy_with_profile(&binding, "a", PortableSExpr1);
    ctx.invoke("script.start/v1", args(r#"("42" "start" 1/3)"#))
        .await
        .unwrap();
    assert_eq!(
        observe(&ctx, "completed").await,
        args(r#"("completed" 2/3 ())"#)
    );
}

#[derive(Default)]
struct Barrier {
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: AtomicUsize,
}

#[async_trait]
impl NodeExecutor for Barrier {
    async fn execute(
        &self,
        _: &NodeSpec,
        ctx: parrot_orchestration_core::NodeContext,
    ) -> Result<parrot_orchestration_core::NodeOutcome, parrot_orchestration_runtime::NodeError>
    {
        assert_eq!(ctx.tenant_id, "tenant");
        assert!(ctx.deadline_unix_ms.is_some());
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        self.release.notified().await;
        Ok(parrot_orchestration_core::NodeOutcome::Completed {
            output: ctx.input,
            state_patch: None,
        })
    }
    fn interrupted_operation_id(
        &self,
        _: &NodeSpec,
        _: &parrot_orchestration_core::NodeContext,
    ) -> Option<String> {
        Some("charge-1".into())
    }
}

#[tokio::test]
async fn scheme_cancel_preserves_unknown_until_authorized_resolution() {
    let barrier = Arc::new(Barrier::default());
    let (_, control) = bind(&runtime(barrier.clone()));
    let (_host, ctx) = deploy(&control, "tenant");
    ctx.invoke("script.start/v1", args(r#"("42" "s" "input")"#))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), barrier.started.notified())
        .await
        .unwrap();
    ctx.invoke("script.cancel/v1", args(r#"("42" "c" "lost reply")"#))
        .await
        .unwrap();
    assert_eq!(
        observe(&ctx, "unknown").await,
        args(r#"("unknown" #f ("charge-1"))"#)
    );
    let resolve = args(r#"("42" "verify" "charge-1" "paid")"#);
    let reader = ctx.restrict(&["script.resolve/v1"]).unwrap();
    assert!(reader
        .invoke("script.resolve/v1", resolve.clone())
        .await
        .is_err());
    for _ in 0..2 {
        assert_eq!(
            ctx.invoke("script.resolve/v1", resolve.clone())
                .await
                .unwrap(),
            Datum::String("completed".into())
        );
    }
    assert_eq!(
        observe(&ctx, "completed").await,
        args(r#"("completed" "paid" ())"#)
    );
    assert_eq!(barrier.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn scheme_pause_at_node_boundary_and_resume_once() {
    let barrier = Arc::new(Barrier::default());
    let mut flow = runtime(barrier.clone()).flow().clone();
    flow.nodes.push(NodeSpec {
        kind: "second".into(),
        ..node("second")
    });
    flow.transitions.push(TransitionSpec {
        from: "scheme".into(),
        to: "second".into(),
        condition: TransitionCondition::Always,
    });
    let registry = NodeRegistry::default()
        .with_executor("scheme.node", barrier.clone())
        .with_executor(
            "second",
            Arc::new(parrot_orchestration_runtime::MemoryNode::new(|ctx| {
                Ok(ctx.input)
            })),
        );
    let rt = InlineRuntime::new("orders", "shared", flow, registry).unwrap();
    let (_, control) = bind(&rt);
    let (_host, ctx) = deploy(&control, "tenant");
    ctx.invoke("script.start/v1", args(r#"("42" "s" "ok")"#))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), barrier.started.notified())
        .await
        .unwrap();
    ctx.invoke("script.pause/v1", args(r#"("42" "p" "check")"#))
        .await
        .unwrap();
    barrier.release.notify_one();
    observe(&ctx, "paused").await;
    ctx.invoke("script.resume/v1", args(r#"("42" "r")"#))
        .await
        .unwrap();
    assert_eq!(
        observe(&ctx, "completed").await,
        args(r#"("completed" "ok" ())"#)
    );
    assert_eq!(barrier.calls.load(Ordering::SeqCst), 1);
}
