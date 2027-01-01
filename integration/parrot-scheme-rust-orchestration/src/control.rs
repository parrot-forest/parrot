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

mod registration;
mod remote;
mod step;
mod subscription;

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
        ("steps", InspectSteps),
        ("resolve-step", ResolveStep),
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
async fn scheme_binds_shared_and_dedicated_actor_mailboxes_from_authorized_catalog() {
    use parrot::thread::{ThreadActorSystem, ThreadContext};
    use parrot_api::{
        actor::{Actor, ActorState, EmptyConfig},
        address::ActorRef,
        errors::ActorError,
        types::{ActorResult, BoxedFuture, BoxedMessage},
    };
    use parrot_orchestration_parrot_adapter::{
        ActorNodeRequest, ActorNodeResponse, ActorRuntimeRegistry,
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
    let systems = ActorRuntimeRegistry::default();
    let shared = systems
        .register_shared("shared", system.clone(), 2)
        .unwrap();
    let private = systems
        .dedicated("private", "shop", "shop", Default::default(), 1)
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let private_calls = Arc::new(AtomicUsize::new(0));
    let actor = system
        .spawn_root_typed_thread(ProcessOrders(calls.clone()), EmptyConfig)
        .await
        .unwrap();
    let isolated = private
        .system()
        .spawn_root_typed_thread(ProcessOrders(private_calls.clone()), EmptyConfig)
        .await
        .unwrap();
    let adapter = Arc::new(
        shared
            .bind("shop", "shop", "billing.actor", &actor.path())
            .unwrap(),
    );
    let exclusive = Arc::new(
        private
            .bind("shop", "shop", "invoice.actor", &isolated.path())
            .unwrap(),
    );
    let mut flow = runtime(adapter.clone()).flow().clone();
    flow.nodes[0].id = "billing".into();
    flow.nodes[0].kind = "billing.actor".into();
    flow.nodes[0].execution = shared.profile();
    flow.nodes.push(NodeSpec {
        id: "invoice".into(),
        kind: "invoice.actor".into(),
        execution: private.profile(),
        ..flow.nodes[0].clone()
    });
    let template = InlineRuntime::new(
        "shop",
        "checkout-host",
        flow,
        NodeRegistry::default()
            .with_executor("billing.actor", adapter)
            .with_executor("invoice.actor", exclusive),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let open = |release: &'static str| {
        let store = catalog_store(dir.path());
        let template = template.clone();
        async move {
            SchemeGraphHost::new(
                "shop",
                "operator",
                template,
                BudgetSnapshot::new(10, 5000),
                CapabilitySet::default(),
                3,
            )
            .unwrap()
            .with_durable_catalog(release, store.clone(), store.clone(), store)
            .await
        }
    };
    let host = Arc::new(open("catalog-1").await.unwrap());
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
        (component-call "billing.deploy/v1"
          (list (car (request)) 1 (list (list "authorize" (cadr (request)))) '()))"#,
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
    for denied in [
        "billing.actor",
        "invoice.actor",
        "private",
        &isolated.path(),
        "parrot://other/billing",
    ] {
        assert!(ctx
            .invoke(
                "billing.build/v1",
                args(&format!(r#"("other" "{denied}")"#))
            )
            .await
            .is_err());
    }
    for (name, binding, index) in [
        ("checkout", "billing", 1),
        ("invoices", "invoice", 1),
        ("renewal", "billing", 2),
    ] {
        ctx.invoke(
            "billing.build/v1",
            args(&format!(r#"("{name}" "{binding}")"#)),
        )
        .await
        .unwrap();
        ctx.invoke(
            "billing.start/v1",
            args(&format!(r#"("{name}" 1 "42" "start" "paid")"#)),
        )
        .await
        .unwrap();
        let inspect = args(&format!(r#"("{name}" 1 "42")"#));
        let expected = args(&format!(r#"("completed" "approved-{index}" ())"#));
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
        if binding == "invoice" {
            assert_eq!(private_calls.load(Ordering::SeqCst), 1);
            systems
                .shutdown("private", Duration::from_secs(1))
                .await
                .unwrap();
            assert!(private.system().is_shutting_down());
            assert!(!system.is_shutting_down());
        }
    }
    assert!(open("new-bindings").await.is_err());
    let restored = Arc::new(open("catalog-1").await.unwrap());
    let (_vm, reloaded) = catalog_scope(restored, "shop");
    assert_eq!(
        reloaded
            .invoke("graph.inspect/v1", args(r#"("invoices" 1 "42")"#))
            .await
            .unwrap(),
        args(r#"("completed" "approved-1" ())"#)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(private_calls.load(Ordering::SeqCst), 1);
    systems
        .shutdown("shared", Duration::from_secs(1))
        .await
        .unwrap();
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn durable_catalog_lease_configuration_is_fixed_before_open() {
    let template = || catalog_template(Arc::new(AtomicUsize::new(0)), "operator", 1);
    for ttl in [0, 1] {
        assert!(template().with_idempotency_lease_ttl_ms(ttl).is_err());
    }
    let root = tempfile::tempdir().unwrap();
    let store = catalog_store(root.path());
    let graph = template()
        .with_idempotency_lease_ttl_ms(500)
        .unwrap()
        .with_durable_catalog("orders-1", store.clone(), store.clone(), store)
        .await
        .unwrap();
    assert!(graph.with_idempotency_lease_ttl_ms(1_000).is_err());
}

#[tokio::test]
async fn durable_catalog_process_exits_before_start_receipt() {
    use parrot_orchestration_durable::FileIdempotencyStore;
    use parrot_orchestration_runtime::{
        DurableError, IdempotencyLease, IdempotencyStore, RunResult,
    };
    const START_TTL_MS: u64 = 5_000;
    const CRASH_TTL_MS: u64 = 1_500;
    struct ExitOnCommit(FileIdempotencyStore, Arc<AtomicUsize>);
    #[async_trait]
    impl IdempotencyStore for ExitOnCommit {
        async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
            self.0.get(key).await
        }
        async fn put(&self, _: String, _: RunResult) -> Result<(), DurableError> {
            panic!("unfenced put")
        }
        async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
            self.0.claim_lease(key).await
        }
        async fn renew_lease(
            &self,
            lease: &IdempotencyLease,
            ttl_ms: u64,
        ) -> Result<IdempotencyLease, DurableError> {
            self.0.renew_lease(lease, ttl_ms).await
        }
        async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
            self.0.release_lease(lease).await
        }
        async fn put_lease(
            &self,
            lease: &IdempotencyLease,
            result: RunResult,
        ) -> Result<(), DurableError> {
            assert_eq!(result.output, OrchestrationValue::text("approved"));
            assert_eq!(self.1.load(Ordering::SeqCst), 1);
            // Only shorten the real file lease once startup and checkpoint I/O
            // have finished. The next process must still wait for its expiry.
            self.0.renew_lease(lease, CRASH_TTL_MS).await.unwrap();
            std::process::exit(75);
        }
    }
    const CHILD: &str = "PARROT_TEST_RECEIPT_EXIT_DIR";
    let writer = std::env::var_os(CHILD);
    let temp = tempfile::tempdir().unwrap();
    let dir = writer
        .as_deref()
        .map(std::path::Path::new)
        .unwrap_or(temp.path());
    let store = catalog_store(dir);
    let ledger = FileIdempotencyStore::new(dir.join("receipts")).with_lease_ttl_ms(START_TTL_MS);
    let calls = Arc::new(AtomicUsize::new(0));
    let start = args(r#"("checkout" 1 "42" "new" "paid")"#);
    if writer.is_some() {
        let graph = catalog_template(calls.clone(), "operator", 1)
            .with_idempotency_lease_ttl_ms(START_TTL_MS)
            .unwrap()
            .with_durable_catalog(
                "orders-1",
                store.clone(),
                store,
                Arc::new(ExitOnCommit(ledger, calls)),
            )
            .await
            .unwrap();
        let (_host, ctx) = catalog_scope(Arc::new(graph), "shop");
        ctx.invoke("graph.deploy/v1", args(CHECKOUT)).await.unwrap();
        ctx.invoke("graph.start/v1", start).await.unwrap();
        tokio::time::sleep(Duration::from_secs(8)).await;
        panic!("writer did not reach the receipt boundary");
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "control::durable_catalog_process_exits_before_start_receipt",
            "--nocapture",
        ])
        .env(CHILD, dir)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(75),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let ledger = Arc::new(ledger);
    let mut attempt = 0;
    for replay in [false, true] {
        let graph = catalog_template(calls.clone(), "operator", 1)
            .with_idempotency_lease_ttl_ms(START_TTL_MS)
            .unwrap()
            .with_durable_catalog("orders-1", store.clone(), store.clone(), ledger.clone())
            .await
            .unwrap();
        let (_host, ctx) = catalog_scope(Arc::new(graph), "shop");
        assert_eq!(
            ctx.invoke("graph.inspect/v1", args(r#"("checkout" 1 "42")"#))
                .await
                .unwrap(),
            args(r#"("completed" "approved" ())"#)
        );
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                attempt += 1;
                let retry = args(&format!(
                    r#"("checkout" 1 "42" "reconcile-{attempt}" "paid")"#
                ));
                match ctx.invoke("graph.start/v1", retry).await {
                    Ok(status) => {
                        assert_eq!(status, Datum::String("completed".into()));
                        break;
                    }
                    Err(Error::Component(reason)) if !replay && reason == "command rejected" => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(error) => {
                        panic!("unexpected receipt error on attempt {attempt}: {error:?}")
                    }
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn durable_catalog_restart_replays_completed_order_without_redeploy() {
    const ROOT: &str = "PARROT_TEST_GRAPH_CATALOG_DIR";
    if let Some(dir) = std::env::var_os(ROOT) {
        let store = catalog_store(std::path::Path::new(&dir));
        let calls = Arc::new(AtomicUsize::new(0));
        let graph = catalog_template(calls.clone(), "operator", 1)
            .with_durable_catalog("orders-1", store.clone(), store.clone(), store.clone())
            .await
            .unwrap();
        let (_host, ctx) = catalog_scope(Arc::new(graph), "shop");
        let start = args(r#"("checkout" 1 "42" "new" "paid")"#);
        let inspect = args(r#"("checkout" 1 "42")"#);
        let completed = args(r#"("completed" "approved" ())"#);
        if std::env::var_os("PARROT_TEST_GRAPH_WRITER").is_some() {
            ctx.invoke("graph.deploy/v1", args(CHECKOUT)).await.unwrap();
            assert_eq!(
                ctx.invoke("graph.start/v1", start.clone()).await.unwrap(),
                Datum::String("accepted".into())
            );
            tokio::time::timeout(Duration::from_secs(6), async {
                loop {
                    if ctx.invoke("graph.inspect/v1", inspect.clone()).await.ok()
                        == Some(completed.clone())
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            // Observe the durable completion receipt through a fresh control plane.
            let mut attempt = 0;
            tokio::time::timeout(Duration::from_secs(6), async {
                loop {
                    let probe = catalog_template(calls.clone(), "operator", 1)
                        .with_durable_catalog(
                            "orders-1",
                            store.clone(),
                            store.clone(),
                            store.clone(),
                        )
                        .await
                        .unwrap();
                    let (_host, probe) = catalog_scope(Arc::new(probe), "shop");
                    attempt += 1;
                    let retry = args(&format!(r#"("checkout" 1 "42" "probe-{attempt}" "paid")"#));
                    if probe.invoke("graph.start/v1", retry).await.ok()
                        == Some(Datum::String("completed".into()))
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(
                ctx.invoke("graph.inspect/v1", inspect).await.unwrap(),
                completed
            );
            assert_eq!(
                ctx.invoke("graph.start/v1", start).await.unwrap(),
                Datum::String("accepted".into())
            );
            assert_eq!(
                ctx.invoke(
                    "graph.start/v1",
                    args(r#"("checkout" 1 "42" "retry" "paid")"#)
                )
                .await
                .unwrap(),
                Datum::String("completed".into())
            );
            assert!(ctx
                .invoke(
                    "graph.start/v1",
                    args(r#"("checkout" 1 "42" "changed" "unpaid")"#)
                )
                .await
                .is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    for writer in [true, false] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "control::durable_catalog_restart_replays_completed_order_without_redeploy",
                "--nocapture",
            ])
            .env(ROOT, dir.path())
            .env_remove("PARROT_TEST_GRAPH_WRITER");
        if writer {
            child.env("PARROT_TEST_GRAPH_WRITER", "1");
        }
        let result = child.output().unwrap();
        let log = String::from_utf8_lossy(&result.stdout);
        assert!(
            result.status.success() && log.contains("1 passed"),
            "{log} {}",
            String::from_utf8_lossy(&result.stderr)
        );
        println!("writer={writer} {log}");
    }
}

const CHECKOUT: &str =
    r#"("checkout" 1 (("extract" "agent") ("review" "decision")) (("extract" "review" "exists")))"#;

fn catalog_store(
    dir: &std::path::Path,
) -> Arc<parrot_orchestration_durable::FileDurableServiceStore> {
    Arc::new(
        parrot_orchestration_durable::FileDurableServiceStore::new_scoped(
            dir,
            &parrot_orchestration_runtime::DurableNamespace::new("shop", "local", "shop", "graphs"),
        ),
    )
}

fn catalog_template(
    calls: Arc<AtomicUsize>,
    actor: &str,
    limit: usize,
) -> parrot_orchestration_scheme_adapter::SchemeGraphHost {
    parrot_orchestration_scheme_adapter::SchemeGraphHost::new(
        "shop",
        actor,
        orders(calls).inline_runtime().clone(),
        BudgetSnapshot::new(10, 5000),
        CapabilitySet::default(),
        limit,
    )
    .unwrap()
}

fn catalog_scope(
    graph: Arc<parrot_orchestration_scheme_adapter::SchemeGraphHost>,
    tenant: &str,
) -> (parrot_scheme::Host, Context) {
    let mut registry = Registry::new();
    graph.bind_deploy(&mut registry, "graph.deploy/v1").unwrap();
    graph
        .bind_operation(&mut registry, "graph.start/v1", SchemeOperation::Start)
        .unwrap();
    graph
        .bind_operation(&mut registry, "graph.inspect/v1", SchemeOperation::Inspect)
        .unwrap();
    let host = registry
        .for_tenant_with_options(
            tenant,
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let ctx = host
        .scope(
            &["graph.deploy/v1", "graph.start/v1", "graph.inspect/v1"],
            Instant::now() + Duration::from_secs(20),
        )
        .unwrap();
    (host, ctx)
}

#[tokio::test]
async fn schema_pin_rejects_reopening_catalog_under_different_revision() {
    use parrot_orchestration_core::SchemaRegistry;
    use parrot_orchestration_scheme_adapter::{SchemeGraphHost, SchemeSchema};
    let root = tempfile::tempdir().unwrap();
    let open = |revision| {
        let store = catalog_store(root.path());
        let snapshot = SchemaRegistry::default()
            .deployment_snapshot("shop", revision)
            .unwrap();
        let registry = SchemeSchema::restore_registry(
            snapshot.as_bytes(),
            snapshot.digest(),
            "shop",
            revision,
        )
        .unwrap();
        let template = orders(Arc::new(AtomicUsize::new(0)))
            .inline_runtime()
            .clone()
            .with_schema_registry(Arc::new(registry))
            .unwrap();
        SchemeGraphHost::new(
            "shop",
            "operator",
            template,
            BudgetSnapshot::new(10, 5000),
            CapabilitySet::default(),
            1,
        )
        .unwrap()
        .with_durable_catalog("orders-1", store.clone(), store.clone(), store)
    };
    let graph = Arc::new(open(1).await.unwrap());
    let (_host, ctx) = catalog_scope(graph, "shop");
    ctx.invoke("graph.deploy/v1", args(CHECKOUT)).await.unwrap();
    assert!(matches!(open(2).await, Err(Error::Integrity)));
    open(1).await.unwrap();
}

#[tokio::test]
async fn durable_catalog_concurrent_replicas_bind_once_and_reject_policy_drift() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let open = |actor: &'static str, release: &'static str| {
        let store = catalog_store(dir.path());
        let template = catalog_template(calls.clone(), actor, 1);
        async move {
            template
                .with_durable_catalog(release, store.clone(), store.clone(), store)
                .await
        }
    };
    let first = Arc::new(open("operator", "orders-1").await.unwrap());
    let second = Arc::new(open("operator", "orders-1").await.unwrap());
    let (_foreign, foreign) = catalog_scope(first.clone(), "elsewhere");
    let (_one, one) = catalog_scope(first, "shop");
    let (_two, two) = catalog_scope(second, "shop");
    assert!(foreign
        .invoke("graph.deploy/v1", args(CHECKOUT))
        .await
        .is_err());
    let (a, b) = tokio::join!(
        one.invoke("graph.deploy/v1", args(CHECKOUT)),
        two.invoke("graph.deploy/v1", args(CHECKOUT))
    );
    assert_eq!(a.unwrap(), Datum::Boolean(true));
    assert_eq!(b.unwrap(), Datum::Boolean(true));
    assert!(open("operator", "orders-2").await.is_err());
    assert!(open("revoked", "orders-1").await.is_err());
    let (_third, third) = catalog_scope(
        Arc::new(open("operator", "orders-1").await.unwrap()),
        "shop",
    );
    assert!(third
        .invoke(
            "graph.deploy/v1",
            args(r#"("checkout" 1 (("a" "agent")) ())"#)
        )
        .await
        .is_err());
    assert!(third
        .invoke("graph.deploy/v1", args(r#"("new" 1 (("a" "agent")) ())"#))
        .await
        .is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn durable_catalog_last_slot_has_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let open = || async {
        let store = catalog_store(dir.path());
        let graph = catalog_template(Arc::default(), "operator", 1)
            .with_durable_catalog("orders-1", store.clone(), store.clone(), store)
            .await
            .unwrap();
        catalog_scope(Arc::new(graph), "shop")
    };
    let (_one, one) = open().await;
    let (_two, two) = open().await;
    let alt = r#"("alt" 1 (("a" "agent")) ())"#;
    let (a, b) = tokio::join!(
        one.invoke("graph.deploy/v1", args(CHECKOUT)),
        two.invoke("graph.deploy/v1", args(alt))
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let (_third, third) = open().await;
    assert_eq!(
        third
            .invoke("graph.deploy/v1", args(CHECKOUT))
            .await
            .is_ok(),
        a.is_ok()
    );
    assert_eq!(
        third.invoke("graph.deploy/v1", args(alt)).await.is_ok(),
        b.is_ok()
    );
}

#[tokio::test]
async fn durable_catalog_lost_ack_corruption_and_revocation() {
    use parrot_orchestration_core::{EventKind, OrchestrationEvent};
    use parrot_orchestration_runtime::{
        AtomicEventStore, DurableError, EventStore, MemoryEventStore,
    };
    #[derive(Default)]
    struct LostAck {
        store: MemoryEventStore,
        attempts: AtomicUsize,
        corrupt: std::sync::atomic::AtomicBool,
    }
    impl AtomicEventStore for LostAck {}
    #[async_trait]
    impl EventStore for LostAck {
        async fn read(&self, run: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
            let mut events = self.store.read(run).await?;
            if self.corrupt.load(Ordering::SeqCst) {
                events[0].payload = Some(OrchestrationValue::Bytes(b"()".to_vec()));
            }
            Ok(events)
        }
        async fn append(&self, _: OrchestrationEvent) -> Result<(), DurableError> {
            panic!("unconditional publication")
        }
        async fn append_batch_if(
            &self,
            run: &str,
            seq: u64,
            events: Vec<OrchestrationEvent>,
        ) -> Result<(), DurableError> {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].kind, EventKind::GraphDeployed);
            let payload = events[0].payload.as_ref().unwrap();
            assert_eq!(decode_portable_datum(payload).unwrap(), args(CHECKOUT));
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            if attempt != 0 {
                self.store.append_batch_if(run, seq, events).await?;
            }
            Err(DurableError::Unknown {
                operation_id: run.into(),
                reason: "reply lost".into(),
            })
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let store = catalog_store(dir.path());
    let log = Arc::new(LostAck::default());
    let grants = CapabilitySet::default().grant("orders.read");
    let runtime = orders(Arc::default())
        .inline_runtime()
        .clone()
        .with_capabilities(grants.clone());
    let template = |runtime, grants| {
        parrot_orchestration_scheme_adapter::SchemeGraphHost::new(
            "shop",
            "operator",
            runtime,
            BudgetSnapshot::new(10, 5000),
            grants,
            1,
        )
        .unwrap()
        .with_durable_catalog("orders-1", log.clone(), store.clone(), store.clone())
    };
    let graph = template(runtime.clone(), grants.clone()).await.unwrap();
    let (_host, ctx) = catalog_scope(Arc::new(graph), "shop");
    assert!(matches!(
        ctx.invoke("graph.deploy/v1", args(CHECKOUT)).await,
        Err(Error::OutcomeUnknown)
    ));
    for _ in 0..2 {
        assert_eq!(
            ctx.invoke("graph.deploy/v1", args(CHECKOUT)).await.unwrap(),
            Datum::Boolean(true)
        );
    }
    assert_eq!(log.attempts.load(Ordering::SeqCst), 2);
    assert!(template(runtime.clone(), CapabilitySet::default())
        .await
        .is_err());
    let mut changed = runtime.flow().clone();
    changed.nodes[0].input_schema.version += 1;
    let drift = runtime.deploy_flow(changed).unwrap();
    assert!(template(drift, grants.clone()).await.is_err());
    template(runtime.clone(), grants.clone()).await.unwrap();
    log.corrupt.store(true, Ordering::SeqCst);
    assert!(matches!(
        template(runtime, grants).await,
        Err(Error::Integrity)
    ));
}

#[tokio::test]
async fn scheme_loop_header_obeys_host_budget_and_exits() {
    use parrot_orchestration_core::{NodeContext, NodeOutcome, OrchestrationValue as V};
    use parrot_orchestration_runtime::NodeError;
    use parrot_orchestration_scheme_adapter::SchemeGraphHost;
    #[derive(Default)]
    struct Count(AtomicUsize);
    #[async_trait]
    impl NodeExecutor for Count {
        async fn execute(&self, node: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            let done = node.id == "repeat" && self.0.fetch_add(1, Ordering::SeqCst) > 0;
            Ok(NodeOutcome::Completed {
                output: V::text(if done { "done" } else { "next" }),
                state_patch: None,
            })
        }
    }
    let counter = Arc::new(Count::default());
    let mut template = runtime(counter.clone()).flow().clone();
    template.policies.allow_cycles = true;
    let runner = InlineRuntime::new(
        "scheme-consumer",
        "shared-scheme-runtime",
        template,
        NodeRegistry::default().with_executor("scheme.node", counter.clone()),
    )
    .unwrap();
    let host = Arc::new(
        SchemeGraphHost::new(
            "shop",
            "operator",
            runner,
            BudgetSnapshot::new(8, 3000),
            CapabilitySet::default(),
            1,
        )
        .unwrap(),
    );
    let mut registry = Registry::new();
    host.bind_deploy(&mut registry, "graph.deploy/v1").unwrap();
    host.bind_operation(&mut registry, "graph.start/v1", SchemeOperation::Start)
        .unwrap();
    host.bind_operation(&mut registry, "graph.inspect/v1", SchemeOperation::Inspect)
        .unwrap();
    registry
        .scheme(
            "test.deploy/v1",
            &["graph.deploy/v1"],
            r#"
        (import (rnrs) (parrot actor) (parrot component))
        (component-call "graph.deploy/v1"
            '("cycle" 1 (("source" "scheme") ("repeat" "scheme" "loop" "visits" 2 #f))
               (("source" "repeat") ("repeat" "repeat" "equals" "next"))))"#,
        )
        .unwrap();
    let service = registry
        .for_tenant_with_options(
            "shop",
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let ctx = service
        .scope(
            &[
                "graph.deploy/v1",
                "test.deploy/v1",
                "graph.start/v1",
                "graph.inspect/v1",
            ],
            Instant::now() + Duration::from_secs(20),
        )
        .unwrap();
    for options in ["", r#""loop" "visits" 0 #f"#, r#""loop" "visits" 9 #f"#] {
        let definition =
            format!(r#"("bad" 1 (("a" "scheme") ("b" "scheme" {options})) (("a" "b") ("b" "b")))"#);
        assert!(ctx
            .invoke("graph.deploy/v1", args(&definition))
            .await
            .is_err());
    }
    assert_eq!(
        ctx.invoke("test.deploy/v1", Datum::Boolean(false))
            .await
            .unwrap(),
        Datum::Boolean(true)
    );
    assert_eq!(
        ctx.invoke(
            "graph.start/v1",
            args(r#"("cycle" 1 "order" "order" "start")"#)
        )
        .await
        .unwrap(),
        Datum::String("accepted".into())
    );
    let query = args(r#"("cycle" 1 "order")"#);
    let expected = args(r#"("completed" "done" ())"#);
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if ctx.invoke("graph.inspect/v1", query.clone()).await.ok() == Some(expected.clone()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(counter.0.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn scheme_routes_state_event_and_failure_in_one_graph() {
    use parrot_orchestration_core::{NodeContext, NodeFailure, NodeOutcome, StatePatch};
    use parrot_orchestration_runtime::{AcceptedInput, NodeError};
    use parrot_orchestration_scheme_adapter::SchemeGraphHost;
    struct Probe;
    #[async_trait]
    impl NodeExecutor for Probe {
        async fn accepted_input(&self, ctx: &NodeContext) -> Result<AcceptedInput, NodeError> {
            if ctx.node_id == "source" && ctx.input == OrchestrationValue::text("event") {
                return Ok(AcceptedInput {
                    receipt_id: Some(format!("{}-receipt", ctx.run_id)),
                    event_type: Some("order.paid".into()),
                });
            }
            Ok(AcceptedInput::default())
        }
        async fn execute(
            &self,
            node: &NodeSpec,
            ctx: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            use OrchestrationValue as V;
            if node.id != "source" {
                if node.id == "merged" {
                    assert_eq!(ctx.input, V::List(vec![V::text("late"), V::text("early")]));
                } else if node.id == "caught" {
                    assert!(matches!(&ctx.input,V::Map(m) if m["code"]==V::text("declined")));
                } else {
                    assert_eq!(ctx.input, V::text("order.paid"));
                }
                return Ok(NodeOutcome::Completed {
                    output: V::text(node.id.clone()),
                    state_patch: None,
                });
            }
            if ctx.input == V::text("failed") {
                return Ok(NodeOutcome::Failed(NodeFailure {
                    code: "declined".into(),
                    message: "declined".into(),
                    retryable: false,
                }));
            }
            let value = if ctx.input == V::text("exists") {
                V::Map(BTreeMap::from([("flag".into(), V::Null)]))
            } else {
                V::Map(BTreeMap::from([("a/b".into(), V::List(vec![ctx.input]))]))
            };
            Ok(NodeOutcome::Completed {
                output: V::text("order.paid"),
                state_patch: Some(StatePatch { value }),
            })
        }
    }
    let graph = Arc::new(
        SchemeGraphHost::new(
            "shop",
            "operator",
            runtime(Arc::new(Probe)),
            BudgetSnapshot::new(10, 2000),
            CapabilitySet::default(),
            1,
        )
        .unwrap(),
    );
    let mut registry = Registry::new();
    graph.bind_deploy(&mut registry, "graph.deploy/v1").unwrap();
    graph
        .bind_operation(&mut registry, "graph.start/v1", SchemeOperation::Start)
        .unwrap();
    graph
        .bind_operation(&mut registry, "graph.inspect/v1", SchemeOperation::Inspect)
        .unwrap();
    registry
        .scheme(
            "test.deploy/v1",
            &["graph.deploy/v1"],
            r#"
        (import (rnrs) (parrot actor) (parrot component))
        (component-call "graph.deploy/v1"
          '("rules" 1 (("source" "scheme") ("equal" "scheme") ("exists" "scheme")
                       ("paid" "scheme") ("caught" "scheme") ("late" "scheme")
                       ("early" "scheme") ("merged" "scheme" "join" "quorum" 2))
             (("source" "equal" "state-equals" "/a~1b/0" "match")
              ("source" "exists" "state-exists" "/flag")
              ("source" "paid" "event-accepted" "order.paid")
              ("source" "caught" "priority" 7 "failure")
              ("source" "late" "priority" 20 "state-equals" "/a~1b/0" "ranked")
              ("source" "early" "priority" 0 "state-equals" "/a~1b/0" "ranked")
              ("early" "merged" "priority" 5)
              ("late" "merged" "priority" 1))))"#,
        )
        .unwrap();
    registry
        .scheme(
            "test.start/v1",
            &["graph.start/v1"],
            r#"
        (import (rnrs) (parrot actor) (parrot component))
        (component-call "graph.start/v1" (list "rules" 1 (request) (request) (request)))"#,
        )
        .unwrap();
    let host = registry
        .for_tenant_with_options(
            "shop",
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let ctx = host
        .scope(
            &[
                "graph.deploy/v1",
                "graph.start/v1",
                "graph.inspect/v1",
                "test.deploy/v1",
                "test.start/v1",
            ],
            Instant::now() + Duration::from_secs(20),
        )
        .unwrap();
    for bad in [
        r#"("bad" 1 (("x" "scheme") ("y" "scheme")) (("x" "y" "state-exists" "/a~9")))"#,
        r#"("bad" 1 (("x" "scheme") ("y" "scheme")) (("x" "y" "event-accepted" "")))"#,
        r#"("bad" 1 (("x" "scheme") ("y" "scheme") ("z" "scheme" "join" "quorum" 3)) (("x" "z") ("y" "z")))"#,
        r#"("bad" 1 (("x" "scheme") ("y" "scheme") ("z" "scheme" "join" "custom" "forbidden")) (("x" "z") ("y" "z")))"#,
        r#"("bad" 1 (("x" "scheme") ("y" "scheme")) (("x" "y" "priority" -1)))"#,
        r#"("bad" 1 (("x" "scheme") ("y" "scheme")) (("x" "y" "priority" 4294967296)))"#,
        r#"("bad" 1 (("x" "scheme") ("y" "scheme") ("z" "scheme")) (("x" "y" "priority" 1) ("x" "z" "priority" 1)))"#,
    ] {
        assert!(ctx.invoke("graph.deploy/v1", args(bad)).await.is_err());
    }
    assert_eq!(
        ctx.invoke("test.deploy/v1", Datum::Boolean(false))
            .await
            .unwrap(),
        Datum::Boolean(true)
    );
    for (input, expected) in [
        ("match", "equal"),
        ("exists", "exists"),
        ("event", "paid"),
        ("failed", "caught"),
        ("ranked", "merged"),
        ("plain", "order.paid"),
    ] {
        assert_eq!(
            ctx.invoke("test.start/v1", Datum::String(input.into()))
                .await
                .unwrap(),
            Datum::String("accepted".into())
        );
        let inspect = args(&format!(r#"("rules" 1 "{input}")"#));
        let expected = args(&format!(r#"("completed" "{expected}" ())"#));
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if ctx.invoke("graph.inspect/v1", inspect.clone()).await.ok()
                    == Some(expected.clone())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("unexpected routing for {input}"));
    }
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
    let cancel = args(r#"("42" "c" "lost reply")"#);
    assert_eq!(
        ctx.invoke("script.cancel/v1", cancel.clone())
            .await
            .unwrap(),
        Datum::String("accepted".into())
    );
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
    assert_eq!(
        ctx.invoke("script.cancel/v1", cancel).await.unwrap(),
        Datum::String("accepted".into())
    );
    observe(&ctx, "completed").await;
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
    let pause = args(r#"("42" "p" "check")"#);
    assert_eq!(
        ctx.invoke("script.pause/v1", pause.clone()).await.unwrap(),
        Datum::String("accepted".into())
    );
    barrier.release.notify_one();
    observe(&ctx, "paused").await;
    assert_eq!(
        ctx.invoke("script.pause/v1", pause).await.unwrap(),
        Datum::String("accepted".into())
    );
    ctx.invoke("script.resume/v1", args(r#"("42" "r")"#))
        .await
        .unwrap();
    assert_eq!(
        observe(&ctx, "completed").await,
        args(r#"("completed" "ok" ())"#)
    );
    assert_eq!(barrier.calls.load(Ordering::SeqCst), 1);
}
