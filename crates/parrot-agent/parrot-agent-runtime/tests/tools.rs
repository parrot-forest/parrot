use async_trait::async_trait;
use parrot_agent_core::{
    AgentSchema, AgentValue, CanonicalSchema, CapabilityPolicy, EffectClass, ToolCall,
    ToolCapabilities, ToolDefinition,
};
use parrot_agent_runtime::{EventBus, ToolExecutor, ToolPolicy, ToolRegistry, ToolRunner};
use std::collections::BTreeMap;
#[cfg(feature = "postgres")]
#[path = "tools/turn_budget.rs"]
mod turn_budget;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

struct EchoTool {
    calls: Arc<AtomicUsize>,
}

struct SlowTool;
#[async_trait]
impl ToolExecutor for SlowTool {
    async fn execute(&self, call: ToolCall) -> Result<AgentValue, parrot_agent_core::ToolError> {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        Ok(call.input)
    }
}
#[async_trait]
impl ToolExecutor for EchoTool {
    async fn execute(&self, call: ToolCall) -> Result<AgentValue, parrot_agent_core::ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(call.input)
    }
}

fn definition() -> ToolDefinition {
    let schema =
        AgentSchema::from_scheme_datum("tool", 1, b"(any)".to_vec(), CanonicalSchema::Any).unwrap();
    ToolDefinition {
        name: "echo".into(),
        version: "1".into(),
        description: "echo".into(),
        input_schema: schema.clone(),
        output_schema: Some(schema),
        capabilities: ToolCapabilities::default(),
        timeout_ms: None,
        approval_policy: parrot_agent_core::ApprovalPolicy::Never,
        effect_class: EffectClass::ReadOnly,
    }
}

#[tokio::test]
async fn tool_runner_deduplicates_same_idempotency_key_and_rejects_conflict() {
    let calls = Arc::new(AtomicUsize::new(0));
    let registry = ToolRegistry::default();
    registry
        .register(
            definition(),
            Arc::new(EchoTool {
                calls: calls.clone(),
            }),
        )
        .unwrap();
    let runner = ToolRunner::new(registry);
    let make_call = |input: AgentValue, key: &str| ToolCall {
        call_id: key.into(),
        tool: definition(),
        input,
        messages: Vec::new(),
        metadata: BTreeMap::new(),
        idempotency_key: Some(key.into()),
    };
    assert_eq!(
        runner
            .call(make_call(AgentValue::Integer(1), "k"))
            .await
            .unwrap(),
        AgentValue::Integer(1)
    );
    assert_eq!(
        runner
            .call(make_call(AgentValue::Integer(1), "k"))
            .await
            .unwrap(),
        AgentValue::Integer(1)
    );
    assert!(matches!(
        runner.call(make_call(AgentValue::Integer(2), "k")).await,
        Err(parrot_agent_runtime::ToolRuntimeError::IdempotencyConflict(
            _
        ))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn event_bus_preserves_event_order_for_subscribers() {
    let bus = EventBus::new(4);
    let mut receiver = bus.subscribe();
    bus.publish(parrot_agent_core::AgentEvent::Progress {
        event_id: "1".into(),
        run_id: "r".into(),
        completed: 1,
        total: Some(2),
        message: None,
    })
    .unwrap();
    bus.publish(parrot_agent_core::AgentEvent::Progress {
        event_id: "2".into(),
        run_id: "r".into(),
        completed: 2,
        total: Some(2),
        message: None,
    })
    .unwrap();
    assert_eq!(
        receiver.recv().await.unwrap().kind(),
        parrot_agent_core::EventKind::Progress
    );
    assert_eq!(
        receiver.recv().await.unwrap().kind(),
        parrot_agent_core::EventKind::Progress
    );
}

#[tokio::test]
async fn tool_runner_enforces_definition_timeout() {
    let mut definition = definition();
    definition.timeout_ms = Some(1);
    let registry = ToolRegistry::default();
    registry
        .register(definition.clone(), Arc::new(SlowTool))
        .unwrap();
    let runner = ToolRunner::new(registry);
    let call = ToolCall {
        call_id: "timeout".into(),
        tool: definition,
        input: AgentValue::Null,
        messages: Vec::new(),
        metadata: BTreeMap::new(),
        idempotency_key: None,
    };
    assert!(matches!(
        runner.call(call).await,
        Err(parrot_agent_runtime::ToolRuntimeError::Tool(
            parrot_agent_core::ToolError::TimedOut
        ))
    ));
}

#[tokio::test]
async fn new_runner_after_restart_uses_file_ledger() {
    use parrot_agent_durable::FileStore;
    let root = std::env::temp_dir().join(format!(
        "agent-ledger-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    let reg = ToolRegistry::default();
    let call = write_call();
    reg.register(
        call.tool.clone(),
        Arc::new(EchoTool {
            calls: calls.clone(),
        }),
    )
    .unwrap();
    for _ in 0..2 {
        let runner = ToolRunner::new(reg.clone())
            .with_ledger(Arc::new(FileStore::open(&root).unwrap()))
            .with_approval(|_, _| true);
        assert_eq!(runner.call(call.clone()).await.unwrap(), AgentValue::Null);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn invalid_input_prevents_dispatch_and_invalid_output_is_not_retried() {
    let reg = ToolRegistry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut c = write_call();
    c.tool.input_schema =
        AgentSchema::from_scheme_datum("in", 1, b"(integer)".to_vec(), CanonicalSchema::Integer)
            .unwrap();
    c.tool.output_schema = Some(
        AgentSchema::from_scheme_datum("out", 1, b"(string)".to_vec(), CanonicalSchema::String)
            .unwrap(),
    );
    reg.register(
        c.tool.clone(),
        Arc::new(EchoTool {
            calls: calls.clone(),
        }),
    )
    .unwrap();
    let r = ToolRunner::new(reg).with_approval(|_, _| true);
    assert!(r.call(c.clone()).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    c.input = AgentValue::Integer(1);
    assert!(r.call(c.clone()).await.is_err());
    assert!(r.call(c).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

fn write_call() -> ToolCall {
    let mut tool = definition();
    tool.effect_class = EffectClass::NonIdempotentWrite;
    tool.approval_policy = parrot_agent_core::ApprovalPolicy::BeforeSideEffect;
    ToolCall {
        call_id: "c".into(),
        tool,
        input: AgentValue::Null,
        messages: vec![],
        metadata: Default::default(),
        idempotency_key: Some("k".into()),
    }
}

#[tokio::test]
async fn conflicting_request_cannot_resolve_another_pending_effect() {
    let ledger = Arc::new(parrot_agent_durable::MemoryIdempotencyStore::default());
    let reg = ToolRegistry::default();
    let mut call = write_call();
    call.tool.timeout_ms = Some(1);
    reg.register(call.tool.clone(), Arc::new(SlowTool)).unwrap();
    let runner = || {
        ToolRunner::new(reg.clone())
            .with_ledger(ledger.clone())
            .with_approval(|_, _| true)
    };
    let first = runner();
    assert!(first.call(call.clone()).await.is_err());
    let mut changed = call.clone();
    changed.input = AgentValue::Integer(3);
    let peer = runner();
    assert!(peer.call(changed.clone()).await.is_err());
    assert!(peer
        .reconcile(&changed, AgentValue::Integer(7))
        .await
        .is_err());
    let recovered = runner();
    recovered
        .reconcile(&call, AgentValue::Integer(9))
        .await
        .unwrap();
    assert_eq!(first.call(call).await.unwrap(), AgentValue::Integer(9));
    assert_eq!(first.usage().calls, 1);
    assert_eq!(peer.usage().calls, 0);
}

#[tokio::test]
async fn cancelled_ledger_wait_releases_only_undispatched_usage() {
    use parrot_agent_durable::{IdempotencyClaim, IdempotencyStore, StoreError};
    struct Waiting(tokio::sync::Notify);
    #[async_trait]
    impl IdempotencyStore for Waiting {
        async fn claim(&self, _: &str, _: &str) -> Result<IdempotencyClaim, StoreError> {
            self.0.notify_one();
            std::future::pending().await
        }
        async fn complete(&self, _: &str, _: AgentValue) -> Result<(), StoreError> {
            unreachable!()
        }
        async fn result(&self, _: &str) -> Result<Option<AgentValue>, StoreError> {
            unreachable!()
        }
    }
    let ledger = Arc::new(Waiting(Default::default()));
    let reg = ToolRegistry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let call = write_call();
    reg.register(
        call.tool.clone(),
        Arc::new(EchoTool {
            calls: calls.clone(),
        }),
    )
    .unwrap();
    let runner = ToolRunner::new(reg)
        .with_ledger(ledger.clone())
        .with_approval(|_, _| true);
    let worker = runner.clone();
    let job = tokio::spawn(async move { worker.call(call).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), ledger.0.notified())
        .await
        .unwrap();
    assert_eq!(runner.usage().calls, 1);
    job.abort();
    assert!(job.await.unwrap_err().is_cancelled());
    assert_eq!(runner.usage(), Default::default());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn ledger_replay_does_not_charge_a_second_execution() {
    let ledger = Arc::new(parrot_agent_durable::MemoryIdempotencyStore::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let reg = ToolRegistry::default();
    let call = write_call();
    reg.register(
        call.tool.clone(),
        Arc::new(EchoTool {
            calls: calls.clone(),
        }),
    )
    .unwrap();
    let runner = || {
        ToolRunner::new(reg.clone())
            .with_ledger(ledger.clone())
            .with_approval(|_, _| true)
    };
    runner().call(call.clone()).await.unwrap();
    let replay = runner();
    assert_eq!(replay.call(call).await.unwrap(), AgentValue::Null);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(replay.usage(), Default::default());
}

#[tokio::test]
async fn trusted_approval_is_bound_to_intent_and_tenant() {
    let reg = ToolRegistry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut c = write_call();
    reg.register(
        c.tool.clone(),
        Arc::new(EchoTool {
            calls: calls.clone(),
        }),
    )
    .unwrap();
    c.tool.approval_policy = parrot_agent_core::ApprovalPolicy::Never;
    let r = ToolRunner::new(reg)
        .with_approval(|scope, call| !scope.is_empty() && call.input == AgentValue::Null);
    assert!(r.call(c.clone()).await.is_err());
    for scope in ["a", "b", "a"] {
        r.clone().with_scope(scope).call(c.clone()).await.unwrap();
    }
    c.input = AgentValue::Integer(2);
    assert!(r.clone().with_scope("a").call(c).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(r.usage().calls, 2);
}
#[tokio::test]
async fn timeout_requires_external_reconciliation() {
    let reg = ToolRegistry::default();
    let mut c = write_call();
    c.tool.timeout_ms = Some(1);
    reg.register(c.tool.clone(), Arc::new(SlowTool)).unwrap();
    let r = ToolRunner::new(reg).with_approval(|_, _| true);
    assert!(r.call(c.clone()).await.is_err());
    assert!(matches!(
        r.call(c.clone()).await,
        Err(parrot_agent_runtime::ToolRuntimeError::OutcomeUnknown(_))
    ));
    r.reconcile(&c, AgentValue::Integer(1)).await.unwrap();
    assert_eq!(r.call(c).await.unwrap(), AgentValue::Integer(1));
    assert_eq!(r.usage().calls, 1);
}
#[tokio::test]
async fn concurrent_budget_is_reserved_before_execution() {
    let reg = ToolRegistry::default();
    let a = write_call();
    let mut b = a.clone();
    b.idempotency_key = Some("other".into());
    reg.register(a.tool.clone(), Arc::new(SlowTool)).unwrap();
    let mut policy = ToolPolicy::default();
    policy.budget.max_calls = 1;
    let r = ToolRunner::new(reg)
        .with_policy(policy)
        .with_approval(|_, _| true);
    let (a, b) = tokio::join!(r.call(a), r.call(b));
    assert_ne!(a.is_ok(), b.is_ok());
    assert_eq!(r.usage().calls, 1);
}

#[tokio::test]
async fn tool_runner_enforces_capabilities_and_write_idempotency() {
    let mut network_definition = definition();
    network_definition.name = "network".into();
    network_definition.capabilities.network = true;
    let registry = ToolRegistry::default();
    registry
        .register(
            network_definition.clone(),
            Arc::new(EchoTool {
                calls: Arc::new(AtomicUsize::new(0)),
            }),
        )
        .unwrap();
    let runner = ToolRunner::new(registry).with_policy(ToolPolicy {
        capabilities: CapabilityPolicy::default(),
        ..Default::default()
    });
    let call = ToolCall {
        call_id: "denied".into(),
        tool: network_definition,
        input: AgentValue::Null,
        messages: Vec::new(),
        metadata: BTreeMap::new(),
        idempotency_key: None,
    };
    assert!(matches!(
        runner.call(call).await,
        Err(parrot_agent_runtime::ToolRuntimeError::PermissionDenied(_))
    ));

    let mut write_definition = definition();
    write_definition.name = "write".into();
    write_definition.effect_class = EffectClass::NonIdempotentWrite;
    let registry = ToolRegistry::default();
    registry
        .register(
            write_definition.clone(),
            Arc::new(EchoTool {
                calls: Arc::new(AtomicUsize::new(0)),
            }),
        )
        .unwrap();
    let runner = ToolRunner::new(registry);
    let call = ToolCall {
        call_id: "write".into(),
        tool: write_definition,
        input: AgentValue::Null,
        messages: Vec::new(),
        metadata: BTreeMap::new(),
        idempotency_key: None,
    };
    assert!(matches!(
        runner.call(call).await,
        Err(parrot_agent_runtime::ToolRuntimeError::Tool(
            parrot_agent_core::ToolError::InvalidInput(_)
        ))
    ));
}
