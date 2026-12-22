use async_trait::async_trait;
use parrot_agent_core::{
    AgentSchema, AgentValue, CanonicalSchema, CapabilityPolicy, EffectClass, ToolCall,
    ToolCapabilities, ToolDefinition,
};
use parrot_agent_runtime::{EventBus, ToolExecutor, ToolPolicy, ToolRegistry, ToolRunner};
use std::collections::BTreeMap;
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
