use parrot::actix::{ActixActor, ActixActorSystem, ActixContext, ActixSystemSettings};
use parrot::thread::{ThreadActorSystem, ThreadContext};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    address::ActorRef,
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor, SchemaKind, SchemaSource,
};
use parrot_orchestration_parrot_adapter::{
    ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse, ActorNodeStreamResponse,
};
use parrot_orchestration_runtime::{InlineRuntime, NodeRegistry, RuntimeError};
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

struct EchoActor;

impl Actor for EchoActor {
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
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }
}

struct StreamActor;

impl Actor for StreamActor {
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
                .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
            assert!(!request.trace_id.is_empty());
            Ok(Box::new(ActorNodeStreamResponse {
                chunks: vec![request.input.clone(), OrchestrationValue::text("chunk-2")],
                final_output: None,
            }) as BoxedMessage)
        })
    }
}

struct PressureActor;

impl Actor for PressureActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn state(&self) -> ActorState {
        ActorState::Running
    }

    fn receive_message<'a>(
        &'a mut self,
        _message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async { Err(ActorError::Stopped) })
    }
}

struct FailingActor {
    calls: Arc<AtomicUsize>,
}

impl Actor for FailingActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn state(&self) -> ActorState {
        ActorState::Running
    }

    fn receive_message<'a>(
        &'a mut self,
        _message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Err(ActorError::MessageHandlingError(
                "application handler failed: mailbox full business state".into(),
            ))
        })
    }
}

struct SlowActor;

impl Actor for SlowActor {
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
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let request = message
                .downcast::<ActorNodeRequest>()
                .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }
}

struct ActixEcho;

impl parrot_api::actor::ActixEngineExt for ActixEcho {}

impl parrot_api::actor::Actor for ActixEcho {
    type Config = EmptyConfig;
    type Context = ActixContext<ActixActor<Self>>;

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
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }
}

struct ActixSlow;

impl parrot_api::actor::ActixEngineExt for ActixSlow {}

impl parrot_api::actor::Actor for ActixSlow {
    type Config = EmptyConfig;
    type Context = ActixContext<ActixActor<Self>>;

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
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let request = message
                .downcast::<ActorNodeRequest>()
                .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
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

#[tokio::test]
async fn actor_node_executes_through_real_thread_mailbox() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = Arc::new(ActorNodeAdapter::new(actor.clone_boxed()));
    let node_schema = schema("node");
    let flow = FlowDefinition {
        id: "actor-flow".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![NodeSpec {
            id: "actor".into(),
            kind: "actor.echo".into(),
            version: "1".into(),
            input_schema: node_schema.clone(),
            output_schema: node_schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::ParrotActor {
                runtime_id: "shared-thread".into(),
            },
            timeout_ms: Some(1_000),
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };
    let runtime = InlineRuntime::new(
        "adapter-test",
        "shared-thread",
        flow,
        NodeRegistry::default().with_executor("actor.echo", adapter),
    )
    .unwrap();
    let result = runtime
        .run("actor-run", OrchestrationValue::text("mailbox"))
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("mailbox"));
    system.shutdown_internal().await.unwrap();
}

#[test]
fn actor_node_executes_through_real_actix_mailbox() {
    actix::System::new().block_on(async {
        let system = ActixActorSystem::with_arbiter_count(1).await.unwrap();
        let actor = system
            .spawn_root_typed(ActixEcho, EmptyConfig)
            .await
            .unwrap();
        let adapter = Arc::new(ActorNodeAdapter::new(actor));
        let node_schema = schema("node");
        let flow = FlowDefinition {
            id: "actix-actor-flow".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes: vec![NodeSpec {
                id: "actor".into(),
                kind: "actor.actix".into(),
                version: "1".into(),
                input_schema: node_schema.clone(),
                output_schema: node_schema,
                config: OrchestrationValue::Null,
                execution: ExecutionProfile::ParrotActor {
                    runtime_id: "shared-actix".into(),
                },
                timeout_ms: Some(1_000),
                max_attempts: 1,
                required_capabilities: Default::default(),
                metadata: BTreeMap::new(),
            }],
            transitions: vec![],
            policies: ExecutionPolicies::default(),
        };
        let runtime = InlineRuntime::new(
            "adapter-actix-test",
            "shared-actix",
            flow,
            NodeRegistry::default().with_executor("actor.actix", adapter),
        )
        .unwrap();
        let result = runtime
            .run("actix-actor-run", OrchestrationValue::text("actix"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("actix"));
        system.shutdown().await.unwrap();
    });
}

#[tokio::test]
async fn actor_node_supports_stream_envelopes() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(StreamActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = Arc::new(ActorNodeAdapter::new(actor.clone_boxed()).with_stream());
    let node_schema = schema("node");
    let flow = FlowDefinition {
        id: "actor-stream-flow".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![NodeSpec {
            id: "actor".into(),
            kind: "actor.stream".into(),
            version: "1".into(),
            input_schema: node_schema.clone(),
            output_schema: node_schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::ParrotActor {
                runtime_id: "shared-thread".into(),
            },
            timeout_ms: Some(1_000),
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };
    let runtime = InlineRuntime::new(
        "adapter-stream-test",
        "shared-thread",
        flow,
        NodeRegistry::default().with_executor("actor.stream", adapter),
    )
    .unwrap();
    let result = runtime
        .run("actor-stream-run", OrchestrationValue::text("chunk-1"))
        .await
        .unwrap();
    assert_eq!(
        result.output,
        OrchestrationValue::List(vec![
            OrchestrationValue::text("chunk-1"),
            OrchestrationValue::text("chunk-2"),
        ])
    );
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn actor_node_supports_tell_delivery() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = Arc::new(ActorNodeAdapter::new(actor.clone_boxed()).with_tell());
    let node_schema = schema("node");
    let flow = FlowDefinition {
        id: "actor-tell-flow".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![NodeSpec {
            id: "actor".into(),
            kind: "actor.tell".into(),
            version: "1".into(),
            input_schema: node_schema.clone(),
            output_schema: node_schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::ParrotActor {
                runtime_id: "shared-thread".into(),
            },
            timeout_ms: Some(1_000),
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };
    let runtime = InlineRuntime::new(
        "adapter-tell-test",
        "shared-thread",
        flow,
        NodeRegistry::default().with_executor("actor.tell", adapter),
    )
    .unwrap();
    let result = runtime
        .run("actor-tell-run", OrchestrationValue::text("tell"))
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::Null);
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn actor_mailbox_closed_and_cancellation_are_observed() {
    let system = ThreadActorSystem::shared(Default::default());
    let pressure = system
        .spawn_root_typed_thread(PressureActor, EmptyConfig)
        .await
        .unwrap();
    let node_schema = schema("node");
    let pressure_flow = FlowDefinition {
        id: "actor-pressure-flow".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![NodeSpec {
            id: "actor".into(),
            kind: "actor.pressure".into(),
            version: "1".into(),
            input_schema: node_schema.clone(),
            output_schema: node_schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::ParrotActor {
                runtime_id: "shared-thread".into(),
            },
            timeout_ms: Some(1_000),
            max_attempts: 2,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };
    let runtime = InlineRuntime::new(
        "adapter-pressure-test",
        "shared-thread",
        pressure_flow,
        NodeRegistry::default().with_executor(
            "actor.pressure",
            Arc::new(ActorNodeAdapter::new(pressure.clone_boxed())),
        ),
    )
    .unwrap();
    let error = runtime
        .run("actor-pressure-run", OrchestrationValue::text("pressure"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("mailbox is closed"), "{error:?}");

    let calls = Arc::new(AtomicUsize::new(0));
    let failing = system
        .spawn_root_typed_thread(
            FailingActor {
                calls: calls.clone(),
            },
            EmptyConfig,
        )
        .await
        .unwrap();
    let failure_runtime = InlineRuntime::new(
        "adapter-supervision-test",
        "shared-thread",
        FlowDefinition {
            id: "actor-supervision-flow".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes: vec![NodeSpec {
                id: "actor".into(),
                kind: "actor.failure".into(),
                version: "1".into(),
                input_schema: schema("node"),
                output_schema: schema("node"),
                config: OrchestrationValue::Null,
                execution: ExecutionProfile::ParrotActor {
                    runtime_id: "shared-thread".into(),
                },
                timeout_ms: Some(1_000),
                max_attempts: 3,
                required_capabilities: Default::default(),
                metadata: BTreeMap::new(),
            }],
            transitions: vec![],
            policies: ExecutionPolicies::default(),
        },
        NodeRegistry::default().with_executor(
            "actor.failure",
            Arc::new(ActorNodeAdapter::new(failing.clone_boxed())),
        ),
    )
    .unwrap();
    let failure = failure_runtime
        .run("actor-supervision-run", OrchestrationValue::text("failure"))
        .await
        .unwrap_err();
    assert!(failure.to_string().contains("application handler failed"));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "supervision failure must not retry"
    );

    let slow = system
        .spawn_root_typed_thread(SlowActor, EmptyConfig)
        .await
        .unwrap();
    let slow_runtime = InlineRuntime::new(
        "adapter-cancel-test",
        "shared-thread",
        FlowDefinition {
            id: "actor-cancel-flow".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes: vec![NodeSpec {
                id: "actor".into(),
                kind: "actor.slow".into(),
                version: "1".into(),
                input_schema: schema("node"),
                output_schema: schema("node"),
                config: OrchestrationValue::Null,
                execution: ExecutionProfile::ParrotActor {
                    runtime_id: "shared-thread".into(),
                },
                timeout_ms: Some(1_000),
                max_attempts: 1,
                required_capabilities: Default::default(),
                metadata: BTreeMap::new(),
            }],
            transitions: vec![],
            policies: ExecutionPolicies::default(),
        },
        NodeRegistry::default().with_executor(
            "actor.slow",
            Arc::new(ActorNodeAdapter::new(slow.clone_boxed())),
        ),
    )
    .unwrap();
    let cancellation = parrot_orchestration_runtime::CancellationHandle::new();
    let task = tokio::spawn({
        let runtime = slow_runtime.clone();
        let cancellation = cancellation.clone();
        async move {
            runtime
                .run_with_cancel(
                    "actor-cancel-run",
                    OrchestrationValue::text("cancel"),
                    &cancellation,
                    false,
                )
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    cancellation.cancel();
    let result = task.await.unwrap();
    assert!(matches!(
        result,
        Err(parrot_orchestration_runtime::RuntimeError::Cancelled(_))
    ));
    system.shutdown_internal().await.unwrap();
}

#[test]
fn actix_mailbox_backpressure_is_retryable_but_handler_failures_are_terminal() {
    actix::System::new().block_on(async {
        let system = ActixActorSystem::with_settings(ActixSystemSettings {
            arbiter_count: 1,
            mailbox_capacity: 1,
            ..Default::default()
        })
        .await
        .unwrap();
        let actor = system
            .spawn_root_typed(ActixSlow, EmptyConfig)
            .await
            .unwrap();
        let node_schema = schema("node");
        let flow = FlowDefinition {
            id: "actix-backpressure-flow".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes: vec![NodeSpec {
                id: "actor".into(),
                kind: "actor.backpressure".into(),
                version: "1".into(),
                input_schema: node_schema.clone(),
                output_schema: node_schema,
                config: OrchestrationValue::Null,
                execution: ExecutionProfile::ParrotActor {
                    runtime_id: "shared-actix".into(),
                },
                timeout_ms: Some(1_000),
                max_attempts: 1,
                required_capabilities: Default::default(),
                metadata: BTreeMap::new(),
            }],
            transitions: vec![],
            policies: ExecutionPolicies::default(),
        };
        let runtime = Arc::new(
            InlineRuntime::new(
                "adapter-actix-backpressure-test",
                "shared-actix",
                flow,
                NodeRegistry::default().with_executor(
                    "actor.backpressure",
                    Arc::new(ActorNodeAdapter::new(actor).with_tell()),
                ),
            )
            .unwrap(),
        );
        let tasks = (0..6)
            .map(|index| {
                let runtime = runtime.clone();
                tokio::spawn(async move {
                    runtime
                        .run(
                            format!("actix-backpressure-run-{index}"),
                            OrchestrationValue::text("pressure"),
                        )
                        .await
                })
            })
            .collect::<Vec<_>>();
        let mut backpressure = 0;
        for task in tasks {
            let result = task.await.unwrap();
            if matches!(
                result,
                Err(RuntimeError::NodeFailed { message, .. }) if message.contains("mailbox is full")
            ) {
                backpressure += 1;
            }
        }
        assert!(
            backpressure > 0,
            "concurrent tell delivery must expose Actix mailbox backpressure"
        );
        system.shutdown().await.unwrap();
    });
}
