use async_trait::async_trait;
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
    ActorAdapterError, ActorCancelRequest, ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse,
    ActorNodeStreamResponse, DeliveryReceipt, DeliveryReceiptProvider, DeliveryReceiptStatus,
    StreamChunk, StreamSink, StreamSinkError,
};
use parrot_orchestration_runtime::{
    CancellationHandle, InlineRuntime, NodeError, NodeExecutor, NodeRegistry, RuntimeError,
};
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

#[path = "thread/attempt.rs"]
mod attempt;
#[path = "thread/budget.rs"]
mod budget;
#[path = "thread/managed.rs"]
mod managed;
#[path = "thread/store.rs"]
mod store;
#[path = "thread/stream.rs"]
mod stream;
#[path = "thread/tell.rs"]
mod tell;

struct UnknownReceiptProvider;

#[async_trait]
impl DeliveryReceiptProvider for UnknownReceiptProvider {
    async fn deliver_with_receipt(
        &self,
        _actor: &dyn ActorRef,
        request: ActorNodeRequest,
        _timeout: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError> {
        Ok(DeliveryReceipt {
            operation_id: format!("{}:{}", request.run_id, request.step_id),
            status: DeliveryReceiptStatus::Unknown,
            detail: Some("remote receipt lost".into()),
        })
    }
}

struct AcceptedReceiptProvider;

#[async_trait]
impl DeliveryReceiptProvider for AcceptedReceiptProvider {
    async fn deliver_with_receipt(
        &self,
        _actor: &dyn ActorRef,
        request: ActorNodeRequest,
        _timeout: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError> {
        Ok(DeliveryReceipt {
            operation_id: request.operation_id,
            status: DeliveryReceiptStatus::Accepted,
            detail: None,
        })
    }
}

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
            assert!(!request.operation_id.is_empty());
            assert!(!request.idempotency_key.is_empty());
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

#[derive(Default)]
struct RecordingStreamSink {
    chunks: Mutex<Vec<StreamChunk>>,
    closed: AtomicUsize,
    cancelled: AtomicUsize,
}

#[async_trait]
impl StreamSink for RecordingStreamSink {
    async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
        self.chunks.lock().unwrap().push(chunk);
        Ok(())
    }

    async fn close(&self) -> Result<(), StreamSinkError> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn cancel(&self, _reason: &str) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
}

struct RejectingStreamSink {
    cancelled: Arc<AtomicUsize>,
}

struct BlockingStreamSink {
    cancelled: Arc<AtomicUsize>,
}

#[async_trait]
impl StreamSink for BlockingStreamSink {
    async fn send(&self, _chunk: StreamChunk) -> Result<(), StreamSinkError> {
        std::future::pending::<Result<(), StreamSinkError>>().await
    }

    async fn cancel(&self, _reason: &str) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl StreamSink for RejectingStreamSink {
    async fn send(&self, _chunk: StreamChunk) -> Result<(), StreamSinkError> {
        Err(StreamSinkError::Retryable("bounded stream is full".into()))
    }

    async fn cancel(&self, _reason: &str) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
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

struct LostConnectionActor;

impl Actor for LostConnectionActor {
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
        Box::pin(async { Err(ActorError::InternalError("remote connection lost".into())) })
    }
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

struct HeldAsk {
    admitted: tokio::sync::mpsc::UnboundedSender<String>,
    released: Arc<tokio::sync::Notify>,
    cancelled: tokio::sync::mpsc::UnboundedSender<String>,
}

impl Actor for HeldAsk {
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
            if message.is::<ActorCancelRequest>() {
                let cancel = message.downcast::<ActorCancelRequest>().unwrap();
                self.cancelled.send(cancel.operation_id).unwrap();
                return Ok(Box::new(()) as BoxedMessage);
            }
            let request = message.downcast::<ActorNodeRequest>().unwrap();
            self.admitted.send(request.operation_id).unwrap();
            self.released.notified().await;
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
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

struct CancellationProbeActor {
    cancellations: Arc<AtomicUsize>,
}

impl Actor for CancellationProbeActor {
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
        let cancellations = self.cancellations.clone();
        Box::pin(async move {
            if message.downcast::<ActorCancelRequest>().is_ok() {
                cancellations.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(()) as BoxedMessage);
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            Ok(Box::new(ActorNodeResponse {
                output: OrchestrationValue::text("late"),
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

#[tokio::test]
async fn actor_expired_parent_deadline_is_unknown_before_admission() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = ActorNodeAdapter::new(actor.clone_boxed());
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.echo".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "shared-thread".into(),
        },
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "app".into(),
        runtime_id: "shared-thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "step".into(),
        attempt: 1,
        input: OrchestrationValue::text("expired"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: parrot_orchestration_core::TraceContext {
            trace_id: "trace".into(),
            span_id: "span".into(),
            parent_span_id: None,
        },
        deadline_unix_ms: Some(0),
    };
    let outcome = adapter.execute(&node, context).await.unwrap();
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason }
            if operation_id == "run:step" && reason.contains("before mailbox admission")
    ));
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
    let sink = Arc::new(RecordingStreamSink::default());
    let adapter = Arc::new(
        ActorNodeAdapter::new(actor.clone_boxed())
            .with_stream()
            .with_stream_sink(sink.clone()),
    );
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
    assert_eq!(
        *sink.chunks.lock().unwrap(),
        vec![
            StreamChunk {
                request_id: "actor-stream-run:actor-stream-run:step:1".into(),
                sequence: 0,
                content: OrchestrationValue::text("chunk-1"),
                is_final: false,
            },
            StreamChunk {
                request_id: "actor-stream-run:actor-stream-run:step:1".into(),
                sequence: 1,
                content: OrchestrationValue::text("chunk-2"),
                is_final: false,
            },
        ]
    );
    assert_eq!(sink.closed.load(Ordering::SeqCst), 1);
    assert_eq!(sink.cancelled.load(Ordering::SeqCst), 0);
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn stream_sink_failure_is_unknown_and_marks_sink_cancelled() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(StreamActor, EmptyConfig)
        .await
        .unwrap();
    let cancelled = Arc::new(AtomicUsize::new(0));
    let sink = Arc::new(RejectingStreamSink {
        cancelled: cancelled.clone(),
    });
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_stream()
        .with_stream_sink(sink);
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.stream".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "thread".into(),
        },
        timeout_ms: Some(1_000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "app".into(),
        runtime_id: "thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "run:step".into(),
        attempt: 1,
        input: OrchestrationValue::text("chunk"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: parrot_orchestration_core::TraceContext {
            trace_id: "trace".into(),
            span_id: "span".into(),
            parent_span_id: None,
        },
        deadline_unix_ms: None,
    };
    let outcome = adapter.execute(&node, context).await.unwrap();
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason }
            if operation_id == "run:run:step" && reason.contains("bounded stream is full")
    ));
    assert_eq!(cancelled.load(Ordering::SeqCst), 1);
    system.shutdown_internal().await.unwrap();
}

fn stream_fixture() -> (NodeSpec, parrot_orchestration_core::NodeContext) {
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.stream".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "thread".into(),
        },
        timeout_ms: Some(1_000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "app".into(),
        runtime_id: "thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "run:step".into(),
        attempt: 1,
        input: OrchestrationValue::text("chunk"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: parrot_orchestration_core::TraceContext {
            trace_id: "trace".into(),
            span_id: "span".into(),
            parent_span_id: None,
        },
        deadline_unix_ms: None,
    };
    (node, context)
}

#[derive(Default)]
struct StalledClose {
    chunks: AtomicUsize,
    cancellations: AtomicUsize,
}

#[async_trait]
impl StreamSink for StalledClose {
    async fn send(&self, _chunk: StreamChunk) -> Result<(), StreamSinkError> {
        self.chunks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn close(&self) -> Result<(), StreamSinkError> {
        std::future::pending().await
    }
    async fn cancel(&self, _: &str) {
        self.cancellations.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }
}

#[tokio::test]
async fn stream_deadline_caps_backpressure_close_and_stalled_cleanup() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(StreamActor, EmptyConfig)
        .await
        .unwrap();
    let (mut node, context) = stream_fixture();
    node.timeout_ms = Some(150);
    let stalled = Arc::new(StalledClose::default());
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_stream()
        .with_stream_sink(stalled.clone());
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        adapter.execute(&node, context.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(result, parrot_orchestration_core::NodeOutcome::Unknown { operation_id, .. } if operation_id == "run:run:step")
    );
    assert_eq!(stalled.chunks.load(Ordering::SeqCst), 2);
    assert_eq!(stalled.cancellations.load(Ordering::SeqCst), 1);
    let cancelled = Arc::new(AtomicUsize::new(0));
    let blocked = ActorNodeAdapter::new(actor.clone_boxed())
        .with_stream()
        .with_stream_sink(Arc::new(BlockingStreamSink {
            cancelled: cancelled.clone(),
        }));
    let mut context = context;
    node.timeout_ms = Some(30_000);
    context.deadline_unix_ms = Some(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 150,
    );
    let result = tokio::time::timeout(Duration::from_secs(2), blocked.execute(&node, context))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, parrot_orchestration_core::NodeOutcome::Unknown { operation_id, .. } if operation_id == "run:run:step")
    );
    assert_eq!(cancelled.load(Ordering::SeqCst), 1);
    system.shutdown_internal().await.unwrap();
}

#[derive(Default)]
struct MismatchedReceipt(AtomicUsize);

#[async_trait]
impl DeliveryReceiptProvider for MismatchedReceipt {
    async fn deliver_with_receipt(
        &self,
        _: &dyn ActorRef,
        request: ActorNodeRequest,
        timeout: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError> {
        assert!(request.deadline_unix_ms.is_some());
        assert!(timeout.is_some_and(|t| t <= Duration::from_millis(100)));
        if self.0.fetch_add(1, Ordering::SeqCst) > 0 {
            return std::future::pending().await;
        }
        Ok(DeliveryReceipt {
            operation_id: "different".into(),
            status: DeliveryReceiptStatus::Completed,
            detail: None,
        })
    }
}

#[tokio::test]
async fn pre_cancel_prevents_admission_and_only_matching_receipts_can_complete() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let provider = Arc::new(MismatchedReceipt::default());
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_tell()
        .with_timeout(Duration::from_millis(100))
        .with_delivery_receipt(provider.clone());
    let (node, context) = stream_fixture();
    let cancel = CancellationHandle::new();
    cancel.cancel();
    assert!(matches!(
        adapter
            .execute_with_cancel(&node, context.clone(), &cancel)
            .await,
        Err(NodeError::Cancelled)
    ));
    assert_eq!(provider.0.load(Ordering::SeqCst), 0);
    for detail in ["mismatch", "timed out"] {
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            adapter.execute(&node, context.clone()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            matches!(result, parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason } if operation_id == "run:run:step" && reason.contains(detail))
        );
    }
    assert_eq!(provider.0.load(Ordering::SeqCst), 2);
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn stream_sink_is_cancelled_when_backpressure_wait_is_interrupted() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(StreamActor, EmptyConfig)
        .await
        .unwrap();
    let cancelled = Arc::new(AtomicUsize::new(0));
    let adapter = Arc::new(
        ActorNodeAdapter::new(actor.clone_boxed())
            .with_stream()
            .with_stream_sink(Arc::new(BlockingStreamSink {
                cancelled: cancelled.clone(),
            })),
    );
    let (node, context) = stream_fixture();
    let cancellation = CancellationHandle::new();
    let task = tokio::spawn({
        let adapter = adapter.clone();
        let cancellation = cancellation.clone();
        async move {
            adapter
                .execute_with_cancel(&node, context, &cancellation)
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    cancellation.cancel();
    assert!(matches!(task.await.unwrap(), Err(NodeError::Cancelled)));
    assert_eq!(cancelled.load(Ordering::SeqCst), 1);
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
async fn actor_tell_receipt_unknown_is_preserved() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_tell()
        .with_delivery_receipt(Arc::new(UnknownReceiptProvider));
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.tell".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "thread".into(),
        },
        timeout_ms: Some(1000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "test".into(),
        runtime_id: "thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "step".into(),
        attempt: 1,
        input: OrchestrationValue::text("tell"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    };
    let outcome = adapter.execute(&node, context).await.unwrap();
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, .. }
            if operation_id == "run:step"
    ));
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn actor_tell_mailbox_acceptance_is_not_handler_completion() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = ActorNodeAdapter::new(actor.clone_boxed())
        .with_tell()
        .with_delivery_receipt(Arc::new(AcceptedReceiptProvider));
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.tell".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "thread".into(),
        },
        timeout_ms: Some(1000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "test".into(),
        runtime_id: "thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "step".into(),
        attempt: 1,
        input: OrchestrationValue::text("tell"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    };
    let outcome = adapter.execute(&node, context).await.unwrap();
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason }
            if operation_id == "run:step" && reason.contains("completion is unknown")
    ));
    system.shutdown_internal().await.unwrap();
}

struct HeldTell;

#[async_trait]
impl DeliveryReceiptProvider for HeldTell {
    async fn deliver_with_receipt(
        &self,
        actor: &dyn ActorRef,
        request: ActorNodeRequest,
        _: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError> {
        actor.deliver(Box::new(request)).await.unwrap();
        std::future::pending().await
    }
}

#[tokio::test]
async fn graph_interruption_after_ask_admission_cancels_once_without_redispatch() {
    graph_interruption("actor.ask").await;
}

#[tokio::test]
async fn graph_interruption_after_tell_admission_cancels_once_without_redispatch() {
    graph_interruption("actor.tell").await;
}

#[tokio::test]
async fn graph_interruption_after_stream_admission_cancels_once_without_redispatch() {
    graph_interruption("actor.stream").await;
}

async fn graph_interruption(kind: &str) {
    use parrot_orchestration_runtime::{ActiveNodeOutcome, CheckpointStore, MemoryCheckpointStore};
    for cancel in [false, true] {
        let system = ThreadActorSystem::shared(Default::default());
        let (admitted, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let (cancelled, mut cancellations) = tokio::sync::mpsc::unbounded_channel();
        let released = Arc::new(tokio::sync::Notify::new());
        let actor = system
            .spawn_root_typed_thread(
                HeldAsk {
                    admitted,
                    cancelled,
                    released: released.clone(),
                },
                EmptyConfig,
            )
            .await
            .unwrap();
        let adapter = ActorNodeAdapter::new(actor.clone_boxed());
        let adapter = Arc::new(match kind {
            "actor.tell" => adapter
                .with_tell()
                .with_delivery_receipt(Arc::new(HeldTell)),
            "actor.stream" => adapter.with_stream(),
            _ => adapter,
        });
        let flow = FlowDefinition {
            id: "held".into(),
            version: 1,
            input_schema: schema("input"),
            output_schema: schema("output"),
            state_schema: schema("state"),
            nodes: vec![NodeSpec {
                id: "held".into(),
                kind: kind.into(),
                version: "1".into(),
                input_schema: schema("input"),
                output_schema: schema("output"),
                execution: ExecutionProfile::ParrotActor {
                    runtime_id: "thread".into(),
                },
                config: OrchestrationValue::Null,
                timeout_ms: Some(if cancel { 3000 } else { 150 }),
                max_attempts: 3,
                required_capabilities: Default::default(),
                metadata: Default::default(),
            }],
            transitions: vec![],
            policies: ExecutionPolicies::default(),
        };
        let runtime = InlineRuntime::new(
            "app",
            "thread",
            flow,
            NodeRegistry::default().with_executor(kind, adapter),
        )
        .unwrap();
        let token = CancellationHandle::new();
        let store = Arc::new(MemoryCheckpointStore::default());
        let call = runtime.run_with_checkpoint_store(
            "held",
            OrchestrationValue::Null,
            &token,
            false,
            store.clone(),
        );
        let wait = Duration::from_secs(4);
        let (result, id) = tokio::time::timeout(wait, async {
            tokio::join!(call, async {
                let id = requests.recv().await.unwrap();
                if cancel {
                    token.cancel();
                }
                id
            })
        })
        .await
        .unwrap();
        released.notify_one();
        assert!(
            matches!(&result, Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == &id),
            "cancel={cancel}, unexpected result: {result:?}"
        );
        let checkpoint = store.load("held").await.unwrap().unwrap();
        assert!(
            matches!(&checkpoint.active_nodes[0].outcome, ActiveNodeOutcome::Unknown{operation_id,..} if operation_id == &id)
        );
        assert_eq!(
            tokio::time::timeout(wait, cancellations.recv())
                .await
                .unwrap(),
            Some(id)
        );
        system.shutdown_internal().await.unwrap();
        assert!(requests.try_recv().is_err());
        assert!(cancellations.try_recv().is_err());
    }
}

#[tokio::test]
async fn actor_ask_timeout_is_unknown_and_carries_stable_operation_id() {
    let system = ThreadActorSystem::shared(Default::default());
    let (admitted, mut received) = tokio::sync::mpsc::unbounded_channel();
    let (cancelled, mut cancellation) = tokio::sync::mpsc::unbounded_channel();
    let released = Arc::new(tokio::sync::Notify::new());
    let actor = system
        .spawn_root_typed_thread(
            HeldAsk {
                admitted,
                cancelled,
                released: released.clone(),
            },
            EmptyConfig,
        )
        .await
        .unwrap();
    let adapter =
        ActorNodeAdapter::new(actor.clone_boxed()).with_timeout(Duration::from_millis(200));
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.ask".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "thread".into(),
        },
        timeout_ms: Some(1000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "app".into(),
        runtime_id: "thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "run:step:1".into(),
        attempt: 1,
        input: OrchestrationValue::text("ask"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    };
    // Hold the reply until timeout has settled, even on a stalled test host.
    let outcome =
        tokio::time::timeout(Duration::from_secs(3), adapter.execute(&node, context)).await;
    released.notify_one();
    let outcome = outcome.unwrap().unwrap();
    assert!(
        matches!(
            &outcome,
            parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason }
                if operation_id == "run:run:step:1"
                    && reason.contains("exchange timed out")
        ),
        "unexpected ask outcome: {outcome:?}"
    );
    let wait = Duration::from_secs(2);
    let id = tokio::time::timeout(wait, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id, "run:run:step:1");
    let cancel_id = tokio::time::timeout(wait, cancellation.recv())
        .await
        .expect("missing cancellation after ask deadline")
        .unwrap();
    assert_eq!(cancel_id, id);
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn connection_loss_after_admission_is_unknown_not_retryable_failure() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(LostConnectionActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = ActorNodeAdapter::new(actor.clone_boxed());
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.ask".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "thread".into(),
        },
        timeout_ms: Some(1000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "app".into(),
        runtime_id: "thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "step".into(),
        attempt: 1,
        input: OrchestrationValue::text("ask"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    };
    let outcome = adapter.execute(&node, context).await.unwrap();
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Unknown { operation_id, reason }
            if operation_id == "run:step" && reason.contains("remote connection lost")
    ));
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn actor_cancellation_sends_remote_cancel_with_operation_identity() {
    let system = ThreadActorSystem::shared(Default::default());
    let cancellations = Arc::new(AtomicUsize::new(0));
    let actor = system
        .spawn_root_typed_thread(
            CancellationProbeActor {
                cancellations: cancellations.clone(),
            },
            EmptyConfig,
        )
        .await
        .unwrap();
    let adapter = Arc::new(ActorNodeAdapter::new(actor.clone_boxed()));
    let node = NodeSpec {
        id: "actor".into(),
        kind: "actor.cancel".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "thread".into(),
        },
        timeout_ms: Some(1000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    };
    let context = parrot_orchestration_core::NodeContext {
        application_id: "app".into(),
        runtime_id: "thread".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "actor".into(),
        step_id: "run:step:2".into(),
        attempt: 1,
        input: OrchestrationValue::text("cancel"),
        state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
        metadata: BTreeMap::new(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    };
    let cancellation = CancellationHandle::new();
    let task = tokio::spawn({
        let adapter = adapter.clone();
        let cancellation = cancellation.clone();
        async move {
            adapter
                .execute_with_cancel(&node, context, &cancellation)
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    cancellation.cancel();
    assert!(matches!(task.await.unwrap(), Err(NodeError::Cancelled)));
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(cancellations.load(Ordering::SeqCst), 1);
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
    // This checks cancellation before admission. HeldAsk above covers
    // cancellation after the mailbox has accepted the operation.
    cancellation.cancel();
    let result = slow_runtime
        .run_with_cancel(
            "actor-cancel-run",
            OrchestrationValue::text("cancel"),
            &cancellation,
            false,
        )
        .await;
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
