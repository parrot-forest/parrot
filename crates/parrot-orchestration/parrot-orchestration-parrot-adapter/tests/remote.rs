#![cfg(feature = "remote")]

use async_trait::async_trait;
use parrot_api::{
    address::ActorRef,
    errors::ActorError,
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use parrot_orchestration_core::{
    ExecutionProfile, NodeContext, NodeSpec, OrchestrationValue, RunState, SchemaDescriptor,
    SchemaKind, SchemaSource,
};
use parrot_orchestration_parrot_adapter::{
    ActorCancelRequest, ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse, ActorStreamCommand,
    ActorStreamItem, ActorStreamServer, ChannelStreamSink,
};
use parrot_orchestration_runtime::{CancellationHandle, NodeError, NodeExecutor};
use parrot_remote::{LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig};
use std::any::Any;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::Notify;
#[path = "remote/attempt.rs"]
mod attempt;
#[path = "remote/window.rs"]
mod window;

struct Gateway(parrot_remote::RemoteGatewayImpl);
impl parrot::system::RemoteGateway for Gateway {
    fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
        if path.ends_with("/redirect") {
            return self.0.lookup(&path.replace("/redirect", "/target"));
        }
        self.0.lookup(path)
    }
}

#[derive(Clone)]
struct Service {
    window: Option<window::Handler>,
    budgets: Arc<std::sync::Mutex<Vec<Option<Duration>>>>,
    attempts: Option<attempt::Endpoint>,
    calls: Arc<AtomicUsize>,
    polls: Arc<AtomicUsize>,
    streams: ActorStreamServer,
}

impl std::fmt::Debug for Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Service")
    }
}

impl Service {
    fn new(calls: Arc<AtomicUsize>, polls: Arc<AtomicUsize>) -> Self {
        Self {
            window: None,
            budgets: Default::default(),
            attempts: None,
            calls,
            polls,
            streams: ActorStreamServer::new(std::num::NonZeroUsize::MIN, Duration::from_secs(2)),
        }
    }
}

struct Pki {
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    ca: Vec<u8>,
}

impl Pki {
    fn new() -> Self {
        let mut params = rcgen::CertificateParams::default();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate().expect("generate CA key");
        let ca = params
            .self_signed(&key)
            .expect("self-sign CA")
            .pem()
            .into_bytes();
        Self {
            issuer: rcgen::Issuer::new(params, key),
            ca,
        }
    }

    fn node(&self, name: &str) -> parrot_remote::tls::TlsConfig {
        let mut params = rcgen::CertificateParams::new(vec![name.into()])
            .expect("create node certificate parameters");
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        let key = rcgen::KeyPair::generate().expect("generate node key");
        let cert = params
            .signed_by(&key, &self.issuer)
            .expect("sign node certificate");
        parrot_remote::tls::TlsConfig {
            cert_pem: cert.pem().into_bytes(),
            key_pem: key.serialize_pem().into_bytes(),
            ca_pem: self.ca.clone(),
        }
    }
}

#[async_trait]
impl LocalLookup for Service {
    async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
        (path == "/target").then(|| Box::new(self.clone()) as BoxedActorRef)
    }
}

impl ActorRef for Service {
    fn send_with_options<'a>(
        &'a self,
        message: BoxedMessage,
        options: parrot_api::message::MessageOptions,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        if message.is::<ActorStreamCommand>() {
            self.budgets.lock().unwrap().push(options.timeout);
        }
        self.send(message)
    }

    fn send<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            if let Some(handler) = &self.window {
                return handler.respond(message).await;
            }
            if let Some(endpoint) = &self.attempts {
                return endpoint.respond(message).await;
            }
            if message.is::<ActorStreamCommand>() {
                let command = *message.downcast::<ActorStreamCommand>().unwrap();
                let polls = self.polls.clone();
                let frame = self
                    .streams
                    .handle(command, move |request| {
                        futures::stream::iter((0..4).map(move |index| {
                            polls.fetch_add(1, Ordering::SeqCst);
                            if index == 3 {
                                ActorStreamItem::Complete(request.input.clone())
                            } else {
                                ActorStreamItem::Chunk(OrchestrationValue::Bytes(vec![
                                    0, index, 255,
                                ]))
                            }
                        }))
                    })
                    .await;
                return Ok(Box::new(frame) as BoxedMessage);
            }
            let request = message.downcast::<ActorNodeRequest>().map_err(|_| {
                ActorError::MessageHandlingError("unexpected remote message".into())
            })?;
            if request.step_id != "ask-step" {
                self.calls.fetch_add(1, Ordering::SeqCst);
            }
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }

    fn send_with_timeout<'a>(
        &'a self,
        message: BoxedMessage,
        _timeout: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send(message)
    }

    fn deliver<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move {
            let _ = message.downcast::<ActorNodeRequest>().map_err(|_| {
                ActorError::MessageHandlingError("unexpected remote message".into())
            })?;
            Ok(())
        })
    }

    fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async { Ok(()) })
    }

    fn path(&self) -> String {
        "/target".into()
    }

    fn is_alive<'a>(&'a self) -> BoxedFuture<'a, bool> {
        Box::pin(async { true })
    }

    fn clone_boxed(&self) -> BoxedActorRef {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Debug)]
struct CancellationService {
    started: Arc<Notify>,
    released: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
}

#[async_trait]
impl LocalLookup for CancellationService {
    async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
        (path == "/target").then(|| Box::new(self.clone()) as BoxedActorRef)
    }
}

impl ActorRef for CancellationService {
    fn send<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let request = message.downcast::<ActorNodeRequest>().map_err(|_| {
                ActorError::MessageHandlingError("unexpected remote message".into())
            })?;
            self.started.notify_one();
            self.released.notified().await;
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }

    fn send_with_timeout<'a>(
        &'a self,
        message: BoxedMessage,
        _timeout: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send(message)
    }

    fn deliver<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move {
            let cancel = message.downcast::<ActorCancelRequest>().map_err(|_| {
                ActorError::MessageHandlingError("unexpected remote cancellation".into())
            })?;
            assert_eq!(cancel.reason, "orchestration cancellation");
            self.cancelled.store(true, Ordering::SeqCst);
            self.released.notify_waiters();
            Ok(())
        })
    }

    fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async { Ok(()) })
    }

    fn path(&self) -> String {
        "/target".into()
    }

    fn is_alive<'a>(&'a self) -> BoxedFuture<'a, bool> {
        Box::pin(async { true })
    }

    fn clone_boxed(&self) -> BoxedActorRef {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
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

fn node() -> NodeSpec {
    NodeSpec {
        id: "remote".into(),
        kind: "actor.remote".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::ParrotActor {
            runtime_id: "remote-runtime".into(),
        },
        timeout_ms: Some(2_000),
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    }
}

fn context() -> NodeContext {
    NodeContext {
        application_id: "remote-test".into(),
        runtime_id: "remote-runtime".into(),
        flow_version: 1,
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        node_id: "remote".into(),
        step_id: "step".into(),
        attempt: 1,
        input: OrchestrationValue::text("payload"),
        state: RunState::new(OrchestrationValue::Null),
        metadata: Default::default(),
        capabilities: Default::default(),
        budget: Default::default(),
        trace: Default::default(),
        deadline_unix_ms: None,
    }
}

async fn verify_incremental(
    remote: parrot_remote::RemoteActorRef,
    polls: Arc<AtomicUsize>,
    budgets: Arc<std::sync::Mutex<Vec<Option<Duration>>>>,
    managed: Option<(
        parrot_orchestration_parrot_adapter::ManagedActorNode,
        ExecutionProfile,
    )>,
) {
    let mut ask = context();
    ask.step_id = "ask-step".into();
    ask.input = OrchestrationValue::List(vec![
        OrchestrationValue::Bytes(vec![0, 255]),
        OrchestrationValue::text("sample"),
    ]);
    let expected = ask.input.clone();
    let result = ActorNodeAdapter::new(Box::new(remote.clone()))
        .execute(&node(), ask)
        .await
        .unwrap();
    assert!(
        matches!(result,parrot_orchestration_core::NodeOutcome::Completed{output,..} if output == expected)
    );
    let (sink, mut receiver) = ChannelStreamSink::channel(std::num::NonZeroUsize::MIN);
    let mut spec = node();
    let adapter: Box<dyn NodeExecutor> = match managed {
        Some((actor, profile)) => {
            spec.execution = profile;
            Box::new(
                actor
                    .with_incremental_stream(move |_| sink.clone())
                    .require_stream_hop_budget(),
            )
        }
        None => Box::new(
            ActorNodeAdapter::new(Box::new(remote))
                .with_incremental_stream(move |_| sink.clone())
                .require_stream_hop_budget(),
        ),
    };
    let operation = tokio::spawn(async move { adapter.execute(&spec, context()).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(1), async {
        while polls.load(Ordering::SeqCst) < 2 {
            assert!(
                !operation.is_finished(),
                "producer exited before the second pull"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // One admitted chunk and one blocked send. No third pull yet.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert!(!operation.is_finished());
    for sequence in 0..4 {
        let frame = receiver.recv().await.unwrap();
        assert_eq!(frame.sequence, sequence);
        assert_eq!(frame.is_final, sequence == 3);
        assert_eq!(frame.request_id, "run:step");
        if sequence == 3 {
            assert_eq!(frame.content, OrchestrationValue::text("payload"));
        } else {
            assert_eq!(
                frame.content,
                OrchestrationValue::Bytes(vec![0, sequence as u8, 255])
            );
        }
    }
    assert!(receiver.recv().await.is_none());
    let parrot_orchestration_core::NodeOutcome::Completed {
        output: OrchestrationValue::Map(summary),
        ..
    } = operation.await.unwrap()
    else {
        panic!("missing terminal summary")
    };
    assert_eq!(summary.len(), 2);
    assert_eq!(summary["summary"], OrchestrationValue::text("payload"));
    assert_eq!(summary["last_sequence"], OrchestrationValue::Integer(3));
    assert_eq!(polls.load(Ordering::SeqCst), 4);
    let observed = budgets.lock().unwrap();
    assert_eq!(observed.len(), 4);
    let times: Vec<_> = observed
        .iter()
        .map(|time| time.expect("missing hop budget"))
        .collect();
    assert!(times
        .iter()
        .all(|&time| time > Duration::ZERO && time <= Duration::from_secs(2)));
    assert!(
        times[2] + Duration::from_millis(15) <= times[1],
        "{times:?}"
    );
}

#[tokio::test]
async fn required_stream_budget_rejects_local_ref_without_opening_sink() {
    let service = Service::new(Default::default(), Default::default());
    let adapter = ActorNodeAdapter::new(Box::new(service))
        .with_incremental_stream(|_| panic!("invalid stream opened a sink"))
        .require_stream_hop_budget();
    assert!(matches!(adapter.clone().execute(&node(), context()).await,
        Err(NodeError::NonRetryable(reason)) if reason.contains("remote incremental")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stream_hop_budget_preserves_backpressure_through_relay() {
    use parrot_remote::{
        handshake::TopologyRole,
        topology::{TopologyConfig, TopologyMode},
    };
    let config = |id| RemoteConfig::mem(id).with_insecure_development();
    let unused = || Arc::new(Service::new(Default::default(), Default::default()));
    let source = RemoteActorSystem::new(
        config("pull-source").with_topology(TopologyConfig {
            mode: TopologyMode::Hybrid,
            ..Default::default()
        }),
        unused(),
    )
    .unwrap();
    let hub =
        RemoteActorSystem::new(config("pull-hub").with_role(TopologyRole::Hub), unused()).unwrap();
    let service = Arc::new(Service::new(Default::default(), Default::default()));
    let target = RemoteActorSystem::new(config("pull-target"), service.clone()).unwrap();
    for system in [&source, &hub, &target] {
        system.start().await.unwrap();
    }
    source.connect_mem_pair(&hub).await.unwrap();
    target.connect_mem_pair(&hub).await.unwrap();
    let reference = source.remote_ref("parrot://pull-target/target").unwrap();
    verify_incremental(
        reference,
        service.polls.clone(),
        service.budgets.clone(),
        None,
    )
    .await;
    for system in [&source, &target, &hub] {
        system.shutdown().await.unwrap();
    }
}

async fn run_remote_tell(kind: &str, sequence: usize) {
    let polls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let source_id = format!("orchestration-source-{kind}-{sequence}");
    let target_id = format!("orchestration-target-{kind}-{sequence}");
    let source_config = match kind {
        "mem" => RemoteConfig::mem(&source_id),
        "tcp" => RemoteConfig::tcp(&source_id, Some("127.0.0.1:0".parse().unwrap())),
        "quic" => RemoteConfig::quic(&source_id, Some("127.0.0.1:0".parse().unwrap())),
        other => panic!("unsupported remote transport {other}"),
    }
    .with_insecure_development();
    let target_config = match kind {
        "mem" => RemoteConfig::mem(&target_id),
        "tcp" => RemoteConfig::tcp(&target_id, Some("127.0.0.1:0".parse().unwrap())),
        "quic" => RemoteConfig::quic(&target_id, Some("127.0.0.1:0".parse().unwrap())),
        other => panic!("unsupported remote transport {other}"),
    }
    .with_insecure_development();
    let source = RemoteActorSystem::new(
        source_config,
        Arc::new(Service::new(Default::default(), Default::default())),
    )
    .expect("source system");
    let service = Service::new(calls.clone(), polls.clone());
    let budgets = service.budgets.clone();
    let target = RemoteActorSystem::new(target_config, Arc::new(service)).expect("target system");
    source.start().await.expect("start source");
    target.start().await.expect("start target");
    match kind {
        "mem" => source
            .connect_mem_pair(&target)
            .await
            .expect("connect memory remote systems"),
        "tcp" => source
            .connect(&NodeAddr::tcp(
                &target_id,
                target.local_addr().expect("target TCP address"),
            ))
            .await
            .expect("connect TCP remote systems"),
        "quic" => source
            .connect(&NodeAddr::quic(
                &target_id,
                target.local_addr().expect("target QUIC address"),
            ))
            .await
            .expect("connect QUIC remote systems"),
        _ => unreachable!(),
    }

    let remote = source
        .remote_ref(&format!("parrot://{target_id}/target"))
        .expect("remote actor ref");
    verify_incremental(remote.clone(), polls, budgets, None).await;
    let adapter = ActorNodeAdapter::remote_tell(remote);
    let outcome = adapter
        .execute(&node(), context())
        .await
        .expect("remote tell");
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "transport={kind}");

    source.shutdown().await.expect("shutdown source");
    target.shutdown().await.expect("shutdown target");
}

async fn run_remote_tell_mtls(sequence: usize) {
    let polls = Arc::new(AtomicUsize::new(0));
    let pki = Pki::new();
    let source_id = format!("orchestration-mtls-source-{sequence}.test");
    let target_id = format!("orchestration-mtls-target-{sequence}.test");
    let calls = Arc::new(AtomicUsize::new(0));
    let source = RemoteActorSystem::new(
        RemoteConfig::tcp(&source_id, Some("127.0.0.1:0".parse().unwrap()))
            .with_mtls(pki.node(&source_id), Vec::<String>::new()),
        Arc::new(Service::new(Default::default(), Default::default())),
    )
    .expect("mTLS source system");
    let service = Service::new(calls.clone(), polls.clone());
    let budgets = service.budgets.clone();
    let target = RemoteActorSystem::new(
        RemoteConfig::tcp(&target_id, Some("127.0.0.1:0".parse().unwrap()))
            .with_mtls(pki.node(&target_id), Vec::<String>::new()),
        Arc::new(service),
    )
    .expect("mTLS target system");
    source.start().await.expect("start mTLS source");
    target.start().await.expect("start mTLS target");
    source
        .connect(&NodeAddr::tcp(
            &target_id,
            target.local_addr().expect("mTLS target address"),
        ))
        .await
        .expect("connect mTLS remote systems");
    let remote = source
        .remote_ref(&format!("parrot://{target_id}/target"))
        .expect("mTLS remote actor ref");
    let systems = parrot_orchestration_parrot_adapter::ActorRuntimeRegistry::default();
    let handle = systems
        .dedicated(
            "remote-runtime",
            "tenant",
            "remote-test",
            Default::default(),
            1,
        )
        .unwrap();
    handle
        .system()
        .set_remote_gateway(Arc::new(Gateway(source.gateway())));
    let managed = handle
        .bind("tenant", "remote-test", "actor.remote", &remote.path())
        .unwrap();
    verify_incremental(
        remote.clone(),
        polls,
        budgets,
        Some((managed, handle.profile())),
    )
    .await;
    systems
        .shutdown("remote-runtime", Duration::from_secs(1))
        .await
        .unwrap();
    let outcome = ActorNodeAdapter::remote_tell(remote)
        .execute(&node(), context())
        .await
        .expect("mTLS remote tell");
    assert!(matches!(
        outcome,
        parrot_orchestration_core::NodeOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Rotate the source certificate without restarting either actor system.
    // `reload_mtls` retires the old connection, so reconnect before creating
    // the next RemoteActorRef and require another completion receipt.
    source
        .reload_mtls(&pki.node(&source_id))
        .await
        .expect("rotate mTLS source credentials");
    source
        .connect(&NodeAddr::tcp(
            &target_id,
            target
                .local_addr()
                .expect("mTLS target address after rotation"),
        ))
        .await
        .expect("reconnect after mTLS rotation");
    let rotated_remote = source
        .remote_ref(&format!("parrot://{target_id}/target"))
        .expect("rotated mTLS remote actor ref");
    let rotated_outcome = ActorNodeAdapter::remote_tell(rotated_remote)
        .execute(&node(), context())
        .await
        .expect("rotated mTLS remote tell");
    assert!(matches!(
        rotated_outcome,
        parrot_orchestration_core::NodeOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    source.shutdown().await.expect("shutdown mTLS source");
    target.shutdown().await.expect("shutdown mTLS target");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_tell_requires_and_receives_completion_receipt_across_transports() {
    assert!(parrot_remote::codec_registry::CodecRegistry::global()
        .get("bin:parrot_orchestration::ActorNodeRequest#v1")
        .is_some());
    let sample = context();
    let sample_request = ActorNodeRequest {
        application_id: sample.application_id.clone(),
        flow_version: sample.flow_version,
        run_id: sample.run_id.clone(),
        node_id: sample.node_id.clone(),
        step_id: sample.step_id.clone(),
        attempt: sample.attempt,
        operation_id: "run:step".into(),
        idempotency_key: "tenant:remote-test:run:step".into(),
        trace_id: sample.trace.trace_id,
        span_id: sample.trace.span_id,
        parent_span_id: sample.trace.parent_span_id,
        tenant_id: sample.tenant_id,
        deadline_unix_ms: sample.deadline_unix_ms,
        metadata: sample.metadata,
        capabilities: sample.capabilities,
        budget: sample.budget,
        input: sample.input,
    };
    let registry = parrot_remote::codec_registry::CodecRegistry::global();
    let (key, payload) = registry
        .encode_outgoing(&(Box::new(sample_request) as BoxedMessage))
        .expect("request codec");
    let direct: Result<ActorNodeRequest, _> =
        parrot_api::message::serde_remote_deserialize(&payload);
    assert!(
        direct.is_ok(),
        "binary-safe ActorNodeRequest wire roundtrip failed: {direct:?}"
    );
    registry
        .decode_incoming(&key, &payload)
        .expect("request decode");
    for (sequence, kind) in ["mem", "tcp", "quic"].into_iter().enumerate() {
        run_remote_tell(kind, sequence).await;
    }
    run_remote_tell_mtls(3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_cancellation_delivers_operation_cancel_to_the_handler() {
    for managed in [false, true] {
        cancel_after_admission(managed).await;
    }
}

async fn cancel_after_admission(managed: bool) {
    assert!(parrot_remote::codec_registry::CodecRegistry::global()
        .get("bin:parrot_orchestration::ActorCancelRequest#v1")
        .is_some());
    let started = Arc::new(Notify::new());
    let released = Arc::new(Notify::new());
    let cancelled = Arc::new(AtomicBool::new(false));
    let source = RemoteActorSystem::new(
        RemoteConfig::mem("orchestration-cancel-source").with_insecure_development(),
        Arc::new(Service::new(Default::default(), Default::default())),
    )
    .expect("cancellation source system");
    let target = RemoteActorSystem::new(
        RemoteConfig::mem("orchestration-cancel-target").with_insecure_development(),
        Arc::new(CancellationService {
            started: started.clone(),
            released: released.clone(),
            cancelled: cancelled.clone(),
        }),
    )
    .expect("cancellation target system");
    source.start().await.expect("start cancellation source");
    target.start().await.expect("start cancellation target");
    source
        .connect_mem_pair(&target)
        .await
        .expect("connect cancellation systems");
    let systems = parrot_orchestration_parrot_adapter::ActorRuntimeRegistry::default();
    let local = parrot::thread::ThreadActorSystem::shared(Default::default());
    local.set_remote_gateway(Arc::new(Gateway(source.gateway())));
    let handle = systems
        .register_shared("remote-runtime", local.clone(), 1)
        .unwrap();
    let bind = |path| handle.bind("tenant", "remote-test", "actor.remote", path);
    assert!(matches!(
        bind("parrot://orchestration-cancel-target/redirect"),
        Err(parrot_orchestration_parrot_adapter::ActorRuntimeError::Denied)
    ));
    let path = "parrot://orchestration-cancel-target/target";
    let adapter: Box<dyn NodeExecutor> = if managed {
        Box::new(bind(path).unwrap().with_tell())
    } else {
        Box::new(ActorNodeAdapter::remote_tell(
            source.remote_ref(path).unwrap(),
        ))
    };
    let cancellation = CancellationHandle::new();
    let operation = tokio::spawn({
        let cancellation = cancellation.clone();
        async move {
            adapter
                .execute_with_cancel(&node(), context(), &cancellation)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("remote handler should admit the operation");
    assert!(!operation.is_finished(), "admission cannot complete a tell");
    cancellation.cancel();
    let result = tokio::time::timeout(Duration::from_secs(2), operation)
        .await
        .expect("adapter cancellation should return")
        .expect("adapter task should join");
    assert!(matches!(result, Err(NodeError::Cancelled)));
    tokio::time::timeout(Duration::from_secs(2), async {
        while !cancelled.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("remote handler should observe ActorCancelRequest");
    systems
        .shutdown("remote-runtime", Duration::from_secs(1))
        .await
        .unwrap();
    local.shutdown_internal().await.unwrap();
    source
        .shutdown()
        .await
        .expect("shutdown cancellation source");
    target
        .shutdown()
        .await
        .expect("shutdown cancellation target");
}
