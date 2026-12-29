//! External process federation consumer for the FSM orchestration adapter.

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use parrot_actor::thread::{ThreadActorRef, ThreadActorSystem};
    use parrot_api::{
        address::ActorRef,
        errors::ActorError,
        message::Message,
        types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
    };
    use parrot_decision_core::{
        DecisionProbabilityBackend, ProbabilityRequest, ProbabilityRequestContext, TemporalState,
    };
    use parrot_fsm_actor::{
        DynFsmEngine, FsmEngineRegistry, FsmServiceActor, FsmWireRequest, FsmWireTransport,
        RemoteFsmClient, WireError, WireReply,
    };
    use parrot_fsm_core::prelude::*;
    use parrot_orchestration_core::{
        BudgetSnapshot, CapabilitySet, ExecutionProfile, Metadata, NodeContext, NodeOutcome,
        NodeSpec, OrchestrationValue, RunState, SchemaDescriptor, SchemaKind, SchemaSource,
        TraceContext,
    };
    use parrot_orchestration_durable::FileIdempotencyStore;
    use parrot_orchestration_fsm_adapter::{
        temporal_machine, DurableFsmBackend, DynEngineBackend, FnFsmBackend, FsmAdapterError,
        FsmBackend, FsmNode, FsmOperation, FsmProbabilityBackend, FsmRequest, FsmResponse,
        FsmTemporalStateBridge,
    };
    use parrot_orchestration_runtime::{IdempotencyStore, NodeExecutor};
    use parrot_remote::{
        tls::TlsConfig, LocalLookup, NodeAddr, RemoteActorRef, RemoteActorSystem, RemoteConfig,
    };
    use serde::{Deserialize, Serialize};
    use serde_json::Value;
    use std::any::Any;
    use std::collections::BTreeMap;
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::sync::Arc;
    use std::time::Duration;

    const TARGET_ID: &str = "parrot-fsm-process-target";
    const EVALUATE: &str = "decision.distribution.execute.v1";
    const LOOKUP: &str = "decision.distribution.lookup.v1";
    const RECEIPT: &str = "decision.distribution.receipt.v1";

    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    enum State {
        Pending,
        Approved,
    }

    fn engine(state_root: &Path) -> Arc<StateMachineEngine<State>> {
        Arc::new(
            StateMachine::builder::<State>("orders")
                .initial_state(State::Pending)
                .state(State::Pending)
                .done()
                .state(State::Approved)
                .final_state()
                .done()
                .transition(State::Pending, State::Approved)
                .id("approve")
                .on("approve")
                .done()
                .probabilistic_transition(State::Pending)
                .id("risk-split")
                .on("score")
                .remainder(RemainderPolicy::Stay)
                .branch(State::Approved, Prob::rational(3, 10))
                .id("score-pass")
                .done()
                .done()
                .persistence(Arc::new(FilePersistence::<State, ContextMap>::new(
                    state_root,
                )))
                .build_engine()
                .expect("fixture FSM definition"),
        )
    }

    struct Target(Child);

    impl Drop for Target {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[derive(Clone)]
    struct Gateway {
        actor: ThreadActorRef<FsmServiceActor>,
        ledger: PathBuf,
        definition_version: String,
        decisions: Arc<DurableFsmBackend>,
    }

    impl std::fmt::Debug for Gateway {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Gateway")
                .field("actor", &self.actor)
                .finish_non_exhaustive()
        }
    }

    fn record(root: &Path, kind: &str) {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.with_extension("calls"))
            .unwrap();
        writeln!(file, "{kind}").unwrap();
        file.sync_data().unwrap();
    }

    #[derive(
        Clone, Debug, serde::Serialize, serde::Deserialize, parrot_api_derive::RemoteMessage,
    )]
    #[remote(key = "bin:parrot_fsm_process::RemoteFsmEnvelope#v1")]
    struct RemoteFsmEnvelope {
        type_key: String,
        payload: Vec<u8>,
        trace_parent: Option<String>,
    }

    #[derive(
        Clone, Debug, serde::Serialize, serde::Deserialize, parrot_api_derive::RemoteMessage,
    )]
    #[remote(key = "bin:parrot_fsm_process::RemoteFsmReply#v1")]
    struct RemoteFsmReply {
        type_key: String,
        payload: Vec<u8>,
        correlation_id: Option<String>,
        reply_to: Option<String>,
        error: Option<WireError>,
    }

    impl Message for RemoteFsmEnvelope {
        type Result = RemoteFsmReply;
    }

    impl Message for RemoteFsmReply {
        type Result = ();
    }

    impl Gateway {
        async fn decision(&self, envelope: &RemoteFsmEnvelope) -> ActorResult<BoxedMessage> {
            let request: FsmRequest = serde_json::from_slice(&envelope.payload)
                .map_err(|error| ActorError::MessageHandlingError(error.to_string()))?;
            if request.tenant_id != "tenant-a"
                || request.machine_id != "orders"
                || request.definition_version != self.definition_version
                || request.operation != FsmOperation::Distribution
            {
                return Err(ActorError::MessageHandlingError(
                    "unauthorized FSM route".into(),
                ));
            }
            let id = request.idempotency_key.clone();
            let receipt = match envelope.type_key.as_str() {
                LOOKUP => {
                    record(&self.ledger, "lookup");
                    self.decisions.lookup_terminal(&request).await
                }
                EVALUATE => {
                    record(&self.ledger, "dispatch");
                    let result = self.decisions.execute(request).await;
                    if matches!(&result, Ok(r) if !r.unknown)
                        && std::env::var("PARROT_FSM_CRASH").as_deref() == Ok("after-commit")
                    {
                        std::process::exit(72);
                    }
                    result.map(Some)
                }
                _ => {
                    return Err(ActorError::MessageHandlingError(
                        "invalid ledger operation".into(),
                    ))
                }
            }
            .map_err(|error| ActorError::MessageHandlingError(error.to_string()))?;
            Ok(Box::new(RemoteFsmReply {
                type_key: RECEIPT.into(),
                payload: serde_json::to_vec(&receipt).unwrap(),
                correlation_id: Some(id),
                reply_to: None,
                error: None,
            }))
        }

        async fn forward(&self, request: FsmWireRequest) -> ActorResult<BoxedMessage> {
            // Observe wire traffic only. Caching responses here would hide
            // stale reads and prevent retries from reaching the real FSM.
            let key = format!(
                "{}:{}",
                request.type_key,
                String::from_utf8_lossy(&request.payload)
            );
            let fire = request.type_key.starts_with(parrot_fsm_actor::TYPE_FIRE);
            if fire {
                record(&self.ledger, "fire");
                if std::env::var("PARROT_FSM_CRASH").as_deref() == Ok("before-fire") {
                    std::process::exit(73);
                }
            }
            let response = self.actor.send(Box::new(request)).await?;
            let result = response
                .downcast::<Result<WireReply, WireError>>()
                .map_err(|_| {
                    ActorError::MessageHandlingError("unexpected FSM service reply".into())
                })?;
            let reply = match *result {
                Ok(reply) => RemoteFsmReply {
                    type_key: reply.type_key,
                    payload: reply.payload,
                    correlation_id: reply.correlation_id,
                    reply_to: reply.reply_to,
                    error: None,
                },
                Err(error) => RemoteFsmReply {
                    type_key: "error".into(),
                    payload: Vec::new(),
                    correlation_id: None,
                    reply_to: None,
                    error: Some(error),
                },
            };
            if reply.error.is_none() {
                if fire && std::env::var("PARROT_FSM_CRASH").as_deref() == Ok("after-fire") {
                    std::process::exit(74);
                }
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.ledger)
                    .map_err(|error| ActorError::MessageHandlingError(error.to_string()))?;
                writeln!(file, "{}\t{}", key, serde_json::to_string(&reply).unwrap())
                    .map_err(|error| ActorError::MessageHandlingError(error.to_string()))?;
                file.sync_data()
                    .map_err(|error| ActorError::MessageHandlingError(error.to_string()))?;
            }
            Ok(Box::new(reply) as BoxedMessage)
        }
    }

    #[async_trait]
    impl LocalLookup for Gateway {
        async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
            (path == "/user/parrot-fsm").then(|| Box::new(self.clone()) as BoxedActorRef)
        }
    }

    impl ActorRef for Gateway {
        fn send<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
            Box::pin(async move {
                let envelope = message.downcast::<RemoteFsmEnvelope>().map_err(|_| {
                    ActorError::MessageHandlingError("unexpected remote FSM message".into())
                })?;
                if matches!(envelope.type_key.as_str(), EVALUATE | LOOKUP) {
                    return self.decision(&envelope).await;
                }
                self.forward(FsmWireRequest {
                    type_key: envelope.type_key,
                    payload: envelope.payload,
                    trace_context: None,
                })
                .await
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
                let _ = self.send(message).await?;
                Ok(())
            })
        }

        fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
            Box::pin(async { Ok(()) })
        }

        fn path(&self) -> String {
            "/user/parrot-fsm".into()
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

    #[derive(Debug, Clone)]
    struct EmptyLookup;

    #[async_trait]
    impl LocalLookup for EmptyLookup {
        async fn lookup(&self, _path: &str) -> Option<BoxedActorRef> {
            None
        }
    }

    #[derive(Clone)]
    struct ActorWire {
        remote: RemoteActorRef,
        runtime: tokio::runtime::Handle,
    }

    impl FsmWireTransport for ActorWire {
        fn send_wire(
            &self,
            _uri: &str,
            type_key: &str,
            payload: Vec<u8>,
            trace_parent: Option<&str>,
        ) -> Result<WireReply, WireError> {
            let request = RemoteFsmEnvelope {
                type_key: type_key.into(),
                payload,
                trace_parent: trace_parent.map(str::to_owned),
            };
            let remote = self.remote.clone();
            tokio::task::block_in_place(|| {
                self.runtime.block_on(async move {
                    let response = remote.send(Box::new(request)).await.map_err(|error| {
                        WireError::new(500, "actor.send", true, error.to_string())
                    })?;
                    let response = response.downcast::<RemoteFsmReply>().map_err(|_| {
                        WireError::new(500, "actor.reply", false, "unexpected FSM reply")
                    })?;
                    if let Some(error) = response.error {
                        Err(error)
                    } else {
                        Ok(WireReply {
                            type_key: response.type_key,
                            payload: response.payload,
                            correlation_id: response.correlation_id,
                            reply_to: response.reply_to,
                        })
                    }
                })
            })
        }
    }

    fn paths(root: &Path, generation: usize) -> (PathBuf, PathBuf) {
        (
            root.join(format!("ready-{generation}")),
            root.join("fsm-ledger"),
        )
    }

    struct RemoteDecision(RemoteActorRef);

    impl RemoteDecision {
        async fn call(
            &self,
            kind: &str,
            request: &FsmRequest,
        ) -> Result<Option<FsmResponse>, FsmAdapterError> {
            let message = RemoteFsmEnvelope {
                type_key: kind.into(),
                payload: serde_json::to_vec(request)
                    .map_err(|e| FsmAdapterError::Conversion(e.to_string()))?,
                trace_parent: None,
            };
            let Ok(Ok(reply)) =
                tokio::time::timeout(Duration::from_secs(3), self.0.send(Box::new(message))).await
            else {
                return Ok(None);
            };
            let Ok(reply) = reply.downcast::<RemoteFsmReply>() else {
                return Ok(None);
            };
            if reply.type_key != RECEIPT
                || reply.error.is_some()
                || reply.correlation_id.as_ref() != Some(&request.idempotency_key)
            {
                return Ok(None);
            }
            Ok(
                serde_json::from_slice::<Option<FsmResponse>>(&reply.payload)
                    .ok()
                    .flatten()
                    .filter(|r| r.operation_id.as_ref() == Some(&request.idempotency_key)),
            )
        }
    }

    #[async_trait]
    impl FsmBackend for RemoteDecision {
        async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
            Ok(self.call(EVALUATE, &request).await?.unwrap_or(FsmResponse {
                operation_id: Some(request.idempotency_key),
                output: Value::Null,
                unknown: true,
                seed: None,
                samples: None,
                replay_digest: None,
            }))
        }

        async fn reconcile(
            &self,
            request: &FsmRequest,
        ) -> Result<Option<FsmResponse>, FsmAdapterError> {
            self.call(LOOKUP, request).await
        }
    }

    fn tls_paths(root: &Path, name: &str) -> (PathBuf, PathBuf, PathBuf) {
        (
            root.join(format!("{name}.cert.pem")),
            root.join(format!("{name}.key.pem")),
            root.join("ca.pem"),
        )
    }

    fn create_tls_material(root: &Path) {
        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().expect("generate FSM CA key");
        let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign FSM CA");
        fs::write(root.join("ca.pem"), ca_cert.pem()).expect("write FSM CA");
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        for name in [
            TARGET_ID,
            "parrot-fsm-process-source-1",
            "parrot-fsm-process-source-2",
            "parrot-fsm-process-source-3",
        ] {
            let mut params = rcgen::CertificateParams::new(vec![name.into()])
                .expect("create FSM certificate parameters");
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, name);
            let key = rcgen::KeyPair::generate().expect("generate FSM node key");
            let cert = params
                .signed_by(&key, &issuer)
                .expect("sign FSM node certificate");
            let (cert_path, key_path, _) = tls_paths(root, name);
            fs::write(cert_path, cert.pem()).expect("write FSM node certificate");
            fs::write(key_path, key.serialize_pem()).expect("write FSM node key");
        }
    }

    fn spawn_target(root: &Path, generation: usize) -> (Child, std::net::SocketAddr) {
        spawn_fault_target(root, generation, "")
    }

    fn spawn_fault_target(
        root: &Path,
        generation: usize,
        crash: &str,
    ) -> (Child, std::net::SocketAddr) {
        let (ready, ledger) = paths(root, generation);
        let (cert, key, ca) = tls_paths(root, TARGET_ID);
        let state_root = root.join("fsm-state");
        let child = Command::new(std::env::current_exe().expect("test executable"))
            .arg("--exact")
            .arg("tests::fsm_process_child")
            .arg("--nocapture")
            .env("PARROT_FSM_PROCESS_CHILD", "1")
            .env("PARROT_FSM_CRASH", crash)
            .env("PARROT_FSM_PROCESS_READY", &ready)
            .env("PARROT_FSM_PROCESS_LEDGER", &ledger)
            .env("PARROT_FSM_PROCESS_CERT", &cert)
            .env("PARROT_FSM_PROCESS_KEY", &key)
            .env("PARROT_FSM_PROCESS_CA", &ca)
            .env("PARROT_FSM_PROCESS_STATE_ROOT", &state_root)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn FSM target");
        for _ in 0..500 {
            if let Ok(contents) = fs::read_to_string(&ready) {
                return (child, contents.trim().parse().expect("FSM target address"));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let mut child = child;
        let _ = child.kill();
        let _ = child.wait();
        panic!("FSM target did not publish address: {ready:?}");
    }

    async fn source(
        generation: usize,
        address: std::net::SocketAddr,
        root: &Path,
    ) -> Arc<RemoteActorSystem> {
        let id = format!("parrot-fsm-process-source-{generation}");
        let (cert, key, ca) = tls_paths(root, &id);
        let system = RemoteActorSystem::new(
            RemoteConfig::tcp(&id, Some("127.0.0.1:0".parse().unwrap())).with_mtls(
                TlsConfig::from_file_paths(&cert, &key, &ca).expect("source mTLS material"),
                Vec::<String>::new(),
            ),
            Arc::new(EmptyLookup),
        )
        .expect("FSM source system");
        system.start().await.expect("start FSM source");
        system
            .connect(&NodeAddr::tcp(TARGET_ID, address))
            .await
            .expect("connect FSM source");
        system
    }

    fn node(instance_id: &str, event_id: &str) -> NodeSpec {
        NodeSpec {
            id: "fsm".into(),
            kind: "fsm.actor".into(),
            version: "1".into(),
            input_schema: schema("input"),
            output_schema: schema("output"),
            config: OrchestrationValue::Map(BTreeMap::from([
                ("operation".into(), OrchestrationValue::text("actor")),
                ("machine_id".into(), OrchestrationValue::text("orders")),
                (
                    "definition_version".into(),
                    OrchestrationValue::text("remote"),
                ),
                ("instance_id".into(), OrchestrationValue::text(instance_id)),
                ("event".into(), OrchestrationValue::text("approve")),
                ("event_id".into(), OrchestrationValue::text(event_id)),
            ])),
            execution: ExecutionProfile::Inline,
            timeout_ms: Some(2_000),
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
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

    fn context(run_id: &str) -> NodeContext {
        NodeContext {
            application_id: "fsm-process".into(),
            runtime_id: "remote".into(),
            flow_version: 1,
            tenant_id: "tenant-a".into(),
            run_id: run_id.into(),
            node_id: "fsm".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::Map(BTreeMap::new()),
            state: RunState::new(OrchestrationValue::Null),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(10, 1024),
            trace: TraceContext {
                trace_id: "trace-fsm-process".into(),
                span_id: "span-fsm-process".into(),
                parent_span_id: None,
            },
            deadline_unix_ms: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn independent_fsm_process_restart_reconnect_preserves_event_idempotency() {
        if std::env::var_os("PARROT_FSM_PROCESS_CHILD").is_some() {
            return;
        }
        let root = tempfile::tempdir().expect("fixture root");
        create_tls_material(root.path());
        let (child_one, address_one) = spawn_target(root.path(), 1);
        let source_one = source(1, address_one, root.path()).await;
        let remote_one = source_one
            .remote_ref(&format!("parrot://{TARGET_ID}/user/parrot-fsm"))
            .expect("FSM remote actor ref");
        let client_one = RemoteFsmClient::new(
            format!("parrot://{TARGET_ID}/user/parrot-fsm"),
            "orders",
            false,
            Arc::new(ActorWire {
                remote: remote_one,
                runtime: tokio::runtime::Handle::current(),
            }),
        );
        client_one
            .create_json("instance", None, ContextMap::new())
            .expect("create FSM instance");
        let backend_one = Arc::new(DynEngineBackend::new(Arc::new(client_one))) as Arc<_>;
        let first = FsmNode::new(backend_one)
            .execute(&node("instance", "event-1"), context("run-1"))
            .await
            .expect("first FSM orchestration operation");
        assert!(matches!(first, NodeOutcome::Completed { .. }));
        assert_eq!(
            fs::read_to_string(root.path().join("fsm-ledger"))
                .unwrap()
                .lines()
                .count(),
            2
        );
        source_one.shutdown().await.expect("shutdown source one");
        let mut child_one = child_one;
        let _ = child_one.kill();
        let _ = child_one.wait();

        let (child_two, address_two) = spawn_target(root.path(), 2);
        // The second source uses a newly issued client certificate signed by the
        // same CA. This models a rolling client certificate rotation while the
        // durable target restarts behind the same endpoint contract.
        let source_two = source(3, address_two, root.path()).await;
        let remote_two = source_two
            .remote_ref(&format!("parrot://{TARGET_ID}/user/parrot-fsm"))
            .expect("reconnected FSM actor ref");
        let client_two = Arc::new(RemoteFsmClient::new(
            format!("parrot://{TARGET_ID}/user/parrot-fsm"),
            "orders",
            false,
            Arc::new(ActorWire {
                remote: remote_two,
                runtime: tokio::runtime::Handle::current(),
            }),
        ));
        let backend_two = Arc::new(DynEngineBackend::new(client_two.clone())) as Arc<_>;
        let replay = FsmNode::new(backend_two)
            .execute(&node("instance", "event-1"), context("run-1"))
            .await
            .expect("replayed FSM orchestration operation");
        assert!(
            matches!(replay, NodeOutcome::Completed { output: OrchestrationValue::Map(ref fields), .. }
            if fields.get("duplicate") == Some(&OrchestrationValue::Bool(true)))
        );
        assert_eq!(
            fs::read_to_string(root.path().join("fsm-ledger"))
                .unwrap()
                .lines()
                .count(),
            3
        );
        let restored = client_two
            .get_json("instance")
            .expect("read restored FSM snapshot")
            .expect("restored FSM instance");
        assert_eq!(
            restored.get("current_state").and_then(Value::as_str),
            Some("Approved")
        );
        assert_eq!(restored.get("version").and_then(Value::as_u64), Some(2));
        source_two.shutdown().await.expect("shutdown source two");
        let mut child_two = child_two;
        let _ = child_two.kill();
        let _ = child_two.wait();
    }

    fn temporal_store(
        system: &Arc<RemoteActorSystem>,
        datum: bool,
        ledger: Option<Arc<dyn IdempotencyStore>>,
    ) -> FsmTemporalStateBridge {
        let uri = format!("parrot://{TARGET_ID}/user/parrot-fsm");
        let client = RemoteFsmClient::new(
            &uri,
            "windows",
            datum,
            Arc::new(ActorWire {
                remote: system.remote_ref(&uri).unwrap(),
                runtime: tokio::runtime::Handle::current(),
            }),
        );
        let native = Arc::new(DynEngineBackend::new(Arc::new(client)));
        let backend: Arc<dyn FsmBackend> = match ledger {
            None => native,
            Some(ledger) => Arc::new(DurableFsmBackend::new(native, ledger, "temporal")),
        };
        FsmTemporalStateBridge::new(
            backend,
            "windows",
            temporal_machine("windows")
                .build_compiled()
                .unwrap()
                .definition_version(),
        )
    }

    fn counter(sequence: u64) -> TemporalState {
        TemporalState {
            sequence,
            count: sequence,
            last_event_at: Some(sequence * 100),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn temporal_process_reads_committed_revisions() {
        let root = tempfile::tempdir().unwrap();
        create_tls_material(root.path());
        let (child, address) = spawn_target(root.path(), 1);
        let _target = Target(child);
        let system = source(1, address, root.path()).await;
        let mut ctx = ProbabilityRequestContext::for_policy("credit", "v1", None, 1);
        for datum in [false, true] {
            let store = temporal_store(&system, datum, None);
            let key = if datum { "datum" } else { "json" };
            for sequence in 1..=3 {
                ctx.idempotency_key = Some(format!("attempt-{sequence}"));
                let next = counter(sequence);
                assert!(store
                    .compare_and_set(key, sequence - 1, next.clone(), &ctx)
                    .await
                    .unwrap());
                assert_eq!(
                    store.load(key, &ctx).await.unwrap(),
                    Some(next),
                    "stale snapshot {key}"
                );
            }
        }
        system.shutdown().await.unwrap();
    }

    async fn temporal_handoff(
        system: &Arc<RemoteActorSystem>,
        ledger: Arc<dyn IdempotencyStore>,
        role: &str,
        datum: bool,
    ) {
        use parrot_decision_core::DecisionError;

        let open = || temporal_store(system, datum, Some(ledger.clone()));
        let store = open();
        let mut ctx = ProbabilityRequestContext::for_policy("credit", "v1", None, 1);
        ctx.tenant_id = "tenant-a".into();
        ctx.idempotency_key = Some("original-cas".into());
        let unknown = |err| {
            assert!(
                matches!(err, DecisionError::OutcomeUnknown {
                    operation_id: Some(ref id), ..
                } if id == "original-cas"),
                "{role}: {err:?}"
            )
        };
        // The new owner must observe the prior intent even after lease expiry.
        unknown(
            store
                .compare_and_set("credit", 0, counter(1), &ctx)
                .await
                .unwrap_err(),
        );
        if role == "dispatch" {
            system.shutdown().await.unwrap();
            return;
        }
        let committed = match role {
            "after-fire" => true,
            "before-fire" => false,
            _ => panic!("unexpected temporal handoff role"),
        };
        ctx.trace_id = "new-owner".into();
        assert_eq!(
            store.load("credit", &ctx).await.unwrap(),
            committed.then(|| counter(1))
        );
        let mut different = counter(1);
        different.count += 1;
        assert!(matches!(
            store.reconcile_compare_and_set("credit", 0, &different, &ctx).await,
            Err(DecisionError::Temporal(reason)) if reason.contains("different request")
        ));
        ctx.deadline_unix_ms = Some(1);
        let result = store
            .reconcile_compare_and_set("credit", 0, &counter(1), &ctx)
            .await;
        if committed {
            assert!(result.unwrap());
        } else {
            unknown(result.unwrap_err());
        }
        let offline = open();
        system.shutdown().await.unwrap();
        if committed {
            assert!(offline
                .reconcile_compare_and_set("credit", 0, &counter(1), &ctx)
                .await
                .unwrap());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn temporal_process_reconciles_only_committed_state_after_lost_reply() {
        for (fault, exit_code, datum) in [("before-fire", 73, true), ("after-fire", 74, false)] {
            let root = tempfile::tempdir().unwrap();
            let root = root.path();
            create_tls_material(root);
            let ledger = || FileIdempotencyStore::new(root.join("journal"));
            let (child, address) = spawn_fault_target(root, 1, fault);
            let mut target = Target(child);
            let first = source(1, address, root).await;
            const TTL: u64 = 1500;
            temporal_handoff(
                &first,
                Arc::new(ledger().with_lease_ttl_ms(TTL)),
                "dispatch",
                datum,
            )
            .await;
            let lease_expired = tokio::time::Instant::now() + Duration::from_millis(TTL + 50);
            let status = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(status) = target.0.try_wait().unwrap() {
                        break status;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("fault must terminate the original process");
            assert_eq!(status.code(), Some(exit_code));
            drop(target);

            let (child, address) = spawn_target(root, 2);
            let target = Target(child);
            let second = source(2, address, root).await;
            tokio::time::sleep_until(lease_expired).await;
            temporal_handoff(&second, Arc::new(ledger()), fault, !datum).await;
            assert_eq!(
                fs::read_to_string(root.join("fsm-ledger.calls")).unwrap(),
                "fire\n"
            );
            drop(target);
        }
    }

    fn credit_request() -> (ProbabilityRequest, ProbabilityRequestContext) {
        let request = ProbabilityRequest {
            policy_id: "credit".into(),
            policy_version: "v7".into(),
            seed: Some(41),
            max_samples: 100,
            input: OrchestrationValue::Map(BTreeMap::from([
                ("state".into(), OrchestrationValue::text("Pending")),
                ("event".into(), OrchestrationValue::text("score")),
                ("input".into(), OrchestrationValue::Map(BTreeMap::new())),
                (
                    "inference_budget".into(),
                    OrchestrationValue::Map(BTreeMap::from([
                        ("max_joint_states".into(), OrchestrationValue::Integer(99)),
                        ("max_rv_support".into(), OrchestrationValue::Integer(8)),
                        ("max_auto_iterations".into(), OrchestrationValue::Integer(4)),
                        ("expand_auto_steps".into(), OrchestrationValue::Bool(false)),
                    ])),
                ),
            ])),
        };
        let mut ctx = ProbabilityRequestContext::for_policy("credit", "v7", Some(41), 3);
        ctx.tenant_id = "tenant-a".into();
        ctx.budget.consumed_steps = 1;
        (request, ctx)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn decision_recomputes_exact_distribution_after_actor_restart() {
        let root = tempfile::tempdir().unwrap();
        create_tls_material(root.path());
        let (request, ctx) = credit_request();
        let mut previous = None;
        for generation in 1..=2 {
            let (child, addr) = spawn_target(root.path(), generation);
            let target = Target(child);
            let source = source(generation, addr, root.path()).await;
            let uri = format!("parrot://{TARGET_ID}/user/parrot-fsm");
            let remote = source.remote_ref(&uri).unwrap();
            let client = RemoteFsmClient::new(
                uri,
                "orders",
                false,
                Arc::new(ActorWire {
                    remote,
                    runtime: tokio::runtime::Handle::current(),
                }),
            );
            let journal_dir = root.path().join(format!("probability-{generation}"));
            let backend = Arc::new(DynEngineBackend::new(Arc::new(client)));
            let open = || {
                FsmProbabilityBackend::new(
                    Arc::new(DurableFsmBackend::new(
                        backend.clone(),
                        Arc::new(FileIdempotencyStore::new(&journal_dir)),
                        "credit",
                    )),
                    "orders",
                    "risk-v1",
                )
            };
            let policy = open();
            let answer = policy
                .evaluate_probability_with_context(request.clone(), ctx.clone())
                .await
                .unwrap();
            assert_eq!(answer.seed, Some(41));
            assert_eq!(answer.samples, 1);
            let OrchestrationValue::Map(ref result) = answer.output else {
                panic!("missing distribution")
            };
            assert_eq!(result["exact"], OrchestrationValue::Bool(true));
            assert_eq!(result["event"], OrchestrationValue::text("score"));
            assert_eq!(
                result["joint_states_evaluated"],
                OrchestrationValue::Integer(1)
            );
            let OrchestrationValue::Map(ref probabilities) = result["probabilities"] else {
                panic!("missing probabilities")
            };
            for (state, numerator) in [("Approved", 3), ("Pending", 7)] {
                let OrchestrationValue::Map(ref probability) = probabilities[state] else {
                    panic!("missing rational")
                };
                assert_eq!(probability["precision"], OrchestrationValue::text("exact"));
                assert_eq!(probability["num"], OrchestrationValue::Integer(numerator));
                assert_eq!(probability["den"], OrchestrationValue::Integer(10));
            }
            assert!(answer.replay_digest.starts_with("fsm-distribution:v1:"));
            if let Some(first) = &previous {
                assert_eq!(&answer, first);
            }
            let mut defaults = request.clone();
            let OrchestrationValue::Map(fields) = &mut defaults.input else {
                unreachable!()
            };
            fields.remove("inference_budget");
            let mut default_ctx = ctx.clone();
            default_ctx.idempotency_key = Some("default-budget".into());
            let by_default = policy
                .evaluate_probability_with_context(defaults, default_ctx)
                .await
                .unwrap();
            assert_eq!(answer.output, by_default.output);
            assert_ne!(answer.replay_digest, by_default.replay_digest);
            drop(policy);
            source.shutdown().await.unwrap();
            drop(target);
            let offline = open();
            let replay = offline
                .evaluate_probability_with_context(request.clone(), ctx.clone())
                .await
                .unwrap();
            assert_eq!(answer, replay);
            let mut changed = request.clone();
            changed.policy_version = "v8".into();
            let error = offline
                .evaluate_probability_with_context(changed, ctx.clone())
                .await
                .unwrap_err();
            assert!(
                matches!(error,parrot_decision_core::DecisionError::Probability(message)
                if message.contains("different request"))
            );
            previous = Some(answer);
            // Discard gateway cache: the next process must execute the engine.
            let ledger = root.path().join("fsm-ledger");
            let contents = fs::read_to_string(&ledger).unwrap();
            assert_eq!(contents.lines().count(), 2);
            for (i, line) in contents.lines().enumerate() {
                let key = line.split_once('\t').unwrap().0;
                let body: Value = serde_json::from_str(&key[key.find('{').unwrap()..]).unwrap();
                assert_eq!(body["maxJointStates"], 2);
                assert_eq!(body["maxRvSupport"], [8, 1024][i]);
                assert_eq!(body["maxAutoIterations"], [4, 64][i]);
                assert_eq!(body["expandAutoSteps"], i == 1);
            }
            fs::remove_file(ledger).unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn decision_recovers_lost_receipt_without_reexecuting_after_target_exit() {
        use parrot_decision_core::DecisionError;
        for (fault, exit_code) in [("before-compute", 71), ("after-commit", 72)] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            create_tls_material(root);
            let version = engine(&root.join("local"))
                .definition()
                .definition_version()
                .to_owned();
            let (request, mut ctx) = credit_request();
            ctx.idempotency_key = Some("receipt-1".into());
            ctx.request_id = "run-1".into();
            // Initial dispatch includes several synced files before the RPC.
            // Only the first client needs a short lease to exercise takeover.
            const INITIAL_TTL_MS: u64 = 5_000;
            let open = |remote: RemoteActorRef, ledger: FileIdempotencyStore| {
                FsmProbabilityBackend::new(
                    Arc::new(DurableFsmBackend::new(
                        Arc::new(RemoteDecision(remote)),
                        Arc::new(ledger),
                        "credit",
                    )),
                    "orders",
                    &version,
                )
            };
            let unknown = |error| {
                assert!(
                    matches!(error, DecisionError::OutcomeUnknown {
                operation_id: Some(ref id), ..
            } if id == "receipt-1"),
                    "expected unknown, got {error:?}"
                )
            };
            let uri = format!("parrot://{TARGET_ID}/user/parrot-fsm");
            let (child, addr) = spawn_fault_target(root, 1, fault);
            let mut target = Target(child);
            let first = source(1, addr, root).await;
            let client = || FileIdempotencyStore::new(root.join("client"));
            let policy = open(
                first.remote_ref(&uri).unwrap(),
                client().with_lease_ttl_ms(INITIAL_TTL_MS),
            );
            let started = tokio::time::Instant::now();
            unknown(
                policy
                    .evaluate_probability_with_context(request.clone(), ctx.clone())
                    .await
                    .unwrap_err(),
            );
            // This client has no renewal task. The claim was created before the
            // response, so this upper bound also covers time spent reconnecting.
            let after_expiry =
                tokio::time::Instant::now() + Duration::from_millis(INITIAL_TTL_MS + 30);
            let status = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(status) = target.0.try_wait().unwrap() {
                        break status;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                let calls = fs::read_to_string(root.join("fsm-ledger.calls")).unwrap_or_default();
                panic!(
                    "target did not exit at {fault} after {:?}, dispatches={}, entries={}",
                    started.elapsed(),
                    calls.lines().filter(|line| *line == "dispatch").count(),
                    calls.lines().filter(|line| *line == "entered").count()
                );
            });
            assert_eq!(status.code(), Some(exit_code), "{fault}");
            let calls = fs::read_to_string(root.join("fsm-ledger.calls")).unwrap();
            assert_eq!(
                calls.lines().collect::<Vec<_>>(),
                ["dispatch", "entered"],
                "{fault}"
            );
            first.shutdown().await.unwrap();
            drop(policy);
            drop(target);
            let (child, addr) = spawn_target(root, 2);
            let target = Target(child);
            let second = source(2, addr, root).await;
            let remote = second.remote_ref(&uri).unwrap();
            let a = open(remote.clone(), client());
            let b = open(remote.clone(), client());
            tokio::time::sleep_until(after_expiry).await;
            // Even an ordinary retry after the client lease expires must not dispatch.
            unknown(
                a.evaluate_probability_with_context(request.clone(), ctx.clone())
                    .await
                    .unwrap_err(),
            );
            let mut different = request.clone();
            different.policy_version = "v8".into();
            assert!(matches!(
                a.reconcile_probability_with_context(different, ctx.clone()).await,
                Err(DecisionError::Probability(message)) if message.contains("different request")
            ));
            ctx.trace_id = "new-trace".into();
            let (one, two) = tokio::join!(
                a.reconcile_probability_with_context(request.clone(), ctx.clone()),
                b.reconcile_probability_with_context(request.clone(), ctx.clone())
            );
            let mut recovered = None;
            for result in [one, two] {
                match result {
                    Err(e) => unknown(e),
                    Ok(r) => {
                        if let Some(previous) = &recovered {
                            assert_eq!(&r, previous);
                        }
                        recovered = Some(r);
                    }
                }
            }
            second.shutdown().await.unwrap();
            drop(target);
            let offline = open(remote, client());
            let replay = offline
                .reconcile_probability_with_context(request.clone(), ctx.clone())
                .await;
            if fault == "after-commit" {
                let answer =
                    recovered.expect("one recovery worker must observe the committed receipt");
                assert_eq!(answer.samples, 1);
                assert_eq!(answer.seed, Some(41));
                assert!(answer.replay_digest.starts_with("fsm-distribution:v1:"));
                assert_eq!(replay.unwrap(), answer);
                assert_eq!(
                    offline
                        .evaluate_probability_with_context(request, ctx)
                        .await
                        .unwrap(),
                    answer
                );
            } else {
                assert!(recovered.is_none());
                unknown(replay.unwrap_err());
            }
            let calls = fs::read_to_string(root.join("fsm-ledger.calls")).unwrap();
            let count = |name: &str| calls.lines().filter(|line| *line == name).count();
            assert_eq!(count("dispatch"), 1);
            assert_eq!(count("entered"), 1);
            assert!(count("lookup") >= 1);
            if fault == "after-commit" {
                assert_eq!(count("lookup"), 1);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fsm_process_child() {
        if let Ok(role) = std::env::var("PARROT_FSM_HANDOFF_ROLE") {
            handoff(&role).await;
            println!("FSM_FINISHED {role}");
            return;
        }
        let (Some(ready), Some(ledger)) = (
            std::env::var_os("PARROT_FSM_PROCESS_READY"),
            std::env::var_os("PARROT_FSM_PROCESS_LEDGER"),
        ) else {
            return;
        };
        let registry = FsmEngineRegistry::new();
        let state_root = PathBuf::from(
            std::env::var_os("PARROT_FSM_PROCESS_STATE_ROOT").expect("FSM state root"),
        );
        let machine = registry.register(engine(&state_root));
        registry.register(Arc::new(
            temporal_machine("windows")
                .persistence(Arc::new(FilePersistence::new(state_root.join("windows"))))
                .build_engine()
                .unwrap(),
        ));
        let definition_version = machine.definition_version().to_owned();
        let ledger = PathBuf::from(ledger);
        if let Some(root) = std::env::var_os("PARROT_FSM_NEW_CA") {
            create_tls_material(Path::new(&root));
        }
        let journal = ledger.with_extension("decisions");
        let calls = ledger.clone();
        let compute = Arc::new(DynEngineBackend::new(machine));
        let decisions = Arc::new(DurableFsmBackend::new(
            Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
                let compute = compute.clone();
                let calls = calls.clone();
                async move {
                    record(&calls, "entered");
                    if std::env::var("PARROT_FSM_CRASH").as_deref() == Ok("before-compute") {
                        std::process::exit(71);
                    }
                    compute.execute(request).await
                }
            })),
            Arc::new(FileIdempotencyStore::new(journal)),
            "target",
        ));
        let thread_system = ThreadActorSystem::shared(Default::default());
        let actor = thread_system
            .spawn_at(
                FsmServiceActor::new(registry),
                "/user/parrot-fsm",
                None,
                Default::default(),
            )
            .await
            .expect("spawn FSM service actor");
        let remote = RemoteActorSystem::new(
            RemoteConfig::tcp(TARGET_ID, Some("127.0.0.1:0".parse().unwrap())).with_mtls(
                TlsConfig::from_file_paths(
                    &PathBuf::from(
                        std::env::var_os("PARROT_FSM_PROCESS_CERT").expect("target cert"),
                    ),
                    &PathBuf::from(std::env::var_os("PARROT_FSM_PROCESS_KEY").expect("target key")),
                    &PathBuf::from(std::env::var_os("PARROT_FSM_PROCESS_CA").expect("target CA")),
                )
                .expect("target mTLS material"),
                Vec::<String>::new(),
            ),
            Arc::new(Gateway {
                actor,
                ledger,
                definition_version,
                decisions,
            }),
        )
        .expect("FSM target remote system");
        remote.start().await.expect("start FSM target");
        // The parent starts parsing as soon as the ready path is visible.
        let ready = PathBuf::from(ready);
        let pending = ready.with_extension("pending");
        fs::write(
            &pending,
            remote.local_addr().expect("FSM target address").to_string(),
        )
        .expect("write FSM target address");
        fs::rename(pending, ready).expect("publish FSM target address");
        println!("FSM_READY {}", remote.local_addr().unwrap());
        std::io::stdout().flush().unwrap();
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn handoff(role: &str) {
        use parrot_decision_core::DecisionError;
        use parrot_orchestration_durable::service::{
            DurableServiceClient, TcpDurableServiceTransport,
        };
        use parrot_orchestration_runtime::DurableNamespace;
        let root = PathBuf::from(std::env::var_os("PARROT_FSM_TLS_DIR").unwrap());
        let address = std::env::var("PARROT_FSM_ENDPOINT")
            .unwrap()
            .parse()
            .unwrap();
        let generation = if role == "dispatch" { 1 } else { 2 };
        let system = source(generation, address, &root).await;
        let remote = system
            .remote_ref(&format!("parrot://{TARGET_ID}/user/parrot-fsm"))
            .unwrap();
        let client = Arc::new(DurableServiceClient::new(
            Arc::new(TcpDurableServiceTransport::new(
                std::env::var("PARROT_FSM_LEDGER").unwrap(),
            )),
            DurableNamespace::new("fixture", "fsm", "tenant-a", ""),
        ));
        if let Ok(codec) = std::env::var("PARROT_FSM_TEMPORAL_CODEC") {
            let datum = match codec.as_str() {
                "json" => false,
                "datum" => true,
                _ => panic!("invalid temporal codec"),
            };
            temporal_handoff(&system, client, role, datum).await;
            println!("TEMPORAL_FINISHED {role} {codec}");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let version = engine(dir.path())
            .definition()
            .definition_version()
            .to_owned();
        let open = || {
            FsmProbabilityBackend::new(
                Arc::new(DurableFsmBackend::new(
                    Arc::new(RemoteDecision(remote.clone())),
                    client.clone(),
                    "credit",
                )),
                "orders",
                &version,
            )
        };
        let (request, mut ctx) = credit_request();
        ctx.idempotency_key = Some("receipt-1".into());
        ctx.request_id = "run-1".into();
        let unknown = |err| {
            assert!(
                matches!(err, DecisionError::OutcomeUnknown { operation_id: Some(ref id), .. } if id == "receipt-1"),
                "{err:?}"
            )
        };
        let policy = open();
        unknown(
            policy
                .evaluate_probability_with_context(request.clone(), ctx.clone())
                .await
                .unwrap_err(),
        );
        if role == "dispatch" {
            system.shutdown().await.unwrap();
            return;
        }
        let mut different = request.clone();
        different.policy_version = "v8".into();
        assert!(
            matches!(policy.reconcile_probability_with_context(different, ctx.clone()).await,
            Err(DecisionError::Probability(message)) if message.contains("different request"))
        );
        ctx.trace_id = "transferred".into();
        let result = policy
            .reconcile_probability_with_context(request.clone(), ctx.clone())
            .await;
        system.shutdown().await.unwrap();
        match role {
            "before-compute" => unknown(result.unwrap_err()),
            "after-commit" => {
                let answer = result.unwrap();
                assert_eq!(answer.samples, 1);
                assert_eq!(answer.seed, Some(41));
                assert!(answer.replay_digest.starts_with("fsm-distribution:v1:"));
                assert_eq!(
                    open()
                        .evaluate_probability_with_context(request, ctx)
                        .await
                        .unwrap(),
                    answer
                );
            }
            _ => panic!("invalid recovery role"),
        }
    }
}
