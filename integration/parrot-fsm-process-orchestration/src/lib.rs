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
    use parrot_orchestration_fsm_adapter::{DynEngineBackend, FsmNode};
    use parrot_orchestration_runtime::NodeExecutor;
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
                .persistence(Arc::new(FilePersistence::<State, ContextMap>::new(
                    state_root,
                )))
                .build_engine()
                .expect("fixture FSM definition"),
        )
    }

    fn operation_key(request: &FsmWireRequest) -> String {
        let payload = String::from_utf8_lossy(&request.payload);
        let event_id = serde_json::from_str::<Value>(&payload)
            .ok()
            .and_then(|value| value.get("eventId").and_then(Value::as_str).map(str::to_owned));
        format!(
            "{}:{}",
            request.type_key,
            event_id.unwrap_or_else(|| payload.to_string())
        )
    }

    #[derive(Clone, Debug)]
    struct Gateway {
        actor: ThreadActorRef<FsmServiceActor>,
        ledger: PathBuf,
    }

    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize, parrot_api_derive::RemoteMessage)]
    #[remote(key = "bin:parrot_fsm_process::RemoteFsmEnvelope#v1")]
    struct RemoteFsmEnvelope {
        type_key: String,
        payload: Vec<u8>,
        trace_parent: Option<String>,
    }

    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize, parrot_api_derive::RemoteMessage)]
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
        async fn forward(&self, request: FsmWireRequest) -> ActorResult<BoxedMessage> {
            let key = operation_key(&request);
            let existing = fs::read_to_string(&self.ledger).unwrap_or_default();
            if let Some(line) = existing.lines().find(|line| line.starts_with(&format!("{key}\t"))) {
                let reply: RemoteFsmReply = serde_json::from_str(line.split_once('\t').unwrap().1)
                    .map_err(|error| ActorError::MessageHandlingError(error.to_string()))?;
                return Ok(Box::new(reply) as BoxedMessage);
            }
            let response = self.actor.send(Box::new(request)).await?;
            let result = response.downcast::<Result<WireReply, WireError>>().map_err(|_| {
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
        (root.join(format!("ready-{generation}")), root.join("fsm-ledger"))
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
        let ca_cert = ca_params
            .self_signed(&ca_key)
            .expect("self-sign FSM CA");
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
        let (ready, ledger) = paths(root, generation);
        let (cert, key, ca) = tls_paths(root, TARGET_ID);
        let state_root = root.join("fsm-state");
        let child = Command::new(std::env::current_exe().expect("test executable"))
            .arg("--exact")
            .arg("tests::fsm_process_child")
            .arg("--nocapture")
            .env("PARROT_FSM_PROCESS_CHILD", "1")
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
                ("definition_version".into(), OrchestrationValue::text("remote")),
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
        assert_eq!(fs::read_to_string(root.path().join("fsm-ledger")).unwrap().lines().count(), 2);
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
        assert!(matches!(replay, NodeOutcome::Completed { .. }));
        assert_eq!(fs::read_to_string(root.path().join("fsm-ledger")).unwrap().lines().count(), 2);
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fsm_process_child() {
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
        registry.register(engine(&state_root));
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
                    &PathBuf::from(std::env::var_os("PARROT_FSM_PROCESS_CERT").expect("target cert")),
                    &PathBuf::from(std::env::var_os("PARROT_FSM_PROCESS_KEY").expect("target key")),
                    &PathBuf::from(std::env::var_os("PARROT_FSM_PROCESS_CA").expect("target CA")),
                )
                .expect("target mTLS material"),
                Vec::<String>::new(),
            ),
            Arc::new(Gateway {
                actor,
                ledger: PathBuf::from(ledger),
            }),
        )
        .expect("FSM target remote system");
        remote.start().await.expect("start FSM target");
        fs::write(ready, remote.local_addr().expect("FSM target address").to_string())
            .expect("publish FSM target address");
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
