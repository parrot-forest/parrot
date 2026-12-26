//! External process-federation consumer for the Parrot Actor orchestration adapter.

#[cfg(test)]
mod tests {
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
    use parrot_orchestration_parrot_adapter::{ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse};
    use parrot_orchestration_runtime::NodeExecutor;
    use parrot_remote::{LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig};
    use std::any::Any;
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::sync::Arc;
    use std::time::Duration;

    const TARGET_ID: &str = "parrot-actor-federation-target";

    #[derive(Clone, Debug)]
    struct DurableService {
        ledger: PathBuf,
    }

    impl DurableService {
        fn record(&self, operation_id: &str) -> std::io::Result<bool> {
            let existing = fs::read_to_string(&self.ledger).unwrap_or_default();
            if existing.lines().any(|line| line == operation_id) {
                return Ok(false);
            }
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.ledger)?;
            writeln!(file, "{operation_id}")?;
            file.sync_data()?;
            Ok(true)
        }

        async fn handle(&self, request: ActorNodeRequest) -> ActorResult<ActorNodeResponse> {
            self.record(&request.operation_id).map_err(|error| {
                ActorError::MessageHandlingError(format!("operation ledger: {error}"))
            })?;
            Ok(ActorNodeResponse { output: request.input })
        }
    }

    #[async_trait]
    impl LocalLookup for DurableService {
        async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
            (path == "/target").then(|| Box::new(self.clone()) as BoxedActorRef)
        }
    }

    impl ActorRef for DurableService {
        fn send<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
            Box::pin(async move {
                let request = message.downcast::<ActorNodeRequest>().map_err(|_| {
                    ActorError::MessageHandlingError("unexpected ActorNodeRequest".into())
                })?;
                Ok(Box::new(self.handle(*request).await?) as BoxedMessage)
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
                let request = message.downcast::<ActorNodeRequest>().map_err(|_| {
                    ActorError::MessageHandlingError("unexpected ActorNodeRequest".into())
                })?;
                let _ = self.handle(*request).await?;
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
            id: "remote-tell".into(),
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
            application_id: "actor-federation".into(),
            runtime_id: "remote-runtime".into(),
            flow_version: 1,
            tenant_id: "tenant-a".into(),
            run_id: "stable-run".into(),
            node_id: "remote-tell".into(),
            step_id: "stable-step".into(),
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

    fn child_paths(root: &Path, generation: usize) -> (PathBuf, PathBuf) {
        (
            root.join(format!("ready-{generation}")),
            root.join("operation-ledger"),
        )
    }

    fn spawn_target(root: &Path, generation: usize) -> (Child, std::net::SocketAddr) {
        let (ready, ledger) = child_paths(root, generation);
        let executable = std::env::current_exe().expect("test executable");
        let child = Command::new(executable)
            .arg("--exact")
            .arg("tests::actor_federation_child")
            .arg("--nocapture")
            .env("PARROT_ACTOR_FEDERATION_CHILD", "1")
            .env("PARROT_ACTOR_FEDERATION_READY", &ready)
            .env("PARROT_ACTOR_FEDERATION_LEDGER", &ledger)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn target process");
        for _ in 0..500 {
            if let Ok(contents) = fs::read_to_string(&ready) {
                let address = contents.trim().parse().expect("target address");
                return (child, address);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let mut child = child;
        let _ = child.kill();
        let _ = child.wait();
        panic!("target process did not publish its address: {ready:?}");
    }

    async fn source_for(
        generation: usize,
        address: std::net::SocketAddr,
        root: &Path,
    ) -> Arc<RemoteActorSystem> {
        let source_id = format!("parrot-actor-federation-source-{generation}");
        let source = RemoteActorSystem::new(
            RemoteConfig::tcp(&source_id, Some("127.0.0.1:0".parse().unwrap()))
                .with_insecure_development(),
            Arc::new(DurableService {
                ledger: root.join(format!("source-ledger-{generation}")),
            }),
        )
        .expect("source system");
        source.start().await.expect("start source");
        source
            .connect(&NodeAddr::tcp(TARGET_ID, address))
            .await
            .expect("connect source to target");
        source
    }

    fn stop_target(mut child: Child) {
        let _ = child.kill();
        let _ = child.wait();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn independent_process_restart_reconnect_preserves_operation_idempotency() {
        if std::env::var_os("PARROT_ACTOR_FEDERATION_CHILD").is_some() {
            return;
        }
        let root = tempfile::tempdir().expect("fixture root");
        let (child_one, address_one) = spawn_target(root.path(), 1);
        let source_one = source_for(1, address_one, root.path()).await;
        let remote_one = source_one
            .remote_ref(&format!("parrot://{TARGET_ID}/target"))
            .expect("remote actor ref");
        ActorNodeAdapter::remote_tell(remote_one)
            .execute(&node(), context())
            .await
            .expect("first remote tell");
        assert_eq!(
            fs::read_to_string(root.path().join("operation-ledger"))
                .expect("operation ledger")
                .lines()
                .count(),
            1
        );
        source_one.shutdown().await.expect("shutdown first source");
        stop_target(child_one);

        let (child_two, address_two) = spawn_target(root.path(), 2);
        let source_two = source_for(2, address_two, root.path()).await;
        let remote_two = source_two
            .remote_ref(&format!("parrot://{TARGET_ID}/target"))
            .expect("reconnected actor ref");
        ActorNodeAdapter::remote_tell(remote_two)
            .execute(&node(), context())
            .await
            .expect("replayed remote tell");
        assert_eq!(
            fs::read_to_string(root.path().join("operation-ledger"))
                .expect("operation ledger after restart")
                .lines()
                .count(),
            1,
            "same operation id must not create a second business effect"
        );
        source_two.shutdown().await.expect("shutdown second source");
        stop_target(child_two);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_federation_child() {
        let (Some(ready), Some(ledger)) = (
            std::env::var_os("PARROT_ACTOR_FEDERATION_READY"),
            std::env::var_os("PARROT_ACTOR_FEDERATION_LEDGER"),
        ) else {
            return;
        };
        let system = RemoteActorSystem::new(
            RemoteConfig::tcp(TARGET_ID, Some("127.0.0.1:0".parse().unwrap()))
                .with_insecure_development(),
            Arc::new(DurableService {
                ledger: PathBuf::from(ledger),
            }),
        )
        .expect("target system");
        system.start().await.expect("start target");
        fs::write(ready, system.local_addr().expect("target address").to_string())
            .expect("publish target address");
        loop {
            if std::env::var_os("PARROT_ACTOR_FEDERATION_STOP").is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        system.shutdown().await.expect("shutdown target");
    }
}
