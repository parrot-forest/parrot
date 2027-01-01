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
    use parrot_orchestration_durable::{
        service::{
            serve_tcp, DurableServiceClient, StoreBackedDurableService, TcpDurableServiceTransport,
        },
        FileAtomicDurableStore, FileDurableServiceStore,
    };
    use parrot_orchestration_parrot_adapter::{
        ActorCancelRequest, ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse,
        ActorStreamCommand, ActorStreamFrame, ActorStreamId, ActorStreamItem, ActorStreamJournal,
        ActorStreamServer, ActorTellJournal, ActorTellOutcome, ActorTellReceipt, ChannelStreamSink,
        StreamChunk, StreamSink, StreamSinkError,
    };
    use parrot_orchestration_parrot_adapter::{
        ActorStreamManifest, ActorStreamOutcome, ActorStreamReceipt, ActorStreamRecovery,
    };
    use parrot_orchestration_runtime::{
        CancellationHandle, DurableNamespace, NodeError, NodeExecutor,
    };
    use parrot_remote::{LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig};
    use std::any::Any;
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::sync::Arc;
    use std::time::Duration;

    const TARGET_ID: &str = "parrot-actor-federation-target";
    #[path = "handoff.rs"]
    mod receipts;

    #[derive(Clone)]
    struct DurableService {
        ledger: PathBuf,
        streams: ActorStreamServer,
    }

    impl std::fmt::Debug for DurableService {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("DurableService")
        }
    }

    struct ProducerGuard(PathBuf);
    impl Drop for ProducerGuard {
        fn drop(&mut self) {
            fs::write(&self.0, b"dropped").unwrap();
        }
    }

    impl DurableService {
        async fn stream(&self, command: ActorStreamCommand) -> ActorStreamFrame {
            let ledger = self.ledger.clone();
            let id = ActorStreamId::from_command(&command);
            self.streams
                .handle(command, move |request| {
                    if let Some(decision) = request.run_id.strip_prefix("partial-") {
                        let decision = match decision {
                            "success" => {
                                ActorStreamOutcome::Completed(OrchestrationValue::text("charged"))
                            }
                            "failed" => ActorStreamOutcome::Failed {
                                code: "declined".into(),
                            },
                            "cancel" => ActorStreamOutcome::Cancelled,
                            _ => panic!("unknown decision"),
                        };
                        let mut manifest = ActorStreamManifest::new(&id).unwrap();
                        manifest.record(&request.input).unwrap();
                        let first =
                            futures::stream::once(
                                async move { ActorStreamItem::Chunk(request.input) },
                            );
                        let last = futures::stream::once(async move {
                            let receipt = manifest.receipt("external-operation", decision).unwrap();
                            let mut file = OpenOptions::new()
                                .create_new(true)
                                .write(true)
                                .open(ledger.with_extension("receipt"))
                                .unwrap();
                            serde_json::to_writer(&mut file, &(id, receipt)).unwrap();
                            file.sync_all().unwrap();
                            std::process::exit(73)
                        });
                        return futures::StreamExt::boxed(futures::StreamExt::chain(first, last));
                    }
                    let guard = ProducerGuard(ledger.with_extension("released"));
                    futures::StreamExt::boxed(futures::stream::unfold(
                        (0, request, ledger, guard),
                        |(index, request, ledger, guard)| async move {
                            if index == 0 {
                                if request.run_id == "journal-run" {
                                    let mut openings = OpenOptions::new()
                                        .create(true)
                                        .append(true)
                                        .open(ledger.with_extension("count"))
                                        .unwrap();
                                    openings.write_all(b"1").unwrap();
                                }
                                fs::write(
                                    ledger.with_extension("opened"),
                                    request.operation_id.as_bytes(),
                                )
                                .unwrap();
                                return Some((
                                    ActorStreamItem::Chunk(request.input.clone()),
                                    (1, request, ledger, guard),
                                ));
                            }
                            if request.step_id == "durable-step" || request.run_id == "journal-run"
                            {
                                assert_eq!(index, 1);
                                return Some((
                                    ActorStreamItem::Complete(OrchestrationValue::Bytes(vec![
                                        0, 255, 3,
                                    ])),
                                    (2, request, ledger, guard),
                                ));
                            }
                            fs::write(ledger.with_extension("pull"), b"waiting").unwrap();
                            std::future::pending().await
                        },
                    ))
                })
                .await
        }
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
            if request.idempotency_key.starts_with("actor-tell-v1-") {
                let root = self.ledger.parent().unwrap();
                let journal = match std::env::var("PARROT_ACTOR_STORE") {
                    Ok(endpoint) => receipts::tell(receipts::client(endpoint)),
                    Err(_) => tell_journal(root),
                };
                let claim = journal
                    .claim(&request)
                    .await
                    .unwrap()
                    .expect("exclusive claim");
                let receipt = claim
                    .receipt("invoice-123", ActorTellOutcome::Completed)
                    .unwrap();
                // One durable insert models the entire business commit, including its receipt.
                let mut file = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(root.join(&request.idempotency_key))
                    .unwrap();
                serde_json::to_writer(&mut file, &receipt).unwrap();
                file.sync_all().unwrap();
                if request.run_id == "lost-reply" {
                    std::process::exit(72);
                }
                if request.run_id == "tell-timeout" {
                    // No transport reply. Only a matching cancellation can end this process.
                    fs::write(self.ledger.with_extension("waiting"), request.operation_id).unwrap();
                    return std::future::pending().await;
                }
                claim.settle(&receipt).await.unwrap();
                return Ok(ActorNodeResponse {
                    output: OrchestrationValue::Null,
                });
            }
            let first = self.record(&request.operation_id).map_err(|error| {
                ActorError::MessageHandlingError(format!("operation ledger: {error}"))
            })?;
            if first && std::env::var_os("PARROT_ACTOR_DROP_RECEIPT").is_some() {
                std::process::exit(71);
            }
            Ok(ActorNodeResponse {
                output: request.input,
            })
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
                if message.is::<ActorCancelRequest>() {
                    self.deliver(message).await?;
                    return Ok(Box::new(()) as BoxedMessage);
                }
                if message.is::<ActorStreamCommand>() {
                    return Ok(
                        Box::new(self.stream(*message.downcast().unwrap()).await) as BoxedMessage
                    );
                }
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
                if message.is::<ActorCancelRequest>() {
                    let cancel = message.downcast::<ActorCancelRequest>().unwrap();
                    if cancel.operation_id.starts_with("direct-timeout") {
                        assert_eq!(cancel.reason, "actor exchange timed out");
                        fs::write(self.ledger.with_extension("cancelled"), cancel.operation_id)
                            .unwrap();
                        return Ok(());
                    }
                    let path = self.ledger.with_extension("waiting");
                    if path.exists() {
                        assert_eq!(fs::read_to_string(path).unwrap(), cancel.operation_id);
                        assert_eq!(cancel.reason, "actor exchange timed out");
                        fs::write(self.ledger.with_extension("cancelled"), cancel.operation_id)
                            .unwrap();
                        std::process::exit(74);
                    }
                    return Ok(());
                }
                if message.is::<ActorStreamCommand>() {
                    self.stream(*message.downcast().unwrap()).await;
                    return Ok(());
                }
                let request = message.downcast::<ActorNodeRequest>().map_err(|_| {
                    ActorError::MessageHandlingError("unexpected ActorNodeRequest".into())
                })?;
                if matches!(
                    request.run_id.as_str(),
                    "direct-timeout" | "direct-timeout-detail"
                ) {
                    assert!(
                        self.record(&request.operation_id).unwrap(),
                        "duplicate dispatch"
                    );
                    return Err(if request.run_id == "direct-timeout" {
                        ActorError::Timeout
                    } else {
                        ActorError::TimeoutDetail("ack expired".into())
                    });
                }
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

    #[tokio::test]
    async fn direct_tell_timeout_cancels_the_original_operation_without_redispatch() {
        use parrot_orchestration_runtime::{
            CheckpointStatus, CheckpointStore, RunContextOverrides, RuntimeError,
        };
        for run in ["direct-timeout", "direct-timeout-detail"] {
            let root = tempfile::tempdir().unwrap();
            let ledger = root.path().join("ledger");
            let target = DurableService {
                ledger: ledger.clone(),
                streams: ActorStreamServer::new(
                    std::num::NonZeroUsize::MIN,
                    Duration::from_secs(5),
                ),
            };
            let engine = runtime(Arc::new(
                ActorNodeAdapter::new(Box::new(target)).with_tell(),
            ));
            let store = Arc::new(FileAtomicDurableStore::new(root.path().join("store")));
            let result = engine
                .run_with_cancel_and_budget_context_and_checkpoint(
                    run,
                    OrchestrationValue::text("charge"),
                    &CancellationHandle::new(),
                    false,
                    parrot_orchestration_core::BudgetSnapshot::new(20, 60_000),
                    RunContextOverrides {
                        tenant_id: "tenant-a".into(),
                        ..Default::default()
                    },
                    store.clone(),
                )
                .await;
            let cp = store.load(run).await.unwrap().unwrap();
            assert!(
                matches!(cp.status, CheckpointStatus::Unknown { .. }),
                "{result:?}"
            );
            let operation = format!("{run}:{}", cp.active_nodes[0].context.step_id);
            assert!(
                matches!(&result, Err(RuntimeError::Unknown { operation_id, .. })
                if operation_id == &operation),
                "{result:?}"
            );
            assert_eq!(
                fs::read_to_string(ledger.with_extension("cancelled")).unwrap(),
                operation
            );
            assert_eq!(
                fs::read_to_string(ledger).unwrap(),
                format!("{operation}\n")
            );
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

    // Multiple round trips and journal flushes share one node deadline.
    // Keep the short tell and explicit timeout fixtures independent.
    fn stream_node() -> NodeSpec {
        NodeSpec {
            timeout_ms: Some(15_000),
            ..node()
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

    struct Target(Child);

    impl Drop for Target {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn spawn_target(root: &Path, generation: usize) -> (Target, std::net::SocketAddr) {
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
        let child = Target(child);
        for _ in 0..500 {
            if let Ok(contents) = fs::read_to_string(&ready) {
                let address = contents.trim().parse().expect("target address");
                return (child, address);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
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
                streams: ActorStreamServer::new(
                    std::num::NonZeroUsize::MIN,
                    Duration::from_secs(20),
                ),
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

    async fn wait_for(path: &Path) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("child did not reach expected stream phase");
    }

    async fn interrupt_stream(action: &str) {
        let root = tempfile::tempdir().unwrap();
        let (child, addr) = spawn_target(root.path(), 3);
        let source = source_for(3, addr, root.path()).await;
        let remote = source
            .remote_ref(&format!("parrot://{TARGET_ID}/target"))
            .unwrap();
        let (sink, mut chunks) = ChannelStreamSink::channel(std::num::NonZeroUsize::MIN);
        let adapter =
            ActorNodeAdapter::new(Box::new(remote)).with_incremental_stream(move |_| sink.clone());
        let token = CancellationHandle::new();
        let cancellation = token.clone();
        let task = tokio::spawn(async move {
            adapter
                .execute_with_cancel(&stream_node(), context(), &token)
                .await
        });
        let first = tokio::time::timeout(Duration::from_secs(3), chunks.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.sequence, 0);
        assert!(!first.is_final);
        assert_eq!(first.content, context().input);
        let (_, ledger) = child_paths(root.path(), 3);
        wait_for(&ledger.with_extension("pull")).await;
        assert!(!task.is_finished());
        if action == "crash" {
            drop(child);
            let outcome = tokio::time::timeout(Duration::from_secs(3), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(
                matches!(outcome, parrot_orchestration_core::NodeOutcome::Unknown { operation_id, .. }
                if operation_id == first.request_id)
            );
        } else {
            if action == "drop" {
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
            } else {
                cancellation.cancel();
                assert!(matches!(task.await.unwrap(), Err(NodeError::Cancelled)));
            }
            wait_for(&ledger.with_extension("released")).await;
            drop(child);
        }
        assert!(tokio::time::timeout(Duration::from_secs(2), chunks.recv())
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            fs::read_to_string(ledger.with_extension("opened")).unwrap(),
            first.request_id
        );
        source.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn incremental_stream_interruptions_preserve_partial_outcome_and_release_producer() {
        for action in ["crash", "cancel", "drop"] {
            interrupt_stream(action).await;
        }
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
        drop(child_one);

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
        drop(child_two);
    }

    fn journal(root: &Path) -> ActorStreamJournal {
        ActorStreamJournal::new(Arc::new(FileAtomicDurableStore::new(
            root.join("stream-store"),
        )))
    }

    #[derive(Default)]
    struct Consumer {
        chunks: std::sync::Mutex<Vec<StreamChunk>>,
        lose_close: bool,
    }

    #[async_trait]
    impl StreamSink for Consumer {
        async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
            self.chunks.lock().unwrap().push(chunk);
            Ok(())
        }
        async fn close(&self) -> Result<(), StreamSinkError> {
            if self.lose_close {
                Err(StreamSinkError::Retryable("lost consumer close".into()))
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durable_stream_replays_only_unconfirmed_tail_in_an_independent_process() {
        let root = tempfile::tempdir().unwrap();
        let (child, addr) = spawn_target(root.path(), 4);
        let source = source_for(4, addr, root.path()).await;
        let remote = source
            .remote_ref(&format!("parrot://{TARGET_ID}/target"))
            .unwrap();
        let state = journal(root.path());
        let sink = Arc::new(Consumer {
            lose_close: true,
            ..Default::default()
        });
        let incoming = sink.clone();
        let identity = root.path().join("invocation.json");
        let adapter = ActorNodeAdapter::new(Box::new(remote)).with_incremental_stream(move |id| {
            fs::write(&identity, serde_json::to_vec(id).unwrap()).unwrap();
            state
                .subscribe(id.clone(), "primary", incoming.clone())
                .unwrap()
        });
        let mut ctx = context();
        ctx.step_id = "durable-step".into();
        let outcome = adapter.execute(&stream_node(), ctx).await.unwrap();
        assert!(
            matches!(&outcome, parrot_orchestration_core::NodeOutcome::Unknown { reason, .. } if reason.contains("lost consumer close")),
            "expected a lost close acknowledgement, got {outcome:?}"
        );
        assert_eq!(sink.chunks.lock().unwrap().len(), 2);
        drop(child);
        source.shutdown().await.unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::durable_replay_child", "--nocapture"])
            .env("PARROT_ACTOR_RECOVERY_ROOT", root.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{:?}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(fs::read(root.path().join("recovered")).unwrap(), b"ok");
    }

    #[tokio::test]
    async fn durable_replay_child() {
        if let Some(root) = std::env::var_os("PARROT_ACTOR_PARTIAL_RECOVERY") {
            return recover_partial(
                Path::new(&root),
                &std::env::var("PARROT_ACTOR_PARTIAL_RUN").unwrap(),
            )
            .await;
        }
        if let Some(root) = std::env::var_os("PARROT_ACTOR_TELL_RECOVERY") {
            return recover_tell(Path::new(&root)).await;
        }
        if let Ok(root) = std::env::var("PARROT_ACTOR_BOUND_RECOVERY") {
            return recover_bound_stream(Path::new(&root)).await;
        }
        if let Ok(role) = std::env::var("PARROT_ACTOR_HANDOFF_ROLE") {
            handoff(&role).await;
            println!("ACTOR_FINISHED {role}");
            return;
        }
        let Some(root) = std::env::var_os("PARROT_ACTOR_RECOVERY_ROOT").map(PathBuf::from) else {
            return;
        };
        let id: ActorStreamId =
            serde_json::from_slice(&fs::read(root.join("invocation.json")).unwrap()).unwrap();
        let store = journal(&root);
        check_replay(store, id).await;
        fs::write(root.join("recovered"), b"ok").unwrap();
    }

    fn tell_journal(root: &Path) -> ActorTellJournal {
        ActorTellJournal::new(
            Arc::new(FileAtomicDurableStore::new(root.join("tell"))),
            "tenant-a",
            "actor-federation",
            "remote-runtime",
            &format!("parrot://{TARGET_ID}/target"),
        )
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn durable_tell_reconciles_business_commit_after_target_exit_without_redispatch() {
        use parrot_orchestration_core::NodeOutcome;
        use parrot_orchestration_runtime::{CheckpointStore, RunContextOverrides, RuntimeError};
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let (mut child, addr) = spawn_target(root, 7);
        let source = source_for(7, addr, root).await;
        let remote = source
            .remote_ref(&format!("parrot://{TARGET_ID}/target"))
            .unwrap();
        let adapter = Arc::new(
            ActorNodeAdapter::remote_tell(remote)
                .with_durable_tell(tell_journal(root))
                .unwrap(),
        );
        for _ in 0..2 {
            assert!(matches!(
                adapter.execute(&node(), context()).await.unwrap(),
                NodeOutcome::Completed {
                    output: OrchestrationValue::Null,
                    ..
                }
            ));
        }
        let engine = runtime(adapter.clone());
        let store = Arc::new(FileAtomicDurableStore::new(root.join("runtime")));
        let result = engine
            .run_with_cancel_and_budget_context_and_checkpoint(
                "lost-reply",
                OrchestrationValue::text("charge"),
                &CancellationHandle::new(),
                false,
                parrot_orchestration_core::BudgetSnapshot::new(20, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant-a".into(),
                    ..Default::default()
                },
                store.clone(),
            )
            .await;
        assert!(
            matches!(&result, Err(RuntimeError::Unknown { .. })),
            "{result:?}"
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(status) = child.0.try_wait().unwrap() {
                    assert_eq!(status.code(), Some(72));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let cp = store.load("lost-reply").await.unwrap().unwrap();
        let ctx = cp.active_nodes[0].context.clone();
        assert!(!engine.has_ready_receipt(&cp).await.unwrap());
        assert!(
            matches!(adapter.execute(&node(),ctx.clone()).await.unwrap(),
            NodeOutcome::Unknown{operation_id,..} if operation_id==format!("{}:{}",ctx.run_id,ctx.step_id))
        );
        source.shutdown().await.unwrap();
        drop(child);
        let recovery = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::durable_replay_child", "--nocapture"])
            .env("PARROT_ACTOR_TELL_RECOVERY", root)
            .output()
            .unwrap();
        assert!(
            recovery.status.success(),
            "{}",
            String::from_utf8_lossy(&recovery.stderr)
        );
        assert!(store.load("lost-reply").await.unwrap().unwrap().completed);
        assert!(matches!(
            adapter.execute(&node(), ctx).await.unwrap(),
            NodeOutcome::Completed {
                output: OrchestrationValue::Null,
                ..
            }
        ));
    }

    async fn recover_tell(root: &Path) {
        use parrot_orchestration_runtime::CheckpointStore;
        let store = Arc::new(FileAtomicDurableStore::new(root.join("runtime")));
        let cp = store.load("lost-reply").await.unwrap().unwrap();
        let ctx = &cp.active_nodes[0].context;
        let journal = Arc::new(tell_journal(root));
        let engine = runtime(journal.clone());
        assert!(engine.ready_resolution(&cp).await.unwrap().is_none());
        assert!(matches!(
            journal.execute(&node(), ctx.clone()).await,
            Err(NodeError::NonRetryable(_))
        ));
        let read = |ctx: &NodeContext| -> ActorTellReceipt {
            let path = root.join(journal.ledger_key(&node(), ctx).unwrap());
            serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
        };
        assert!(journal
            .reconcile(&node(), ctx, &read(&context()))
            .await
            .is_err());
        let receipt = read(ctx);
        assert_eq!(receipt.reference(), "invoice-123");
        for _ in 0..2 {
            journal.reconcile(&node(), ctx, &receipt).await.unwrap();
        }
        assert!(engine.has_ready_receipt(&cp).await.unwrap());
        let result = engine
            .resume_ready_checkpoint(cp, &CancellationHandle::new(), false, store, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::Null);
    }

    fn runtime(adapter: Arc<dyn NodeExecutor>) -> parrot_orchestration_runtime::InlineRuntime {
        runtime_with_node(adapter, node())
    }

    fn runtime_with_node(
        adapter: Arc<dyn NodeExecutor>,
        spec: NodeSpec,
    ) -> parrot_orchestration_runtime::InlineRuntime {
        use parrot_orchestration_core::FlowDefinition;
        use parrot_orchestration_runtime::{InlineRuntime, NodeRegistry};
        let flow = FlowDefinition {
            id: "bound-stream".into(),
            version: 1,
            nodes: vec![spec],
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            policies: Default::default(),
            transitions: vec![],
        };
        InlineRuntime::new(
            "actor-federation",
            "remote-runtime",
            flow,
            NodeRegistry::default().with_executor("actor.remote", adapter),
        )
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partial_stream_business_receipt_resumes_success_failure_and_cancel() {
        use parrot_orchestration_runtime::{
            CheckpointStatus, CheckpointStore, RunContextOverrides, RuntimeError,
        };
        for run in ["partial-success", "partial-failed", "partial-cancel"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let (mut child, addr) = spawn_target(root, 8);
            let source = source_for(8, addr, root).await;
            let remote = source
                .remote_ref(&format!("parrot://{TARGET_ID}/target"))
                .unwrap();
            let sink = Arc::new(Consumer::default());
            let target = sink.clone();
            let adapter = Arc::new(
                ActorNodeAdapter::new(Box::new(remote))
                    .with_durable_stream(journal(root), "primary", move |_| target.clone())
                    .unwrap(),
            );
            let engine = runtime(adapter.clone());
            let store = Arc::new(FileAtomicDurableStore::new(root.join("runtime")));
            let result = engine
                .run_with_cancel_and_budget_context_and_checkpoint(
                    run,
                    OrchestrationValue::text("input"),
                    &CancellationHandle::new(),
                    false,
                    parrot_orchestration_core::BudgetSnapshot::new(20, 60_000),
                    RunContextOverrides {
                        tenant_id: "tenant-a".into(),
                        ..Default::default()
                    },
                    store.clone(),
                )
                .await;
            assert!(
                matches!(&result, Err(RuntimeError::Unknown { .. })),
                "{result:?}"
            );
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if let Some(status) = child.0.try_wait().unwrap() {
                        assert_eq!(status.code(), Some(73));
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let cp = store.load(run).await.unwrap().unwrap();
            let ctx = &cp.active_nodes[0].context;
            assert!(!engine.has_ready_receipt(&cp).await.unwrap());
            assert_eq!(sink.chunks.lock().unwrap().len(), 1);
            source.shutdown().await.unwrap();
            drop(child);
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::durable_replay_child", "--nocapture"])
                .env("PARROT_ACTOR_PARTIAL_RECOVERY", root)
                .env("PARROT_ACTOR_PARTIAL_RUN", run)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{run}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let final_cp = store.load(run).await.unwrap().unwrap();
            let outcome = adapter.execute(&node(), ctx.clone()).await.unwrap();
            use parrot_orchestration_core::NodeOutcome;
            assert!(matches!(
                (run, final_cp.status, outcome),
                (
                    "partial-success",
                    CheckpointStatus::Completed,
                    NodeOutcome::Completed { .. }
                ) | (
                    "partial-failed",
                    CheckpointStatus::Failed { .. },
                    NodeOutcome::Failed(_)
                ) | (
                    "partial-cancel",
                    CheckpointStatus::Cancelled,
                    NodeOutcome::Cancelled
                )
            ));
            assert_eq!(sink.chunks.lock().unwrap().len(), 1);
        }
    }

    async fn recover_partial(root: &Path, run: &str) {
        use parrot_orchestration_runtime::{CheckpointStore, RuntimeError};
        let store = Arc::new(FileAtomicDurableStore::new(root.join("runtime")));
        let cp = store.load(run).await.unwrap().unwrap();
        let ctx = &cp.active_nodes[0].context;
        let recovery = Arc::new(
            ActorStreamRecovery::new(
                format!("parrot://{TARGET_ID}/target"),
                journal(root),
                "primary",
            )
            .unwrap(),
        );
        let engine = runtime(recovery.clone());
        let (id, receipt): (ActorStreamId, ActorStreamReceipt) =
            serde_json::from_slice(&fs::read(root.join("operation-ledger.receipt")).unwrap())
                .unwrap();
        assert_eq!(recovery.invocation(&node(), ctx).await.unwrap(), id);
        let mut modified = ctx.clone();
        modified.input = OrchestrationValue::Null;
        assert!(recovery
            .reconcile(&node(), &modified, &receipt)
            .await
            .is_err());
        assert!(!engine.has_ready_receipt(&cp).await.unwrap());
        let n = node();
        let peer = ActorStreamRecovery::new(
            format!("parrot://{TARGET_ID}/target"),
            journal(root),
            "primary",
        )
        .unwrap();
        let (a, b) = tokio::join!(
            recovery.reconcile(&n, ctx, &receipt),
            peer.reconcile(&n, ctx, &receipt)
        );
        a.unwrap();
        b.unwrap();
        recovery.reconcile(&n, ctx, &receipt).await.unwrap();
        let sink = Arc::new(Consumer::default());
        if run == "partial-success" {
            assert!(!engine.has_ready_receipt(&cp).await.unwrap());
            for _ in 0..2 {
                recovery
                    .replay_stream(&node(), ctx, 1, |_| sink.clone())
                    .await
                    .unwrap();
            }
            let chunks = sink.chunks.lock().unwrap();
            assert_eq!(chunks.len(), 1);
            assert!(chunks[0].is_final);
            assert_eq!(chunks[0].sequence, 1);
            assert_eq!(chunks[0].content, OrchestrationValue::text("charged"));
        } else {
            assert!(recovery
                .replay_stream(&node(), ctx, 1, |_| sink.clone())
                .await
                .is_err());
            assert!(sink.chunks.lock().unwrap().is_empty());
        }
        assert!(engine.has_ready_receipt(&cp).await.unwrap());
        let result = engine
            .resume_ready_checkpoint(cp, &CancellationHandle::new(), false, store, None)
            .await;
        assert!(
            matches!(
                (run, &result),
                ("partial-success", Ok(Some(_)))
                    | ("partial-failed", Err(RuntimeError::NodeFailed { .. }))
                    | ("partial-cancel", Err(RuntimeError::Cancelled(_)))
            ),
            "{run}: {result:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bound_stream_concurrent_open_and_completed_retry_invoke_producer_once() {
        use parrot_orchestration_core::NodeOutcome;
        let root = tempfile::tempdir().unwrap();
        let (child, addr) = spawn_target(root.path(), 7);
        let source = source_for(7, addr, root.path()).await;
        let sink = Arc::new(Consumer::default());
        let client = || {
            let target = sink.clone();
            let remote = source
                .remote_ref(&format!("parrot://{TARGET_ID}/target"))
                .unwrap();
            ActorNodeAdapter::new(Box::new(remote))
                .with_durable_stream(journal(root.path()), "primary", move |_| target.clone())
                .unwrap()
        };
        let mut ctx = context();
        ctx.run_id = "journal-run".into();
        let (a, b) = (client(), client());
        let spec = stream_node();
        let (first, second) =
            tokio::join!(a.execute(&spec, ctx.clone()), b.execute(&spec, ctx.clone()));
        let output = client().execute(&spec, ctx.clone()).await.unwrap();
        assert!(
            matches!(output, NodeOutcome::Completed { .. }),
            "retry returned {output:?} after {first:?} and {second:?}"
        );
        let results = [first.unwrap(), second.unwrap()];
        assert!(results.contains(&output));
        assert!(results
            .iter()
            .all(|r| r == &output || matches!(r, NodeOutcome::Unknown { .. })));
        assert_eq!(
            client().recover_attempt(&spec, &ctx).await.unwrap(),
            Some(output)
        );
        assert_eq!(
            fs::read(root.path().join("operation-ledger.count")).unwrap(),
            b"1"
        );
        assert_eq!(sink.chunks.lock().unwrap().len(), 2);
        drop(child);
        source.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bound_stream_recovery_uses_only_runtime_checkpoint_and_journal() {
        use parrot_orchestration_runtime::{CheckpointStore, RunContextOverrides, RuntimeError};
        let root = tempfile::tempdir().unwrap();
        let (child, addr) = spawn_target(root.path(), 6);
        let source = source_for(6, addr, root.path()).await;
        let remote = source
            .remote_ref(&format!("parrot://{TARGET_ID}/target"))
            .unwrap();
        let sink = Arc::new(Consumer {
            lose_close: true,
            ..Default::default()
        });
        let target = sink.clone();
        let adapter = Arc::new(
            ActorNodeAdapter::new(Box::new(remote))
                .with_durable_stream(journal(root.path()), "primary", move |_| target.clone())
                .unwrap(),
        );
        let engine = runtime_with_node(adapter.clone(), stream_node());
        let store = Arc::new(FileAtomicDurableStore::new(root.path().join("runtime")));
        let result = engine
            .run_with_cancel_and_budget_context_and_checkpoint(
                "journal-run",
                OrchestrationValue::text("input"),
                &CancellationHandle::new(),
                false,
                parrot_orchestration_core::BudgetSnapshot::new(20, 60_000),
                RunContextOverrides {
                    tenant_id: "tenant-a".into(),
                    ..Default::default()
                },
                store.clone(),
            )
            .await;
        assert!(
            matches!(&result,Err(RuntimeError::Unknown{reason,..}) if reason.contains("lost consumer close")),
            "{result:?}"
        );
        let cp = store.load("journal-run").await.unwrap().unwrap();
        assert!(!engine.has_ready_receipt(&cp).await.unwrap());
        let ctx = cp.active_nodes[0].context.clone();
        let retried = adapter.execute(&stream_node(), ctx).await.unwrap();
        assert!(matches!(
            retried,
            parrot_orchestration_core::NodeOutcome::Unknown { .. }
        ));
        assert_eq!(sink.chunks.lock().unwrap().len(), 2);
        drop(child);
        source.shutdown().await.unwrap();
        let recovery = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::durable_replay_child", "--nocapture"])
            .env("PARROT_ACTOR_BOUND_RECOVERY", root.path())
            .output()
            .unwrap();
        assert!(
            recovery.status.success(),
            "{}",
            String::from_utf8_lossy(&recovery.stderr)
        );
        assert!(store.load("journal-run").await.unwrap().unwrap().completed);
    }

    async fn recover_bound_stream(root: &Path) {
        use parrot_orchestration_runtime::CheckpointStore;
        let store = Arc::new(FileAtomicDurableStore::new(root.join("runtime")));
        let cp = store.load("journal-run").await.unwrap().unwrap();
        let ctx = &cp.active_nodes[0].context;
        use parrot_orchestration_parrot_adapter::ActorStreamRecovery;
        let sink = Arc::new(Consumer::default());
        let adapter = Arc::new(
            ActorStreamRecovery::new(
                format!("parrot://{TARGET_ID}/target"),
                journal(root),
                "primary",
            )
            .unwrap(),
        );
        let deliver = |_: &ActorStreamId| -> Arc<dyn StreamSink> { sink.clone() };
        let spec = stream_node();
        let engine = runtime_with_node(adapter.clone(), spec.clone());
        assert!(engine.ready_resolution(&cp).await.unwrap().is_none());
        assert!(matches!(
            adapter.execute(&spec, ctx.clone()).await,
            Err(NodeError::NonRetryable(_))
        ));
        for (actor, consumer) in [
            (format!("parrot://{TARGET_ID}/target"), "other"),
            ("different".into(), "primary"),
        ] {
            let wrong = ActorStreamRecovery::new(actor, journal(root), consumer).unwrap();
            assert!(wrong.replay_stream(&spec, ctx, 1, deliver).await.is_err());
        }
        for field in 0..5 {
            let mut changed = ctx.clone();
            match field {
                0 => changed.input = OrchestrationValue::Null,
                1 => changed.tenant_id.push('2'),
                2 => changed.flow_version += 1,
                3 => {
                    changed.capabilities.names.insert("untrusted".into());
                }
                _ => changed.attempt += 1,
            }
            assert!(adapter
                .replay_stream(&spec, &changed, 1, deliver)
                .await
                .is_err());
        }
        assert!(sink.chunks.lock().unwrap().is_empty());
        let progress = adapter.replay_stream(&spec, ctx, 1, deliver).await.unwrap();
        assert_eq!(progress.next_sequence, 2);
        assert!(progress.summary.is_some());
        assert_eq!(
            adapter.replay_stream(&spec, ctx, 1, deliver).await.unwrap(),
            progress
        );
        assert_eq!(sink.chunks.lock().unwrap().len(), 1);
        assert_eq!(sink.chunks.lock().unwrap()[0].sequence, 1);
        let (_, output) = engine.ready_resolution(&cp).await.unwrap().unwrap();
        let result = engine
            .resume_ready_checkpoint(cp, &CancellationHandle::new(), false, store, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.output, output);
        assert_eq!(sink.chunks.lock().unwrap().len(), 1);
    }

    async fn check_replay(store: ActorStreamJournal, id: ActorStreamId) {
        let source = store.progress(&id).await.unwrap();
        assert_eq!(source.next_sequence, 2);
        assert_eq!(
            source.summary,
            Some(OrchestrationValue::Bytes(vec![0, 255, 3]))
        );
        let sink = Arc::new(Consumer::default());
        assert_eq!(
            store.replay(&id, "primary", sink.clone(), 8).await.unwrap(),
            source
        );
        assert_eq!(
            store.replay(&id, "primary", sink.clone(), 8).await.unwrap(),
            source
        );
        let consumed = sink.chunks.lock().unwrap().clone();
        assert_eq!(consumed.len(), 1);
        assert!(consumed[0].is_final);
        assert_eq!(consumed[0].sequence, 1);
        assert_eq!(Some(&consumed[0].content), source.summary.as_ref());
        let audit = Arc::new(Consumer::default());
        let start = store.replay(&id, "audit", audit.clone(), 0).await.unwrap();
        assert_eq!(start.next_sequence, 0);
        let page = store.replay(&id, "audit", audit.clone(), 1).await.unwrap();
        assert_eq!(page.next_sequence, 1);
        assert_eq!(page.summary, None);
        assert_eq!(
            store.replay(&id, "audit", audit.clone(), 1).await.unwrap(),
            source
        );
        assert_eq!(audit.chunks.lock().unwrap().len(), 2);
        let mut wrong = id.clone();
        wrong.tenant_id = "other".into();
        assert!(store
            .replay(&wrong, "audit", audit.clone(), 1)
            .await
            .is_err());
        assert_eq!(audit.chunks.lock().unwrap().len(), 2);
    }

    fn scope() -> DurableNamespace {
        DurableNamespace::new("actor-federation", "remote-runtime", "tenant-a", "")
    }

    async fn handoff(role: &str) {
        if let Some(action) = role.strip_prefix("business-") {
            return receipts::run(action).await;
        }
        use parrot_orchestration_core::NodeOutcome;
        let endpoint = std::env::var("PARROT_ACTOR_ENDPOINT").unwrap();
        let journal_at = |addr: String| {
            ActorStreamJournal::new(Arc::new(DurableServiceClient::new(
                Arc::new(TcpDurableServiceTransport::new(addr)),
                scope(),
            )))
        };
        if role == "recover" {
            let id =
                serde_json::from_str(&std::env::var("PARROT_ACTOR_INVOCATION").unwrap()).unwrap();
            check_replay(journal_at(endpoint), id).await;
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let source = source_for(5, endpoint.parse().unwrap(), root.path()).await;
        let remote = source
            .remote_ref(&format!("parrot://{TARGET_ID}/target"))
            .unwrap();
        if role == "stream" {
            let journal = journal_at(std::env::var("PARROT_ACTOR_JOURNAL").unwrap());
            let sink = Arc::new(Consumer {
                lose_close: true,
                ..Default::default()
            });
            let consumer = sink.clone();
            let adapter =
                ActorNodeAdapter::new(Box::new(remote)).with_incremental_stream(move |id| {
                    println!("INVOCATION {}", serde_json::to_string(id).unwrap());
                    journal
                        .subscribe(id.clone(), "primary", consumer.clone())
                        .unwrap()
                });
            let mut ctx = context();
            ctx.step_id = "durable-step".into();
            let outcome = adapter.execute(&node(), ctx).await.unwrap();
            assert!(
                matches!(outcome, NodeOutcome::Unknown { reason, .. } if reason.contains("lost consumer close"))
            );
            assert_eq!(sink.chunks.lock().unwrap().len(), 2);
        } else {
            let outcome = ActorNodeAdapter::remote_tell(remote)
                .execute(&node(), context())
                .await
                .unwrap();
            match role {
                "interrupt" => assert!(
                    matches!(outcome, NodeOutcome::Unknown { operation_id, .. } if operation_id == "stable-run:stable-step")
                ),
                "receipt" => assert!(matches!(outcome, NodeOutcome::Completed { .. })),
                _ => panic!("unexpected role"),
            }
        }
        source.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_federation_child() {
        if let Some(root) = std::env::var_os("PARROT_ACTOR_STORE_ROOT") {
            let store = Arc::new(FileDurableServiceStore::new_scoped(root, &scope()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            println!("STORE_READY {}", listener.local_addr().unwrap());
            std::io::stdout().flush().unwrap();
            serve_tcp(
                listener,
                Arc::new(StoreBackedDurableService::new(store, scope())),
            )
            .await
            .unwrap();
            return;
        }
        let (Some(ready), Some(ledger)) = (
            std::env::var_os("PARROT_ACTOR_FEDERATION_READY"),
            std::env::var_os("PARROT_ACTOR_FEDERATION_LEDGER"),
        ) else {
            return;
        };
        let ledger = PathBuf::from(ledger);
        let root = ledger.parent().unwrap();
        let state = if let Ok(endpoint) = std::env::var("PARROT_ACTOR_STORE") {
            ActorStreamJournal::new(receipts::client(endpoint))
        } else if std::env::var_os("PARROT_ACTOR_HANDOFF").is_some() {
            let store = Arc::new(FileDurableServiceStore::new_scoped(
                root.join("stream-store"),
                &scope(),
            ));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            println!("JOURNAL_READY {}", listener.local_addr().unwrap());
            tokio::spawn(serve_tcp(
                listener,
                Arc::new(StoreBackedDurableService::new(store.clone(), scope())),
            ));
            ActorStreamJournal::new(store)
        } else {
            journal(root)
        };
        let system = RemoteActorSystem::new(
            RemoteConfig::tcp(TARGET_ID, Some("127.0.0.1:0".parse().unwrap()))
                .with_insecure_development(),
            Arc::new(DurableService {
                ledger,
                streams: ActorStreamServer::new(
                    std::num::NonZeroUsize::MIN,
                    Duration::from_secs(20),
                )
                .with_journal(state),
            }),
        )
        .expect("target system");
        system.start().await.expect("start target");
        let ready = PathBuf::from(ready);
        let staging = ready.with_extension("tmp");
        fs::write(
            &staging,
            system.local_addr().expect("target address").to_string(),
        )
        .unwrap();
        fs::rename(staging, ready).expect("publish target address");
        println!("ACTOR_READY {}", system.local_addr().unwrap());
        std::io::stdout().flush().unwrap();
        loop {
            if std::env::var_os("PARROT_ACTOR_FEDERATION_STOP").is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        system.shutdown().await.expect("shutdown target");
    }
}
