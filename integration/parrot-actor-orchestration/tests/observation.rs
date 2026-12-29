use parrot::thread::{ThreadActorSystem, ThreadContext};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    errors::ActorError,
    trace::{SpanStatus, TraceContext, TraceRecorder},
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use parrot_app::debug::{TraceExportConfig, TraceExporter};
use parrot_orchestration_core::{
    ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue as Value, SchemaDescriptor,
};
use parrot_orchestration_durable::FileAtomicDurableStore;
use parrot_orchestration_parrot_adapter::{
    trace_execution, ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse,
};
use parrot_orchestration_runtime::{
    observation::{observe, Outcome},
    CancellationHandle, InlineRuntime, NodeRegistry,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

struct Echo;
impl Actor for Echo {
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
        m: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let request = m
                .downcast::<ActorNodeRequest>()
                .map_err(|_| ActorError::Stopped)?;
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }
}

async fn collect(listener: TcpListener) -> Vec<u8> {
    let mut first = None;
    for status in ["503 Service Unavailable", "200 OK"] {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut length = None;
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("POST /v1/traces "));
        loop {
            line.clear();
            assert!(reader.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        let size = length.unwrap();
        assert!(size < 1024 * 1024);
        let mut body = vec![0; size];
        reader.read_exact(&mut body).await.unwrap();
        if let Some(original) = &first {
            assert_eq!(original, &body);
        } else {
            first = Some(body);
        }
        reader.get_mut().write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}").as_bytes()).await.unwrap();
    }
    first.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_actor_checkpoint_and_task_share_trace_and_retry_without_business_fields() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = TraceExportConfig::new(
        format!("http://{}/v1/traces", listener.local_addr().unwrap()),
        "test-service",
    );
    cfg.allow_insecure_http = true;
    cfg.interval = Duration::from_secs(60);
    cfg.retry_min = Duration::from_millis(5);
    let server = tokio::spawn(collect(listener));
    let mut exporter = TraceExporter::start(cfg).unwrap();
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(Echo, EmptyConfig)
        .await
        .unwrap();
    let schema = SchemaDescriptor::any("schema").unwrap();
    let flow = FlowDefinition {
        id: "sensitive-flow".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema.clone(),
        nodes: vec![NodeSpec {
            id: "sensitive-node".into(),
            kind: "sensitive-kind".into(),
            version: "1".into(),
            input_schema: schema.clone(),
            output_schema: schema,
            config: Value::Null,
            execution: ExecutionProfile::TokioTask {
                pool: "sensitive-pool".into(),
            },
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: Default::default(),
        }],
        transitions: vec![],
        policies: Default::default(),
    };
    let runtime = InlineRuntime::new(
        "sensitive-app",
        "sensitive-runtime",
        flow,
        NodeRegistry::default().with_executor(
            "sensitive-kind",
            Arc::new(ActorNodeAdapter::new(Box::new(actor))),
        ),
    )
    .unwrap();
    let root = exporter.root();
    let folder = tempfile::tempdir().unwrap();
    let result = trace_execution(
        root.clone(),
        runtime.run_with_checkpoint_store(
            "sensitive-run",
            Value::text("sensitive-credential"),
            &CancellationHandle::new(),
            false,
            Arc::new(FileAtomicDurableStore::new(folder.path())),
        ),
    )
    .await
    .unwrap();
    assert_eq!(result.output, Value::text("sensitive-credential"));
    assert!(TraceContext::current().is_none());
    let snapshot = exporter.snapshot();
    assert!(snapshot
        .records
        .iter()
        .all(|r| r.trace_id == root.trace_id()));
    let report = exporter.shutdown(Duration::from_secs(5)).await.unwrap();
    assert_eq!(report.status.accepted_batches, 1, "{report:?}");
    assert_eq!(report.status.retries, 1);
    assert!(report.pending.is_none());
    let bytes = tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("sensitive-"));
    let doc: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let spans = doc["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .unwrap();
    assert_eq!(spans.len(), snapshot.records.len());
    let by_name = |name: &str| spans.iter().find(|s| s["name"] == name).unwrap();
    let run = by_name("orchestration.run");
    let node = by_name("orchestration.node");
    let actor = by_name("orchestration.actor");
    let cp = by_name("orchestration.checkpoint");
    assert_eq!(node["parentSpanId"], run["spanId"]);
    assert_eq!(actor["parentSpanId"], node["spanId"]);
    assert_eq!(cp["parentSpanId"], run["spanId"]);
    assert!(spans.iter().any(|s| s["parentSpanId"] == actor["spanId"]));
    assert!(spans
        .iter()
        .all(|s| s["traceId"] == run["traceId"] && s["status"]["code"] == 1));
    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn dropped_scope_closes_span_and_does_not_leak_to_next_request() {
    let recorder = TraceRecorder::new(8).unwrap();
    let root = recorder.root();
    let work = trace_execution(
        root.clone(),
        observe("test.timeout", std::future::pending::<()>(), |_| {
            Outcome::Completed
        }),
    );
    assert!(tokio::time::timeout(Duration::from_millis(20), work)
        .await
        .is_err());
    assert!(TraceContext::current().is_none());
    let second = recorder.root();
    trace_execution(
        second.clone(),
        observe("test.unknown", async {}, |_| Outcome::Unknown),
    )
    .await;
    let snap = recorder.snapshot();
    assert_eq!(snap.records.len(), 2);
    assert_eq!(snap.records[0].status, SpanStatus::Cancelled);
    assert_eq!(snap.records[1].status, SpanStatus::Error);
    assert_eq!(snap.records[0].trace_id, root.trace_id());
    assert_eq!(snap.records[1].trace_id, second.trace_id());
    assert_ne!(root.trace_id(), second.trace_id());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_requests_keep_separate_parents_and_errors_private() {
    use parrot_orchestration_runtime::observation::capture;
    let recorder = TraceRecorder::new(128).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let root = recorder.root();
        tasks.spawn(async move {
            trace_execution(
                root.clone(),
                observe(
                    "test.parent",
                    async {
                        let parent = TraceContext::current().unwrap();
                        let expected = parent.as_parent();
                        assert_eq!(parent.trace_id(), root.trace_id());
                        let task = tokio::spawn(capture(observe(
                            "test.child",
                            async move {
                                tokio::task::yield_now().await;
                                let ctx = TraceContext::current().unwrap();
                                assert_eq!(ctx.parent_span_id(), Some(expected.span_id()));
                                assert_eq!(ctx.trace_id(), expected.trace_id());
                                Err::<(), _>("sensitive-error")
                            },
                            |_| Outcome::Failed,
                        )));
                        assert!(task.await.unwrap().is_err());
                        assert_eq!(TraceContext::current().unwrap().span_id(), parent.span_id());
                    },
                    |_| Outcome::Completed,
                ),
            )
            .await;
            assert!(TraceContext::current().is_none());
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let snapshot = recorder.snapshot();
    assert_eq!(snapshot.records.len(), 64);
    assert_eq!(snapshot.counts.errors, 32);
    let unique: std::collections::HashSet<_> =
        snapshot.records.iter().map(|s| s.trace_id).collect();
    assert_eq!(unique.len(), 32);
    let exported = parrot_app::debug::export_otlp_json(&snapshot, "test", 1_048_576).unwrap();
    assert!(!String::from_utf8_lossy(&exported).contains("sensitive-error"));
}
