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
    metrics::Metrics,
    observation::{observe, Outcome},
    CancellationHandle, HealthStatus, InlineRuntime, NodeRegistry,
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
    let metrics = Metrics::default();
    let result = metrics
        .scope(Box::pin(trace_execution(
            root.clone(),
            runtime.run_with_checkpoint_store(
                "sensitive-run",
                Value::text("sensitive-credential"),
                &CancellationHandle::new(),
                false,
                Arc::new(FileAtomicDurableStore::new(folder.path())),
            ),
        )))
        .await
        .unwrap();
    assert_eq!(result.output, Value::text("sensitive-credential"));
    assert!(Metrics::current().is_none());
    let body = metrics.prometheus();
    assert!(body.contains("orchestration_runs_completed_total 1\n"));
    assert!(body.contains("orchestration_node_duration_ms_count 1\n"));
    assert!(!body.contains("sensitive-"));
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
async fn monitoring_routes_require_scrape_permission_and_report_draining() {
    use http_body_util::Full;
    use hyper::{body::Bytes, server::conn::http1, service::service_fn, Response};
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::net::TcpStream;

    let metrics = Metrics::default();
    metrics
        .scope(observe(
            "orchestration.run",
            async { "sensitive-input" },
            |_| Outcome::Unknown,
        ))
        .await;
    let ready = Arc::new(AtomicBool::new(true));
    let serving = ready.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..8 {
            let (socket, _) = listener.accept().await.unwrap();
            let handler = service_fn(|request| {
                let can_scrape = request
                    .headers()
                    .get("authorization")
                    .is_some_and(|v| v == "Bearer fixture-monitor");
                let health = HealthStatus {
                    live: true,
                    ready: serving.load(Ordering::Acquire),
                };
                let (code, mime, data) = metrics.response(request.uri().path(), health, can_scrape);
                let response = Response::builder()
                    .status(code)
                    .header("content-type", mime)
                    .body(Full::new(Bytes::from(data)))
                    .unwrap();
                async { Ok::<_, std::convert::Infallible>(response) }
            });
            http1::Builder::new()
                .serve_connection(TokioIo::new(socket), handler)
                .await
                .unwrap();
        }
    });
    let get = |path: &'static str, auth: &'static str, status: u16| async move {
        tokio::time::timeout(Duration::from_secs(3), async {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket
                .write_all(
                    format!(
                        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{auth}\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let mut raw = String::new();
            socket.read_to_string(&mut raw).await.unwrap();
            assert!(raw.starts_with(&format!("HTTP/1.1 {status} ")), "{raw}");
            let (headers, body) = raw.split_once("\r\n\r\n").unwrap();
            assert!(!body.contains("sensitive-") && !body.contains("fixture-monitor"));
            if path == "/metrics" && status == 200 {
                assert!(headers.contains(Metrics::CONTENT_TYPE));
            } else {
                assert!(!body.contains("orchestration_"));
            }
            body.to_owned()
        })
        .await
        .unwrap()
    };
    assert_eq!(get("/readyz", "", 200).await, "ok");
    assert_eq!(get("/metrics", "", 403).await, "forbidden");
    get("/metrics", "Authorization: Bearer wrong\r\n", 403).await;
    get("/metrics?token=fixture-monitor", "", 403).await;
    get("/other", "", 404).await;
    ready.store(false, Ordering::Release);
    get("/readyz", "", 503).await;
    get("/livez", "", 200).await;
    let body = get("/metrics", "Authorization: Bearer fixture-monitor\r\n", 200).await;
    assert!(body.contains("orchestration_runs_unknown_total 1\n"));
    let names: Vec<_> = body
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE "))
        .map(|line| line.split_once(' ').unwrap().0)
        .collect();
    assert_eq!(names.len(), 15);
    for name in [
        "runs_started_total",
        "runs_completed_total",
        "runs_failed_total",
        "runs_unknown_total",
        "run_duration_ms",
        "node_duration_ms",
        "node_retries_total",
        "queue_depth",
        "active_workers",
        "lease_lost_total",
        "checkpoint_conflict_total",
        "event_publish_lag_ms",
        "timer_delivery_lag_ms",
        "provider_usage_tokens_total",
        "mcp_outcome_unknown_total",
    ] {
        assert!(
            names.contains(&format!("orchestration_{name}").as_str()),
            "{name}"
        );
    }
    server.await.unwrap();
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
