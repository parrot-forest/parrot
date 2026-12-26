use super::*;
use parrot_decision_core::{FactCache, FactResponse, InMemoryFactCache};
use parrot_orchestration_core::OrchestrationEvent;
use parrot_orchestration_runtime::{
    AtomicEventStore, DurableError, DurableNamespace, EventStore, MemoryEventStore,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Default)]
struct Ledger {
    events: MemoryEventStore,
    admission_barrier: Option<tokio::sync::Barrier>,
    lose_next_ack: Mutex<Option<u64>>,
    stream: Mutex<String>,
}

impl AtomicEventStore for Ledger {}

#[async_trait]
impl EventStore for Ledger {
    async fn read(&self, run: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        self.events.read(run).await
    }
    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
        self.events.append(event).await
    }
    async fn append_batch_if(
        &self,
        run: &str,
        expected: u64,
        events: Vec<OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        if let (0, Some(barrier)) = (expected, &self.admission_barrier) {
            tokio::time::timeout(Duration::from_secs(3), barrier.wait())
                .await
                .unwrap();
        }
        self.events.append_batch_if(run, expected, events).await?;
        *self.stream.lock().unwrap() = run.into();
        let mut lost = self.lose_next_ack.lock().unwrap();
        if *lost == Some(expected) {
            *lost = None;
            return Err(DurableError::Unknown {
                operation_id: format!("ack-{expected}"),
                reason: "reply lost".into(),
            });
        }
        Ok(())
    }
}

#[derive(Default)]
struct Server {
    invoked: AtomicUsize,
    queries: AtomicUsize,
    entered: Notify,
    hang: AtomicBool,
    mismatch: AtomicBool,
    pending: AtomicBool,
}

#[async_trait]
impl McpServer for Server {
    async fn handle(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        let (name, args) = match request {
            McpRequest::Initialize {
                protocol_version,
                capabilities,
            } => {
                return Ok(McpResponse::Initialized {
                    protocol_version,
                    capabilities,
                })
            }
            McpRequest::ToolsCall {
                name,
                arguments: AgentValue::Map(args),
            } => (name, args),
            _ => panic!("unexpected MCP request"),
        };
        if name == "customer_profile" {
            self.invoked.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            if self.hang.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
        } else {
            assert_eq!(name, "lookup");
            self.queries.fetch_add(1, Ordering::SeqCst);
        }
        let operation = if self.mismatch.load(Ordering::SeqCst) {
            AgentValue::Text("wrong".into())
        } else {
            args["operation_id"].clone()
        };
        let status = if self.pending.load(Ordering::SeqCst) {
            "not_found"
        } else {
            "completed"
        };
        Ok(McpResponse::ToolResult {
            content: vec![],
            is_error: false,
            structured: Some(AgentValue::Map(BTreeMap::from([
                ("operation_id".into(), operation),
                ("status".into(), AgentValue::Text(status.into())),
                ("source_version".into(), AgentValue::Text("v3".into())),
                ("value".into(), AgentValue::Integer(14)),
            ]))),
        })
    }
    async fn notify(&self, _: McpNotification) -> Result<(), McpError> {
        Ok(())
    }
}

async fn bound(
    ledger: &Arc<Ledger>,
    server: &Arc<Server>,
) -> Arc<McpFactProvider<MemoryTransport>> {
    let mut session = McpSession::new(MemoryTransport::new(server.clone()));
    session
        .initialize("2025-06-18", McpCapabilities::default())
        .await
        .unwrap();
    Arc::new(
        McpFactProvider::new(Arc::new(tokio::sync::Mutex::new(session)), "mcp-facts")
            .with_durable_recovery(
                ledger.clone(),
                DurableNamespace::new("app", "runtime", "tenant-a", "run"),
                "customer_profile",
                "facts.read",
                "lookup",
            )
            .unwrap(),
    )
}

#[tokio::test]
async fn pending_after_future_drop_queries_only_and_does_not_cache_unknown() {
    let ledger = Arc::new(Ledger::default());
    let server = Arc::new(Server::default());
    server.hang.store(true, Ordering::SeqCst);
    let first = bound(&ledger, &server).await;
    let job = tokio::spawn(async move { first.fetch(request("facts.read")).await });
    tokio::time::timeout(Duration::from_secs(3), server.entered.notified())
        .await
        .unwrap();
    job.abort();
    assert!(job.await.unwrap_err().is_cancelled());
    let provider = bound(&ledger, &server).await;
    let cache = Arc::new(InMemoryFactCache::default());
    let req = request("facts.read");
    cache
        .put(
            &req,
            FactResponse {
                value: Some(OrchestrationValue::Integer(-1)),
                source_version: "legacy".into(),
                unknown: None,
            },
            req.deadline,
        )
        .unwrap();
    let gateway = ProviderFactGateway::new(provider, ["facts.read".into()]).with_cache(cache);
    server.pending.store(true, Ordering::SeqCst);
    assert!(matches!(
        gateway.fetch(req.clone()).await,
        DecisionOutcome::Unknown(_)
    ));
    server.pending.store(false, Ordering::SeqCst);
    assert!(
        matches!(gateway.fetch(req).await,DecisionOutcome::Decided{result,..} if result.output == OrchestrationValue::Integer(14))
    );
    assert_eq!(server.invoked.load(Ordering::SeqCst), 1);
    assert_eq!(server.queries.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn lost_admission_ack_never_dispatches_and_lost_terminal_ack_replays() {
    for sequence in [0, 1] {
        let ledger = Arc::new(Ledger::default());
        let server = Arc::new(Server::default());
        *ledger.lose_next_ack.lock().unwrap() = Some(sequence);
        let provider = bound(&ledger, &server).await;
        let first = provider.fetch(request("facts.read")).await.unwrap();
        assert!(first
            .unknown
            .unwrap()
            .explanation
            .contains(&format!("ack-{sequence}")));
        server.pending.store(true, Ordering::SeqCst);
        let restarted = bound(&ledger, &server).await;
        let next = restarted.fetch(request("facts.read")).await.unwrap();
        if sequence == 0 {
            assert!(next.unknown.is_some());
            assert_eq!(server.invoked.load(Ordering::SeqCst), 0);
            assert_eq!(server.queries.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(next.value, Some(OrchestrationValue::Integer(14)));
            assert_eq!(server.invoked.load(Ordering::SeqCst), 1);
            assert_eq!(server.queries.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn concurrent_clients_publish_one_terminal_and_reject_extra_history() {
    let ledger = Arc::new(Ledger {
        admission_barrier: Some(tokio::sync::Barrier::new(16)),
        ..Ledger::default()
    });
    let server = Arc::new(Server::default());
    let mut clients = Vec::new();
    for i in 0..16 {
        let provider = bound(&ledger, &server).await;
        clients.push(tokio::spawn(async move {
            let mut req = request("facts.read");
            req.request_id = format!("attempt-{i}");
            provider.fetch(req).await.unwrap()
        }));
    }
    for client in clients {
        assert_eq!(
            client.await.unwrap().value,
            Some(OrchestrationValue::Integer(14))
        );
    }
    assert_eq!(server.invoked.load(Ordering::SeqCst), 1);
    let id = ledger.stream.lock().unwrap().clone();
    let mut events = ledger.read(&id).await.unwrap();
    assert_eq!(events.len(), 2);
    let mut extra = events.pop().unwrap();
    extra.event_id = uuid::Uuid::new_v4().to_string();
    ledger.append(extra).await.unwrap();
    let response = bound(&ledger, &server)
        .await
        .fetch(request("facts.read"))
        .await
        .unwrap();
    assert!(!response.unknown.unwrap().retryable);
    assert_eq!(server.invoked.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn wrong_receipt_and_scope_never_become_facts() {
    let ledger = Arc::new(Ledger::default());
    let server = Arc::new(Server::default());
    let provider = bound(&ledger, &server).await;
    for mutate in [
        |r: &mut FactRequest| r.tenant_id = "other".into(),
        |r: &mut FactRequest| r.fact_name = "lookup".into(),
        |r: &mut FactRequest| r.required_capability = "different".into(),
        |r: &mut FactRequest| r.idempotency_key.clear(),
    ] {
        let mut req = request("facts.read");
        mutate(&mut req);
        assert!(
            !provider
                .fetch(req)
                .await
                .unwrap()
                .unknown
                .unwrap()
                .retryable
        );
    }
    assert_eq!(server.invoked.load(Ordering::SeqCst), 0);
    server.mismatch.store(true, Ordering::SeqCst);
    assert!(provider
        .fetch(request("facts.read"))
        .await
        .unwrap()
        .unknown
        .is_some());
    server.mismatch.store(false, Ordering::SeqCst);
    assert_eq!(
        provider.fetch(request("facts.read")).await.unwrap().value,
        Some(OrchestrationValue::Integer(14))
    );
    assert_eq!(server.invoked.load(Ordering::SeqCst), 1);
    assert_eq!(server.queries.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn session_queue_timeout_never_claims_the_operation() {
    let ledger = Arc::new(Ledger::default());
    let server = Arc::new(Server::default());
    let provider = bound(&ledger, &server).await;
    let guard = provider.session().lock().await;
    let mut req = request("facts.read");
    req.deadline = req.now_unix_ms + 20;
    let result = provider.fetch(req).await.unwrap();
    assert_eq!(
        result.unknown.unwrap().reason,
        UnknownReason::DeadlineExceeded
    );
    assert!(ledger.stream.lock().unwrap().is_empty());
    drop(guard);
    assert!(provider
        .fetch(request("facts.read"))
        .await
        .unwrap()
        .value
        .is_some());
    assert_eq!(server.invoked.load(Ordering::SeqCst), 1);
}
