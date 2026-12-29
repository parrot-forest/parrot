use async_trait::async_trait;
use parrot_agent_core::{AgentValue, UsageBudget, UsageTotals};
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError, ProviderEvent,
    RunUsage, Usage,
};
use parrot_agent_providers::{
    text_request, MockProvider, ProviderRegistry, ProviderRouter, RouteError, RoutePolicy,
};
use std::sync::Arc;

fn router(providers: Vec<Arc<dyn Provider>>, max_calls: u64) -> ProviderRouter {
    let registry = ProviderRegistry::default();
    for provider in providers {
        registry.register(provider).unwrap();
    }
    ProviderRouter::new(
        registry,
        RoutePolicy {
            budget: UsageBudget {
                max_calls,
                ..Default::default()
            },
            ..Default::default()
        },
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_scopes_share_one_limit_but_not_usage() {
    let provider = Arc::new(MockProvider::new("p"));
    let root = router(vec![provider.clone()], 48);
    let mut tasks = vec![];
    for (tenant, app, run) in [
        ("a/b", "c", "d"),
        ("a", "b/c", "d"),
        ("a", "b", "c/d"),
        ("a", "b", "d"),
    ] {
        for i in 0..16 {
            let scoped = root.for_run(tenant, app, run).unwrap();
            tasks.push(tokio::spawn(async move {
                let mut req = text_request(format!("r{i}"), "x");
                req.model = format!("model{}", i % 2);
                let model = req.model.clone();
                let result = scoped.complete(req).await;
                ((tenant, app, run, model), result)
            }));
        }
    }
    let mut counts = std::collections::HashMap::new();
    for task in tasks {
        let (identity, result) = task.await.unwrap();
        let count = counts.entry(identity).or_insert(0);
        match result {
            Ok(_) => *count += 1,
            Err(RouteError::Provider(ProviderError::BudgetExceeded(_))) => (),
            other => panic!("{other:?}"),
        }
    }
    for ((tenant, app, run, model), calls) in counts {
        let scoped = root.for_run(tenant, app, run).unwrap();
        assert_eq!(
            scoped.usage_for("p", &model).unwrap_or_default().calls,
            calls
        );
        assert!(scoped.usage().calls <= 16);
    }
    assert_eq!(root.usage().calls, 48);
    assert_eq!(provider.call_count(), 48);
    assert_eq!(root.usage_for("p", "model0"), None);
}

#[tokio::test]
async fn fallback_keeps_separate_attempts_and_separates_unbound_calls() {
    let first = Arc::new(MockProvider::new("a"));
    first.push_response(Err(ProviderError::NotDispatched("offline".into())));
    let second = Arc::new(MockProvider::new("b"));
    let req = text_request("r", "x");
    let mut response = MockProvider::response(&req, "ok", "b");
    response.usage.input_tokens = 7;
    second.push_response(Ok(response));
    let root = router(vec![first, second], 3);
    let scoped = root.for_run("tenant", "app", "run").unwrap();
    scoped.complete(req.clone()).await.unwrap();
    root.complete(req).await.unwrap();
    assert_eq!(root.usage().calls, 3);
    assert_eq!(scoped.usage().calls, 2);
    assert_eq!(
        scoped.usage_for("a", "mock"),
        Some(UsageTotals {
            calls: 1,
            ..Default::default()
        })
    );
    assert_eq!(
        scoped.usage_for("b", "mock"),
        Some(UsageTotals {
            calls: 1,
            input_tokens: 7,
            ..Default::default()
        })
    );
}

#[tokio::test]
async fn invalid_identity_or_denied_reservation_never_creates_a_row() {
    let p = Arc::new(MockProvider::new("p"));
    let root = router(vec![p.clone()], 5);
    assert!(root.for_run(" ", "a", "r").is_err());
    assert!(root.for_run("t", &"a".repeat(513), "r").is_err());
    let scoped = root.for_run("t", "a", "r").unwrap();
    assert!(scoped.for_run("t2", "a", "r").is_err());
    for key in [
        "tenant",
        "parrot.tenant_id",
        "parrot.application_id",
        "parrot.run_id",
    ] {
        let mut req = text_request("r", "x");
        req.messages[0]
            .metadata
            .insert(key.into(), AgentValue::Text("bad".into()));
        assert!(matches!(
            scoped.complete(req).await,
            Err(RouteError::Provider(ProviderError::InvalidRequest(_)))
        ));
    }
    let meter = RunUsage::new(UsageBudget {
        max_calls: 0,
        ..Default::default()
    });
    assert!(meter
        .scope(scoped.complete(text_request("r", "x")))
        .await
        .is_err());
    assert_eq!(p.call_count(), 0);
    assert_eq!(root.usage(), UsageTotals::default());
    assert_eq!(scoped.usage_for("p", "mock"), None);
}

struct Stream(ProviderCapabilities);

#[async_trait]
impl Provider for Stream {
    fn id(&self) -> &str {
        "stream"
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.0
    }
    fn input_byte_reservation(&self, r: &ModelRequest) -> Result<u64, ProviderError> {
        assert_eq!(r.metadata["parrot.tenant_id"], AgentValue::Text("t".into()));
        Ok(10)
    }
    async fn complete(&self, _: ModelRequest) -> Result<ModelResponse, ProviderError> {
        unreachable!()
    }
    async fn stream_into(
        &self,
        r: ModelRequest,
        tx: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let mut usage = Usage {
            input_bytes: 10,
            output_tokens: 3,
            estimated_cost_micros: 4,
            ..Default::default()
        };
        tx.send(ProviderEvent::Usage(usage.clone())).await.unwrap();
        if r.request_id == "cancel" {
            return std::future::pending().await;
        }
        tx.send(ProviderEvent::Usage(usage.clone())).await.unwrap();
        usage.output_bytes = 9;
        usage.output_tokens = 5;
        let mut response = MockProvider::response(&r, "x", self.id());
        response.usage = usage;
        tx.send(ProviderEvent::Completed(response)).await.unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn stream_charges_only_deltas_and_keeps_usage_on_drop() {
    let root = router(
        vec![Arc::new(Stream(ProviderCapabilities {
            streaming: true,
            text_input: true,
            ..Default::default()
        }))],
        2,
    );
    let tokens = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let meter = RunUsage::new(UsageBudget::default()).with_provider_token_counter(tokens.clone());
    let scoped = root.for_run("t", "app", "r").unwrap();
    meter
        .scope(scoped.stream(text_request("ok", "x")))
        .await
        .unwrap();
    assert_eq!(
        scoped.usage_for("stream", "mock"),
        Some(UsageTotals {
            calls: 1,
            bytes: 19,
            output_tokens: 5,
            cost_micros: 4,
            ..Default::default()
        })
    );
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    tokio::select! {
        item = rx.recv() => assert!(matches!(item,Some(ProviderEvent::Usage(_)))),
        _ = meter.scope(scoped.stream_into(text_request("cancel","x"),tx)) => panic!("provider did not wait"),
    }
    assert_eq!(
        root.usage(),
        UsageTotals {
            calls: 2,
            bytes: 29,
            output_tokens: 8,
            cost_micros: 8,
            ..Default::default()
        }
    );
    assert_eq!(scoped.usage_for("stream", "mock"), Some(root.usage()));
    assert_eq!(meter.totals(), root.usage());
    assert_eq!(tokens.load(std::sync::atomic::Ordering::Relaxed), 8);
    let resumed = RunUsage::new(UsageBudget::default())
        .with_provider_token_counter(tokens.clone())
        .resume(meter.limit(), meter.totals())
        .unwrap();
    assert_eq!(tokens.load(std::sync::atomic::Ordering::Relaxed), 8);
    resumed
        .scope(async {
            RunUsage::account_response(&Usage {
                input_tokens: 3,
                output_tokens: 2,
                ..Default::default()
            })
            .unwrap()
        })
        .await;
    assert_eq!(tokens.load(std::sync::atomic::Ordering::Relaxed), 13);
}
