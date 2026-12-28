use async_trait::async_trait;
use parrot_agent_core::UsageBudget;
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError, ProviderEvent,
};
use parrot_agent_providers::{
    text_request, MockProvider, ProviderRegistry, ProviderRouter, RouteError, RoutePolicy,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

struct SlowProvider {
    id: String,
    capabilities: ProviderCapabilities,
}

#[async_trait]
impl Provider for SlowProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn capabilities(&self) -> &ProviderCapabilities {
        &self.capabilities
    }

    async fn complete(&self, _request: ModelRequest) -> Result<ModelResponse, ProviderError> {
        tokio::time::sleep(Duration::from_millis(20)).await;
        Err(ProviderError::Timeout)
    }
}

#[tokio::test]
async fn router_falls_back_after_retryable_provider_failure() {
    let first = Arc::new(MockProvider::new("first"));
    let second = Arc::new(MockProvider::new("second"));
    first.push_response(Err(ProviderError::NotDispatched("offline".into())));
    second.push_response(Ok(MockProvider::response(
        &text_request("r1", "hello"),
        "world",
        "second",
    )));
    let registry = ProviderRegistry::default();
    registry.register(first.clone()).unwrap();
    registry.register(second.clone()).unwrap();
    let router = ProviderRouter::new(
        registry,
        RoutePolicy {
            preferred: vec!["first".into(), "second".into()],
            max_attempts: 1,
            backoff: Duration::ZERO,
            request_timeout: None,
            ..Default::default()
        },
    );
    let response = router.complete(text_request("r1", "hello")).await.unwrap();
    assert_eq!(response.provider_id, "second");
    assert_eq!(first.call_count(), 1);
}

#[tokio::test]
async fn capability_filter_rejects_unsupported_media() {
    let provider = Arc::new(MockProvider::new("text-only").with_capabilities(
        ProviderCapabilities {
            text_input: true,
            text_output: true,
            ..Default::default()
        },
    ));
    let registry = ProviderRegistry::default();
    registry.register(provider).unwrap();
    let router = ProviderRouter::new(registry, RoutePolicy::default());
    let mut request = text_request("r2", "hello");
    request.messages[0]
        .parts
        .push(parrot_agent_core::ContentPart::Image {
            media: parrot_agent_core::MediaRef::inline("image/png", vec![1]),
            alt: None,
        });
    assert!(matches!(
        router.complete(request).await,
        Err(parrot_agent_providers::RouteError::NoProvider)
    ));
}

#[tokio::test]
async fn router_streams_provider_events_with_capability_filtering() {
    let provider = Arc::new(MockProvider::new("stream"));
    let registry = ProviderRegistry::default();
    registry.register(provider).unwrap();
    let router = ProviderRouter::new(registry, RoutePolicy::default());
    let events = router.stream(text_request("r3", "hello")).await.unwrap();
    assert!(matches!(
        events.as_slice(),
        [ProviderEvent::Delta { .. }, ProviderEvent::Completed(_)]
    ));
}

#[tokio::test]
async fn router_timeout_after_dispatch_preserves_identity() {
    let slow = Arc::new(SlowProvider {
        id: "slow".into(),
        capabilities: ProviderCapabilities {
            text_input: true,
            text_output: true,
            ..Default::default()
        },
    });
    let fallback = Arc::new(MockProvider::new("fallback"));
    let registry = ProviderRegistry::default();
    registry.register(slow).unwrap();
    registry.register(fallback.clone()).unwrap();
    let router = ProviderRouter::new(
        registry,
        RoutePolicy {
            preferred: vec!["slow".into(), "fallback".into()],
            max_attempts: 1,
            backoff: Duration::ZERO,
            request_timeout: Some(Duration::from_millis(1)),
            ..Default::default()
        },
    );
    assert!(
        matches!(router.complete(text_request("r4", "timeout")).await,
        Err(RouteError::Provider(ProviderError::OutcomeUnknown{provider_id,request_id}))
        if provider_id=="slow" && request_id=="r4")
    );
    assert_eq!(fallback.call_count(), 0);
}

#[tokio::test]
async fn router_enforces_provider_allow_list_and_usage_budget() {
    let provider = Arc::new(MockProvider::new("allowed"));
    let registry = ProviderRegistry::default();
    registry.register(provider).unwrap();

    let mut denied = BTreeSet::new();
    denied.insert("different".into());
    let router = ProviderRouter::new(
        registry.clone(),
        RoutePolicy {
            allowed_providers: denied,
            ..Default::default()
        },
    );
    assert!(matches!(
        router.complete(text_request("r5", "denied")).await,
        Err(parrot_agent_providers::RouteError::NoProvider)
    ));

    let mut allowed = BTreeSet::new();
    allowed.insert("allowed".into());
    let router = ProviderRouter::new(
        registry,
        RoutePolicy {
            allowed_providers: allowed,
            budget: UsageBudget {
                max_calls: 0,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    assert!(matches!(
        router.complete(text_request("r6", "budget")).await,
        Err(parrot_agent_providers::RouteError::Provider(
            ProviderError::BudgetExceeded(_)
        ))
    ));
}

#[tokio::test]
async fn lost_receipt_does_not_repeat_a_billable_request() {
    let first = Arc::new(MockProvider::new("first"));
    let fallback = Arc::new(MockProvider::new("second"));
    first.push_response(Err(ProviderError::Timeout));
    let registry = ProviderRegistry::default();
    registry.register(first.clone()).unwrap();
    registry.register(fallback.clone()).unwrap();
    let router = ProviderRouter::new(registry, RoutePolicy::default());
    let result = router.complete(text_request("paid-1", "answer")).await;
    assert_eq!(fallback.call_count(), 0, "{result:?}");
    assert_eq!(first.call_count(), 1);
    assert!(result.is_err());
}

#[tokio::test]
async fn stream_fallback_requires_positive_non_dispatch_evidence() {
    for error in [
        ProviderError::NotDispatched("connect".into()),
        ProviderError::Unavailable("transport".into()),
        ProviderError::Timeout,
        ProviderError::Protocol("invalid".into()),
    ] {
        let first = Arc::new(MockProvider::new("a"));
        let second = Arc::new(MockProvider::new("b"));
        first.push_response(Err(error.clone()));
        let registry = ProviderRegistry::default();
        registry.register(first.clone()).unwrap();
        registry.register(second.clone()).unwrap();
        let router = ProviderRouter::new(registry, RoutePolicy::default());
        let events = router.stream(text_request("s", "x")).await;
        if error.retryable() {
            assert!(
                matches!(&events.unwrap()[..],[ProviderEvent::Delta{..},ProviderEvent::Completed(r)] if r.provider_id=="b")
            );
            assert_eq!(second.call_count(), 1);
            assert_eq!(router.usage().calls, 2);
        } else {
            assert!(
                matches!(events,Err(RouteError::Provider(ProviderError::OutcomeUnknown{provider_id,request_id})) if provider_id=="a" && request_id=="s")
            );
            assert_eq!(second.call_count(), 0);
            assert_eq!(router.usage().calls, 1);
        }
    }
}

struct BrokenStream(ProviderCapabilities);
#[async_trait]
impl Provider for BrokenStream {
    fn id(&self) -> &str {
        "a"
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.0
    }
    async fn complete(&self, _: ModelRequest) -> Result<ModelResponse, ProviderError> {
        panic!("unexpected complete")
    }
    async fn stream_into(
        &self,
        r: ModelRequest,
        tx: tokio::sync::mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        tx.send(ProviderEvent::Delta {
            request_id: r.request_id.clone(),
            content: parrot_agent_core::ContentPart::Text {
                text: "partial".into(),
            },
        })
        .await
        .unwrap();
        tx.send(ProviderEvent::Completed(MockProvider::response(
            &r,
            "partial",
            self.id(),
        )))
        .await
        .unwrap();
        Err(ProviderError::NotDispatched("contradiction".into()))
    }
}

#[tokio::test]
async fn queued_delta_prevents_failover_and_terminal_is_not_leaked() {
    let registry = ProviderRegistry::default();
    registry
        .register(Arc::new(BrokenStream(ProviderCapabilities {
            text_input: true,
            streaming: true,
            ..Default::default()
        })))
        .unwrap();
    let fallback = Arc::new(MockProvider::new("b"));
    registry.register(fallback.clone()).unwrap();
    let router = ProviderRouter::new(registry, RoutePolicy::default());
    for _ in 0..32 {
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        assert!(matches!(
            router.stream_into(text_request("stream", "x"), tx).await,
            Err(RouteError::Provider(ProviderError::OutcomeUnknown { .. }))
        ));
        assert!(matches!(rx.recv().await, Some(ProviderEvent::Delta { .. })));
        assert!(rx.recv().await.is_none());
    }
    assert_eq!(fallback.call_count(), 0);
}

#[tokio::test]
async fn stream_without_support_does_not_use_completion() {
    for advertised in [false, true] {
        let registry = ProviderRegistry::default();
        registry
            .register(Arc::new(SlowProvider {
                id: "plain".into(),
                capabilities: ProviderCapabilities {
                    text_input: true,
                    streaming: advertised,
                    ..Default::default()
                },
            }))
            .unwrap();
        let router = ProviderRouter::new(registry, RoutePolicy::default());
        assert!(matches!(
            router.stream(text_request("s", "x")).await,
            Err(RouteError::Provider(ProviderError::UnsupportedCapability(
                _
            )))
        ));
    }
}

#[tokio::test]
async fn mismatched_request_is_unknown_and_closed_stream_never_dispatches() {
    let first = Arc::new(MockProvider::new("a"));
    first.push_response(Ok(MockProvider::response(
        &text_request("other", "x"),
        "wrong",
        "a",
    )));
    let registry = ProviderRegistry::default();
    registry.register(first.clone()).unwrap();
    let router = ProviderRouter::new(registry, RoutePolicy::default());
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    drop(rx);
    assert!(matches!(
        router.stream_into(text_request("wanted", "x"), tx).await,
        Err(RouteError::Provider(ProviderError::Cancelled))
    ));
    assert_eq!(first.call_count(), 0);
    assert!(
        matches!(router.complete(text_request("wanted","x")).await,Err(RouteError::Provider(ProviderError::OutcomeUnknown{request_id,..})) if request_id=="wanted")
    );
}
