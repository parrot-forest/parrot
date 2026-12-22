use async_trait::async_trait;
use parrot_agent_core::UsageBudget;
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError,
};
use parrot_agent_providers::{
    text_request, MockProvider, ProviderRegistry, ProviderRouter, RoutePolicy,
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
    first.push_response(Err(ProviderError::Unavailable("offline".into())));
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
        [parrot_agent_provider_api::ProviderEvent::Completed(_)]
    ));
}

#[tokio::test]
async fn router_falls_back_after_provider_timeout() {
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
    registry.register(fallback).unwrap();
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
    let response = router
        .complete(text_request("r4", "timeout"))
        .await
        .unwrap();
    assert_eq!(response.provider_id, "fallback");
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
