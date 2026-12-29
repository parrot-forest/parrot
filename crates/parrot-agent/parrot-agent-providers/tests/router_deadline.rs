use async_trait::async_trait;
use parrot_agent_provider_api::{
    ModelRequest, ModelResponse, Provider, ProviderCapabilities, ProviderError, ProviderEvent,
    Usage,
};
use parrot_agent_providers::{
    text_request, MockProvider, ProviderRegistry, ProviderRouter, RouteError, RoutePolicy,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

const LIMIT: Duration = Duration::from_millis(50);
const BLOCK: Duration = Duration::from_millis(100);

struct Driver {
    caps: ProviderCapabilities,
    calls: AtomicUsize,
}

#[async_trait]
impl Provider for Driver {
    fn id(&self) -> &str {
        "first"
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.caps
    }
    fn default_timeout(&self) -> Option<Duration> {
        Some(LIMIT)
    }
    fn input_byte_reservation(&self, request: &ModelRequest) -> Result<u64, ProviderError> {
        if request.request_id == "prepare" {
            std::thread::sleep(BLOCK);
        }
        Ok(7)
    }
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ProviderError> {
        if request.request_id == "resume" {
            tokio::task::yield_now().await;
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        if request.request_id == "complete" {
            std::thread::sleep(BLOCK);
        }
        let mut response = MockProvider::response(&request, "result", self.id());
        response.usage.output_tokens = 3;
        Ok(response)
    }
    async fn stream_into(
        &self,
        request: ModelRequest,
        tx: mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let event = match request.request_id.as_str() {
            "usage" => ProviderEvent::Usage(Usage {
                output_tokens: 3,
                ..Default::default()
            }),
            _ => ProviderEvent::Delta {
                request_id: request.request_id.clone(),
                content: parrot_agent_core::ContentPart::Text {
                    text: "delta".into(),
                },
            },
        };
        if request.request_id != "capacity" {
            std::thread::sleep(BLOCK);
        }
        tx.try_send(event).unwrap();
        tx.try_send(ProviderEvent::Completed(MockProvider::response(
            &request,
            "result",
            self.id(),
        )))
        .unwrap();
        Ok(())
    }
}

fn router() -> (ProviderRouter, Arc<Driver>, Arc<MockProvider>) {
    let driver = Arc::new(Driver {
        caps: ProviderCapabilities {
            text_input: true,
            streaming: true,
            ..Default::default()
        },
        calls: AtomicUsize::new(0),
    });
    let fallback = Arc::new(MockProvider::new("second"));
    let registry = ProviderRegistry::default();
    registry.register(driver.clone()).unwrap();
    registry.register(fallback.clone()).unwrap();
    (
        ProviderRouter::new(registry, RoutePolicy::default()),
        driver,
        fallback,
    )
}

fn unknown<T: std::fmt::Debug>(result: Result<T, RouteError>, id: &str) {
    assert!(
        matches!(&result, Err(RouteError::Provider(ProviderError::OutcomeUnknown {
            provider_id, request_id
        })) if provider_id == "first" && request_id == id),
        "expected unknown for {id}, got {result:?}"
    );
}

#[tokio::test]
async fn expired_input_estimate_does_not_reserve_or_dispatch() {
    let (router, driver, fallback) = router();
    let result = router.complete(text_request("prepare", "x")).await;
    assert_eq!(driver.calls.load(Ordering::SeqCst), 0);
    assert_eq!(fallback.call_count(), 0);
    assert_eq!(router.usage().calls, 0, "expired estimate consumed a call");
    assert!(matches!(
        result,
        Err(RouteError::Provider(ProviderError::NotDispatched(_)))
    ));
}

#[tokio::test]
async fn late_completion_keeps_known_usage_without_returning_success() {
    let (router, driver, fallback) = router();
    let result = router.complete(text_request("complete", "x")).await;
    assert_eq!(driver.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fallback.call_count(), 0);
    assert_eq!(router.usage().output_tokens, 3);
    assert_eq!(router.usage().bytes, 7);
    unknown(result, "complete");
}

#[tokio::test]
async fn expired_provider_future_is_not_polled_again() {
    let (router, driver, fallback) = router();
    let call = router.complete(text_request("resume", "x"));
    tokio::pin!(call);
    tokio::select! {
        biased;
        result = &mut call => panic!("early return: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(router.usage().calls, 1);
    std::thread::sleep(BLOCK);
    let result = call.await;
    assert_eq!(
        driver.calls.load(Ordering::SeqCst),
        0,
        "polled after expiry"
    );
    assert_eq!(fallback.call_count(), 0);
    unknown(result, "resume");
}

async fn late_frame(id: &str) {
    let (router, driver, fallback) = router();
    let (out, mut rx) = mpsc::channel(1);
    let permit = (id == "capacity").then(|| out.clone().try_reserve_owned().unwrap());
    let call = router.stream_into(text_request(id, "x"), out);
    tokio::pin!(call);
    if let Some(permit) = permit {
        tokio::select! {
            biased;
            result = &mut call => panic!("early return: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        std::thread::sleep(BLOCK);
        drop(permit);
    }
    let result = call.await;
    assert_eq!(driver.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fallback.call_count(), 0);
    let frame = rx.try_recv();
    assert!(frame.is_err(), "late frame for {id}: {frame:?}");
    unknown(result, id);
}

#[tokio::test]
async fn no_late_usage() {
    late_frame("usage").await;
}

#[tokio::test]
async fn no_late_delta() {
    late_frame("delta").await;
}

#[tokio::test]
async fn capacity_after_expiry_does_not_publish() {
    late_frame("capacity").await;
}

#[tokio::test]
async fn timely_completion_is_unchanged() {
    let (router, driver, fallback) = router();
    let result = router.complete(text_request("fast", "x")).await.unwrap();
    assert_eq!(result.provider_id, "first");
    assert_eq!(driver.calls.load(Ordering::SeqCst), 1);
    assert_eq!(fallback.call_count(), 0);
}
