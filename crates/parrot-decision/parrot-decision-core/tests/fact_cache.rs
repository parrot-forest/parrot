use futures::executor::block_on;
use parrot_decision_core::*;
use parrot_orchestration_core::OrchestrationValue as V;
use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Arc,
};

fn request(now: u64) -> FactRequest {
    FactRequest {
        provider: "risk".into(),
        fact_name: "score".into(),
        tenant_id: "shop".into(),
        request_id: format!("attempt-{now}"),
        idempotency_key: "read-42".into(),
        required_capability: "read".into(),
        deadline: 1000,
        now_unix_ms: now,
    }
}

fn value(n: i64) -> FactResponse {
    FactResponse {
        value: Some(V::Integer(n)),
        source_version: "v1".into(),
        unknown: None,
    }
}

fn uncertain() -> FactResponse {
    FactResponse {
        value: None,
        source_version: "v1".into(),
        unknown: Some(UnknownOutcome {
            reason: UnknownReason::ExternalOutcomeUnknown {
                provider: "risk".into(),
                operation_id: Some("original".into()),
            },
            retryable: false,
            explanation: "unconfirmed".into(),
            input_digest: None,
            snapshot_id: None,
        }),
    }
}

struct Source {
    initial: FactResponse,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl ExternalFactProvider for Source {
    async fn fetch(&self, _: FactRequest) -> Result<FactResponse, DecisionError> {
        Ok(if self.calls.fetch_add(1, SeqCst) == 0 {
            self.initial.clone()
        } else {
            value(7)
        })
    }
}

fn source(initial: FactResponse) -> Arc<Source> {
    Arc::new(Source {
        initial,
        calls: AtomicUsize::new(0),
    })
}

fn recovered(outcome: DecisionOutcome) {
    assert!(
        matches!(outcome, DecisionOutcome::Decided { result, .. } if result.output == V::Integer(7))
    );
}

#[test]
fn unknown_preserves_receipt_and_does_not_mask_later_success() {
    let metrics = Arc::new(DecisionMetrics::default());
    let provider = source(uncertain());
    let gateway =
        ProviderFactGateway::new(provider.clone(), ["read".into()]).with_metrics(metrics.clone());
    assert_eq!(
        block_on(gateway.fetch(request(1))),
        DecisionOutcome::Unknown(uncertain().unknown.unwrap())
    );
    assert_eq!(provider.calls.load(SeqCst), 1);
    recovered(block_on(gateway.fetch(request(2))));
    recovered(block_on(gateway.fetch(request(3))));
    let s = metrics.external_snapshot();
    assert_eq!(
        (s.calls, s.unknowns, s.cache_misses, s.cache_hits),
        (2, 1, 2, 1)
    );
}

#[test]
fn missing_fact_is_not_persisted_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let provider = source(FactResponse {
        value: None,
        ..value(0)
    });
    let fetch = |now| {
        block_on(
            ProviderFactGateway::new(provider.clone(), ["read".into()])
                .with_cache(Arc::new(FileFactCache::new(dir.path())))
                .fetch(request(now)),
        )
    };
    assert!(matches!(
        fetch(1),
        DecisionOutcome::Unknown(UnknownOutcome {
            reason: UnknownReason::MissingFact { .. },
            ..
        })
    ));
    recovered(fetch(2));
    recovered(fetch(3));
    assert_eq!(provider.calls.load(SeqCst), 2);
}

#[test]
fn invalid_answers_never_become_decisions_or_cache_hits() {
    for bad in [
        FactResponse {
            value: Some(V::Number(f64::NAN)),
            ..value(1)
        },
        FactResponse {
            source_version: " ".into(),
            ..value(1)
        },
        FactResponse {
            source_version: "v1\n".into(),
            ..value(1)
        },
        FactResponse {
            source_version: "v".repeat(257),
            ..value(1)
        },
    ] {
        let metrics = Arc::new(DecisionMetrics::default());
        let gateway =
            ProviderFactGateway::new(source(bad), ["read".into()]).with_metrics(metrics.clone());
        assert!(matches!(
            block_on(gateway.fetch(request(1))),
            DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::SchemaMismatch,
                retryable: false,
                ..
            })
        ));
        recovered(block_on(gateway.fetch(request(2))));
        assert_eq!(metrics.external_snapshot().unknowns, 1);
    }
}

#[test]
fn direct_writes_reject_uncertain_missing_and_invalid_values() {
    let dir = tempfile::tempdir().unwrap();
    let memory = InMemoryFactCache::default();
    let file = FileFactCache::new(dir.path());
    for cache in [&memory as &dyn FactCache, &file] {
        for bad in [
            uncertain(),
            FactResponse {
                value: Some(V::Integer(3)),
                ..uncertain()
            },
            FactResponse {
                value: None,
                ..value(0)
            },
            FactResponse {
                value: Some(V::Number(f64::INFINITY)),
                ..value(0)
            },
        ] {
            assert!(cache.put(&request(1), bad, 10).is_err());
            assert!(cache.get(&request(2), 2).is_none());
        }
    }
}

fn stale_fill(cache: &dyn FactCache) {
    cache.put(&request(2), value(7), 10).unwrap();
    assert!(cache.get(&request(1), 1).is_none());
    assert!(cache.put(&request(1), value(3), 11).is_err());
    assert_eq!(cache.get(&request(3), 3), Some(value(7)));
    cache.put(&request(4), value(7), 20).unwrap();
    assert!(cache.get(&request(10), 10).is_none());
    cache.put(&request(10), value(8), 20).unwrap();
    assert_eq!(cache.get(&request(11), 11), Some(value(8)));
}

#[test]
fn memory_fill_preserves_first_answer_and_expiry() {
    stale_fill(&InMemoryFactCache::default());
}

#[test]
fn file_fill_preserves_first_answer_and_expiry() {
    let dir = tempfile::tempdir().unwrap();
    stale_fill(&FileFactCache::new(dir.path()));
}

#[test]
fn concurrent_misses_report_conflict_and_keep_winner() {
    use futures::channel::oneshot;
    use std::sync::Mutex;
    struct Race(Mutex<Option<oneshot::Receiver<()>>>);
    #[async_trait::async_trait]
    impl ExternalFactProvider for Race {
        async fn fetch(&self, _: FactRequest) -> Result<FactResponse, DecisionError> {
            let wait = self.0.lock().unwrap().take();
            if let Some(wait) = wait {
                wait.await.unwrap();
                return Ok(value(3));
            }
            Ok(value(7))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let stores: [Arc<dyn FactCache>; 2] = [
        Arc::new(InMemoryFactCache::default()),
        Arc::new(FileFactCache::new(dir.path())),
    ];
    for cache in stores {
        let (release, wait) = oneshot::channel();
        let provider = Arc::new(Race(Mutex::new(Some(wait))));
        let metrics = Arc::new(DecisionMetrics::default());
        let gateway = ProviderFactGateway::new(provider, ["read".into()])
            .with_cache(cache)
            .with_metrics(metrics.clone());
        block_on(async {
            let mut pending = gateway.fetch(request(1));
            assert!(futures::poll!(&mut pending).is_pending());
            recovered(gateway.fetch(request(2)).await);
            release.send(()).unwrap();
            assert!(
                matches!(pending.await, DecisionOutcome::Unknown(UnknownOutcome {
                reason: UnknownReason::ExternalOutcomeUnknown { operation_id: Some(id), .. },
                retryable: false, ..
            }) if id == "read-42")
            );
            recovered(gateway.fetch(request(3)).await);
        });
        let s = metrics.external_snapshot();
        assert_eq!(
            (s.calls, s.unknowns, s.cache_misses, s.cache_hits),
            (2, 1, 2, 1)
        );
    }
}

#[test]
fn stale_cache_responses_are_misses() {
    struct Legacy(FactResponse);
    impl FactCache for Legacy {
        fn get(&self, _: &FactRequest, _: u64) -> Option<FactResponse> {
            Some(self.0.clone())
        }
        fn put(
            &self,
            _: &FactRequest,
            response: FactResponse,
            _: u64,
        ) -> Result<(), DecisionError> {
            assert_eq!(response, value(7));
            Ok(())
        }
    }
    for bad in [
        uncertain(),
        FactResponse {
            value: None,
            ..value(3)
        },
        FactResponse {
            source_version: "".into(),
            ..value(3)
        },
    ] {
        let metrics = Arc::new(DecisionMetrics::default());
        let gateway = ProviderFactGateway::new(source(value(7)), ["read".into()])
            .with_cache(Arc::new(Legacy(bad)))
            .with_metrics(metrics.clone());
        recovered(block_on(gateway.fetch(request(1))));
        let s = metrics.external_snapshot();
        assert_eq!(
            (s.calls, s.unknowns, s.cache_misses, s.cache_hits),
            (1, 0, 1, 0)
        );
    }
}
