#![cfg(feature = "postgres-contracts")]

use async_trait::async_trait;
use parrot_agent_core::UsageTotals;
use parrot_agent_provider_api::{ProviderError, Usage};
use parrot_agent_providers::{
    text_request, MockProvider, ProviderAttempt, ProviderAttemptKey, ProviderBill,
    ProviderBillingAuthority, ProviderBillingState, ProviderRegistry, ProviderRouter, RouteError,
    RoutePolicy, PROVIDER_USAGE_SCHEMA,
};
use sqlx::PgPool;
use std::sync::Arc;

struct Session {
    scope: String,
    provider: Arc<MockProvider>,
}

impl Session {
    async fn open(&self) -> ProviderRouter {
        let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").expect("requires PostgreSQL");
        let db = PgPool::connect(&url).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        sqlx::query("select pg_advisory_xact_lock(2608727)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::raw_sql(PROVIDER_USAGE_SCHEMA)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let registry = ProviderRegistry::default();
        registry.register(self.provider.clone()).unwrap();
        let hold = UsageTotals {
            calls: 1,
            input_tokens: 100,
            output_tokens: 100,
            bytes: 4096,
            cost_micros: 100,
        };
        ProviderRouter::postgres(registry, RoutePolicy::default(), db, &self.scope, hold)
            .await
            .unwrap()
            .for_run("tenant", "app", "run")
            .unwrap()
    }

    async fn dispatch(timeout: bool) -> (Self, ProviderRouter, ProviderAttempt) {
        let session = Self {
            scope: uuid::Uuid::new_v4().to_string(),
            provider: Arc::new(MockProvider::new("provider")),
        };
        let router = session.open().await;
        if timeout {
            session.provider.push_response(Err(ProviderError::Timeout));
        }
        let result = router.complete(text_request("req", "sample")).await;
        assert_eq!(result.is_err(), timeout);
        let prior = router.provider_attempt("req").await.unwrap().unwrap();
        assert_eq!(
            prior.state,
            if timeout {
                ProviderBillingState::Pending
            } else {
                ProviderBillingState::Reported
            }
        );
        assert_eq!(session.provider.call_count(), 1);
        (session, router, prior)
    }
}

enum Authority {
    Bill(Box<ProviderBill>),
    Missing,
    Offline,
}

#[async_trait]
impl ProviderBillingAuthority for Authority {
    async fn lookup(&self, _: &ProviderAttemptKey) -> Result<Option<ProviderBill>, ProviderError> {
        match self {
            Self::Bill(bill) => Ok(Some(*bill.clone())),
            Self::Missing => Ok(None),
            Self::Offline => panic!("verified bill must replay without a lookup"),
        }
    }
}

fn bill(key: ProviderAttemptKey) -> Authority {
    Authority::Bill(Box::new(ProviderBill {
        key,
        receipt: "invoice".into(),
        usage: Usage {
            output_tokens: 2,
            estimated_cost_micros: 41,
            ..Default::default()
        },
    }))
}

#[tokio::test]
async fn provider_report_settles_once_and_replays_offline() {
    let (session, router, prior) = Session::dispatch(false).await;
    let verified = router
        .reconcile_provider_bill("req", &bill(prior.key))
        .await
        .unwrap();
    assert_eq!(
        verified.state,
        ProviderBillingState::Verified {
            receipt: "invoice".into()
        }
    );
    drop(router);
    let reopened = session.open().await;
    assert_eq!(
        reopened
            .reconcile_provider_bill("req", &Authority::Offline)
            .await
            .unwrap(),
        verified
    );
    assert_eq!(
        reopened
            .durable_usage_for("provider", "mock")
            .await
            .unwrap(),
        Some(verified.charged().unwrap())
    );
    assert_eq!(session.provider.call_count(), 1);
}

#[tokio::test]
async fn provider_rejects_another_tenants_invoice() {
    let (session, router, prior) = Session::dispatch(true).await;
    let mut foreign = prior.key.clone();
    foreign.tenant = "other".into();
    assert!(matches!(
        router.reconcile_provider_bill("req", &bill(foreign)).await,
        Err(ProviderError::Protocol(_))
    ));
    assert_eq!(router.provider_attempt("req").await.unwrap(), Some(prior));
    assert_eq!(session.provider.call_count(), 1);
}

#[tokio::test]
async fn provider_timeout_recovers_by_lookup_after_reopen() {
    let (session, router, prior) = Session::dispatch(true).await;
    drop(router);
    let reopened = session.open().await;
    assert_eq!(
        reopened.provider_attempt("req").await.unwrap().as_ref(),
        Some(&prior)
    );
    let verified = reopened
        .reconcile_provider_bill("req", &bill(prior.key.clone()))
        .await
        .unwrap();
    assert_eq!(verified.key, prior.key);
    assert_eq!(verified.charged().unwrap().cost_micros, 41);
    assert_eq!(
        verified.state,
        ProviderBillingState::Verified {
            receipt: "invoice".into()
        }
    );
    assert_eq!(session.provider.call_count(), 1);
}

#[tokio::test]
async fn provider_missing_bill_keeps_pending_and_prevents_redispatch() {
    let (session, router, prior) = Session::dispatch(true).await;
    assert!(matches!(
        router
            .reconcile_provider_bill("req", &Authority::Missing)
            .await,
        Err(ProviderError::OutcomeUnknown { .. })
    ));
    drop(router);
    let reopened = session.open().await;
    assert!(matches!(
        reopened.complete(text_request("req", "sample")).await,
        Err(RouteError::Provider(ProviderError::OutcomeUnknown { .. }))
    ));
    assert_eq!(reopened.provider_attempt("req").await.unwrap(), Some(prior));
    assert_eq!(session.provider.call_count(), 1);
}
