use super::*;

struct ReadOnlyProxy(Arc<PostgresCapabilityAuthority>);

#[async_trait::async_trait]
impl CapabilityAuthority for ReadOnlyProxy {
    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
        self.0.current(scope).await
    }
}

async fn reject_wrong_source(f: &Fixture, source: Arc<dyn CapabilityAuthority>) {
    assert!(matches!(
        Service::restore(f.store.clone(), "missing", source.clone()).await,
        Err(Error::Fenced(_))
    ));
    let attempted = Service::provision(
        f.store.clone(),
        f.expected.clone(),
        source.clone(),
        1,
        f.caps.clone(),
    )
    .await;
    let routes = sqlx::query_scalar::<_, i64>(
        "select count(*) from orchestration_events where application_id=$1",
    )
    .bind(&f.ns.application_id)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(routes, 0, "untrusted source registered a route");
    assert!(matches!(attempted, Err(Error::Fenced(_))));
    f.provision().await;
    assert!(matches!(
        Service::restore(f.store.clone(), "handoff", source).await,
        Err(Error::Fenced(_))
    ));
}

#[tokio::test]
async fn query_only_proxy_cannot_disable_transactional_checks() {
    let f = Fixture::new().await;
    reject_wrong_source(&f, Arc::new(ReadOnlyProxy(f.authority()))).await;
}

#[tokio::test]
async fn matching_revisions_in_different_schemas_cannot_authorize_each_other() {
    let f = Fixture::new().await;
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    // Use one session and its private temporary schema. No permanent schema
    // changes are needed to model an independently administered policy copy.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    sqlx::query(
        "create temporary table orchestration_policy_history as
        select * from orchestration_policy_history where application_id=$1",
    )
    .bind(&f.ns.application_id)
    .execute(&pool)
    .await
    .unwrap();
    let copy = Arc::new(PostgresCapabilityAuthority::new(pool));
    assert_eq!(
        copy.current(&f.scope).await.unwrap(),
        f.admin.current(&f.scope).await.unwrap()
    );
    reject_wrong_source(&f, copy.clone()).await;
    copy.publish(&f.scope, 1, None).await.unwrap();
    assert!(copy
        .current(&f.scope)
        .await
        .unwrap()
        .unwrap()
        .policy
        .is_none());
    assert!(f
        .admin
        .current(&f.scope)
        .await
        .unwrap()
        .unwrap()
        .policy
        .is_some());
}

#[tokio::test]
async fn postgresql_route_rejects_missing_live_authority_over_mtls() {
    let f = Fixture::new().await;
    let unchecked = Service::new(f.store.clone(), f.expected.clone()).unwrap();
    let (client, stop, task) = f.connect(unchecked).await;
    let result = client.create(f.expected.clone()).await;
    stop.cancel();
    task.await.unwrap();
    assert!(matches!(result, Err(Error::Fenced(_))), "{result:?}");
    assert!(f.store.load("handoff").await.unwrap().is_none());
}

#[tokio::test]
async fn forwarding_proxy_and_fresh_pool_pair_preserve_committed_routes() {
    use parrot_orchestration_runtime::EventPolicyDomain;
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Proxy {
        inner: Arc<PostgresCapabilityAuthority>,
        forwarding: AtomicBool,
    }
    #[async_trait::async_trait]
    impl CapabilityAuthority for Proxy {
        fn event_policy_domain(&self) -> Option<EventPolicyDomain<'_>> {
            if self.forwarding.load(Ordering::SeqCst) {
                self.inner.event_policy_domain()
            } else {
                None
            }
        }
        async fn current(
            &self,
            scope: &PolicyScope,
        ) -> Result<Option<PolicySnapshot>, AuthorityError> {
            self.inner.current(scope).await
        }
    }
    let f = Fixture::new().await;
    let source = Arc::new(Proxy {
        inner: f.authority(),
        forwarding: AtomicBool::new(true),
    });
    let service = Service::provision(
        f.store.clone(),
        f.expected.clone(),
        source.clone(),
        1,
        f.caps.clone(),
    )
    .await
    .unwrap();
    let (client, stop, task) = f.connect(service).await;
    client.create(f.expected.clone()).await.unwrap();
    source.forwarding.store(false, Ordering::SeqCst);
    assert!(matches!(
        client.resolve("handoff", 1, complete()).await,
        Err(Error::Fenced(_))
    ));
    f.assert_pending(2).await;
    stop.cancel();
    task.await.unwrap();

    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    let db = PostgresAtomicDurableStore::new(pool, f.ns.clone());
    let reader = Arc::new(db.capability_authority());
    let mut run = f.ns.clone();
    run.run_id = f.expected.run_id.clone();
    let journal = Store::new(Arc::new(db), run).unwrap();
    assert!(matches!(
        Service::restore(journal.clone(), "handoff", f.authority()).await,
        Err(Error::Fenced(_))
    ));
    let service = Service::restore(journal, "handoff", reader).await.unwrap();
    let (client, stop, task) = f.connect(service).await;
    client.resolve("handoff", 1, complete()).await.unwrap();
    recover(&client, &f.expected, false).await;
    stop.cancel();
    task.await.unwrap();
}
