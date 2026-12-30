use super::*;

struct Fixture {
    admin: PgPool,
    worker: PgPool,
    provider: PostgresFactProvider<Source>,
    source: Arc<Source>,
    tenant: String,
}

impl Fixture {
    async fn new(block: bool) -> Self {
        // Table locks must not stall other contracts running in the same DB.
        let admin = pool().await;
        let tenant: String =
            sqlx::query_scalar("select 'deadline_' || replace(gen_random_uuid()::text, '-', '')")
                .fetch_one(&admin)
                .await
                .unwrap();
        sqlx::query(&format!("create schema {tenant}"))
            .execute(&admin)
            .await
            .unwrap();
        let schema = tenant.clone();
        let worker = PgPoolOptions::new()
            .max_connections(1)
            .after_connect(move |conn, _| {
                let schema = schema.clone();
                Box::pin(async move {
                    sqlx::query("select set_config('search_path', $1, false)")
                        .bind(schema)
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
            .await
            .unwrap();
        sqlx::raw_sql(POLICY_SCHEMA).execute(&worker).await.unwrap();
        let db = store(&worker, &tenant, 11);
        publish(&db, &plan(1, "1", "2", 100)).await;
        db.revise_cache_access("provider", &route(), 0, true)
            .await
            .unwrap();
        let source = Arc::new(Source {
            block,
            ..Default::default()
        });
        Self {
            admin,
            worker,
            provider: gateway(&db, &source),
            source,
            tenant,
        }
    }

    async fn request(&self) -> FactRequest {
        let now: i64 =
            sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
                .fetch_one(&self.admin)
                .await
                .unwrap();
        FactRequest {
            deadline: now as u64 + 400,
            ..req(&self.tenant)
        }
    }

    async fn block_table(&self) -> sqlx::Transaction<'static, sqlx::Postgres> {
        let mut tx = self.admin.begin().await.unwrap();
        sqlx::query(&format!(
            "lock table {}.decision_shared_cache in access exclusive mode",
            self.tenant
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx
    }

    async fn count(&self) -> i64 {
        sqlx::query_scalar("select count(*) from decision_shared_cache")
            .fetch_one(&self.worker)
            .await
            .unwrap()
    }

    async fn close(self) {
        self.worker.close().await;
        sqlx::query(&format!("drop schema {} cascade", self.tenant))
            .execute(&self.admin)
            .await
            .unwrap();
    }
}

async fn late_lookup(warm: bool) {
    let f = Fixture::new(false).await;
    if warm {
        assert!(!f.provider.fetch_shared(req(&f.tenant)).await.unwrap().hit);
    }
    let lock = f.block_table().await;
    let request = f.request().await;
    let (result, _) = tokio::join!(f.provider.fetch_shared(request), async {
        sleep(Duration::from_millis(600)).await;
        lock.rollback().await.unwrap();
    });
    assert_eq!(
        f.source.calls.load(SeqCst),
        usize::from(warm),
        "late provider dispatch"
    );
    assert!(
        matches!(result, Err(DecisionError::InvalidInput(_))),
        "late cache result"
    );
    assert_eq!(f.count().await, i64::from(warm));
    f.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn lookup_deadline_prevents_late_dispatch() {
    late_lookup(false).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn lookup_deadline_rejects_warm_hit() {
    late_lookup(true).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn waiting_for_connection_spends_request_budget() {
    let f = Fixture::new(false).await;
    let held = f.worker.acquire().await.unwrap();
    let result = timeout(Duration::from_secs(2), f.provider.fetch(f.request().await)).await;
    drop(held);
    assert!(
        matches!(result, Ok(Err(DecisionError::InvalidInput(_)))),
        "pool wait exceeded deadline"
    );
    assert_eq!(f.source.calls.load(SeqCst), 0);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn blocked_fill_preserves_identity_and_releases_worker() {
    let f = Fixture::new(true).await;
    let request = f.request().await;
    let blocked = async {
        f.source.started.notified().await;
        let lock = f.block_table().await;
        f.source.resume.notify_one();
        lock
    };
    let (result, lock) = timeout(Duration::from_secs(2), async {
        tokio::join!(f.provider.fetch(request), blocked)
    })
    .await
    .expect("cache fill exceeded deadline");
    assert!(matches!(result, Err(DecisionError::OutcomeUnknown {
        operation_id: Some(id), retryable: false, ..
    }) if id == "operation-1"));
    timeout(
        Duration::from_secs(2),
        sqlx::query("select 1").execute(&f.worker),
    )
    .await
    .expect("timed-out SQL retained the only worker connection")
    .unwrap();
    lock.rollback().await.unwrap();
    assert_eq!(f.source.calls.load(SeqCst), 1);
    assert_eq!(f.count().await, 0);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn shorter_session_timeout_is_preserved() {
    let f = Fixture::new(false).await;
    sqlx::query("set statement_timeout = '150ms'")
        .execute(&f.worker)
        .await
        .unwrap();
    let lock = f.block_table().await;
    let mut request = f.request().await;
    request.deadline += 5000;
    let result = timeout(Duration::from_secs(2), f.provider.fetch(request)).await;
    lock.rollback().await.unwrap();
    assert!(matches!(result, Ok(Err(DecisionError::InvalidInput(_)))));
    assert_eq!(f.source.calls.load(SeqCst), 0);
    let setting: String = sqlx::query_scalar("show statement_timeout")
        .fetch_one(&f.worker)
        .await
        .unwrap();
    assert_eq!(setting, "150ms");
    f.close().await;
}

struct BudgetProbe;

#[async_trait::async_trait]
impl ExternalFactProvider for BudgetProbe {
    async fn fetch(&self, request: FactRequest) -> Result<FactResponse, DecisionError> {
        Ok(FactResponse {
            source_version: "v1".into(),
            value: Some(V::Integer((request.deadline - request.now_unix_ms) as i64)),
            unknown: None,
        })
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn caller_budget_is_not_reset_by_database_time() {
    let f = Fixture::new(false).await;
    let db = store(&f.worker, &f.tenant, 11);
    let provider =
        PostgresFactProvider::new(cache(&db, "provider", 0), Arc::new(BudgetProbe), route())
            .unwrap();
    let mut request = f.request().await;
    request.deadline += 10_000;
    request.now_unix_ms = request.deadline - 2_000;
    let held = f.worker.acquire().await.unwrap();
    let (answer, _) = tokio::join!(provider.fetch(request), async {
        sleep(Duration::from_millis(150)).await;
        drop(held);
    });
    assert!(matches!(answer.unwrap().value, Some(V::Integer(1..=1900))));
    assert_eq!(f.count().await, 0);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn provider_timeout_never_populates_cache() {
    let f = Fixture::new(true).await;
    let result = timeout(Duration::from_secs(2), f.provider.fetch(f.request().await))
        .await
        .unwrap();
    assert!(matches!(result, Err(DecisionError::OutcomeUnknown {
        operation_id: Some(id), retryable: false, ..
    }) if id == "operation-1"));
    assert_eq!(f.source.calls.load(SeqCst), 1);
    assert_eq!(f.count().await, 0);
    f.close().await;
}
