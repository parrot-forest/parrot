use super::*;
use parrot_orchestration_durable::postgres::{
    PostgresAtomicDurableStore, PostgresCapabilityAuthority,
};
use sqlx::{PgPool, Postgres, Transaction};
mod callback;
mod domain;
mod read_expiry;

struct Fixture {
    pool: PgPool,
    admin: PostgresCapabilityAuthority,
    scope: PolicyScope,
    ns: DurableNamespace,
    store: Store,
    expected: Record,
    caps: CapabilitySet,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_read_ttl(None).await
    }

    async fn with_read_ttl(ttl_ms: Option<u64>) -> Self {
        let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
            .expect("postgres-contracts requires a disposable PostgreSQL database");
        let pool = PgPool::connect(&url).await.unwrap();
        let mut ns = namespace("");
        ns.application_id = sqlx::query_scalar("select gen_random_uuid()::text")
            .fetch_one(&pool)
            .await
            .unwrap();
        let scope = PolicyScope::new(&ns.application_id, &ns.runtime_id, &ns.tenant_id);
        let db = PostgresAtomicDurableStore::new(pool.clone(), ns.clone());
        db.migrate().await.unwrap();
        let admin = PostgresCapabilityAuthority::new(PgPool::connect(&url).await.unwrap());
        let mut p = policy();
        p.grants[0]
            .operations
            .extend(["dispatch".into(), "reconcile".into()]);
        if let Some(ttl) = ttl_ms {
            let mut read = p.grants[0].clone();
            p.grants[0].operations.remove("read");
            read.operations = ["read".to_owned()].into();
            read.expires_unix_ms = Some(read_expiry::db_time(&pool).await + ttl);
            p.grants.push(read);
        }
        admin.publish(&scope, 0, Some(p.clone())).await.unwrap();
        let caps = CapabilitySet::scoped(p).unwrap();
        let mut expected = bound(&caps);
        expected.application_id.clone_from(&ns.application_id);
        let mut run = ns.clone();
        run.run_id = expected.run_id.clone();
        let store = Store::new(Arc::new(db), run).unwrap();
        Self {
            pool,
            admin,
            scope,
            ns,
            store,
            expected,
            caps,
        }
    }

    fn authority(&self) -> Arc<PostgresCapabilityAuthority> {
        Arc::new(PostgresCapabilityAuthority::new(self.pool.clone()))
    }

    async fn provision(&self) -> Service {
        Service::provision(
            self.store.clone(),
            self.expected.clone(),
            self.authority(),
            1,
            self.caps.clone(),
        )
        .await
        .unwrap()
    }

    async fn connect(
        &self,
        handler: Service,
    ) -> (Store, CancellationHandle, tokio::task::JoinHandle<()>) {
        let (addr, ca, worker, stop, task) = self.serve(handler).await;
        let transport = ca.transport(&addr, &worker, "journal.test");
        let mut run = self.ns.clone();
        run.run_id = self.expected.run_id.clone();
        let remote = Store::new(
            Arc::new(DurableServiceClient::new(
                Arc::new(transport),
                self.ns.clone(),
            )),
            run,
        )
        .unwrap();
        (remote, stop, task)
    }

    async fn serve(
        &self,
        handler: Service,
    ) -> (
        String,
        Ca,
        Identity,
        CancellationHandle,
        tokio::task::JoinHandle<()>,
    ) {
        let ca = Ca::new();
        let worker = ca.issue("worker.test");
        let server = ca.issue("journal.test");
        let config = MtlsServiceConfig::new(ca.roots.clone(), vec![server.0], server.1)
            .unwrap()
            .with_route(&worker.0, self.ns.clone(), Arc::new(handler))
            .unwrap();
        let (addr, stop, task) = launch(MtlsDurableServer::new(config), Default::default()).await;
        (addr, ca, worker, stop, task)
    }

    async fn block_feed(&self) -> (Transaction<'static, Postgres>, i32) {
        let mut tx = self.pool.begin().await.unwrap();
        let pid = sqlx::query_scalar(
            "select pg_backend_pid() from orchestration_feed_heads
            where application_id=$1 and run_id like 'scheme-continuation:%' for update",
        )
        .bind(&self.ns.application_id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        (tx, pid)
    }

    async fn wait_for_writer(&self, pid: i32) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !sqlx::query_scalar::<_, bool>(
                "select exists (select 1 from pg_stat_activity
                where $1=any(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(&self.pool)
            .await
            .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("writer did not reach the locked row");
    }

    async fn revoke(&self) {
        tokio::time::timeout(
            Duration::from_secs(3),
            self.admin.publish(&self.scope, 1, None),
        )
        .await
        .unwrap()
        .unwrap();
    }

    async fn assert_pending(&self, entries: i64) {
        let saved = self.store.load("handoff").await.unwrap().unwrap();
        let counts: (i64, i64, i64) = sqlx::query_as(
            "select
            (select count(*) from orchestration_events where application_id=$1),
            (select count(*) from orchestration_feed where application_id=$1),
            (select last_sequence from orchestration_feed_heads where application_id=$1
                and run_id like 'scheme-continuation:%')",
        )
        .bind(&self.ns.application_id)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        assert_eq!((saved.version, counts), (1, (entries, entries, 1)));
        assert_eq!(saved, self.expected);
    }
}

#[tokio::test]
async fn revocation_after_event_insert_rolls_back_journal_and_feed() {
    let f = Fixture::new().await;
    let (a, stop_a, first) = f.connect(f.provision().await).await;
    a.create(f.expected.clone()).await.unwrap();
    let restored = Service::restore(f.store.clone(), "handoff", f.authority())
        .await
        .unwrap();
    let (b, stop_b, second) = f.connect(restored).await;
    assert_eq!(b.load("handoff").await.unwrap(), Some(f.expected.clone()));
    let (tx, pid) = f.block_feed().await;
    let revoke = async {
        f.wait_for_writer(pid).await;
        f.revoke().await;
        assert!(matches!(b.load("handoff").await, Err(Error::Fenced(_))));
        tx.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(a.resolve("handoff", 1, complete()), revoke);
    stop_a.cancel();
    stop_b.cancel();
    first.await.unwrap();
    second.await.unwrap();
    println!("terminal CAS after revocation: {result:?}");
    f.assert_pending(2).await;
    assert!(matches!(result, Err(Error::Fenced(_))));
}

#[tokio::test]
async fn policy_waiter_reads_revocation_with_repeatable_read_pool() {
    let f = Fixture::new().await;
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("set default_transaction_isolation = 'repeatable read'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();
    let reader = PostgresCapabilityAuthority::new(pool);
    let mut tx = f.pool.begin().await.unwrap();
    let key =
        serde_json::to_string(&[&f.scope.application, &f.scope.runtime, &f.scope.tenant]).unwrap();
    let pid = sqlx::query_scalar(
        "select pg_backend_pid(), pg_advisory_xact_lock(hashtextextended($1,471219))",
    )
    .bind(key)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let publish = async {
        f.wait_for_writer(pid).await;
        sqlx::query("insert into orchestration_policy_history(application_id,runtime_id,tenant_id,revision,version,policy)
            values ($1,$2,$3,2,null,null)")
            .bind(&f.scope.application).bind(&f.scope.runtime).bind(&f.scope.tenant)
            .execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    };
    let (seen, ()) = tokio::join!(reader.current(&f.scope), publish);
    let snapshot = seen.unwrap().unwrap();
    assert_eq!(snapshot.revision, 2);
    assert!(snapshot.policy.is_none());
}

#[tokio::test]
async fn unsupported_journal_cannot_downgrade_the_transactional_authority() {
    let f = Fixture::new().await;
    let mut run = f.ns.clone();
    run.run_id = f.expected.run_id.clone();
    let journal = Store::new(Arc::new(MemoryAtomicDurableStore::default()), run).unwrap();
    let result = Service::provision(
        journal.clone(),
        f.expected.clone(),
        f.authority(),
        1,
        f.caps.clone(),
    )
    .await;
    assert!(matches!(result, Err(Error::Fenced(_))));
    assert!(matches!(
        Service::restore(journal, "handoff", f.authority()).await,
        Err(Error::Fenced(_))
    ));
}

#[tokio::test]
async fn completed_business_effect_stays_unknown_when_revoked_during_settlement() {
    use parrot_orchestration_scheme_adapter::SchemeDispatchReceipt;
    for reconcile in [false, true] {
        let f = Fixture::new().await;
        let service = f.provision().await;
        f.store.create(f.expected.clone()).await.unwrap();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let (tx, pid) = f.block_feed().await;
        let commit = async {
            let effect = service
                .dispatch_once(|_, _| async {
                    calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if reconcile {
                        Err(Error::Store("missing acknowledgement".into()))
                    } else {
                        Ok(complete())
                    }
                })
                .await;
            if reconcile {
                assert!(matches!(effect, Err(Error::OutcomeUnknown { .. })));
                service
                    .reconcile_dispatch(|scope, pending, _| async move {
                        Ok(Some(SchemeDispatchReceipt {
                            scope,
                            pending,
                            outcome: complete(),
                        }))
                    })
                    .await
            } else {
                effect
            }
        };
        let revoke = async {
            f.wait_for_writer(pid).await;
            f.revoke().await;
            tx.commit().await.unwrap();
        };
        let (result, ()) = tokio::join!(commit, revoke);
        assert!(
            matches!(result, Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == f.expected.operation_id)
        );
        f.assert_pending(3).await;
        assert!(service
            .dispatch_once(|_, _| async { panic!("redispatch") })
            .await
            .is_err());
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn transaction_checks_the_entire_grant_before_exposing_any_event() {
    use parrot_orchestration_core::{EventKind, OrchestrationEvent};
    use parrot_orchestration_runtime::{AtomicEventStore, EventWritePolicy};
    let f = Fixture::new().await;
    let db = PostgresAtomicDurableStore::new(f.pool.clone(), f.ns.clone());
    let mut other = f.scope.clone();
    other.tenant = "another-tenant".into();
    let mut expired = f.caps.clone();
    expired.policy.as_mut().unwrap().grants[0].expires_unix_ms = Some(1);
    let event = OrchestrationEvent {
        event_id: "authorized-event".into(),
        run_id: "journal".into(),
        step_id: None,
        node_id: None,
        kind: EventKind::CommandClaimed,
        payload: None,
    };
    let policy = || EventWritePolicy {
        scope: &f.scope,
        revision: 1,
        capabilities: &f.caps,
        capability: "scheme.continuation",
        resource: "add-third",
        operations: &["read", "resolve"],
        deadline_unix_ms: None,
    };
    for denied in [
        EventWritePolicy {
            scope: &other,
            ..policy()
        },
        EventWritePolicy {
            revision: 2,
            ..policy()
        },
        EventWritePolicy {
            capabilities: &expired,
            ..policy()
        },
        EventWritePolicy {
            resource: "unbound",
            ..policy()
        },
        EventWritePolicy {
            operations: &[],
            ..policy()
        },
        EventWritePolicy {
            operations: &["read", "unknown"],
            ..policy()
        },
        EventWritePolicy {
            deadline_unix_ms: Some(1),
            ..policy()
        },
    ] {
        assert!(matches!(
            db.append_batch_if_authorized("journal", 0, vec![event.clone()], &denied)
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(db.read("journal").await.unwrap().is_empty());
    }
    db.append_batch_if_authorized("journal", 0, vec![event.clone()], &policy())
        .await
        .unwrap();
    assert_eq!(db.read("journal").await.unwrap(), vec![event.clone()]);
    f.revoke().await;
    assert!(matches!(
        db.append_batch_if_authorized("journal", 0, vec![event], &policy())
            .await,
        Err(DurableError::Fenced)
    ));
}

#[tokio::test]
async fn expired_completion_rolls_back_but_authorized_cancellation_is_still_possible() {
    let mut f = Fixture::new().await;
    let deadline = deadline() - 58_000;
    f.expected.deadline_unix_ms = Some(deadline);
    let (client, stop, server) = f.connect(f.provision().await).await;
    client.create(f.expected.clone()).await.unwrap();
    let (mut tx, pid) = f.block_feed().await;
    let expire = async {
        f.wait_for_writer(pid).await;
        sqlx::query("select pg_sleep(greatest(0.0, $1::bigint / 1000.0 - extract(epoch from clock_timestamp())))")
            .bind(deadline as i64).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(client.resolve("handoff", 1, complete()), expire);
    assert!(matches!(result, Err(Error::Fenced(_))));
    f.assert_pending(2).await;
    assert_eq!(
        client
            .resolve("handoff", 1, State::Cancelled)
            .await
            .unwrap()
            .state,
        State::Cancelled
    );
    stop.cancel();
    server.await.unwrap();
}
