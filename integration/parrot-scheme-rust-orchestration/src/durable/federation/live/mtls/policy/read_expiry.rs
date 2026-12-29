use super::*;

pub(super) async fn db_time(pool: &PgPool) -> u64 {
    sqlx::query_scalar::<_, i64>("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
        .fetch_one(pool)
        .await
        .unwrap() as u64
}

impl Fixture {
    // For the first append there is no row to lock. Reserve its unique key
    // without committing it. This leaves other tests' streams independent.
    async fn block_first_feed(&self, route: bool) -> (Transaction<'static, Postgres>, i32) {
        let mut scope = self.ns.clone();
        scope.run_id.clone_from(&self.expected.run_id);
        let key = serde_json::to_string(&(&scope, &self.expected.continuation_id)).unwrap();
        let mut tx = self.pool.begin().await.unwrap();
        let pid = sqlx::query_scalar(
            "with stream as (
                select 'scheme-continuation:v1:' || encode(sha256(convert_to($4, 'UTF8')), 'hex') as id
             )
             insert into orchestration_feed_heads
             (application_id,runtime_id,tenant_id,run_id,last_sequence)
             select $1,$2,$3, case when $5 then
               'scheme-route:v1:' || encode(sha256(convert_to(id, 'UTF8')), 'hex')
             else id end, 1 from stream returning pg_backend_pid()",
        )
        .bind(&self.ns.application_id)
        .bind(&self.ns.runtime_id)
        .bind(&self.ns.tenant_id)
        .bind(key)
        .bind(route)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        (tx, pid)
    }

    async fn release_after_read_expiry(&self, tx: Transaction<'static, Postgres>, pid: i32) {
        self.wait_for_writer(pid).await;
        let expiry = self.caps.policy.as_ref().unwrap().grants[1]
            .expires_unix_ms
            .unwrap();
        let blocked = db_time(&self.pool).await;
        assert!(blocked < expiry, "write did not block before read expiry");
        tokio::time::sleep(Duration::from_millis(expiry - blocked + 5)).await;
        let release = db_time(&self.pool).await;
        assert!(release >= expiry);
        tx.rollback().await.unwrap();
        println!("read expiry: blocked={blocked} expires={expiry} release={release}");
    }

    async fn assert_journal_counts(&self, expected: i64) {
        let totals: (i64, i64, i64) = sqlx::query_as(
            "select
            (select count(*) from orchestration_events where application_id=$1),
            (select count(*) from orchestration_feed where application_id=$1),
            (select coalesce(sum(last_sequence),0)::bigint from orchestration_feed_heads
                where application_id=$1)",
        )
        .bind(&self.ns.application_id)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        assert_eq!(totals, (expected, expected, expected));
        let live = self.admin.current(&self.scope).await.unwrap().unwrap();
        assert_eq!(live.revision, 1);
        assert_eq!(live.policy, self.caps.policy);
    }
}

#[tokio::test]
async fn registration_rolls_back_when_read_expires_in_feed() {
    let f = Fixture::with_read_ttl(Some(2000)).await;
    let (tx, pid) = f.block_first_feed(true).await;
    let register = Service::provision(
        f.store.clone(),
        f.expected.clone(),
        f.authority(),
        1,
        f.caps.clone(),
    );
    let (result, ()) = tokio::join!(register, f.release_after_read_expiry(tx, pid));
    assert!(matches!(result, Err(Error::Fenced(_))));
    f.assert_journal_counts(0).await;
    assert!(matches!(
        Service::restore(f.store.clone(), "handoff", f.authority()).await,
        Err(Error::NotFound(_))
    ));
}

async fn wait_for_expiry(terminal: Option<State>) {
    let f = Fixture::with_read_ttl(Some(2000)).await;
    let (client, stop, server) = f.connect(f.provision().await).await;
    let (tx, pid) = if terminal.is_some() {
        client.create(f.expected.clone()).await.unwrap();
        f.block_feed().await
    } else {
        f.block_first_feed(false).await
    };
    let update = async {
        match terminal.clone() {
            Some(state) => client.resolve("handoff", 1, state).await.map(|_| ()),
            None => client.create(f.expected.clone()).await,
        }
    };
    let (result, ()) = tokio::join!(update, f.release_after_read_expiry(tx, pid));
    assert!(matches!(result, Err(Error::Fenced(_))), "{result:?}");
    assert!(matches!(
        client.load("handoff").await,
        Err(Error::Fenced(_))
    ));
    stop.cancel();
    server.await.unwrap();
    f.assert_journal_counts(if terminal.is_some() { 2 } else { 1 })
        .await;
    assert_eq!(
        f.store.load("handoff").await.unwrap(),
        terminal.map(|_| f.expected)
    );
}

#[tokio::test]
async fn create_rolls_back_when_read_expires_in_feed() {
    wait_for_expiry(None).await;
}

#[tokio::test]
async fn resolve_rolls_back_when_read_expires_in_feed() {
    wait_for_expiry(Some(complete())).await;
}

#[tokio::test]
async fn cancel_rolls_back_when_read_expires_in_feed() {
    wait_for_expiry(Some(State::Cancelled)).await;
}

// Observe committed rows on a different session before delaying the grant
// response. Preserve the journal's policy domain and real authority checks.
struct AfterCommit {
    inner: Arc<PostgresCapabilityAuthority>,
    pool: PgPool,
    rows: i64,
    expires: u64,
    pause_at: usize,
    observed: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl CapabilityAuthority for AfterCommit {
    fn event_policy_domain(&self) -> Option<parrot_orchestration_runtime::EventPolicyDomain<'_>> {
        self.inner.event_policy_domain()
    }

    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
        let committed: i64 =
            sqlx::query_scalar("select count(*) from orchestration_events where application_id=$1")
                .bind(&scope.application)
                .fetch_one(&self.pool)
                .await
                .unwrap();
        if committed == self.rows
            && self
                .observed
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1
                == self.pause_at
        {
            let before = db_time(&self.pool).await;
            assert!(before < self.expires);
            tokio::time::sleep(Duration::from_millis(self.expires - before + 5)).await;
            let after = db_time(&self.pool).await;
            assert!(after >= self.expires);
            println!(
                "committed rows={committed} observed={before} expires={} ack={after}",
                self.expires
            );
        }
        self.inner.current(scope).await
    }
}

async fn check_ack(rows: i64, pause_at: usize, terminal: Option<State>) {
    let f = Fixture::with_read_ttl(Some(2000)).await;
    let authority = Arc::new(AfterCommit {
        inner: f.authority(),
        pool: f.pool.clone(),
        rows,
        expires: f.caps.policy.as_ref().unwrap().grants[1]
            .expires_unix_ms
            .unwrap(),
        pause_at,
        observed: Default::default(),
    });
    let registration = Service::provision(
        f.store.clone(),
        f.expected.clone(),
        authority.clone(),
        1,
        f.caps.clone(),
    )
    .await;
    let result = if rows == 1 {
        registration.map(|_| ())
    } else {
        let (client, stop, task) = f.connect(registration.unwrap()).await;
        let result = if let Some(state) = terminal.clone() {
            client.create(f.expected.clone()).await.unwrap();
            client.resolve("handoff", 1, state).await.map(|_| ())
        } else {
            client.create(f.expected.clone()).await
        };
        assert!(matches!(
            client.load("handoff").await,
            Err(Error::Fenced(_))
        ));
        stop.cancel();
        task.await.unwrap();
        result
    };
    assert!(authority.observed.load(std::sync::atomic::Ordering::SeqCst) >= pause_at);
    f.assert_journal_counts(rows).await;
    let saved = f.store.load("handoff").await.unwrap();
    match terminal {
        Some(state) => {
            let saved = saved.unwrap();
            assert_eq!(saved.version, 2);
            assert_eq!(saved.operation_id, f.expected.operation_id);
            assert_eq!(saved.state, state);
        }
        None if rows == 2 => assert_eq!(saved, Some(f.expected.clone())),
        None => assert!(saved.is_none()),
    }
    assert!(matches!(
        Service::restore(f.store.clone(), "handoff", f.authority()).await,
        Err(Error::Fenced(_))
    ));
    assert!(
        matches!(&result, Err(Error::Unknown { request_id, .. }) if !request_id.is_empty()),
        "{result:?}"
    );
}

#[tokio::test]
async fn registration_ack_after_read_expiry_is_unknown() {
    check_ack(1, 1, None).await;
}

#[tokio::test]
async fn registration_recheck_after_read_expiry_is_unknown() {
    check_ack(1, 2, None).await;
}

#[tokio::test]
async fn create_ack_after_read_expiry_is_unknown() {
    check_ack(2, 1, None).await;
}

#[tokio::test]
async fn resolve_ack_after_read_expiry_is_unknown() {
    check_ack(3, 1, Some(complete())).await;
}

#[tokio::test]
async fn cancel_ack_after_read_expiry_is_unknown() {
    check_ack(3, 1, Some(State::Cancelled)).await;
}

#[tokio::test]
#[ignore = "requires the independent read expiry controller"]
async fn server() {
    let phase = std::env::var("PARROT_MTLS_PHASE").unwrap();
    let (when, op) = phase
        .strip_prefix("expiry-")
        .unwrap()
        .split_once('-')
        .unwrap();
    let terminal = match op {
        "create" => None,
        "resolve" => Some(complete()),
        "cancel" => Some(State::Cancelled),
        _ => panic!("unexpected mutation"),
    };
    let f = Fixture::with_read_ttl(Some(3500)).await;
    let prior = if terminal.is_some() { 2 } else { 1 };
    let authority: Arc<dyn CapabilityAuthority> = match when {
        "after" => Arc::new(AfterCommit {
            inner: f.authority(),
            pool: f.pool.clone(),
            rows: prior + 1,
            expires: f.caps.policy.as_ref().unwrap().grants[1]
                .expires_unix_ms
                .unwrap(),
            pause_at: 1,
            observed: Default::default(),
        }),
        "before" => f.authority(),
        _ => panic!("unexpected stage"),
    };
    let handler = Service::provision(
        f.store.clone(),
        f.expected.clone(),
        authority,
        1,
        f.caps.clone(),
    )
    .await
    .unwrap();
    if terminal.is_some() {
        f.store.create(f.expected.clone()).await.unwrap();
    }
    let (addr, ca, worker, stop, task) = f.serve(handler).await;
    let lock = if when == "after" {
        None
    } else if terminal.is_some() {
        Some(f.block_feed().await)
    } else {
        Some(f.block_first_feed(false).await)
    };
    let path = std::env::var_os("PARROT_MTLS_CLIENT").unwrap();
    serde_json::to_writer(
        std::fs::File::create_new(&path).unwrap(),
        &(
            ca.root.as_ref(),
            worker.0.as_ref(),
            worker.1.secret_der(),
            &f.expected,
        ),
    )
    .unwrap();
    println!("MTLS_READY {addr}");
    if let Some((tx, pid)) = lock {
        f.release_after_read_expiry(tx, pid).await;
    }
    let done = std::path::Path::new(&path).with_extension("done");
    tokio::time::timeout(Duration::from_secs(20), async {
        while !done.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    task.await.unwrap();
    let rows = prior + i64::from(when == "after");
    f.assert_journal_counts(rows).await;
    let saved = f.store.load("handoff").await.unwrap();
    match rows {
        1 => assert!(saved.is_none()),
        2 => assert_eq!(saved, Some(f.expected.clone())),
        3 => {
            let record = saved.unwrap();
            assert_eq!(record.operation_id, f.expected.operation_id);
            assert_eq!(record.version, 2);
            assert_eq!(record.state, terminal.unwrap());
        }
        _ => unreachable!(),
    }
    assert!(matches!(
        Service::restore(f.store.clone(), "handoff", f.authority()).await,
        Err(Error::Fenced(_))
    ));
    println!("MTLS_JOURNAL {phase} {rows}");
}
