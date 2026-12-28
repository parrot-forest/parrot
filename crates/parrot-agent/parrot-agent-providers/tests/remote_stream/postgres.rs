use super::*;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::sync::atomic::AtomicBool;

#[path = "archive.rs"]
mod archive;

async fn database() -> PgPool {
    let db = PgPoolOptions::new()
        .max_connections(4)
        .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let mut tx = db.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(2608726)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(PROVIDER_STREAM_SCHEMA)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    db
}
async fn scope(pool: &PgPool) -> String {
    sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(pool)
        .await
        .unwrap()
}

struct DurableActor(PostgresProviderStreamServer, Arc<AtomicBool>, String);
impl Actor for DurableActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let command = *msg.downcast::<DurableStreamCommand>().unwrap();
            Ok(Box::new(
                self.0
                    .handle("one", &self.2, command, |r| {
                        self.1.load(SeqCst) && r.model == "mock"
                    })
                    .await,
            ) as BoxedMessage)
        })
    }
}
struct Host {
    server: PostgresProviderStreamServer,
    sys: Arc<ThreadActorSystem>,
    allow: Arc<AtomicBool>,
    state: Arc<State>,
    client: RemoteProvider,
}
async fn host(db: &PgPool, scope: &str, user: &str) -> Host {
    let sys = ThreadActorSystem::shared(Default::default());
    let state = Arc::new(State::default());
    let capabilities = MockProvider::new("model").capabilities().clone();
    let allow = Arc::new(AtomicBool::new(true));
    let server = PostgresProviderStreamServer::new(
        Arc::new(Probe(state.clone(), capabilities.clone())),
        db.clone(),
        scope.into(),
        NonZeroUsize::MIN,
        Duration::from_secs(10),
    )
    .unwrap();
    let actor = sys
        .spawn_root_typed_thread(
            DurableActor(server.clone(), allow.clone(), user.into()),
            EmptyConfig,
        )
        .await
        .unwrap()
        .clone_boxed();
    Host {
        server,
        sys,
        allow,
        state,
        client: RemoteProvider {
            id: "model".into(),
            actor,
            capabilities,
            timeout: Duration::from_secs(5),
        },
    }
}

async fn wait_status(db: &PgPool, scope: &str, id: &str, status: &str) -> (i64, i64) {
    timeout(Duration::from_secs(3), async {
        loop {
            let row = sqlx::query_as(
                "select produced,confirmed from agent_provider_streams
                where scope=$1 and request_id=$2 and status=$3",
            )
            .bind(scope)
            .bind(id)
            .bind(status)
            .fetch_optional(db)
            .await
            .unwrap();
            if let Some(pair) = row {
                return pair;
            }
            sleep(Duration::from_millis(5)).await
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn process_exit_replays_unconfirmed_terminal_without_rebilling() {
    const ENV: &str = "PARROT_STREAM_TEST_SCOPE";
    let db = database().await;
    let r = request("restart");
    if let Ok(scope) = std::env::var(ENV) {
        let first = host(&db, &scope, "alice").await;
        let mut read = first.client.open_durable_stream(&r).await.unwrap();
        assert!(matches!(
            read.next().await.unwrap(),
            Some((0, ProviderEvent::Delta { .. }))
        ));
        read.ack(0).await.unwrap();
        assert!(matches!(
            read.next().await.unwrap(),
            Some((1, ProviderEvent::Usage(_)))
        ));
        assert_eq!(
            wait_status(&db, &scope, "restart", "finished").await,
            (3, 1)
        );
        assert_eq!(first.state.calls.load(SeqCst), 1);
        std::process::exit(76);
    }
    let s = scope(&db).await;
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "postgres::process_exit_replays_unconfirmed_terminal_without_rebilling",
            "--nocapture",
        ])
        .env(ENV, &s)
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(76), "{result:?}");
    let fresh = host(&db, &s, "alice").await;
    assert!(fresh.client.open_durable_stream(&r).await.is_err());
    let mut read = fresh.client.resume_durable_stream(&r).await.unwrap();
    assert!(matches!(
        read.next().await.unwrap(),
        Some((1, ProviderEvent::Usage(_)))
    ));
    assert!(read.ack(2).await.is_err());
    read.ack(1).await.unwrap();
    let end = read.next().await.unwrap();
    assert!(matches!(end, Some((2, ProviderEvent::Completed(_)))));
    drop(read);
    let mut replay = fresh.client.resume_durable_stream(&r).await.unwrap();
    assert_eq!(replay.next().await.unwrap(), end);
    replay.ack(2).await.unwrap();
    assert_eq!(replay.next().await.unwrap(), None);
    let mut complete = fresh.client.resume_durable_stream(&r).await.unwrap();
    assert_eq!(complete.next().await.unwrap(), None);
    assert_eq!(fresh.state.calls.load(SeqCst), 0);
    assert_eq!(wait_status(&db, &s, "restart", "finished").await, (3, 3));
    let retained: i64 =
        sqlx::query_scalar("select count(*) from agent_provider_frames where scope=$1")
            .bind(&s)
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(retained, 0);
    fresh.sys.shutdown_internal().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn takeover_rechecks_identity_request_and_revocation() {
    let db = database().await;
    let s = scope(&db).await;
    let a = host(&db, &s, "alice").await;
    let b = host(&db, &s, "alice").await;
    let other = host(&db, &s, "bob").await;
    let r = request("pause");
    assert!(a.client.resume_durable_stream(&r).await.is_err());
    let mut old = a.client.open_durable_stream(&r).await.unwrap();
    let frame = old.next().await.unwrap();
    let mut changed = r.clone();
    changed.max_tokens = Some(777);
    assert!(b.client.resume_durable_stream(&changed).await.is_err());
    assert!(other.client.resume_durable_stream(&r).await.is_err());
    assert_eq!(old.next().await.unwrap(), frame);
    let mut read = b.client.resume_durable_stream(&r).await.unwrap();
    assert!(old.ack(0).await.is_err());
    assert!(old.cancel().await.is_err());
    assert_eq!(read.next().await.unwrap(), frame);
    b.allow.store(false, SeqCst);
    assert!(read.next().await.is_err());
    assert!(read.ack(0).await.is_err());
    b.allow.store(true, SeqCst);
    read.ack(0).await.unwrap();
    a.state.finish.notify_one();
    assert!(matches!(
        read.next().await.unwrap(),
        Some((1, ProviderEvent::Usage(_)))
    ));
    read.ack(1).await.unwrap();
    assert!(matches!(
        read.next().await.unwrap(),
        Some((2, ProviderEvent::Completed(_)))
    ));
    read.ack(2).await.unwrap();
    assert_eq!(a.state.calls.load(SeqCst), 1);
    assert_eq!(
        b.state.calls.load(SeqCst) + other.state.calls.load(SeqCst),
        0
    );
    for h in [a, b, other] {
        h.sys.shutdown_internal().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn concurrent_open_backpressure_and_cancellation() {
    let db = database().await;
    let s = scope(&db).await;
    let a = host(&db, &s, "alice").await;
    let b = host(&db, &s, "alice").await;
    let r = request("many");
    let (one, two) = tokio::join!(
        a.client.open_durable_stream(&r),
        b.client.open_durable_stream(&r)
    );
    assert_ne!(one.is_ok(), two.is_ok());
    let mut winner = one.or(two).unwrap();
    assert!(winner.next().await.unwrap().is_some());
    assert!(matches!(
        a.client.open_durable_stream(&request("another")).await,
        Err(ProviderError::NotDispatched(_))
    ));
    sleep(Duration::from_millis(100)).await;
    let (produced, confirmed) = wait_status(&db, &s, "many", "running").await;
    assert!((1..=8).contains(&produced));
    assert_eq!(confirmed, 0);
    assert!(a.state.sent.load(SeqCst) + b.state.sent.load(SeqCst) < 20);
    winner.cancel().await.unwrap();
    timeout(Duration::from_secs(2), async {
        while a.state.drops.load(SeqCst) + b.state.drops.load(SeqCst) != 1 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(b.client.resume_durable_stream(&r).await.is_err());
    assert!(b.client.open_durable_stream(&r).await.is_err());
    assert_eq!(a.state.calls.load(SeqCst) + b.state.calls.load(SeqCst), 1);
    for h in [a, b] {
        h.sys.shutdown_internal().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn corrupt_frame_and_upstream_failure_preserve_unknown() {
    let db = database().await;
    let s = scope(&db).await;
    let a = host(&db, &s, "alice").await;
    let r = request("error");
    let mut read = a.client.open_durable_stream(&r).await.unwrap();
    assert_eq!(wait_status(&db, &s, "error", "unknown").await, (2, 0));
    for i in 0..2 {
        assert_eq!(read.next().await.unwrap().unwrap().0, i);
        read.ack(i).await.unwrap();
    }
    assert!(
        matches!(read.next().await,Err(ProviderError::OutcomeUnknown{request_id,..}) if request_id=="error")
    );
    assert!(a.client.open_durable_stream(&r).await.is_err());
    let mut next = a
        .client
        .open_durable_stream(&request("corrupt"))
        .await
        .unwrap();
    let _ = next.next().await.unwrap();
    sqlx::query("update agent_provider_frames set body='{}' where scope=$1 and seq=0")
        .bind(&s)
        .execute(&db)
        .await
        .unwrap();
    assert!(next.ack(0).await.is_err());
    assert!(next.next().await.is_err());
    assert_eq!(a.state.calls.load(SeqCst), 2);
    a.sys.shutdown_internal().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn producer_lost_after_first_delta_returns_unknown_without_restart() {
    const ENV: &str = "PARROT_DEAD_STREAM_SCOPE";
    let db = database().await;
    let r = request("pause");
    if let Ok(s) = std::env::var(ENV) {
        let mut a = host(&db, &s, "alice").await;
        a.client.timeout = Duration::from_millis(900);
        let mut read = a.client.open_durable_stream(&r).await.unwrap();
        assert!(matches!(
            read.next().await.unwrap(),
            Some((0, ProviderEvent::Delta { .. }))
        ));
        assert_eq!(a.state.calls.load(SeqCst), 1);
        std::process::exit(77);
    }
    let s = scope(&db).await;
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "postgres::producer_lost_after_first_delta_returns_unknown_without_restart",
            "--nocapture",
        ])
        .env(ENV, &s)
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(77), "{result:?}");
    let fresh = host(&db, &s, "alice").await;
    let mut read = fresh.client.resume_durable_stream(&r).await.unwrap();
    assert!(matches!(
        read.next().await.unwrap(),
        Some((0, ProviderEvent::Delta { .. }))
    ));
    read.ack(0).await.unwrap();
    let outcome = timeout(Duration::from_secs(3), read.next()).await.unwrap();
    assert!(
        matches!(outcome,Err(ProviderError::OutcomeUnknown{request_id,..}) if request_id=="pause")
    );
    assert!(fresh.client.open_durable_stream(&r).await.is_err());
    assert_eq!(fresh.state.calls.load(SeqCst), 0);
    fresh.sys.shutdown_internal().await.unwrap();
}

#[cfg(feature = "remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn tcp_lost_ack_retry_and_cursor_takeover() {
    use parrot_remote::{LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig};
    struct Lookup(BoxedActorRef);
    #[async_trait]
    impl LocalLookup for Lookup {
        async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
            (path == "/model").then(|| self.0.clone_boxed())
        }
    }
    let db = database().await;
    let s = scope(&db).await;
    let mut h = host(&db, &s, "alice").await;
    let node = |name: &str| {
        RemoteActorSystem::new(
            RemoteConfig::tcp(name, Some("127.0.0.1:0".parse().unwrap()))
                .with_insecure_development(),
            Arc::new(Lookup(h.client.actor.clone_boxed())),
        )
        .unwrap()
    };
    let source = node("persist-source");
    let target = node("persist-target");
    source.start().await.unwrap();
    target.start().await.unwrap();
    source
        .connect(&NodeAddr::tcp(
            "persist-target",
            target.local_addr().unwrap(),
        ))
        .await
        .unwrap();
    h.client.actor = Box::new(Lossy(
        source
            .remote_ref("parrot://persist-target/model")
            .unwrap()
            .clone_boxed(),
        h.state.clone(),
    ));
    let r = request("network");
    let mut read = h.client.open_durable_stream(&r).await.unwrap();
    assert!(matches!(
        read.next().await.unwrap(),
        Some((0, ProviderEvent::Delta { .. }))
    ));
    h.state.lose_terminal.store(1, SeqCst);
    assert!(matches!(
        read.ack(0).await,
        Err(ProviderError::OutcomeUnknown { .. })
    ));
    read.ack(0).await.unwrap();
    let mut resumed = h.client.resume_durable_stream(&r).await.unwrap();
    assert!(matches!(
        resumed.next().await.unwrap(),
        Some((1, ProviderEvent::Usage(_)))
    ));
    resumed.ack(1).await.unwrap();
    assert!(matches!(
        resumed.next().await.unwrap(),
        Some((2, ProviderEvent::Completed(_)))
    ));
    h.state.lose_terminal.store(1, SeqCst);
    assert!(resumed.ack(2).await.is_err());
    resumed.ack(2).await.unwrap();
    assert!(resumed.next().await.unwrap().is_none());
    assert_eq!(h.state.calls.load(SeqCst), 1);
    source.shutdown().await.unwrap();
    target.shutdown().await.unwrap();
    h.sys.shutdown_internal().await.unwrap();
}
