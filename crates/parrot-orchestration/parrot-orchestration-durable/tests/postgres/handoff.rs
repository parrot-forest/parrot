//! Explicit two-host fixture driven by tools/orchestration_postgres_handoff.py.
use super::*;
use parrot_orchestration_runtime::{IdempotencyLease, Lease, TimerClaim};
use std::io::Write;
use std::time::Duration;

type Claims = (Lease, IdempotencyLease, TimerClaim);
const RUN: &str = "run-1";
const OWNER: &str = "same-worker";
const LONG: u64 = 60_000;

/// Launched only by the controller against its disposable Unix-socket cluster.
#[tokio::test]
#[ignore = "requires the isolated actor receipt failover controller"]
async fn actor_receipt_service() {
    let url = std::env::var("PARROT_TEST_ACTOR_PG_URL").unwrap();
    serve_store(
        &url,
        DurableNamespace::new("actor-federation", "remote-runtime", "tenant-a", ""),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires the isolated Scheme replica promotion controller"]
async fn scheme_continuation_service() {
    let url = std::env::var("PARROT_TEST_SCHEME_PG_URL").unwrap();
    serve_store(
        &url,
        DurableNamespace::new("scheme-consumer", "runtime-a", "tenant-a", ""),
    )
    .await;
}

async fn serve_store(url: &str, ns: DurableNamespace) {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(url)
        .await
        .unwrap();
    let store = PostgresAtomicDurableStore::new(pool, ns.clone());
    store.migrate().await.unwrap();
    let service = StoreBackedDurableService::new(Arc::new(store), ns);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    println!("STORE_READY {}", listener.local_addr().unwrap());
    std::io::stdout().flush().unwrap();
    serve_tcp(listener, Arc::new(service)).await.unwrap();
}

async fn owner(db: &PostgresAtomicDurableStore) {
    db.migrate().await.unwrap();
    let run = db.acquire_run_lease(RUN, OWNER, LONG).await.unwrap();
    assert_eq!(run.fencing_token, 1);
    db.save(checkpoint(RUN, 1, 1)).await.unwrap();
    let idem = db.claim_lease("job").await.unwrap().unwrap();
    db.schedule(TimerRecord {
        run_id: RUN.into(),
        timer_id: "alarm".into(),
        due_unix_ms: 1,
    })
    .await
    .unwrap();
    println!("OWNER_LIVE");
    std::io::stdout().flush().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while db.get("contested").await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no live challenger");
    let run = db.renew(&run.key, OWNER, 1, u64::MAX, 1500).await.unwrap();
    let idem = db.renew_lease(&idem, 1500).await.unwrap();
    let timer = db
        .claim_due(1, OWNER.into(), 1500)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(timer.fencing_token, 1);
    println!(
        "CLAIMS {}",
        serde_json::to_string(&(run, idem, timer)).unwrap()
    );
    std::io::stdout().flush().unwrap();
    // Die with live claims. The controller waits for this exact exit status.
    std::process::exit(71);
}

async fn challenge(db: &PostgresAtomicDurableStore) {
    assert_eq!(db.load(RUN).await.unwrap(), Some(checkpoint(RUN, 1, 1)));
    assert!(matches!(
        db.acquire_run_lease(RUN, OWNER, LONG).await,
        Err(DurableError::Conflict)
    ));
    assert!(db.claim_lease("job").await.unwrap().is_none());
    assert!(matches!(
        db.save(checkpoint(RUN, 2, 2)).await,
        Err(DurableError::Fenced)
    ));
    db.put("contested".into(), run_result()).await.unwrap();
}

async fn takeover(db: &PostgresAtomicDurableStore, (run, idem, timer): Claims) {
    let expiry = run
        .expires_unix_ms
        .max(idem.expires_unix_ms)
        .max(timer.expires_unix_ms);
    wait_for_expiry(db, expiry).await;
    let fresh = db.acquire_run_lease(RUN, OWNER, LONG).await.unwrap();
    assert_eq!(fresh.fencing_token, 2);
    let job = db.claim_lease("job").await.unwrap().unwrap();
    assert_ne!(job.token, idem.token);
    let alarms = db.claim_due(1, OWNER.into(), LONG).await.unwrap();
    assert_eq!(alarms.len(), 1);
    assert_ne!(alarms[0].claim_id, timer.claim_id);
    assert_eq!(alarms[0].fencing_token, 2);
    db.commit(leased_commit(2)).await.unwrap();
    db.put_lease(&job, run_result()).await.unwrap();
    // Leave the replacement timer live for a stale ack from the old host.
    println!(
        "REPLACEMENTS {}",
        serde_json::to_string(&(fresh, &alarms[0])).unwrap()
    );
}

async fn stale(db: &PostgresAtomicDurableStore, (run, idem, timer): Claims) {
    assert!(matches!(
        db.release_fenced(&run).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        db.renew(&run.key, OWNER, 1, 0, LONG).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        db.compare_and_set(RUN, 2, checkpoint(RUN, 2, 1)).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        db.put_lease(&idem, run_result()).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        TimerStore::ack(db, &timer).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        TimerStore::nack(db, &timer, 0).await,
        Err(DurableError::Fenced)
    ));
    verify(db).await;
}

async fn verify(db: &PostgresAtomicDurableStore) {
    assert_eq!(db.load(RUN).await.unwrap(), Some(checkpoint(RUN, 2, 2)));
    assert_eq!(db.get("job").await.unwrap(), Some(run_result()));
    assert_eq!(db.read(RUN).await.unwrap(), leased_commit(2).events);
    assert_eq!(
        db.pending("tenant-a", 10).await.unwrap(),
        leased_commit(2).effects
    );
}

#[tokio::test]
#[ignore = "requires the isolated two-host PostgreSQL controller"]
async fn two_host_lease_handoff() {
    let app = std::env::var("PARROT_TEST_HANDOFF_APP").unwrap();
    assert!(app.starts_with("parrot-handoff-"));
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let db = PostgresAtomicDurableStore::new(
        pool,
        DurableNamespace::new(app, "runtime", "tenant-a", RUN),
    );
    let mut input = String::new();
    let role = std::env::var("PARROT_TEST_HANDOFF_ROLE").unwrap();
    if matches!(role.as_str(), "takeover" | "stale" | "verify") {
        std::io::stdin().read_line(&mut input).unwrap();
    }
    match role.as_str() {
        "owner" => owner(&db).await,
        "challenge" => challenge(&db).await,
        "takeover" => takeover(&db, serde_json::from_str(&input).unwrap()).await,
        "stale" => stale(&db, serde_json::from_str(&input).unwrap()).await,
        "verify" => {
            let (lease, timer): (Lease, TimerClaim) = serde_json::from_str(&input).unwrap();
            TimerStore::ack(&db, &timer).await.unwrap();
            assert!(db
                .claim_due(1, OWNER.into(), LONG)
                .await
                .unwrap()
                .is_empty());
            db.release_fenced(&lease).await.unwrap();
            verify(&db).await;
        }
        _ => panic!("unexpected role"),
    }
}
