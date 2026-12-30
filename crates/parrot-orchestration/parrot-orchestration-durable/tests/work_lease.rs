use parrot_orchestration_durable::FileLeaseStore;
use parrot_orchestration_runtime::{DurableError, LeaseStore, MemoryLeaseStore};

const TTL: u64 = 30_000;

#[test]
fn work_lease_rejects_exhausted_or_invalid_history() {
    use parrot_orchestration_runtime::Lease;
    for (key, token) in [("job", 0), ("other", 1), ("job", u64::MAX)] {
        let row = Lease {
            key: key.into(),
            owner: "a".into(),
            expires_unix_ms: 0,
            fencing_token: token,
        };
        assert!(matches!(
            Lease::issue("job".into(), "b".into(), TTL, Some(&row)),
            Err(DurableError::Fenced)
        ));
    }
}

async fn check_exclusion(store: &dyn LeaseStore) {
    let a = store
        .acquire("job".into(), "worker".into(), 0, TTL)
        .await
        .unwrap();
    for (owner, clock) in [("worker", 0), ("other", u64::MAX)] {
        assert!(
            matches!(
                store.acquire("job".into(), owner.into(), clock, TTL).await,
                Err(DurableError::Conflict)
            ),
            "live lease displaced by {owner}"
        );
    }
    assert!(matches!(
        store.release("job", "worker").await,
        Err(DurableError::Fenced)
    ));
    let renewed = store
        .renew("job", "worker", a.fencing_token, u64::MAX, TTL)
        .await
        .unwrap();
    assert!(renewed.expires_unix_ms < u64::MAX);
    assert!(renewed.expires_unix_ms >= a.expires_unix_ms);
    assert_eq!(renewed.fencing_token, a.fencing_token);
}

async fn check_grants(store: &dyn LeaseStore) {
    for (key, owner, ttl) in [
        ("job", "worker", 0),
        ("job", "worker", u64::MAX),
        ("job", " ", TTL),
        ("", "worker", TTL),
    ] {
        assert!(store
            .acquire(key.into(), owner.into(), 0, ttl)
            .await
            .is_err());
    }
    let grant = store
        .acquire("job".into(), "worker".into(), 0, TTL)
        .await
        .unwrap();
    assert_eq!(grant.fencing_token, 1);
    for ttl in [0, u64::MAX] {
        assert!(store
            .renew("job", "worker", grant.fencing_token, 0, ttl)
            .await
            .is_err());
    }
    store.release_fenced(&grant).await.unwrap();
}

async fn check_handoff(first: &dyn LeaseStore, second: &dyn LeaseStore) {
    let old = first
        .acquire("job".into(), "worker".into(), 0, TTL)
        .await
        .unwrap();
    first.release_fenced(&old).await.unwrap();
    assert!(matches!(
        first.release_fenced(&old).await,
        Err(DurableError::Fenced)
    ));
    let current = second
        .acquire("job".into(), "worker".into(), 0, TTL)
        .await
        .unwrap();
    assert!(current.fencing_token > old.fencing_token);
    assert!(matches!(
        first.release("job", "worker").await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        first.release_fenced(&old).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        first
            .renew("job", "worker", old.fencing_token, 0, TTL)
            .await,
        Err(DurableError::Fenced)
    ));
    second
        .renew("job", "worker", current.fencing_token, 0, TTL)
        .await
        .unwrap();
    second.release_fenced(&current).await.unwrap();
}

#[tokio::test]
async fn work_lease_memory_exclusion() {
    check_exclusion(&MemoryLeaseStore::default()).await;
}

#[tokio::test]
async fn work_lease_file_exclusion() {
    let dir = tempfile::tempdir().unwrap();
    check_exclusion(&FileLeaseStore::new(dir.path())).await;
}

#[tokio::test]
async fn work_lease_valid_grants_only() {
    check_grants(&MemoryLeaseStore::default()).await;
    let dir = tempfile::tempdir().unwrap();
    check_grants(&FileLeaseStore::new(dir.path())).await;
}

#[tokio::test]
async fn work_lease_file_reopen_fences_old_owner() {
    let dir = tempfile::tempdir().unwrap();
    check_handoff(
        &FileLeaseStore::new(dir.path()),
        &FileLeaseStore::new(dir.path()),
    )
    .await;
}

#[tokio::test]
async fn work_lease_memory_fences_old_owner() {
    let store = MemoryLeaseStore::default();
    check_handoff(&store, &store.clone()).await;
}
