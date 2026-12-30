use super::pool;
use async_trait::async_trait;
use parrot_decision_core::DecisionAuditRecord;
use parrot_decision_runtime::{
    audit_archive::{
        ArchiveObject, ArchiveScope, ArchiveStore, DecisionAuditArchiver, PostgresArchiveStore,
        ARCHIVE_SCHEMA,
    },
    DecisionAuditCursorStore, DecisionAuditError as Error, DecisionAuditSink,
    EventStoreDecisionAuditSink, HmacSha256DecisionAuditSigner, MemoryDecisionAuditCursorStore,
};
use parrot_orchestration_runtime::MemoryEventStore;
use sqlx::PgPool;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const RUN: &str = "run";
const RETAIN: u64 = 4102444800000;

async fn db() -> (PgPool, String) {
    let pool = pool().await;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(5490091)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(ARCHIVE_SCHEMA)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let tenant = sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    (pool, tenant)
}

fn archiver(
    tenant: &str,
    source: Arc<MemoryEventStore>,
    store: Arc<dyn ArchiveStore>,
) -> DecisionAuditArchiver {
    let signer =
        Arc::new(HmacSha256DecisionAuditSigner::new("fixture", b"archive-test-key").unwrap());
    DecisionAuditArchiver::new(
        ArchiveScope {
            source: "app/runtime".into(),
            tenant: tenant.into(),
            consumer: "audit".into(),
        },
        source,
        store,
        signer.clone(),
        signer,
        RETAIN,
    )
    .unwrap()
}

async fn append(tenant: &str, source: &Arc<MemoryEventStore>, n: u64) {
    EventStoreDecisionAuditSink::new(source.clone(), RUN, None, None)
        .append(DecisionAuditRecord {
            tenant_id: tenant.into(),
            trace_id: format!("trace-{n}"),
            policy_id: "risk".into(),
            policy_version: "v1".into(),
            policy_digest: "policy".into(),
            input_digest: "input".into(),
            output_digest: "output".into(),
            snapshot_digest: None,
            redacted_fields: vec!["phone".into()],
            logical_time: n,
        })
        .await
        .unwrap();
}

struct LoseCommitAck {
    db: PostgresArchiveStore,
    calls: AtomicUsize,
}

#[async_trait]
impl ArchiveStore for LoseCommitAck {
    async fn create_if_absent(&self, key: &str, bytes: &[u8], until: u64) -> Result<(), Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.db.create_if_absent(key, bytes, until).await?;
        Err(Error::Unknown {
            operation_id: key.into(),
            reason: "lost commit reply".into(),
        })
    }

    async fn read(&self, key: &str) -> Result<Option<ArchiveObject>, Error> {
        self.db.read(key).await
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn lost_ack_reopens_original_range_after_source_growth() {
    let (db, tenant) = db().await;
    let source = Arc::new(MemoryEventStore::default());
    append(&tenant, &source, 1).await;
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let faulty = Arc::new(LoseCommitAck {
        db: PostgresArchiveStore::new(db.clone()),
        calls: AtomicUsize::new(0),
    });
    let writer = archiver(&tenant, source.clone(), faulty.clone());
    let key = writer.operation_id(RUN, &start).unwrap();
    assert!(
        matches!(writer.archive_page(RUN, &start, 10).await, Err(Error::Unknown { operation_id, .. }) if operation_id == key)
    );
    assert_eq!(cursors.load_snapshot(RUN).await.unwrap(), start);
    append(&tenant, &source, 2).await;
    let original = writer.reconcile(RUN, &start).await.unwrap().unwrap();
    assert_eq!(
        writer.archive_page(RUN, &start, 20).await.unwrap(),
        Some(original.clone())
    );
    assert_eq!(faulty.calls.load(Ordering::SeqCst), 1);
    drop(writer);
    db.close().await;

    let recovered = archiver(
        &tenant,
        source,
        Arc::new(PostgresArchiveStore::new(pool().await)),
    );
    let receipt = recovered.reconcile(RUN, &start).await.unwrap().unwrap();
    assert_eq!(receipt, original);
    assert_eq!(receipt.end.offset, 1);
    assert_eq!(receipt.manifest.as_ref().unwrap().record_count, 1);
    recovered.acknowledge(&receipt, &cursors).await.unwrap();
    assert!(recovered.acknowledge(&receipt, &cursors).await.is_err());
    let next = cursors.load_snapshot(RUN).await.unwrap();
    let second = recovered
        .archive_page(RUN, &next, 10)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(receipt.operation_id, second.operation_id);
    assert_eq!(second.end.offset, 2);
    assert_eq!(
        recovered.load(&second).await.unwrap()[0]
            .record
            .logical_time,
        2
    );
    recovered.acknowledge(&second, &cursors).await.unwrap();
    let end = cursors.load_snapshot(RUN).await.unwrap();
    assert!(recovered
        .archive_page(RUN, &end, 10)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn concurrent_submissions_cannot_replace_version_or_shorten_retention() {
    let (db, tenant) = db().await;
    let store = PostgresArchiveStore::new(db.clone());
    let other = PostgresArchiveStore::new(pool().await);
    let source = Arc::new(MemoryEventStore::default());
    append(&tenant, &source, 1).await;
    append(&tenant, &source, 2).await;
    let a = archiver(&tenant, source.clone(), Arc::new(store.clone()));
    let b = archiver(&tenant, source, Arc::new(other));
    let cursors = MemoryDecisionAuditCursorStore::default();
    let start = cursors.load_snapshot(RUN).await.unwrap();
    let (one, two) = tokio::join!(
        a.archive_page(RUN, &start, 1),
        b.archive_page(RUN, &start, 2)
    );
    let receipt = one.unwrap().unwrap();
    assert_eq!(two.unwrap().unwrap(), receipt);
    let key = &receipt.operation_id;
    store
        .create_if_absent(key, b"different", RETAIN - 1)
        .await
        .unwrap();
    assert!(store
        .create_if_absent(key, b"different", RETAIN + 1)
        .await
        .is_err());
    for sql in [
        "update decision_audit_archive_v1 set retain_until_ms=1 where operation_id=$1",
        "delete from decision_audit_archive_v1 where operation_id=$1",
    ] {
        let error = sqlx::query(sql).bind(key).execute(&db).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
    }
    assert_eq!(a.reconcile(RUN, &start).await.unwrap().unwrap(), receipt);
    let (left, right) = tokio::join!(
        a.acknowledge(&receipt, &cursors),
        b.acknowledge(&receipt, &cursors)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    assert_eq!(cursors.load(RUN).await.unwrap(), Some(receipt.end));
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn database_rejects_expired_retention_without_creating_page() {
    let (db, tenant) = db().await;
    let store = PostgresArchiveStore::new(db);
    let source = Arc::new(MemoryEventStore::default());
    let archive = archiver(&tenant, source, Arc::new(store.clone()));
    let start = MemoryDecisionAuditCursorStore::default()
        .load_snapshot(RUN)
        .await
        .unwrap();
    let key = archive.operation_id(RUN, &start).unwrap();
    assert!(store.create_if_absent(&key, b"invalid", 1).await.is_err());
    assert!(store.read(&key).await.unwrap().is_none());
}
