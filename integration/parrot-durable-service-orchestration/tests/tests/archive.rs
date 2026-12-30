use super::*;
use parrot_decision_runtime::{
    audit_archive::{ArchiveScope, DecisionAuditArchiver, PostgresArchiveStore, ARCHIVE_SCHEMA},
    DecisionAuditError, DecisionAuditSink, EventStoreDecisionAuditSink,
    HmacSha256DecisionAuditSigner,
};
use sqlx::PgPool;

async fn database() -> PgPool {
    PgPool::connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap()
}

fn archive(endpoint: &str, pool: &PgPool, consumer: &str) -> DecisionAuditArchiver {
    let key = Arc::new(HmacSha256DecisionAuditSigner::new("fixture", b"archive fixture").unwrap());
    DecisionAuditArchiver::new(
        ArchiveScope {
            source: format!("{APP}/{RUNTIME}"),
            tenant: TENANT.into(),
            consumer: consumer.into(),
        },
        audit_client(endpoint),
        Arc::new(PostgresArchiveStore::new(pool.clone())),
        key.clone(),
        key,
        4_102_444_800_000,
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn receipt_survives_lost_commit_ack_service_restart_and_later_pages() {
    let pool = database().await;
    sqlx::raw_sql(ARCHIVE_SCHEMA).execute(&pool).await.unwrap();
    let consumer: String = sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let (mut child, endpoint) = spawn_for_run(&root, "").await;
    let source = audit_client(&endpoint);
    source.append(event("other")).await.unwrap();
    EventStoreDecisionAuditSink::new(source.clone(), RUN, None, None)
        .append(audit_record())
        .await
        .unwrap();
    let worker = archive(&endpoint, &pool, &consumer);
    let subscription = worker.subscription(source);
    let start = subscription.snapshot(RUN).await.unwrap();
    let first = worker.archive_page(RUN, &start, 8).await.unwrap().unwrap();
    assert_eq!(first.end.offset, 2);
    assert_eq!(first.manifest.as_ref().unwrap().record_count, 1);
    assert_eq!(subscription.confirmed(RUN, &start).await.unwrap(), None);
    let (proxy, lost) = lose_commit_ack(endpoint.clone(), 2).await;
    let result = worker
        .subscription(audit_client(&proxy))
        .acknowledge(&first)
        .await;
    let request = tokio::time::timeout(Duration::from_secs(5), lost)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(DecisionAuditError::Unknown { operation_id, .. }) if operation_id == request)
    );
    stop(&mut child).await;
    pool.close().await;

    let pool = database().await;
    let (mut child, endpoint) = spawn_for_run(&root, "").await;
    let source = audit_client(&endpoint);
    let mut next = audit_record();
    next.logical_time += 1;
    EventStoreDecisionAuditSink::new(source.clone(), RUN, None, None)
        .append(next.clone())
        .await
        .unwrap();
    let worker = archive(&endpoint, &pool, &consumer);
    let subscription = worker.subscription(source);
    assert_eq!(
        subscription.confirmed(RUN, &start).await.unwrap().as_ref(),
        Some(&first)
    );
    let second_start = subscription.snapshot(RUN).await.unwrap();
    assert_eq!(second_start.position.as_ref(), Some(&first.end));
    assert!(subscription.acknowledge(&first).await.is_err());
    let second = worker
        .archive_page(RUN, &second_start, 8)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.end.offset, 3);
    assert_eq!(worker.load(&second).await.unwrap()[0].record, next);
    let peer = worker.subscription(audit_client(&endpoint));
    let (a, b) = tokio::join!(peer.acknowledge(&second), subscription.acknowledge(&second));
    assert_ne!(a.is_ok(), b.is_ok());
    stop(&mut child).await;

    let (mut child, endpoint) = spawn_for_run(&root, "").await;
    let worker = archive(&endpoint, &pool, &consumer);
    let subscription = worker.subscription(audit_client(&endpoint));
    let end = subscription.snapshot(RUN).await.unwrap();
    assert_eq!(end.position.as_ref(), Some(&second.end));
    assert_eq!(
        subscription.confirmed(RUN, &start).await.unwrap().as_ref(),
        Some(&first)
    );
    assert_eq!(
        subscription
            .confirmed(RUN, &second_start)
            .await
            .unwrap()
            .as_ref(),
        Some(&second)
    );
    assert!(worker.archive_page(RUN, &end, 8).await.unwrap().is_none());
    let entries: i64 = sqlx::query_scalar(
        "select count(*) from decision_audit_archive_v1 where operation_id in ($1, $2)",
    )
    .bind(first.operation_id)
    .bind(second.operation_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(entries, 2);
    stop(&mut child).await;
}
