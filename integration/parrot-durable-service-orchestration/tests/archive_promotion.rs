//! Driven by tools/orchestration_archive_failover.py on isolated clusters.
use parrot_decision_core::DecisionAuditRecord;
use parrot_decision_runtime::{
    audit_archive::{
        ArchiveReceipt, ArchiveScope, DecisionAuditArchiver, PostgresArchiveStore, ARCHIVE_SCHEMA,
    },
    DecisionAuditCursorSnapshot, DecisionAuditError, DecisionAuditSink,
    EventStoreDecisionAuditSink, HmacSha256DecisionAuditSigner,
};
use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
use parrot_orchestration_runtime::DurableNamespace;
use sqlx::PgPool;
use std::{
    env,
    io::{self, Write},
    sync::Arc,
};

const RUN: &str = "source";

fn record(time: u64) -> DecisionAuditRecord {
    DecisionAuditRecord {
        tenant_id: "tenant".into(),
        trace_id: format!("trace-{time}"),
        policy_id: "risk".into(),
        policy_version: "1".into(),
        policy_digest: "version".into(),
        input_digest: "input".into(),
        output_digest: "output".into(),
        snapshot_digest: None,
        redacted_fields: vec![],
        logical_time: time,
    }
}

#[tokio::test]
#[ignore = "requires the synchronous standby controller"]
async fn archive_promotion() {
    let phase = env::var("PARROT_TEST_ARCHIVE_PHASE").unwrap();
    assert!(matches!(phase.as_str(), "archive" | "ack"));
    let pool = PgPool::connect(&env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Arc::new(PostgresAtomicDurableStore::new(
        pool.clone(),
        DurableNamespace::new("archive", "runtime", "tenant", ""),
    ));
    let signer =
        Arc::new(HmacSha256DecisionAuditSigner::new("fixture", b"archive-fixture").unwrap());
    let worker = DecisionAuditArchiver::new(
        ArchiveScope {
            source: "archive/runtime".into(),
            tenant: "tenant".into(),
            consumer: "replica".into(),
        },
        store.clone(),
        Arc::new(PostgresArchiveStore::new(pool.clone())),
        signer.clone(),
        signer,
        4_102_444_800_000,
    )
    .unwrap();
    let sub = worker.subscription(store.clone());
    let sink = EventStoreDecisionAuditSink::new(store.clone(), RUN, None, None);
    match env::var("PARROT_TEST_ARCHIVE_ROLE").unwrap().as_str() {
        "owner" => {
            store.migrate().await.unwrap();
            sqlx::raw_sql(ARCHIVE_SCHEMA).execute(&pool).await.unwrap();
            sink.append(record(1)).await.unwrap();
            let start = sub.snapshot(RUN).await.unwrap();
            let staged = if phase == "ack" {
                worker.archive_page(RUN, &start, 8).await.unwrap()
            } else {
                None
            };
            let key = worker.operation_id(RUN, &start).unwrap();
            println!(
                "ARCHIVE_READY {}",
                serde_json::to_string(&(&start, &staged)).unwrap()
            );
            io::stdout().flush().unwrap();
            let mut command = String::new();
            io::stdin().read_line(&mut command).unwrap();
            assert_eq!(command.trim(), "post");
            let result = match staged {
                Some(receipt) => sub.acknowledge(&receipt).await,
                None => worker.archive_page(RUN, &start, 8).await.map(|_| ()),
            };
            let Err(DecisionAuditError::Unknown { operation_id, .. }) = result else {
                panic!("expected uncertain {phase} COMMIT, got {result:?}");
            };
            assert!(!operation_id.is_empty());
            if phase == "archive" {
                assert_eq!(operation_id, key);
            }
            println!("ARCHIVE_UNKNOWN {phase}");
        }
        "recover" => {
            let (start, staged): (DecisionAuditCursorSnapshot, Option<ArchiveReceipt>) =
                serde_json::from_reader(io::stdin()).unwrap();
            let retained = match env::var("PARROT_TEST_ARCHIVE_MODE").unwrap().as_str() {
                "retained" => true,
                "absent" => false,
                _ => panic!("invalid archive recovery mode"),
            };
            assert_eq!(staged.is_some(), phase == "ack");
            let found = worker.reconcile(RUN, &start).await.unwrap();
            let confirmed = sub.confirmed(RUN, &start).await.unwrap();
            assert_eq!(found.is_some(), retained || phase == "ack");
            assert_eq!(confirmed.is_some(), retained && phase == "ack");
            if staged.is_some() {
                assert_eq!(found, staged);
            }
            if confirmed.is_some() {
                assert_eq!(confirmed, found);
            }
            if confirmed.is_none() {
                assert_eq!(sub.snapshot(RUN).await.unwrap(), start);
            }
            println!(
                "ARCHIVE_OBSERVED {} {}",
                found.is_some(),
                confirmed.is_some()
            );
            io::stdout().flush().unwrap();
            // The controller has fenced the old primary before allowing this process.
            let first = match found {
                Some(receipt) => receipt,
                None => worker.archive_page(RUN, &start, 8).await.unwrap().unwrap(),
            };
            assert_eq!(
                first.operation_id,
                worker.operation_id(RUN, &start).unwrap()
            );
            assert_eq!(first.end.offset, 1);
            assert_eq!(worker.load(&first).await.unwrap()[0].record, record(1));
            if confirmed.is_none() {
                sub.acknowledge(&first).await.unwrap();
            }
            assert!(sub.acknowledge(&first).await.is_err());
            sink.append(record(2)).await.unwrap();
            let next = sub.snapshot(RUN).await.unwrap();
            assert_eq!(next.position.as_ref(), Some(&first.end));
            let second = worker.archive_page(RUN, &next, 8).await.unwrap().unwrap();
            assert_eq!(second.end.offset, 2);
            assert_eq!(worker.load(&second).await.unwrap()[0].record, record(2));
            sub.acknowledge(&second).await.unwrap();
            assert_eq!(sub.confirmed(RUN, &start).await.unwrap(), Some(first));
            assert_eq!(sub.confirmed(RUN, &next).await.unwrap(), Some(second));
            let end = sub.snapshot(RUN).await.unwrap();
            assert!(worker.archive_page(RUN, &end, 8).await.unwrap().is_none());
            println!("ARCHIVE_RECOVERED 2");
        }
        _ => panic!("invalid archive role"),
    }
}
