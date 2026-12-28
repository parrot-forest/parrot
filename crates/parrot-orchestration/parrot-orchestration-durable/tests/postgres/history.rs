use super::*;
#[cfg(unix)]
#[path = "retention.rs"]
mod retention;
use sha2::{Digest, Sha256};

const TENANT: &str = "tenant-a";
const RUN: &str = "run-1";

#[tokio::test]
async fn number_history_survives_jsonb_normalization() {
    let Some(db) = store().await else { return };
    authorize(&db, TENANT).await;
    let mut owner = (*supervisor(&db, TENANT, "numbers", Arc::new(ReplaceNode)).await).clone();
    let value = OrchestrationValue::List(vec![
        OrchestrationValue::Number(-0.0),
        OrchestrationValue::Number(2.2250738585072014e-308),
        OrchestrationValue::Number(0.12345678901234568),
    ]);
    let status = owner
        .start(
            RUN,
            value.clone(),
            BudgetSnapshot::new(10, 30000),
            RunContextOverrides {
                tenant_id: TENANT.into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &CancellationHandle::new(),
        )
        .await;
    assert!(matches!(status, RecoveryStatus::Completed(_)), "{status:?}");
    let cp = db.load(RUN).await.unwrap().unwrap();
    assert_eq!(cp.output, Some(value));
    expire(&db).await;
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 1);
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
}

async fn run() -> Option<(
    PostgresAtomicDurableStore,
    PostgresRunSupervisor,
    RunCheckpoint,
)> {
    let db = store().await?;
    authorize(&db, TENANT).await;
    let owner = supervisor(&db, TENANT, "archive", Arc::new(ReplaceNode)).await;
    let status = start(owner.clone(), TENANT, RUN, 1).await;
    assert!(matches!(status, RecoveryStatus::Completed(_)), "{status:?}");
    let cp = db.load(RUN).await.unwrap().unwrap();
    let raw: serde_json::Value = sqlx::query_scalar(
        "select checkpoint->'events' from orchestration_runs where application_id=$1",
    )
    .bind(&db.namespace().application_id)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(raw["cursor_v1"], cp.events.len());
    assert!(!cp.events.is_empty());
    Some((db, (*owner).clone(), cp))
}

async fn change(db: &PostgresAtomicDurableStore, sql: &str) {
    let count = sqlx::query(sql)
        .bind(&db.namespace().application_id)
        .execute(db.pool())
        .await
        .unwrap()
        .rows_affected();
    assert!(count > 0);
}

async fn expire(db: &PostgresAtomicDurableStore) {
    change(
        db,
        "update orchestration_runs set updated_at=now()-interval '8 days' where application_id=$1",
    )
    .await;
}

#[tokio::test]
async fn retention_and_cas_protect_completed_histories() {
    let Some((db, mut owner, cp)) = run().await else {
        return;
    };
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 0);
    expire(&db).await;
    let report = owner.archive_completed_page().await.unwrap();
    assert_eq!((report.runs, report.events), (1, cp.events.len() as u64));
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 0);
    assert!(db.save(cp.clone()).await.is_err());
    assert!(db
        .compare_and_set(RUN, cp.checkpoint_version, cp.clone())
        .await
        .is_err());
    assert!(db.append(event(RUN, "late")).await.is_err());
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
    assert_eq!(db.read_events(RUN).await.unwrap(), cp.events);
}

#[tokio::test]
async fn rejects_revoked_or_wrong_scope_and_unresolved_approval() {
    let Some((db, mut owner, _)) = run().await else {
        return;
    };
    expire(&db).await;
    assert_eq!(
        owner
            .clone()
            .for_run("other")
            .unwrap()
            .archive_completed_page()
            .await
            .unwrap()
            .runs,
        0
    );
    authorize(&db, "other").await;
    let other = supervisor(&db, "other", "foreign", Arc::new(ReplaceNode)).await;
    assert_eq!(
        (*other)
            .clone()
            .archive_completed_page()
            .await
            .unwrap()
            .runs,
        0
    );
    change(&db,"insert into orchestration_workflow_records select application_id,runtime_id,tenant_id,run_id,
        'approval','ticket',1,'','' from orchestration_runs where application_id=$1").await;
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 0);
    change(
        &db,
        "delete from orchestration_workflow_records where application_id=$1",
    )
    .await;
    PostgresCapabilityAuthority::new(db.pool().clone())
        .publish(&scope(&db, TENANT), 1, None)
        .await
        .unwrap();
    assert!(owner.archive_completed_page().await.is_err());
}

async fn synthetic(db: &PostgresAtomicDurableStore) -> Vec<OrchestrationEvent> {
    synthetic_with(db, false).await
}

async fn synthetic_with(
    db: &PostgresAtomicDurableStore,
    protected: bool,
) -> Vec<OrchestrationEvent> {
    let mut events: Vec<_> = (0..257).map(|i| event(RUN, &format!("id-{i}"))).collect();
    if protected {
        events[0].kind = EventKind::NodeUnknown;
        events[128].kind = EventKind::DecisionEvaluated;
    }
    let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&events).unwrap()).into();
    let app = &db.namespace().application_id;
    change(
        db,
        "delete from orchestration_events where application_id=$1",
    )
    .await;
    sqlx::query("insert into orchestration_events select $1,'runtime','tenant-a','run-1',n-1,e->>'event_id',e
        from jsonb_array_elements($2) with ordinality as items(e,n)")
        .bind(app).bind(serde_json::to_value(&events).unwrap()).execute(db.pool()).await.unwrap();
    sqlx::query("update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{events}',$2) where application_id=$1")
        .bind(app).bind(serde_json::json!({"cursor_v1":events.len(),"sha256":digest})).execute(db.pool()).await.unwrap();
    expire(db).await;
    events
}

#[tokio::test]
async fn concurrent_archive_preserves_cross_segment_cursor_and_detects_corruption() {
    let Some((db, mut owner, _)) = run().await else {
        return;
    };
    let events = synthetic(&db).await;
    let mut second = owner.clone();
    let (a, b) = tokio::join!(
        owner.archive_completed_page(),
        second.archive_completed_page()
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(
        (
            a.runs + b.runs,
            a.events + b.events,
            a.segments + b.segments
        ),
        (1, 257, 3)
    );
    assert_eq!(db.load(RUN).await.unwrap().unwrap().events, events);
    let cursor = EventCursor {
        run_id: RUN.into(),
        offset: 127,
    };
    let page = db.read_from(RUN, Some(&cursor), 129).await.unwrap();
    assert_eq!(page.events, &events[127..256]);
    assert_eq!(page.next.unwrap().offset, 256);
    assert_eq!(
        db.read_from(RUN, Some(&cursor), 0).await.unwrap().next,
        Some(cursor)
    );
    change(&db,"update orchestration_event_segments set body='broken' where application_id=$1 and start_sequence=128").await;
    assert!(db.load(RUN).await.is_err());
    assert!(db.read_events(RUN).await.is_err());
    assert_eq!(
        db.read_from(RUN, None, 128).await.unwrap().events,
        &events[..128]
    );
    change(
        &db,
        "delete from orchestration_event_segments where application_id=$1",
    )
    .await;
    assert!(db.read_from(RUN, None, 1).await.is_err());
}

#[tokio::test]
async fn late_digest_failure_rolls_back_prior_segments() {
    let Some((db, mut owner, _)) = run().await else {
        return;
    };
    synthetic(&db).await;
    change(&db,"update orchestration_events set event=jsonb_set(event,'{payload}','null') where application_id=$1 and sequence=256").await;
    assert!(owner.archive_completed_page().await.is_err());
    let counts:(i64,i64)=sqlx::query_as("select (select count(*) from orchestration_event_segments where application_id=$1),
        (select count(*) from orchestration_events where application_id=$1 and event ? 'segment_v1')")
        .bind(&db.namespace().application_id).fetch_one(db.pool()).await.unwrap();
    assert_eq!(counts, (0, 0));
    assert!(db.load(RUN).await.is_err());
}

#[tokio::test]
async fn service_reclaims_only_idle_completed_runs() {
    let Some((db, mut owner, cp)) = run().await else {
        return;
    };
    expire(&db).await;
    change(&db,"update orchestration_leases set expires_unix_ms=9223372036854775807 where application_id=$1").await;
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 0);
    change(
        &db,
        "update orchestration_leases set expires_unix_ms=0 where application_id=$1",
    )
    .await;
    change(&db,"update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{status}','{\"Unknown\":{}}') where application_id=$1").await;
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 0);
    change(&db,"update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{status}','\"Completed\"') where application_id=$1").await;
    let (send, mut recv) = tokio::sync::mpsc::channel(1);
    let stop = CancellationHandle::new();
    let wait = async {
        loop {
            if let Ok(report) = recv.try_recv() {
                panic!("unexpected service report {report:?}");
            }
            let n: i64 = sqlx::query_scalar(
                "select count(*) from orchestration_event_segments where application_id=$1",
            )
            .bind(&db.namespace().application_id)
            .fetch_one(db.pool())
            .await
            .unwrap();
            if n > 0 {
                stop.cancel();
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(owner.serve(&stop, send), wait)
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
}
