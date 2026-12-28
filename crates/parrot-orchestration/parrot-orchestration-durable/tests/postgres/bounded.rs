use super::*;
use parrot_orchestration_core::WaitHandle;
use sha2::{Digest, Sha256};
const RUN: &str = "run-1";
const TENANT: &str = "tenant-a";
struct Wait;
#[async_trait::async_trait]
impl NodeExecutor for Wait {
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        Ok(NodeOutcome::Waiting(WaitHandle {
            key: "receipt".into(),
            reason: "waiting for payment".into(),
        }))
    }
}
struct Projection;
impl parrot_orchestration_runtime::OutboxProjection for Projection {
    fn project(
        &self,
        tenant: &str,
        e: &OrchestrationEvent,
    ) -> Result<Vec<OutboxRecord>, RuntimeError> {
        Ok(vec![OutboxRecord {
            outbox_id: e.event_id.clone(),
            operation_id: e.event_id.clone(),
            payload: OrchestrationValue::text("out"),
            attempts: 0,
            delivered: false,
            tenant_id: tenant.into(),
        }])
    }
}

async fn setup(
    size: usize,
) -> Option<(
    PostgresAtomicDurableStore,
    PostgresRunSupervisor,
    RunCheckpoint,
)> {
    let db = store().await?;
    authorize(&db, TENANT).await;
    let first = supervisor(&db, TENANT, "first", Arc::new(Wait)).await;
    let result = start(first, TENANT, RUN, 1).await;
    assert!(
        matches!(
            result,
            RecoveryStatus::Runtime(RuntimeError::Waiting { .. })
        ),
        "{result:?}"
    );
    let mut cp = db.load(RUN).await.unwrap().unwrap();
    let offset = cp.events.len();
    for i in 0..size {
        let mut e = event(RUN, &format!("older-{i}"));
        e.kind = EventKind::CommandSettled;
        cp.events.push(e);
    }
    let app = &db.namespace().application_id;
    sqlx::query("insert into orchestration_events select $1,'runtime','tenant-a','run-1',n-1+$3,e->>'event_id',e
        from jsonb_array_elements($2) with ordinality as items(e,n)")
        .bind(app).bind(serde_json::to_value(&cp.events[offset..]).unwrap()).bind(offset as i64)
        .execute(db.pool()).await.unwrap();
    let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&cp.events).unwrap()).into();
    sqlx::query("update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{events}',$2) where application_id=$1")
        .bind(app).bind(serde_json::json!({"cursor_v1":cp.events.len(),"sha256":digest})).execute(db.pool()).await.unwrap();
    let rt =
        runtime(&db, TENANT, Arc::new(Wait), true).with_outbox_projection(Arc::new(Projection));
    let second =
        PostgresRunSupervisor::production(db.pool().clone(), TENANT, rt, "second", config())
            .await
            .unwrap();
    Some((db, second, cp))
}
async fn resolve(owner: &PostgresRunSupervisor, cp: &RunCheckpoint) -> RecoveryStatus {
    owner
        .resolve(
            RUN,
            cp.checkpoint_version,
            "receipt".into(),
            OrchestrationValue::text("paid"),
            &CancellationHandle::new(),
        )
        .await
}

#[tokio::test]
async fn long_history_commits_only_the_suffix_and_preserves_public_reads() {
    let Some((db, owner, cp)) = setup(4097).await else {
        return;
    };
    assert!(owner.clone().with_recovery_window(0).is_err());
    assert!(owner.clone().with_recovery_window(129).is_err());
    let mut owner = owner.with_recovery_window(31).unwrap();
    let outcome = resolve(&owner, &cp).await;
    let RecoveryStatus::Completed(result) = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(result.output, OrchestrationValue::text("paid"));
    let saved = db.load(RUN).await.unwrap().unwrap();
    assert!(saved.events.starts_with(&cp.events));
    assert_eq!(result.events, &saved.events[cp.events.len()..]);
    assert!(result
        .events
        .iter()
        .any(|e| e.kind == EventKind::RunCompleted));
    let effects = OutboxStore::pending(&db, TENANT, 10000).await.unwrap();
    assert_eq!(effects.len(), result.events.len());
    assert!(effects
        .iter()
        .all(|o| result.events.iter().any(|e| e.event_id == o.outbox_id)));
    assert!(matches!(
        resolve(&owner, &cp).await,
        RecoveryStatus::Superseded
    ));
    let cursor = EventCursor {
        run_id: RUN.into(),
        offset: cp.events.len() - 1,
    };
    sqlx::query(
        "update orchestration_runs set updated_at=now()-interval '8 days' where application_id=$1",
    )
    .bind(&db.namespace().application_id)
    .execute(db.pool())
    .await
    .unwrap();
    assert_eq!(
        owner.archive_completed_page().await.unwrap().events,
        saved.events.len() as u64
    );
    assert_eq!(
        db.read_from(RUN, Some(&cursor), 2).await.unwrap().events,
        &saved.events[cursor.offset..cursor.offset + 2]
    );
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), saved);
}

#[tokio::test]
async fn corrupt_or_missing_history_stops_before_outbox() {
    for sql in [
        "update orchestration_events set event=jsonb_set(event,'{payload}','null') where application_id=$1 and event_id='older-0'",
        "delete from orchestration_events where application_id=$1 and event_id='older-129'",
        "delete from orchestration_events where application_id=$1 and event_id='older-256'",
    ]{
        let Some((db,owner,cp))=setup(257).await else{return;};
        let owner=owner.with_recovery_window(17).unwrap();
        assert_eq!(sqlx::query(sql).bind(&db.namespace().application_id).execute(db.pool()).await.unwrap().rows_affected(),1);
        let outcome=resolve(&owner,&cp).await;
        assert!(matches!(outcome,RecoveryStatus::Storage(DurableError::Conflict)),"{outcome:?}");
        assert!(OutboxStore::pending(&db,TENANT,1).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn reducer_retains_only_graph_evidence_with_one_event_pages() {
    use parrot_orchestration_runtime::RecoveryHistory;
    let Some((db, owner, mut cp)) = setup(257).await else {
        return;
    };
    let rt = runtime(&db, TENANT, Arc::new(Wait), true);
    let original = std::mem::take(&mut cp.events);
    let mut index = RecoveryHistory::new(&rt, &cp).unwrap();
    for e in original.iter().cloned() {
        index.push(e).unwrap();
    }
    index.finish(&mut cp, original.len()).unwrap();
    assert!(cp.events.len() <= 2);
    let owner = owner.with_recovery_window(1).unwrap();
    let result = resolve(&owner, &cp).await;
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
}
