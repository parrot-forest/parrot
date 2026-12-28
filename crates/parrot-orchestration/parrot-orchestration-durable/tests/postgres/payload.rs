use super::*;
use parrot_orchestration_durable::postgres::PayloadArchiveReport;

#[tokio::test]
async fn legacy_effect_migration_is_atomic_and_starts_a_fresh_clock() {
    let Some(mut c) = setup(2).await else { return };
    age_run(&c.db).await;
    let id = &c
        .cp
        .events
        .iter()
        .find(|e| e.kind == EventKind::RunCompleted)
        .unwrap()
        .event_id;
    let v = c.cp.checkpoint_version;
    change(&c.db,"update orchestration_outbox set delivered=outbox_id='notice-0',source_run_id=null,delivered_at=null where application_id=$1").await;
    assert!(c.owner.migrate_confirmed_effects(RUN, v, id).await.is_err());
    change(&c.db,"update orchestration_outbox set delivered=true,payload=jsonb_set(payload,'{value}',to_jsonb('different'::text))
        where application_id=$1 and outbox_id='notice-1'").await;
    assert!(c.owner.migrate_confirmed_effects(RUN, v, id).await.is_err());
    let untouched: i64 = sqlx::query_scalar(
        "select count(*) from orchestration_outbox where application_id=$1
        and source_run_id is null and delivered_at is null",
    )
    .bind(&c.db.namespace().application_id)
    .fetch_one(c.db.pool())
    .await
    .unwrap();
    assert_eq!(untouched, 2);
    change(&c.db,"update orchestration_outbox set payload=jsonb_set(payload,'{value}',to_jsonb('invoice-1'::text))
        where application_id=$1 and outbox_id='notice-1'").await;
    assert!(c
        .owner
        .migrate_confirmed_effects(RUN, v + 1, id)
        .await
        .is_err());
    assert!(c
        .owner
        .migrate_confirmed_effects(RUN, v, "other")
        .await
        .is_err());
    let (a, b) = tokio::join!(
        c.owner.migrate_confirmed_effects(RUN, v, id),
        c.owner.migrate_confirmed_effects(RUN, v, id)
    );
    assert_eq!(a.unwrap() + b.unwrap(), 2);
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport::default()
    );
    age_effects(&c.db).await;
    assert_eq!(
        c.owner.migrate_confirmed_effects(RUN, v, id).await.unwrap(),
        0
    );
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport {
            checkpoints: 1,
            effects: 2
        }
    );
    let db = reader(&c);
    for record in c.effects {
        db.enqueue(record).await.unwrap()
    }
    assert!(db.pending(TENANT, 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn old_outbox_store_cannot_replay_after_relocation() {
    let Some(mut c) = setup(1).await else { return };
    age_run(&c.db).await;
    OutboxStore::ack(&c.db, &c.effects[0].outbox_id)
        .await
        .unwrap();
    age_effects(&c.db).await;
    assert_eq!(c.owner.archive_payloads_page().await.unwrap().effects, 1);
    let stale = reader(&c);
    stale.enqueue(c.effects[0].clone()).await.unwrap();
    c.owner.restore_archived_run(RUN).await.unwrap();
    let dir = TempDir::new().unwrap();
    let archive = Arc::new(FileEventArchive::new("archive://replacement", dir.path()).unwrap());
    let mut moved = policy();
    moved.archive_uri = Some("archive://replacement".into());
    c.owner
        .revise_retention("move", 1, moved.clone(), archive.clone())
        .await
        .unwrap();
    c.owner.archive_completed_page().await.unwrap();
    assert_eq!(c.owner.archive_payloads_page().await.unwrap().effects, 1);
    assert!(stale.enqueue(c.effects[0].clone()).await.is_err());
    c.db.with_event_archive(moved, archive)
        .unwrap()
        .enqueue(c.effects[0].clone())
        .await
        .unwrap();
}
#[tokio::test]
async fn restore_rolls_back_on_missing_effect_and_preserves_delivery() {
    let Some(mut c) = setup(2).await else { return };
    age_run(&c.db).await;
    change(&c.db,"update orchestration_outbox set delivered=true,delivered_at=now()-interval '20 days' where application_id=$1").await;
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap().checkpoints,
        1
    );
    let path = c
        .dir
        .path()
        .read_dir()
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            let value: serde_json::Value =
                serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap();
            value["value"] == "invoice-1"
        })
        .unwrap();
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, b"damaged").unwrap();
    assert!(c.owner.restore_archived_run(RUN).await.is_err());
    assert_eq!(exported(&c.db).await, [0]);
    assert!(reader(&c).enqueue(c.effects[1].clone()).await.is_err());
    assert!(c.db.enqueue(c.effects[0].clone()).await.is_err());
    std::fs::write(path, bytes).unwrap();
    assert_eq!(c.owner.restore_archived_run(RUN).await.unwrap().runs, 1);
    assert_eq!(c.owner.restore_archived_run(RUN).await.unwrap().runs, 0);
    assert_eq!(c.db.load(RUN).await.unwrap().unwrap(), c.cp);
    assert!(exported(&c.db).await.is_empty());
    for record in c.effects {
        c.db.enqueue(record).await.unwrap()
    }
    assert!(c.db.pending(TENANT, 10).await.unwrap().is_empty());
    assert_eq!(c.owner.archive_completed_page().await.unwrap().runs, 1);
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap().checkpoints,
        1
    );
}
#[tokio::test]
async fn failed_readback_preserves_both_live_bodies_and_retry() {
    let Some(mut c) = setup(1).await else { return };
    age_run(&c.db).await;
    change(&c.db,"update orchestration_outbox set delivered=true,delivered_at=now()-interval '20 days' where application_id=$1").await;
    let mut bad = c
        .owner
        .clone()
        .with_event_retention(
            policy(),
            Arc::new(BadReadback(backend(&c.dir), AtomicUsize::new(0))),
        )
        .await
        .unwrap()
        .with_payload_retention()
        .unwrap();
    assert!(bad.archive_payloads_page().await.is_err());
    c.db.enqueue(c.effects[0].clone()).await.unwrap();
    assert_eq!(reader(&c).load(RUN).await.unwrap().unwrap(), c.cp);
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport {
            checkpoints: 1,
            effects: 1
        }
    );
}
#[tokio::test]
async fn unknown_age_and_pending_approval_never_expire() {
    let Some(mut c) = setup(1).await else { return };
    age_run(&c.db).await;
    change(
        &c.db,
        "update orchestration_outbox set delivered=true where application_id=$1",
    )
    .await;
    OutboxStore::ack(&c.db, &c.effects[0].outbox_id)
        .await
        .unwrap();
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport::default()
    );
    age_effects(&c.db).await;
    change(&c.db,"insert into orchestration_workflow_records select application_id,runtime_id,tenant_id,run_id,
        'approval','ticket',1,'','' from orchestration_runs where application_id=$1").await;
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport::default()
    );
    change(
        &c.db,
        "delete from orchestration_workflow_records where application_id=$1",
    )
    .await;
    change(&c.db,"update orchestration_events set event=jsonb_set(event,'{segment_v1}','128') where application_id=$1 and sequence=0").await;
    assert!(c.owner.archive_payloads_page().await.is_err());
    c.db.enqueue(c.effects[0].clone()).await.unwrap();
}
#[tokio::test]
async fn restore_rejects_extra_event_and_stale_checkpoint_version() {
    let Some(mut c) = setup(0).await else { return };
    age_run(&c.db).await;
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap().checkpoints,
        1
    );
    change(&c.db,"update orchestration_runs set checkpoint_version=checkpoint_version+1 where application_id=$1").await;
    assert!(c.owner.restore_archived_run(RUN).await.is_err());
    change(&c.db,"update orchestration_runs set checkpoint_version=checkpoint_version-1 where application_id=$1").await;
    change(&c.db,"insert into orchestration_events select application_id,runtime_id,tenant_id,run_id,9999,'extra',event
            from orchestration_events where application_id=$1 and sequence=0").await;
    assert!(c.owner.restore_archived_run(RUN).await.is_err());
    assert_eq!(exported(&c.db).await, [0]);
}

struct Project(usize);
impl parrot_orchestration_runtime::OutboxProjection for Project {
    fn project(
        &self,
        tenant: &str,
        e: &OrchestrationEvent,
    ) -> Result<Vec<OutboxRecord>, RuntimeError> {
        if e.kind != EventKind::RunCompleted {
            return Ok(vec![]);
        }
        Ok((0..self.0)
            .map(|i| OutboxRecord {
                outbox_id: format!("notice-{i}"),
                operation_id: format!("{}:notify:{i}", e.event_id),
                tenant_id: tenant.into(),
                attempts: 0,
                delivered: false,
                payload: OrchestrationValue::text(format!("invoice-{i}")),
            })
            .collect())
    }
}
struct Case {
    db: PostgresAtomicDurableStore,
    owner: PostgresRunSupervisor,
    cp: RunCheckpoint,
    dir: TempDir,
    effects: Vec<OutboxRecord>,
}
async fn setup(count: usize) -> Option<Case> {
    let db = store().await?;
    authorize(&db, TENANT).await;
    let rt = runtime(&db, TENANT, Arc::new(ReplaceNode), true)
        .with_outbox_projection(Arc::new(Project(count)));
    let mut owner =
        PostgresRunSupervisor::production(db.pool().clone(), TENANT, rt, "owner", config())
            .await
            .unwrap();
    let result = start(Arc::new(owner.clone()), TENANT, RUN, 1).await;
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    let cp = db.load(RUN).await.unwrap().unwrap();
    let effects = db.pending(TENANT, 200).await.unwrap();
    assert_eq!(effects.len(), count);
    assert!(owner.clone().with_payload_retention().is_err());
    let dir = TempDir::new().unwrap();
    owner = owner
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap();
    assert!(owner.archive_payloads_page().await.is_err());
    owner = owner.with_payload_retention().unwrap();
    expire(&db).await;
    assert_eq!(
        owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport::default()
    );
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 1);
    Some(Case {
        db,
        owner,
        cp,
        dir,
        effects,
    })
}
async fn age_run(db: &PostgresAtomicDurableStore) {
    change(
        db,
        "update orchestration_runs set updated_at=now()-interval '90 days' where application_id=$1",
    )
    .await;
}
async fn age_effects(db: &PostgresAtomicDurableStore) {
    change(db,"update orchestration_outbox set delivered_at=now()-interval '12 days' where application_id=$1 and delivered").await;
}
fn reader(c: &Case) -> PostgresAtomicDurableStore {
    c.db.clone()
        .with_event_archive(policy(), backend(&c.dir))
        .unwrap()
}
#[tokio::test]
async fn archived_bodies_reopen_and_replay_without_republishing() {
    let Some(mut c) = setup(2).await else { return };
    age_run(&c.db).await;
    OutboxStore::ack(&c.db, &c.effects[0].outbox_id)
        .await
        .unwrap();
    age_effects(&c.db).await;
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport::default()
    );
    OutboxStore::ack(&c.db, &c.effects[1].outbox_id)
        .await
        .unwrap();
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport {
            checkpoints: 0,
            effects: 1
        }
    );
    let db = reader(&c);
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), c.cp);
    age_effects(&c.db).await;
    OutboxStore::ack(&c.db, &c.effects[1].outbox_id)
        .await
        .unwrap();
    let mut rival = c.owner.clone();
    let (a, b) = tokio::join!(
        c.owner.archive_payloads_page(),
        rival.archive_payloads_page()
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(
        (a.checkpoints + b.checkpoints, a.effects + b.effects),
        (1, 1)
    );
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport::default()
    );
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), c.cp);
    assert_eq!(
        db.read_from(RUN, None, 100).await.unwrap().events,
        c.cp.events
    );
    assert!(c.db.load(RUN).await.is_err());
    assert!(c.db.enqueue(c.effects[0].clone()).await.is_err());
    assert!(matches!(
        start(Arc::new(c.owner.clone()), TENANT, RUN, 1).await,
        RecoveryStatus::Superseded
    ));
    for record in c.effects {
        db.enqueue(record.clone()).await.unwrap();
        let mut conflict = record.clone();
        conflict.payload = OrchestrationValue::text("other");
        assert!(matches!(
            db.enqueue(conflict).await,
            Err(DurableError::Conflict)
        ));
        let mut conflict = record.clone();
        conflict.operation_id.push('x');
        assert!(matches!(
            db.enqueue(conflict).await,
            Err(DurableError::Conflict)
        ));
        assert!(OutboxStore::nack(&db, &record.outbox_id).await.is_err());
    }
    assert!(db.pending(TENANT, 10).await.unwrap().is_empty());
}
#[tokio::test]
async fn payload_page_keeps_replay_identity_across_batch_boundary() {
    let Some(mut c) = setup(129).await else {
        return;
    };
    age_run(&c.db).await;
    change(&c.db,"update orchestration_outbox set delivered=true,delivered_at=now()-interval '20 days' where application_id=$1").await;
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport {
            effects: 128,
            checkpoints: 0
        }
    );
    let db = reader(&c);
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), c.cp);
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap(),
        PayloadArchiveReport {
            effects: 1,
            checkpoints: 1
        }
    );
    for record in c.effects {
        db.enqueue(record).await.unwrap()
    }
    assert!(db.pending(TENANT, 200).await.unwrap().is_empty());
}
#[tokio::test]
async fn archived_checkpoint_requires_verified_body_and_identity() {
    let Some(mut c) = setup(0).await else { return };
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap().checkpoints,
        0
    );
    age_run(&c.db).await;
    let paths = c
        .dir
        .path()
        .read_dir()
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(
        c.owner.archive_payloads_page().await.unwrap().checkpoints,
        1
    );
    let cold = c
        .dir
        .path()
        .read_dir()
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| !paths.contains(p))
        .unwrap();
    let db = reader(&c);
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), c.cp);
    std::fs::write(&cold, b"invalid").unwrap();
    assert!(db.load(RUN).await.is_err());
    std::fs::remove_file(cold).unwrap();
    assert!(db.load(RUN).await.is_err());
    assert_eq!(db.read_events(RUN).await.unwrap(), c.cp.events);
}
