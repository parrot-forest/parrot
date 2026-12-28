use super::*;

struct Paused {
    inner: Arc<FileEventArchive>,
    started: Notify,
    resume: Notify,
}
#[async_trait::async_trait]
impl EventArchive for Paused {
    fn uri(&self) -> &str {
        URI
    }
    async fn put(&self, key: [u8; 32], body: &[u8]) -> Result<(), DurableError> {
        self.started.notify_one();
        self.resume.notified().await;
        self.inner.put(key, body).await
    }
    async fn get(&self, key: [u8; 32]) -> Result<Vec<u8>, DurableError> {
        self.inner.get(key).await
    }
}

#[tokio::test]
async fn change_serializes_after_archive_publication() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let paused = Arc::new(Paused {
        inner: backend(&dir),
        started: Notify::new(),
        resume: Notify::new(),
    });
    let mut old = owner
        .with_event_retention(policy(), paused.clone())
        .await
        .unwrap();
    let mut next = old.clone();
    expire(&db).await;
    let writer = async { old.archive_completed_page().await.unwrap() };
    let updater = async {
        paused.started.notified().await;
        let mut new = policy();
        new.event_days = 60;
        let update = next.revise_retention("longer", 1, new, backend(&dir));
        tokio::pin!(update);
        assert!(timeout(Duration::from_millis(75), &mut update)
            .await
            .is_err());
        paused.resume.notify_one();
        update.await.unwrap()
    };
    let (report, revision) = timeout(Duration::from_secs(8), async {
        tokio::join!(writer, updater)
    })
    .await
    .unwrap();
    assert_eq!(report.runs, 1);
    assert_eq!(revision, 2);
    assert!(old.restore_archived_run(RUN).await.is_err());
    next.restore_archived_run(RUN).await.unwrap();
    assert_eq!(next.archive_completed_page().await.unwrap().runs, 0);
    assert!(exported(&db).await.is_empty());
}

async fn inline(db: &PostgresAtomicDurableStore, cp: &RunCheckpoint) {
    sqlx::query(
        "update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{events}',$2)
        where application_id=$1",
    )
    .bind(&db.namespace().application_id)
    .bind(serde_json::to_value(&cp.events).unwrap())
    .execute(db.pool())
    .await
    .unwrap();
}

#[tokio::test]
async fn migrate_only_verified_history_preserves_version_fence_and_age() {
    let Some((db, mut owner, cp)) = run().await else {
        return;
    };
    inline(&db, &cp).await;
    expire(&db).await;
    let v = cp.checkpoint_version;
    assert!(owner.migrate_inline_history(RUN, v + 1).await.is_err());
    assert!(owner
        .clone()
        .for_run("other")
        .unwrap()
        .migrate_inline_history(RUN, v)
        .await
        .is_err());
    let (a, b) = tokio::join!(
        owner.migrate_inline_history(RUN, v),
        owner.migrate_inline_history(RUN, v)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(!owner.migrate_inline_history(RUN, v).await.unwrap());
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 1);
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
}

#[tokio::test]
async fn incomplete_event_log_keeps_original_inline_history() {
    let Some((db, owner, cp)) = run().await else {
        return;
    };
    inline(&db, &cp).await;
    change(
        &db,
        "delete from orchestration_events where application_id=$1 and sequence=0",
    )
    .await;
    assert!(matches!(
        owner
            .migrate_inline_history(RUN, cp.checkpoint_version)
            .await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(db.load(RUN).await.unwrap().unwrap(), cp);
}

#[tokio::test]
async fn one_winner_and_receipt_survives_reopen() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut a = owner
        .clone()
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap();
    let mut b = a.clone();
    assert_eq!(a.retention_revision(), Some(1));
    let mut longer = policy();
    longer.event_days = 14;
    let (x, y) = tokio::join!(
        a.revise_retention("a", 1, longer.clone(), backend(&dir)),
        b.revise_retention("b", 1, longer.clone(), backend(&dir))
    );
    let (id, loser) = match (x, y) {
        (Ok(2), Err(DurableError::Conflict)) => ("a", "b"),
        (Err(DurableError::Conflict), Ok(2)) => ("b", "a"),
        pair => panic!("{pair:?}"),
    };
    let mut fresh = owner
        .with_event_retention(longer.clone(), backend(&dir))
        .await
        .unwrap();
    assert_eq!(fresh.retention_revision(), Some(2));
    assert_eq!(
        fresh
            .revise_retention(id, 1, longer.clone(), backend(&dir))
            .await
            .unwrap(),
        2
    );
    let receipt = fresh.retention_change(id).await.unwrap().unwrap();
    assert_eq!(receipt.previous, policy());
    assert_eq!(receipt.policy, longer);
    assert_eq!(receipt.revision, 2);
    assert!(fresh.retention_change(loser).await.unwrap().is_none());
    assert!(fresh
        .revise_retention(id, 2, policy(), backend(&dir))
        .await
        .is_err());
    assert!(fresh
        .clone()
        .for_run(RUN)
        .unwrap()
        .revise_retention("scope", 2, policy(), backend(&dir))
        .await
        .is_err());
    expire(&db).await;
    fresh.archive_completed_page().await.unwrap();
    assert!(exported(&db).await.is_empty());
    assert_eq!(
        fresh
            .revise_retention("revert", 2, policy(), backend(&dir))
            .await
            .unwrap(),
        3
    );
    assert_eq!(fresh.retention_change(id).await.unwrap().unwrap(), receipt);
    assert!(fresh
        .revise_retention(id, 1, longer, backend(&dir))
        .await
        .is_err());
    assert_eq!(fresh.archive_completed_page().await.unwrap().runs, 1);
}

#[tokio::test]
async fn rollback_never_revives_old_archiver() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut stale = owner
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap()
        .with_payload_retention()
        .unwrap();
    let mut owner = stale.clone();
    let mut longer = policy();
    longer.event_days = 28;
    owner
        .revise_retention("hold", 1, longer, backend(&dir))
        .await
        .unwrap();
    owner
        .revise_retention("rollback", 2, policy(), backend(&dir))
        .await
        .unwrap();
    change(
        &db,
        "update orchestration_runs set updated_at=now()-interval '10 days' where application_id=$1",
    )
    .await;
    assert!(matches!(
        stale.archive_completed_page().await,
        Err(DurableError::Conflict)
    ));
    assert!(exported(&db).await.is_empty());
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 1);
    assert!(matches!(
        stale.archive_payloads_page().await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(owner.archive_payloads_page().await.unwrap().checkpoints, 1);
    assert!(matches!(
        stale.restore_archived_run(RUN).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(exported(&db).await, [0]);
    owner.restore_archived_run(RUN).await.unwrap();
}

#[tokio::test]
async fn archive_uri_change_requires_rehydration_and_preserves_cursor() {
    let Some((db, owner, cp)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    let new_dir = TempDir::new().unwrap();
    let next = Arc::new(FileEventArchive::new("archive://moved", new_dir.path()).unwrap());
    let mut moved = policy();
    moved.archive_uri = Some("archive://moved".into());
    let mut owner = owner
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap()
        .with_payload_retention()
        .unwrap();
    change(
        &db,
        "update orchestration_runs set updated_at=now()-interval '10 days' where application_id=$1",
    )
    .await;
    owner.archive_completed_page().await.unwrap();
    owner.archive_payloads_page().await.unwrap();
    assert!(owner
        .revise_retention("move", 1, moved.clone(), next.clone())
        .await
        .is_err());
    assert!(owner.retention_change("move").await.unwrap().is_none());
    owner.restore_archived_run(RUN).await.unwrap();
    assert_eq!(
        owner
            .revise_retention("move", 1, moved.clone(), next.clone())
            .await
            .unwrap(),
        2
    );
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 1);
    assert_eq!(owner.archive_payloads_page().await.unwrap().checkpoints, 1);
    let reader = db.clone().with_event_archive(moved, next).unwrap();
    assert_eq!(reader.load(RUN).await.unwrap().unwrap(), cp);
    assert_eq!(
        reader.read_from(RUN, None, 1).await.unwrap().events,
        &cp.events[..1]
    );
    let stale = db.with_event_archive(policy(), backend(&dir)).unwrap();
    assert!(stale.load(RUN).await.is_err());
    assert!(stale.read_from(RUN, None, 1).await.is_err());
}
