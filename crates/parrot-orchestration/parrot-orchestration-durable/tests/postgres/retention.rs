use super::*;
#[path = "feed_retention.rs"]
mod feed_retention;
#[path = "payload.rs"]
mod payload;
#[path = "revision.rs"]
mod revision;
use parrot_orchestration_durable::postgres::{EventArchive, FileEventArchive};
use parrot_orchestration_runtime::RetentionPolicy;
use tempfile::TempDir;
const URI: &str = "archive://events";

fn backend(dir: &TempDir) -> Arc<FileEventArchive> {
    Arc::new(FileEventArchive::new(URI, dir.path()).unwrap())
}
fn policy() -> RetentionPolicy {
    RetentionPolicy {
        event_days: 8,
        unknown_days: 30,
        audit_days: 60,
        checkpoint_days: 9,
        outbox_days: 11,
        archive_uri: Some(URI.into()),
    }
}
async fn exported(db: &PostgresAtomicDurableStore) -> Vec<i64> {
    sqlx::query_scalar("select start_sequence from orchestration_event_segments where application_id=$1 and octet_length(body)=0 order by start_sequence")
        .bind(&db.namespace().application_id).fetch_all(db.pool()).await.unwrap()
}

#[tokio::test]
async fn concurrent_upgrade_and_reopen_preserve_cursor_and_fence() {
    let Some((db, mut owner, _)) = run().await else {
        return;
    };
    let events = synthetic(&db).await;
    assert_eq!(owner.archive_completed_page().await.unwrap().segments, 3);
    let dir = TempDir::new().unwrap();
    let mut first = owner
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap();
    let mut second = first.clone();
    let (a, b) = tokio::join!(
        first.archive_completed_page(),
        second.archive_completed_page()
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(
        (
            a.runs + b.runs,
            a.segments + b.segments,
            a.events + b.events
        ),
        (1, 3, 257)
    );
    assert_eq!(exported(&db).await, [0, 128, 256]);
    assert_eq!(first.archive_completed_page().await.unwrap().runs, 0);
    assert!(db.load(RUN).await.is_err());
    let reopened = PostgresAtomicDurableStore::new(db.pool().clone(), db.namespace().clone())
        .with_event_archive(policy(), backend(&dir))
        .unwrap();
    assert_eq!(reopened.load(RUN).await.unwrap().unwrap().events, events);
    let cursor = Some(EventCursor {
        run_id: RUN.into(),
        offset: 127,
    });
    let page = reopened.read_from(RUN, cursor.as_ref(), 129).await.unwrap();
    assert_eq!(page.events, &events[127..256]);
    assert_eq!(page.next.unwrap().offset, 256);
    assert_eq!(
        reopened
            .read_from(RUN, cursor.as_ref(), 0)
            .await
            .unwrap()
            .next,
        cursor
    );
    assert!(reopened.append(event(RUN, "late")).await.is_err());
    let files = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|f| f.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 3);
    std::fs::write(&files[0], b"broken").unwrap();
    assert!(reopened.load(RUN).await.is_err());
    std::fs::remove_file(&files[0]).unwrap();
    assert!(reopened.read_events(RUN).await.is_err());
}

#[tokio::test]
async fn completed_unknown_and_audit_segments_keep_longer_deadlines() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let events = synthetic_with(&db, true).await;
    let dir = TempDir::new().unwrap();
    let mut owner = owner
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap();
    let reader = db
        .clone()
        .with_event_archive(policy(), backend(&dir))
        .unwrap();
    change(
        &db,
        "update orchestration_runs set updated_at=now()-interval '7 days' where application_id=$1",
    )
    .await;
    assert_eq!(owner.archive_completed_page().await.unwrap().segments, 3);
    assert!(exported(&db).await.is_empty());
    expire(&db).await;
    assert_eq!(owner.archive_completed_page().await.unwrap().events, 1);
    assert_eq!(exported(&db).await, [256]);
    assert_eq!(reader.read_events(RUN).await.unwrap(), events);
    change(
        &db,
        "update orchestration_runs set updated_at=now()-interval '30 days' where application_id=$1",
    )
    .await;
    assert_eq!(owner.archive_completed_page().await.unwrap().events, 128);
    assert_eq!(exported(&db).await, [0, 256]);
    change(
        &db,
        "update orchestration_runs set updated_at=now()-interval '60 days' where application_id=$1",
    )
    .await;
    assert_eq!(owner.archive_completed_page().await.unwrap().events, 128);
    assert_eq!(exported(&db).await, [0, 128, 256]);
    assert_eq!(reader.load(RUN).await.unwrap().unwrap().events, events);
}

struct BadReadback(Arc<FileEventArchive>, AtomicUsize);
#[async_trait::async_trait]
impl EventArchive for BadReadback {
    fn uri(&self) -> &str {
        URI
    }
    async fn put(&self, key: [u8; 32], data: &[u8]) -> Result<(), DurableError> {
        self.0.put(key, data).await
    }
    async fn get(&self, key: [u8; 32]) -> Result<Vec<u8>, DurableError> {
        if self.1.fetch_add(1, Ordering::SeqCst) == 1 {
            return Ok(vec![1]);
        }
        self.0.get(key).await
    }
}

#[tokio::test]
async fn failed_second_readback_keeps_all_online_and_reuses_first_object() {
    let Some((db, owner, _)) = run().await else {
        return;
    };
    let events = synthetic(&db).await;
    let dir = TempDir::new().unwrap();
    let mut broken = owner
        .clone()
        .with_event_retention(
            policy(),
            Arc::new(BadReadback(backend(&dir), AtomicUsize::new(0))),
        )
        .await
        .unwrap();
    assert!(broken.archive_completed_page().await.is_err());
    assert_eq!(dir.path().read_dir().unwrap().count(), 2);
    assert!(exported(&db).await.is_empty());
    assert_eq!(db.read_events(RUN).await.unwrap(), events);
    let mut retry = owner
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap();
    assert_eq!(retry.archive_completed_page().await.unwrap().events, 257);
    assert_eq!(dir.path().read_dir().unwrap().count(), 3);
}

#[tokio::test]
async fn tenant_pinning_and_pending_approvals_prevent_early_export() {
    let Some((db, mut owner, _)) = run().await else {
        return;
    };
    let dir = TempDir::new().unwrap();
    expire(&db).await;
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 1);
    let mut external = owner
        .clone()
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap();
    let mut changed = policy();
    changed.event_days = 1;
    assert!(owner
        .clone()
        .with_event_retention(changed.clone(), backend(&dir))
        .await
        .is_err());
    authorize(&db, "other").await;
    let other = supervisor(&db, "other", "other", Arc::new(ReplaceNode)).await;
    let mut other = (*other)
        .clone()
        .with_event_retention(changed, backend(&dir))
        .await
        .unwrap();
    assert_eq!(other.archive_completed_page().await.unwrap().runs, 0);
    change(&db,"insert into orchestration_workflow_records select application_id,runtime_id,tenant_id,run_id,
        'approval','ticket',1,'','' from orchestration_runs where application_id=$1").await;
    assert_eq!(external.archive_completed_page().await.unwrap().runs, 0);
    assert!(exported(&db).await.is_empty());
    change(
        &db,
        "delete from orchestration_workflow_records where application_id=$1",
    )
    .await;
    change(&db,"update orchestration_events set event=jsonb_set(event,'{segment_v1}','128') where application_id=$1 and sequence=0").await;
    assert!(external.archive_completed_page().await.is_err());
    assert!(exported(&db).await.is_empty());
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn forged_history_is_rejected_before_any_export() {
    let Some((db, mut owner, _)) = run().await else {
        return;
    };
    synthetic(&db).await;
    assert_eq!(owner.archive_completed_page().await.unwrap().segments, 3);
    let dir = TempDir::new().unwrap();
    let mut owner = owner
        .with_event_retention(policy(), backend(&dir))
        .await
        .unwrap();
    change(
        &db,
        "update orchestration_runs set checkpoint=jsonb_set(checkpoint,'{events,sha256,0}',
        to_jsonb((1+(checkpoint#>>'{events,sha256,0}')::int)%256)) where application_id=$1",
    )
    .await;
    assert!(owner.archive_completed_page().await.is_err());
    assert!(exported(&db).await.is_empty());
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn private_file_backend_rejects_paths_collisions_and_symlinks() {
    let dir = TempDir::new().unwrap();
    assert!(FileEventArchive::new("archive://../unsafe", dir.path()).is_err());
    assert!(FileEventArchive::new(URI, ".").is_err());
    let arc = backend(&dir);
    let key = [1; 32];
    arc.put(key, b"one").await.unwrap();
    arc.put(key, b"one").await.unwrap();
    assert!(arc.put(key, b"two").await.is_err());
    assert_eq!(arc.get(key).await.unwrap(), b"one");
    let path = dir
        .path()
        .read_dir()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let target = dir.path().join("outside");
    std::fs::rename(&path, &target).unwrap();
    std::os::unix::fs::symlink(&target, &path).unwrap();
    assert!(arc.get(key).await.is_err());
    assert!(arc.put(key, b"one").await.is_err());
}
