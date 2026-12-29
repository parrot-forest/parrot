#[path = "support/feed.rs"]
mod contract;
use parrot_orchestration_core::EventEnvelope;
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_durable::FileAtomicDurableStore;
use parrot_orchestration_runtime::{
    feed::{EventFeed, FeedPage, FeedSnapshot},
    CancellationHandle, DurableError, DurableNamespace, EventStore, MemoryAtomicDurableStore,
};
use std::path::Path;

fn ns() -> DurableNamespace {
    DurableNamespace::new("shop", "rt", "tenant", "order")
}
fn store(root: &Path) -> FileAtomicDurableStore {
    FileAtomicDurableStore::new_scoped(root, &ns())
}

fn event(n: u32) -> OrchestrationEvent {
    OrchestrationEvent {
        event_id: format!("event-{n}"),
        run_id: "order".into(),
        step_id: None,
        node_id: None,
        kind: EventKind::NodeCompleted,
        payload: Some(OrchestrationValue::text("private")),
    }
}

struct FaultyReader(Option<DurableNamespace>, Vec<EventEnvelope>);

#[async_trait::async_trait]
impl EventFeed for FaultyReader {
    fn feed_namespace(&self) -> Option<&DurableNamespace> {
        self.0.as_ref()
    }
    async fn read_feed(
        &self,
        _: &str,
        _: u64,
        _: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        Ok(self.1.clone())
    }
    async fn feed_cursor(&self, _: &str, _: &str) -> Result<u64, DurableError> {
        Ok(0)
    }
    async fn read_feed_page(&self, _: &str, _: u64, _: usize) -> Result<FeedPage, DurableError> {
        unreachable!()
    }
    async fn ack_feed(&self, _: &str, _: &str, _: u64, _: &str) -> Result<(), DurableError> {
        unreachable!()
    }
    async fn ack_feed_snapshot(
        &self,
        _: &str,
        _: &str,
        _: u64,
        _: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        unreachable!()
    }
}

#[tokio::test]
async fn stream_rejects_invalid_backend_pages_before_delivery() {
    let mem = MemoryAtomicDurableStore::new_scoped(&ns());
    prepare(&mem).await;
    let pair = mem.read_feed("order", 0, 2).await.unwrap();
    let mut private = pair[0].clone();
    private.payload = Some(OrchestrationValue::text("private"));
    let mut other = pair[0].clone();
    other.tenant_id.push('x');
    for reader in [
        FaultyReader(None, vec![pair[1].clone()]),
        FaultyReader(None, vec![private]),
        FaultyReader(Some(ns()), vec![other]),
        FaultyReader(Some(ns()), pair),
    ] {
        let (send, mut recv) = tokio::sync::mpsc::channel(1);
        let stop = CancellationHandle::new();
        let result = tokio::select! {
            result = reader.stream_feed("order", "jobs", send, &stop) => result,
            Some(_) = recv.recv() => panic!("invalid event delivered"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(2)) => panic!("stalled"),
        };
        assert!(matches!(result, Err(DurableError::Conflict)));
        assert!(recv.recv().await.is_none());
    }
}
async fn prepare(db: &(impl EventFeed + EventStore)) {
    let mut bad = event(1);
    bad.payload = None;
    assert!(db
        .append_batch_if("order", 0, vec![event(1), bad])
        .await
        .is_err());
    assert!(db.read("order").await.unwrap().is_empty());
    assert!(db.read_feed("order", 0, 1).await.unwrap().is_empty());
    for _ in 0..2 {
        db.append_batch_if("order", 0, (1..=5).map(event).collect())
            .await
            .unwrap();
    }
    db.append(event(1)).await.unwrap();
    assert_eq!(db.read_feed("order", 0, 1024).await.unwrap().len(), 5);
    assert!(db.read_feed("other", 0, 1).await.is_err());
    assert!(db
        .append_batch_if("order", 2, vec![event(6)])
        .await
        .is_err());
    assert_eq!(db.read("order").await.unwrap().len(), 5);
}
#[tokio::test]
async fn memory_and_file_share_the_postgres_consumer_contract() {
    let mem = MemoryAtomicDurableStore::new_scoped(&ns());
    prepare(&mem).await;
    mem.advance_feed_snapshot("order", 0, 3).await.unwrap();
    contract::shared_contract(&mem, "order").await;
    let root = tempfile::tempdir().unwrap();
    let file = store(root.path());
    prepare(&file).await;
    file.advance_feed_snapshot("order", 0, 3).await.unwrap();
    contract::shared_contract(&store(root.path()), "order").await;
    let FeedPage::CursorExpired(old) = file.read_feed_page("order", 0, 1).await.unwrap() else {
        panic!()
    };
    assert!(file.advance_feed_snapshot("order", 0, 4).await.is_err());
    file.advance_feed_snapshot("order", 3, 4).await.unwrap();
    assert!(file
        .ack_feed_snapshot("order", "new", 0, &old)
        .await
        .is_err());
    assert_eq!(file.feed_cursor("order", "new").await.unwrap(), 0);
    assert_eq!(file.read("order").await.unwrap().len(), 5);
}

#[tokio::test]
async fn file_ack_child() {
    let Some(root) = std::env::var_os("PARROT_FEED_ACK_ROOT") else {
        return;
    };
    let db = store(Path::new(&root));
    let event = db.read_feed("order", 0, 1).await.unwrap().remove(0);
    db.ack_feed("order", "jobs", 1, &event.event_id)
        .await
        .unwrap();
    std::process::exit(49);
}

#[tokio::test]
async fn child_exit_after_ack_resumes_at_next_event() {
    let root = tempfile::tempdir().unwrap();
    let db = store(root.path());
    prepare(&db).await;
    let events = db.read_feed("order", 0, 5).await.unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "file_ack_child"])
        .env("PARROT_FEED_ACK_ROOT", root.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(49));
    let next = store(root.path());
    assert_eq!(next.feed_cursor("order", "jobs").await.unwrap(), 1);
    let stop = parrot_orchestration_runtime::CancellationHandle::new();
    let cancel = stop.clone();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let metrics = parrot_orchestration_runtime::metrics::Metrics::default();
    let capture = metrics.clone();
    let task = tokio::spawn(async move {
        capture
            .scope(next.stream_feed("order", "jobs", tx, &cancel))
            .await
    });
    use tokio::time::{timeout, Duration};
    assert_eq!(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
        events[1]
    );
    assert!(timeout(Duration::from_millis(110), rx.recv())
        .await
        .is_err());
    stop.cancel();
    timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(db.feed_cursor("order", "jobs").await.unwrap(), 1);
    assert!(metrics
        .prometheus()
        .contains("orchestration_event_publish_lag_ms_count 1\n"));
    let peer = store(root.path());
    let (a, b) = tokio::join!(
        db.ack_feed("order", "jobs", 2, &events[1].event_id),
        peer.ack_feed("order", "jobs", 2, &events[1].event_id)
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(db.feed_cursor("order", "jobs").await.unwrap(), 2);
}

fn record_path(root: &Path) -> std::path::PathBuf {
    let dir = std::fs::read_dir(root.join("namespaces"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::read_dir(dir.join("atomic"))
        .unwrap()
        .flatten()
        .map(|p| p.path())
        .find(|p| p.extension().is_some_and(|s| s == "json"))
        .unwrap()
}

#[tokio::test]
async fn upgrade_once_and_reject_damaged_cursor() {
    let root = tempfile::tempdir().unwrap();
    let db = store(root.path());
    prepare(&db).await;
    let path = record_path(root.path());
    let read =
        || serde_json::from_slice::<serde_json::Value>(&std::fs::read(&path).unwrap()).unwrap();
    let mut old = read();
    old.as_object_mut().unwrap().remove("feed");
    std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
    assert!(db.read_feed("order", 0, 1).await.is_err());
    old.as_object_mut().unwrap().remove("feed_version");
    std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
    let peer = store(root.path());
    let (a, b) = tokio::join!(db.read_feed("order", 0, 10), peer.read_feed("order", 0, 10));
    let first = a.unwrap();
    assert_eq!(first, b.unwrap());
    assert_eq!(first.len(), 5);
    db.ack_feed("order", "each", 1, &first[0].event_id)
        .await
        .unwrap();
    let mut corrupt = read();
    corrupt["feed"]["log"]["cursors"]["each"] = serde_json::json!(3);
    std::fs::write(&path, serde_json::to_vec(&corrupt).unwrap()).unwrap();
    assert!(peer.feed_cursor("order", "each").await.is_err());
    assert!(db.append(event(6)).await.is_err());
    assert_eq!(db.read("order").await.unwrap().len(), 5);
}

#[tokio::test]
async fn catalog_keys_remain_private_to_the_recovery_store() {
    let root = tempfile::tempdir().unwrap();
    let db = store(root.path());
    let mut private = event(1);
    private.run_id = "catalog-key".into();
    db.append_batch_if("catalog-key", 0, vec![private.clone()])
        .await
        .unwrap();
    assert_eq!(db.read("catalog-key").await.unwrap(), vec![private]);
    assert!(db.read_feed("catalog-key", 0, 10).await.is_err());
    assert!(db.read_feed("order", 0, 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn file_feed_float_roundtrip_preserves_digest() {
    let root = tempfile::tempdir().unwrap();
    let db = store(root.path());
    let mut e = event(1);
    e.payload = Some(OrchestrationValue::List(
        (1..=1000)
            .map(|x| OrchestrationValue::Number(1.0 / f64::from(x)))
            .collect(),
    ));
    db.append(e.clone()).await.unwrap();
    let reopened = store(root.path());
    assert_eq!(reopened.read_feed("order", 0, 10).await.unwrap().len(), 1);
    assert!(reopened.read("order").await.unwrap() == vec![e]);
}
