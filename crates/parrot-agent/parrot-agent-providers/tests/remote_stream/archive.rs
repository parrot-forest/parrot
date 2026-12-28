use super::*;
use std::{collections::BTreeMap, sync::Mutex};

#[derive(Default)]
struct Vault {
    blobs: Mutex<BTreeMap<[u8; 32], Vec<u8>>>,
    corrupt: AtomicBool,
    unavailable: AtomicBool,
    pause: AtomicBool,
    started: Notify,
    release: Notify,
}

#[async_trait]
impl ProviderStreamArchive for Vault {
    async fn put(&self, key: [u8; 32], body: &[u8]) -> Result<(), StreamArchiveError> {
        if self.unavailable.load(SeqCst) {
            return Err(StreamArchiveError::Storage);
        }
        if self.pause.load(SeqCst) {
            self.started.notify_one();
            self.release.notified().await;
        }
        let mut blobs = self.blobs.lock().unwrap();
        assert_eq!(blobs.entry(key).or_insert_with(|| body.to_vec()), body);
        Ok(())
    }
    async fn get(&self, key: [u8; 32]) -> Result<Vec<u8>, StreamArchiveError> {
        let mut result = self.blobs.lock().unwrap().get(&key).unwrap().clone();
        if self.corrupt.load(SeqCst) {
            result[0] ^= 1;
        }
        Ok(result)
    }
}

const GRACE: Duration = Duration::from_secs(60);

async fn age(db: &PgPool, s: &str) {
    sqlx::query("update agent_provider_streams set expires=now()-interval '1 day',touched=now()-interval '1 day' where scope=$1")
        .bind(s).execute(db).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn failed_upload_or_corruption_never_drops_unknown_evidence() {
    let db = database().await;
    let s = scope(&db).await;
    let a = host(&db, &s, "alice").await;
    let v = Vault::default();
    let r = request("error");
    let mut old = a.client.open_durable_stream(&r).await.unwrap();
    assert_eq!(wait_status(&db, &s, "error", "unknown").await, (2, 0));
    let first = old.next().await.unwrap();
    assert_eq!(
        a.server
            .archive_expired("one", GRACE, 1, &v)
            .await
            .unwrap()
            .archived,
        0
    );
    age(&db, &s).await;
    v.unavailable.store(true, SeqCst);
    assert!(matches!(
        a.server.archive_expired("one", GRACE, 1, &v).await,
        Err(StreamArchiveError::Storage)
    ));
    v.unavailable.store(false, SeqCst);
    v.corrupt.store(true, SeqCst);
    assert!(matches!(
        a.server.archive_expired("one", GRACE, 1, &v).await,
        Err(StreamArchiveError::Integrity)
    ));
    assert_eq!(old.next().await.unwrap(), first);
    v.corrupt.store(false, SeqCst);
    age(&db, &s).await;
    assert_eq!(
        a.server
            .archive_expired("one", GRACE, 1, &v)
            .await
            .unwrap()
            .archived,
        1
    );
    let stored:(bool,bool,i64)=sqlx::query_as("select request is null,archive_digest is not null,
        (select count(*) from agent_provider_frames where scope=$1) from agent_provider_streams where scope=$1")
        .bind(&s).fetch_one(&db).await.unwrap();
    assert_eq!(stored, (true, true, 0));
    assert!(a.client.open_durable_stream(&r).await.is_err());
    assert!(a.client.resume_durable_stream(&r).await.is_err());
    assert!(!a
        .server
        .restore_archived("other", "error", &v)
        .await
        .unwrap());
    v.corrupt.store(true, SeqCst);
    assert!(matches!(
        a.server.restore_archived("one", "error", &v).await,
        Err(StreamArchiveError::Integrity)
    ));
    v.corrupt.store(false, SeqCst);
    let b = host(&db, &s, "alice").await;
    let (left, right) = tokio::join!(
        a.server.restore_archived("one", "error", &v),
        b.server.restore_archived("one", "error", &v)
    );
    assert_ne!(left.unwrap(), right.unwrap());
    assert!(old.ack(0).await.is_err());
    b.allow.store(false, SeqCst);
    assert!(b.client.resume_durable_stream(&r).await.is_err());
    b.allow.store(true, SeqCst);
    let mut resumed = b.client.resume_durable_stream(&r).await.unwrap();
    assert_eq!(resumed.next().await.unwrap(), first);
    resumed.ack(0).await.unwrap();
    assert_eq!(resumed.next().await.unwrap().unwrap().0, 1);
    resumed.ack(1).await.unwrap();
    assert!(
        matches!(resumed.next().await,Err(ProviderError::OutcomeUnknown{request_id,..}) if request_id=="error")
    );
    assert_eq!(a.state.calls.load(SeqCst) + b.state.calls.load(SeqCst), 1);
    a.sys.shutdown_internal().await.unwrap();
    b.sys.shutdown_internal().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn reread_during_slow_upload_keeps_same_reader_online() {
    let db = database().await;
    let s = scope(&db).await;
    let a = host(&db, &s, "alice").await;
    let mut reader = a
        .client
        .open_durable_stream(&request("slow"))
        .await
        .unwrap();
    let first = reader.next().await.unwrap();
    assert_eq!(wait_status(&db, &s, "slow", "finished").await, (3, 0));
    age(&db, &s).await;
    let v = Vault::default();
    v.pause.store(true, SeqCst);
    let read = async {
        v.started.notified().await;
        assert_eq!(reader.next().await.unwrap(), first);
        sleep(Duration::from_millis(10)).await;
        v.release.notify_one();
    };
    let (summary, ()) = timeout(Duration::from_secs(4), async {
        tokio::join!(
            a.server
                .archive_expired("one", Duration::from_millis(1), 1, &v),
            read
        )
    })
    .await
    .unwrap();
    assert_eq!(
        summary.unwrap(),
        StreamArchiveReport {
            archived: 0,
            changed: 1
        }
    );
    reader.ack(0).await.unwrap();
    assert_eq!(reader.next().await.unwrap().unwrap().0, 1);
    a.sys.shutdown_internal().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn reader_takeover_and_ack_win_during_archive_io() {
    let db = database().await;
    let s = scope(&db).await;
    let a = host(&db, &s, "alice").await;
    let r = request("handoff");
    let mut old = a.client.open_durable_stream(&r).await.unwrap();
    assert_eq!(wait_status(&db, &s, "handoff", "finished").await, (3, 0));
    let first = old.next().await.unwrap();
    age(&db, &s).await;
    let v = Vault::default();
    v.pause.store(true, SeqCst);
    let interleave = async {
        v.started.notified().await;
        let mut current = a.client.resume_durable_stream(&r).await.unwrap();
        assert_eq!(current.next().await.unwrap(), first);
        current.ack(0).await.unwrap();
        v.release.notify_one();
        current
    };
    let (summary, mut current) = timeout(Duration::from_secs(4), async {
        tokio::join!(a.server.archive_expired("one", GRACE, 1, &v), interleave)
    })
    .await
    .unwrap();
    assert_eq!(
        summary.unwrap(),
        StreamArchiveReport {
            archived: 0,
            changed: 1
        }
    );
    assert_eq!(current.next().await.unwrap().unwrap().0, 1);
    v.pause.store(false, SeqCst);
    age(&db, &s).await;
    assert_eq!(
        a.server
            .archive_expired("one", GRACE, 1, &v)
            .await
            .unwrap()
            .archived,
        1
    );
    assert!(a
        .server
        .restore_archived("one", "handoff", &v)
        .await
        .unwrap());
    assert!(current.ack(1).await.is_err());
    let mut resumed = a.client.resume_durable_stream(&r).await.unwrap();
    for seq in 1..=2 {
        assert_eq!(resumed.next().await.unwrap().unwrap().0, seq);
        resumed.ack(seq).await.unwrap();
    }
    assert_eq!(resumed.next().await.unwrap(), None);
    assert_eq!(a.state.calls.load(SeqCst), 1);
    a.sys.shutdown_internal().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL"]
async fn expiry_is_bounded_and_scoped_and_never_restarts_a_lost_writer() {
    let db = database().await;
    let s = scope(&db).await;
    let a = host(&db, &s, "alice").await;
    let v = Vault::default();
    let _ = a
        .client
        .open_durable_stream(&request("error"))
        .await
        .unwrap();
    assert_eq!(wait_status(&db, &s, "error", "unknown").await, (2, 0));
    let r = request("pause");
    let mut reader = a.client.open_durable_stream(&r).await.unwrap();
    let first = reader.next().await.unwrap();
    age(&db, &s).await;
    assert!(reader.cancel().await.is_err());
    for (grace, limit) in [
        (GRACE, 0),
        (GRACE, 257),
        (Duration::ZERO, 2),
        (Duration::MAX, 1),
    ] {
        assert!(matches!(
            a.server.archive_expired("one", grace, limit, &v).await,
            Err(StreamArchiveError::InvalidPolicy)
        ));
    }
    assert_eq!(
        a.server
            .archive_expired("other", GRACE, 1, &v)
            .await
            .unwrap()
            .archived,
        0
    );
    for count in [1, 1, 0] {
        assert_eq!(
            a.server
                .archive_expired("one", GRACE, 1, &v)
                .await
                .unwrap()
                .archived,
            count
        );
    }
    assert_eq!(wait_status(&db, &s, "pause", "unknown").await, (1, 0));
    assert!(a.server.restore_archived("one", "pause", &v).await.unwrap());
    let mut fresh = a.client.resume_durable_stream(&r).await.unwrap();
    assert_eq!(fresh.next().await.unwrap(), first);
    fresh.ack(0).await.unwrap();
    assert!(matches!(
        fresh.next().await,
        Err(ProviderError::OutcomeUnknown { .. })
    ));
    assert_eq!(a.state.calls.load(SeqCst), 2);
    a.sys.shutdown_internal().await.unwrap();
}
