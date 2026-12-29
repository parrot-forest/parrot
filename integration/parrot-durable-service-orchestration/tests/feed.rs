//! External feed consumer. Each child binds only one authenticated route.
use async_trait::async_trait;
use parrot_orchestration_core::{EventKind, EventType, OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_durable::{
    service::{
        serve_tcp, DurableServiceClient, DurableServiceHandler, DurableServiceOperation,
        DurableServiceRequest, DurableServiceResponse, DurableServiceTransport,
        DurableServiceValue, FeedAccess, FeedOperation, FeedReply, FeedService,
        TcpDurableServiceTransport,
    },
    FileAtomicDurableStore,
};
use parrot_orchestration_runtime::{
    feed::{EventFeed, FeedPage, FeedSnapshot},
    CheckpointStore, DurableError, DurableNamespace, EventStore,
};
use std::{process::Stdio, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    time::timeout,
};
const RUN: &str = "cart";
const ROOT: &str = "PARROT_FIXTURE_FEED_ROOT";
fn ns() -> DurableNamespace {
    DurableNamespace::new("shop", "work", "tenant", RUN)
}
type Client = DurableServiceClient<TcpDurableServiceTransport>;

struct ExitAfterAck(FeedService);
#[async_trait]
impl DurableServiceHandler for ExitAfterAck {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        let response = self.0.handle(request).await;
        if std::env::var_os("PARROT_FIXTURE_CRASH").is_some()
            && matches!(&response.result,Ok(DurableServiceValue::Feed(reply)) if matches!(**reply,FeedReply::Ack{..}))
        {
            std::process::exit(72);
        }
        response
    }
}

#[tokio::test]
async fn child_server() {
    let Some(root) = std::env::var_os(ROOT) else {
        return;
    };
    let consumer = std::env::var("PARROT_FIXTURE_CONSUMER").unwrap();
    let mode = if consumer == "summary" {
        FeedAccess::Monitor
    } else {
        FeedAccess::Business
    };
    let store = Arc::new(FileAtomicDurableStore::new_scoped(root, &ns()));
    let handler = FeedService::new(store, RUN, &consumer, mode).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    println!("READY {}", listener.local_addr().unwrap());
    serve_tcp(listener, Arc::new(ExitAfterAck(handler)))
        .await
        .unwrap();
}

async fn launch(dir: &TempDir, consumer: &str, crash: bool) -> (Child, Client, String) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "child_server", "--nocapture"])
        .env(ROOT, dir.path())
        .env("PARROT_FIXTURE_CONSUMER", consumer)
        .env_remove("PARROT_FIXTURE_CRASH")
        .kill_on_drop(true)
        .stdout(Stdio::piped());
    if crash {
        command.env("PARROT_FIXTURE_CRASH", "1");
    }
    let mut child = command.spawn().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let endpoint = timeout(Duration::from_secs(10), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some((_, addr)) = line.split_once("READY ") {
                return addr.to_owned();
            }
        }
        panic!("child did not open the feed")
    })
    .await
    .unwrap();
    tokio::spawn(async move { while lines.next_line().await.ok().flatten().is_some() {} });
    let client =
        DurableServiceClient::new(Arc::new(TcpDurableServiceTransport::new(&endpoint)), ns());
    (child, client, endpoint)
}

async fn seed(dir: &TempDir) -> FileAtomicDurableStore {
    let store = FileAtomicDurableStore::new_scoped(dir.path(), &ns());
    let events = (1..=4)
        .map(|i| OrchestrationEvent {
            event_id: format!("payment-{i}"),
            run_id: RUN.into(),
            step_id: None,
            node_id: None,
            kind: EventKind::NodeCompleted,
            payload: Some(OrchestrationValue::text("private")),
        })
        .collect();
    store.append_batch_if(RUN, 0, events).await.unwrap();
    store.advance_feed_snapshot(RUN, 0, 3).await.unwrap();
    store
}

#[tokio::test]
async fn restart_after_lost_ack_keeps_monitor_and_business_positions_separate() {
    let root = TempDir::new().unwrap();
    let db = seed(&root).await;
    let all = db.read_feed(RUN, 0, 10).await.unwrap();
    for name in ["summary", "invoices"] {
        let (mut child, client, _) = launch(&root, name, true).await;
        let FeedPage::CursorExpired(s) = client.read_feed_page(RUN, 0, 10).await.unwrap() else {
            panic!()
        };
        assert_eq!(s.through, 3);
        let lost = if name == "summary" {
            client.ack_feed_snapshot(RUN, name, 0, &s).await
        } else {
            assert!(matches!(
                client.ack_feed_snapshot(RUN, name, 0, &s).await,
                Err(DurableError::Conflict)
            ));
            assert!(client
                .ack_feed(RUN, name, 2, &all[1].event_id)
                .await
                .is_err());
            client.ack_feed(RUN, name, 1, &all[0].event_id).await
        };
        assert!(
            matches!(lost,Err(DurableError::Unknown{operation_id,..}) if operation_id.starts_with("durable-client-"))
        );
        assert_eq!(
            timeout(Duration::from_secs(5), child.wait())
                .await
                .unwrap()
                .unwrap()
                .code(),
            Some(72)
        );
        let (mut child, client, _) = launch(&root, name, false).await;
        let pos = client.feed_cursor(RUN, name).await.unwrap();
        assert_eq!(pos, if name == "summary" { 3 } else { 1 });
        let suffix = client.read_feed(RUN, pos, 10).await.unwrap();
        assert_eq!(suffix, all[pos as usize..]);
        if name == "summary" {
            client.ack_feed_snapshot(RUN, name, 0, &s).await.unwrap();
        } else {
            client
                .ack_feed(RUN, name, 1, &all[0].event_id)
                .await
                .unwrap();
        }
        child.kill().await.unwrap();
    }
    assert_eq!(db.feed_cursor(RUN, "invoices").await.unwrap(), 1);
    assert_eq!(db.feed_cursor(RUN, "summary").await.unwrap(), 3);
}

#[tokio::test]
async fn dedicated_endpoint_denies_wrong_scope_private_history_and_consumer() {
    let root = TempDir::new().unwrap();
    let db = seed(&root).await;
    let (mut child, client, endpoint) = launch(&root, "invoices", false).await;
    assert!(client.read(RUN).await.is_err());
    assert!(client.load(RUN).await.is_err());
    assert!(client.feed_cursor(RUN, "summary").await.is_err());
    let first = client.read_feed(RUN, 0, 1).await.unwrap().remove(0);
    assert!(first.payload.is_none());
    assert!(client
        .ack_feed(RUN, "summary", 1, &first.event_id)
        .await
        .is_err());
    for i in 0..4 {
        let mut scope = ns();
        match i {
            0 => scope.tenant_id.push('x'),
            1 => scope.application_id.push('x'),
            2 => scope.runtime_id.push('x'),
            _ => scope.run_id.push('x'),
        }
        let run = scope.run_id.clone();
        let other = Client::new(Arc::new(TcpDurableServiceTransport::new(&endpoint)), scope);
        assert!(matches!(
            other.read_feed(&run, 0, 1).await,
            Err(DurableError::Conflict)
        ));
    }
    assert_eq!(db.feed_cursor(RUN, "summary").await.unwrap(), 0);
    assert_eq!(db.feed_cursor(RUN, "invoices").await.unwrap(), 0);
    child.kill().await.unwrap();
}

struct InvalidReply(Arc<FileAtomicDurableStore>, u8);
#[async_trait]
impl DurableServiceTransport for InvalidReply {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let reply = match request.operation {
            DurableServiceOperation::Feed(FeedOperation::Replay { .. }) => {
                let mut page = self.0.read_feed(RUN, 0, 1).await?;
                match self.1 {
                    0 => page[0].tenant_id.push('x'),
                    1 => page[0].sequence += 1,
                    2 => page[0].payload = Some(OrchestrationValue::text("private")),
                    4 => {
                        let mut second = page[0].clone();
                        second.sequence = 2;
                        second.event_id = second.event_id.replace('-', "");
                        page.push(second);
                    }
                    _ => page.push(page[0].clone()),
                }
                FeedReply::Page(FeedPage::Events(page))
            }
            DurableServiceOperation::Feed(FeedOperation::Cursor { .. }) => FeedReply::Cursor {
                consumer: "stranger".into(),
                sequence: 100,
            },
            _ => FeedReply::Ack {
                consumer: "invoices".into(),
                sequence: 100,
            },
        };
        Ok(DurableServiceResponse {
            version: request.version,
            request_id: request.request_id,
            result: Ok(DurableServiceValue::Feed(Box::new(reply))),
        })
    }
}

struct SnapshotReply(FeedSnapshot);
#[async_trait]
impl DurableServiceTransport for SnapshotReply {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        assert!(matches!(
            request.operation,
            DurableServiceOperation::Feed(FeedOperation::Page { .. })
        ));
        Ok(DurableServiceResponse {
            version: request.version,
            request_id: request.request_id,
            result: Ok(DurableServiceValue::Feed(Box::new(FeedReply::Page(
                FeedPage::CursorExpired(Box::new(self.0.clone())),
            )))),
        })
    }
}

#[tokio::test]
async fn impossible_snapshot_is_not_installed_or_acknowledged() {
    let root = TempDir::new().unwrap();
    let db = seed(&root).await;
    let events = db.read_feed(RUN, 0, 4).await.unwrap();
    let mut valid = FeedSnapshot::default();
    for (mut event, kind) in events.into_iter().zip([
        EventType::NodeStarted,
        EventType::NodeCompleted,
        EventType::NodeCompleted,
        EventType::RunCompleted,
    ]) {
        event.event_type = kind;
        valid.extend(event).unwrap();
    }
    let client = |s| DurableServiceClient::new(Arc::new(SnapshotReply(s)), ns());
    assert_eq!(
        client(valid.clone())
            .read_feed_page(RUN, 0, 1)
            .await
            .unwrap(),
        FeedPage::CursorExpired(Box::new(valid.clone()))
    );
    let mut invalid = vec![valid.clone(); 3];
    // Two kinds cannot share a sequence or the same UUID under different spellings.
    invalid[0]
        .latest
        .get_mut(&EventType::NodeStarted)
        .unwrap()
        .sequence = 3;
    invalid[1]
        .latest
        .get_mut(&EventType::NodeStarted)
        .unwrap()
        .event_id = valid.latest[&EventType::RunCompleted]
        .event_id
        .replace('-', "");
    // Three events from two kinds cannot all have occurred by sequence two.
    invalid[2]
        .latest
        .get_mut(&EventType::NodeCompleted)
        .unwrap()
        .sequence = 2;
    for snapshot in invalid {
        let remote = client(snapshot.clone());
        assert!(matches!(
            remote.read_feed_page(RUN, 0, 1).await,
            Err(DurableError::Unknown { .. })
        ));
        assert!(matches!(
            remote.ack_feed_snapshot(RUN, "summary", 0, &snapshot).await,
            Err(DurableError::Conflict)
        ));
    }
}

#[tokio::test]
async fn replay_rejects_duplicate_identity_with_different_uuid_spelling() {
    let root = TempDir::new().unwrap();
    let db = Arc::new(seed(&root).await);
    let client = DurableServiceClient::new(Arc::new(InvalidReply(db, 4)), ns());
    assert!(matches!(
        client.read_feed(RUN, 0, 2).await,
        Err(DurableError::Unknown { .. })
    ));
}

#[tokio::test]
async fn corrupt_or_unrelated_responses_are_unknown() {
    let root = TempDir::new().unwrap();
    let db = Arc::new(seed(&root).await);
    let first = db.read_feed(RUN, 0, 1).await.unwrap().remove(0);
    for n in 0..4 {
        let client = DurableServiceClient::new(Arc::new(InvalidReply(db.clone(), n)), ns());
        assert!(matches!(
            client.read_feed(RUN, 0, 1).await,
            Err(DurableError::Unknown { .. })
        ));
        assert!(matches!(
            client.feed_cursor(RUN, "invoices").await,
            Err(DurableError::Unknown { .. })
        ));
        assert!(matches!(
            client.ack_feed(RUN, "invoices", 1, &first.event_id).await,
            Err(DurableError::Unknown { .. })
        ));
    }
    assert_eq!(db.feed_cursor(RUN, "invoices").await.unwrap(), 0);
}
