use super::*;
use std::path::Path;
mod faults;

const ROOT: &str = "PARROT_SCHEME_ROUTE_STORE";
const TEST: &str = "durable::federation::live::restart::server_process";

fn journal(root: &Path) -> Store {
    let backend = Arc::new(FileDurableServiceStore::new_scoped(root, &namespace("")));
    Store::new(backend, namespace("run-1")).unwrap()
}

async fn source() -> Arc<MemoryCapabilityAuthority> {
    let source = Arc::new(MemoryCapabilityAuthority::default());
    source.publish(&scope(), 0, Some(policy())).await.unwrap();
    source
}

#[tokio::test]
async fn server_process() {
    let Some(root) = std::env::var_os(ROOT) else {
        return;
    };
    let service = Service::restore(journal(Path::new(&root)), "handoff", source().await)
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    println!("ROUTE_READY {}", listener.local_addr().unwrap());
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    serve_tcp(listener, Arc::new(service)).await.unwrap();
}

async fn start(root: &Path) -> (Child, Store) {
    let mut server = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(ROOT, root)
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(server.stdout.take().unwrap()).lines();
    let address = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some((_, addr)) = line.split_once("ROUTE_READY ") {
                return addr.to_string();
            }
        }
        panic!("route was not restored")
    })
    .await
    .unwrap();
    (server, client(TcpDurableServiceTransport::new(address)))
}

#[tokio::test]
async fn persisted_route_recovers_without_caller_credentials_or_vm_state() {
    let root = tempfile::tempdir().unwrap();
    let caps = CapabilitySet::scoped(policy()).unwrap();
    let r = bound(&caps);
    let live = source().await;
    let enroll = || {
        Service::provision(
            journal(root.path()),
            r.clone(),
            live.clone(),
            1,
            caps.clone(),
        )
    };
    let (a, b) = tokio::join!(enroll(), enroll());
    a.unwrap();
    b.unwrap();
    let mut stale = r.clone();
    stale.generation += 1;
    assert!(matches!(
        Service::provision(journal(root.path()), stale, source().await, 1, caps.clone()).await,
        Err(Error::Fenced(_))
    ));
    let (mut first, remote) = start(root.path()).await;
    remote.create(r.clone()).await.unwrap();
    first.kill().await.unwrap();
    let (mut left, a) = start(root.path()).await;
    let (mut right, b) = start(root.path()).await;
    let (a, b) = tokio::join!(
        a.resolve("handoff", 1, complete()),
        b.resolve("handoff", 1, State::Cancelled)
    );
    assert!(
        matches!(
            (&a, &b),
            (Ok(_), Err(Error::Conflict { .. })) | (Err(Error::Conflict { .. }), Ok(_))
        ),
        "{a:?} {b:?}"
    );
    let winner = a.or(b).unwrap();
    left.kill().await.unwrap();
    right.kill().await.unwrap();
    let (mut last, remote) = start(root.path()).await;
    recover(&remote, &r, winner.state == State::Cancelled).await;
    assert_eq!(remote.load("handoff").await.unwrap(), Some(winner));
    last.kill().await.unwrap();
}

#[tokio::test]
async fn restore_rejects_reissued_revision_legacy_route_and_tenant_substitution() {
    let caps = CapabilitySet::scoped(policy()).unwrap();
    let r = bound(&caps);
    let root = tempfile::tempdir().unwrap();
    let store = journal(root.path());
    assert!(matches!(
        Service::restore(store.clone(), "handoff", source().await).await,
        Err(Error::NotFound(_))
    ));
    Service::provision(store.clone(), r.clone(), source().await, 1, caps.clone())
        .await
        .unwrap();
    let wrong = Store::new(
        Arc::new(FileDurableServiceStore::new_scoped(
            root.path(),
            &namespace(""),
        )),
        DurableNamespace::new("scheme-consumer", "runtime-a", "tenant-b", "run-1"),
    )
    .unwrap();
    assert!(Service::restore(wrong, "handoff", source().await)
        .await
        .is_err());
    let changed = Arc::new(MemoryCapabilityAuthority::default());
    let mut old = policy();
    old.policy_version = "p0".into();
    changed.publish(&scope(), 0, Some(old)).await.unwrap();
    changed.publish(&scope(), 1, Some(policy())).await.unwrap();
    assert!(matches!(
        Service::restore(store.clone(), "handoff", changed.clone()).await,
        Err(Error::Fenced(_))
    ));
    assert!(matches!(
        Service::provision(store.clone(), r.clone(), changed, 2, caps.clone()).await,
        Err(Error::Fenced(_))
    ));
    let revoked = source().await;
    revoked.publish(&scope(), 1, None).await.unwrap();
    assert!(matches!(
        Service::restore(store, "handoff", revoked).await,
        Err(Error::Fenced(_))
    ));
    let legacy = local();
    legacy.create(r.clone()).await.unwrap();
    assert!(matches!(
        Service::provision(legacy, r, source().await, 1, caps).await,
        Err(Error::Fenced(_))
    ));
}
