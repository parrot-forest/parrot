use super::*;
use parrot_orchestration_scheme_adapter::SchemeDispatchReceipt;
use std::path::Path;
mod deadline_tests;
mod dispatch;
mod faults;
mod settlement;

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

async fn dispatch_authority() -> (CapabilitySet, Arc<MemoryCapabilityAuthority>) {
    let mut policy = policy();
    policy.grants[0].operations.insert("dispatch".into());
    policy.grants[0].operations.insert("reconcile".into());
    let authority = Arc::new(MemoryCapabilityAuthority::default());
    authority
        .publish(&scope(), 0, Some(policy.clone()))
        .await
        .unwrap();
    (CapabilitySet::scoped(policy).unwrap(), authority)
}

async fn dispatch_route(store: &Store) -> (Service, Record, Arc<MemoryCapabilityAuthority>) {
    let (caps, authority) = dispatch_authority().await;
    let record = bound(&caps);
    let service = Service::provision(store.clone(), record.clone(), authority.clone(), 1, caps)
        .await
        .unwrap();
    store.create(record.clone()).await.unwrap();
    (service, record, authority)
}

#[tokio::test]
async fn dispatch_once_allows_one_worker_and_replays_into_a_new_vm() {
    let root = tempfile::tempdir().unwrap();
    let store = journal(root.path());
    let (first, expected, authority) = dispatch_route(&store).await;
    let second = Service::restore(journal(root.path()), "handoff", authority.clone())
        .await
        .unwrap();
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let submit = |r: Record, remaining: Duration| {
        assert_eq!(r, expected);
        assert!(!remaining.is_zero());
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async {
            tokio::task::yield_now().await;
            Ok(complete())
        }
    };
    let (a, b) = tokio::join!(first.dispatch_once(submit), second.dispatch_once(submit));
    assert_ne!(a.is_ok(), b.is_ok(), "{a:?} {b:?}");
    assert_eq!(a.or(b).unwrap().state, complete());
    let restored = Service::restore(journal(root.path()), "handoff", authority)
        .await
        .unwrap();
    assert!(restored.dispatch_once(submit).await.is_err());
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    recover(&journal(root.path()), &expected, false).await;
}

#[tokio::test]
async fn dispatch_once_two_recovery_processes_share_one_claim() {
    const WORK: &str = "PARROT_SCHEME_DISPATCH_TEST_ROOT";
    if let Some(dir) = std::env::var_os(WORK) {
        let root = Path::new(&dir);
        let (_, live) = dispatch_authority().await;
        let service = Service::restore(journal(root), "handoff", live)
            .await
            .unwrap();
        std::fs::write(root.join(format!("ready-{}", std::process::id())), b"").unwrap();
        while !root.join("start").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let result = service
            .dispatch_once(|pending, _| async move {
                use std::io::Write;
                let mut ledger = std::fs::OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open(root.join("ledger"))
                    .unwrap();
                writeln!(ledger, "{}", pending.operation_id).unwrap();
                ledger.sync_all().unwrap();
                Ok(complete())
            })
            .await;
        match result {
            Ok(record) => assert_eq!(record.state, complete()),
            Err(Error::OutcomeUnknown { .. } | Error::Invalid(_)) => (),
            other => panic!("unexpected dispatch result {other:?}"),
        }
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let store = journal(root.path());
    let (_, record, _) = dispatch_route(&store).await;
    let launch = || {
        Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "durable::federation::live::restart::dispatch_once_two_recovery_processes_share_one_claim"])
        .env(WORK, root.path()).kill_on_drop(true).stdout(std::process::Stdio::piped()).spawn().unwrap()
    };
    let workers = [launch(), launch()];
    tokio::time::timeout(Duration::from_secs(15), async {
        for worker in &workers {
            let ready = root.path().join(format!("ready-{}", worker.id().unwrap()));
            while !ready.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        std::fs::write(root.path().join("start"), b"").unwrap();
        for worker in workers {
            let output = worker.wait_with_output().await.unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stdout)
            );
        }
    })
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.path().join("ledger")).unwrap(),
        format!("{}\n", record.operation_id)
    );
    recover(&store, &record, false).await;
}

#[tokio::test]
async fn dispatch_once_requires_a_live_dispatch_grant() {
    let store = local();
    let caps = CapabilitySet::scoped(policy()).unwrap();
    let record = bound(&caps);
    let service = Service::provision(store.clone(), record.clone(), source().await, 1, caps)
        .await
        .unwrap();
    store.create(record.clone()).await.unwrap();
    assert!(matches!(
        service
            .dispatch_once(|_, _| async { panic!("unauthorized") })
            .await,
        Err(Error::Fenced(_))
    ));
    assert_eq!(store.load("handoff").await.unwrap(), Some(record));
}

#[tokio::test]
async fn dispatch_once_keeps_claim_after_a_worker_is_dropped() {
    let root = tempfile::tempdir().unwrap();
    let store = journal(root.path());
    let (service, record, authority) = dispatch_route(&store).await;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(async move {
        service
            .dispatch_once(|_, _| async move {
                tx.send(()).unwrap();
                std::future::pending().await
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .unwrap()
        .unwrap();
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let recovered = Service::restore(journal(root.path()), "handoff", authority)
        .await
        .unwrap();
    assert!(
        matches!(recovered.dispatch_once(|_, _| async { panic!("redispatch") }).await,
        Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == record.operation_id)
    );
    assert_eq!(store.load("handoff").await.unwrap(), Some(record));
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
