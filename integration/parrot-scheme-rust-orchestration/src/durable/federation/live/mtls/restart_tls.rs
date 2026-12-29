use super::*;
use std::path::Path;
use tokio::io::AsyncWriteExt;

const ROOT: &str = "PARROT_SCHEME_MTLS_TEST_STORE";
const TEST: &str = "durable::federation::live::mtls::restart_tls::commit_boundary";

fn journal(root: &Path) -> Store {
    let backend = Arc::new(FileDurableServiceStore::new_scoped(root, &namespace("")));
    Store::new(backend, namespace("run-1")).unwrap()
}

async fn authority() -> Arc<MemoryCapabilityAuthority> {
    let source = Arc::new(MemoryCapabilityAuthority::default());
    source.publish(&scope(), 0, Some(policy())).await.unwrap();
    source
}

async fn serve(root: &Path) {
    // Ephemeral test credentials arrive only through the parent's private pipe.
    let [root_der, leaf, key, worker]: [Vec<u8>; 4] =
        serde_json::from_reader(std::io::stdin().lock()).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(root_der.into()).unwrap();
    let service = Service::restore(journal(root), "handoff", authority().await)
        .await
        .unwrap();
    let route = CrashService {
        inner: service,
        fault: std::env::var(CRASH_AT).unwrap(),
    };
    let config = MtlsServiceConfig::new(
        roots,
        vec![leaf.into()],
        PrivateKeyDer::try_from(key).unwrap(),
    )
    .unwrap()
    .with_route(&worker.into(), namespace(""), Arc::new(route))
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    println!("MTLS_READY {}", listener.local_addr().unwrap());
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    MtlsDurableServer::new(config)
        .serve(listener, Default::default(), &CancellationHandle::new())
        .await
        .unwrap();
}

async fn start(root: &Path, fault: &str) -> (Child, Store) {
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let server = ca.issue("journal.test");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(ROOT, root)
        .env(CRASH_AT, fault)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let credentials = serde_json::to_vec(&[
        ca.root.as_ref(),
        server.0.as_ref(),
        server.1.secret_der(),
        peer.0.as_ref(),
    ])
    .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let address = tokio::time::timeout(Duration::from_secs(10), async {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&credentials)
            .await
            .unwrap();
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some((_, addr)) = line.split_once("MTLS_READY ") {
                return addr.to_owned();
            }
        }
        panic!("mTLS service did not restore its route")
    })
    .await
    .unwrap();
    (child, client(ca.transport(&address, &peer, "journal.test")))
}

#[tokio::test]
async fn commit_boundary() {
    if let Some(root) = std::env::var_os(ROOT) {
        return serve(Path::new(&root)).await;
    }
    for (fault, exit) in [("journal-before", 87), ("journal-after", 88)] {
        let root = tempfile::tempdir().unwrap();
        let caps = CapabilitySet::scoped(policy()).unwrap();
        let expected = bound(&caps);
        let store = journal(root.path());
        Service::provision(store.clone(), expected.clone(), authority().await, 1, caps)
            .await
            .unwrap();
        let (mut first, worker) = start(root.path(), fault).await;
        worker.create(expected.clone()).await.unwrap();
        let response = worker.resolve("handoff", 1, complete()).await;
        assert!(matches!(response,
            Err(Error::Unknown { request_id, .. }) if request_id.starts_with("durable-client-")
        ));
        let status = tokio::time::timeout(Duration::from_secs(5), first.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.code(), Some(exit));
        let (mut second, restored) = start(root.path(), "").await;
        let record = restored.load("handoff").await.unwrap().unwrap();
        assert_eq!(store.load("handoff").await.unwrap(), Some(record.clone()));
        if exit == 87 {
            assert_eq!(record, expected);
        } else {
            assert_eq!(record.state, complete());
            recover(&restored, &expected, false).await;
        }
        second.kill().await.unwrap();
    }
}
