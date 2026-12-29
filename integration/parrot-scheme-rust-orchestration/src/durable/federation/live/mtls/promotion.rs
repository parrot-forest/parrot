//! Driven by tools/orchestration_scheme_mtls.py on isolated test clusters.
use super::*;

#[tokio::test]
#[ignore = "requires the mTLS promotion controller"]
async fn worker() {
    let endpoint = std::env::var("PARROT_SCHEME_FEDERATION_ENDPOINT").unwrap();
    let phase = std::env::var("PARROT_MTLS_PHASE").unwrap();
    let (root, leaf, key, expected): (Vec<u8>, Vec<u8>, Vec<u8>, Record) =
        serde_json::from_reader(std::io::stdin().lock()).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(root.into()).unwrap();
    let transport = Transport::new(
        endpoint,
        ServerName::try_from("journal.test").unwrap(),
        roots,
        vec![leaf.into()],
        PrivateKeyDer::try_from(key).unwrap(),
    )
    .unwrap();
    let remote = client(transport);
    match phase.as_str() {
        "owner" => {
            remote.create(expected.clone()).await.unwrap();
            let reply = remote.resolve("handoff", 1, complete()).await;
            assert!(
                matches!(reply, Err(Error::Unknown { request_id, .. }) if request_id.starts_with("durable-client-"))
            );
            println!("MTLS_OUTCOME unknown");
        }
        "pending" => {
            assert_eq!(
                remote.load("handoff").await.unwrap(),
                Some(expected.clone())
            );
            let vm = suspended_vm();
            let token = vm.pending_operation().unwrap();
            assert!(!replay_stored_continuation(&remote, &expected, &token)
                .await
                .unwrap());
            assert!(matches!(
                token.state(),
                parrot_scheme_rust::PendingState::Pending
            ));
            println!("MTLS_OUTCOME pending");
        }
        "complete" => {
            recover(&remote, &expected, false).await;
            println!("MTLS_OUTCOME recovered 2/3");
        }
        _ => panic!("unknown worker phase"),
    }
}

#[cfg(feature = "postgres-contracts")]
#[tokio::test]
#[ignore = "requires the mTLS promotion controller"]
async fn server() {
    use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
    let phase = std::env::var("PARROT_MTLS_PHASE").unwrap();
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let db =
        PostgresAtomicDurableStore::new(sqlx::PgPool::connect(&url).await.unwrap(), namespace(""));
    let authority = Arc::new(db.capability_authority());
    if phase == "owner" {
        db.migrate().await.unwrap();
        authority
            .publish(&scope(), 0, Some(policy()))
            .await
            .unwrap();
    }
    let store = Store::new(Arc::new(db), namespace("run-1")).unwrap();
    if phase == "revoke" || phase == "reissue" {
        authority.publish(&scope(), 1, None).await.unwrap();
        if phase == "reissue" {
            let mut replacement = policy();
            replacement.policy_version = "p2".into();
            authority
                .publish(&scope(), 2, Some(replacement))
                .await
                .unwrap();
        }
        println!("MTLS_POLICY {phase}");
        return;
    }
    if phase == "denied" {
        assert!(matches!(
            Service::restore(store, "handoff", authority).await,
            Err(Error::Fenced(_))
        ));
        println!("MTLS_POLICY denied");
        return;
    }
    let caps = CapabilitySet::scoped(policy()).unwrap();
    let (handler, expected) = if phase == "owner" {
        let pending = bound(&caps);
        let service = Service::provision(store.clone(), pending.clone(), authority, 1, caps)
            .await
            .unwrap();
        (service, Some(pending))
    } else {
        assert_eq!(phase, "restore");
        (
            Service::restore(store, "handoff", authority).await.unwrap(),
            None,
        )
    };
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let config = ca.config(
        &peer,
        Arc::new(CrashService {
            inner: handler,
            fault: std::env::var(CRASH_AT).unwrap(),
        }),
    );
    // The controller creates a private directory per cycle. Only the client
    // identity is exported. The signing and server keys stay in this process.
    let credentials = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(std::env::var_os("PARROT_MTLS_CLIENT").unwrap())
        .unwrap();
    serde_json::to_writer(
        credentials,
        &(
            ca.root.as_ref(),
            peer.0.as_ref(),
            peer.1.secret_der(),
            expected,
        ),
    )
    .unwrap();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    println!("MTLS_READY {}", socket.local_addr().unwrap());
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    MtlsDurableServer::new(config)
        .serve(socket, Default::default(), &CancellationHandle::new())
        .await
        .unwrap();
}
