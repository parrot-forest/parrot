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
    if phase == "retired" {
        use tokio::io::AsyncReadExt;
        use tokio_rustls::{rustls, TlsConnector};
        // Trust the promoted server's new root. Only the worker identity
        // is old. A timeout, a closed socket or a local trust error must fail.
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![leaf.into()], PrivateKeyDer::try_from(key).unwrap())
            .unwrap();
        config.alpn_protocols = vec![b"parrot-durable/1".to_vec()];
        let error = tokio::time::timeout(Duration::from_secs(5), async {
            let stream = tokio::net::TcpStream::connect(endpoint).await?;
            let mut tls = TlsConnector::from(Arc::new(config))
                .connect(ServerName::try_from("journal.test").unwrap(), stream)
                .await?;
            tls.read_u8().await
        })
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            matches!(
                error
                    .get_ref()
                    .and_then(|e| e.downcast_ref::<rustls::Error>()),
                Some(rustls::Error::AlertReceived(
                    rustls::AlertDescription::UnknownCA | rustls::AlertDescription::DecryptError
                ))
            ),
            "missing peer certificate alert: {error:?}"
        );
        println!("MTLS_OUTCOME retired-rejected");
        return;
    }
    let transport = Transport::new(
        endpoint,
        ServerName::try_from("journal.test").unwrap(),
        roots,
        vec![leaf.into()],
        PrivateKeyDer::try_from(key).unwrap(),
    )
    .unwrap();
    if let Some(case) = phase.strip_prefix("expiry-") {
        let (when, operation) = case.split_once('-').unwrap();
        let mut ns = namespace("");
        ns.application_id.clone_from(&expected.application_id);
        let mut run = ns.clone();
        run.run_id.clone_from(&expected.run_id);
        let remote = Store::new(
            Arc::new(DurableServiceClient::new(Arc::new(transport), ns)),
            run,
        )
        .unwrap();
        let result = match operation {
            "create" => remote.create(expected).await,
            "resolve" => remote.resolve("handoff", 1, complete()).await.map(|_| ()),
            "cancel" => remote
                .resolve("handoff", 1, State::Cancelled)
                .await
                .map(|_| ()),
            _ => panic!("unexpected mutation"),
        };
        let outcome = match (when, result) {
            ("before", Err(Error::Fenced(_))) => "fenced",
            (
                "after",
                Err(Error::Unknown {
                    request_id, reason, ..
                }),
            ) if request_id.starts_with("durable-client-")
                && reason == "continuation authorization changed during commit" =>
            {
                "unknown"
            }
            other => panic!("unexpected acknowledgement: {other:?}"),
        };
        assert!(matches!(
            remote.load("handoff").await,
            Err(Error::Fenced(_))
        ));
        println!("MTLS_OUTCOME {outcome}");
        return;
    }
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
    if std::env::var_os("PARROT_MTLS_SOCKET").is_some() {
        assert_eq!(std::env::consts::OS, "linux");
        assert!(matches!(phase.as_str(), "restore" | "denied"));
        let direct: bool = sqlx::query_scalar(
            "select inet_server_addr() is null and not pg_is_in_recovery()
                and current_setting('port') = '55434'",
        )
        .fetch_one(db.pool())
        .await
        .unwrap();
        assert!(direct);
        println!("MTLS_BACKEND linux promoted unix");
    }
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
    #[cfg(unix)]
    if let Some(path) = std::env::var_os("PARROT_MTLS_SOCKET") {
        let private = tokio::net::UnixListener::bind(path).unwrap();
        let address = socket.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut from, _)) = private.accept().await {
                tokio::spawn(async move {
                    let mut to = tokio::net::TcpStream::connect(address).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                });
            }
        });
    }
    println!("MTLS_READY {}", socket.local_addr().unwrap());
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    MtlsDurableServer::new(config)
        .serve(socket, Default::default(), &CancellationHandle::new())
        .await
        .unwrap();
}
