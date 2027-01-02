use super::*;
use parrot_orchestration_durable::service::{
    mtls::{
        CertificateDer, MtlsDurableServer, MtlsDurableServiceCredentials,
        MtlsDurableServicePoolTransport as PoolTransport,
        MtlsDurableServiceTransport as Transport, MtlsServiceConfig,
        PrivateKeyDer, RootCertStore, ServerName, StaticMtlsDurableServiceCredentialProvider,
    },
    DurableServiceEndpoint, DurableServiceServerConfig, StaticDurableServiceDiscovery,
};
use parrot_orchestration_runtime::CancellationHandle;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tokio::sync::Notify;
#[cfg(feature = "postgres-contracts")]
mod policy;
mod promotion;
mod restart_tls;

struct Ca {
    root: CertificateDer<'static>,
    roots: RootCertStore,
    issuer: Issuer<'static, KeyPair>,
}
struct Identity(CertificateDer<'static>, PrivateKeyDer<'static>);

impl Ca {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let mut roots = RootCertStore::empty();
        let root = params.self_signed(&key).unwrap().der().clone();
        roots.add(root.clone()).unwrap();
        Self {
            root,
            roots,
            issuer: Issuer::new(params, key),
        }
    }

    fn issue(&self, name: &str) -> Identity {
        let key = KeyPair::generate().unwrap();
        let leaf = CertificateParams::new(vec![name.into()])
            .unwrap()
            .signed_by(&key, &self.issuer)
            .unwrap();
        Identity(
            leaf.der().clone(),
            PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
        )
    }

    fn transport(&self, addr: &str, peer: &Identity, name: &'static str) -> Transport {
        Transport::new(
            addr,
            ServerName::try_from(name).unwrap(),
            self.roots.clone(),
            vec![peer.0.clone()],
            peer.1.clone_key(),
        )
        .unwrap()
    }

    fn config(
        &self,
        peer: &Identity,
        handler: Arc<dyn DurableServiceHandler>,
    ) -> MtlsServiceConfig {
        let server = self.issue("journal.test");
        MtlsServiceConfig::new(self.roots.clone(), vec![server.0], server.1)
            .unwrap()
            .with_route(&peer.0, namespace(""), handler)
            .unwrap()
    }
}

async fn live(store: &Store) -> (Record, Arc<Service>, Arc<MemoryCapabilityAuthority>) {
    let authority = Arc::new(MemoryCapabilityAuthority::default());
    authority
        .publish(&scope(), 0, Some(policy()))
        .await
        .unwrap();
    let caps = CapabilitySet::scoped(policy()).unwrap();
    let expected = bound(&caps);
    let handler = Service::new(store.clone(), expected.clone())
        .unwrap()
        .with_live_authority(authority.clone(), 1, caps)
        .unwrap();
    (expected, Arc::new(handler), authority)
}

async fn launch(
    server: MtlsDurableServer,
    limits: DurableServiceServerConfig,
) -> (String, CancellationHandle, tokio::task::JoinHandle<()>) {
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap().to_string();
    let stop = CancellationHandle::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move { server.serve(socket, limits, &cancel).await.unwrap() });
    (addr, stop, task)
}

#[tokio::test]
async fn mtls_replica_pool_fails_over_before_the_application_frame() {
    let journal = local();
    let (expected, handler, _) = live(&journal).await;
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead.local_addr().unwrap().to_string();
    drop(dead);
    let server = MtlsDurableServer::new(ca.config(&peer, handler));
    let (live_addr, stop, task) = launch(server, Default::default()).await;
    let transport = PoolTransport::new(
        [dead_addr, live_addr],
        ServerName::try_from("journal.test").unwrap(),
        ca.roots.clone(),
        vec![peer.0.clone()],
        peer.1.clone_key(),
    )
    .unwrap();
    client(transport).create(expected).await.unwrap();
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn mtls_replica_pool_refreshes_authenticated_discovery() {
    let journal = local();
    let (expected, handler, _) = live(&journal).await;
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead.local_addr().unwrap().to_string();
    drop(dead);
    let server = MtlsDurableServer::new(ca.config(&peer, handler));
    let (live_addr, stop, task) = launch(server, Default::default()).await;
    let discovery = Arc::new(
        StaticDurableServiceDiscovery::new([
            DurableServiceEndpoint::new(dead_addr, 10, 1).unwrap(),
            DurableServiceEndpoint::new(live_addr, 20, 2).unwrap(),
        ])
        .unwrap(),
    );
    let transport = PoolTransport::from_discovery(
        discovery,
        ServerName::try_from("journal.test").unwrap(),
        ca.roots.clone(),
        vec![peer.0.clone()],
        peer.1.clone_key(),
    )
    .unwrap();
    client(transport).create(expected).await.unwrap();
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn mtls_replica_pool_health_probe_confirms_ready_backend() {
    let journal = local();
    let (expected, handler, _) = live(&journal).await;
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let probe_handler = Arc::new(HealthProbeHandler { inner: handler });
    let server = MtlsDurableServer::new(ca.config(&peer, probe_handler));
    let (live_addr, stop, task) = launch(server, Default::default()).await;
    let discovery = Arc::new(
        StaticDurableServiceDiscovery::new([DurableServiceEndpoint::new(live_addr, 1, 7).unwrap()])
            .unwrap(),
    );
    let transport = PoolTransport::from_discovery(
        discovery,
        ServerName::try_from("journal.test").unwrap(),
        ca.roots.clone(),
        vec![peer.0.clone()],
        peer.1.clone_key(),
    )
    .unwrap();
    let raw = DurableServiceClient::new(Arc::new(transport.clone()), namespace(""));
    let health = raw.health().await.unwrap();
    assert!(health.ready);
    assert_eq!(health.protocol_version, 1);
    client(transport).create(expected).await.unwrap();
    stop.cancel();
    task.await.unwrap();
}

struct HealthProbeHandler {
    inner: Arc<Service>,
}

#[async_trait::async_trait]
impl DurableServiceHandler for HealthProbeHandler {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        if matches!(request.operation, DurableServiceOperation::Health) {
            return DurableServiceResponse {
                version: parrot_orchestration_durable::service::DURABLE_SERVICE_PROTOCOL_VERSION,
                request_id: request.request_id,
                result: Ok(parrot_orchestration_durable::service::DurableServiceValue::Health(
                    parrot_orchestration_durable::service::DurableServiceHealth {
                        protocol_version:
                            parrot_orchestration_durable::service::DURABLE_SERVICE_PROTOCOL_VERSION,
                        ready: true,
                    },
                )),
            };
        }
        self.inner.handle(request).await
    }
}

#[tokio::test]
async fn mtls_replica_pool_reloads_credentials_and_rejects_generation_rollback() {
    let journal = local();
    let (expected, handler, _) = live(&journal).await;
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let server = MtlsDurableServer::new(ca.config(&peer, handler));
    let (addr, stop, task) = launch(server, Default::default()).await;
    let provider = Arc::new(
        StaticMtlsDurableServiceCredentialProvider::new(MtlsDurableServiceCredentials {
            generation: 1,
            roots: ca.roots.clone(),
            chain: vec![peer.0.clone()],
            key: peer.1.clone_key(),
        })
        .unwrap(),
    );
    let transport = PoolTransport::from_credentials(
        [addr],
        ServerName::try_from("journal.test").unwrap(),
        provider.clone(),
    )
    .unwrap();
    client(transport).create(expected).await.unwrap();
    provider
        .replace(MtlsDurableServiceCredentials {
            generation: 1,
            roots: ca.roots.clone(),
            chain: vec![peer.0.clone()],
            key: peer.1.clone_key(),
        })
        .unwrap();
    let replacement = ca.issue("worker.test");
    assert!(matches!(
        provider.replace(MtlsDurableServiceCredentials {
            generation: 1,
            roots: ca.roots.clone(),
            chain: vec![replacement.0],
            key: replacement.1,
        }),
        Err(DurableError::Conflict)
    ));
    assert!(matches!(
        provider.replace(MtlsDurableServiceCredentials {
            generation: 0,
            roots: ca.roots,
            chain: vec![peer.0],
            key: peer.1,
        }),
        Err(DurableError::Fenced)
    ));
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn only_bound_certificate_scope_and_operation_reach_the_journal() {
    let journal = local();
    let (expected, handler, source) = live(&journal).await;
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let other = ca.issue("worker.test");
    assert!(ca
        .config(&peer, handler.clone())
        .with_route(&peer.0, namespace(""), handler.clone())
        .is_err());
    let server = MtlsDurableServer::new(ca.config(&peer, handler));
    let (addr, stop, task) = launch(server, Default::default()).await;
    let unauthorized = client(ca.transport(&addr, &other, "journal.test"));
    assert!(matches!(
        unauthorized.create(expected.clone()).await,
        Err(Error::Fenced(_))
    ));
    for transport in [
        ca.transport(&addr, &Ca::new().issue("other.test"), "journal.test"),
        ca.transport(&addr, &peer, "wrong.test"),
        Ca::new().transport(&addr, &peer, "journal.test"),
    ] {
        assert!(matches!(
            client(transport).create(expected.clone()).await,
            Err(Error::Unknown { .. })
        ));
    }
    let transport = ca.transport(&addr, &peer, "journal.test");
    for mut ns in [namespace(""), namespace("run-1")] {
        if ns.run_id.is_empty() {
            ns.tenant_id = "tenant-b".into();
        }
        let remote = Store::new(
            Arc::new(DurableServiceClient::new(Arc::new(transport.clone()), ns)),
            namespace("run-1"),
        )
        .unwrap();
        assert!(matches!(
            remote.create(expected.clone()).await,
            Err(Error::Fenced(_))
        ));
    }
    let raw = DurableServiceClient::new(Arc::new(transport.clone()), namespace(""));
    assert!(matches!(
        raw.read("private").await,
        Err(DurableError::Fenced)
    ));
    assert!(journal.load("handoff").await.unwrap().is_none());
    let worker = client(transport);
    worker.create(expected.clone()).await.unwrap();
    source.publish(&scope(), 1, None).await.unwrap();
    assert!(matches!(
        worker.resolve("handoff", 1, complete()).await,
        Err(Error::Fenced(_))
    ));
    assert_eq!(journal.load("handoff").await.unwrap(), Some(expected));
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn rejects_plaintext_missing_client_certificate_and_missing_or_wrong_alpn() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::{rustls, TlsConnector};

    let store = local();
    let (expected, handler, _) = live(&store).await;
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let server = MtlsDurableServer::new(ca.config(&peer, handler));
    let (addr, stop, task) = launch(server, Default::default()).await;
    let plain = client(TcpDurableServiceTransport::new(&addr));
    assert!(matches!(
        plain.create(expected.clone()).await,
        Err(Error::Unknown { .. })
    ));

    // A TLS 1.3 client can finish its local handshake before receiving the
    // server's alert. Check for an application reply as well.
    let bytes = serde_json::to_vec(&DurableServiceRequest {
        version: 1,
        request_id: "probe".into(),
        namespace: namespace(""),
        operation: DurableServiceOperation::EventRead {
            run_id: "private".into(),
        },
    })
    .unwrap();
    for (authenticated, protocol) in [
        (false, "parrot-durable/1"),
        (true, ""),
        (true, "unrelated/1"),
        (true, "parrot-durable/1"),
    ] {
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let builder = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(ca.roots.clone());
        let mut config = if authenticated {
            builder
                .with_client_auth_cert(vec![peer.0.clone()], peer.1.clone_key())
                .unwrap()
        } else {
            builder.with_no_client_auth()
        };
        if !protocol.is_empty() {
            config.alpn_protocols.push(protocol.as_bytes().to_vec());
        }
        let tcp = tokio::net::TcpStream::connect(&addr).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let mut tls = TlsConnector::from(Arc::new(config))
                .connect(ServerName::try_from("journal.test").unwrap(), tcp)
                .await?;
            tls.write_u32(bytes.len() as u32).await?;
            tls.write_all(&bytes).await?;
            tls.flush().await?;
            tls.read_u32().await
        })
        .await
        .unwrap();
        // The authorized control reaches the handler and gets a Fenced frame.
        assert_eq!(
            result.is_ok(),
            authenticated && protocol == "parrot-durable/1"
        );
    }
    assert!(store.load("handoff").await.unwrap().is_none());
    stop.cancel();
    task.await.unwrap();
}

struct PauseAfterWrite {
    inner: Arc<Service>,
    committed: Notify,
    release: Notify,
}

#[async_trait::async_trait]
impl DurableServiceHandler for PauseAfterWrite {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        let terminal = matches!(
            request.operation,
            DurableServiceOperation::EventAppendBatchIf {
                expected_sequence: 1,
                ..
            }
        );
        let reply = self.inner.handle(request).await;
        if terminal && reply.result.is_ok() {
            self.committed.notify_one();
            self.release.notified().await;
        }
        reply
    }
}

#[tokio::test]
async fn certificate_rotation_after_commit_requires_lookup_and_exact_vm_replay() {
    let journal = local();
    let (expected, handler, _) = live(&journal).await;
    let ca = Ca::new();
    let old = ca.issue("worker.test");
    let new = ca.issue("worker.test");
    let gate = Arc::new(PauseAfterWrite {
        inner: handler.clone(),
        committed: Notify::new(),
        release: Notify::new(),
    });
    let server = MtlsDurableServer::new(ca.config(&old, gate.clone()));
    let (addr, stop, task) = launch(server.clone(), Default::default()).await;
    let worker = client(ca.transport(&addr, &old, "journal.test"));
    worker.create(expected.clone()).await.unwrap();
    let rotate = async {
        tokio::time::timeout(Duration::from_secs(3), gate.committed.notified())
            .await
            .unwrap();
        server.rotate(ca.config(&new, handler.clone()));
        gate.release.notify_one();
    };
    let (reply, ()) = tokio::join!(worker.resolve("handoff", 1, complete()), rotate);
    assert!(
        matches!(reply, Err(Error::Unknown { request_id, .. }) if request_id.starts_with("durable-client-"))
    );
    assert!(matches!(
        worker.load("handoff").await,
        Err(Error::Fenced(_))
    ));
    let replacement = client(ca.transport(&addr, &new, "journal.test"));
    recover(&replacement, &expected, false).await;
    let rotated = Ca::new();
    let current = rotated.issue("worker.test");
    server.rotate(rotated.config(&current, handler));
    assert!(matches!(
        replacement.load("handoff").await,
        Err(Error::Unknown { .. })
    ));
    let updated = client(rotated.transport(&addr, &current, "journal.test"));
    recover(&updated, &expected, false).await;
    assert_eq!(journal.load("handoff").await.unwrap().unwrap().version, 2);
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn handshake_timeout_frees_the_slot_and_shutdown_drains_the_admitted_request() {
    use tokio::io::AsyncReadExt;
    let journal = local();
    let (expected, handler, _) = live(&journal).await;
    let ca = Ca::new();
    let peer = ca.issue("worker.test");
    let gate = Arc::new(PauseAfterWrite {
        inner: handler,
        committed: Notify::new(),
        release: Notify::new(),
    });
    let server = MtlsDurableServer::new(ca.config(&peer, gate.clone()));
    let (addr, stop, task) = launch(
        server,
        DurableServiceServerConfig {
            max_connections: 1,
            request_timeout: Duration::from_secs(2),
            max_frame_bytes: parrot_orchestration_durable::service::DURABLE_SERVICE_MAX_FRAME_BYTES,
        },
    )
    .await;
    let mut idle = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let mut buf = [0; 1];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), idle.read(&mut buf))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let worker = client(ca.transport(&addr, &peer, "journal.test"));
    worker.create(expected).await.unwrap();
    let drain = async {
        tokio::time::timeout(Duration::from_secs(3), gate.committed.notified())
            .await
            .unwrap();
        assert!(matches!(
            worker.load("handoff").await,
            Err(Error::Unknown { .. })
        ));
        stop.cancel();
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        gate.release.notify_one();
    };
    let (reply, ()) = tokio::join!(worker.resolve("handoff", 1, complete()), drain);
    assert_eq!(reply.unwrap().state, complete());
    task.await.unwrap();
    assert_eq!(journal.load("handoff").await.unwrap().unwrap().version, 2);
}
