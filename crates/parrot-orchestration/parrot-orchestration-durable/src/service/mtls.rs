//! Mutually authenticated transport for one bounded Durable Service exchange.
//! The host binds each approved leaf certificate to one exact namespace and
//! one handler. Route registration is independent of CA chain validation.
//!
//! Enable `service-mtls` on `parrot-orchestration-durable`. Supply separate
//! identities for each role and load keys from the deployment's secret store.
//! Use a handler that restricts the operations and embedded identifiers the
//! caller can access. A certificate binding validates only the wire namespace.
//!
//! ```no_run
//! use parrot_orchestration_durable::service::{
//!     mtls::*, DurableServiceClient, DurableServiceHandler,
//! };
//! use parrot_orchestration_runtime::{CancellationHandle, DurableNamespace, EventStore};
//! use std::sync::Arc;
//! use tokio::net::TcpListener;
//!
//! # type Chain = Vec<CertificateDer<'static>>;
//! # async fn example(listener: TcpListener, dns: ServerName<'static>, endpoint: String,
//! #     client_roots: RootCertStore, server_roots: RootCertStore,
//! #     server_chain: Chain, server_key: PrivateKeyDer<'static>,
//! #     worker_chain: Chain, worker_key: PrivateKeyDer<'static>,
//! #     handler: Arc<dyn DurableServiceHandler>,
//! # ) -> Result<(), Box<dyn std::error::Error>> {
//! let scope = DurableNamespace::new("billing", "primary", "tenant-1", "run-42");
//! let config = MtlsServiceConfig::new(client_roots, server_chain, server_key)?
//!     .with_route(&worker_chain[0], scope.clone(), handler)?;
//! let server = MtlsDurableServer::new(config);
//! let transport = MtlsDurableServiceTransport::new(
//!     endpoint, dns, server_roots, worker_chain, worker_key,
//! )?;
//! let client = DurableServiceClient::new(Arc::new(transport), scope);
//! let stop = CancellationHandle::new();
//! let (served, result) = tokio::join!(
//!     server.serve(listener, Default::default(), &stop),
//!     async {
//!         let result = client.read("run-42").await;
//!         stop.cancel();
//!         result
//!     },
//! );
//! served?;
//! let events = result?;
//! # Ok(())
//! # }
//! ```
use super::*;
use parrot_orchestration_runtime::CancellationHandle;
pub use rustls::{
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
    RootCertStore,
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io};
use tokio::{sync::watch, task::JoinSet};
use tokio_rustls::{rustls, TlsAcceptor, TlsConnector};

const ALPN: &[u8] = b"parrot-durable/1";

fn invalid() -> DurableError {
    DurableError::Store("invalid durable service TLS configuration".into())
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    // Match parrot-remote. A host-installed provider takes precedence over
    // the ring-only fallback for builds without a global TLS provider.
    #[allow(deprecated)]
    rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()))
}

/// A fixed endpoint and client identity. Replace the transport when rotating
/// credentials. Every request authenticates both peers on a fresh connection.
#[derive(Clone)]
pub struct MtlsDurableServiceTransport {
    endpoint: String,
    name: ServerName<'static>,
    connector: TlsConnector,
    timeout: Duration,
}

impl MtlsDurableServiceTransport {
    pub fn new(
        endpoint: impl Into<String>,
        name: ServerName<'static>,
        roots: RootCertStore,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Self, DurableError> {
        let endpoint = endpoint.into();
        if roots.is_empty() || endpoint.trim().is_empty() {
            return Err(invalid());
        }
        let mut config = rustls::ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| invalid())?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(|_| invalid())?;
        config.alpn_protocols = vec![ALPN.to_vec()];
        config.resumption = rustls::client::Resumption::disabled();
        Ok(Self {
            endpoint,
            name,
            connector: Arc::new(config).into(),
            timeout: Duration::from_secs(10),
        })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

#[async_trait]
impl DurableServiceTransport for MtlsDurableServiceTransport {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let unknown = || DurableError::Unknown {
            operation_id: request.request_id.clone(),
            reason: "unconfirmed durable service TLS exchange".into(),
        };
        let bytes = serde_json::to_vec(&request)
            .map_err(|_| DurableError::Store("durable service encoding failed".into()))?;
        if bytes.len() > DURABLE_SERVICE_MAX_FRAME_BYTES {
            return Err(DurableError::Conflict);
        }
        tokio::time::timeout(self.timeout, async {
            let tcp = TcpStream::connect(&self.endpoint)
                .await
                .map_err(|_| unknown())?;
            let mut tls = self
                .connector
                .connect(self.name.clone(), tcp)
                .await
                .map_err(|_| unknown())?;
            if tls.get_ref().1.alpn_protocol() != Some(ALPN) {
                return Err(unknown());
            }
            write_frame(&mut tls, &bytes).await.map_err(|_| unknown())?;
            let reply = read_frame(&mut tls).await.map_err(|_| unknown())?;
            let response: DurableServiceResponse =
                serde_json::from_slice(&reply).map_err(|_| unknown())?;
            if response.version != DURABLE_SERVICE_PROTOCOL_VERSION
                || response.request_id != request.request_id
            {
                return Err(unknown());
            }
            Ok(response)
        })
        .await
        .map_err(|_| unknown())?
    }
}

struct Route {
    namespace: DurableNamespace,
    handler: Arc<dyn DurableServiceHandler>,
}

/// Construct a complete trust configuration before installing it atomically.
/// An empty route table denies all callers, including CA-authenticated peers.
pub struct MtlsServiceConfig {
    acceptor: TlsAcceptor,
    routes: BTreeMap<[u8; 32], Route>,
}

impl MtlsServiceConfig {
    pub fn new(
        client_roots: RootCertStore,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Self, DurableError> {
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(client_roots),
            provider(),
        )
        .build()
        .map_err(|_| invalid())?;
        let mut config = rustls::ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| invalid())?
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)
            .map_err(|_| invalid())?;
        config.alpn_protocols = vec![ALPN.to_vec()];
        config.send_tls13_tickets = 0;
        Ok(Self {
            acceptor: Arc::new(config).into(),
            routes: BTreeMap::new(),
        })
    }

    /// A blank run ID matches only a blank wire run ID. In that case the
    /// selected handler must validate each operation's embedded run or stream.
    pub fn with_route(
        mut self,
        leaf: &CertificateDer<'_>,
        namespace: DurableNamespace,
        handler: Arc<dyn DurableServiceHandler>,
    ) -> Result<Self, DurableError> {
        if [
            &namespace.application_id,
            &namespace.runtime_id,
            &namespace.tenant_id,
        ]
        .into_iter()
        .chain((!namespace.run_id.is_empty()).then_some(&namespace.run_id))
        .any(|id| id.trim().is_empty() || id.chars().any(char::is_control))
        {
            return Err(invalid());
        }
        let fingerprint = Sha256::digest(leaf.as_ref()).into();
        if leaf.is_empty() || self.routes.contains_key(&fingerprint) {
            return Err(invalid());
        }
        self.routes
            .insert(fingerprint, Route { namespace, handler });
        Ok(self)
    }
}

/// Clones share one trust configuration. The server checks its generation
/// before dispatch and again before returning the handler's response. A
/// response already released to the transport cannot be recalled.
#[derive(Clone)]
pub struct MtlsDurableServer {
    current: watch::Sender<Arc<MtlsServiceConfig>>,
}

impl MtlsDurableServer {
    pub fn new(config: MtlsServiceConfig) -> Self {
        Self {
            current: watch::channel(Arc::new(config)).0,
        }
    }

    /// Install new roots, server identity and leaf bindings as one unit.
    /// Admitted operations may already have committed. Reconcile them using
    /// the operation's stable business identity before attempting a retry.
    pub fn rotate(&self, config: MtlsServiceConfig) {
        self.current.send_replace(Arc::new(config));
    }

    /// Stop accepting on cancellation, then drain admitted requests within
    /// their original deadlines. Dropping the server future aborts its tasks.
    pub async fn serve(
        &self,
        listener: TcpListener,
        limits: DurableServiceServerConfig,
        stop: &CancellationHandle,
    ) -> io::Result<()> {
        if limits.max_connections == 0
            || limits.request_timeout.is_zero()
            || Instant::now().checked_add(limits.request_timeout).is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid TLS service limits",
            ));
        }
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
                accepted = listener.accept() => {
                    let (socket, _) = accepted?;
                    if tasks.len() >= limits.max_connections {
                        continue;
                    }
                    let config = self.current.borrow().clone();
                    let server = self.clone();
                    let timeout = limits.request_timeout;
                    tasks.spawn(async move {
                        let _ = tokio::time::timeout(timeout, server.exchange(socket, config, timeout)).await;
                    });
                }
            }
        }
        while tasks.join_next().await.is_some() {}
        Ok(())
    }

    async fn exchange(
        &self,
        socket: TcpStream,
        config: Arc<MtlsServiceConfig>,
        timeout: Duration,
    ) -> io::Result<()> {
        let tls = config.acceptor.accept(socket).await?;
        let session = tls.get_ref().1;
        if session.alpn_protocol() != Some(ALPN) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let leaf = session
            .peer_certificates()
            .and_then(|chain| chain.first())
            .ok_or(io::ErrorKind::PermissionDenied)?;
        let peer = Peer {
            identity: Sha256::digest(leaf.as_ref()).into(),
            config,
            server: self.clone(),
        };
        serve_connection_with_config(tls, Arc::new(peer), timeout).await
    }
}

struct Peer {
    identity: [u8; 32],
    config: Arc<MtlsServiceConfig>,
    server: MtlsDurableServer,
}

#[async_trait]
impl DurableServiceHandler for Peer {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        let current = || Arc::ptr_eq(&self.config, &self.server.current.borrow());
        let id = request.request_id.clone();
        let reject = |err| DurableServiceResponse {
            request_id: id.clone(),
            version: DURABLE_SERVICE_PROTOCOL_VERSION,
            result: Err(err),
        };
        let Some(route) = self.config.routes.get(&self.identity) else {
            return reject(DurableServiceError::Fenced);
        };
        if request.version != DURABLE_SERVICE_PROTOCOL_VERSION
            || id.trim().is_empty()
            || request.namespace != route.namespace
            || !current()
        {
            return reject(DurableServiceError::Fenced);
        }
        let response = route.handler.handle(request).await;
        if !current()
            || response.version != DURABLE_SERVICE_PROTOCOL_VERSION
            || response.request_id != id
        {
            return reject(DurableServiceError::Unknown {
                operation_id: id.clone(),
                reason: "unconfirmed response after service dispatch".into(),
            });
        }
        response
    }
}
