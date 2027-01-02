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
use rustls::pki_types::pem::PemObject;
pub use rustls::{
    pki_types::{CertificateDer, CertificateRevocationListDer, PrivateKeyDer, ServerName},
    RootCertStore,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{Mutex, RwLock},
};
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

fn client_connector(
    roots: RootCertStore,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<TlsConnector, DurableError> {
    if roots.is_empty() {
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
    Ok(Arc::new(config).into())
}

/// One client credential snapshot.  The generation is supplied by the
/// deployment credential authority and must never move backwards.
pub struct MtlsDurableServiceCredentials {
    pub generation: u64,
    pub roots: RootCertStore,
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
}

impl Clone for MtlsDurableServiceCredentials {
    fn clone(&self) -> Self {
        Self {
            generation: self.generation,
            roots: self.roots.clone(),
            chain: self.chain.clone(),
            key: self.key.clone_key(),
        }
    }
}

/// Credential source used by the reloadable mTLS pool.  Implement this over a
/// KMS/HSM or certificate watcher in production.  The returned snapshot is
/// read before each new TLS connection, never after an application frame.
#[async_trait]
pub trait MtlsDurableServiceCredentialProvider: Send + Sync {
    async fn current(&self) -> Result<MtlsDurableServiceCredentials, DurableError>;
}

fn validate_credentials(credentials: &MtlsDurableServiceCredentials) -> Result<(), DurableError> {
    if credentials.roots.is_empty()
        || credentials.chain.is_empty()
        || credentials.key.secret_der().is_empty()
    {
        return Err(invalid());
    }
    Ok(())
}

fn credentials_equal(
    left: &MtlsDurableServiceCredentials,
    right: &MtlsDurableServiceCredentials,
) -> bool {
    left.roots.roots == right.roots.roots
        && left.chain == right.chain
        && left.key.secret_der() == right.key.secret_der()
}

/// In-memory credential provider for local deployments and conformance tests.
/// Replacement is atomic and rejects a generation rollback.
pub struct StaticMtlsDurableServiceCredentialProvider {
    current: RwLock<MtlsDurableServiceCredentials>,
}

impl StaticMtlsDurableServiceCredentialProvider {
    pub fn new(credentials: MtlsDurableServiceCredentials) -> Result<Self, DurableError> {
        validate_credentials(&credentials)?;
        Ok(Self {
            current: RwLock::new(credentials),
        })
    }

    pub fn replace(&self, credentials: MtlsDurableServiceCredentials) -> Result<(), DurableError> {
        validate_credentials(&credentials)?;
        let mut current = self
            .current
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if credentials.generation < current.generation {
            return Err(DurableError::Fenced);
        }
        if credentials.generation == current.generation {
            if !credentials_equal(&credentials, &current) {
                return Err(DurableError::Conflict);
            }
            return Ok(());
        }
        *current = credentials;
        Ok(())
    }
}

/// Adds a monotonic generation fence to an arbitrary credential source.
///
/// External KMS, HSM and certificate-watcher implementations only need to
/// implement [`MtlsDurableServiceCredentialProvider`]. Wrapping that source
/// with this type makes every consumer reject a generation rollback and a
/// same-generation material change, even when the source itself does not
/// persist or enforce those invariants. The first valid snapshot establishes
/// the local baseline. A newer generation replaces it atomically.
pub struct MonotonicMtlsDurableServiceCredentialProvider {
    inner: Arc<dyn MtlsDurableServiceCredentialProvider>,
    current: Mutex<Option<MtlsDurableServiceCredentials>>,
}

impl MonotonicMtlsDurableServiceCredentialProvider {
    pub fn new(inner: Arc<dyn MtlsDurableServiceCredentialProvider>) -> Self {
        Self {
            inner,
            current: Mutex::new(None),
        }
    }

    pub fn last_generation(&self) -> Option<u64> {
        self.current
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(|credentials| credentials.generation)
    }
}

#[async_trait]
impl MtlsDurableServiceCredentialProvider for MonotonicMtlsDurableServiceCredentialProvider {
    async fn current(&self) -> Result<MtlsDurableServiceCredentials, DurableError> {
        let candidate = self.inner.current().await?;
        validate_credentials(&candidate)?;
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match current.as_ref() {
            Some(previous) if candidate.generation < previous.generation => {
                Err(DurableError::Fenced)
            }
            Some(previous)
                if candidate.generation == previous.generation
                    && !credentials_equal(&candidate, previous) =>
            {
                Err(DurableError::Conflict)
            }
            _ => {
                *current = Some(candidate.clone());
                Ok(candidate)
            }
        }
    }
}

#[async_trait]
impl MtlsDurableServiceCredentialProvider for StaticMtlsDurableServiceCredentialProvider {
    async fn current(&self) -> Result<MtlsDurableServiceCredentials, DurableError> {
        Ok(self
            .current
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone())
    }
}

/// A local reference provider that loads a credential snapshot from PEM files.
///
/// The generation file is read before and after the material files. Deployments
/// must publish certificate and key files atomically, then replace the
/// generation file last. A generation change observed during one read is
/// rejected so callers cannot build a TLS config from mixed rotation files.
/// Wrap this provider in [`MonotonicMtlsDurableServiceCredentialProvider`] to
/// reject rollback and same-generation material drift across calls. Production
/// KMS or HSM integrations should implement the provider trait directly.
#[derive(Clone, Debug)]
pub struct FileMtlsDurableServiceCredentialProvider {
    roots_path: PathBuf,
    chain_path: PathBuf,
    key_path: PathBuf,
    generation_path: PathBuf,
}

impl FileMtlsDurableServiceCredentialProvider {
    pub fn new(
        roots_path: impl Into<PathBuf>,
        chain_path: impl Into<PathBuf>,
        key_path: impl Into<PathBuf>,
        generation_path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            roots_path: roots_path.into(),
            chain_path: chain_path.into(),
            key_path: key_path.into(),
            generation_path: generation_path.into(),
        }
    }

    pub fn roots_path(&self) -> &Path {
        &self.roots_path
    }

    pub fn chain_path(&self) -> &Path {
        &self.chain_path
    }

    pub fn key_path(&self) -> &Path {
        &self.key_path
    }

    pub fn generation_path(&self) -> &Path {
        &self.generation_path
    }

    async fn read_generation(&self) -> Result<u64, DurableError> {
        let bytes = tokio::fs::read(&self.generation_path)
            .await
            .map_err(|error| file_error(&self.generation_path, error))?;
        let text = std::str::from_utf8(&bytes).map_err(|error| {
            DurableError::Store(format!("invalid TLS credential generation: {error}"))
        })?;
        text.trim().parse::<u64>().map_err(|error| {
            DurableError::Store(format!("invalid TLS credential generation: {error}"))
        })
    }
}

fn file_error(path: &Path, error: io::Error) -> DurableError {
    DurableError::Store(format!("TLS credential file {}: {error}", path.display()))
}

fn parse_certificate_chain(
    path: &Path,
    bytes: &[u8],
) -> Result<Vec<CertificateDer<'static>>, DurableError> {
    let mut certificates = Vec::new();
    for certificate in CertificateDer::pem_slice_iter(bytes) {
        certificates.push(certificate.map_err(|error| {
            DurableError::Store(format!(
                "invalid TLS certificate file {}: {error}",
                path.display()
            ))
        })?);
    }
    if certificates.is_empty() {
        return Err(DurableError::Store(format!(
            "TLS certificate file {} contains no certificates",
            path.display()
        )));
    }
    Ok(certificates)
}

fn parse_roots(path: &Path, bytes: &[u8]) -> Result<RootCertStore, DurableError> {
    let certificates = parse_certificate_chain(path, bytes)?;
    let mut roots = RootCertStore::empty();
    for certificate in certificates {
        roots.add(certificate).map_err(|error| {
            DurableError::Store(format!(
                "invalid TLS root certificate {}: {error}",
                path.display()
            ))
        })?;
    }
    if roots.is_empty() {
        return Err(invalid());
    }
    Ok(roots)
}

#[async_trait]
impl MtlsDurableServiceCredentialProvider for FileMtlsDurableServiceCredentialProvider {
    async fn current(&self) -> Result<MtlsDurableServiceCredentials, DurableError> {
        let generation = self.read_generation().await?;
        let (roots, chain, key) = tokio::try_join!(
            tokio::fs::read(&self.roots_path),
            tokio::fs::read(&self.chain_path),
            tokio::fs::read(&self.key_path),
        )
        .map_err(|error| DurableError::Store(format!("TLS credential file read: {error}")))?;
        let end_generation = self.read_generation().await?;
        if generation != end_generation {
            return Err(DurableError::Conflict);
        }
        let chain = parse_certificate_chain(&self.chain_path, &chain)?;
        let key = PrivateKeyDer::from_pem_slice(&key).map_err(|error| {
            DurableError::Store(format!(
                "invalid TLS private key file {}: {error}",
                self.key_path.display()
            ))
        })?;
        let credentials = MtlsDurableServiceCredentials {
            generation,
            roots: parse_roots(&self.roots_path, &roots)?,
            chain,
            key,
        };
        validate_credentials(&credentials)?;
        Ok(credentials)
    }
}

/// A fixed endpoint and client identity. Replace the transport when rotating
/// credentials. Every request authenticates both peers on a fresh connection.
#[derive(Clone)]
pub struct MtlsDurableServiceTransport {
    endpoint: String,
    name: ServerName<'static>,
    connector: TlsConnector,
    timeout: Duration,
    max_frame_bytes: usize,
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
        DurableServiceEndpoint::new(endpoint.clone(), 0, 0)?;
        if roots.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            endpoint,
            name,
            connector: client_connector(roots, chain, key)?,
            timeout: Duration::from_secs(10),
            max_frame_bytes: DURABLE_SERVICE_MAX_FRAME_BYTES,
        })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(1));
        self
    }

    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes.clamp(1, u32::MAX as usize);
        self
    }
}

/// Replica-aware mTLS transport for a company Durable Service.
///
/// A later endpoint is tried only when TCP connection or TLS/ALPN setup fails.
/// Once the application frame has been written, every failure remains
/// `Unknown` and no other replica is contacted.
#[derive(Clone)]
pub struct MtlsDurableServicePoolTransport {
    endpoints: Arc<[String]>,
    discovery: Option<Arc<dyn DurableServiceDiscovery>>,
    name: ServerName<'static>,
    connector: Option<TlsConnector>,
    credentials: Option<Arc<dyn MtlsDurableServiceCredentialProvider>>,
    timeout: Duration,
    max_frame_bytes: usize,
}

impl MtlsDurableServicePoolTransport {
    pub fn new<I, S>(
        endpoints: I,
        name: ServerName<'static>,
        roots: RootCertStore,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Self, DurableError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut values = Vec::new();
        for endpoint in endpoints {
            let endpoint = endpoint.into();
            if endpoint.trim().is_empty() {
                continue;
            }
            DurableServiceEndpoint::new(endpoint.clone(), 0, 0)?;
            if values.iter().any(|value| value == &endpoint) {
                continue;
            }
            values.push(endpoint);
        }
        if values.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            endpoints: values.into(),
            discovery: None,
            name,
            connector: Some(client_connector(roots, chain, key)?),
            credentials: None,
            timeout: Duration::from_secs(10),
            max_frame_bytes: DURABLE_SERVICE_MAX_FRAME_BYTES,
        })
    }

    /// Build a pool whose endpoint list is refreshed for every request by an
    /// authenticated discovery implementation.
    pub fn from_discovery(
        discovery: Arc<dyn DurableServiceDiscovery>,
        name: ServerName<'static>,
        roots: RootCertStore,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Self, DurableError> {
        Ok(Self {
            endpoints: Arc::new([]),
            discovery: Some(discovery),
            name,
            connector: Some(client_connector(roots, chain, key)?),
            credentials: None,
            timeout: Duration::from_secs(10),
            max_frame_bytes: DURABLE_SERVICE_MAX_FRAME_BYTES,
        })
    }

    /// Build a fixed-endpoint pool that reloads client credentials before
    /// every new TLS connection.
    pub fn from_credentials<I, S>(
        endpoints: I,
        name: ServerName<'static>,
        credentials: Arc<dyn MtlsDurableServiceCredentialProvider>,
    ) -> Result<Self, DurableError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut values = Vec::new();
        for endpoint in endpoints {
            let endpoint = endpoint.into();
            if endpoint.trim().is_empty() {
                continue;
            }
            DurableServiceEndpoint::new(endpoint.clone(), 0, 0)?;
            if values.iter().any(|value| value == &endpoint) {
                continue;
            }
            values.push(endpoint);
        }
        if values.is_empty() {
            return Err(invalid());
        }
        let credentials = Arc::new(MonotonicMtlsDurableServiceCredentialProvider::new(
            credentials,
        ));
        Ok(Self {
            endpoints: values.into(),
            discovery: None,
            name,
            connector: None,
            credentials: Some(credentials),
            timeout: Duration::from_secs(10),
            max_frame_bytes: DURABLE_SERVICE_MAX_FRAME_BYTES,
        })
    }

    /// Build a discovery-backed pool that reloads client credentials before
    /// every new TLS connection.
    pub fn from_discovery_with_credentials(
        discovery: Arc<dyn DurableServiceDiscovery>,
        name: ServerName<'static>,
        credentials: Arc<dyn MtlsDurableServiceCredentialProvider>,
    ) -> Self {
        let credentials = Arc::new(MonotonicMtlsDurableServiceCredentialProvider::new(
            credentials,
        ));
        Self {
            endpoints: Arc::new([]),
            discovery: Some(discovery),
            name,
            connector: None,
            credentials: Some(credentials),
            timeout: Duration::from_secs(10),
            max_frame_bytes: DURABLE_SERVICE_MAX_FRAME_BYTES,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(1));
        self
    }

    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes.clamp(1, u32::MAX as usize);
        self
    }

    pub fn endpoints(&self) -> &[String] {
        &self.endpoints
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
        DurableServiceEndpoint::new(self.endpoint.clone(), 0, 0)?;
        if bytes.len() > self.max_frame_bytes {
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
            write_frame_with_limit(&mut tls, &bytes, self.max_frame_bytes)
                .await
                .map_err(|_| unknown())?;
            let reply = read_frame_with_limit(&mut tls, self.max_frame_bytes)
                .await
                .map_err(|_| unknown())?;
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

#[async_trait]
impl DurableServiceTransport for MtlsDurableServicePoolTransport {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let request_id = request.request_id.clone();
        let bytes = serde_json::to_vec(&request)
            .map_err(|_| DurableError::Store("durable service encoding failed".into()))?;
        if bytes.len() > self.max_frame_bytes {
            return Err(DurableError::Conflict);
        }
        let deadline = Instant::now() + self.timeout;
        let mut setup_errors = 0usize;
        let endpoints =
            discover_static_or_dynamic(&self.endpoints, self.discovery.as_ref()).await?;
        for endpoint in endpoints {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let tcp = match tokio::time::timeout(remaining, TcpStream::connect(&endpoint.endpoint))
                .await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    setup_errors += 1;
                    if let Some(discovery) = &self.discovery {
                        discovery
                            .report(
                                &endpoint,
                                DurableServiceEndpointOutcome::SetupFailure {
                                    reason: format!("durable service TCP setup: {error}"),
                                },
                            )
                            .await;
                    }
                    continue;
                }
                Err(_) => {
                    setup_errors += 1;
                    if let Some(discovery) = &self.discovery {
                        discovery
                            .report(
                                &endpoint,
                                DurableServiceEndpointOutcome::SetupFailure {
                                    reason: "durable service TCP setup timeout".into(),
                                },
                            )
                            .await;
                    }
                    continue;
                }
            };
            let connector = match &self.credentials {
                Some(provider) => {
                    let credentials = provider.current().await?;
                    client_connector(credentials.roots, credentials.chain, credentials.key)?
                }
                None => self.connector.clone().ok_or_else(invalid)?,
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            let mut tls =
                match tokio::time::timeout(remaining, connector.connect(self.name.clone(), tcp))
                    .await
                {
                    Ok(Ok(stream)) if stream.get_ref().1.alpn_protocol() == Some(ALPN) => stream,
                    Ok(Ok(_stream)) => {
                        setup_errors += 1;
                        if let Some(discovery) = &self.discovery {
                            discovery
                                .report(
                                    &endpoint,
                                    DurableServiceEndpointOutcome::SetupFailure {
                                        reason: "durable service ALPN mismatch".into(),
                                    },
                                )
                                .await;
                        }
                        continue;
                    }
                    Ok(Err(error)) => {
                        setup_errors += 1;
                        if let Some(discovery) = &self.discovery {
                            discovery
                                .report(
                                    &endpoint,
                                    DurableServiceEndpointOutcome::SetupFailure {
                                        reason: format!("durable service TLS setup: {error}"),
                                    },
                                )
                                .await;
                        }
                        continue;
                    }
                    Err(_) => {
                        setup_errors += 1;
                        if let Some(discovery) = &self.discovery {
                            discovery
                                .report(
                                    &endpoint,
                                    DurableServiceEndpointOutcome::SetupFailure {
                                        reason: "durable service TLS setup timeout".into(),
                                    },
                                )
                                .await;
                        }
                        continue;
                    }
                };
            let remaining = deadline.saturating_duration_since(Instant::now());
            let write_result = tokio::time::timeout(
                remaining,
                write_frame_with_limit(&mut tls, &bytes, self.max_frame_bytes),
            )
            .await;
            if let Err(reason) = match write_result {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(format!("durable service TLS write: {error}")),
                Err(_) => Err("durable service TLS write timeout".into()),
            } {
                if let Some(discovery) = &self.discovery {
                    discovery
                        .report(
                            &endpoint,
                            DurableServiceEndpointOutcome::UnknownAfterConnection {
                                reason: reason.clone(),
                            },
                        )
                        .await;
                }
                return Err(DurableError::Unknown {
                    operation_id: request_id,
                    reason,
                });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            let reply = match tokio::time::timeout(
                remaining,
                read_frame_with_limit(&mut tls, self.max_frame_bytes),
            )
            .await
            {
                Ok(Ok(reply)) => reply,
                Ok(Err(error)) => {
                    let reason = format!("durable service TLS read: {error}");
                    if let Some(discovery) = &self.discovery {
                        discovery
                            .report(
                                &endpoint,
                                DurableServiceEndpointOutcome::UnknownAfterConnection {
                                    reason: reason.clone(),
                                },
                            )
                            .await;
                    }
                    return Err(DurableError::Unknown {
                        operation_id: request_id,
                        reason,
                    });
                }
                Err(_) => {
                    let reason = "durable service TLS response timeout".to_string();
                    if let Some(discovery) = &self.discovery {
                        discovery
                            .report(
                                &endpoint,
                                DurableServiceEndpointOutcome::UnknownAfterConnection {
                                    reason: reason.clone(),
                                },
                            )
                            .await;
                    }
                    return Err(DurableError::Unknown {
                        operation_id: request_id,
                        reason,
                    });
                }
            };
            let response: DurableServiceResponse = match serde_json::from_slice(&reply) {
                Ok(response) => response,
                Err(error) => {
                    let reason = format!("durable service TLS decode: {error}");
                    if let Some(discovery) = &self.discovery {
                        discovery
                            .report(
                                &endpoint,
                                DurableServiceEndpointOutcome::UnknownAfterConnection {
                                    reason: reason.clone(),
                                },
                            )
                            .await;
                    }
                    return Err(DurableError::Unknown {
                        operation_id: request_id,
                        reason,
                    });
                }
            };
            if response.version != DURABLE_SERVICE_PROTOCOL_VERSION
                || response.request_id != request.request_id
            {
                let reason = "durable service TLS response identity mismatch".to_string();
                if let Some(discovery) = &self.discovery {
                    discovery
                        .report(
                            &endpoint,
                            DurableServiceEndpointOutcome::UnknownAfterConnection {
                                reason: reason.clone(),
                            },
                        )
                        .await;
                }
                return Err(DurableError::Unknown {
                    operation_id: request_id,
                    reason,
                });
            }
            if let Some(discovery) = &self.discovery {
                discovery
                    .report(&endpoint, DurableServiceEndpointOutcome::Ready)
                    .await;
            }
            return Ok(response);
        }
        Err(DurableError::Unknown {
            operation_id: request_id,
            reason: format!(
                "durable service TLS replicas unavailable after {setup_errors} setup failures"
            ),
        })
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
        Self::new_with_crls(client_roots, Vec::new(), chain, key)
    }

    /// Build a server trust configuration with optional client-certificate
    /// revocation lists. When CRLs are present, revocation status is required
    /// and the CRL `nextUpdate` timestamp is enforced. Rotate the complete
    /// configuration through [`MtlsDurableServer::rotate`] so a stale CRL
    /// cannot remain installed after a generation change.
    pub fn new_with_crls(
        client_roots: RootCertStore,
        crls: Vec<CertificateRevocationListDer<'static>>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<Self, DurableError> {
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(client_roots),
            provider(),
        )
        .with_crls(crls)
        .enforce_revocation_expiration()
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
                    let max_frame_bytes = limits.max_frame_bytes.clamp(1, u32::MAX as usize);
                    tasks.spawn(async move {
                        let _ = tokio::time::timeout(
                            timeout,
                            server.exchange(socket, config, timeout, max_frame_bytes),
                        )
                        .await;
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
        max_frame_bytes: usize,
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
        serve_connection_with_config(tls, Arc::new(peer), timeout, max_frame_bytes).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_runtime::CancellationHandle;
    use rcgen::{
        date_time_ymd, CertificateParams, CertificateRevocationListParams, DnType,
        ExtendedKeyUsagePurpose, IsCa, Issuer, KeyIdMethod, KeyPair, RevokedCertParams,
    };
    use std::collections::VecDeque;

    const RSA_CERT: &[u8] = include_bytes!("../../tests/fixtures/pem/rsa-cert.pem");
    const RSA_PKCS1: &[u8] = include_bytes!("../../tests/fixtures/pem/rsa-pkcs1.pem");
    const RSA_PKCS8: &[u8] = include_bytes!("../../tests/fixtures/pem/rsa-pkcs8.pem");

    struct SequenceProvider {
        values: Mutex<VecDeque<MtlsDurableServiceCredentials>>,
    }

    #[async_trait]
    impl MtlsDurableServiceCredentialProvider for SequenceProvider {
        async fn current(&self) -> Result<MtlsDurableServiceCredentials, DurableError> {
            let mut values = self
                .values
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let value = values
                .pop_front()
                .or_else(|| values.back().cloned())
                .ok_or_else(|| DurableError::Store("credential sequence exhausted".into()))?;
            Ok(value)
        }
    }

    fn credentials(generation: u64, marker: u8) -> MtlsDurableServiceCredentials {
        let mut roots = RootCertStore::empty();
        roots.roots.push(rustls::pki_types::TrustAnchor {
            subject: vec![marker].into(),
            subject_public_key_info: vec![marker].into(),
            name_constraints: None,
        });
        MtlsDurableServiceCredentials {
            generation,
            roots,
            chain: vec![CertificateDer::from(vec![marker])],
            key: rustls::pki_types::PrivatePkcs8KeyDer::from(vec![marker]).into(),
        }
    }

    #[tokio::test]
    async fn monotonic_provider_rejects_generation_rollback() {
        let source = Arc::new(SequenceProvider {
            values: Mutex::new(VecDeque::from([credentials(7, 7), credentials(6, 6)])),
        });
        let provider = MonotonicMtlsDurableServiceCredentialProvider::new(source);

        assert_eq!(provider.current().await.unwrap().generation, 7);
        assert!(matches!(
            provider.current().await,
            Err(DurableError::Fenced)
        ));
        assert_eq!(provider.last_generation(), Some(7));
    }

    #[tokio::test]
    async fn monotonic_provider_rejects_same_generation_material_drift() {
        let source = Arc::new(SequenceProvider {
            values: Mutex::new(VecDeque::from([credentials(7, 7), credentials(7, 8)])),
        });
        let provider = MonotonicMtlsDurableServiceCredentialProvider::new(source);

        provider.current().await.unwrap();
        assert!(matches!(
            provider.current().await,
            Err(DurableError::Conflict)
        ));
        assert_eq!(provider.last_generation(), Some(7));
    }

    #[tokio::test]
    async fn monotonic_provider_accepts_idempotent_and_newer_snapshots() {
        let source = Arc::new(SequenceProvider {
            values: Mutex::new(VecDeque::from([
                credentials(7, 7),
                credentials(7, 7),
                credentials(8, 8),
            ])),
        });
        let provider = MonotonicMtlsDurableServiceCredentialProvider::new(source);

        assert_eq!(provider.current().await.unwrap().generation, 7);
        assert_eq!(provider.current().await.unwrap().generation, 7);
        assert_eq!(provider.current().await.unwrap().generation, 8);
        assert_eq!(provider.last_generation(), Some(8));
    }

    async fn write_file_provider_fixture(
        directory: &std::path::Path,
        generation: &str,
        key: &[u8],
    ) -> FileMtlsDurableServiceCredentialProvider {
        tokio::fs::write(directory.join("roots.pem"), RSA_CERT)
            .await
            .unwrap();
        tokio::fs::write(directory.join("chain.pem"), RSA_CERT)
            .await
            .unwrap();
        tokio::fs::write(directory.join("client.key"), key)
            .await
            .unwrap();
        tokio::fs::write(directory.join("generation"), generation)
            .await
            .unwrap();
        FileMtlsDurableServiceCredentialProvider::new(
            directory.join("roots.pem"),
            directory.join("chain.pem"),
            directory.join("client.key"),
            directory.join("generation"),
        )
    }

    #[tokio::test]
    async fn file_provider_loads_pem_snapshot_and_generation() {
        let directory = tempfile::tempdir().unwrap();
        for key in [RSA_PKCS1, RSA_PKCS8] {
            let provider = write_file_provider_fixture(directory.path(), " 42\n", key).await;
            let credentials = provider.current().await.unwrap();
            assert_eq!(credentials.generation, 42);
            assert_eq!(credentials.roots.len(), 1);
            assert_eq!(credentials.chain.len(), 1);
            assert!(!credentials.key.secret_der().is_empty());
        }
    }

    #[tokio::test]
    async fn file_provider_rejects_invalid_generation_and_missing_material() {
        let directory = tempfile::tempdir().unwrap();
        let provider =
            write_file_provider_fixture(directory.path(), "not-a-number", RSA_PKCS8).await;
        assert!(matches!(
            provider.current().await,
            Err(DurableError::Store(_))
        ));

        tokio::fs::write(directory.path().join("generation"), "7")
            .await
            .unwrap();
        tokio::fs::remove_file(directory.path().join("client.key"))
            .await
            .unwrap();
        assert!(matches!(
            provider.current().await,
            Err(DurableError::Store(_))
        ));
    }

    #[tokio::test]
    async fn file_provider_rejects_empty_certificate_material() {
        let directory = tempfile::tempdir().unwrap();
        let provider = write_file_provider_fixture(directory.path(), "7", RSA_PKCS8).await;
        tokio::fs::write(directory.path().join("roots.pem"), b"# no certificates\n")
            .await
            .unwrap();
        assert!(matches!(
            provider.current().await,
            Err(DurableError::Store(_))
        ));
    }

    #[tokio::test]
    async fn file_provider_and_monotonic_guard_reject_generation_rollback() {
        let directory = tempfile::tempdir().unwrap();
        let file_provider =
            Arc::new(write_file_provider_fixture(directory.path(), "7", RSA_PKCS8).await);
        let guarded = MonotonicMtlsDurableServiceCredentialProvider::new(file_provider);

        assert_eq!(guarded.current().await.unwrap().generation, 7);
        tokio::fs::write(directory.path().join("generation"), "6")
            .await
            .unwrap();
        assert!(matches!(guarded.current().await, Err(DurableError::Fenced)));
        assert_eq!(guarded.last_generation(), Some(7));
    }

    #[test]
    fn mtls_config_supports_compatibility_and_crl_constructors() {
        let certificate = CertificateDer::from_pem_slice(RSA_CERT).unwrap();
        let key = PrivateKeyDer::from_pem_slice(RSA_PKCS8).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(certificate.clone()).unwrap();

        assert!(
            MtlsServiceConfig::new(roots.clone(), vec![certificate.clone()], key.clone_key(),)
                .is_ok()
        );
        assert!(
            MtlsServiceConfig::new_with_crls(roots, Vec::new(), vec![certificate], key).is_ok()
        );
    }

    struct TestIdentity {
        serial: u64,
        certificate: CertificateDer<'static>,
        key: PrivateKeyDer<'static>,
    }

    struct TestPki {
        ca: CertificateDer<'static>,
        issuer: Issuer<'static, KeyPair>,
    }

    impl TestPki {
        fn new() -> Self {
            let mut params = CertificateParams::default();
            params.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(DnType::CommonName, "durable-test-ca");
            let key = KeyPair::generate().expect("generate test CA key");
            let certificate = params
                .self_signed(&key)
                .expect("self-sign test CA certificate");
            Self {
                ca: CertificateDer::from(certificate),
                issuer: Issuer::new(params, key),
            }
        }

        fn identity(
            &self,
            name: &str,
            serial: u64,
            usage: ExtendedKeyUsagePurpose,
        ) -> TestIdentity {
            let mut params = CertificateParams::new(vec![name.to_owned()])
                .expect("create test certificate parameters");
            params.serial_number = Some(serial.into());
            params.distinguished_name.push(DnType::CommonName, name);
            params.extended_key_usages = vec![usage];
            let key = KeyPair::generate().expect("generate test identity key");
            let certificate = params
                .signed_by(&key, &self.issuer)
                .expect("sign test identity certificate");
            TestIdentity {
                serial,
                certificate: CertificateDer::from(certificate),
                key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            }
        }

        fn crl(&self, serial: u64) -> CertificateRevocationListDer<'static> {
            self.crl_with_next_update(serial, 2099)
        }

        fn crl_with_next_update(
            &self,
            serial: u64,
            next_update_year: i32,
        ) -> CertificateRevocationListDer<'static> {
            let crl = CertificateRevocationListParams {
                this_update: date_time_ymd(2020, 1, 1),
                next_update: date_time_ymd(next_update_year, 1, 1),
                crl_number: 1u64.into(),
                issuing_distribution_point: None,
                revoked_certs: vec![RevokedCertParams {
                    serial_number: serial.into(),
                    revocation_time: date_time_ymd(2020, 1, 1),
                    reason_code: None,
                    invalidity_date: None,
                }],
                key_identifier_method: KeyIdMethod::Sha256,
            }
            .signed_by(&self.issuer)
            .expect("sign test CRL");
            CertificateRevocationListDer::from(crl.der().to_vec())
        }

        fn roots(&self) -> RootCertStore {
            let mut roots = RootCertStore::empty();
            roots.add(self.ca.clone()).expect("add test CA root");
            roots
        }
    }

    struct HealthHandler;

    #[async_trait]
    impl DurableServiceHandler for HealthHandler {
        async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
            DurableServiceResponse {
                version: DURABLE_SERVICE_PROTOCOL_VERSION,
                request_id: request.request_id,
                result: Ok(DurableServiceValue::Health(DurableServiceHealth {
                    protocol_version: DURABLE_SERVICE_PROTOCOL_VERSION,
                    ready: true,
                })),
            }
        }
    }

    fn health_route(
        config: MtlsServiceConfig,
        identity: &TestIdentity,
        namespace: &DurableNamespace,
        handler: Arc<dyn DurableServiceHandler>,
    ) -> MtlsServiceConfig {
        config
            .with_route(&identity.certificate, namespace.clone(), handler)
            .expect("install test mTLS route")
    }

    fn client_transport(
        endpoint: String,
        pki: &TestPki,
        identity: &TestIdentity,
    ) -> MtlsDurableServiceTransport {
        MtlsDurableServiceTransport::new(
            endpoint,
            ServerName::try_from("server.test").expect("valid server name"),
            pki.roots(),
            vec![identity.certificate.clone()],
            identity.key.clone_key(),
        )
        .expect("build test mTLS client transport")
    }

    #[tokio::test]
    async fn revoked_client_certificate_is_rejected_and_crl_rotation_takes_effect() {
        let pki = TestPki::new();
        let server = pki.identity("server.test", 200, ExtendedKeyUsagePurpose::ServerAuth);
        let valid_client = pki.identity(
            "valid-client.test",
            201,
            ExtendedKeyUsagePurpose::ClientAuth,
        );
        let revoked_client = pki.identity(
            "revoked-client.test",
            202,
            ExtendedKeyUsagePurpose::ClientAuth,
        );
        assert_eq!(revoked_client.serial, 202);
        let namespace = DurableNamespace::new("app", "runtime", "tenant", "run");
        let handler: Arc<dyn DurableServiceHandler> = Arc::new(HealthHandler);

        let initial = health_route(
            MtlsServiceConfig::new(
                pki.roots(),
                vec![server.certificate.clone()],
                server.key.clone_key(),
            )
            .expect("build initial mTLS config"),
            &valid_client,
            &namespace,
            handler.clone(),
        );
        let initial = health_route(initial, &revoked_client, &namespace, handler.clone());
        let service = MtlsDurableServer::new(initial);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let endpoint = listener
            .local_addr()
            .expect("read test listener address")
            .to_string();
        let stop = CancellationHandle::new();
        let serving = tokio::spawn({
            let service = service.clone();
            let stop = stop.clone();
            async move {
                service
                    .serve(listener, DurableServiceServerConfig::default(), &stop)
                    .await
                    .expect("serve mTLS test service");
            }
        });

        let valid_client_api = DurableServiceClient::new(
            Arc::new(client_transport(endpoint.clone(), &pki, &valid_client)),
            namespace.clone(),
        );
        let revoked_client_api = DurableServiceClient::new(
            Arc::new(client_transport(endpoint.clone(), &pki, &revoked_client)),
            namespace.clone(),
        );
        assert!(valid_client_api.health().await.is_ok());
        assert!(revoked_client_api.health().await.is_ok());

        let rotated = health_route(
            MtlsServiceConfig::new_with_crls(
                pki.roots(),
                vec![pki.crl(revoked_client.serial)],
                vec![server.certificate.clone()],
                server.key.clone_key(),
            )
            .expect("build CRL-enabled mTLS config"),
            &valid_client,
            &namespace,
            handler,
        );
        service.rotate(rotated);

        assert!(valid_client_api.health().await.is_ok());
        assert!(matches!(
            revoked_client_api.health().await,
            Err(DurableError::Unknown { .. })
        ));

        let expired_crl = health_route(
            MtlsServiceConfig::new_with_crls(
                pki.roots(),
                vec![pki.crl_with_next_update(valid_client.serial, 2021)],
                vec![server.certificate.clone()],
                server.key.clone_key(),
            )
            .expect("build expired-CRL mTLS config"),
            &valid_client,
            &namespace,
            Arc::new(HealthHandler),
        );
        service.rotate(expired_crl);
        assert!(matches!(
            valid_client_api.health().await,
            Err(DurableError::Unknown { .. })
        ));

        stop.cancel();
        serving.await.expect("join mTLS test service");
    }
}
