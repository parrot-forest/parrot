//! Feature-gated Scheme manifest & Admin V2 component host.
//!
//! Admits local `file:///` Scheme scripts or inline `config["source"]` with a
//! mandatory SHA-256 digest and explicit security profile (`l0`..`l3`, default
//! `trusted`, filesystem disabled). Each spawned actor owns one resident
//! `SchemeActor` backed by a cached `SharedTemplate` (`VmExecutionMode::Shared`
//! by default, or `isolated` via config) and integrates with Parrot's
//! `DrainGate`, `ParrotAppHook`, Wire 1.0 `+datum` (`DatumEnvelope`),
//! `SchemeAsk`/`SchemeTell`, and outbound `RemoteActorSystem` routing.

use super::DeployError;
use crate::assemble::{hook_phase, ParrotAppHook};
use futures::FutureExt;
use parrot::thread::{
    config::ThreadActorConfig,
    context::ThreadContext,
    error::MailboxError,
    mailbox::admission::{DrainGate, MessageAdmission},
    system::ThreadActorSystem,
};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    errors::ActorError,
    trace::TraceContext,
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use parrot_remote::{codec_registry::DatumEnvelope, system::RemoteActorSystem};
use parrot_scheme::{
    build_shared_template, datum_to_envelope, envelope_to_datum, parse_portable_sexpr,
    render_portable_sexpr, ActorCapabilityMask, ActorCommand, ActorHostBackend, Datum,
    EngineSecurityPolicy, Error as SchemeError, ParrotSystemBackend, SchemeActor,
    SchemeActorConfig, SchemeRawDeliver, SharedTemplate, VmExecutionMode,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    future::Future,
    io::Read,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

const MAX_SOURCE_BYTES: usize = 4 * 1024 * 1024;

/// Invoke a deployed Scheme component with a `type_key` and raw bytes payload.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeAsk {
    pub type_key: String,
    pub payload: Vec<u8>,
}

/// Raw bytes returned by a deployed Scheme component (or empty for `SchemeTell`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeReply(pub Vec<u8>);

/// Fire-and-forget invocation of a deployed Scheme component.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeTell {
    pub type_key: String,
    pub payload: Vec<u8>,
}

impl parrot_api::message::Message for SchemeAsk {
    type Result = SchemeReply;
}
impl parrot_api::message::Message for SchemeTell {
    type Result = SchemeReply;
}

macro_rules! codec {
    ($ty:ty, $key:literal) => {
        parrot_api::message::inventory::submit! {
            parrot_api::message::CodecRegistration {
                type_key: $key,
                type_id: std::any::TypeId::of::<$ty>(),
                encode: |msg| {
                    parrot_api::message::serde_remote_serialize(
                        msg.downcast_ref::<$ty>().ok_or("wrong Scheme wire type")?,
                    )
                },
                decode: |bytes| {
                    Ok(Box::new(parrot_api::message::serde_remote_deserialize::<$ty>(bytes)?)
                        as BoxedMessage)
                },
            }
        }
    };
}

codec!(SchemeAsk, "bin:parrot.scheme.Ask#v1");
codec!(SchemeTell, "bin:parrot.scheme.Tell#v1");
codec!(SchemeReply, "bin:parrot.scheme.Reply#v1");

#[derive(Debug, Default)]
struct Admission(DrainGate);

impl MessageAdmission for Admission {
    fn prepare(&self, message: BoxedMessage) -> Result<BoxedMessage, MailboxError> {
        if let Some(hook) = message.downcast_ref::<ParrotAppHook>() {
            if matches!(hook.0, hook_phase::DRAIN | hook_phase::STOP) {
                return Ok(self.0.drain(message));
            }
            return Ok(message);
        }
        if !message.is::<DatumEnvelope>()
            && !message.is::<SchemeAsk>()
            && !message.is::<SchemeTell>()
            && !message.is::<SchemeRawDeliver>()
        {
            return Err(MailboxError::PushError(
                "expected DatumEnvelope, SchemeAsk, SchemeTell, or SchemeRawDeliver".into(),
            ));
        }
        self.0.admit(message)
    }
}

/// Combined local-engine + remote Wire 1.0 backend for node-hosted Scheme components.
struct NodeSchemeBackend {
    engine: std::sync::Weak<ThreadActorSystem>,
    inner: Arc<ParrotSystemBackend>,
}

impl NodeSchemeBackend {
    fn new(engine: &Arc<ThreadActorSystem>, remote: Option<&Arc<RemoteActorSystem>>) -> Arc<Self> {
        let inner = match remote {
            Some(sys) => ParrotSystemBackend::with_remote(sys.clone()),
            None => ParrotSystemBackend::new(),
        };
        Arc::new(Self {
            engine: Arc::downgrade(engine),
            inner,
        })
    }
}

impl ActorHostBackend for NodeSchemeBackend {
    fn handle_command(
        &self,
        actor_path: &str,
        command: ActorCommand,
    ) -> Pin<Box<dyn Future<Output = parrot_scheme::Result<Datum>> + Send + '_>> {
        let actor_path = actor_path.to_string();
        Box::pin(async move {
            match &command {
                ActorCommand::Lookup { path } if !path.starts_with("parrot://") => {
                    if let Some(engine) = self.engine.upgrade() {
                        if engine.resolve_actor(path).is_some() {
                            return Ok(Datum::String(path.clone()));
                        }
                    }
                }
                ActorCommand::Ask {
                    target,
                    body,
                    timeout,
                } if !target.starts_with("parrot://") => {
                    if let Some(engine) = self.engine.upgrade() {
                        if let Some(actor_ref) = engine.resolve_actor(target) {
                            let env =
                                datum_to_envelope(parrot_scheme::DEFAULT_DATUM_TYPE_KEY, body)?;
                            let reply = actor_ref
                                .send_with_timeout(Box::new(env), Some(*timeout))
                                .await
                                .map_err(SchemeError::Actor)?;
                            return if let Some(out) = reply.downcast_ref::<DatumEnvelope>() {
                                envelope_to_datum(out)
                            } else if reply.is::<()>() {
                                Ok(Datum::Boolean(true))
                            } else {
                                Err(SchemeError::InvalidValue)
                            };
                        }
                    }
                }
                ActorCommand::Tell { target, body } if !target.starts_with("parrot://") => {
                    if let Some(engine) = self.engine.upgrade() {
                        if let Some(actor_ref) = engine.resolve_actor(target) {
                            let env =
                                datum_to_envelope(parrot_scheme::DEFAULT_DATUM_TYPE_KEY, body)?;
                            actor_ref
                                .deliver(Box::new(env))
                                .await
                                .map_err(SchemeError::Actor)?;
                            return Ok(Datum::Boolean(true));
                        }
                    }
                }
                _ => {}
            }
            self.inner.handle_command(&actor_path, command).await
        })
    }
}

/// Real `ThreadActor` wrapping one resident `SchemeActor` deployed via
/// `AppManifest` or `AdminV2Executor`.
pub struct SchemeNodeActor {
    actor: tokio::sync::Mutex<SchemeActor>,
    admission: Arc<Admission>,
    drained: bool,
}

impl SchemeNodeActor {
    pub fn message_admission(&self) -> Arc<dyn MessageAdmission> {
        self.admission.clone()
    }

    async fn drain_async(&mut self) -> ActorResult<()> {
        self.admission.0.close();
        if self.drained {
            return Ok(());
        }
        self.drained = true;
        let reply = self.actor.lock().await.stop().await;
        if let Some(err) = reply.error {
            return Err(ActorError::MessageHandlingError(format!(
                "scheme drain: {err}"
            )));
        }
        Ok(())
    }

    fn decode_payload(type_key: &str, payload: &[u8]) -> Result<Datum, ActorError> {
        let is_sexpr = type_key.ends_with(parrot_scheme::DATUM_SUFFIX)
            || type_key.eq_ignore_ascii_case("application/parrot-sexpr")
            || type_key.eq_ignore_ascii_case("application/sexpr");
        if is_sexpr {
            let text = std::str::from_utf8(payload).map_err(|e| {
                ActorError::MessageHandlingError(format!("invalid UTF-8 datum: {e}"))
            })?;
            parse_portable_sexpr(text)
                .map_err(|e| ActorError::MessageHandlingError(format!("invalid datum: {e}")))
        } else {
            Ok(Datum::Bytevector(payload.to_vec()))
        }
    }

    fn encode_reply(type_key: &str, datum: &Datum) -> Result<Vec<u8>, ActorError> {
        let is_sexpr = type_key.ends_with(parrot_scheme::DATUM_SUFFIX)
            || type_key.eq_ignore_ascii_case("application/parrot-sexpr")
            || type_key.eq_ignore_ascii_case("application/sexpr");
        if is_sexpr {
            return render_portable_sexpr(datum)
                .map(String::into_bytes)
                .map_err(|e| ActorError::MessageHandlingError(format!("encode datum reply: {e}")));
        }
        match datum {
            Datum::Bytevector(bytes) => Ok(bytes.clone()),
            Datum::String(s) => Ok(s.as_bytes().to_vec()),
            other => render_portable_sexpr(other)
                .map(String::into_bytes)
                .map_err(|e| ActorError::MessageHandlingError(format!("encode scheme reply: {e}"))),
        }
    }

    fn receive<'a>(&'a mut self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let (msg, _permit) = DrainGate::unpack(msg);
            if let Some(hook) = msg.downcast_ref::<ParrotAppHook>() {
                match hook.0 {
                    hook_phase::START => {}
                    hook_phase::DRAIN | hook_phase::STOP => {
                        self.drain_async().await?;
                    }
                    _ => {
                        return Err(ActorError::MessageHandlingError(
                            "invalid Scheme hook phase".into(),
                        ))
                    }
                }
                return Ok(Box::new(*hook) as BoxedMessage);
            }
            let trace_id = TraceContext::current().map(|t| format!("{:?}", t.trace_id()));
            if let Some(env) = msg.downcast_ref::<DatumEnvelope>() {
                let input = envelope_to_datum(env)
                    .map_err(|e| ActorError::MessageHandlingError(format!("decode datum: {e}")))?;
                let reply = self
                    .actor
                    .lock()
                    .await
                    .deliver_with_context(input, None, None, trace_id)
                    .await;
                if reply.status != parrot_scheme::Status::Succeeded {
                    return Err(ActorError::MessageHandlingError(
                        reply
                            .error
                            .map(|e| e.to_string())
                            .unwrap_or_else(|| format!("scheme actor failed: {:?}", reply.status)),
                    ));
                }
                let out = reply.datum.unwrap_or(Datum::Boolean(true));
                let out_env = datum_to_envelope(&env.type_key, &out)
                    .map_err(|e| ActorError::MessageHandlingError(format!("encode datum: {e}")))?;
                return Ok(Box::new(out_env) as BoxedMessage);
            }
            if let Some(ask) = msg.downcast_ref::<SchemeAsk>() {
                let input = Self::decode_payload(&ask.type_key, &ask.payload)?;
                let reply = self
                    .actor
                    .lock()
                    .await
                    .deliver_with_context(input, None, None, trace_id)
                    .await;
                if reply.status != parrot_scheme::Status::Succeeded {
                    return Err(ActorError::MessageHandlingError(
                        reply
                            .error
                            .map(|e| e.to_string())
                            .unwrap_or_else(|| format!("scheme ask failed: {:?}", reply.status)),
                    ));
                }
                let out = reply.datum.unwrap_or(Datum::Boolean(true));
                let bytes = Self::encode_reply(&ask.type_key, &out)?;
                return Ok(Box::new(SchemeReply(bytes)) as BoxedMessage);
            }
            if let Some(tell) = msg.downcast_ref::<SchemeTell>() {
                let input = Self::decode_payload(&tell.type_key, &tell.payload)?;
                let reply = self
                    .actor
                    .lock()
                    .await
                    .deliver_with_context(input, None, None, trace_id)
                    .await;
                if reply.status != parrot_scheme::Status::Succeeded {
                    return Err(ActorError::MessageHandlingError(
                        reply
                            .error
                            .map(|e| e.to_string())
                            .unwrap_or_else(|| format!("scheme tell failed: {:?}", reply.status)),
                    ));
                }
                return Ok(Box::new(SchemeReply(Vec::new())) as BoxedMessage);
            }
            if let Some(raw) = msg.downcast_ref::<SchemeRawDeliver>() {
                let input = Datum::List(
                    vec![
                        Datum::String(raw.content_type.clone()),
                        Datum::Bytevector(raw.payload.clone()),
                    ],
                    None,
                );
                let reply = self
                    .actor
                    .lock()
                    .await
                    .deliver_with_context(input, None, None, trace_id)
                    .await;
                if reply.status != parrot_scheme::Status::Succeeded {
                    return Err(ActorError::MessageHandlingError(
                        reply.error.map(|e| e.to_string()).unwrap_or_else(|| {
                            format!("scheme raw deliver failed: {:?}", reply.status)
                        }),
                    ));
                }
                return Ok(Box::new(()) as BoxedMessage);
            }
            Err(ActorError::MessageHandlingError(
                "scheme actor: unhandled message".into(),
            ))
        })
    }
}

impl Actor for SchemeNodeActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn use_async_handler(&self) -> bool {
        true
    }

    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.receive(msg)
    }

    fn before_stop<'a>(&'a mut self, _: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move { self.drain_async().await })
    }

    fn state(&self) -> ActorState {
        ActorState::Running
    }
}

fn parse_digest(digest: &str) -> Result<[u8; 32], DeployError> {
    let hex = digest.strip_prefix("sha256:").unwrap_or(digest);
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DeployError::ArtifactDigest(
            "scheme requires a SHA-256 digest (64 hex digits, optionally prefixed sha256:)".into(),
        ));
    }
    let mut expected = [0u8; 32];
    for (index, byte) in expected.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).expect("validated hex");
    }
    Ok(expected)
}

fn resolve_policy(profile: Option<&str>) -> Result<(String, EngineSecurityPolicy), DeployError> {
    let name = profile.unwrap_or("trusted").to_ascii_lowercase();
    let mut policy = match name.as_str() {
        "l0" | "data-only" => EngineSecurityPolicy::data_only(),
        "l1-expr" => EngineSecurityPolicy::restricted_expr(),
        "l1-compute" | "l1-pure" => EngineSecurityPolicy::restricted_pure(),
        "l2" | "capability" => EngineSecurityPolicy::capability_sandbox(),
        "l3" | "trusted" => EngineSecurityPolicy::trusted_host(),
        other => {
            return Err(DeployError::Config(format!(
                "unsupported scheme security profile: {other}"
            )))
        }
    };
    policy.allow_filesystem = false;
    Ok((name, policy))
}

fn validate_file_uri(uri: &str) -> Result<PathBuf, DeployError> {
    let url =
        url::Url::parse(uri).map_err(|e| DeployError::Artifact(format!("scheme file URI: {e}")))?;
    if !uri.starts_with("file:///")
        || url.scheme() != "file"
        || url.host_str().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(DeployError::Artifact(
            "scheme artifact URI must be an absolute local file:/// path without authority, query or fragment"
                .into(),
        ));
    }
    url.to_file_path()
        .map_err(|_| DeployError::Artifact("invalid scheme file:/// path".into()))
}

pub(super) fn validate_artifact(
    entry: &str,
    digest: &str,
    security: Option<&str>,
    uri: Option<&str>,
) -> Result<(Option<PathBuf>, [u8; 32], String, EngineSecurityPolicy), DeployError> {
    if entry.is_empty() || entry.len() > 1024 {
        return Err(DeployError::Artifact(
            "scheme entry must be 1..=1024 bytes".into(),
        ));
    }
    let expected = parse_digest(digest)?;
    let (profile_name, policy) = resolve_policy(security)?;
    let file_path = match uri {
        Some(u) => Some(validate_file_uri(u)?),
        None => None,
    };
    Ok((file_path, expected, profile_name, policy))
}

fn read_verified_file(path: &Path, expected: [u8; 32]) -> Result<String, DeployError> {
    let read = || -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut open = std::fs::OpenOptions::new();
        open.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.custom_flags(libc::O_NONBLOCK);
        }
        let file = open.open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err("expected a regular Scheme source file".into());
        }
        if metadata.len() > MAX_SOURCE_BYTES as u64 {
            return Err("scheme source exceeds 4 MiB limit".into());
        }
        let mut bytes = Vec::new();
        file.take(MAX_SOURCE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_SOURCE_BYTES {
            return Err("scheme source exceeds 4 MiB limit".into());
        }
        Ok(bytes)
    };
    let bytes =
        read().map_err(|e| DeployError::Artifact(format!("scheme {}: {e}", path.display())))?;
    if <[u8; 32]>::from(Sha256::digest(&bytes)) != expected {
        return Err(DeployError::ArtifactDigest(format!(
            "scheme {}: SHA-256 digest mismatch",
            path.display()
        )));
    }
    String::from_utf8(bytes).map_err(|e| {
        DeployError::Artifact(format!("scheme {}: invalid UTF-8: {e}", path.display()))
    })
}

/// Shared host cache of compiled Scheme `SharedTemplate` instances keyed by security profile.
#[derive(Default)]
pub(super) struct SchemeHost {
    templates: Mutex<BTreeMap<String, SharedTemplate>>,
}

impl SchemeHost {
    fn template_for(
        &self,
        profile_name: &str,
        policy: EngineSecurityPolicy,
    ) -> Result<SharedTemplate, DeployError> {
        if let Some(existing) = self.templates.lock().unwrap().get(profile_name).cloned() {
            return Ok(existing);
        }
        let built = build_shared_template(policy, &[])
            .map_err(|e| DeployError::Engine(format!("scheme shared template: {e}")))?;
        let mut guard = self.templates.lock().unwrap();
        Ok(guard
            .entry(profile_name.to_string())
            .or_insert_with(|| built)
            .clone())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn spawn(
        self: &Arc<Self>,
        engine: &Arc<ThreadActorSystem>,
        remote: Option<&Arc<RemoteActorSystem>>,
        reply: &tokio::sync::oneshot::Sender<
            Result<super::references::OwnedReferences, DeployError>,
        >,
        entry: &str,
        digest: &str,
        security: Option<&str>,
        uri: Option<&str>,
        config: Option<&toml::Table>,
        cleanup: &super::cleanup::Scope,
    ) -> Result<super::references::OwnedReferences, DeployError> {
        let paths = &cleanup.paths;
        let (file_path, expected, profile_name, policy) =
            validate_artifact(entry, digest, security, uri)?;
        if reply.is_closed() {
            return Err(DeployError::Engine("scheme caller cancelled".into()));
        }
        let source = match file_path {
            Some(path) => engine
                .runtime_handle()
                .spawn_blocking(move || read_verified_file(&path, expected))
                .await
                .map_err(|e| DeployError::Artifact(format!("scheme read worker: {e}")))??,
            None => {
                let inline = config
                    .and_then(|t| t.get("source"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        DeployError::Artifact(
                            "scheme artifact without uri requires string config['source']".into(),
                        )
                    })?;
                if inline.len() > MAX_SOURCE_BYTES {
                    return Err(DeployError::Artifact(
                        "inline scheme source exceeds 4 MiB limit".into(),
                    ));
                }
                if <[u8; 32]>::from(Sha256::digest(inline.as_bytes())) != expected {
                    return Err(DeployError::ArtifactDigest(
                        "inline scheme source SHA-256 digest mismatch".into(),
                    ));
                }
                inline.to_string()
            }
        };

        let mode = match config.and_then(|t| t.get("mode")).and_then(|v| v.as_str()) {
            Some("isolated") => VmExecutionMode::Isolated,
            Some("shared") | None => VmExecutionMode::Shared,
            Some(other) => {
                return Err(DeployError::Config(format!(
                    "unsupported scheme execution mode: {other}"
                )))
            }
        };
        let timeout_ms = config
            .and_then(|t| t.get("timeout_ms"))
            .and_then(|v| v.as_integer())
            .filter(|&v| v > 0)
            .map(|v| v as u64)
            .unwrap_or(10_000);
        let slice = config
            .and_then(|t| t.get("slice"))
            .and_then(|v| v.as_integer())
            .filter(|&v| v > 0)
            .map(|v| v as u64)
            .unwrap_or(512);

        let template = match mode {
            VmExecutionMode::Shared => Some(self.template_for(&profile_name, policy)?),
            VmExecutionMode::Isolated => None,
        };

        let backend = NodeSchemeBackend::new(engine, remote);
        let mut owned = super::references::OwnedReferences::with_capacity(paths.len());
        for path in paths {
            let result = std::panic::AssertUnwindSafe(async {
                if reply.is_closed() {
                    return Err(DeployError::Engine("scheme caller cancelled".into()));
                }
                let actor_cfg = SchemeActorConfig {
                    path: path.clone(),
                    mode,
                    template: template.clone(),
                    slice,
                    capabilities: ActorCapabilityMask::FULL,
                    default_timeout: Duration::from_millis(timeout_ms),
                    ..Default::default()
                };
                let resident = SchemeActor::start(actor_cfg, backend.clone(), entry, &source)
                    .await
                    .map_err(|e| DeployError::Engine(format!("scheme start {path}: {e}")))?;
                let node_actor = SchemeNodeActor {
                    actor: tokio::sync::Mutex::new(resident),
                    admission: Arc::default(),
                    drained: false,
                };
                let thread_cfg = ThreadActorConfig {
                    message_admission: Some(node_actor.message_admission()),
                    ..Default::default()
                };
                engine
                    .spawn_at(node_actor, path, None, thread_cfg)
                    .await
                    .map(|actor| Box::new(actor) as BoxedActorRef)
                    .map_err(|e| DeployError::Engine(format!("spawn {path}: {e}")))
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                Err(DeployError::Engine(format!(
                    "scheme spawn panicked at {path}"
                )))
            });
            match result {
                Ok(actor) => {
                    cleanup.record(&mut owned, actor).await?;
                }
                Err(error) => {
                    return Err(cleanup.rollback(owned, error).await);
                }
            }
        }
        Ok(owned)
    }
}
