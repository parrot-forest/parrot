use crate::{
    ActorCapabilityMask, ConfigLoader, Datum, Error, LocalActorBackend, Result, SchemeActor,
    SchemeActorConfig, SchemeComponentSpec, VmExecutionMode,
    datum_bridge::{parse_portable_sexpr, render_portable_sexpr},
    runtime::build_shared_template,
};
use parrot_scheme_rust::{EngineSecurityPolicy, NativeLibrary};
use std::{path::Path, sync::Arc, time::Duration};

/// Launch configuration for zero-Rust pure-Scheme or hybrid Rust+Scheme Parrot hosts.
#[derive(Clone)]
pub struct LauncherConfig {
    pub name: String,
    pub root_path: String,
    pub source: String,
    pub mode: VmExecutionMode,
    pub security_profile: String,
    pub capabilities: ActorCapabilityMask,
    pub timeout: Duration,
    pub extra_native_libraries: Vec<NativeLibrary>,
}

impl LauncherConfig {
    pub fn from_source(name: impl Into<String>, source: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            root_path: format!("/user/{name}"),
            name,
            source: source.into(),
            mode: VmExecutionMode::Shared,
            security_profile: "trusted".into(),
            capabilities: ActorCapabilityMask::FULL,
            timeout: Duration::from_secs(10),
            extra_native_libraries: Vec::new(),
        }
    }

    pub fn from_entry_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let source = std::fs::read_to_string(path)
            .map_err(|e| Error::Component(format!("failed to read {}: {e}", path.display())))?;
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("main")
            .to_string();
        Ok(Self::from_source(name, source))
    }

    pub fn from_manifest_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path)
            .map_err(|e| Error::Component(format!("failed to read {}: {e}", path.display())))?;
        let ext = path.extension().and_then(|s| s.to_str()).unwrap_or("sexp");
        let loaded = match ext {
            "sexp" => ConfigLoader::load_l0_sexp(&raw)?,
            "ss" | "scm" => ConfigLoader::load_l1_scheme(&raw)?,
            "json" => ConfigLoader::load_json(&raw)?,
            _ => return Err(Error::InvalidValue),
        };
        let spec = SchemeComponentSpec::from_loaded_config(&loaded)?;
        Ok(Self {
            name: spec.name,
            root_path: spec.path,
            source: spec.source,
            mode: spec.mode,
            security_profile: spec.security_profile,
            capabilities: spec.capabilities,
            timeout: spec.timeout,
            extra_native_libraries: Vec::new(),
        })
    }

    pub fn with_mode(mut self, mode: VmExecutionMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_security_profile(mut self, profile: impl Into<String>) -> Self {
        self.security_profile = profile.into();
        self
    }

    pub fn with_native_library(mut self, lib: NativeLibrary) -> Self {
        self.extra_native_libraries.push(lib);
        self
    }
}

/// Zero-Rust Scheme host launcher (mirrors `parrot-scheme-jvm`'s `SchemeActorLauncher`).
pub struct SchemeActorLauncher {
    config: LauncherConfig,
    backend: Arc<LocalActorBackend>,
}

impl SchemeActorLauncher {
    pub fn new(config: LauncherConfig) -> Self {
        Self {
            config,
            backend: LocalActorBackend::new(),
        }
    }

    /// Expose the underlying backend so Rust callers can register hybrid Rust actors
    /// before launching the Scheme root actor.
    pub fn backend(&self) -> &Arc<LocalActorBackend> {
        &self.backend
    }

    /// Start the root Scheme actor (invoking `(actor-started!)` if defined).
    pub async fn start_root(&self) -> Result<SchemeActor> {
        let mut policy = match self.config.security_profile.as_str() {
            "l0" | "data-only" => EngineSecurityPolicy::data_only(),
            "l1-expr" => EngineSecurityPolicy::restricted_expr(),
            "l1-compute" | "l1-pure" => EngineSecurityPolicy::restricted_pure(),
            "l2" | "capability" => EngineSecurityPolicy::capability_sandbox(),
            "l3" | "trusted" => EngineSecurityPolicy::trusted_host(),
            _ => return Err(Error::InvalidValue),
        };
        policy.allow_filesystem = false;

        let template = match self.config.mode {
            VmExecutionMode::Shared => Some(build_shared_template(
                policy,
                &self.config.extra_native_libraries,
            )?),
            VmExecutionMode::Isolated => None,
        };
        let actor_cfg = SchemeActorConfig {
            path: self.config.root_path.clone(),
            mode: self.config.mode,
            template,
            capabilities: self.config.capabilities,
            default_timeout: self.config.timeout,
            ..Default::default()
        };
        SchemeActor::start(
            actor_cfg,
            self.backend.clone(),
            &self.config.name,
            &self.config.source,
        )
        .await
    }

    /// Run a one-shot delivery of a Parrot S-Expr 1.0 message, return canonical S-Expr output,
    /// and gracefully stop the root actor.
    pub async fn run_once_sexpr(&self, sexpr_msg: &str) -> Result<String> {
        let msg = parse_portable_sexpr(sexpr_msg)?;
        let out = self.run_once(msg).await?;
        render_portable_sexpr(&out)
    }

    pub async fn run_once(&self, message: Datum) -> Result<Datum> {
        let mut actor = self.start_root().await?;
        let res = actor.deliver(message).await;
        let _ = actor.stop().await;
        res
    }
}
