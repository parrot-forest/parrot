use crate::{
    ActorCapabilityMask, ActorHostBackend, CanonicalValue, Datum, Error, LoadedConfig,
    LocalActorBackend, Result, SchemeActor, SchemeActorConfig, VmExecutionMode,
    runtime::build_shared_template,
};
use parrot_scheme_rust::EngineSecurityPolicy;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;

/// Mode A declarative specification for a dynamically deployed Scheme component.
#[derive(Clone, Debug)]
pub struct SchemeComponentSpec {
    pub name: String,
    pub path: String,
    pub source: String,
    pub expected_sha256: Option<[u8; 32]>,
    pub mode: VmExecutionMode,
    pub security_profile: String,
    pub capabilities: ActorCapabilityMask,
    pub slice: u64,
    pub timeout: Duration,
}

impl SchemeComponentSpec {
    pub fn new(name: impl Into<String>, source: impl Into<String>) -> Self {
        let name = name.into();
        let path = format!("/user/{name}");
        Self {
            name,
            path,
            source: source.into(),
            expected_sha256: None,
            mode: VmExecutionMode::Shared,
            security_profile: "trusted".into(),
            capabilities: ActorCapabilityMask::FULL,
            slice: 512,
            timeout: Duration::from_secs(10),
        }
    }

    pub fn with_sha256(mut self, digest: [u8; 32]) -> Self {
        self.expected_sha256 = Some(digest);
        self
    }

    /// Construct a `SchemeComponentSpec` from an L0 `.sexp` / L1 `.ss` / JSON `LoadedConfig`.
    pub fn from_loaded_config(cfg: &LoadedConfig) -> Result<Self> {
        let CanonicalValue::Object(map) = &cfg.value else {
            return Err(Error::InvalidValue);
        };
        let name = match map.get("name") {
            Some(CanonicalValue::Str(s)) if !s.is_empty() => s.clone(),
            _ => return Err(Error::InvalidValue),
        };
        let source = match map.get("source") {
            Some(CanonicalValue::Str(s)) if !s.is_empty() => s.clone(),
            _ => return Err(Error::InvalidValue),
        };
        let path = match map.get("path") {
            Some(CanonicalValue::Str(s)) if s.starts_with('/') => s.clone(),
            _ => format!("/user/{name}"),
        };
        let mode = match map.get("mode") {
            Some(CanonicalValue::Str(s)) if s == "isolated" => VmExecutionMode::Isolated,
            _ => VmExecutionMode::Shared,
        };
        let security_profile = match map.get("security") {
            Some(CanonicalValue::Str(s)) => s.clone(),
            _ => "trusted".into(),
        };
        let timeout_ms = match map.get("timeoutMs") {
            Some(CanonicalValue::Int(ms)) if *ms > 0 => *ms as u64,
            _ => 10_000,
        };
        Ok(Self {
            name,
            path,
            source,
            expected_sha256: None,
            mode,
            security_profile,
            capabilities: ActorCapabilityMask::FULL,
            slice: 512,
            timeout: Duration::from_millis(timeout_ms),
        })
    }

    pub fn verify_integrity(&self) -> Result<()> {
        if let Some(expected) = self.expected_sha256 {
            let actual: [u8; 32] = Sha256::digest(self.source.as_bytes()).into();
            if actual != expected {
                return Err(Error::Integrity);
            }
        }
        Ok(())
    }

    pub fn resolve_policy(&self) -> Result<EngineSecurityPolicy> {
        let mut policy = match self.security_profile.as_str() {
            "l0" | "data-only" => EngineSecurityPolicy::data_only(),
            "l1-expr" => EngineSecurityPolicy::restricted_expr(),
            "l1-compute" | "l1-pure" => EngineSecurityPolicy::restricted_pure(),
            "l2" | "capability" => EngineSecurityPolicy::capability_sandbox(),
            "l3" | "trusted" => EngineSecurityPolicy::trusted_host(),
            _ => return Err(Error::InvalidValue),
        };
        policy.allow_filesystem = false;
        Ok(policy)
    }
}

/// Mode A host managing dynamically deployed Scheme components with readiness checks,
/// atomic replacement, and graceful drain.
pub struct SchemeComponentHost {
    backend: Arc<dyn ActorHostBackend>,
    components: Mutex<BTreeMap<String, Arc<Mutex<SchemeActor>>>>,
    draining: std::sync::atomic::AtomicBool,
}

impl SchemeComponentHost {
    pub fn new(backend: Arc<dyn ActorHostBackend>) -> Self {
        Self {
            backend,
            components: Mutex::new(BTreeMap::new()),
            draining: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn new_local() -> (Self, Arc<LocalActorBackend>) {
        let backend = LocalActorBackend::new();
        (Self::new(backend.clone()), backend)
    }

    /// Deploy or atomically replace a Scheme component by path.
    pub async fn deploy(&self, spec: SchemeComponentSpec) -> Result<String> {
        if self.draining.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Revoked);
        }
        spec.verify_integrity()?;
        let policy = spec.resolve_policy()?;
        let template = match spec.mode {
            VmExecutionMode::Shared => Some(build_shared_template(policy, &[])?),
            VmExecutionMode::Isolated => None,
        };
        let cfg = SchemeActorConfig {
            path: spec.path.clone(),
            mode: spec.mode,
            template,
            slice: spec.slice,
            capabilities: spec.capabilities,
            default_timeout: spec.timeout,
            ..Default::default()
        };
        let actor = SchemeActor::start(cfg, self.backend.clone(), &spec.name, &spec.source).await?;
        let path = spec.path.clone();
        let previous = self
            .components
            .lock()
            .await
            .insert(path.clone(), Arc::new(Mutex::new(actor)));
        if let Some(old) = previous {
            let _ = old.lock().await.stop().await;
        }
        Ok(path)
    }

    /// Deliver a message to a deployed component by path (e.g. `/user/risk-engine`).
    pub async fn deliver(&self, path: &str, message: Datum) -> Result<Datum> {
        if self.draining.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Revoked);
        }
        let handle = self
            .components
            .lock()
            .await
            .get(path)
            .cloned()
            .ok_or(Error::Denied)?;
        let mut guard = handle.lock().await;
        guard.deliver(message).await
    }

    /// Readiness probe returning all currently active component paths.
    pub async fn ready_components(&self) -> Vec<String> {
        let map = self.components.lock().await;
        map.keys().cloned().collect()
    }

    /// Gracefully drain all deployed components (`(actor-stopped!)` + retire all handles).
    pub async fn drain(&self) -> usize {
        self.draining
            .store(true, std::sync::atomic::Ordering::Release);
        let drained: Vec<_> = {
            let mut map = self.components.lock().await;
            std::mem::take(&mut *map).into_values().collect()
        };
        let count = drained.len();
        for comp in drained {
            let _ = comp.lock().await.stop().await;
        }
        count
    }
}
