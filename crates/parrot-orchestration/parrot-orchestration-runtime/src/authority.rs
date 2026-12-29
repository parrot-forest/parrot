//! Live policy admission for pinned, tenant-specific capability snapshots.
use super::*;
use parrot_orchestration_core::CapabilityPolicy;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PolicyScope {
    pub application: String,
    pub runtime: String,
    pub tenant: String,
}

impl PolicyScope {
    pub fn new(application: &str, runtime: &str, tenant: &str) -> Self {
        Self {
            application: application.into(),
            runtime: runtime.into(),
            tenant: tenant.into(),
        }
    }

    pub fn validate(&self) -> Result<(), AuthorityError> {
        if [&self.application, &self.runtime, &self.tenant]
            .iter()
            .any(|s| s.trim().is_empty() || s.len() > 1024 || s.chars().any(char::is_control))
        {
            return Err(AuthorityError::Invalid);
        }
        Ok(())
    }

    pub fn validate_policy(&self, policy: &CapabilityPolicy) -> Result<(), AuthorityError> {
        self.validate()?;
        policy.validate().map_err(|_| AuthorityError::Invalid)?;
        if policy.delegations_used != 0
            || policy
                .grants
                .iter()
                .chain(&policy.denies)
                .any(|g| g.tenant_id != self.tenant)
        {
            return Err(AuthorityError::Invalid);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum AuthorityError {
    #[error("invalid policy or scope")]
    Invalid,
    #[error("policy revision or version conflict")]
    Conflict,
    #[error("policy source unavailable")]
    Unavailable,
    #[error("policy commit outcome unknown")]
    Unknown,
    #[error("no matching active policy")]
    Denied,
}

/// A revoked scope retains its revision and previous versions permanently.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicySnapshot {
    pub revision: u64,
    pub policy: Option<CapabilityPolicy>,
}

impl PolicySnapshot {
    pub fn check(
        &self,
        scope: &PolicyScope,
        requested: &CapabilitySet,
    ) -> Result<(), AuthorityError> {
        let policy = self.policy.as_ref().ok_or(AuthorityError::Denied)?;
        scope.validate_policy(policy)?;
        let root = CapabilitySet::scoped(policy.clone()).map_err(|_| AuthorityError::Invalid)?;
        if self.revision == 0 || !requested.is_narrower_than(&root) {
            return Err(AuthorityError::Denied);
        }
        Ok(())
    }
}

/// Opaque, process-local identity borrowed from a shared transactional backend.
/// Never persist it or compare connection strings as proof of co-location.
#[derive(Clone, Copy)]
pub struct EventPolicyDomain<'a>(&'a (dyn std::any::Any + Send + Sync));

impl<'a> EventPolicyDomain<'a> {
    /// Use the same shared, non-zero-sized backend object on both sides.
    pub fn new<T: 'static + Send + Sync>(backend: &'a T) -> Self {
        Self(backend)
    }
}

impl PartialEq for EventPolicyDomain<'_> {
    fn eq(&self, other: &Self) -> bool {
        std::mem::size_of_val(self.0) != 0
            && self.0.type_id() == other.0.type_id()
            && std::ptr::addr_eq(self.0, other.0)
    }
}

#[async_trait]
pub trait CapabilityAuthority: Send + Sync {
    /// Ok(None) means never provisioned. Lookup failures must return an error.
    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError>;

    /// Require the journal to serialize authorized appends with policy changes.
    /// An authority decorator must preserve this requirement.
    fn requires_atomic_event_policy(&self) -> bool {
        self.event_policy_domain().is_some()
    }

    /// Wrappers must forward the underlying authority's identity unchanged.
    fn event_policy_domain(&self) -> Option<EventPolicyDomain<'_>> {
        None
    }
}

/// Host-supplied requirements for one event CAS. The store verifies the
/// pinned scope, grant and time under the same transaction as the append.
pub struct EventWritePolicy<'a> {
    pub scope: &'a PolicyScope,
    pub revision: u64,
    pub capabilities: &'a CapabilitySet,
    pub capability: &'a str,
    pub resource: &'a str,
    pub operations: &'a [&'a str],
    pub deadline_unix_ms: Option<u64>,
}

impl EventWritePolicy<'_> {
    pub fn check(&self, current: &PolicySnapshot, now: u64) -> Result<(), AuthorityError> {
        if self.revision != current.revision
            || self.operations.is_empty()
            || self.deadline_unix_ms.is_some_and(|limit| now >= limit)
        {
            return Err(AuthorityError::Denied);
        }
        current.check(self.scope, self.capabilities)?;
        for operation in self.operations {
            self.capabilities
                .require_scoped(
                    &self.scope.tenant,
                    self.capability,
                    self.resource,
                    operation,
                    now,
                )
                .map_err(|_| AuthorityError::Denied)?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct MemoryCapabilityAuthority {
    scopes: RwLock<BTreeMap<PolicyScope, (PolicySnapshot, BTreeSet<String>)>>,
}

impl MemoryCapabilityAuthority {
    /// A None policy revokes the current version. Expected revision zero creates a scope.
    pub async fn publish(
        &self,
        scope: &PolicyScope,
        expected: u64,
        policy: Option<CapabilityPolicy>,
    ) -> Result<u64, AuthorityError> {
        scope.validate()?;
        if let Some(p) = &policy {
            scope.validate_policy(p)?;
        }
        let mut scopes = self.scopes.write().await;
        let previous = scopes.get(scope);
        if expected != previous.map_or(0, |r| r.0.revision)
            || policy.is_none() && previous.is_none_or(|r| r.0.policy.is_none())
            || policy
                .as_ref()
                .is_some_and(|p| previous.is_some_and(|r| r.1.contains(&p.policy_version)))
        {
            return Err(AuthorityError::Conflict);
        }
        let revision = expected.checked_add(1).ok_or(AuthorityError::Conflict)?;
        let mut versions = scopes.remove(scope).map(|r| r.1).unwrap_or_default();
        if let Some(p) = &policy {
            versions.insert(p.policy_version.clone());
        }
        scopes.insert(
            scope.clone(),
            (PolicySnapshot { revision, policy }, versions),
        );
        Ok(revision)
    }
}

#[async_trait]
impl CapabilityAuthority for MemoryCapabilityAuthority {
    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
        scope.validate()?;
        Ok(self.scopes.read().await.get(scope).map(|r| r.0.clone()))
    }
}

impl InlineRuntime {
    pub(super) async fn check_live_checkpoint(
        &self,
        cp: &RunCheckpoint,
    ) -> Result<(), RuntimeError> {
        if self.authority.is_none() {
            return Ok(());
        }
        let denied = || RuntimeError::CapabilityDenied {
            node: "checkpoint".into(),
            capability: "missing pinned policy".into(),
        };
        let ctx = &cp.admission.as_ref().ok_or_else(denied)?.context;
        let caps = ctx.capabilities.as_ref().ok_or_else(denied)?;
        if !caps.is_narrower_than(&self.capabilities.for_tenant(&ctx.tenant_id)) {
            return Err(denied());
        }
        self.check_live(&ctx.tenant_id, caps, "checkpoint").await
    }

    /// Fail closed on missing, unavailable, replaced or revoked policies.
    pub fn with_capability_authority(mut self, authority: Arc<dyn CapabilityAuthority>) -> Self {
        self.authority = Some(authority);
        self
    }

    pub(super) async fn check_live(
        &self,
        tenant: &str,
        capabilities: &CapabilitySet,
        node: &str,
    ) -> Result<(), RuntimeError> {
        let Some(source) = &self.authority else {
            return Ok(());
        };
        let scope = PolicyScope::new(&self.application_id, &self.runtime_id, tenant);
        let result =
            tokio_orchestration::time::timeout(Duration::from_secs(5), source.current(&scope))
                .await
                .map_err(|_| AuthorityError::Unavailable)
                .and_then(|r| r)
                .and_then(|p| p.ok_or(AuthorityError::Denied))
                .and_then(|p| p.check(&scope, capabilities));
        result.map_err(|e| RuntimeError::CapabilityDenied {
            node: node.to_owned(),
            capability: e.to_string(),
        })
    }
}

impl MemoryControlPlane {
    pub(super) async fn check_live_tenant(&self, tenant: &str) -> Result<(), ControlPlaneError> {
        if self.runtime.authority.is_none() {
            return Ok(());
        }
        self.runtime
            .check_live(
                tenant,
                &self.runtime.capabilities.for_tenant(tenant),
                "control",
            )
            .await
            .map_err(|e| ControlPlaneError::Rejected(e.to_string()))
    }
}
