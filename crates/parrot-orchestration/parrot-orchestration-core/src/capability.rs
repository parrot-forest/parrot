use crate::{CapabilityError, CapabilitySet, NodeSpec, OrchestrationValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityGrant {
    pub name: String,
    pub tenant_id: String,
    pub resource: Option<String>,
    pub operations: BTreeSet<String>,
    pub expires_unix_ms: Option<u64>,
    pub delegation_depth: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityPolicy {
    pub policy_version: String,
    pub grants: Vec<CapabilityGrant>,
    pub denies: Vec<CapabilityGrant>,
    #[serde(default)]
    pub delegations_used: u8,
}

fn valid(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 1024 && !s.chars().any(char::is_control)
}

impl CapabilityGrant {
    fn valid(&self) -> bool {
        valid(&self.name)
            && valid(&self.tenant_id)
            && self.resource.as_deref().is_none_or(valid)
            && !self.operations.is_empty()
            && self.operations.len() <= 256
            && self.operations.iter().all(|s| valid(s))
    }

    fn matches(&self, tenant: &str, name: &str, resource: &str, operation: &str, now: u64) -> bool {
        self.tenant_id == tenant
            && self.expires_unix_ms.is_none_or(|e| now < e)
            && self.name == name
            && self.resource.as_deref().is_none_or(|r| r == resource)
            && self.operations.contains(operation)
    }
}

impl CapabilityPolicy {
    pub fn validate(&self) -> Result<(), CapabilityError> {
        if !valid(&self.policy_version)
            || self.grants.len().saturating_add(self.denies.len()) > 4096
            || !self
                .grants
                .iter()
                .chain(&self.denies)
                .all(CapabilityGrant::valid)
        {
            return Err(CapabilityError::Denied("invalid capability policy".into()));
        }
        Ok(())
    }

    fn permits(&self, tenant: &str, name: &str, resource: &str, operation: &str, now: u64) -> bool {
        let matches = |g: &CapabilityGrant| g.matches(tenant, name, resource, operation, now);
        !self.denies.iter().any(matches)
            && self
                .grants
                .iter()
                .any(|g| matches(g) && g.delegation_depth >= self.delegations_used)
    }

    fn narrows(&self, parent: &Self) -> bool {
        self.policy_version == parent.policy_version
            && self.grants == parent.grants
            && self.denies == parent.denies
            && self.delegations_used >= parent.delegations_used
    }
}

impl CapabilitySet {
    pub fn for_tenant(&self, tenant: &str) -> Self {
        let mut scoped = self.clone();
        if let Some(policy) = &mut scoped.policy {
            policy.grants.retain(|g| g.tenant_id == tenant);
            policy.denies.retain(|g| g.tenant_id == tenant);
            let available: BTreeSet<_> = policy.grants.iter().map(|g| g.name.as_str()).collect();
            scoped.names.retain(|n| available.contains(n.as_str()));
        }
        scoped
    }

    pub fn admit_tenant(
        &self,
        tenant: &str,
        requested: Option<&Self>,
    ) -> Result<Self, CapabilityError> {
        if let Some(policy) = &self.policy {
            policy.validate()?;
            if !valid(tenant) {
                return Err(CapabilityError::Denied("missing tenant".into()));
            }
        }
        let host = self.for_tenant(tenant);
        match requested {
            None => Ok(host),
            Some(req) if req.policy.is_some() && req.is_narrower_than(self) => {
                host.admit(&req.for_tenant(tenant))
            }
            Some(req) => host.admit(req),
        }
    }

    pub fn scoped(policy: CapabilityPolicy) -> Result<Self, CapabilityError> {
        policy.validate()?;
        Ok(Self {
            names: policy.grants.iter().map(|g| g.name.clone()).collect(),
            policy: Some(policy),
        })
    }

    pub fn is_narrower_than(&self, parent: &Self) -> bool {
        self.names.is_subset(&parent.names)
            && match (&self.policy, &parent.policy) {
                (None, None) => true,
                (Some(child), Some(root)) => child.narrows(root),
                _ => false,
            }
    }

    /// Only the trusted host may supply the policy. A caller can request fewer names.
    pub fn admit(&self, requested: &Self) -> Result<Self, CapabilityError> {
        if let Some(name) = requested.names.difference(&self.names).next() {
            return Err(CapabilityError::Denied(name.clone()));
        }
        let mut child = requested.clone();
        if child.policy.is_none() {
            child.policy.clone_from(&self.policy);
        }
        if !child.is_narrower_than(self) {
            return Err(CapabilityError::Denied("policy or scope mismatch".into()));
        }
        if let Some(policy) = &child.policy {
            policy.validate()?;
        }
        Ok(child)
    }

    /// Propagate the entire deny list and consume one level of delegation.
    pub fn delegated(&self) -> Result<Self, CapabilityError> {
        let mut child = self.clone();
        if let Some(policy) = &mut child.policy {
            policy.validate()?;
            policy.delegations_used = policy
                .delegations_used
                .checked_add(1)
                .ok_or_else(|| CapabilityError::Denied("delegation exhausted".into()))?;
            child.names.retain(|n| {
                policy
                    .grants
                    .iter()
                    .any(|g| &g.name == n && g.delegation_depth >= policy.delegations_used)
            });
        }
        Ok(child)
    }

    pub fn for_node(
        &self,
        node: &NodeSpec,
        tenant: &str,
        now: u64,
    ) -> Result<Self, CapabilityError> {
        let mut scoped = self.for_tenant(tenant);
        if let Some(policy) = &self.policy {
            policy.validate()?;
            if !valid(tenant) {
                return Err(CapabilityError::Denied("missing tenant".into()));
            }
            let field = |key: &str, default: &String| match node.metadata.get(key) {
                None => Ok(default.clone()),
                Some(OrchestrationValue::Text(s)) if valid(s) => Ok(s.clone()),
                _ => Err(CapabilityError::Denied(key.into())),
            };
            let resource = field("parrot.auth.resource", &node.id)?;
            let operation = field("parrot.auth.operation", &node.kind)?;
            scoped
                .names
                .retain(|name| policy.permits(tenant, name, &resource, &operation, now));
        }
        for name in &node.required_capabilities.names {
            scoped.require(name)?;
        }
        Ok(scoped)
    }
}
