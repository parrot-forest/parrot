use crate::{OrchestrationValue, SchemaDescriptor, SchemaError, SchemaKind, SchemaSource};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

mod snapshot;
pub use snapshot::SchemaSnapshot;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CompatibilityMode {
    #[default]
    Exact,
    Backward,
    Forward,
    Full,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaRef {
    pub id: String,
    pub version: u64,
    pub digest: [u8; 32],
}

/// Compiled by a trusted adapter before deployment. Implementations must be
/// deterministic and side-effect free. No validator is loaded from a checkpoint.
pub trait SchemaValidator: Send + Sync {
    fn descriptor(&self) -> &SchemaDescriptor;
    fn validate(&self, value: &OrchestrationValue) -> Result<(), SchemaError>;
    fn accepts_schema(&self, other: &SchemaDescriptor) -> bool;
}

#[derive(Clone)]
pub struct RegisteredSchema {
    pub descriptor: SchemaDescriptor,
    pub identity: SchemaRef,
    pub compatibility: CompatibilityMode,
    pub references: Vec<SchemaRef>,
    validator: Option<Arc<dyn SchemaValidator>>,
    frozen: bool,
    retired: bool,
}

impl RegisteredSchema {
    fn accepts(&self, other: &Self) -> bool {
        if self.references != other.references {
            return false;
        }
        if self.descriptor.source == other.descriptor.source
            && self.descriptor.kind == other.descriptor.kind
        {
            return true;
        }
        if let Some(validator) = &self.validator {
            return validator.accepts_schema(&other.descriptor);
        }
        matches!(self.descriptor.source, SchemaSource::Native)
            && (self.descriptor.kind == SchemaKind::Any
                || (matches!(other.descriptor.source, SchemaSource::Native)
                    && self.descriptor.kind == SchemaKind::Number
                    && other.descriptor.kind == SchemaKind::Integer))
    }
}

/// Clone a registry into a deployment to pin a snapshot across a rollout.
#[derive(Clone, Default)]
pub struct SchemaRegistry {
    entries: BTreeMap<String, BTreeMap<u64, RegisteredSchema>>,
    origin: DeploymentOrigin,
}

#[derive(Clone, Copy, Default)]
enum DeploymentOrigin {
    #[default]
    Local,
    Restored([u8; 32]),
    Modified,
}

impl DeploymentOrigin {
    fn invalidate(&mut self) {
        if matches!(self, Self::Restored(_)) {
            *self = Self::Modified;
        }
    }
}

fn rejected(message: &str) -> SchemaError {
    SchemaError::Registry(message.into())
}

impl SchemaRegistry {
    /// The independently verified snapshot digest, including its scope and revision.
    /// Local registries retain the original unpinned contract. A modified snapshot
    /// must be published and restored again before binding a deployment.
    pub fn deployment_pin(&self) -> Result<Option<[u8; 32]>, SchemaError> {
        match self.origin {
            DeploymentOrigin::Local => Ok(None),
            DeploymentOrigin::Restored(digest) => Ok(Some(digest)),
            DeploymentOrigin::Modified => {
                Err(rejected("modified schema deployment requires a new pin"))
            }
        }
    }

    pub fn register(
        &mut self,
        schema: SchemaDescriptor,
        mode: CompatibilityMode,
        refs: Vec<SchemaRef>,
    ) -> Result<SchemaRef, SchemaError> {
        if matches!(schema.source, SchemaSource::SchemeDatum(_)) {
            return Err(SchemaError::Unbound(schema.id));
        }
        self.insert(schema, mode, refs, None)
    }

    pub fn register_validator(
        &mut self,
        validator: Arc<dyn SchemaValidator>,
        mode: CompatibilityMode,
        refs: Vec<SchemaRef>,
    ) -> Result<SchemaRef, SchemaError> {
        let schema = validator.descriptor().clone();
        if !matches!(schema.source, SchemaSource::SchemeDatum(_)) {
            return Err(rejected("expected a Scheme descriptor"));
        }
        self.insert(schema, mode, refs, Some(validator))
    }

    fn insert(
        &mut self,
        descriptor: SchemaDescriptor,
        compatibility: CompatibilityMode,
        mut references: Vec<SchemaRef>,
        validator: Option<Arc<dyn SchemaValidator>>,
    ) -> Result<SchemaRef, SchemaError> {
        descriptor.validate_definition()?;
        if self.get(&descriptor.id, descriptor.version).is_some() {
            return Err(rejected("schema version already registered"));
        }
        references.sort();
        if references.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(rejected("duplicate schema reference"));
        }
        for reference in &references {
            self.active(reference)?;
        }
        let digest = match &descriptor.source {
            SchemaSource::SchemeDatum(bytes) => Sha256::digest(bytes),
            _ => Sha256::digest(
                serde_json::to_vec(&(&descriptor.source, &descriptor.kind))
                    .map_err(|_| rejected("cannot encode schema"))?,
            ),
        };
        let identity = SchemaRef {
            id: descriptor.id.clone(),
            version: descriptor.version,
            digest: digest.into(),
        };
        self.entries.entry(identity.id.clone()).or_default().insert(
            identity.version,
            RegisteredSchema {
                descriptor,
                identity: identity.clone(),
                compatibility,
                references,
                validator,
                frozen: false,
                retired: false,
            },
        );
        self.origin.invalidate();
        Ok(identity)
    }

    pub fn get(&self, id: &str, version: u64) -> Option<&RegisteredSchema> {
        self.entries.get(id)?.get(&version)
    }

    fn active(&self, key: &SchemaRef) -> Result<&RegisteredSchema, SchemaError> {
        self.get(&key.id, key.version)
            .filter(|entry| entry.frozen && !entry.retired && entry.identity == *key)
            .ok_or_else(|| rejected("reference not frozen, retired or digest mismatch"))
    }

    pub fn resolve_reference(
        &self,
        base: &SchemaRef,
        target: &SchemaRef,
    ) -> Result<&RegisteredSchema, SchemaError> {
        if !self.active(base)?.references.contains(target) {
            return Err(rejected("reference not declared"));
        }
        self.active(target)
    }

    fn entry_mut(&mut self, key: &SchemaRef) -> Result<&mut RegisteredSchema, SchemaError> {
        self.entries
            .get_mut(&key.id)
            .and_then(|versions| versions.get_mut(&key.version))
            .filter(|entry| entry.identity == *key && !entry.retired)
            .ok_or_else(|| rejected("unknown or retired schema"))
    }

    pub fn freeze(&mut self, key: &SchemaRef) -> Result<(), SchemaError> {
        self.entry_mut(key)?.frozen = true;
        Ok(())
    }

    pub fn retire(&mut self, key: &SchemaRef) -> Result<(), SchemaError> {
        if self
            .entries
            .values()
            .flat_map(|m| m.values())
            .any(|e| !e.retired && e.references.contains(key))
        {
            return Err(rejected("schema is referenced by another live version"));
        }
        self.entry_mut(key)?.retired = true;
        self.origin.invalidate();
        Ok(())
    }

    pub fn check_compatibility(
        &self,
        old: &SchemaRef,
        new: &SchemaRef,
    ) -> Result<bool, SchemaError> {
        let before = self.active(old)?;
        let after = self.active(new)?;
        if old.id != new.id {
            return Ok(false);
        }
        Ok(match after.compatibility {
            CompatibilityMode::Exact => {
                old.digest == new.digest
                    && before.references == after.references
                    && before.descriptor.kind == after.descriptor.kind
            }
            CompatibilityMode::Backward => after.accepts(before),
            CompatibilityMode::Forward => before.accepts(after),
            CompatibilityMode::Full => before.accepts(after) && after.accepts(before),
        })
    }

    pub fn admit(&self, schema: &SchemaDescriptor) -> Result<(), SchemaError> {
        schema.validate_definition()?;
        match self.get(&schema.id, schema.version) {
            Some(entry) if entry.descriptor != *schema || entry.retired || !entry.frozen => {
                Err(rejected("schema differs from active registration"))
            }
            None if matches!(schema.source, SchemaSource::SchemeDatum(_)) => {
                Err(SchemaError::Unbound(schema.id.clone()))
            }
            _ => Ok(()),
        }
    }

    pub fn validate(
        &self,
        schema: &SchemaDescriptor,
        value: &OrchestrationValue,
    ) -> Result<(), SchemaError> {
        self.admit(schema)?;
        if let Some(validator) = self
            .get(&schema.id, schema.version)
            .and_then(|e| e.validator.as_ref())
        {
            schema.validate_kind(value)?;
            validator.validate(value)
        } else {
            schema.validate(value)
        }
    }
}
