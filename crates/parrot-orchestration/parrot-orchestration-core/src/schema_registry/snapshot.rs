use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

const FORMAT: u32 = 1;
const MAX_ENTRIES: usize = 4096;
const MAX_BYTES: usize = 16 * 1024 * 1024;

/// A data-only deployment artifact. Publish the digest through the trusted
/// deployment configuration, separately from the bytes being transported.
pub struct SchemaSnapshot {
    bytes: Vec<u8>,
}

impl SchemaSnapshot {
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(&self.bytes).into()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    scope: String,
    revision: u64,
    records: Vec<Record>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    descriptor: SchemaDescriptor,
    digest: [u8; 32],
    compatibility: CompatibilityMode,
    references: Vec<SchemaRef>,
    retired: bool,
}

fn check_binding(scope: &str, revision: u64) -> Result<(), SchemaError> {
    if scope.trim().is_empty() || scope.len() > 1024 || revision == 0 {
        return Err(rejected("invalid schema deployment binding"));
    }
    Ok(())
}

impl SchemaRegistry {
    /// Export frozen registrations and retirement tombstones in stable dependency
    /// order. A draft cannot silently disappear from a deployment.
    pub fn deployment_snapshot(
        &self,
        scope: &str,
        revision: u64,
    ) -> Result<SchemaSnapshot, SchemaError> {
        check_binding(scope, revision)?;
        let mut records = Vec::new();
        let mut emitted = BTreeSet::new();
        let mut remaining = MAX_BYTES;
        for root in self.entries.values().flat_map(|versions| versions.values()) {
            // References can only point to earlier registrations. Walk the DAG
            // iteratively so even a long dependency chain uses bounded stack.
            let mut pending = vec![(root, 0)];
            while let Some((entry, next)) = pending.last_mut() {
                if emitted.contains(&entry.identity) {
                    pending.pop();
                    continue;
                }
                if !entry.frozen && !entry.retired {
                    return Err(rejected("cannot deploy a draft schema"));
                }
                if let Some(key) = entry.references.get(*next) {
                    *next += 1;
                    let dependency = self
                        .get(&key.id, key.version)
                        .filter(|s| s.identity == *key)
                        .ok_or_else(|| rejected("missing schema dependency"))?;
                    pending.push((dependency, 0));
                    continue;
                }
                if records.len() >= MAX_ENTRIES {
                    return Err(rejected("too many schema registrations"));
                }
                let record = Record {
                    descriptor: entry.descriptor.clone(),
                    digest: entry.identity.digest,
                    compatibility: entry.compatibility,
                    references: entry.references.clone(),
                    retired: entry.retired,
                };
                let size = serde_json::to_vec(&record)
                    .map_err(|_| rejected("cannot encode registration"))?
                    .len();
                remaining = remaining
                    .checked_sub(size)
                    .ok_or_else(|| rejected("schema snapshot too large"))?;
                records.push(record);
                emitted.insert(&entry.identity);
                pending.pop();
            }
        }
        let bytes = serde_json::to_vec(&Manifest {
            format: FORMAT,
            scope: scope.to_owned(),
            revision,
            records,
        })
        .map_err(|_| rejected("cannot encode schema snapshot"))?;
        if bytes.len() > MAX_BYTES {
            return Err(rejected("schema snapshot too large"));
        }
        Ok(SchemaSnapshot { bytes })
    }

    /// Rebuild atomically from a pinned deployment, never from a run checkpoint.
    /// The caller supplies the trusted local compiler for Scheme descriptors.
    /// A digest supplied by the same untrusted source as the bytes is insufficient.
    pub fn restore_snapshot(
        bytes: &[u8],
        expected_digest: [u8; 32],
        scope: &str,
        revision: u64,
        mut compile: impl FnMut(&SchemaDescriptor) -> Result<Arc<dyn SchemaValidator>, SchemaError>,
    ) -> Result<Self, SchemaError> {
        check_binding(scope, revision)?;
        if bytes.len() > MAX_BYTES || <[u8; 32]>::from(Sha256::digest(bytes)) != expected_digest {
            return Err(rejected("invalid schema snapshot length or digest"));
        }
        let manifest: Manifest =
            serde_json::from_slice(bytes).map_err(|_| rejected("invalid schema snapshot"))?;
        if manifest.format != FORMAT
            || manifest.scope != scope
            || manifest.revision != revision
            || manifest.records.len() > MAX_ENTRIES
        {
            return Err(rejected("unexpected schema deployment"));
        }
        let mut registry = Self::default();
        let mut retired = Vec::new();
        for record in manifest.records {
            let descriptor = record.descriptor;
            descriptor.validate_definition()?;
            let key = if matches!(descriptor.source, SchemaSource::SchemeDatum(_)) {
                let validator = compile(&descriptor)?;
                if validator.descriptor() != &descriptor {
                    return Err(rejected("schema compiler returned a different descriptor"));
                }
                registry.register_validator(validator, record.compatibility, record.references)?
            } else {
                registry.register(descriptor, record.compatibility, record.references)?
            };
            if key.digest != record.digest {
                return Err(rejected("schema source digest mismatch"));
            }
            registry.freeze(&key)?;
            if record.retired {
                retired.push(key);
            }
        }
        for key in retired.into_iter().rev() {
            registry.retire(&key)?;
        }
        registry.origin = DeploymentOrigin::Restored(expected_digest);
        Ok(registry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn restore(bytes: &[u8]) -> Result<SchemaRegistry, SchemaError> {
        SchemaRegistry::restore_snapshot(bytes, Sha256::digest(bytes).into(), "orders", 1, |_| {
            panic!("native and projected descriptors must not call the Scheme compiler")
        })
    }

    fn fixture() -> SchemaSnapshot {
        let mut r = SchemaRegistry::default();
        let dependency = r
            .register(
                SchemaDescriptor::any("z").unwrap(),
                CompatibilityMode::Exact,
                vec![],
            )
            .unwrap();
        r.freeze(&dependency).unwrap();
        let invoice = SchemaDescriptor::json_projection(
            "a",
            1,
            serde_json::json!({"type":"integer"}),
            SchemaKind::Integer,
        )
        .unwrap();
        let key = r
            .register(invoice, CompatibilityMode::Full, vec![dependency])
            .unwrap();
        assert!(r.deployment_snapshot("orders", 1).is_err());
        r.freeze(&key).unwrap();
        r.deployment_snapshot("orders", 1).unwrap()
    }

    #[test]
    fn deployment_order_and_projected_validation_survive_restore() {
        let snapshot = fixture();
        let restored = restore(snapshot.as_bytes()).unwrap();
        let a = restored.get("a", 1).unwrap();
        let z = restored.get("z", 1).unwrap();
        assert!(restored.resolve_reference(&a.identity, &z.identity).is_ok());
        assert_eq!(a.compatibility, CompatibilityMode::Full);
        assert!(restored
            .validate(&a.descriptor, &OrchestrationValue::Integer(5))
            .is_ok());
        assert!(restored
            .validate(&a.descriptor, &OrchestrationValue::Null)
            .is_err());
        assert_eq!(
            restored
                .deployment_snapshot("orders", 1)
                .unwrap()
                .as_bytes(),
            snapshot.as_bytes()
        );
    }

    #[test]
    fn correctly_pinned_invalid_manifests_are_rejected() {
        let snapshot = fixture();
        let mutate = |f: fn(&mut Manifest)| {
            let mut manifest: Manifest = serde_json::from_slice(snapshot.as_bytes()).unwrap();
            f(&mut manifest);
            assert!(restore(&serde_json::to_vec(&manifest).unwrap()).is_err());
        };
        mutate(|m| m.format += 1);
        mutate(|m| m.records.reverse());
        mutate(|m| m.records[0].retired = true);
        mutate(|m| m.records[0].digest[0] ^= 1);
        mutate(|m| m.records[1].references[0].digest[0] ^= 1);
        mutate(|m| m.records[1].descriptor.version = 0);
        mutate(|m| m.records[1].descriptor = m.records[0].descriptor.clone());
        assert!(restore(b"{}").is_err());
        assert!(restore(&vec![0; MAX_BYTES + 1]).is_err());
    }

    #[test]
    fn deployment_pin_tracks_only_successful_schema_changes() {
        let snapshot = fixture();
        let mut restored = restore(snapshot.as_bytes()).unwrap();
        let key = restored.get("z", 1).unwrap().identity.clone();
        let pin = Some(snapshot.digest());
        assert_eq!(restored.deployment_pin().unwrap(), pin);
        restored.freeze(&key).unwrap();
        assert!(restored.retire(&key).is_err());
        assert!(restored
            .register(
                SchemaDescriptor::any("z").unwrap(),
                CompatibilityMode::Exact,
                vec![]
            )
            .is_err());
        assert_eq!(restored.deployment_pin().unwrap(), pin);

        let mut clone = restored.clone();
        let new_key = clone
            .register(
                SchemaDescriptor::any("new").unwrap(),
                CompatibilityMode::Exact,
                vec![],
            )
            .unwrap();
        clone.freeze(&new_key).unwrap();
        assert!(clone.deployment_pin().is_err());
        let replacement = clone.deployment_snapshot("orders", 1).unwrap();
        let rebound = restore(replacement.as_bytes()).unwrap();
        assert_eq!(
            rebound.deployment_pin().unwrap(),
            Some(replacement.digest())
        );
        assert_ne!(replacement.digest(), snapshot.digest());
        assert_eq!(restored.deployment_pin().unwrap(), pin);
        let parent = restored.get("a", 1).unwrap().identity.clone();
        restored.retire(&parent).unwrap();
        assert!(restored.deployment_pin().is_err());
        assert_eq!(SchemaRegistry::default().deployment_pin().unwrap(), None);
    }

    #[test]
    fn retired_dependency_chain_stays_reserved() {
        let mut r = restore(fixture().as_bytes()).unwrap();
        for id in ["a", "z"] {
            let key = r.get(id, 1).unwrap().identity.clone();
            r.retire(&key).unwrap();
        }
        let mut restored = restore(r.deployment_snapshot("orders", 1).unwrap().as_bytes()).unwrap();
        for id in ["a", "z"] {
            let entry = restored.get(id, 1).unwrap().clone();
            assert!(restored.admit(&entry.descriptor).is_err());
            assert!(restored.freeze(&entry.identity).is_err());
            assert!(restored
                .register(entry.descriptor, CompatibilityMode::Exact, vec![])
                .is_err());
        }
    }
}
