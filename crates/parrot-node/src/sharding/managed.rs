//! Shared Directory ownership, with a separate ordered worker per logical key.
use super::*;
use std::collections::HashSet;

/// A key activated under a partition lease. The partition generation may span
/// several activations of this key. Per-key state belongs in the application,
/// never in the partition's shared Directory value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionMember {
    pub key: String,
    pub partition: usize,
    pub resource: String,
    pub generation: u64,
    /// Restored only when a per-key snapshot store is installed.
    pub snapshot: Option<ShardMigrationSnapshot>,
}

/// Select per-key supervision without changing partition ownership.
pub enum PartitionMemberFactory {
    Memory(Arc<dyn Fn(PartitionMember) -> ActorResult<Box<dyn MemoryEntity>> + Send + Sync>),
    /// Persist each memory entity before stopping it. A failed save blocks
    /// retirement and prevents releasing the partition to another host.
    MemoryWithSnapshots {
        factory: Arc<dyn Fn(PartitionMember) -> ActorResult<Box<dyn MemoryEntity>> + Send + Sync>,
        store: Arc<dyn ShardMigrationSnapshotStore>,
    },
    Actor(Arc<dyn Fn(PartitionMember) -> ActorResult<RuntimeActor> + Send + Sync>),
}

impl PartitionMemberFactory {
    pub(crate) fn bind(
        self,
        layout: PartitionLayout,
    ) -> (
        ShardEntityFactory,
        Option<Arc<dyn ShardMigrationSnapshotStore>>,
    ) {
        let member = move |e: ShardEntity| PartitionMember {
            partition: layout.partition_index(&e.key),
            key: e.key,
            resource: e.resource,
            generation: e.generation,
            snapshot: e.snapshot,
        };
        let mut snapshots = None;
        let factory = match self {
            Self::MemoryWithSnapshots { factory, store } => {
                snapshots = Some(store);
                ShardEntityFactory::Memory(Arc::new(move |e| factory(member(e))))
            }
            Self::Memory(factory) => {
                ShardEntityFactory::Memory(Arc::new(move |e| factory(member(e))))
            }
            Self::Actor(factory) => {
                ShardEntityFactory::Actor(Arc::new(move |e| factory(member(e))))
            }
        };
        (factory, snapshots)
    }
}

#[derive(Default)]
pub(crate) struct PartitionClaims {
    // Sparse and bounded by the immutable layout. Never hold this map lock
    // across a Directory operation or a user callback.
    slots: std::sync::Mutex<HashMap<usize, Arc<Mutex<Lease>>>>,
}

#[derive(Default)]
struct Lease {
    record: Option<OwnershipRecord>,
    members: HashSet<String>,
    // Only the original key can retry a request whose outcome is unknown.
    pending: Option<String>,
}

pub(super) fn resource(prefix: &str, partition: usize) -> String {
    // An ordinary shard key is a single validated path segment.
    format!("{prefix}partitions/{partition}")
}

impl PartitionClaims {
    fn slot(&self, partition: usize) -> Arc<Mutex<Lease>> {
        self.slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(partition)
            .or_default()
            .clone()
    }
}

impl EntityHost {
    fn managed_slot(&self, key: &str) -> Option<(usize, Arc<Mutex<Lease>>)> {
        match &self.fencing {
            fence::Fencing::Managed(claims) => {
                let placement = self.placement.read().unwrap_or_else(|e| e.into_inner());
                let partition = placement.layout.partition_index(key);
                Some((partition, claims.slot(partition)))
            }
            _ => None,
        }
    }

    pub(super) async fn claim(&mut self, key: &str) -> ActorResult<()> {
        if !matches!(self.entities.get(key), None | Some(Entity::Claim { .. })) {
            return Ok(());
        }
        let Some((partition, slot)) = self.managed_slot(key) else {
            return self
                .claim_resource(key, format!("{}{key}", self.prefix))
                .await;
        };
        let mut lease = slot.lock().await;
        if lease.pending.as_deref().is_some_and(|other| other != key) {
            return Err(error("partition ownership change unresolved"));
        }
        if let Some(record) = &lease.record {
            if self.entities.contains_key(key) || lease.members.contains(key) {
                return Err(error("duplicate managed partition member"));
            }
            self.entities
                .insert(key.into(), Entity::Owned(record.clone()));
        } else {
            let result = self
                .claim_resource(key, resource(&self.prefix, partition))
                .await;
            if matches!(self.entities.get(key), Some(Entity::Claim { .. })) {
                lease.pending = Some(key.to_owned());
            } else {
                lease.pending = None;
            }
            result?;
            let Some(Entity::Owned(record)) = self.entities.get(key) else {
                return Err(error("managed partition claim is unresolved"));
            };
            lease.record = Some(record.clone());
        }
        lease.members.insert(key.to_owned());
        Ok(())
    }

    pub(super) async fn release(&mut self, key: &str) -> ActorResult<()> {
        let Some((_, slot)) = self.managed_slot(key) else {
            return self.release_resource(key).await;
        };
        let mut lease = slot.lock().await;
        let Some(Entity::Retiring { record, .. }) = self.entities.get(key) else {
            return Err(error("managed member has not drained"));
        };
        if lease.record.as_ref() != Some(record) || !lease.members.contains(key) {
            return Err(error("managed partition generation mismatch"));
        }
        if lease.members.len() == 1 {
            lease.pending = Some(key.to_owned());
            self.release_resource(key).await?;
            *lease = Lease::default();
        } else {
            lease.members.remove(key);
        }
        Ok(())
    }
}
