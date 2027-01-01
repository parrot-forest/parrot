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

impl PartitionMember {
    fn from_entity(layout: &PartitionLayout, e: ShardEntity) -> Self {
        Self {
            partition: layout.partition_index(&e.key),
            key: e.key,
            resource: e.resource,
            generation: e.generation,
            snapshot: e.snapshot,
        }
    }
}

/// A write capability for one activation. Call require_current in the business
/// transaction before modifying that member's state.
#[cfg(feature = "postgres")]
#[derive(Clone)]
pub struct PostgresPartitionMember {
    member: PartitionMember,
    pub(super) activation: postgres::Activation,
    pub(super) layout_revision: u64,
}

#[cfg(feature = "postgres")]
impl PostgresPartitionMember {
    pub fn member(&self) -> &PartitionMember {
        &self.member
    }

    /// Holds the partition and member locks until commit or rollback. A stale
    /// activation fails with SQLSTATE 55000. Authorization stays with the host.
    /// This check alone does not fence layout changes. Use routed operations
    /// for units that can migrate independently of their partition.
    pub async fn require_current(
        &self,
        tx: &mut sqlx::PgTransaction<'_>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT parrot_shard.require_member($1,$2,$3,$4::text::uuid)")
            .bind(&self.activation.group)
            .bind(&self.member.resource)
            .bind(&self.member.key)
            .bind(self.activation.ticket.to_string())
            .execute(&mut **tx)
            .await?;
        Ok(())
    }
}

#[cfg(feature = "postgres")]
pub enum PostgresPartitionMemberFactory {
    Memory(
        Arc<dyn Fn(PostgresPartitionMember) -> ActorResult<Box<dyn MemoryEntity>> + Send + Sync>,
    ),
    Actor(Arc<dyn Fn(PostgresPartitionMember) -> ActorResult<RuntimeActor> + Send + Sync>),
}

#[cfg(feature = "postgres")]
impl PostgresPartitionMemberFactory {
    pub(crate) fn bind(self, layout: PartitionLayout) -> ShardEntityFactory {
        let member = move |mut e: ShardEntity| {
            let activation = e
                .effect_ticket
                .take()
                .ok_or_else(|| error("missing partition member ticket"))?;
            Ok::<_, ActorError>(PostgresPartitionMember {
                member: PartitionMember::from_entity(&layout, e),
                activation,
                layout_revision: layout.revision,
            })
        };
        match self {
            Self::Memory(factory) => {
                ShardEntityFactory::Memory(Arc::new(move |e| factory(member(e)?)))
            }
            Self::Actor(factory) => {
                ShardEntityFactory::Actor(Arc::new(move |e| factory(member(e)?)))
            }
        }
    }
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
        let member = move |e: ShardEntity| PartitionMember::from_entity(&layout, e);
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
pub(super) struct Lease {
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
    pub(super) fn managed_slot(&self, key: &str) -> Option<(usize, Arc<Mutex<Lease>>)> {
        let claims = self.fencing.partitions()?;
        let placement = self.placement.read().unwrap_or_else(|e| e.into_inner());
        let partition = placement.layout.partition_index(key);
        Some((partition, claims.slot(partition)))
    }

    pub(super) async fn forget_superseded_partition(
        &mut self,
        key: &str,
        record: &OwnershipRecord,
    ) {
        if let Some((_, slot)) = self.managed_slot(key) {
            let mut lease = slot.lock().await;
            if lease.record.as_ref() == Some(record) {
                *lease = Lease::default();
            }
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
            let recovering = matches!(self.entities.get(key),
                Some(Entity::Claim { expected: Some(previous), .. }) if *previous < record.generation);
            if (self.entities.contains_key(key) && !recovering) || lease.members.contains(key) {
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
        let Some(Entity::Retiring { record, .. }) = self.entities.get(key) else {
            return Err(error("managed member has not drained"));
        };
        #[cfg(feature = "postgres")]
        if let Some(ticket) = self.member_ticket {
            self.fencing
                .member_fence(record, key, ticket, false, self.timeout)
                .await?;
        }
        let mut lease = slot.lock().await;
        // Another member may have observed a successor and discarded this
        // generation. Its replacement must not be released by this worker.
        if self.fencing.allows_takeover() && lease.record.as_ref() != Some(record) {
            return Ok(());
        }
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
