//! Bounded, path-aware shard hosting for an explicitly configured Node cluster.
//!
//! Graceful handoff drains the router, retires the child and releases its exact
//! generation. PostgreSQL-fenced hosts also converge placement on surviving
//! routes and conditionally claim held generations on demand.
pub(crate) mod fence;
mod host;
mod layout;
mod lifecycle;
mod managed;
pub use managed::{PartitionMember, PartitionMemberFactory};
#[cfg(feature = "postgres")]
pub use managed::{PostgresPartitionMember, PostgresPartitionMemberFactory};
mod migration;
pub(crate) mod owned;
#[cfg(feature = "postgres")]
pub mod postgres;
mod reachability;

use host::Host;
use owned::{call, resolve, Owned};
use parrot::system::{ParrotActorSystem, PrefixResolver};
use parrot::thread::system::ThreadActorSystem;
use parrot_api::{
    actor::{Actor, ActorState},
    address::{stop_for_owned_cleanup, ActorRef},
    context::ActorContext,
    engine::{AsyncEngineRuntime, RuntimeActor, SpawnOptions},
    errors::ActorError,
    trace,
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use parrot_remote::{
    codec_registry::CodecRegistry,
    roles::directory::ownership::{
        OwnershipClusterClient, OwnershipCommand, OwnershipOutcome, OwnershipRecord,
        OwnershipStatus, OwnershipValue,
    },
    sharding::HashRing,
    NodeAddr, RemoteActorSystem,
};
use sha2::{Digest, Sha256};
use std::{
    any::Any,
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock, RwLock,
    },
    time::Duration,
};
use tokio::sync::{oneshot, Mutex, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};

fn error(text: impl Into<String>) -> ActorError {
    ActorError::MessageHandlingError(text.into())
}
fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn segment(text: &str, max: usize) -> bool {
    !text.is_empty()
        && text.len() <= max
        && text != "."
        && text != ".."
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

pub(crate) mod capacity;
pub use capacity::{
    ShardCapacityPlan, ShardLoad, ShardMessageCost, ShardNodeCapacity, ShardNodePolicy,
};
mod migration_limit;
mod placement_policy;
pub use placement_policy::{ShardNodeDescriptor, ShardNodeObservation, ShardPlacementPolicy};
mod policy;
pub use layout::{PartitionHashAlgorithm, PartitionKeyCodec, PartitionLayout, PartitionMode};
pub use lifecycle::ShardLifecyclePolicy;
pub use migration::{
    FileShardInputStore, FileShardMigrationSnapshotStore, FileShardMigrationStore,
    MemoryShardInputStore, ShardInputLimits, ShardInputReceipt, ShardInputReceiptState,
    ShardInputRecord, ShardInputStore, ShardInputStoreFactory, ShardMigrationController,
    ShardMigrationPhase, ShardMigrationPlan, ShardMigrationSnapshot, ShardMigrationSnapshotStore,
    ShardMigrationStore, MAX_SHARD_MIGRATION_SNAPSHOT_BYTES,
};
pub use migration_limit::{ShardMigrationLimiter, ShardMigrationLimits};
pub use policy::ShardHostPolicy;

/// Operator-owned routing and resource limits. Members are exact authenticated
/// routes, independent of the Directory voting configuration and SWIM suspicion.
#[derive(Clone, Debug)]
pub struct ShardConfig {
    pub name: String,
    pub members: Vec<NodeAddr>,
    pub directory_group: String,
    pub directory_routes: Vec<NodeAddr>,
    pub max_entities: usize,
    /// Includes queued and executing local work and outgoing exchanges. Excess
    /// calls fail immediately; no unbounded waiting queue is created here.
    pub max_inflight: usize,
    /// Bounds authority requests and connection establishment, not actor work.
    pub authority_timeout: Duration,
}

/// Additional Directory authorities for a partitioned shard family.
///
/// The legacy [`ShardConfig`] keeps one default Directory group. This
/// collection is an opt-in installation input for layouts that map partitions
/// to multiple groups. A group name must occur in the layout's
/// `authority_group_map`, and each group is constructed with its own route
/// set. The map is immutable after installation.
#[derive(Clone, Debug, Default)]
pub struct ShardAuthorityGroups {
    groups: BTreeMap<String, Vec<NodeAddr>>,
}

impl ShardAuthorityGroups {
    /// Create an empty group map. The default `ShardConfig` group is added by
    /// the installation helper when no explicit map is supplied for it.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add or replace a group's authenticated Directory routes.
    pub fn insert(
        &mut self,
        group: impl Into<String>,
        routes: Vec<NodeAddr>,
    ) -> Option<Vec<NodeAddr>> {
        self.groups.insert(group.into(), routes)
    }

    /// Return the configured routes for a group.
    pub fn get(&self, group: &str) -> Option<&[NodeAddr]> {
        self.groups.get(group).map(Vec::as_slice)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &[NodeAddr])> {
        self.groups
            .iter()
            .map(|(name, routes)| (name.as_str(), routes.as_slice()))
    }
}
impl ShardConfig {
    pub fn new(
        name: impl Into<String>,
        members: Vec<NodeAddr>,
        directory_group: impl Into<String>,
        directory_routes: Vec<NodeAddr>,
    ) -> Self {
        Self {
            members,
            name: name.into(),
            directory_group: directory_group.into(),
            directory_routes,
            max_entities: 1024,
            max_inflight: 256,
            authority_timeout: Duration::from_secs(5),
        }
    }
}

/// The factory receives the committed generation and latest externalized state.
/// Keep business replies successful for domain rejections. This capability
/// fences the Directory register only; it cannot fence arbitrary external I/O.
#[derive(Clone)]
pub struct ShardEntity {
    pub key: String,
    pub resource: String,
    pub generation: u64,
    pub value: Option<OwnershipValue>,
    /// Latest application snapshot restored from the optional snapshot store.
    /// The factory owns the decoding policy and may ignore this field.
    pub snapshot: Option<ShardMigrationSnapshot>,
    authority: OwnershipClusterClient,
    #[cfg(feature = "postgres")]
    effect_ticket: Option<postgres::Activation>,
}
impl ShardEntity {
    /// Bearer ticket for this activation's PostgreSQL effect receiver. Pass it
    /// to require_current in the same transaction as the matching business write.
    #[cfg(feature = "postgres")]
    pub fn postgres_effect_ticket(&self) -> Option<uuid::Uuid> {
        self.effect_ticket.as_ref().map(|a| a.ticket)
    }
    /// Commit a state write under an application-persisted window and opaque request ID.
    /// Retry with the same window, ID, generation, expected revision and value.
    pub async fn write_value_in_window(
        &self,
        window: u64,
        request_id: &str,
        expected_revision: Option<u64>,
        value: Vec<u8>,
        timeout: Duration,
    ) -> ActorResult<OwnershipStatus> {
        self.authority
            .write_in_window(
                window,
                request_id,
                &OwnershipCommand::WriteValue {
                    resource: self.resource.clone(),
                    generation: self.generation,
                    expected_revision,
                    value,
                },
                timeout,
            )
            .await
            .map_err(|e| error(e.to_string()))
    }
    /// Permanently acknowledge all windows up to and including `through` on this host/resource.
    pub async fn retire_write_windows(
        &self,
        through: u64,
        timeout: Duration,
    ) -> ActorResult<OwnershipStatus> {
        self.authority
            .retire_write_windows(&self.resource, through, timeout)
            .await
            .map_err(|e| error(e.to_string()))
    }
    /// A fresh committed state observation. Inspect its ownership before using
    /// the value: an operator may have fenced this generation since activation.
    pub async fn read_value(&self, timeout: Duration) -> ActorResult<OwnershipStatus> {
        self.authority
            .read_value(&self.resource, timeout)
            .await
            .map_err(|e| error(e.to_string()))
    }
    /// An explicit, immutable application write. Reuse an ID only with identical
    /// generation/revision/value bytes. Timeout does not undo a committed write.
    pub async fn write_value(
        &self,
        request_id: &str,
        expected_revision: Option<u64>,
        value: Vec<u8>,
        timeout: Duration,
    ) -> ActorResult<OwnershipStatus> {
        if request_id.is_empty()
            || request_id.len() > 128
            || request_id.chars().any(char::is_control)
        {
            return Err(error("invalid shard write identity"));
        }
        let mut digest = Sha256::new();
        digest.update((self.resource.len() as u64).to_be_bytes());
        digest.update(self.resource.as_bytes());
        digest.update(request_id.as_bytes());
        let request_id = format!("shard-value-v1:{}", hex::encode(digest.finalize()));
        self.authority
            .submit_and_wait(
                &request_id,
                &OwnershipCommand::WriteValue {
                    resource: self.resource.clone(),
                    generation: self.generation,
                    expected_revision,
                    value,
                },
                timeout,
            )
            .await
            .map_err(|e| error(e.to_string()))
    }
}
/// Called only after a committed claim and coherent state read. The returned
/// instance is a real runtime child; no detached actor task is created.
pub type ShardFactory = Arc<dyn Fn(ShardEntity) -> ActorResult<RuntimeActor> + Send + Sync>;

/// A managed in-memory entity has the same durable ownership and lifecycle
/// contract as an actor entity, but its business state is driven by a bounded
/// task instead of a child in the Parrot actor registry. The callback is
/// stateful and receives messages in the per-key order established by the
/// shard host.
pub trait MemoryEntity: Send {
    fn receive<'a>(
        &'a mut self,
        message: BoxedMessage,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>>;

    /// Replay a durable TELL. Business handlers can use the stable operation
    /// identity to reconcile a crash between applying and acknowledging it.
    /// The default preserves the at-least-once behavior of ordinary handlers.
    fn receive_staged<'a>(
        &'a mut self,
        _record: &'a ShardInputRecord,
        message: BoxedMessage,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.receive(message)
    }

    fn stop<'a>(&'a mut self) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Return a business snapshot before explicit or idle retirement.
    /// `None` preserves the historical no-snapshot behavior.
    fn snapshot<'a>(&'a mut self) -> BoxedFuture<'a, ActorResult<Option<Vec<u8>>>> {
        Box::pin(async { Ok(None) })
    }
}

/// Constructor for a managed in-memory entity. The entity is created once per
/// committed generation and dropped only after ordered retirement.
pub type MemoryEntityFactory =
    Arc<dyn Fn(ShardEntity) -> ActorResult<Box<dyn MemoryEntity>> + Send + Sync>;

/// Entity implementation selected by an installation. Actor mode preserves
/// the historical API. Memory mode avoids one runtime actor and registry entry
/// per key while retaining the same ownership, fencing and routing semantics.
#[derive(Clone)]
pub enum ShardEntityFactory {
    Actor(ShardFactory),
    Memory(MemoryEntityFactory),
}

impl std::fmt::Debug for ShardEntityFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple(match self {
            Self::Actor(_) => "Actor",
            Self::Memory(_) => "Memory",
        })
        .finish()
    }
}

/// Source of availability for the configured PostgreSQL-fenced shard hosts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardMembership {
    /// Probe and dial the configured addresses.
    DirectProbes,
    /// Use the local SWIM view. Confirmed Alive and Suspect configured
    /// identities participate until declared Dead or removed from the view.
    Swim,
}

struct Placement {
    trusted: Option<(u64, u64)>,
    configured: Arc<HashRing>,
    ring: Arc<HashRing>,
    routes: Arc<BTreeMap<String, NodeAddr>>,
    layout: Arc<PartitionLayout>,
}
impl Placement {
    async fn new(
        members: Vec<NodeAddr>,
        remote: &RemoteActorSystem,
        source: ShardMembership,
        policy: ShardHostPolicy,
        layout: Arc<PartitionLayout>,
    ) -> ActorResult<Self> {
        if members.len() > policy.max_members {
            return Err(error(format!(
                "at most {} shard members are supported",
                policy.max_members
            )));
        }
        let mut routes = BTreeMap::new();
        for member in members {
            if !member.identity_is_explicit
                || member.scheme != remote.config.scheme
                || parrot_config::endpoint::validate_node_id(&member.node_id).is_err()
                || routes.insert(member.node_id.clone(), member).is_some()
            {
                return Err(error("invalid or duplicate shard member"));
            }
        }
        let ring = HashRing::try_new_with_algorithm_and_seed(
            &routes.keys().cloned().collect::<Vec<_>>(),
            policy.vnodes_per_member,
            policy.hash_algorithm,
            policy.hash_seed,
        )
        .map_err(|e| error(e.to_string()))?;
        let configured = Arc::new(ring);
        let active = match source {
            ShardMembership::DirectProbes => configured.clone(),
            ShardMembership::Swim => {
                if !remote.config.membership_gossip_enabled() {
                    return Err(error("SWIM shard placement requires membership gossip"));
                }
                Arc::new(
                    HashRing::try_new_with_algorithm_and_seed(
                        &reachability::swim_members(remote, &routes).await,
                        policy.vnodes_per_member,
                        policy.hash_algorithm,
                        policy.hash_seed,
                    )
                    .map_err(|e| error(e.to_string()))?,
                )
            }
        };
        Ok(Self {
            ring: active,
            trusted: None,
            configured,
            routes: Arc::new(routes),
            layout,
        })
    }
    fn node_in<'a>(&self, ring: &'a HashRing, key: &str) -> Option<&'a str> {
        match self.layout.mode {
            PartitionMode::Direct => ring.node(key),
            PartitionMode::Partitioned => ring.node(&self.layout.partition_token(key)),
        }
    }
    fn destination(&self, key: &str) -> Option<&str> {
        if self
            .trusted
            .is_some_and(|(_, expires)| placement_policy::expired(expires))
        {
            return None;
        }
        self.node_in(&self.ring, key)
    }
    fn route(&self, key: &str) -> Option<NodeAddr> {
        self.routes.get(self.destination(key)?).cloned()
    }

    fn members(&self) -> Vec<NodeAddr> {
        self.routes.values().cloned().collect()
    }
}

struct Reply {
    sender: oneshot::Sender<Owned<ActorResult<BoxedMessage>>>,
    // Accepted control work retains serialization after its waiter is cancelled.
    _control: Option<OwnedMutexGuard<()>>,
}
impl Reply {
    fn complete(self, result: ActorResult<BoxedMessage>) {
        drop(Owned::new(self.sender.send(Owned::new(result))));
    }
}
struct Work {
    family: String,
    key: String,
    message: Owned<BoxedMessage>,
    reply: Option<Reply>,
    _activity: Option<host::Activity>,
    _permit: OwnedSemaphorePermit,
    charge: Option<capacity::Charge>,
    /// Ask the newly activated generation to durably accept this TELL before
    /// replaying it. This is used when the previous generation has already
    /// exited and its per-generation store is no longer valid.
    stage_after_activation: bool,
}
impl Work {
    fn complete(self, result: ActorResult<BoxedMessage>) {
        let result = self.message.finish(result);
        if let Some(reply) = self.reply {
            reply.complete(result);
        } else {
            if let Err(error) = &result {
                let _ = call(
                    || tracing::warn!(family = %self.family, key = %self.key, %error, "shard TELL processing failed"),
                );
            }
            drop(Owned::new(result));
        }
    }
}
enum Command {
    Work(Box<Work>),
    Passivate(String, Reply),
    SweepIdle(oneshot::Sender<Vec<(String, host::Cell)>>),
    FinishIdle(String, ActorResult<()>),
    Rebalance(Arc<BTreeMap<String, NodeAddr>>, Placement, Reply),
    Refresh(Placement, Reply),
    Close(Reply),
}

struct Shared {
    managed: bool,
    budget: Option<Arc<capacity::Budget>>,
    max_entities: usize,
    max_inflight: usize,
    policy: ShardHostPolicy,
    remote: Arc<RemoteActorSystem>,
    membership: ShardMembership,
    placement: Arc<RwLock<Placement>>,
    parent: Owned<BoxedActorRef>,
    permits: Arc<Semaphore>,
    gate: Mutex<()>,
    control: Arc<Mutex<()>>,
    closed: AtomicBool,
    drained: Arc<AtomicBool>,
    retired: Mutex<bool>,
    name: String,
    timeout: Duration,
    lifecycle: ShardLifecyclePolicy,
}
impl Shared {
    fn prefix(&self, direct: bool) -> String {
        format!(
            "/{}/{}/",
            if direct { "_shards" } else { "shards" },
            self.name
        )
    }
    async fn enqueue(&self, command: Command, closing: bool) -> ActorResult<()> {
        let mut command = Owned::new(command);
        let _gate = self.gate.lock().await;
        if closing {
            self.closed.store(true, Ordering::Release);
        } else if self.closed.load(Ordering::Acquire) {
            return command.finish(Err(ActorError::Stopped));
        }
        let delivery = call(|| self.parent.get().deliver(Box::new(command.take())))?;
        command.finish(resolve(delivery).await)
    }
    async fn control(
        &self,
        build: impl FnOnce(Reply) -> Command,
        closing: bool,
    ) -> ActorResult<()> {
        let control = self.control.clone().lock_owned().await;
        let (tx, rx) = oneshot::channel();
        self.enqueue(
            build(Reply {
                sender: tx,
                _control: Some(control),
            }),
            closing,
        )
        .await?;
        let mut reply = rx.await.map_err(|_| ActorError::Stopped)?;
        let result = Owned::new(reply.take()?);
        if !result.get().is::<()>() {
            return result.finish(Err(error("invalid shard control reply")));
        }
        result.finish(Ok(()))
    }
}

/// Owned by RunningNode even when the install/close waiter is cancelled. Prefix
/// references remain bound to this host and reject work after close. Keep the
/// runtime alive and retry close after an interrupted control operation.
#[derive(Clone)]
pub struct ShardRouter(Arc<Shared>, tokio::sync::watch::Sender<()>);
impl ShardRouter {
    pub fn path(&self, key: &str) -> ActorResult<String> {
        if !segment(key, 256) {
            return Err(error("invalid shard entity key"));
        }
        Ok(format!("{}{key}", self.0.prefix(false)))
    }
    /// Ordered retirement of one entity, including accepted TELL processing.
    /// On uncertain authority/cleanup, retain the generation for a later retry.
    pub async fn passivate(&self, key: &str) -> ActorResult<()> {
        self.path(key)?;
        self.0
            .control(|tx| Command::Passivate(key.into(), tx), false)
            .await
    }
    /// Explicit graceful placement change. Install matching membership on every
    /// host; requests may fail during convergence and require application retry.
    /// Empty membership drains all local entities. Fenced routers monitor only
    /// the endpoints in the latest operator-supplied membership.
    pub async fn update_members(&self, members: Vec<NodeAddr>) -> ActorResult<()> {
        let (routes, layout) = {
            let current = self.0.placement.read().unwrap_or_else(|e| e.into_inner());
            if current.trusted.is_some() {
                return Err(error(
                    "trusted shard placement requires a newer descriptor revision",
                ));
            }
            (current.routes.clone(), current.layout.clone())
        };
        let replacement = Placement::new(
            members,
            &self.0.remote,
            self.0.membership,
            self.0.policy,
            layout,
        )
        .await?;
        self.0
            .control(|tx| Command::Rebalance(routes, replacement, tx), false)
            .await
    }

    /// Prepare a versioned layout migration without changing routing.  Persist
    /// the returned plan in the application's control plane before applying it.
    pub fn prepare_layout_migration(
        &self,
        target: PartitionLayout,
    ) -> ActorResult<ShardMigrationPlan> {
        if self.0.managed {
            return Err(error(
                "managed partitions require a drained layout transition",
            ));
        }
        ShardMigrationPlan::new(self.0.name.clone(), self.partition_layout(), target)
    }

    /// Apply a previously prepared layout migration.  The source revision is
    /// checked again under the control lock, so a stale plan cannot overwrite
    /// a newer operator decision.  The existing rebalance path drains moved
    /// entities before this call returns, and the returned plan is `Complete`
    /// only after that receipt is received.
    pub async fn apply_layout_migration(
        &self,
        plan: ShardMigrationPlan,
    ) -> ActorResult<ShardMigrationPlan> {
        if plan.snapshot_manifest.is_some() {
            return Err(error("bound snapshots require a migration controller"));
        }
        self.advance_layout_migration(plan).await
    }

    async fn advance_layout_migration(
        &self,
        mut plan: ShardMigrationPlan,
    ) -> ActorResult<ShardMigrationPlan> {
        if self.0.managed {
            return Err(error(
                "managed partitions require a drained layout transition",
            ));
        }
        plan.validate()?;
        if plan.family != self.0.name {
            return Err(error("shard migration family does not match router"));
        }
        let current = self.partition_layout();
        match plan.phase {
            ShardMigrationPhase::Prepare => {
                if current != plan.source {
                    return Err(error("shard migration source layout is stale"));
                }
                plan.advance()?;
            }
            ShardMigrationPhase::Drain => {
                if current != plan.source {
                    return Err(error("shard migration source layout is stale"));
                }
                plan.advance()?;
            }
            ShardMigrationPhase::Transfer => {
                if current != plan.source {
                    return Err(error("shard migration source layout is stale"));
                }
                plan.advance()?;
            }
            ShardMigrationPhase::Acquire => {
                if current == plan.source {
                    let (routes, members, trusted) = {
                        let placement = self.0.placement.read().unwrap_or_else(|e| e.into_inner());
                        if *placement.layout != plan.source {
                            return Err(error("shard migration source layout is stale"));
                        }
                        (
                            placement.routes.clone(),
                            placement.members(),
                            placement.trusted,
                        )
                    };
                    let mut replacement = Placement::new(
                        members,
                        &self.0.remote,
                        self.0.membership,
                        self.0.policy,
                        Arc::new(plan.target.clone()),
                    )
                    .await?;
                    replacement.trusted = trusted;
                    self.0
                        .control(|tx| Command::Rebalance(routes, replacement, tx), false)
                        .await?;
                } else if current != plan.target {
                    return Err(error("shard migration has an unknown current layout"));
                }
                plan.advance()?;
            }
            ShardMigrationPhase::Commit => {
                if current != plan.target {
                    return Err(error("shard migration commit has no target layout"));
                }
                plan.advance()?;
            }
            ShardMigrationPhase::Complete => {
                if current != plan.target {
                    return Err(error("completed shard migration has no target layout"));
                }
            }
            ShardMigrationPhase::Aborted => {
                return Err(error("aborted shard migration cannot be applied"));
            }
        }
        Ok(plan)
    }
    /// Installation policy, retained across membership and reachability updates.
    pub fn host_policy(&self) -> ShardHostPolicy {
        self.0.policy
    }

    /// Immutable logical partition layout used by this router.
    fn layout(&self) -> Arc<PartitionLayout> {
        self.0
            .placement
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .layout
            .clone()
    }

    pub fn partition_layout(&self) -> PartitionLayout {
        self.layout().as_ref().clone()
    }

    pub fn lifecycle_policy(&self) -> ShardLifecyclePolicy {
        self.0.lifecycle
    }

    /// Return the logical partition selected for a validated entity key.
    pub fn partition_for(&self, key: &str) -> ActorResult<usize> {
        self.path(key)?;
        Ok(self.layout().partition_index(key))
    }

    /// Close admission, drain accepted local work, retire children and release
    /// generations before retiring the parent. Cancellation after enqueue does
    /// not cancel the actor's command. Repeat to join/retry an interrupted close.
    pub async fn close(&self) -> ActorResult<()> {
        let mut retired = self.0.retired.lock().await;
        if *retired {
            return Ok(());
        }
        self.reject();
        if !self.0.drained.load(Ordering::Acquire) {
            self.0.control(Command::Close, true).await?;
        }
        stop_for_owned_cleanup(self.0.parent.get().as_ref()).await?;
        *retired = true;
        Ok(())
    }
    pub(crate) fn name(&self) -> &str {
        &self.0.name
    }
    pub(crate) fn add_capacity(&self, plan: &mut ShardCapacityPlan) -> ActorResult<()> {
        plan.add_limits(self.0.max_entities, self.0.max_inflight, self.0.policy)
    }
    pub(crate) fn reject(&self) {
        self.0.closed.store(true, Ordering::Release);
        self.1.send_replace(());
    }
    pub(crate) fn resolve_local(&self, path: &str) -> Option<BoxedActorRef> {
        for direct in [true, false] {
            if path.starts_with(&self.0.prefix(direct)) {
                return Resolver {
                    shared: self.0.clone(),
                    direct,
                }
                .resolve(path);
            }
        }
        None
    }
    pub(crate) async fn start(
        thread: &Arc<ThreadActorSystem>,
        remote: Arc<RemoteActorSystem>,
        config: ShardConfig,
        factory: owned::Owned<ShardEntityFactory>,
        fencing: fence::Fencing,
        membership: ShardMembership,
        installation: capacity::Installation,
    ) -> ActorResult<Self> {
        let capacity::Installation {
            policy,
            budget,
            layout,
            lifecycle,
            authorities,
            snapshot_store,
            input_store,
            input_store_factory,
        } = installation;
        if input_store.is_some() && input_store_factory.is_some() {
            return Err(error(
                "shard input store and per-activation factory are mutually exclusive",
            ));
        }
        policy.validate(&config)?;
        lifecycle.validate()?;
        layout.validate()?;
        let managed = fencing.partitions().is_some();
        if managed && layout.mode != PartitionMode::Partitioned {
            return Err(error("managed ownership requires a partitioned layout"));
        }
        let mut authority_routes = BTreeMap::new();
        authority_routes.insert(
            config.directory_group.clone(),
            config.directory_routes.clone(),
        );
        if let Some(groups) = authorities {
            for (group, routes) in groups.iter() {
                if authority_routes
                    .insert(group.to_owned(), routes.to_vec())
                    .is_some()
                {
                    return Err(error("duplicate shard Directory authority group"));
                }
            }
        }
        for group in authority_routes.keys() {
            if group != &config.directory_group
                && !layout
                    .authority_group_map
                    .iter()
                    .any(|mapped| mapped == group)
            {
                return Err(error(format!(
                    "shard Directory authority group is not referenced by the layout: {group}"
                )));
            }
        }
        for group in &layout.authority_group_map {
            let Some(routes) = authority_routes.get(group) else {
                return Err(error(format!(
                    "partition authority group is not configured: {group}"
                )));
            };
            if routes.is_empty() {
                return Err(error(format!(
                    "partition authority group has no routes: {group}"
                )));
            }
        }
        let placement = Placement::new(
            config.members,
            &remote,
            membership,
            policy,
            Arc::new(layout),
        )
        .await?;
        let default_group = config.directory_group.clone();
        let authority = OwnershipClusterClient::new(
            remote.clone(),
            config.directory_group,
            config.directory_routes,
        )
        .map_err(|e| error(e.to_string()))?;
        let mut authorities = BTreeMap::new();
        authorities.insert(default_group.clone(), authority.clone());
        for (group, routes) in authority_routes {
            if authorities.contains_key(&group) {
                continue;
            }
            authorities.insert(
                group.clone(),
                OwnershipClusterClient::new(remote.clone(), group, routes)
                    .map_err(|e| error(e.to_string()))?,
            );
        }
        let authorities = Arc::new(authorities);
        let default_authority_group: Arc<str> = Arc::from(default_group.as_str());
        let shared_placement = Arc::new(RwLock::new(placement));
        let drained = Arc::new(AtomicBool::new(false));
        let monitor = fencing.allows_takeover();
        let parent = thread
            .spawn(
                Box::new(Host {
                    idle_index: host::IdleIndex::new(lifecycle),
                    accounting: budget
                        .as_ref()
                        .map(|b| (b.clone(), Arc::from(config.name.as_str()))),
                    node: remote.config.node_id.clone(),
                    prefix: format!("/shards/{}/", config.name),
                    authorities,
                    default_authority_group,
                    factory,
                    fencing: fencing.clone(),
                    placement: shared_placement.clone(),
                    family: config.name.clone(),
                    snapshot_store,
                    input_store,
                    input_store_factory,
                    input_stores: Arc::new(std::sync::Mutex::new(HashMap::new())),
                    entities: HashMap::new(),
                    limit: config.max_entities,
                    timeout: config.authority_timeout,
                    drained: drained.clone(),
                    queue_capacity: config.max_inflight + 1,
                    last_control: None,
                    buckets: Vec::new(),
                    bucket_loads: Vec::new(),
                    workers_per_supervisor: policy.workers_per_supervisor,
                    authority_slots: Arc::new(Semaphore::new(policy.authority_parallelism)),
                    release_turn: Arc::new(Mutex::new(())),
                }),
                Box::new(()),
                SpawnOptions::at(format!("/_shard_hosts/{}", config.name)),
            )
            .await
            .map_err(|e| error(e.to_string()))?;
        // The parent and proxy must see the same placement, including updates.
        let shared = Arc::new(Shared {
            managed,
            budget,
            max_entities: config.max_entities,
            max_inflight: config.max_inflight,
            policy,
            remote,
            membership,
            placement: shared_placement,
            parent: Owned::new(parent),
            permits: Arc::new(Semaphore::new(config.max_inflight)),
            gate: Mutex::new(()),
            control: Arc::new(Mutex::new(())),
            closed: AtomicBool::new(false),
            retired: Mutex::new(false),
            drained,
            name: config.name,
            timeout: config.authority_timeout,
            lifecycle,
        });
        let (stop, mut stopped) = tokio::sync::watch::channel(());
        if monitor {
            let shared = shared.clone();
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    _ = stopped.changed() => {}
                    _ = reachability::monitor(shared.clone()) => {}
                    _ = fencing.heartbeat(&shared.remote.config.node_id, shared.timeout) => {}
                }
            });
        }
        if lifecycle.enabled() {
            tokio::spawn(host::sweep_loop(shared.clone(), stop.subscribe()));
        }
        Ok(Self(shared, stop))
    }
    pub(crate) fn publish(&self, facade: &ParrotActorSystem) -> ActorResult<()> {
        for direct in [true, false] {
            facade
                .register_prefix_resolver(
                    self.0.prefix(direct),
                    Arc::new(Resolver {
                        shared: self.0.clone(),
                        direct,
                    }),
                )
                .map_err(|e| error(e.to_string()))?;
        }
        Ok(())
    }
}

struct Resolver {
    shared: Arc<Shared>,
    direct: bool,
}
impl PrefixResolver for Resolver {
    fn resolve(&self, path: &str) -> Option<BoxedActorRef> {
        let key = path.strip_prefix(&self.shared.prefix(self.direct))?;
        segment(key, 256).then(|| {
            Box::new(RoutedRef {
                shared: self.shared.clone(),
                key: key.into(),
                path: path.into(),
                direct: self.direct,
            }) as BoxedActorRef
        })
    }
}
#[derive(Clone)]
struct RoutedRef {
    shared: Arc<Shared>,
    key: String,
    path: String,
    direct: bool,
}
impl std::fmt::Debug for RoutedRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ShardRef").field(&self.path).finish()
    }
}
impl RoutedRef {
    fn exchange(
        &self,
        message: BoxedMessage,
        ask: bool,
    ) -> BoxedFuture<'_, ActorResult<BoxedMessage>> {
        let mut message = Owned::new(message);
        Box::pin(trace::capture(async move {
            let result = async {
                if self.shared.closed.load(Ordering::Acquire) {
                    return Err(ActorError::Stopped);
                }
                let permit = self
                    .shared
                    .permits
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| error("shard admission capacity exhausted"))?;
                let target = self
                    .shared
                    .placement
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .route(&self.key)
                    .ok_or_else(|| error("no shard destination"))?;
                let charge = self
                    .shared
                    .budget
                    .as_ref()
                    .map(|budget| {
                        budget.acquire(&self.shared.name, &self.key, message.get().as_ref())
                    })
                    .transpose()?;
                if target.node_id != self.shared.remote.config.node_id {
                    if self.direct {
                        return Err(error("stale shard destination"));
                    }
                    if !self
                        .shared
                        .remote
                        .missing_direct_connections(&[&target.node_id])
                        .is_empty()
                    {
                        tokio::time::timeout(
                            self.shared.timeout,
                            self.shared.remote.connect(&target),
                        )
                        .await
                        .map_err(|_| ActorError::Timeout)?
                        .map_err(|e| error(e.to_string()))?;
                    }
                    let remote = self
                        .shared
                        .remote
                        .remote_ref(&format!(
                            "parrot://{}{}{key}",
                            target.node_id,
                            self.shared.prefix(true),
                            key = self.key
                        ))
                        .map_err(|e| error(e.to_string()))?;
                    if let Some(charge) = &charge {
                        charge.dispatch();
                    }
                    let result = if ask {
                        resolve(call(|| remote.send(message.take()))?).await
                    } else {
                        resolve(call(|| remote.deliver(message.take()))?)
                            .await
                            .map(|()| Box::new(()) as BoxedMessage)
                    };
                    drop(permit);
                    return result;
                }
                let (tx, rx) = oneshot::channel();
                self.shared
                    .enqueue(
                        Command::Work(Box::new(Work {
                            charge,
                            family: self.shared.prefix(false),
                            key: self.key.clone(),
                            message: Owned::new(message.take()),
                            reply: ask.then_some(Reply {
                                sender: tx,
                                _control: None,
                            }),
                            _activity: None,
                            _permit: permit,
                            stage_after_activation: false,
                        })),
                        false,
                    )
                    .await?;
                if ask {
                    rx.await.map_err(|_| ActorError::Stopped)?.take()
                } else {
                    Ok(Box::new(()) as BoxedMessage)
                }
            }
            .await;
            message.finish(result)
        }))
    }
}
#[async_trait::async_trait]
impl ActorRef for RoutedRef {
    fn send<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.exchange(message, true)
    }
    fn send_with_timeout<'a>(
        &'a self,
        message: BoxedMessage,
        timeout: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        let future = self.send(message);
        Box::pin(trace::capture(async move {
            match timeout {
                Some(timeout) => tokio::time::timeout(timeout, future)
                    .await
                    .map_err(|_| ActorError::Timeout)?,
                None => future.await,
            }
        }))
    }
    fn deliver<'a>(&'a self, message: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        let future = self.exchange(message, false);
        Box::pin(async move { Owned::new(future.await?).finish(Ok(())) })
    }
    fn stop(&self) -> BoxedFuture<'_, ActorResult<()>> {
        Box::pin(async { Err(error("use ShardRouter::passivate for owned retirement")) })
    }
    fn path(&self) -> String {
        self.path.clone()
    }
    fn is_alive(&self) -> BoxedFuture<'_, bool> {
        Box::pin(async move { !self.shared.closed.load(Ordering::Acquire) })
    }
    fn clone_boxed(&self) -> BoxedActorRef {
        Box::new(self.clone())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

enum Entity {
    Claim {
        request: String,
        expected: Option<u64>,
        replace: bool,
    },
    Owned(OwnershipRecord),
    // The source generation was consumed elsewhere. This worker owns no
    // child or ticket, including when its first CAS lost to another host.
    WaitingForSuccessor(u64),
    Active {
        record: OwnershipRecord,
        target: ActiveTarget,
    },
    Retiring {
        record: OwnershipRecord,
        target: Option<ActiveTarget>,
        request: String,
    },
}
enum ActiveTarget {
    Actor(Owned<BoxedActorRef>),
    Memory(Owned<Box<dyn MemoryEntity>>),
}
async fn stop_target(target: &mut ActiveTarget) -> ActorResult<()> {
    match target {
        ActiveTarget::Actor(actor) => stop_for_owned_cleanup(actor.get().as_ref()).await,
        ActiveTarget::Memory(entity) => resolve(entity.get_mut().stop()).await,
    }
}

fn validate_staged_records(
    records: &mut [ShardInputRecord],
    family: &str,
    key: &str,
    layout_revision: u64,
) -> ActorResult<()> {
    records.sort_by_key(|record| record.sequence);
    let mut previous_sequence = None;
    let mut operations = std::collections::HashSet::with_capacity(records.len());
    for record in records.iter() {
        record.validate()?;
        if record.family != family || record.key != key {
            return Err(error("staged shard input belongs to another entity"));
        }
        if record.sequence == 0 {
            return Err(error("staged shard input sequence was not assigned"));
        }
        if record.layout_revision > layout_revision {
            return Err(error("staged shard input belongs to a future layout"));
        }
        if previous_sequence.is_some_and(|previous| previous >= record.sequence) {
            return Err(error(
                "staged shard input sequence is not strictly increasing",
            ));
        }
        if !operations.insert(&record.operation_id) {
            return Err(error("duplicate staged shard input operation"));
        }
        previous_sequence = Some(record.sequence);
    }
    Ok(())
}

async fn read_memory_snapshot(
    store: &dyn ShardMigrationSnapshotStore,
    family: &str,
    key: &str,
    layout_revision: u64,
) -> ActorResult<Option<ShardMigrationSnapshot>> {
    let snapshot = store.acquire_optional(family, key, layout_revision).await?;
    if let Some(value) = &snapshot {
        value.validate()?;
        if value.family != family || value.key != key || value.layout_revision != layout_revision {
            return Err(error(
                "managed snapshot does not match the requested entity or layout",
            ));
        }
    }
    Ok(snapshot)
}

async fn persist_memory_snapshot(
    store: Option<&Arc<dyn ShardMigrationSnapshotStore>>,
    family: &str,
    key: &str,
    layout_revision: u64,
    generation: u64,
    target: &mut ActiveTarget,
) -> ActorResult<()> {
    let Some(store) = store else {
        return Ok(());
    };
    let ActiveTarget::Memory(entity) = target else {
        return Ok(());
    };
    let Some(payload) = resolve(entity.get_mut().snapshot()).await? else {
        return Ok(());
    };
    let previous = read_memory_snapshot(store.as_ref(), family, key, layout_revision).await?;
    let state_revision = previous
        .map(|snapshot| {
            snapshot
                .state_revision
                .checked_add(1)
                .ok_or_else(|| error("shard entity snapshot revision overflow"))
        })
        .transpose()?
        .unwrap_or(1);
    let snapshot = ShardMigrationSnapshot::new(
        family.to_owned(),
        key.to_owned(),
        generation,
        state_revision,
        layout_revision,
        payload,
    )?;
    let Err(transfer_error) = store.transfer(&snapshot).await else {
        return Ok(());
    };

    // A durable backend may commit before the response is lost. Reconcile the
    // exact snapshot before retaining the entity for a retry. A different
    // revision, payload, or unreadable record keeps the original failure.
    match store.acquire_optional(family, key, layout_revision).await {
        Ok(Some(observed)) if observed == snapshot => Ok(()),
        Ok(_) | Err(_) => Err(transfer_error),
    }
}
struct EntityHost {
    #[cfg(feature = "postgres")]
    member_ticket: Option<uuid::Uuid>,
    // Each worker serves one key. Live traffic must not overtake failed replay.
    replay_required: bool,
    pending_ack: Option<String>,
    lifecycle: Option<Arc<capacity::Lifecycle>>,
    recycle: Arc<OnceLock<OwnershipRecord>>,
    observed_pulse: Option<(u64, String, tokio::time::Instant)>,
    placement: Arc<RwLock<Placement>>,
    fencing: fence::Fencing,
    node: String,
    prefix: String,
    family: String,
    authorities: Arc<BTreeMap<String, OwnershipClusterClient>>,
    default_authority_group: Arc<str>,
    factory: Owned<ShardEntityFactory>,
    entities: HashMap<String, Entity>,
    limit: usize,
    timeout: Duration,
    authority_slots: Arc<Semaphore>,
    release_turn: Arc<Mutex<()>>,
    snapshot_store: Option<Arc<dyn ShardMigrationSnapshotStore>>,
    input_store: Option<Arc<dyn ShardInputStore>>,
    input_store_factory: Option<ShardInputStoreFactory>,
    input_stores: Arc<std::sync::Mutex<HashMap<String, Arc<dyn ShardInputStore>>>>,
}
impl EntityHost {
    fn input_store_for(&self, key: &str) -> Option<Arc<dyn ShardInputStore>> {
        self.input_stores
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .cloned()
            .or_else(|| self.input_store.clone())
    }

    async fn confirm_replay(&mut self, store: &dyn ShardInputStore, key: &str) -> ActorResult<()> {
        if let Some(operation) = &self.pending_ack {
            store
                .ack(&self.family, key, operation)
                .await
                .map_err(|failure| {
                    error(format!(
                        "staged shard input acknowledgement failed: {failure}"
                    ))
                })?;
            self.pending_ack = None;
        }
        Ok(())
    }

    async fn replay_staged(&mut self, key: &str) -> ActorResult<()> {
        let store = self
            .input_store_for(key)
            .ok_or_else(|| error("staged shard input store disappeared"))?;
        self.confirm_replay(store.as_ref(), key).await?;
        let layout_revision = self
            .placement
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .layout
            .revision;
        let mut records = store.pending(&self.family, key).await?;
        validate_staged_records(&mut records, &self.family, key, layout_revision)?;
        for record in records {
            let message = CodecRegistry::global()
                .decode_incoming(&record.type_key, &record.payload)
                .map_err(|failure| {
                    error(format!("staged shard input decoding failed: {failure:?}"))
                })?;
            let mut message = Owned::new(message);
            let result = match self.entities.get_mut(key) {
                Some(Entity::Active {
                    target: ActiveTarget::Actor(actor),
                    ..
                }) => resolve(call(|| actor.get().send(message.take()))?)
                    .await
                    .map(|_| ()),
                Some(Entity::Active {
                    target: ActiveTarget::Memory(entity),
                    ..
                }) => resolve(entity.get_mut().receive_staged(&record, message.take()))
                    .await
                    .map(|_| ()),
                _ => Err(error("staged shard input replay found no active entity")),
            };
            message.finish(result.map(|()| Box::new(()) as BoxedMessage))?;
            self.pending_ack = Some(record.operation_id);
            self.confirm_replay(store.as_ref(), key).await?;
        }
        self.replay_required = false;
        Ok(())
    }

    fn authority_for(&self, key: &str) -> ActorResult<&OwnershipClusterClient> {
        let placement = self.placement.read().unwrap_or_else(|e| e.into_inner());
        let group = placement
            .layout
            .authority_group_for(placement.layout.partition_index(key))?
            .unwrap_or(self.default_authority_group.as_ref());
        self.authorities
            .get(group)
            .ok_or_else(|| error(format!("unconfigured shard Directory authority: {group}")))
    }

    fn phase(&mut self, phase: Option<capacity::Phase>) {
        if let Some(lifecycle) = &mut self.lifecycle {
            lifecycle.set(phase);
        }
    }
    fn discard_claim(&mut self, key: &str, expected: Option<u64>) {
        if self.fencing.allows_takeover() {
            self.entities.insert(
                key.into(),
                Entity::WaitingForSuccessor(expected.unwrap_or(0)),
            );
        } else {
            self.entities.remove(key);
        }
    }
    async fn claim_resource(&mut self, key: &str, resource: String) -> ActorResult<()> {
        let _authority = if matches!(self.entities.get(key), None | Some(Entity::Claim { .. })) {
            Some(
                self.authority_slots
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| ActorError::Stopped)?,
            )
        } else {
            None
        };
        if !self.entities.contains_key(key) {
            if self.entities.len() >= self.limit {
                return Err(error("shard entity capacity exhausted"));
            }
            let view = self
                .authority_for(key)?
                .observe(&resource, self.timeout)
                .await
                .map_err(|e| error(format!("shard pre-claim observation for {resource}: {e}")))?;
            let (expected, replace) = match view {
                OwnershipStatus::Applied {
                    outcome: OwnershipOutcome::Observed(ownership),
                    ..
                } => match ownership {
                    None => (None, false),
                    Some(record) if record.holder.is_none() || self.fencing.allows_takeover() => {
                        // The first failover may fence the configured primary. A
                        // cold worker must also respect a live fallback owner.
                        let fallback = record.holder.as_ref().is_some_and(|holder| {
                            let placement =
                                self.placement.read().unwrap_or_else(|e| e.into_inner());
                            holder != &self.node
                                && placement.configured.contains(holder)
                                && placement.node_in(&placement.configured, key) != Some(holder)
                        });
                        if fallback
                            && self.fencing.before_claim(&self.node, self.timeout).await?
                            && !self.successor_unavailable(&record).await?
                        {
                            return Err(error("shard generation superseded"));
                        }
                        (Some(record.generation), record.holder.is_some())
                    }
                    Some(_) => {
                        return Err(error("shard generation still held; retirement unconfirmed"))
                    }
                },
                _ => return Err(error("invalid shard ownership observation")),
            };
            self.entities.insert(
                key.into(),
                Entity::Claim {
                    request: id(),
                    expected,
                    replace,
                },
            );
        }
        if let Some(Entity::Claim {
            request,
            expected,
            replace,
        }) = self.entities.get(key)
        {
            self.fencing.before_claim(&self.node, self.timeout).await?;
            let result = if *replace {
                self.authority_for(key)?
                    .replace_shard_holder(
                        request,
                        &resource,
                        expected.expect("observed holder"),
                        self.timeout,
                    )
                    .await
            } else {
                self.authority_for(key)?
                    .submit_shard_control(
                        request,
                        &OwnershipCommand::Claim {
                            resource: resource.clone(),
                            expected: *expected,
                        },
                        self.timeout,
                    )
                    .await
            }
            .map_err(|e| error(format!("shard claim for {resource}: {e}")))?;
            drop(_authority);
            match result {
                OwnershipStatus::Applied {
                    outcome: OwnershipOutcome::Changed(record),
                    ..
                } if record.holder.as_deref() == Some(&self.node) => {
                    self.entities.insert(key.into(), Entity::Owned(record));
                }
                OwnershipStatus::Retired => {
                    self.discard_claim(key, *expected);
                    return Err(error(
                        "shard claim receipt retired; ownership must be observed again",
                    ));
                }
                OwnershipStatus::Applied { .. } | OwnershipStatus::Conflict => {
                    self.discard_claim(key, *expected);
                    return Err(error("shard claim rejected"));
                }
                _ => return Err(error("shard claim is unresolved")),
            }
        }
        Ok(())
    }
    async fn create_target(
        &mut self,
        entity: ShardEntity,
        ctx: Option<&dyn ActorContext>,
    ) -> ActorResult<ActiveTarget> {
        let factory = self.factory.get().clone();
        Ok(match factory {
            ShardEntityFactory::Actor(factory) => {
                let mut actor = Owned::new(call(|| (factory)(entity))??);
                if let Some(lifecycle) = &self.lifecycle {
                    actor = Owned::new(lifecycle.observe(actor.take()));
                }
                let spawner = ctx
                    .ok_or_else(|| error("shard child capability unavailable"))?
                    .async_spawner()
                    .ok_or_else(|| error("shard child capability unavailable"))?;
                let child =
                    resolve(call(|| spawner.spawn(actor.take(), Box::new(()), None))?).await?;
                ActiveTarget::Actor(Owned::new(child))
            }
            ShardEntityFactory::Memory(factory) => {
                ActiveTarget::Memory(Owned::new(call(|| (factory)(entity))??))
            }
        })
    }

    #[cfg(feature = "postgres")]
    async fn revoke_member(&mut self, record: &OwnershipRecord, key: &str) -> ActorResult<()> {
        if let Some(ticket) = self.member_ticket {
            self.fencing
                .member_fence(record, key, ticket, false, self.timeout)
                .await?;
            self.member_ticket = None;
        }
        Ok(())
    }

    async fn work(
        &mut self,
        key: &str,
        work: &mut Work,
        ctx: Option<&dyn ActorContext>,
    ) -> ActorResult<BoxedMessage> {
        if self.recycle.get().is_some() {
            return Err(error("shard generation superseded"));
        }
        self.claim(key).await?;
        if self.fencing.allows_takeover() {
            match self.entities.get(key) {
                Some(Entity::WaitingForSuccessor(source)) => {
                    let source = *source;
                    let current = self.observe_generation(key).await?;
                    self.wait_for_successor(key, source, &current).await?;
                }
                Some(Entity::Active { record, .. }) => {
                    let record = record.clone();
                    let current = self.observe_generation(key).await?;
                    self.check_generation(key, &record, &current).await?;
                }
                _ => {}
            }
        }
        if let Some(Entity::Owned(record)) = self.entities.get(key) {
            let record = record.clone();
            let resource = record.resource.clone();
            let status = {
                let _authority = self
                    .authority_slots
                    .acquire()
                    .await
                    .map_err(|_| ActorError::Stopped)?;
                self.authority_for(key)?
                    .read_value(&resource, self.timeout)
                    .await
                    .map_err(|e| {
                        error(format!("shard activation state read for {resource}: {e}"))
                    })?
            };
            let value = match status {
                OwnershipStatus::Applied {
                    outcome:
                        OwnershipOutcome::ValueObserved {
                            ownership: Some(current),
                            value,
                        },
                    ..
                } => {
                    self.check_generation(key, &record, &current).await?;
                    value
                }
                _ => return Err(error("shard generation changed before activation")),
            };
            #[cfg(feature = "postgres")]
            let effect_ticket =
                if self.fencing.partitions().is_some() && self.fencing.allows_takeover() {
                    // Reconcile a failed factory or ambiguous registration before retrying.
                    self.revoke_member(&record, key).await?;
                    let ticket = uuid::Uuid::new_v4();
                    self.member_ticket = Some(ticket);
                    self.fencing
                        .member_fence(&record, key, ticket, true, self.timeout)
                        .await?;
                    Some(ticket)
                } else {
                    self.fencing.install(&record, true, self.timeout).await?
                };
            let snapshot = if matches!(self.factory.get(), ShardEntityFactory::Memory(_)) {
                let layout_revision = self
                    .placement
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .layout
                    .revision;
                match &self.snapshot_store {
                    Some(store) => {
                        read_memory_snapshot(store.as_ref(), &self.family, key, layout_revision)
                            .await?
                    }
                    None => None,
                }
            } else {
                None
            };
            let entity = ShardEntity {
                key: key.into(),
                resource,
                generation: record.generation,
                value,
                snapshot,
                authority: self.authority_for(key)?.clone(),
                #[cfg(feature = "postgres")]
                effect_ticket: effect_ticket.and_then(|ticket| {
                    postgres::Activation::new(&self.fencing, &record.resource, key, ticket)
                }),
            };
            if let Some(factory) = &self.input_store_factory {
                let store = call(|| factory(&entity))??;
                self.input_stores
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(key.to_owned(), store.clone());
            }
            let target = match self.create_target(entity, ctx).await {
                Ok(target) => target,
                Err(err) => {
                    #[cfg(feature = "postgres")]
                    self.revoke_member(&record, key).await?;
                    return Err(err);
                }
            };
            self.entities
                .insert(key.into(), Entity::Active { record, target });
            self.replay_required = self.input_store.is_some() || self.input_store_factory.is_some();
        }
        if work.stage_after_activation {
            // An ambiguous append requires another pending scan on the next turn.
            self.replay_required = true;
            let store = self
                .input_store_for(key)
                .ok_or_else(|| error("missing activated shard input store"))?;
            Host::stage_work(store, &self.family, &self.placement, work).await?;
        }
        if self.replay_required {
            self.replay_staged(key).await?;
        }
        if work.stage_after_activation {
            return Ok(Box::new(()) as BoxedMessage);
        }
        match self.entities.get_mut(key) {
            Some(Entity::Active {
                target: ActiveTarget::Actor(actor),
                ..
            }) => resolve(call(|| actor.get().send(work.message.take()))?).await,
            Some(Entity::Active {
                target: ActiveTarget::Memory(entity),
                ..
            }) => resolve(entity.get_mut().receive(work.message.take())).await,
            _ => Err(error("shard generation is retiring")),
        }
    }
    async fn observe_generation(&mut self, key: &str) -> ActorResult<OwnershipRecord> {
        let resource = match self.managed_slot(key) {
            Some((partition, _)) => managed::resource(&self.prefix, partition),
            None => format!("{}{key}", self.prefix),
        };
        let _authority = self
            .authority_slots
            .acquire()
            .await
            .map_err(|_| ActorError::Stopped)?;
        match self
            .authority_for(key)?
            .observe(&resource, self.timeout)
            .await
            .map_err(|e| error(e.to_string()))?
        {
            OwnershipStatus::Applied {
                outcome: OwnershipOutcome::Observed(Some(current)),
                ..
            } if current.resource == resource => Ok(current),
            _ => Err(error("invalid shard ownership observation")),
        }
    }
    async fn check_generation(
        &mut self,
        key: &str,
        record: &OwnershipRecord,
        successor: &OwnershipRecord,
    ) -> ActorResult<()> {
        if successor == record {
            return Ok(());
        }
        if !self.fencing.allows_takeover() {
            return Err(error("shard generation changed before activation"));
        }
        if successor.resource != record.resource || successor.generation <= record.generation {
            return Err(error("superseding shard generation not confirmed"));
        }
        // A successor already owns the resource. This is not a cooperative
        // drain: the old worker must never publish a final snapshot.
        self.fencing.install(record, false, self.timeout).await?;
        self.forget_superseded_partition(key, record).await;
        self.input_stores
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
        if let Some(Entity::Active { target, .. }) = self.entities.get_mut(key) {
            stop_target(target).await?;
        }
        self.entities
            .insert(key.into(), Entity::WaitingForSuccessor(record.generation));
        self.wait_for_successor(key, record.generation, successor)
            .await
    }
    async fn wait_for_successor(
        &mut self,
        key: &str,
        source: u64,
        successor: &OwnershipRecord,
    ) -> ActorResult<()> {
        if successor.generation <= source {
            return Err(error("superseding shard generation not confirmed"));
        }
        if self.successor_unavailable(successor).await? {
            self.entities.remove(key);
            // The next worker may consume only this exact observed generation.
            let _ = self.recycle.set(successor.clone());
        }
        Err(error("shard generation superseded"))
    }
    async fn successor_unavailable(&mut self, successor: &OwnershipRecord) -> ActorResult<bool> {
        let Some(holder) = &successor.holder else {
            return Ok(true);
        };
        if self
            .placement
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .ring
            .contains(holder)
        {
            self.observed_pulse = None;
            return Ok(false);
        }
        let pulse = self.fencing.pulse(holder, self.timeout).await?;
        let Some(pulse) = pulse else {
            self.observed_pulse = None;
            return Ok(false);
        };
        if let Some((generation, previous, since)) = &self.observed_pulse {
            if *generation == successor.generation && previous == &pulse {
                return Ok(since.elapsed() >= Duration::from_secs(2));
            }
        }
        self.observed_pulse = Some((successor.generation, pulse, tokio::time::Instant::now()));
        Ok(false)
    }
    async fn retire(&mut self, key: &str) -> ActorResult<()> {
        // A snapshot must never include an applied but still pending input.
        if self.pending_ack.is_some() {
            let store = self
                .input_store_for(key)
                .ok_or_else(|| error("staged shard input store disappeared"))?;
            self.confirm_replay(store.as_ref(), key).await?;
        }
        if matches!(self.entities.get(key), Some(Entity::WaitingForSuccessor(_))) {
            self.entities.remove(key);
            return Ok(());
        }
        if !self.entities.contains_key(key) {
            return Ok(());
        }
        // Reconcile an ambiguous claim using exactly its original invocation.
        self.claim(key).await?;
        let slot = self
            .entities
            .remove(key)
            .expect("reconciled shard generation");
        let retiring = match slot {
            Entity::Owned(record) => Entity::Retiring {
                record,
                target: None,
                request: id(),
            },
            Entity::Active { record, target } => Entity::Retiring {
                record,
                target: Some(target),
                request: id(),
            },
            slot => slot,
        };
        self.entities.insert(key.into(), retiring);
        let snapshot_store = self.snapshot_store.clone();
        let family = self.family.clone();
        let layout_revision = self
            .placement
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .layout
            .revision;
        if let Some(Entity::Retiring {
            record,
            target: Some(target),
            ..
        }) = self.entities.get_mut(key)
        {
            persist_memory_snapshot(
                snapshot_store.as_ref(),
                &family,
                key,
                layout_revision,
                record.generation,
                target,
            )
            .await?;
            stop_target(target).await?;
        }
        self.release(key).await?;
        Owned::new(self.entities.remove(key)).finish(Ok(()))
    }

    async fn release_resource(&mut self, key: &str) -> ActorResult<()> {
        if let Some(Entity::Retiring {
            record, request, ..
        }) = self.entities.get(key)
        {
            // All releases reach the same durable Directory writer. Waiting here
            // keeps a bulk drain from filling its queue with timed-out retries.
            // Revoke business write access before making the Directory claimable.
            self.input_stores
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(key);
            self.fencing.install(record, false, self.timeout).await?;
            let _turn = self.release_turn.lock().await;
            let _authority = self
                .authority_slots
                .acquire()
                .await
                .map_err(|_| ActorError::Stopped)?;
            let result = self
                .authority_for(key)?
                .submit_shard_control(
                    request,
                    &OwnershipCommand::Release {
                        resource: record.resource.clone(),
                        expected: record.generation,
                    },
                    self.timeout,
                )
                .await
                .map_err(|e| error(e.to_string()))?;
            match result {
                OwnershipStatus::Applied {
                    outcome: OwnershipOutcome::Changed(released),
                    ..
                } if released.holder.is_none()
                    && released.resource == record.resource
                    && released.generation > record.generation => {}
                OwnershipStatus::Retired
                | OwnershipStatus::Conflict
                | OwnershipStatus::Applied {
                    outcome: OwnershipOutcome::Rejected { .. },
                    ..
                } => {
                    // The child is already stopped. A newer committed generation
                    // fences this instance even if its release reply was lost.
                    let current = self
                        .authority_for(key)?
                        .observe(&record.resource, self.timeout)
                        .await
                        .map_err(|e| error(e.to_string()))?;
                    if !matches!(current,OwnershipStatus::Applied{outcome:OwnershipOutcome::Observed(Some(owner)),..} if owner.resource==record.resource && owner.generation>record.generation)
                    {
                        return Err(error("superseding shard generation not confirmed"));
                    }
                }
                _ => return Err(error("shard release not confirmed")),
            }
        } else {
            return Err(error("unresolved shard retirement"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod staged_input_tests {
    use super::*;

    struct UncheckedSnapshot(ShardMigrationSnapshot);

    #[async_trait::async_trait]
    impl ShardMigrationSnapshotStore for UncheckedSnapshot {
        async fn transfer(&self, _: &ShardMigrationSnapshot) -> ActorResult<()> {
            panic!("invalid input must not cause a snapshot write")
        }

        async fn acquire(&self, _: &str, _: &str, _: u64) -> ActorResult<ShardMigrationSnapshot> {
            Ok(self.0.clone())
        }

        async fn acquire_optional(
            &self,
            _: &str,
            _: &str,
            _: u64,
        ) -> ActorResult<Option<ShardMigrationSnapshot>> {
            Ok(Some(self.0.clone()))
        }
    }

    #[tokio::test]
    async fn managed_snapshot_checks_store_identity_layout_and_integrity() {
        let valid = ShardMigrationSnapshot::new("family", "key", 1, 2, 3, vec![7]).unwrap();
        let store = UncheckedSnapshot(valid.clone());
        assert_eq!(
            read_memory_snapshot(&store, "family", "key", 3)
                .await
                .unwrap(),
            Some(valid.clone())
        );
        for (family, key, revision) in [
            ("other", "key", 3),
            ("family", "other", 3),
            ("family", "key", 4),
        ] {
            assert!(read_memory_snapshot(&store, family, key, revision)
                .await
                .is_err());
        }
        let mut corrupt = valid;
        corrupt.payload.push(8);
        assert!(
            read_memory_snapshot(&UncheckedSnapshot(corrupt), "family", "key", 3)
                .await
                .is_err()
        );
    }

    fn record(sequence: u64, layout_revision: u64) -> ShardInputRecord {
        let mut record = ShardInputRecord::new(
            "family",
            "key",
            format!("operation-{sequence}"),
            layout_revision,
            "test.message",
            vec![sequence as u8],
        )
        .unwrap();
        record.sequence = sequence;
        record
    }

    #[test]
    fn staged_input_is_sorted_and_future_layout_is_rejected() {
        let mut records = vec![record(2, 1), record(1, 1)];
        validate_staged_records(&mut records, "family", "key", 1).unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| record.sequence)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );

        let mut future = vec![record(1, 2)];
        let error = validate_staged_records(&mut future, "family", "key", 1).unwrap_err();
        assert!(error.to_string().contains("future layout"));
    }

    #[test]
    fn replay_validates_the_entire_entity_and_operation_batch() {
        let first = record(1, 1);
        for field in ["family", "key", "operation"] {
            let mut second = record(2, 1);
            match field {
                "family" => second.family = "other".into(),
                "key" => second.key = "other".into(),
                _ => second.operation_id.clone_from(&first.operation_id),
            }
            assert!(
                validate_staged_records(&mut [first.clone(), second], "family", "key", 1).is_err()
            );
        }
    }

    #[test]
    fn staged_input_rejects_duplicate_sequence_numbers() {
        let mut records = vec![record(4, 1), record(4, 1)];
        let error = validate_staged_records(&mut records, "family", "key", 1).unwrap_err();
        assert!(error.to_string().contains("strictly increasing"));

        let mut unassigned = vec![record(0, 1)];
        let error = validate_staged_records(&mut unassigned, "family", "key", 1).unwrap_err();
        assert!(error.to_string().contains("not assigned"));
    }
}
