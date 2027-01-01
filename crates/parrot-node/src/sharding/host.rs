use super::*;
use futures::{stream::FuturesUnordered, StreamExt};
use std::sync::atomic::AtomicUsize;
use tokio::sync::mpsc;
mod idle;
pub(super) use idle::{sweep_loop, IdleIndex};

pub(super) struct Activity(Arc<AtomicUsize>);
impl Activity {
    fn new(active: Arc<AtomicUsize>) -> Self {
        active.fetch_add(1, Ordering::AcqRel);
        Self(active)
    }
}
impl Drop for Activity {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct Queued {
    context: Option<trace::TraceContext>,
    command: EntityCommand,
}
enum EntityCommand {
    Work(Box<Work>),
    Retire(Reply),
    Exit(Reply),
}
impl EntityCommand {
    fn reject(self, error: ActorError) {
        match self {
            Self::Work(work) => (*work).complete(Err(error)),
            Self::Retire(reply) | Self::Exit(reply) => reply.complete(Err(error)),
        }
    }
}
#[derive(Clone)]
pub(super) struct Cell {
    target: CellTarget,
    sender: mpsc::Sender<Queued>,
    idle: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
    recycle: Arc<OnceLock<OwnershipRecord>>,
    active: Arc<AtomicUsize>,
}
#[derive(Clone)]
enum CellTarget {
    Actor(Arc<Owned<BoxedActorRef>>),
    Memory(Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>),
}
impl Cell {
    fn enqueue(&self, command: EntityCommand) {
        let queued = Queued {
            context: trace::TraceContext::current(),
            command,
        };
        if let Err(failure) = self.sender.try_send(queued) {
            match failure {
                mpsc::error::TrySendError::Full(queued) => queued
                    .command
                    .reject(error("shard entity queue capacity exhausted")),
                mpsc::error::TrySendError::Closed(queued) => {
                    queued.command.reject(ActorError::Stopped)
                }
            }
        }
    }
    async fn control(&self, close: bool, exit: bool) -> ActorResult<()> {
        if !self.exited.load(Ordering::Acquire) {
            let (sender, receiver) = oneshot::channel();
            let reply = Reply {
                sender,
                _control: None,
            };
            self.enqueue(if exit {
                EntityCommand::Exit(reply)
            } else {
                EntityCommand::Retire(reply)
            });
            let mut response = receiver.await.map_err(|_| ActorError::Stopped)?;
            let response = Owned::new(response.take()?);
            if !response.get().is::<()>() {
                return response.finish(Err(error("invalid entity retirement reply")));
            }
            response.finish(Ok(()))?;
        }
        if close || exit {
            match &self.target {
                CellTarget::Actor(actor) => {
                    stop_for_owned_cleanup(actor.get().as_ref()).await?;
                }
                CellTarget::Memory(handle) => {
                    if let Some(handle) = handle.lock().await.take() {
                        handle.await.map_err(|_| ActorError::Stopped)?;
                    }
                }
            }
        }
        Ok(())
    }
}
pub(super) struct Entry {
    cell: Cell,
    retiring: bool,
    deferred: Option<Vec<(Option<trace::TraceContext>, Work)>>,
    bucket: usize,
}
pub(super) struct Host {
    pub(super) idle_index: Option<Arc<IdleIndex>>,
    pub(super) accounting: Option<(Arc<capacity::Budget>, Arc<str>)>,
    pub(super) fencing: fence::Fencing,
    pub(super) node: String,
    pub(super) prefix: String,
    pub(super) family: String,
    pub(super) authorities: Arc<BTreeMap<String, OwnershipClusterClient>>,
    pub(super) default_authority_group: Arc<str>,
    pub(super) factory: Owned<ShardEntityFactory>,
    pub(super) placement: Arc<RwLock<Placement>>,
    pub(super) entities: HashMap<String, Entry>,
    pub(super) limit: usize,
    pub(super) timeout: Duration,
    pub(super) drained: Arc<AtomicBool>,
    pub(super) queue_capacity: usize,
    pub(super) last_control: Option<Owned<BoxedActorRef>>,
    pub(super) buckets: Vec<Owned<BoxedActorRef>>,
    pub(super) bucket_loads: Vec<usize>,
    pub(super) workers_per_supervisor: usize,
    pub(super) authority_slots: Arc<Semaphore>,
    pub(super) release_turn: Arc<Mutex<()>>,
    pub(super) snapshot_store: Option<Arc<dyn ShardMigrationSnapshotStore>>,
    pub(super) input_store: Option<Arc<dyn ShardInputStore>>,
    pub(super) input_store_factory: Option<ShardInputStoreFactory>,
    pub(super) input_stores: Arc<std::sync::Mutex<HashMap<String, Arc<dyn ShardInputStore>>>>,
}
impl Host {
    fn input_store_for(&self, key: &str) -> Option<Arc<dyn ShardInputStore>> {
        self.input_stores
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .cloned()
            .or_else(|| self.input_store.clone())
    }

    pub(super) fn remove_input_store(&self, key: &str) {
        self.input_stores
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(key);
    }

    pub(super) async fn stage_work(
        store: Arc<dyn ShardInputStore>,
        family: &str,
        placement: &RwLock<Placement>,
        work: &mut Work,
    ) -> ActorResult<()> {
        debug_assert!(work.reply.is_none());
        let (type_key, payload) = CodecRegistry::global()
            .encode_outgoing(work.message.get())
            .map_err(|failure| {
                error(format!("durable shard input encoding failed: {failure:?}"))
            })?;
        let layout_revision = placement
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .layout
            .revision;
        let record = ShardInputRecord::new(
            family,
            work.key.clone(),
            uuid::Uuid::new_v4().to_string(),
            layout_revision,
            type_key,
            payload,
        )?;
        // Retry the exact envelope. Never dispatch the original after an
        // ambiguous append: the durable record may already be visible.
        let staged = match store.append(record.clone()).await {
            Ok(staged) => staged,
            Err(first) => store.append(record.clone()).await.map_err(|second| {
                error(format!(
                    "durable shard input append unresolved after retry: initial={first}; retry={second}"
                ))
            })?,
        };
        let mut expected = record;
        expected.sequence = staged.sequence;
        if staged.sequence == 0 || staged.sequence == u64::MAX || staged != expected {
            return Err(error("mismatched durable shard input receipt"));
        }
        Ok(())
    }

    async fn cell(&mut self, key: &str, ctx: &dyn ActorContext) -> ActorResult<&mut Entry> {
        let recovery = self
            .entities
            .get(key)
            .and_then(|entry| entry.cell.recycle.get())
            .cloned();
        let replacing = self
            .entities
            .get(key)
            .is_some_and(|entry| entry.cell.exited.load(Ordering::Acquire) || recovery.is_some());
        if replacing {
            self.entities[key].cell.control(false, true).await?;
        }
        if replacing || !self.entities.contains_key(key) {
            if !replacing && self.entities.len() >= self.limit {
                let idle = self.entities.iter().find_map(|(key, entry)| {
                    (entry.deferred.is_none()
                        && entry.cell.idle.load(Ordering::Acquire)
                        && entry.cell.active.load(Ordering::Acquire) == 0)
                        .then(|| key.clone())
                });
                let idle = idle.ok_or_else(|| error("shard entity capacity exhausted"))?;
                self.entities[&idle].cell.control(false, true).await?;
                let removed = self.entities.remove(&idle).unwrap();
                if self.bucket_loads[removed.bucket] > 0 {
                    self.bucket_loads[removed.bucket] -= 1;
                }
                self.remove_input_store(&idle);
            }
            let (sender, receiver) = mpsc::channel(self.queue_capacity);
            let idle = Arc::new(AtomicBool::new(false));
            let exited = Arc::new(AtomicBool::new(false));
            let recycle = Arc::new(OnceLock::new());
            let mut entities = HashMap::new();
            if let Some(proof) = &recovery {
                entities.insert(
                    key.to_owned(),
                    Entity::Claim {
                        request: id(),
                        expected: Some(proof.generation),
                        replace: proof.holder.is_some(),
                    },
                );
            }
            if matches!(self.factory.get(), ShardEntityFactory::Memory(_)) {
                let handle = Arc::new(tokio::sync::Mutex::new(None));
                let runner = MemoryRunner {
                    idle_index: self.idle_index.clone(),
                    key: key.into(),
                    core: EntityHost {
                        #[cfg(feature = "postgres")]
                        member_ticket: None,
                        replay_required: false,
                        pending_ack: None,
                        lifecycle: self.accounting.as_ref().map(|(b, name)| {
                            Arc::new(capacity::Lifecycle::new(b.clone(), name.clone()))
                        }),
                        recycle: recycle.clone(),
                        observed_pulse: None,
                        placement: self.placement.clone(),
                        fencing: self.fencing.clone(),
                        node: self.node.clone(),
                        prefix: self.prefix.clone(),
                        family: self.family.clone(),
                        authorities: self.authorities.clone(),
                        default_authority_group: self.default_authority_group.clone(),
                        factory: Owned::new(self.factory.get().clone()),
                        entities,
                        limit: 1,
                        timeout: self.timeout,
                        authority_slots: self.authority_slots.clone(),
                        release_turn: self.release_turn.clone(),
                        snapshot_store: self.snapshot_store.clone(),
                        input_store: self.input_store.clone(),
                        input_store_factory: self.input_store_factory.clone(),
                        input_stores: self.input_stores.clone(),
                    },
                    receiver,
                    idle: idle.clone(),
                    exited: exited.clone(),
                };
                *handle.lock().await = Some(tokio::spawn(runner.run()));
                if self.bucket_loads.is_empty() {
                    self.bucket_loads.push(0);
                }
                self.entities.insert(
                    key.into(),
                    Entry {
                        cell: Cell {
                            target: CellTarget::Memory(handle),
                            sender,
                            idle,
                            exited,
                            recycle,
                            active: Arc::new(AtomicUsize::new(0)),
                        },
                        retiring: false,
                        deferred: None,
                        bucket: 0,
                    },
                );
                if !replacing {
                    self.bucket_loads[0] += 1;
                }
                return Ok(self.entities.get_mut(key).expect("admitted memory cell"));
            }
            let actor = EntityWorker {
                idle_index: self.idle_index.clone(),
                key: key.into(),
                core: EntityHost {
                    #[cfg(feature = "postgres")]
                    member_ticket: None,
                    replay_required: false,
                    pending_ack: None,
                    lifecycle: self.accounting.as_ref().map(|(b, name)| {
                        Arc::new(capacity::Lifecycle::new(b.clone(), name.clone()))
                    }),
                    recycle: recycle.clone(),
                    observed_pulse: None,
                    placement: self.placement.clone(),
                    fencing: self.fencing.clone(),
                    node: self.node.clone(),
                    prefix: self.prefix.clone(),
                    family: self.family.clone(),
                    authorities: self.authorities.clone(),
                    default_authority_group: self.default_authority_group.clone(),
                    factory: Owned::new(self.factory.get().clone()),
                    entities,
                    limit: 1,
                    timeout: self.timeout,
                    authority_slots: self.authority_slots.clone(),
                    release_turn: self.release_turn.clone(),
                    snapshot_store: self.snapshot_store.clone(),
                    input_store: self.input_store.clone(),
                    input_store_factory: self.input_store_factory.clone(),
                    input_stores: self.input_stores.clone(),
                },
                receiver: Some(receiver),
                idle: idle.clone(),
                exited: exited.clone(),
            };
            // Leave room for termination notifications in each real parent.
            // Both levels are bounded by the installation policy.
            let available = self
                .entities
                .get(key)
                .map(|entry| entry.bucket)
                .or_else(|| {
                    self.bucket_loads
                        .iter()
                        .position(|load| *load < self.workers_per_supervisor)
                });
            let bucket = match available {
                Some(bucket) => bucket,
                None => {
                    let spawner = ctx
                        .async_spawner()
                        .ok_or_else(|| error("shard child capability unavailable"))?;
                    let bucket = resolve(call(|| {
                        spawner.spawn(Box::new(Bucket), Box::new(()), None)
                    })?)
                    .await?;
                    self.buckets.push(Owned::new(bucket));
                    self.bucket_loads.push(0);
                    self.buckets.len() - 1
                }
            };
            let (sender_reply, receiver_reply) = oneshot::channel();
            let create = CreateCell {
                actor: Owned::new(Box::new(actor)),
                reply: sender_reply,
            };
            resolve(call(|| {
                self.buckets[bucket].get().deliver(Box::new(create))
            })?)
            .await?;
            let mut created = receiver_reply.await.map_err(|_| ActorError::Stopped)?;
            let actor = Owned::new(created.take()?);
            let cell = Cell {
                target: CellTarget::Actor(Arc::new(actor)),
                sender,
                idle,
                exited,
                recycle,
                active: Arc::new(AtomicUsize::new(0)),
            };
            self.entities.insert(
                key.into(),
                Entry {
                    cell: cell.clone(),
                    retiring: false,
                    deferred: None,
                    bucket,
                },
            );
            if !replacing {
                self.bucket_loads[bucket] += 1;
            }
            // The queue loop outlives this request; each item restores its own context.
            trace::scope(None, async {
                let CellTarget::Actor(actor) = &cell.target else {
                    unreachable!("actor cell target")
                };
                resolve(call(|| actor.get().deliver(Box::new(())))?).await
            })
            .await?;
        }
        Ok(self.entities.get_mut(key).expect("admitted shard cell"))
    }
    async fn dispatch(&mut self, mut work: Work, ctx: &dyn ActorContext) {
        let work_key = work.key.clone();
        if self
            .placement
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .destination(&work_key)
            != Some(&self.node)
        {
            work.complete(Err(error("stale shard destination")));
            return;
        }
        if let Some(entry) = self.entities.get(&work_key).filter(|entry| entry.retiring) {
            let exited = entry.cell.exited.load(Ordering::Acquire);
            // The idle sweep owns the shell until the matching stop receipt.
            // Keep in-memory arrivals in FIFO order across this boundary.
            let sweeping = entry.deferred.is_some();
            let durable = self.input_store.is_some() || self.input_store_factory.is_some();
            if !exited || sweeping {
                if work.reply.is_some() || !durable {
                    if let Some(queue) = self
                        .entities
                        .get_mut(&work_key)
                        .and_then(|entry| entry.deferred.as_mut())
                    {
                        queue.push((trace::TraceContext::current(), work));
                    } else {
                        work.complete(Err(error("shard generation is retiring")));
                    }
                    return;
                }
                // A store bound to an activation must never escape that activation.
                // Queue behind earlier arrivals when the idle sweep is finishing.
                if sweeping
                    && (exited
                        || entry.deferred.as_ref().is_some_and(|q| !q.is_empty())
                        || self.input_store_for(&work_key).is_none())
                {
                    self.entities
                        .get_mut(&work_key)
                        .unwrap()
                        .deferred
                        .as_mut()
                        .unwrap()
                        .push((trace::TraceContext::current(), work));
                    return;
                }
                let result = match self.input_store_for(&work_key) {
                    Some(store) => {
                        Self::stage_work(store, &self.family, &self.placement, &mut work).await
                    }
                    None => Err(error("shard input store no longer active")),
                };
                work.complete(result.map(|()| Box::new(()) as BoxedMessage));
                return;
            }
            if work.reply.is_none() {
                if let Some(store) = self.input_store.clone() {
                    // A shared store remains valid while there is no active generation.
                    let result =
                        Self::stage_work(store, &self.family, &self.placement, &mut work).await;
                    work.complete(result.map(|()| Box::new(()) as BoxedMessage));
                    return;
                }
                work.stage_after_activation = self.input_store_factory.is_some();
            }
        }
        let result = async {
            let entry = self.cell(&work_key, ctx).await?;
            if entry.retiring {
                return Err(error("shard generation is retiring"));
            }
            if entry.cell.exited.load(Ordering::Acquire) {
                return Err(ActorError::Stopped);
            }
            entry.retiring = false;
            entry.cell.idle.store(false, Ordering::Release);
            Ok(entry.cell.clone())
        }
        .await;
        match result {
            Ok(cell) => {
                work._activity = Some(Activity::new(cell.active.clone()));
                cell.enqueue(EntityCommand::Work(Box::new(work)));
            }
            Err(error) => work.complete(Err(error)),
        }
    }
    async fn drain(&mut self, close: bool, reply: Reply, ctx: &dyn ActorContext) {
        let mut reply = Some(reply);
        let result = async {
            if let Some(previous) = &self.last_control {
                stop_for_owned_cleanup(previous.get().as_ref()).await?;
            }
            self.last_control = None;
            let mut cells = Vec::new();
            let mut keys: Vec<_> = self.entities.keys().cloned().collect();
            keys.sort();
            for key in keys {
                if close
                    || self
                        .placement
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .destination(&key)
                        != Some(&self.node)
                {
                    let entry = self.entities.get_mut(&key).unwrap();
                    entry.retiring = true;
                    cells.push(entry.cell.clone());
                }
            }
            let spawner = ctx
                .async_spawner()
                .ok_or_else(|| error("shard child capability unavailable"))?;
            let actor = Drain {
                cells,
                close,
                drained: self.drained.clone(),
                reply: reply.take(),
            };
            let actor = Owned::new(
                resolve(call(|| spawner.spawn(Box::new(actor), Box::new(()), None))?).await?,
            );
            self.last_control = Some(actor);
            resolve(call(|| {
                self.last_control
                    .as_ref()
                    .unwrap()
                    .get()
                    .deliver(Box::new(()))
            })?)
            .await
        }
        .await;
        if let Some(reply) = reply.take() {
            reply.complete(result.map(|()| Box::new(()) as BoxedMessage));
        }
    }
}

struct CreateCell {
    actor: Owned<RuntimeActor>,
    reply: oneshot::Sender<Owned<ActorResult<BoxedActorRef>>>,
}
struct Bucket;
impl Actor for Bucket {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        let mut message = Owned::new(message);
        Box::pin(async move {
            let mut create = match message.take().downcast::<CreateCell>() {
                Ok(create) => create,
                Err(input) => {
                    return Owned::new(input).finish(Err(error("invalid shard bucket command")))
                }
            };
            let result = async {
                let spawner = ctx
                    .async_spawner()
                    .ok_or_else(|| error("shard child capability unavailable"))?;
                resolve(call(|| {
                    spawner.spawn(create.actor.take(), Box::new(()), None)
                })?)
                .await
            }
            .await;
            let result = create.actor.finish(result);
            drop(Owned::new(create.reply.send(Owned::new(result))));
            Ok(Box::new(()) as BoxedMessage)
        })
    }
}

/// Runs a managed in-memory entity on a bounded Tokio task. It deliberately
/// does not implement `Actor`, so the entity consumes no runtime registry slot
/// or child-supervisor slot. The host still owns its queue and generation.
struct MemoryRunner {
    idle_index: Option<Arc<IdleIndex>>,
    key: String,
    core: EntityHost,
    receiver: mpsc::Receiver<Queued>,
    idle: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
}
impl MemoryRunner {
    async fn run(mut self) {
        let mut last_idle = None;
        while let Some(queued) = self.receiver.recv().await {
            if let (Some(index), Some(item)) = (&self.idle_index, last_idle.take()) {
                index.remove(&item);
            }
            let exit = trace::scope(queued.context, async {
                match queued.command {
                    EntityCommand::Work(work) => {
                        let mut work = *work;
                        if let Some(charge) = &work.charge {
                            charge.dispatch();
                        }
                        if !matches!(
                            self.core.entities.get(&self.key),
                            Some(Entity::Active { .. } | Entity::Retiring { .. })
                        ) {
                            self.core.phase(Some(capacity::Phase::Activating));
                        }
                        let result = self.core.work(&self.key, &mut work, None).await;
                        match self.core.entities.get(&self.key) {
                            Some(Entity::Active { .. }) => {}
                            Some(Entity::Retiring { .. }) => {
                                self.core.phase(Some(capacity::Phase::Draining))
                            }
                            Some(_) => self.core.phase(Some(capacity::Phase::Unresolved)),
                            None => self.core.phase(None),
                        }
                        self.idle.store(
                            self.core.entities.is_empty()
                                && self.core.recycle.get().is_none_or(|r| r.holder.is_none()),
                            Ordering::Release,
                        );
                        work.complete(result);
                        if let Some(index) = &self.idle_index {
                            if matches!(
                                self.core.entities.get(&self.key),
                                Some(Entity::Active { .. })
                            ) {
                                last_idle = Some(index.completed(&self.key));
                            }
                        }
                        false
                    }
                    EntityCommand::Retire(reply) => {
                        self.core.phase(Some(capacity::Phase::Draining));
                        let result = self.core.retire(&self.key).await;
                        let exit = result.is_ok();
                        if exit {
                            self.core.phase(None);
                            self.exited.store(true, Ordering::Release);
                            self.idle.store(true, Ordering::Release);
                        }
                        reply.complete(result.map(|()| Box::new(()) as BoxedMessage));
                        exit
                    }
                    EntityCommand::Exit(reply) => {
                        if self.core.entities.is_empty() {
                            self.exited.store(true, Ordering::Release);
                            reply.complete(Ok(Box::new(())));
                            true
                        } else {
                            reply.complete(Err(error("cannot evict an owned memory cell")));
                            false
                        }
                    }
                }
            })
            .await;
            if exit {
                break;
            }
        }
    }
}

impl Actor for Host {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn before_stop<'a>(&'a mut self, _: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move { self.factory.retire() })
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        let mut message = Owned::new(message);
        Box::pin(async move {
            let command = match message.take().downcast::<Command>() {
                Ok(command) => *command,
                Err(input) => {
                    return Owned::new(input).finish(Err(error("invalid shard host command")))
                }
            };
            match command {
                Command::Work(work) => self.dispatch(*work, ctx).await,
                Command::SweepIdle(reply) => self.sweep_idle(reply),
                Command::FinishIdle(key, result) => self.finish_idle(&key, result, ctx).await,
                Command::Passivate(key, reply) => {
                    if let Some(entry) = self
                        .entities
                        .get_mut(&key)
                        .filter(|entry| !entry.cell.exited.load(Ordering::Acquire))
                    {
                        entry.retiring = true;
                        entry.cell.enqueue(EntityCommand::Retire(reply));
                    } else {
                        reply.complete(Ok(Box::new(())));
                    }
                }
                Command::Rebalance(expected, placement, reply) => {
                    {
                        let mut current = self.placement.write().unwrap_or_else(|e| e.into_inner());
                        if !Arc::ptr_eq(&current.routes, &expected) {
                            drop(current);
                            reply.complete(Err(error("stale shard placement update")));
                            return Ok(Box::new(()) as BoxedMessage);
                        }
                        *current = placement;
                    }
                    self.drain(false, reply, ctx).await;
                }
                Command::Refresh(placement, reply) => {
                    // An operator update invalidates every probe of the old endpoints.
                    let current = {
                        let mut guard = self.placement.write().unwrap_or_else(|e| e.into_inner());
                        let current = Arc::ptr_eq(&guard.routes, &placement.routes);
                        if current {
                            *guard = placement;
                        }
                        current
                    };
                    if current {
                        self.drain(false, reply, ctx).await;
                    } else {
                        reply.complete(Ok(Box::new(())));
                    }
                }
                Command::Close(reply) => self.drain(true, reply, ctx).await,
            }
            Ok(Box::new(()) as BoxedMessage)
        })
    }
}

struct EntityWorker {
    idle_index: Option<Arc<IdleIndex>>,
    key: String,
    core: EntityHost,
    receiver: Option<mpsc::Receiver<Queued>>,
    idle: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
}
impl Actor for EntityWorker {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn before_stop<'a>(&'a mut self, _: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async move { self.core.factory.retire() })
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        let message = Owned::new(message);
        Box::pin(async move {
            message.finish(Ok(()))?;
            let mut receiver = self.receiver.take().ok_or(ActorError::Stopped)?;
            let mut last_idle = None;
            while let Some(queued) = receiver.recv().await {
                if let (Some(index), Some(item)) = (&self.idle_index, last_idle.take()) {
                    index.remove(&item);
                }
                let exit = trace::scope(queued.context, async {
                    match queued.command {
                        EntityCommand::Work(work) => {
                            let mut work = *work;
                            if let Some(charge) = &work.charge {
                                charge.dispatch();
                            }
                            if !matches!(
                                self.core.entities.get(&self.key),
                                Some(Entity::Active { .. } | Entity::Retiring { .. })
                            ) {
                                self.core.phase(Some(capacity::Phase::Activating));
                            }
                            let result = self.core.work(&self.key, &mut work, Some(ctx)).await;
                            match self.core.entities.get(&self.key) {
                                Some(Entity::Active { .. }) => {}
                                Some(Entity::Retiring { .. }) => {
                                    self.core.phase(Some(capacity::Phase::Draining))
                                }
                                Some(_) => self.core.phase(Some(capacity::Phase::Unresolved)),
                                None => self.core.phase(None),
                            }
                            self.idle.store(
                                self.core.entities.is_empty()
                                    && self.core.recycle.get().is_none_or(|r| r.holder.is_none()),
                                Ordering::Release,
                            );
                            work.complete(result);
                            if let Some(index) = &self.idle_index {
                                if matches!(
                                    self.core.entities.get(&self.key),
                                    Some(Entity::Active { .. })
                                ) {
                                    last_idle = Some(index.completed(&self.key));
                                }
                            }
                            false
                        }
                        EntityCommand::Retire(reply) => {
                            self.core.phase(Some(capacity::Phase::Draining));
                            let result = self.core.retire(&self.key).await;
                            // A new generation gets a fresh parent scope. Keeping
                            // this handler open would strand child notifications.
                            let exit = result.is_ok();
                            if exit {
                                self.core.phase(None);
                                self.exited.store(true, Ordering::Release);
                                self.idle.store(true, Ordering::Release);
                            }
                            reply.complete(result.map(|()| Box::new(()) as BoxedMessage));
                            exit
                        }
                        EntityCommand::Exit(reply) => {
                            if self.core.entities.is_empty() {
                                self.exited.store(true, Ordering::Release);
                                reply.complete(Ok(Box::new(())));
                                true
                            } else {
                                reply.complete(Err(error("cannot evict an owned shard cell")));
                                false
                            }
                        }
                    }
                })
                .await;
                if exit {
                    break;
                }
            }
            Ok(Box::new(()) as BoxedMessage)
        })
    }
}

struct Drain {
    cells: Vec<Cell>,
    close: bool,
    drained: Arc<AtomicBool>,
    reply: Option<Reply>,
}
impl Actor for Drain {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        let message = Owned::new(message);
        Box::pin(async move {
            message.finish(Ok(()))?;
            let reply = self.reply.take().ok_or(ActorError::Stopped)?;
            let mut pending = FuturesUnordered::new();
            for cell in self.cells.drain(..) {
                let close = self.close;
                pending.push(trace::capture(
                    async move { cell.control(close, false).await },
                ));
            }
            let mut first = None;
            while let Some(result) = pending.next().await {
                if let Err(error) = result {
                    first.get_or_insert(error);
                }
            }
            if self.close && first.is_none() {
                self.drained.store(true, Ordering::Release);
            }
            reply.complete(first.map_or_else(|| Ok(Box::new(()) as BoxedMessage), Err));
            Ok(Box::new(()) as BoxedMessage)
        })
    }
}
