//! Workflow file stores. Shared file locking and atomic replacement live in the parent module.
use super::*;
use parrot_workflow_core::human_task::StoredHumanTask;

const EVENT_CLAIM_TTL_MS: u64 = 60_000;

#[derive(Clone, Default)]
struct WorkflowBinding(Option<DurableNamespace>);

impl WorkflowBinding {
    fn tenant(&self, tenant: &str) -> Result<(), String> {
        if self
            .0
            .as_ref()
            .is_some_and(|scope| scope.tenant_id != tenant || tenant.trim().is_empty())
        {
            return Err("workflow tenant mismatch".into());
        }
        Ok(())
    }

    fn run(&self, run: &str) -> Result<(), String> {
        if let Some(scope) = &self.0 {
            parrot_orchestration_runtime::feed::check_scope(scope, run)
                .map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    fn identity(&self, app: &str, runtime: &str, tenant: &str, run: &str) -> Result<(), String> {
        if let Some(scope) = &self.0 {
            scope
                .check_run_scope(&DurableNamespace::new(app, runtime, tenant, run))
                .map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    fn context(&self, ctx: &parrot_orchestration_core::NodeContext) -> Result<(), String> {
        self.identity(
            &ctx.application_id,
            &ctx.runtime_id,
            &ctx.tenant_id,
            &ctx.run_id,
        )
    }

    fn compensation(&self, scope: &CompensationScope) -> Result<(), String> {
        self.identity(
            &scope.application_id,
            &scope.runtime_id,
            &scope.tenant_id,
            &scope.run_id,
        )
    }

    fn activity(&self, key: &ActivityKey) -> Result<(), String> {
        self.identity(
            &key.application_id,
            &key.runtime_id,
            &key.tenant_id,
            &key.run_id,
        )
    }
}

/// File-backed compensation state. The record is written with the same
/// temp-file, fsync and per-key stale-lock protocol as checkpoints, so a
/// compensation failure survives a worker restart without losing the original
/// failure or manual-intervention state.
#[derive(Clone)]
pub struct FileCompensationStateStore {
    store: FileStore,
    binding: WorkflowBinding,
}

impl FileCompensationStateStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            binding: WorkflowBinding::default(),
        }
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            store: FileStore::namespaced(root, namespace),
            binding: WorkflowBinding::default(),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            binding: WorkflowBinding(Some(namespace.clone())),
        }
    }
}

#[async_trait]
impl CompensationStateStore for FileCompensationStateStore {
    fn validate_state_context(
        &self,
        ctx: &parrot_orchestration_core::NodeContext,
    ) -> Result<(), String> {
        self.binding.context(ctx)
    }

    async fn get(&self, run_id: &str) -> Result<Option<CompensationRunRecord>, String> {
        self.binding.run(run_id)?;
        let saved = self
            .store
            .read::<CompensationRunRecord>(&self.store.path("compensation", run_id))
            .await
            .map_err(|error| error.to_string())?;
        if saved.as_ref().is_some_and(|r| r.run_id != run_id) {
            return Err("wrong compensation run".into());
        }
        Ok(saved)
    }

    async fn save(&self, record: CompensationRunRecord) -> Result<(), String> {
        self.binding.run(&record.run_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("compensation", &record.run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("compensation", &record.run_id);
        let existing = self
            .store
            .read::<CompensationRunRecord>(&path)
            .await
            .map_err(|error| error.to_string())?;
        if !record.should_write(existing.as_ref())? {
            return Ok(());
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone)]
pub struct FileExternalEventInbox {
    pub(super) store: FileStore,
    binding: WorkflowBinding,
    claim_ttl_ms: u64,
    bind_checkpoint: bool,
    consumer: Option<EventConsumer>,
}

#[derive(Serialize, serde::Deserialize)]
pub(super) struct StoredEventClaim {
    #[serde(flatten)]
    pub(super) claim: ExternalEventClaim,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) consumer: Option<EventConsumer>,
}

impl StoredEventClaim {
    pub(super) fn matches_step(&self, cp: &RunCheckpoint) -> bool {
        self.consumer.as_ref().is_some_and(|owner| {
            cp.run_id == owner.run
                && cp.flow_version == owner.version
                && cp.active_nodes.iter().any(|n| {
                    n.node.kind == parrot_workflow_core::WAIT_EVENT
                        && n.node.id == owner.node
                        && n.context.tenant_id == self.claim.event.tenant_id
                        && &EventConsumer::from(&n.context) == owner
                })
        })
    }

    pub(super) fn committed(&self, cp: &RunCheckpoint) -> bool {
        use parrot_orchestration_core::EventKind;
        let Some(owner) = &self.consumer else {
            return false;
        };
        if cp.run_id != owner.run
            || cp.flow_version != owner.version
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != self.claim.event.tenant_id)
        {
            return false;
        }
        cp.events.windows(2).any(|pair| {
            let (input, completed) = (&pair[0], &pair[1]);
            input.kind == EventKind::ExternalEventAccepted
                && input.event_id == self.claim.claim_id
                && input.payload.is_none()
                && input.run_id == owner.run
                && input.node_id.as_ref() == Some(&owner.node)
                && input.step_id.as_ref() == Some(&owner.step)
                && completed.kind == EventKind::NodeCompleted
                && completed.run_id == owner.run
                && completed.node_id == input.node_id
                && completed.step_id == input.step_id
                && completed.payload.as_ref() == Some(&self.claim.event.payload)
        })
    }
}

#[derive(Serialize, serde::Deserialize, PartialEq)]
struct ConsumedEvent {
    event: [u8; 32],
    receipt: [u8; 32],
}

pub(super) fn event_digest(value: &impl Serialize) -> Result<[u8; 32], String> {
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    Ok(Sha256::digest(bytes).into())
}

impl ConsumedEvent {
    fn new(claim: &ExternalEventClaim) -> Result<Self, String> {
        Ok(Self {
            event: event_digest(&claim.event)?,
            receipt: event_digest(claim)?,
        })
    }
}

impl FileExternalEventInbox {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            binding: WorkflowBinding::default(),
            claim_ttl_ms: EVENT_CLAIM_TTL_MS,
            bind_checkpoint: false,
            consumer: None,
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            binding: WorkflowBinding(Some(namespace.clone())),
            claim_ttl_ms: EVENT_CLAIM_TTL_MS,
            bind_checkpoint: false,
            consumer: None,
        }
    }

    pub fn with_claim_ttl_ms(mut self, claim_ttl_ms: u64) -> Self {
        self.claim_ttl_ms = claim_ttl_ms.max(1);
        self
    }

    /// Bind workflow claims to a FileCheckpointStore in the same directory
    /// and namespace. Direct claim/take callers keep their manual protocol.
    pub fn with_checkpoint_binding(mut self) -> Self {
        self.bind_checkpoint = true;
        self
    }

    async fn is_committed(&self, record: &StoredEventClaim) -> Result<bool, String> {
        let Some(owner) = &record.consumer else {
            if record.claim.claim_id.starts_with(INPUT_PREFIX) {
                return Err("missing checkpoint input owner".into());
            }
            return Ok(false);
        };
        let cp = self
            .store
            .read::<RunCheckpoint>(&self.store.path("checkpoints", &owner.run))
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing checkpoint for workflow claim")?;
        let committed = record.committed(&cp);
        if cp.run_id != owner.run
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != record.claim.event.tenant_id)
            || (!committed
                && cp
                    .events
                    .iter()
                    .any(|e| e.event_id == record.claim.claim_id))
        {
            return Err("workflow input proof is inconsistent".into());
        }
        Ok(committed)
    }

    pub(super) fn claim_path(&self, claim_id: &str) -> PathBuf {
        self.store.path("workflow-event-claims", claim_id)
    }

    pub(super) fn consumed_path(&self, event: &ExternalEvent) -> Result<PathBuf, String> {
        let id = event_digest(&(&event.tenant_id, &event.event_id))?;
        Ok(self
            .store
            .root
            .join("workflow-consumed")
            .join(format!("{}.json", encode_bytes(&id))))
    }

    async fn consumed(&self, event: &ExternalEvent) -> Result<Option<ConsumedEvent>, String> {
        let receipt = self
            .store
            .read::<ConsumedEvent>(&self.consumed_path(event)?)
            .await
            .map_err(|e| e.to_string())?;
        if let Some(current) = &receipt {
            if current.event != event_digest(event)? {
                return Err("consumed event id already has a different payload".into());
            }
        }
        Ok(receipt)
    }

    pub(super) async fn mark_consumed(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let marker = ConsumedEvent::new(claim)?;
        if let Some(existing) = self.consumed(&claim.event).await? {
            if existing != marker {
                return Err("event consumed under another claim".into());
            }
            return Ok(());
        }
        self.store
            .write(&self.consumed_path(&claim.event)?, &marker)
            .await
            .map_err(|e| e.to_string())
    }

    async fn recover_expired_claims(
        &self,
        tenant_id: &str,
        events: &mut Vec<ExternalEvent>,
    ) -> Result<BTreeMap<String, ExternalEvent>, String> {
        let dir = self.store.root.join("workflow-event-claims");
        let entries = match tokio::fs::read_dir(&dir).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(BTreeMap::new())
            }
            Err(error) => return Err(error.to_string()),
        };
        let now = now_unix_ms();
        let mut active_claimed_events = BTreeMap::new();
        let mut expired = Vec::new();
        let mut entries = entries;
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|error| error.to_string())?
        {
            let path = entry.path();
            // A process can exit after syncing a temporary file but before rename.
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let Some(record) = self
                .store
                .read::<StoredEventClaim>(&path)
                .await
                .map_err(|error| error.to_string())?
            else {
                continue;
            };
            if record.claim.event.tenant_id != tenant_id {
                continue;
            }
            if path != self.claim_path(&record.claim.claim_id) {
                return Err("event claim path mismatch".into());
            }
            if self.is_committed(&record).await? {
                self.mark_consumed(&record.claim).await?;
            }
            let claim = record.claim;
            if let Some(marker) = self.consumed(&claim.event).await? {
                if marker != ConsumedEvent::new(&claim)? {
                    return Err("consumed event has a conflicting claim".into());
                }
                events.retain(|e| e.event_id != claim.event.event_id);
                expired.push(path);
                continue;
            }
            if claim.expires_unix_ms > now {
                active_claimed_events.insert(claim.event.event_id.clone(), claim.event);
                continue;
            }
            if !events
                .iter()
                .any(|event| event.event_id == claim.event.event_id)
            {
                events.push(claim.event);
            }
            expired.push(path);
        }
        // Both copies can exist after a crash during claim or nack. Active
        // reservations own the event. Persist recovered events before unlinking.
        let count = events.len();
        events.retain(|event| !active_claimed_events.contains_key(&event.event_id));
        if count != events.len() || !expired.is_empty() {
            self.store
                .write(&self.store.path("workflow-events", tenant_id), events)
                .await
                .map_err(|error| error.to_string())?;
            for path in expired {
                self.store
                    .remove(&path)
                    .await
                    .map_err(|error| error.to_string())?;
            }
        }
        Ok(active_claimed_events)
    }
}

#[async_trait]
impl ExternalEventInbox for FileExternalEventInbox {
    async fn claim_for_step(
        &self,
        ctx: &parrot_orchestration_core::NodeContext,
        kind: &str,
        key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        self.binding.context(ctx)?;
        let mut inbox = self.clone();
        if self.bind_checkpoint {
            inbox.consumer = Some(EventConsumer::from(ctx));
        }
        inbox.claim(&ctx.tenant_id, kind, key).await
    }

    fn receipt_id(&self, claim: &ExternalEventClaim) -> Option<String> {
        claim
            .claim_id
            .starts_with(INPUT_PREFIX)
            .then(|| claim.claim_id.clone())
    }

    async fn publish(&self, event: ExternalEvent) -> Result<(), String> {
        self.binding.tenant(&event.tenant_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let key = event.tenant_id.clone();
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", &key)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("workflow-events", &key);
        let mut events = self
            .store
            .read::<Vec<ExternalEvent>>(&path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        let active = self.recover_expired_claims(&key, &mut events).await?;
        if self.consumed(&event).await?.is_some() {
            return Ok(());
        }
        if let Some(existing) = active.get(&event.event_id).or_else(|| {
            events
                .iter()
                .find(|existing| existing.event_id == event.event_id)
        }) {
            if existing != &event {
                return Err("external event id already has a different payload".into());
            }
            return Ok(());
        }
        events.push(event);
        self.store
            .write(&path, &events)
            .await
            .map_err(|error| error.to_string())
    }

    async fn take(
        &self,
        tenant_id: &str,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEvent>, String> {
        let Some(claim) = self.claim(tenant_id, event_type, correlation_key).await? else {
            return Ok(None);
        };
        self.ack(&claim).await?;
        Ok(Some(claim.event))
    }

    async fn claim(
        &self,
        tenant_id: &str,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        self.binding.tenant(tenant_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", tenant_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("workflow-events", tenant_id);
        let mut events = self
            .store
            .read::<Vec<ExternalEvent>>(&path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        self.recover_expired_claims(tenant_id, &mut events).await?;
        let position = events.iter().position(|event| {
            event.tenant_id == tenant_id
                && event.event_type == event_type
                && event.correlation_key == correlation_key
        });
        let Some(position) = position else {
            self.store
                .write(&path, &events)
                .await
                .map_err(|error| error.to_string())?;
            return Ok(None);
        };
        let event = events.remove(position);
        if self.consumed(&event).await?.is_some() {
            return Err("consumed event is still queued".into());
        }
        let prefix = if self.consumer.is_some() {
            INPUT_PREFIX
        } else {
            ""
        };
        let claim = ExternalEventClaim {
            claim_id: format!("{prefix}{}", uuid::Uuid::new_v4()),
            event,
            expires_unix_ms: now_unix_ms().saturating_add(self.claim_ttl_ms),
        };
        let record = StoredEventClaim {
            claim: claim.clone(),
            consumer: self.consumer.clone(),
        };
        if let Some(owner) = &record.consumer {
            let cp = self
                .store
                .read::<RunCheckpoint>(&self.store.path("checkpoints", &owner.run))
                .await
                .map_err(|e| e.to_string())?
                .ok_or("missing workflow checkpoint")?;
            if !record.matches_step(&cp) {
                return Err("workflow checkpoint step mismatch".into());
            }
        }
        // Persist the reservation before removing the event from the
        // available list. A crash between these writes leaves either the
        // original event or a durable claim that recovery can inspect.
        self.store
            .write(&self.claim_path(&claim.claim_id), &record)
            .await
            .map_err(|error| error.to_string())?;
        self.store
            .write(&path, &events)
            .await
            .map_err(|error| error.to_string())?;
        Ok(Some(claim))
    }

    async fn ack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        self.binding.tenant(&claim.event.tenant_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", &claim.event.tenant_id)
            .await
            .map_err(|error| error.to_string())?;
        if let Some(marker) = self.consumed(&claim.event).await? {
            return if marker == ConsumedEvent::new(claim)? {
                Ok(())
            } else {
                Err("event consumed under another claim".into())
            };
        }
        let path = self.claim_path(&claim.claim_id);
        let Some(record) = self
            .store
            .read::<StoredEventClaim>(&path)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Err("unknown event claim".into());
        };
        let committed = self.is_committed(&record).await?;
        let existing = record.claim;
        if existing != *claim
            || (!committed
                && (record.consumer.is_some() || existing.expires_unix_ms <= now_unix_ms()))
        {
            return Err("external event claim expired or mismatched".into());
        }
        self.mark_consumed(claim).await?;
        let queue = self.store.path("workflow-events", &claim.event.tenant_id);
        if let Some(mut events) = self
            .store
            .read::<Vec<ExternalEvent>>(&queue)
            .await
            .map_err(|error| error.to_string())?
        {
            let count = events.len();
            events.retain(|event| event.event_id != existing.event.event_id);
            if count != events.len() {
                self.store
                    .write(&queue, &events)
                    .await
                    .map_err(|error| error.to_string())?;
            }
        }
        self.store
            .remove(&path)
            .await
            .map_err(|error| error.to_string())
    }

    async fn nack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        self.binding.tenant(&claim.event.tenant_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("workflow-events", &claim.event.tenant_id)
            .await
            .map_err(|error| error.to_string())?;
        if self.consumed(&claim.event).await?.is_some() {
            return Err("cannot release a consumed event".into());
        }
        let claim_path = self.claim_path(&claim.claim_id);
        let Some(record) = self
            .store
            .read::<StoredEventClaim>(&claim_path)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Err("unknown event claim".into());
        };
        if self.is_committed(&record).await? {
            return Err("cannot release committed input".into());
        }
        let existing = record.claim;
        if existing != *claim || existing.expires_unix_ms <= now_unix_ms() {
            return Err("external event claim expired or mismatched".into());
        }
        let event_path = self.store.path("workflow-events", &claim.event.tenant_id);
        let mut events = self
            .store
            .read::<Vec<ExternalEvent>>(&event_path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        if !events
            .iter()
            .any(|event| event.event_id == claim.event.event_id)
        {
            events.push(existing.event);
        }
        self.store
            .write(&event_path, &events)
            .await
            .map_err(|error| error.to_string())?;
        self.store
            .remove(&claim_path)
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone)]
pub struct FileHumanTaskStore {
    store: FileStore,
    binding: WorkflowBinding,
    schemas: Arc<parrot_orchestration_core::SchemaRegistry>,
}

impl FileHumanTaskStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            binding: WorkflowBinding::default(),
            schemas: Default::default(),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            binding: WorkflowBinding(Some(namespace.clone())),
            schemas: Default::default(),
        }
    }

    pub fn with_schemas(mut self, schemas: Arc<parrot_orchestration_core::SchemaRegistry>) -> Self {
        self.schemas = schemas;
        self
    }

    fn check_task(&self, id: &str, task: &HumanTaskRecord) -> Result<(), String> {
        if task.task_id != id {
            return Err("human task id mismatch".into());
        }
        self.binding.tenant(&task.tenant_id)?;
        self.binding.run(&task.run_id)
    }

    async fn admit(&self, incoming: StoredHumanTask) -> Result<HumanTaskRecord, String> {
        let task = incoming.record();
        self.check_task(&task.task_id, task)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("human-tasks", &task.task_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("human-tasks", &task.task_id);
        if let Some(existing) = self.load(&task.task_id).await? {
            return existing.reopen(&incoming, &self.schemas);
        }
        self.store
            .write(&path, &incoming)
            .await
            .map_err(|error| error.to_string())?;
        Ok(task.clone())
    }

    async fn load(&self, task_id: &str) -> Result<Option<StoredHumanTask>, String> {
        let saved = self
            .store
            .read::<StoredHumanTask>(&self.store.path("human-tasks", task_id))
            .await
            .map_err(|error| error.to_string())?;
        if let Some(task) = &saved {
            self.check_task(task_id, task.record())?;
            if let Some((app, runtime)) = task.workflow_owner() {
                self.binding.identity(
                    app,
                    runtime,
                    &task.record().tenant_id,
                    &task.record().run_id,
                )?;
            }
        }
        Ok(saved)
    }
}

#[async_trait]
impl HumanTaskStore for FileHumanTaskStore {
    async fn read_task(
        &self,
        task: &HumanTaskRecord,
        ctx: &parrot_orchestration_core::NodeContext,
        output: &parrot_orchestration_core::SchemaDescriptor,
    ) -> Result<Option<HumanTaskRecord>, String> {
        self.binding.context(ctx)?;
        let expected = StoredHumanTask::workflow(task.clone(), ctx, output, &self.schemas)?;
        self.load(&task.task_id)
            .await?
            .map(|stored| stored.reopen(&expected, &self.schemas))
            .transpose()
    }

    async fn open_task(
        &self,
        task: HumanTaskRecord,
        ctx: &parrot_orchestration_core::NodeContext,
        output: &parrot_orchestration_core::SchemaDescriptor,
    ) -> Result<HumanTaskRecord, String> {
        self.binding.context(ctx)?;
        self.admit(StoredHumanTask::workflow(task, ctx, output, &self.schemas)?)
            .await
    }

    async fn create(&self, task: HumanTaskRecord) -> Result<HumanTaskRecord, String> {
        self.admit(StoredHumanTask::Direct(task)).await
    }

    async fn get(&self, task_id: &str) -> Result<Option<HumanTaskRecord>, String> {
        Ok(self.load(task_id).await?.map(|s| s.record().clone()))
    }

    async fn complete(
        &self,
        task_id: &str,
        tenant_id: &str,
        actor: &str,
        expected_version: u64,
        decision: HumanTaskDecision,
    ) -> Result<HumanTaskRecord, String> {
        self.binding.tenant(tenant_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("human-tasks", task_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("human-tasks", task_id);
        let mut task = self
            .load(task_id)
            .await?
            .ok_or_else(|| "human task not found".to_owned())?;
        task.complete(
            tenant_id,
            actor,
            expected_version,
            decision,
            now_unix_ms(),
            &self.schemas,
        )?;
        let written = self
            .store
            .write_with_validity(&path, &task, task.record().due_unix_ms.map(|due| 0..due))
            .await
            .map_err(|error| error.to_string())?;
        if !written {
            return Err("approval expired".into());
        }
        Ok(task.record().clone())
    }
}

#[derive(Clone)]
pub struct FileCompensationStack {
    store: FileStore,
    binding: WorkflowBinding,
}

impl FileCompensationStack {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            binding: WorkflowBinding::default(),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            binding: WorkflowBinding(Some(namespace.clone())),
        }
    }

    async fn update_ledger<T>(
        &self,
        run_id: &str,
        edit: impl FnOnce(&mut CompensationLedger) -> Result<T, String>,
    ) -> Result<T, String> {
        self.binding.run(run_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("compensation-stack", run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("compensation-stack", run_id);
        let mut ledger = self
            .store
            .read::<CompensationLedger>(&path)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        let result = edit(&mut ledger)?;
        self.store
            .write(&path, &ledger)
            .await
            .map_err(|error| error.to_string())?;
        Ok(result)
    }
}

#[async_trait]
impl CompensationStack for FileCompensationStack {
    fn validate_stack_context(
        &self,
        ctx: &parrot_orchestration_core::NodeContext,
    ) -> Result<(), String> {
        self.binding.context(ctx)
    }

    async fn verify_terminal(
        &self,
        scope: &CompensationScope,
        record: &CompensationRunRecord,
    ) -> Result<(), String> {
        self.terminal_failures(scope, record).await.map(drop)
    }
    async fn terminal_failures(
        &self,
        scope: &CompensationScope,
        record: &CompensationRunRecord,
    ) -> Result<Vec<parrot_workflow_core::compensation::CompensationFailure>, String> {
        self.binding.compensation(scope)?;
        self.store
            .read::<CompensationLedger>(&self.store.path("compensation-stack", &scope.run_id))
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing compensation ledger")?
            .terminal_failures(scope, record)
    }
    async fn claim(
        &self,
        scope: &CompensationScope,
        allow_start: bool,
    ) -> Result<CompensationProgress, String> {
        self.binding.compensation(scope)?;
        self.update_ledger(&scope.run_id, |ledger| ledger.claim(scope, allow_start))
            .await
    }

    async fn record(
        &self,
        expected: &CompensationClaim,
        receipt: CompensationReceipt,
    ) -> Result<(), String> {
        self.binding.compensation(&expected.scope)?;
        self.update_ledger(&expected.scope.run_id, |ledger| {
            ledger.record(expected, receipt)
        })
        .await
    }

    async fn push(&self, run_id: &str, entry: CompensationEntry) -> Result<(), String> {
        self.update_ledger(run_id, |ledger| {
            ledger.insert(run_id, CompensationRegistration { step: None, entry })
        })
        .await
    }
    async fn register(&self, key: ActivityKey, entry: CompensationEntry) -> Result<(), String> {
        self.binding.activity(&key)?;
        let run = key.run_id.clone();
        self.update_ledger(&run, |ledger| {
            ledger.insert(
                &run,
                CompensationRegistration {
                    step: Some(key),
                    entry,
                },
            )
        })
        .await
    }
    async fn registered(
        &self,
        key: &ActivityKey,
        entry: &CompensationEntry,
    ) -> Result<bool, String> {
        self.binding.activity(key)?;
        let path = self.store.path("compensation-stack", &key.run_id);
        let entries = self
            .store
            .read::<CompensationLedger>(&path)
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let mut matches = entries
            .entries()
            .iter()
            .filter(|r| r.step.as_ref() == Some(key));
        Ok(matches.next().is_some_and(|r| &r.entry == entry) && matches.next().is_none())
    }

    async fn pop(&self, run_id: &str) -> Result<Option<CompensationEntry>, String> {
        self.update_ledger(run_id, CompensationLedger::pop).await
    }

    async fn clear(&self, run_id: &str) -> Result<(), String> {
        self.binding.run(run_id)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("compensation-stack", run_id)
            .await
            .map_err(|e| e.to_string())?;
        let path = self.store.path("compensation-stack", run_id);
        if matches!(
            self.store
                .read::<CompensationLedger>(&path)
                .await
                .map_err(|e| e.to_string())?,
            Some(CompensationLedger::Running { .. })
        ) {
            return Err("compensation stack sealed".into());
        }
        self.store
            .remove(&path)
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Clone)]
pub struct FileSubflowStore {
    store: FileStore,
    binding: WorkflowBinding,
}

impl FileSubflowStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            store: FileStore::new(root),
            binding: WorkflowBinding::default(),
        }
    }

    pub fn new_scoped(root: impl Into<PathBuf>, namespace: &DurableNamespace) -> Self {
        Self {
            store: FileStore::scoped(root, namespace),
            binding: WorkflowBinding(Some(namespace.clone())),
        }
    }

    fn check_record(&self, id: &str, record: &SubflowRecord) -> Result<(), String> {
        record.validate_for(id)?;
        self.binding.run(&record.parent_run_id)
    }
}

#[async_trait]
impl SubflowStore for FileSubflowStore {
    fn validate_parent(&self, ctx: &parrot_orchestration_core::NodeContext) -> Result<(), String> {
        self.binding.context(ctx)
    }

    async fn claim_start(&self, record: SubflowRecord) -> Result<(SubflowRecord, bool), String> {
        record.validate_start()?;
        self.check_record(&record.child_run_id, &record)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("subflows", &record.child_run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("subflows", &record.child_run_id);
        if let Some(existing) = self
            .store
            .read::<SubflowRecord>(&path)
            .await
            .map_err(|error| error.to_string())?
        {
            self.check_record(&record.child_run_id, &existing)?;
            existing.check_binding(&record)?;
            return Ok((existing, false));
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(|error| error.to_string())?;
        Ok((record, true))
    }

    async fn update(&self, record: SubflowRecord) -> Result<(), String> {
        self.check_record(&record.child_run_id, &record)?;
        let _guard = self.store.lock.lock().await;
        self.store
            .ensure_root()
            .await
            .map_err(|error| error.to_string())?;
        let _file_guard = self
            .store
            .acquire_file_lock("subflows", &record.child_run_id)
            .await
            .map_err(|error| error.to_string())?;
        let path = self.store.path("subflows", &record.child_run_id);
        let existing = self
            .store
            .read::<SubflowRecord>(&path)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "subflow child run not admitted".to_owned())?;
        self.check_record(&record.child_run_id, &existing)?;
        existing.check_binding(&record)?;
        if matches!(
            existing.status,
            SubflowStatus::Completed | SubflowStatus::Failed | SubflowStatus::Cancelled
        ) {
            if existing == record {
                return Ok(());
            }
            return Err("terminal subflow state cannot change".into());
        }
        self.store
            .write(&path, &record)
            .await
            .map_err(|error| error.to_string())
    }

    async fn get(&self, child_run_id: &str) -> Result<Option<SubflowRecord>, String> {
        let record = self
            .store
            .read(&self.store.path("subflows", child_run_id))
            .await
            .map_err(|error| error.to_string())?;
        if let Some(saved) = &record {
            self.check_record(child_run_id, saved)?;
        }
        Ok(record)
    }
}

#[cfg(test)]
mod wait_contract;

#[cfg(test)]
mod subflow_contract {
    use super::*;
    use parrot_orchestration_core::{NodeContext, OrchestrationValue, ResourceCost, RunState};
    use parrot_workflow_core::{MemorySubflowStore, SubflowStatus};

    fn running() -> SubflowRecord {
        SubflowRecord {
            parent_run_id: "parent".into(),
            parent_node_id: "node".into(),
            parent_budget_version: 1,
            child_run_id: "child".into(),
            status: SubflowStatus::Running,
            result: None,
            error: None,
            usage: None,
            child_steps: None,
        }
    }

    async fn check_receipts(store: &dyn SubflowStore) {
        use SubflowStatus::*;
        let initial = running();
        store.claim_start(initial.clone()).await.unwrap();
        for (status, result, error, usage, child_steps) in [
            (Completed, None, None, None, None),
            (
                Completed,
                Some(OrchestrationValue::Null),
                Some("error"),
                None,
                None,
            ),
            (
                Completed,
                Some(OrchestrationValue::Null),
                None,
                None,
                Some(2),
            ),
            (Running, None, None, Some(ResourceCost::default()), None),
            (Failed, None, Some(" "), None, None),
            (
                Failed,
                None,
                Some("failed"),
                Some(ResourceCost::default()),
                Some(0),
            ),
            (Cancelled, None, Some("stopped"), None, Some(1)),
            (
                Cancelled,
                None,
                Some("stopped"),
                Some(ResourceCost {
                    bytes: 1,
                    ..Default::default()
                }),
                Some(0),
            ),
        ] {
            let invalid = SubflowRecord {
                status,
                result,
                error: error.map(str::to_owned),
                usage,
                child_steps,
                ..initial.clone()
            };
            assert!(store.update(invalid.clone()).await.is_err(), "{invalid:?}");
            assert_eq!(store.get("child").await.unwrap().as_ref(), Some(&initial));
        }
        let legacy = SubflowRecord {
            status: Completed,
            result: Some(OrchestrationValue::Null),
            usage: Some(ResourceCost::default()),
            ..initial.clone()
        };
        store.update(legacy.clone()).await.unwrap();
        assert_eq!(store.claim_start(initial).await.unwrap(), (legacy, false));
    }

    #[tokio::test]
    async fn memory_rejects_inconsistent_terminal_fields() {
        check_receipts(&MemorySubflowStore::default()).await;
    }

    #[tokio::test]
    async fn files_reject_inconsistent_terminal_fields() {
        let root = tempfile::tempdir().unwrap();
        check_receipts(&FileSubflowStore::new(root.path())).await;
    }

    #[tokio::test]
    async fn scoped_file_parent_must_match_on_every_axis() {
        let root = tempfile::tempdir().unwrap();
        let scope = DurableNamespace::new("app", "rt", "tenant", "parent");
        let store = FileSubflowStore::new_scoped(root.path(), &scope);
        let ctx = NodeContext {
            application_id: "app".into(),
            runtime_id: "rt".into(),
            tenant_id: "tenant".into(),
            run_id: "parent".into(),
            node_id: "node".into(),
            step_id: "step".into(),
            input: OrchestrationValue::Null,
            state: RunState::new(OrchestrationValue::Null),
            flow_version: 1,
            attempt: 1,
            trace: Default::default(),
            capabilities: Default::default(),
            metadata: Default::default(),
            budget: Default::default(),
            deadline_unix_ms: None,
        };
        store.validate_parent(&ctx).unwrap();
        for axis in 0..4 {
            let mut other = ctx.clone();
            [
                &mut other.application_id,
                &mut other.runtime_id,
                &mut other.tenant_id,
                &mut other.run_id,
            ][axis]
                .push('2');
            assert!(store.validate_parent(&other).is_err(), "axis {axis}");
        }
        let mut other = running();
        other.parent_run_id = "other".into();
        assert!(store.claim_start(other).await.is_err());
        assert!(store.claim_start(running()).await.unwrap().1);
    }

    #[tokio::test]
    async fn reopened_record_must_belong_to_the_requested_child() {
        let root = tempfile::tempdir().unwrap();
        let store = FileSubflowStore::new(root.path());
        store.claim_start(running()).await.unwrap();
        let path = store.store.path("subflows", "child");
        let mut wrong = running();
        wrong.child_run_id = "other".into();
        store.store.write(&path, &wrong).await.unwrap();
        let reopened = FileSubflowStore::new(root.path());
        assert!(reopened.get("child").await.is_err());
        assert!(reopened.claim_start(running()).await.is_err());
        assert!(reopened.update(running()).await.is_err());
    }
}
