//! Workflow-specific contracts layered on the generic graph engine.

pub mod activity;
pub mod compensation;
pub mod human_task;
pub mod payment;
use compensation::{
    CompensationClaim, CompensationLedger, CompensationProgress, CompensationReceipt,
    CompensationScope,
};

use human_task::StoredHumanTask;
use parrot_orchestration_core::{FlowDefinition, NodeSpec, OrchestrationValue, SchemaRegistry};
use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;

#[cfg(test)]
extern crate tokio_orchestration as tokio;

pub const ACTIVITY: &str = "workflow.activity";
pub const TIMER: &str = "workflow.timer";
pub const WAIT_EVENT: &str = "workflow.wait_event";
pub const HUMAN_TASK: &str = "workflow.human_task";
pub const SUBFLOW: &str = "workflow.subflow";
pub const COMPENSATE_STACK: &str = "workflow.compensate_stack";
pub const COMPENSATION: &str = "workflow.compensation";

/// An external event is durable input to a waiting workflow. `event_id` is
/// the idempotency key and the tenant/type/correlation tuple is the matching
/// index used by a wait node.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExternalEvent {
    pub event_id: String,
    pub tenant_id: String,
    pub event_type: String,
    pub correlation_key: String,
    pub payload: OrchestrationValue,
    pub occurred_unix_ms: u64,
    pub source: String,
}

/// A durable reservation for an external event. The event remains recoverable
/// until the consumer acknowledges the claim. Durable stores assign a fresh
/// `claim_id` per reservation. Persist the receipt, never derive it from the
/// event id or reuse it after release or expiry.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExternalEventClaim {
    pub claim_id: String,
    pub event: ExternalEvent,
    pub expires_unix_ms: u64,
}

#[async_trait]
pub trait ExternalEventInbox: Send + Sync {
    async fn publish(&self, event: ExternalEvent) -> Result<(), String>;
    async fn take(
        &self,
        tenant_id: &str,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEvent>, String>;

    /// Atomically reserve a matching event. Legacy implementations inherit a
    /// compatibility implementation backed by `take`, while durable stores
    /// should persist the claim until `ack` or `nack`.
    async fn claim(
        &self,
        tenant_id: &str,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        Ok(self
            .take(tenant_id, event_type, correlation_key)
            .await?
            .map(|event| ExternalEventClaim {
                claim_id: format!("{}:{}", event.tenant_id, event.event_id),
                event,
                expires_unix_ms: u64::MAX,
            }))
    }

    /// Claim for a specific workflow step. Backends sharing a checkpoint
    /// domain can bind the delivery to this attempt before returning it.
    async fn claim_for_step(
        &self,
        ctx: &parrot_orchestration_core::NodeContext,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        self.claim(&ctx.tenant_id, event_type, correlation_key)
            .await
    }

    /// A non-secret identity for the checkpoint's input acceptance event.
    fn receipt_id(&self, _claim: &ExternalEventClaim) -> Option<String> {
        None
    }

    /// Confirm a durable claim. The default is a no-op for legacy stores.
    async fn ack(&self, _claim: &ExternalEventClaim) -> Result<(), String> {
        Ok(())
    }

    /// Return a claim to the inbox after a failed or cancelled node attempt.
    /// Legacy stores republish the event, preserving at-least-once delivery.
    async fn nack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        self.publish(claim.event.clone()).await
    }
}

/// A deterministic in-memory inbox used by tests and embedded deployments.
/// Events remain pending until a matching wait claims them, and duplicate
/// event ids are idempotent.
#[derive(Clone, Default)]
pub struct MemoryExternalEventInbox {
    state: Arc<tokio_orchestration::sync::Mutex<InboxState>>,
}

#[derive(Default)]
struct InboxState {
    ready: Vec<ExternalEvent>,
    claimed: BTreeMap<String, ExternalEventClaim>,
    consumed: BTreeMap<(String, String), ExternalEventClaim>,
}

impl ExternalEvent {
    fn key(&self) -> (String, String) {
        (self.tenant_id.clone(), self.event_id.clone())
    }
}

impl InboxState {
    fn reserve(
        &mut self,
        tenant: &str,
        kind: &str,
        key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let Some(position) = self.ready.iter().position(|event| {
            event.tenant_id == tenant && event.event_type == kind && event.correlation_key == key
        }) else {
            return Ok(None);
        };
        let id = NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| "event claim id exhausted")?;
        Ok(Some(ExternalEventClaim {
            claim_id: format!("memory:{id}"),
            event: self.ready.remove(position),
            expires_unix_ms: u64::MAX,
        }))
    }
}

#[async_trait]
impl ExternalEventInbox for MemoryExternalEventInbox {
    async fn publish(&self, event: ExternalEvent) -> Result<(), String> {
        let mut state = self.state.lock().await;
        if let Some(existing) = state
            .consumed
            .get(&event.key())
            .map(|claim| &claim.event)
            .or_else(|| {
                state
                    .ready
                    .iter()
                    .chain(state.claimed.values().map(|c| &c.event))
                    .find(|existing| {
                        existing.tenant_id == event.tenant_id && existing.event_id == event.event_id
                    })
            })
        {
            if existing != &event {
                return Err("external event id already has a different payload".into());
            }
            return Ok(());
        }
        state.ready.push(event);
        Ok(())
    }

    async fn take(
        &self,
        tenant_id: &str,
        event_type: &str,
        correlation_key: &str,
    ) -> Result<Option<ExternalEvent>, String> {
        let mut state = self.state.lock().await;
        let Some(claim) = state.reserve(tenant_id, event_type, correlation_key)? else {
            return Ok(None);
        };
        let event = claim.event.clone();
        state.consumed.insert(event.key(), claim);
        Ok(Some(event))
    }

    async fn claim(
        &self,
        tenant: &str,
        kind: &str,
        key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        let mut state = self.state.lock().await;
        let Some(claim) = state.reserve(tenant, kind, key)? else {
            return Ok(None);
        };
        state.claimed.insert(claim.claim_id.clone(), claim.clone());
        Ok(Some(claim))
    }

    async fn ack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let mut state = self.state.lock().await;
        let key = claim.event.key();
        if state.consumed.get(&key) == Some(claim) {
            return Ok(());
        }
        if state.claimed.get(&claim.claim_id) != Some(claim) {
            return Err("stale or mismatched event claim".into());
        }
        state.claimed.remove(&claim.claim_id);
        state.consumed.insert(key, claim.clone());
        Ok(())
    }

    async fn nack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let mut state = self.state.lock().await;
        if state.claimed.get(&claim.claim_id) != Some(claim) {
            return Err("stale or mismatched event claim".into());
        }
        state.claimed.remove(&claim.claim_id);
        state.ready.push(claim.event.clone());
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum HumanTaskStatus {
    Created,
    Assigned,
    InProgress,
    Approved,
    Rejected,
    Expired,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct HumanTaskRecord {
    pub task_id: String,
    pub run_id: String,
    pub tenant_id: String,
    pub assignee: String,
    pub candidate_groups: Vec<String>,
    pub title: String,
    pub input: OrchestrationValue,
    pub status: HumanTaskStatus,
    pub due_unix_ms: Option<u64>,
    pub version: u64,
    #[serde(default)]
    pub result: Option<OrchestrationValue>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum HumanTaskDecision {
    Approve { output: OrchestrationValue },
    Reject { output: OrchestrationValue },
    Cancel,
}

impl HumanTaskRecord {
    /// Apply a local decision while holding the store's write lock. Durable
    /// stores must also enforce the deadline when publishing the result.
    pub fn apply_decision(
        &mut self,
        tenant_id: &str,
        actor: &str,
        expected_version: u64,
        decision: HumanTaskDecision,
        now_unix_ms: u64,
    ) -> Result<(), String> {
        if self.tenant_id != tenant_id || tenant_id.trim().is_empty() {
            return Err("human task tenant mismatch".into());
        }
        if self.version != expected_version {
            return Err("human task version conflict".into());
        }
        if actor.trim().is_empty()
            || (actor != self.assignee && !self.candidate_groups.iter().any(|group| group == actor))
        {
            return Err("human task actor is not authorized".into());
        }
        if !matches!(
            self.status,
            HumanTaskStatus::Created | HumanTaskStatus::Assigned | HumanTaskStatus::InProgress
        ) || self.result.is_some()
        {
            return Err("human task is already terminal or has a result".into());
        }
        if self.due_unix_ms.is_some_and(|due| now_unix_ms >= due) {
            return Err("approval expired".into());
        }
        let version = self
            .version
            .checked_add(1)
            .ok_or("approval version overflow")?;
        (self.status, self.result) = match decision {
            HumanTaskDecision::Approve { output } => (HumanTaskStatus::Approved, Some(output)),
            HumanTaskDecision::Reject { output } => (HumanTaskStatus::Rejected, Some(output)),
            HumanTaskDecision::Cancel => (HumanTaskStatus::Cancelled, None),
        };
        self.version = version;
        Ok(())
    }
}

#[async_trait]
pub trait HumanTaskStore: Send + Sync {
    /// A task decision alone does not authorize cancelling the enclosing run.
    async fn run_cancelled(&self, _task_id: &str) -> Result<bool, String> {
        Ok(false)
    }

    /// A recovery probe must not create a missing task.
    async fn read_task(
        &self,
        task: &HumanTaskRecord,
        _context: &parrot_orchestration_core::NodeContext,
        _output: &parrot_orchestration_core::SchemaDescriptor,
    ) -> Result<Option<HumanTaskRecord>, String> {
        self.get(&task.task_id).await
    }
    /// Bind workflow identity and output validation at first admission.
    /// Existing adapters still validate the result in HumanTaskNode.
    async fn open_task(
        &self,
        task: HumanTaskRecord,
        _context: &parrot_orchestration_core::NodeContext,
        _output: &parrot_orchestration_core::SchemaDescriptor,
    ) -> Result<HumanTaskRecord, String> {
        match self.get(&task.task_id).await? {
            Some(existing) => Ok(existing),
            None => self.create(task).await,
        }
    }
    async fn create(&self, task: HumanTaskRecord) -> Result<HumanTaskRecord, String>;
    async fn get(&self, task_id: &str) -> Result<Option<HumanTaskRecord>, String>;
    async fn complete(
        &self,
        task_id: &str,
        tenant_id: &str,
        actor: &str,
        expected_version: u64,
        decision: HumanTaskDecision,
    ) -> Result<HumanTaskRecord, String>;
}

#[derive(Clone, Default)]
pub struct MemoryHumanTaskStore {
    tasks: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, StoredHumanTask>>>,
    schemas: Arc<SchemaRegistry>,
}

impl MemoryHumanTaskStore {
    pub fn with_schemas(mut self, schemas: Arc<SchemaRegistry>) -> Self {
        self.schemas = schemas;
        self
    }

    async fn admit(&self, incoming: StoredHumanTask) -> Result<HumanTaskRecord, String> {
        let mut tasks = self.tasks.write().await;
        let id = incoming.record().task_id.clone();
        if let Some(existing) = tasks.get(&id) {
            return existing.reopen(&incoming, &self.schemas);
        }
        let result = incoming.record().clone();
        tasks.insert(id, incoming);
        Ok(result)
    }
}

#[async_trait]
impl HumanTaskStore for MemoryHumanTaskStore {
    async fn open_task(
        &self,
        task: HumanTaskRecord,
        ctx: &parrot_orchestration_core::NodeContext,
        output: &parrot_orchestration_core::SchemaDescriptor,
    ) -> Result<HumanTaskRecord, String> {
        self.admit(StoredHumanTask::workflow(task, ctx, output, &self.schemas)?)
            .await
    }

    async fn read_task(
        &self,
        task: &HumanTaskRecord,
        ctx: &parrot_orchestration_core::NodeContext,
        output: &parrot_orchestration_core::SchemaDescriptor,
    ) -> Result<Option<HumanTaskRecord>, String> {
        let expected = StoredHumanTask::workflow(task.clone(), ctx, output, &self.schemas)?;
        self.tasks
            .read()
            .await
            .get(&task.task_id)
            .map(|stored| stored.reopen(&expected, &self.schemas))
            .transpose()
    }

    async fn create(&self, task: HumanTaskRecord) -> Result<HumanTaskRecord, String> {
        self.admit(StoredHumanTask::Direct(task)).await
    }

    async fn get(&self, task_id: &str) -> Result<Option<HumanTaskRecord>, String> {
        Ok(self
            .tasks
            .read()
            .await
            .get(task_id)
            .map(|t| t.record().clone()))
    }

    async fn complete(
        &self,
        task_id: &str,
        tenant_id: &str,
        actor: &str,
        expected_version: u64,
        decision: HumanTaskDecision,
    ) -> Result<HumanTaskRecord, String> {
        let mut tasks = self.tasks.write().await;
        let task = tasks
            .get_mut(task_id)
            .ok_or_else(|| "human task not found".to_owned())?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| "invalid approval clock")?
            .as_millis() as u64;
        task.complete(
            tenant_id,
            actor,
            expected_version,
            decision,
            now,
            &self.schemas,
        )?;
        Ok(task.record().clone())
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CompensationEntry {
    pub source_activity_id: String,
    pub compensation_node_id: String,
    pub input: OrchestrationValue,
    pub completed_sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SubflowStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SubflowRecord {
    /// Includes nested children. Legacy completions keep their full reservation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_steps: Option<u32>,
    /// Charged together with the terminal output. Legacy records lack a receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<parrot_orchestration_core::ResourceCost>,
    pub parent_run_id: String,
    pub parent_node_id: String,
    pub child_run_id: String,
    #[serde(default)]
    pub parent_budget_version: u64,
    pub status: SubflowStatus,
    pub error: Option<String>,
    #[serde(default)]
    pub result: Option<OrchestrationValue>,
}

impl SubflowRecord {
    /// Check both the lookup key and the fields required by the recorded state.
    /// Older completions can carry usage without a child step count.
    pub fn validate_for(&self, child_run_id: &str) -> Result<(), String> {
        use SubflowStatus::*;
        if child_run_id != self.child_run_id
            || child_run_id.trim().is_empty()
            || self.parent_run_id.trim().is_empty()
            || self.parent_node_id.trim().is_empty()
        {
            return Err("invalid subflow identity".into());
        }
        let valid = match self.status {
            Running => {
                self.result.is_none()
                    && self.error.is_none()
                    && self.usage.is_none()
                    && self.child_steps.is_none()
            }
            Completed => {
                self.result.is_some()
                    && self.error.is_none()
                    && (self.child_steps.is_none() || self.usage.is_some())
            }
            Failed | Cancelled => {
                self.result.is_none()
                    && self.error.as_ref().is_some_and(|s| !s.trim().is_empty())
                    && self.usage.is_some() == self.child_steps.is_some()
                    && (self.child_steps != Some(0)
                        || (self.status == Cancelled
                            && self.usage
                                == Some(parrot_orchestration_core::ResourceCost::default())))
            }
        };
        if !valid {
            return Err("invalid subflow state or metering".into());
        }
        Ok(())
    }

    pub fn validate_start(&self) -> Result<(), String> {
        self.validate_for(&self.child_run_id)?;
        if self.status != SubflowStatus::Running {
            return Err("invalid initial subflow state".into());
        }
        Ok(())
    }

    /// A child remains bound to its original parent budget revision.
    pub fn check_binding(&self, other: &Self) -> Result<(), String> {
        if self.child_run_id != other.child_run_id
            || self.parent_run_id != other.parent_run_id
            || self.parent_node_id != other.parent_node_id
            || self.parent_budget_version != other.parent_budget_version
        {
            return Err("subflow parent identity conflict".into());
        }
        Ok(())
    }
}

/// A completion command is the durable hand-off from a child run to its
/// parent relationship record. It is deliberately idempotent by child run id.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SubflowCompletionCommand {
    Completed {
        child_run_id: String,
        result: OrchestrationValue,
    },
    Failed {
        child_run_id: String,
        error: String,
    },
    Cancelled {
        child_run_id: String,
        reason: String,
    },
}

/// Persisted together with the parent relationship before a worker may start.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SubflowStart {
    pub parent: parrot_orchestration_core::NodeContext,
    pub flow: FlowDefinition,
    pub input: OrchestrationValue,
}

impl SubflowStart {
    pub fn budget(&self) -> parrot_orchestration_core::BudgetSnapshot {
        let mut budget = self.parent.budget.clone();
        budget.release_concurrency();
        budget.max_steps = budget.steps_remaining().min(self.flow.policies.max_steps);
        budget.consumed_steps = 0;
        budget.max_wall_time_ms = budget
            .max_wall_time_ms
            .saturating_sub(budget.consumed_wall_time_ms)
            .min(self.flow.policies.max_wall_time_ms);
        budget.consumed_wall_time_ms = 0;
        budget
    }
}

#[async_trait]
pub trait SubflowStore: Send + Sync {
    async fn schedule(
        &self,
        _record: SubflowRecord,
        _start: SubflowStart,
    ) -> Result<SubflowRecord, String> {
        Err("store does not support independently scheduled subflows".into())
    }
    /// A shared adapter must verify its namespace before reading a child.
    fn validate_parent(
        &self,
        _parent: &parrot_orchestration_core::NodeContext,
    ) -> Result<(), String> {
        Ok(())
    }
    /// Only the creator may start the child. Existing records are replayed or reconciled.
    async fn claim_start(&self, record: SubflowRecord) -> Result<(SubflowRecord, bool), String>;
    async fn admit(&self, record: SubflowRecord) -> Result<SubflowRecord, String> {
        self.claim_start(record).await.map(|(record, _)| record)
    }
    async fn update(&self, record: SubflowRecord) -> Result<(), String>;
    async fn get(&self, child_run_id: &str) -> Result<Option<SubflowRecord>, String>;

    /// Apply a child completion exactly once. Durable implementations should
    /// persist this command before publishing a parent wake-up event.
    async fn apply_completion(&self, command: SubflowCompletionCommand) -> Result<(), String> {
        let (child_run_id, status, result, error) = match command {
            SubflowCompletionCommand::Completed {
                child_run_id,
                result,
            } => (child_run_id, SubflowStatus::Completed, Some(result), None),
            SubflowCompletionCommand::Failed {
                child_run_id,
                error,
            } => (child_run_id, SubflowStatus::Failed, None, Some(error)),
            SubflowCompletionCommand::Cancelled {
                child_run_id,
                reason,
            } => (child_run_id, SubflowStatus::Cancelled, None, Some(reason)),
        };
        let mut record = self
            .get(&child_run_id)
            .await?
            .ok_or_else(|| "subflow child run not admitted".to_owned())?;
        record.validate_for(&child_run_id)?;
        if record.status != SubflowStatus::Running {
            if record.status == status && record.result == result && record.error == error {
                return Ok(());
            }
            return Err("conflicting terminal subflow command".into());
        }
        record.status = status;
        record.result = result;
        record.error = error;
        record.validate_for(&child_run_id)?;
        self.update(record).await
    }
}

#[derive(Clone, Default)]
pub struct MemorySubflowStore {
    records: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, SubflowRecord>>>,
}

#[async_trait]
impl SubflowStore for MemorySubflowStore {
    async fn claim_start(&self, record: SubflowRecord) -> Result<(SubflowRecord, bool), String> {
        record.validate_start()?;
        let mut records = self.records.write().await;
        if let Some(existing) = records.get(&record.child_run_id) {
            existing.check_binding(&record)?;
            return Ok((existing.clone(), false));
        }
        records.insert(record.child_run_id.clone(), record.clone());
        Ok((record, true))
    }

    async fn update(&self, record: SubflowRecord) -> Result<(), String> {
        record.validate_for(&record.child_run_id)?;
        let mut records = self.records.write().await;
        let existing = records
            .get_mut(&record.child_run_id)
            .ok_or_else(|| "subflow child run not admitted".to_owned())?;
        existing.check_binding(&record)?;
        if matches!(
            existing.status,
            SubflowStatus::Completed | SubflowStatus::Failed | SubflowStatus::Cancelled
        ) {
            if *existing == record {
                return Ok(());
            }
            return Err("terminal subflow state cannot change".into());
        }
        *existing = record;
        Ok(())
    }

    async fn get(&self, child_run_id: &str) -> Result<Option<SubflowRecord>, String> {
        Ok(self.records.read().await.get(child_run_id).cloned())
    }
}

/// Old stack entries remain readable, but carry no proof for a specific step.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CompensationRegistration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<activity::ActivityKey>,
    #[serde(flatten)]
    pub entry: CompensationEntry,
}

impl CompensationRegistration {
    pub fn insert(self, run: &str, entries: &mut Vec<Self>) -> Result<(), String> {
        if let Some(key) = &self.step {
            if key.run_id != run || key.activity_id != self.entry.source_activity_id {
                return Err("invalid compensation scope".into());
            }
            if let Some(old) = entries.iter().find(|old| old.step == self.step) {
                return if old == &self {
                    Ok(())
                } else {
                    Err("compensation registration conflict".into())
                };
            }
        }
        entries.push(self);
        Ok(())
    }
}

#[async_trait]
pub trait CompensationStack: Send + Sync {
    /// Check the caller before any projection access or dispatch.
    /// An unbound stack requires isolation by its host.
    fn validate_stack_context(
        &self,
        _ctx: &parrot_orchestration_core::NodeContext,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Use the same run-scoped backend for the projection when available.
    fn state_store(&self) -> Option<Arc<dyn CompensationStateStore>> {
        None
    }

    async fn verify_terminal(
        &self,
        _scope: &CompensationScope,
        _record: &CompensationRunRecord,
    ) -> Result<(), String> {
        Err("compensation stack cannot verify terminal record".into())
    }

    /// Validate the terminal projection and recover failure identities without
    /// claiming more work. Legacy stacks only have the projected reasons.
    async fn terminal_failures(
        &self,
        scope: &CompensationScope,
        record: &CompensationRunRecord,
    ) -> Result<Vec<compensation::CompensationFailure>, String> {
        self.verify_terminal(scope, record).await?;
        Ok(record.legacy_failures())
    }
    /// Atomically seal the stack and authorize one new dispatch or return
    /// the existing claim for read-only reconciliation.
    async fn claim(
        &self,
        _scope: &CompensationScope,
        _allow_start: bool,
    ) -> Result<CompensationProgress, String> {
        Err("compensation stack does not support atomic claims".into())
    }
    async fn record(
        &self,
        _expected: &CompensationClaim,
        _receipt: CompensationReceipt,
    ) -> Result<(), String> {
        Err("compensation stack does not support atomic receipts".into())
    }
    async fn push(&self, run_id: &str, entry: CompensationEntry) -> Result<(), String>;
    async fn register(
        &self,
        key: activity::ActivityKey,
        entry: CompensationEntry,
    ) -> Result<(), String> {
        self.push(&key.run_id, entry).await
    }
    /// Legacy stacks cannot prove registration after a lost acknowledgement.
    async fn registered(
        &self,
        _key: &activity::ActivityKey,
        _entry: &CompensationEntry,
    ) -> Result<bool, String> {
        Ok(false)
    }
    async fn pop(&self, run_id: &str) -> Result<Option<CompensationEntry>, String>;
    async fn clear(&self, run_id: &str) -> Result<(), String>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CompensationRunStatus {
    Pending,
    Running,
    Completed,
    Failed,
    ManualIntervention,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CompensationRunRecord {
    pub run_id: String,
    pub status: CompensationRunStatus,
    pub original_error: Option<String>,
    pub attempted: u32,
    pub failures: Vec<String>,
    pub updated_unix_ms: u64,
}

impl CompensationRunRecord {
    /// Check a proposed projection while holding the store's write lock.
    /// An identical terminal retry keeps the original receipt and timestamp.
    pub fn should_write(&self, previous: Option<&Self>) -> Result<bool, String> {
        use CompensationRunStatus::*;
        let failures = self.failures.len();
        let attempts = self.attempted as usize;
        let valid = match self.status {
            Pending => attempts == 0 && failures == 0,
            Running => failures < attempts,
            Completed => failures == 0,
            Failed | ManualIntervention => failures > 0 && failures <= attempts,
        };
        if self.run_id.trim().is_empty() || !valid {
            return Err("invalid compensation projection".into());
        }
        let Some(old) = previous else {
            return Ok(true);
        };
        // Running counts the current claim before its receipt is known.
        let confirmed = |r: &Self| r.attempted.saturating_sub(u32::from(r.status == Running));
        let new_receipts = confirmed(self).saturating_sub(confirmed(old));
        if old.run_id != self.run_id
            || old.original_error != self.original_error
            || old.attempted > self.attempted
            || !self.failures.starts_with(&old.failures)
            || (old.status == Running && self.status == Pending)
            || failures.saturating_sub(old.failures.len()) > new_receipts as usize
        {
            return Err("compensation projection regression".into());
        }
        if matches!(old.status, Completed | Failed | ManualIntervention) {
            if old.status != self.status
                || old.attempted != self.attempted
                || old.failures != self.failures
            {
                return Err("compensation projection is terminal".into());
            }
            return Ok(false);
        }
        Ok(true)
    }

    fn legacy_failures(&self) -> Vec<compensation::CompensationFailure> {
        self.failures
            .iter()
            .map(|reason| compensation::CompensationFailure {
                compensation_node_id: "persisted".into(),
                reason: reason.clone(),
            })
            .collect()
    }
}

#[async_trait]
pub trait CompensationStateStore: Send + Sync {
    /// Check the caller before using a run-only key. Override for shared stores.
    fn validate_state_context(
        &self,
        _ctx: &parrot_orchestration_core::NodeContext,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn get(&self, run_id: &str) -> Result<Option<CompensationRunRecord>, String>;
    async fn save(&self, record: CompensationRunRecord) -> Result<(), String>;
}

#[derive(Clone, Default)]
pub struct MemoryCompensationStateStore {
    records: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, CompensationRunRecord>>>,
}

#[async_trait]
impl CompensationStateStore for MemoryCompensationStateStore {
    async fn get(&self, run_id: &str) -> Result<Option<CompensationRunRecord>, String> {
        Ok(self.records.read().await.get(run_id).cloned())
    }

    async fn save(&self, record: CompensationRunRecord) -> Result<(), String> {
        let mut records = self.records.write().await;
        if record.should_write(records.get(&record.run_id))? {
            records.insert(record.run_id.clone(), record);
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct MemoryCompensationStack {
    entries: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, CompensationLedger>>>,
}

#[async_trait]
impl CompensationStack for MemoryCompensationStack {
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
    ) -> Result<Vec<compensation::CompensationFailure>, String> {
        self.entries
            .read()
            .await
            .get(&scope.run_id)
            .ok_or("missing compensation ledger")?
            .terminal_failures(scope, record)
    }
    async fn claim(
        &self,
        scope: &CompensationScope,
        allow_start: bool,
    ) -> Result<CompensationProgress, String> {
        self.entries
            .write()
            .await
            .entry(scope.run_id.clone())
            .or_default()
            .claim(scope, allow_start)
    }

    async fn record(
        &self,
        expected: &CompensationClaim,
        receipt: CompensationReceipt,
    ) -> Result<(), String> {
        self.entries
            .write()
            .await
            .get_mut(&expected.scope.run_id)
            .ok_or("missing compensation stack")?
            .record(expected, receipt)
    }
    async fn push(&self, run_id: &str, entry: CompensationEntry) -> Result<(), String> {
        self.entries
            .write()
            .await
            .entry(run_id.to_owned())
            .or_default()
            .insert(run_id, CompensationRegistration { step: None, entry })
    }

    async fn register(
        &self,
        key: activity::ActivityKey,
        entry: CompensationEntry,
    ) -> Result<(), String> {
        let run = key.run_id.clone();
        let mut stacks = self.entries.write().await;
        stacks.entry(run.clone()).or_default().insert(
            &run,
            CompensationRegistration {
                step: Some(key),
                entry,
            },
        )
    }

    async fn registered(
        &self,
        key: &activity::ActivityKey,
        entry: &CompensationEntry,
    ) -> Result<bool, String> {
        Ok(self
            .entries
            .read()
            .await
            .get(&key.run_id)
            .is_some_and(|entries| {
                entries
                    .entries()
                    .iter()
                    .any(|r| r.step.as_ref() == Some(key) && &r.entry == entry)
            }))
    }

    async fn pop(&self, run_id: &str) -> Result<Option<CompensationEntry>, String> {
        self.entries
            .write()
            .await
            .get_mut(run_id)
            .map_or(Ok(None), CompensationLedger::pop)
    }

    async fn clear(&self, run_id: &str) -> Result<(), String> {
        let mut stacks = self.entries.write().await;
        if matches!(stacks.get(run_id), Some(CompensationLedger::Running { .. })) {
            return Err("compensation stack sealed".into());
        }
        stacks.remove(run_id);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ActivitySpec {
    pub id: String,
    pub name: String,
    pub input: OrchestrationValue,
    pub retry_policy: RetryPolicy,
    pub compensation: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub backoff_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            backoff_ms: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TimerSpec {
    pub id: String,
    pub duration_ms: u64,
}

/// Stable operation id for scheduling, interrupted attempts and cancellation.
/// Existing hand-authored timer nodes keep their original public key.
pub fn timer_operation_id(
    node: &NodeSpec,
    ctx: &parrot_orchestration_core::NodeContext,
) -> Result<String, String> {
    use std::fmt::Write;
    let scope = match &node.config {
        OrchestrationValue::Map(config) => config.get("timer_scope"),
        _ => None,
    };
    match scope {
        None => return Ok(format!("{}:timer:{}", ctx.run_id, node.id)),
        Some(OrchestrationValue::Text(mode)) if mode == "step" => {}
        _ => return Err("invalid workflow timer scope".into()),
    }
    if ctx.node_id != node.id || ctx.step_id.trim().is_empty() || ctx.run_id.trim().is_empty() {
        return Err("invalid workflow timer context".into());
    }
    let identity = OrchestrationValue::List(vec![
        OrchestrationValue::text("parrot.workflow.timer.v1"),
        OrchestrationValue::text(&ctx.application_id),
        OrchestrationValue::text(&ctx.runtime_id),
        OrchestrationValue::text(&ctx.tenant_id),
        OrchestrationValue::text(ctx.flow_version.to_string()),
        OrchestrationValue::text(&ctx.run_id),
        OrchestrationValue::text(&node.id),
        OrchestrationValue::text(&ctx.step_id),
    ]);
    let digest = identity
        .validated_digest(Default::default())
        .map_err(|e| e.to_string())?;
    let mut id = String::from("timer-v1-");
    for byte in digest {
        write!(id, "{byte:02x}").expect("writing to a string");
    }
    Ok(id)
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WaitEventSpec {
    pub id: String,
    pub event_type: String,
    pub correlation_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HumanTaskSpec {
    /// Logical node id. Use the wait handle key to complete a specific visit.
    pub id: String,
    pub assignee: String,
    pub title: String,
}

/// A declared child workflow relationship. Lowering keeps the target identity
/// in the node config so a runtime resolver can select the exact version.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SubflowSpec {
    pub id: String,
    pub workflow_id: String,
    pub workflow_version: u64,
    #[serde(default)]
    pub input: Option<OrchestrationValue>,
}

/// The graph edge is the persisted policy, including for previously serialized
/// definitions which have no failure edge and continue to stop on failure.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SubflowFailurePolicy {
    #[default]
    Fail,
    Route {
        node_id: String,
    },
    Compensate {
        policy: compensation::CompensationFailurePolicy,
    },
    Retry {
        max_attempts: u32,
        backoff_ms: u64,
        safety: SubflowRetrySafety,
    },
}

/// A new child run has a new run id. A write must be deduplicated by a
/// business key shared by every attempt, never by the child run id.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SubflowRetrySafety {
    ReadOnly,
    Idempotent { business_key: String },
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorkflowDefinition {
    pub id: String,
    pub version: u64,
    pub flow: FlowDefinition,
    pub activities: Vec<ActivitySpec>,
    pub timers: Vec<TimerSpec>,
    pub wait_events: Vec<WaitEventSpec>,
    pub human_tasks: Vec<HumanTaskSpec>,
    #[serde(default)]
    pub subflows: Vec<SubflowSpec>,
    pub compensation: BTreeMap<String, String>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkflowError {
    #[error("workflow id must not be empty")]
    EmptyId,
    #[error("workflow version must be non-zero")]
    ZeroVersion,
    #[error("duplicate workflow resource id {0}")]
    DuplicateResource(String),
    #[error("workflow resource id must not be empty")]
    EmptyResource,
    #[error("workflow {kind} resource {id} field {field} must not be empty")]
    InvalidResourceField {
        kind: String,
        id: String,
        field: String,
    },
    #[error("timer {id} duration_ms exceeds signed integer range")]
    InvalidTimerDuration { id: String },
    #[error("activity {id} requires positive attempts and a representable backoff interval")]
    InvalidRetryPolicy { id: String },
    #[error("workflow graph error: {0}")]
    Graph(String),
    #[error("workflow version {workflow} does not match graph version {graph}")]
    VersionMismatch { workflow: u64, graph: u64 },
    #[error("subflow {id} must reference a non-empty workflow id and non-zero version")]
    InvalidSubflow { id: String },
    #[error("compensation source {activity_id} is not an Activity node")]
    InvalidCompensationSource { activity_id: String },
    #[error("compensation mapping for {activity_id} conflicts with node configuration")]
    CompensationConflict { activity_id: String },
}

impl WorkflowDefinition {
    pub fn validate(&self) -> Result<(), WorkflowError> {
        // Edges may refer to nodes supplied by workflow declarations.
        self.lower().map(|_| ())
    }

    fn validate_resources(&self) -> Result<(), WorkflowError> {
        if self.id.trim().is_empty() {
            return Err(WorkflowError::EmptyId);
        }
        if self.version == 0 {
            return Err(WorkflowError::ZeroVersion);
        }
        if self.flow.version != self.version {
            return Err(WorkflowError::VersionMismatch {
                workflow: self.version,
                graph: self.flow.version,
            });
        }
        let mut ids = std::collections::BTreeSet::new();
        for id in self
            .activities
            .iter()
            .map(|v| &v.id)
            .chain(self.timers.iter().map(|v| &v.id))
            .chain(self.wait_events.iter().map(|v| &v.id))
            .chain(self.human_tasks.iter().map(|v| &v.id))
            .chain(self.subflows.iter().map(|v| &v.id))
        {
            if id.trim().is_empty() {
                return Err(WorkflowError::EmptyResource);
            }
            if !ids.insert(id) {
                return Err(WorkflowError::DuplicateResource(id.clone()));
            }
        }
        if self
            .subflows
            .iter()
            .any(|subflow| subflow.workflow_id.trim().is_empty() || subflow.workflow_version == 0)
        {
            let id = self
                .subflows
                .iter()
                .find(|subflow| {
                    subflow.workflow_id.trim().is_empty() || subflow.workflow_version == 0
                })
                .map(|subflow| subflow.id.clone())
                .unwrap_or_default();
            return Err(WorkflowError::InvalidSubflow { id });
        }
        if self
            .compensation
            .iter()
            .any(|(source, target)| source.trim().is_empty() || target.trim().is_empty())
        {
            return Err(WorkflowError::EmptyResource);
        }
        for activity in &self.activities {
            if activity.name.trim().is_empty() {
                return Err(WorkflowError::InvalidResourceField {
                    kind: "activity".into(),
                    id: activity.id.clone(),
                    field: "name".into(),
                });
            }
            if activity.retry_policy.max_attempts == 0
                || activity.retry_policy.backoff_ms > i64::MAX as u64
            {
                return Err(WorkflowError::InvalidRetryPolicy {
                    id: activity.id.clone(),
                });
            }
        }
        for timer in &self.timers {
            if timer.duration_ms > i64::MAX as u64 {
                return Err(WorkflowError::InvalidTimerDuration {
                    id: timer.id.clone(),
                });
            }
        }
        for wait in &self.wait_events {
            if wait.event_type.trim().is_empty() {
                return Err(WorkflowError::InvalidResourceField {
                    kind: "wait_event".into(),
                    id: wait.id.clone(),
                    field: "event_type".into(),
                });
            }
            if wait.correlation_key.trim().is_empty() {
                return Err(WorkflowError::InvalidResourceField {
                    kind: "wait_event".into(),
                    id: wait.id.clone(),
                    field: "correlation_key".into(),
                });
            }
        }
        for task in &self.human_tasks {
            if task.assignee.trim().is_empty() {
                return Err(WorkflowError::InvalidResourceField {
                    kind: "human_task".into(),
                    id: task.id.clone(),
                    field: "assignee".into(),
                });
            }
            if task.title.trim().is_empty() {
                return Err(WorkflowError::InvalidResourceField {
                    kind: "human_task".into(),
                    id: task.id.clone(),
                    field: "title".into(),
                });
            }
        }
        Ok(())
    }

    pub fn node(&self, id: &str) -> Option<&NodeSpec> {
        self.flow.node(id)
    }

    pub fn with_subflow_failure_policy(
        mut self,
        id: &str,
        policy: SubflowFailurePolicy,
    ) -> Result<Self, WorkflowError> {
        use parrot_orchestration_core::{TransitionCondition, TransitionSpec};
        let declared = self.subflows.iter().any(|child| child.id == id);
        if !self.node(id).map_or(declared, |node| node.kind == SUBFLOW) {
            return Err(WorkflowError::Graph(format!("unknown subflow {id}")));
        }
        self.flow = self.lower()?;
        if let Some(edge) = self
            .flow
            .transitions
            .iter()
            .find(|edge| edge.from == id && edge.condition.is_failure())
        {
            if matches!(&policy,SubflowFailurePolicy::Route{node_id} if node_id==&edge.to) {
                return Ok(self);
            }
            return Err(WorkflowError::Graph(
                "conflicting child failure policy".into(),
            ));
        }
        if let SubflowFailurePolicy::Retry {
            max_attempts,
            backoff_ms,
            safety,
        } = &policy
        {
            if !(2..=64).contains(max_attempts)
                || *max_attempts > self.flow.policies.max_steps
                || self.flow.policies.allow_cycles
                || *backoff_ms >= self.flow.policies.max_wall_time_ms
            {
                return Err(WorkflowError::Graph("invalid child retry bounds".into()));
            }
            let node = self
                .flow
                .nodes
                .iter_mut()
                .find(|n| n.id == id)
                .ok_or_else(|| WorkflowError::Graph("missing child".into()))?;
            if node.max_attempts != 1
                || node
                    .metadata
                    .keys()
                    .any(|k| k.starts_with("parrot.workflow.retry."))
            {
                return Err(WorkflowError::Graph(
                    "conflicting child retry configuration".into(),
                ));
            }
            let safety = match safety {
                SubflowRetrySafety::ReadOnly => "read_only",
                SubflowRetrySafety::Idempotent { business_key } => {
                    if business_key.trim().is_empty()
                        || business_key.len() > 1024
                        || business_key.chars().any(char::is_control)
                    {
                        return Err(WorkflowError::Graph("invalid child business key".into()));
                    }
                    node.metadata.insert(
                        "parrot.workflow.retry.business_key".into(),
                        OrchestrationValue::text(business_key.clone()),
                    );
                    "idempotent"
                }
            };
            node.metadata.insert(
                "parrot.workflow.retry.safety".into(),
                OrchestrationValue::text(safety),
            );
            node.metadata.insert(
                "parrot.workflow.retry.source".into(),
                OrchestrationValue::text(id),
            );
            node.metadata.insert(
                "parrot.workflow.retry.attempt".into(),
                OrchestrationValue::Integer(1),
            );
            let template = node.clone();
            let success: Vec<_> = self
                .flow
                .transitions
                .iter()
                .filter(|e| e.from == id)
                .cloned()
                .collect();
            let mut previous = id.to_string();
            for attempt in 2..=*max_attempts {
                let mut next = template.clone();
                next.id = format!("{id}::retry::{attempt}");
                if self.flow.node(&next.id).is_some() {
                    return Err(WorkflowError::Graph(
                        "reserved retry node already exists".into(),
                    ));
                }
                next.metadata.insert(
                    "parrot.workflow.retry.attempt".into(),
                    OrchestrationValue::Integer(attempt.into()),
                );
                self.flow.transitions.push(TransitionSpec {
                    from: previous,
                    to: next.id.clone(),
                    condition: TransitionCondition::RetryOnFailure {
                        attempt,
                        backoff_ms: *backoff_ms,
                    },
                });
                self.flow
                    .transitions
                    .extend(success.iter().cloned().map(|mut edge| {
                        edge.from = next.id.clone();
                        edge
                    }));
                previous = next.id.clone();
                self.flow.nodes.push(next);
            }
        }
        if let SubflowFailurePolicy::Compensate { policy } = &policy {
            use compensation::CompensationFailurePolicy::*;
            let target = format!("{id}::compensate");
            let schema = parrot_orchestration_core::SchemaDescriptor::any("workflow.failure")
                .map_err(|e| WorkflowError::Graph(e.to_string()))?;
            self.flow.nodes.push(NodeSpec {
                id: target.clone(),
                kind: COMPENSATE_STACK.into(),
                version: "1".into(),
                input_schema: schema.clone(),
                output_schema: schema,
                execution: Default::default(),
                timeout_ms: None,
                max_attempts: 1,
                required_capabilities: Default::default(),
                metadata: Default::default(),
                config: OrchestrationValue::text(match policy {
                    Stop => "stop",
                    Continue => "continue",
                    ManualIntervention => "manual",
                }),
            });
            self.flow.transitions.push(TransitionSpec {
                from: id.into(),
                to: target,
                condition: TransitionCondition::OnFailure,
            });
        }
        if let SubflowFailurePolicy::Route { node_id } = policy {
            if node_id.trim().is_empty() || node_id == id {
                return Err(WorkflowError::Graph("invalid child failure target".into()));
            }
            self.flow.transitions.push(TransitionSpec {
                from: id.into(),
                to: node_id,
                condition: TransitionCondition::OnFailure,
            });
        }
        self.flow = self.lower()?;
        Ok(self)
    }

    /// Lowers workflow domain resources into ordinary orchestration nodes.
    /// Existing graph nodes remain authoritative, while declarations that do
    /// not yet have a graph node become deterministic resource nodes with
    /// their retry and correlation configuration attached.
    pub fn lower(&self) -> Result<FlowDefinition, WorkflowError> {
        self.validate_resources()?;
        let mut flow = self.flow.clone();
        let mut ids = flow
            .nodes
            .iter()
            .map(|node| node.id.clone())
            .collect::<std::collections::BTreeSet<_>>();
        let schema = flow.input_schema.clone();
        let mut intervals = BTreeMap::new();
        for activity in &self.activities {
            let delay = activity.retry_policy.backoff_ms;
            if delay != 0 {
                let setting = parrot_orchestration_core::NodeRetryPolicy::fixed(delay)
                    .metadata()
                    .map_err(|_| WorkflowError::InvalidRetryPolicy {
                        id: activity.id.clone(),
                    })?;
                intervals.insert(activity.id.clone(), setting);
            }
        }
        let mut push = |id: String, kind: &str, config: OrchestrationValue, attempts: u32| {
            if ids.insert(id.clone()) {
                let metadata = intervals.remove(&id).into_iter().collect();
                flow.nodes.push(NodeSpec {
                    id,
                    kind: kind.into(),
                    version: "1".into(),
                    input_schema: schema.clone(),
                    output_schema: flow.output_schema.clone(),
                    config,
                    execution: parrot_orchestration_core::ExecutionProfile::Inline,
                    timeout_ms: None,
                    max_attempts: attempts.max(1),
                    required_capabilities: Default::default(),
                    metadata,
                });
            }
        };
        for activity in &self.activities {
            push(
                activity.id.clone(),
                ACTIVITY,
                OrchestrationValue::Map(BTreeMap::from([
                    (
                        "name".into(),
                        OrchestrationValue::text(activity.name.clone()),
                    ),
                    ("input".into(), activity.input.clone()),
                    (
                        "compensation".into(),
                        activity
                            .compensation
                            .clone()
                            .map_or(OrchestrationValue::Null, OrchestrationValue::text),
                    ),
                ])),
                activity.retry_policy.max_attempts,
            );
        }
        for timer in &self.timers {
            push(
                timer.id.clone(),
                TIMER,
                OrchestrationValue::Map(BTreeMap::from([
                    ("timer_scope".into(), OrchestrationValue::text("step")),
                    (
                        "duration_ms".into(),
                        OrchestrationValue::Integer(i64::try_from(timer.duration_ms).map_err(
                            |_| WorkflowError::InvalidTimerDuration {
                                id: timer.id.clone(),
                            },
                        )?),
                    ),
                ])),
                1,
            );
        }
        for wait in &self.wait_events {
            push(
                wait.id.clone(),
                WAIT_EVENT,
                OrchestrationValue::Map(BTreeMap::from([
                    (
                        "event_type".into(),
                        OrchestrationValue::text(wait.event_type.clone()),
                    ),
                    (
                        "correlation_key".into(),
                        OrchestrationValue::text(wait.correlation_key.clone()),
                    ),
                ])),
                1,
            );
        }
        for task in &self.human_tasks {
            push(
                task.id.clone(),
                HUMAN_TASK,
                OrchestrationValue::Map(BTreeMap::from([
                    ("task_id".into(), OrchestrationValue::text(task.id.clone())),
                    ("task_scope".into(), OrchestrationValue::text("step")),
                    (
                        "assignee".into(),
                        OrchestrationValue::text(task.assignee.clone()),
                    ),
                    ("title".into(), OrchestrationValue::text(task.title.clone())),
                ])),
                1,
            );
        }
        for subflow in &self.subflows {
            push(
                subflow.id.clone(),
                SUBFLOW,
                OrchestrationValue::Map(BTreeMap::from([
                    (
                        "workflow_id".into(),
                        OrchestrationValue::text(subflow.workflow_id.clone()),
                    ),
                    (
                        "workflow_version".into(),
                        OrchestrationValue::text(subflow.workflow_version.to_string()),
                    ),
                    (
                        "input".into(),
                        subflow.input.clone().unwrap_or(OrchestrationValue::Null),
                    ),
                ])),
                1,
            );
        }
        for (source, compensation) in &self.compensation {
            push(
                compensation.clone(),
                COMPENSATION,
                OrchestrationValue::Map(BTreeMap::from([(
                    "source".into(),
                    OrchestrationValue::text(source.clone()),
                )])),
                1,
            );
        }
        for (source, compensation) in &self.compensation {
            let Some(node) = flow.nodes.iter_mut().find(|node| node.id == *source) else {
                return Err(WorkflowError::InvalidCompensationSource {
                    activity_id: source.clone(),
                });
            };
            if node.kind != ACTIVITY {
                return Err(WorkflowError::InvalidCompensationSource {
                    activity_id: source.clone(),
                });
            }
            let OrchestrationValue::Map(config) = &mut node.config else {
                return Err(WorkflowError::InvalidCompensationSource {
                    activity_id: source.clone(),
                });
            };
            match config.get("compensation") {
                Some(OrchestrationValue::Text(existing)) if existing != compensation => {
                    return Err(WorkflowError::CompensationConflict {
                        activity_id: source.clone(),
                    });
                }
                Some(OrchestrationValue::Text(_)) => {}
                Some(OrchestrationValue::Null) | None => {
                    config.insert(
                        "compensation".into(),
                        OrchestrationValue::text(compensation.clone()),
                    );
                }
                Some(_) => {
                    return Err(WorkflowError::CompensationConflict {
                        activity_id: source.clone(),
                    });
                }
            }
        }
        if flow.nodes.iter().any(|node| node.kind == COMPENSATE_STACK) {
            use parrot_orchestration_core::TransitionCondition;
            for node in flow
                .nodes
                .iter()
                .filter(|node| node.kind == COMPENSATE_STACK)
            {
                let mut incoming = flow.transitions.iter().filter(|edge| edge.to == node.id);
                if !incoming.next().is_some_and(|edge| {
                    *edge.condition.predicate() == TransitionCondition::OnFailure
                        && flow.node(&edge.from).is_some_and(|n| n.kind == SUBFLOW)
                }) || incoming.next().is_some()
                    || flow.transitions.iter().any(|edge| edge.from == node.id)
                    || !matches!(&node.config,OrchestrationValue::Text(p) if matches!(p.as_str(),"stop"|"continue"|"manual"))
                {
                    return Err(WorkflowError::Graph(
                        "invalid compensation failure edge".into(),
                    ));
                }
            }
            // Stack handlers are called by the runner, never as graph roots.
            let targets: std::collections::BTreeSet<_> = self.compensation.values().collect();
            if flow
                .transitions
                .iter()
                .any(|e| targets.contains(&e.from) || targets.contains(&e.to))
                || flow
                    .nodes
                    .iter()
                    .any(|n| targets.contains(&n.id) && n.kind != COMPENSATION)
            {
                return Err(WorkflowError::Graph(
                    "compensation handler also used as graph node".into(),
                ));
            }
            flow.nodes.retain(|n| !targets.contains(&n.id));
            for activity in flow.nodes.iter_mut().filter(|n| n.kind == ACTIVITY) {
                activity.metadata.insert(
                    "parrot.workflow.auto_compensation".into(),
                    OrchestrationValue::Integer(1),
                );
            }
        }
        flow.validate()
            .map_err(|error| WorkflowError::Graph(error.to_string()))?;
        Ok(flow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_definition() -> WorkflowDefinition {
        let input_schema = parrot_orchestration_core::SchemaDescriptor::any("input").unwrap();
        let state_schema = parrot_orchestration_core::SchemaDescriptor::any("state").unwrap();
        let output_schema = parrot_orchestration_core::SchemaDescriptor::any("output").unwrap();
        WorkflowDefinition {
            id: "workflow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "workflow".into(),
                version: 1,
                input_schema: input_schema.clone(),
                state_schema,
                output_schema: output_schema.clone(),
                nodes: vec![NodeSpec {
                    id: "entry".into(),
                    kind: ACTIVITY.into(),
                    version: "1".into(),
                    input_schema,
                    output_schema,
                    config: OrchestrationValue::Null,
                    execution: parrot_orchestration_core::ExecutionProfile::Inline,
                    timeout_ms: None,
                    max_attempts: 1,
                    required_capabilities: Default::default(),
                    metadata: BTreeMap::new(),
                }],
                transitions: Vec::new(),
                policies: parrot_orchestration_core::ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        }
    }

    #[test]
    fn graph_references_are_checked_after_resource_lowering() {
        use parrot_orchestration_core::{TransitionCondition, TransitionSpec};
        let mut def = valid_definition();
        def.flow.nodes.clear();
        assert!(def.validate().is_err());
        def.human_tasks.push(HumanTaskSpec {
            id: "review".into(),
            assignee: "alice".into(),
            title: "Review".into(),
        });
        def.validate().unwrap();
        def.flow.transitions.push(TransitionSpec {
            from: "review".into(),
            to: "post".into(),
            condition: TransitionCondition::Always,
        });
        assert!(def.validate().is_err());
        def.activities.push(ActivitySpec {
            id: "post".into(),
            name: "post".into(),
            input: OrchestrationValue::Null,
            retry_policy: Default::default(),
            compensation: None,
        });
        def.validate().unwrap();
        let graph = def.lower().unwrap();
        assert_eq!(graph.node("review").unwrap().kind, HUMAN_TASK);
        assert_eq!(graph.node("post").unwrap().kind, ACTIVITY);
        def.human_tasks.push(def.human_tasks[0].clone());
        assert_eq!(
            def.validate(),
            Err(WorkflowError::DuplicateResource("review".into()))
        );
    }

    #[test]
    fn validate_rejects_empty_workflow_resource_fields_and_zero_retries() {
        let mut activity = valid_definition();
        activity.activities.push(ActivitySpec {
            id: "charge".into(),
            name: " ".into(),
            input: OrchestrationValue::Null,
            retry_policy: RetryPolicy::default(),
            compensation: None,
        });
        assert_eq!(
            activity.validate(),
            Err(WorkflowError::InvalidResourceField {
                kind: "activity".into(),
                id: "charge".into(),
                field: "name".into(),
            })
        );

        let mut retry = valid_definition();
        retry.activities.push(ActivitySpec {
            id: "charge".into(),
            name: "charge".into(),
            input: OrchestrationValue::Null,
            retry_policy: RetryPolicy {
                max_attempts: 0,
                backoff_ms: 0,
            },
            compensation: None,
        });
        assert_eq!(
            retry.validate(),
            Err(WorkflowError::InvalidRetryPolicy {
                id: "charge".into()
            })
        );
    }

    #[test]
    fn validate_rejects_empty_wait_and_human_task_fields() {
        let mut wait = valid_definition();
        wait.wait_events.push(WaitEventSpec {
            id: "wait".into(),
            event_type: " ".into(),
            correlation_key: "order-1".into(),
        });
        assert_eq!(
            wait.validate(),
            Err(WorkflowError::InvalidResourceField {
                kind: "wait_event".into(),
                id: "wait".into(),
                field: "event_type".into(),
            })
        );

        let mut human = valid_definition();
        human.human_tasks.push(HumanTaskSpec {
            id: "approval".into(),
            assignee: "alice".into(),
            title: " ".into(),
        });
        assert_eq!(
            human.validate(),
            Err(WorkflowError::InvalidResourceField {
                kind: "human_task".into(),
                id: "approval".into(),
                field: "title".into(),
            })
        );
    }

    #[test]
    fn validate_rejects_timer_duration_that_cannot_fit_wire_integer() {
        let mut workflow = valid_definition();
        workflow.timers.push(TimerSpec {
            id: "timeout".into(),
            duration_ms: i64::MAX as u64 + 1,
        });
        assert_eq!(
            workflow.validate(),
            Err(WorkflowError::InvalidTimerDuration {
                id: "timeout".into()
            })
        );
        assert_eq!(
            workflow.lower(),
            Err(WorkflowError::InvalidTimerDuration {
                id: "timeout".into()
            })
        );
    }

    #[tokio_orchestration::test]
    async fn external_event_inbox_rejects_stale_ack_and_committed_id_reuse() {
        let inbox = MemoryExternalEventInbox::default();
        let event = ExternalEvent {
            event_id: "payment".into(),
            tenant_id: "a".into(),
            event_type: "paid".into(),
            correlation_key: "order".into(),
            payload: OrchestrationValue::text("paid"),
            occurred_unix_ms: 1,
            source: "billing".into(),
        };
        inbox.publish(event.clone()).await.unwrap();
        let first = inbox.claim("a", "paid", "order").await.unwrap().unwrap();
        inbox.publish(event.clone()).await.unwrap();
        assert!(inbox.claim("a", "paid", "order").await.unwrap().is_none());
        inbox.nack(&first).await.unwrap();
        let second = inbox.claim("a", "paid", "order").await.unwrap().unwrap();
        assert_ne!(first.claim_id, second.claim_id);
        assert!(inbox.ack(&first).await.is_err());
        inbox.ack(&second).await.unwrap();
        inbox.ack(&second).await.unwrap();
        assert!(inbox.nack(&second).await.is_err());
        inbox.publish(event.clone()).await.unwrap();
        assert!(inbox.take("a", "paid", "order").await.unwrap().is_none());
        let mut conflict = event;
        conflict.payload = OrchestrationValue::Null;
        assert!(inbox.publish(conflict).await.is_err());
    }

    #[tokio_orchestration::test]
    async fn external_event_inbox_deduplicates_and_claims_matching_event() {
        let inbox = MemoryExternalEventInbox::default();
        let event = ExternalEvent {
            event_id: "e1".into(),
            tenant_id: "tenant".into(),
            event_type: "order.paid".into(),
            correlation_key: "order-1".into(),
            payload: OrchestrationValue::text("paid"),
            occurred_unix_ms: 1,
            source: "test".into(),
        };
        inbox.publish(event.clone()).await.unwrap();
        let mut other = event.clone();
        other.tenant_id = "other".into();
        inbox.publish(other.clone()).await.unwrap();
        assert_eq!(
            inbox.take("other", "order.paid", "order-1").await.unwrap(),
            Some(other)
        );
        let mut conflict = event.clone();
        conflict.payload = OrchestrationValue::text("conflict");
        assert!(inbox.publish(conflict).await.is_err());
        inbox.publish(event).await.unwrap();
        assert_eq!(
            inbox
                .take("tenant", "order.paid", "order-1")
                .await
                .unwrap()
                .unwrap()
                .payload,
            OrchestrationValue::text("paid")
        );
        assert!(inbox
            .take("tenant", "order.paid", "order-1")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio_orchestration::test]
    async fn human_task_store_enforces_tenant_acl_and_version() {
        let store = MemoryHumanTaskStore::default();
        store
            .create(HumanTaskRecord {
                task_id: "task-1".into(),
                run_id: "run".into(),
                tenant_id: "tenant".into(),
                assignee: "alice".into(),
                candidate_groups: vec!["approvers".into()],
                title: "Approve".into(),
                input: OrchestrationValue::Integer(1),
                status: HumanTaskStatus::Created,
                due_unix_ms: None,
                version: 0,
                result: None,
            })
            .await
            .unwrap();
        assert!(store
            .complete(
                "task-1",
                "wrong-tenant",
                "alice",
                0,
                HumanTaskDecision::Approve {
                    output: OrchestrationValue::Null,
                },
            )
            .await
            .is_err());
        let completed = store
            .complete(
                "task-1",
                "tenant",
                "approvers",
                0,
                HumanTaskDecision::Approve {
                    output: OrchestrationValue::text("approved"),
                },
            )
            .await
            .unwrap();
        assert_eq!(completed.status, HumanTaskStatus::Approved);
        assert_eq!(completed.result, Some(OrchestrationValue::text("approved")));
        assert!(store
            .complete(
                "task-1",
                "tenant",
                "approvers",
                0,
                HumanTaskDecision::Cancel,
            )
            .await
            .is_err());
    }

    #[tokio_orchestration::test]
    async fn compensation_stack_is_lifo_and_id_scoped() {
        let stack = MemoryCompensationStack::default();
        stack
            .push(
                "run-a",
                CompensationEntry {
                    source_activity_id: "a".into(),
                    compensation_node_id: "undo-a".into(),
                    input: OrchestrationValue::Integer(1),
                    completed_sequence: 1,
                },
            )
            .await
            .unwrap();
        stack
            .push(
                "run-a",
                CompensationEntry {
                    source_activity_id: "b".into(),
                    compensation_node_id: "undo-b".into(),
                    input: OrchestrationValue::Integer(2),
                    completed_sequence: 2,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            stack
                .pop("run-a")
                .await
                .unwrap()
                .unwrap()
                .source_activity_id,
            "b"
        );
        assert!(stack.pop("run-b").await.unwrap().is_none());
        assert_eq!(
            stack
                .pop("run-a")
                .await
                .unwrap()
                .unwrap()
                .source_activity_id,
            "a"
        );
    }

    #[tokio_orchestration::test]
    async fn subflow_store_is_idempotent_and_updates_terminal_result() {
        let store = MemorySubflowStore::default();
        let record = SubflowRecord {
            child_steps: None,
            usage: None,
            parent_run_id: "parent".into(),
            parent_node_id: "child".into(),
            child_run_id: "parent/subflow/child".into(),
            parent_budget_version: 0,
            status: SubflowStatus::Running,
            error: None,
            result: None,
        };
        assert_eq!(store.admit(record.clone()).await.unwrap(), record);
        let mut completed = record.clone();
        completed.status = SubflowStatus::Completed;
        completed.result = Some(OrchestrationValue::text("done"));
        store.update(completed.clone()).await.unwrap();
        assert_eq!(
            store.get(&completed.child_run_id).await.unwrap(),
            Some(completed.clone())
        );
        store
            .apply_completion(SubflowCompletionCommand::Completed {
                child_run_id: "parent/subflow/child".into(),
                result: OrchestrationValue::text("ignored duplicate"),
            })
            .await
            .unwrap_err();
        store
            .apply_completion(SubflowCompletionCommand::Completed {
                child_run_id: "parent/subflow/child".into(),
                result: OrchestrationValue::text("done"),
            })
            .await
            .unwrap();
        assert_eq!(
            store
                .get("parent/subflow/child")
                .await
                .unwrap()
                .unwrap()
                .result,
            Some(OrchestrationValue::text("done"))
        );
        let mut regressed = completed.clone();
        regressed.status = SubflowStatus::Running;
        regressed.result = None;
        assert!(store.update(regressed).await.is_err());
        let mut conflicting = completed.clone();
        conflicting.result = Some(OrchestrationValue::text("different"));
        assert!(store.update(conflicting).await.is_err());
        assert!(store.update(completed).await.is_ok());
    }

    #[tokio_orchestration::test]
    async fn compensation_state_store_keeps_terminal_state() {
        let store = MemoryCompensationStateStore::default();
        store
            .save(CompensationRunRecord {
                run_id: "run".into(),
                status: CompensationRunStatus::Completed,
                original_error: None,
                attempted: 1,
                failures: Vec::new(),
                updated_unix_ms: 1,
            })
            .await
            .unwrap();
        assert!(store
            .save(CompensationRunRecord {
                run_id: "run".into(),
                status: CompensationRunStatus::Running,
                original_error: None,
                attempted: 1,
                failures: Vec::new(),
                updated_unix_ms: 2,
            })
            .await
            .is_err());
        assert!(store
            .save(CompensationRunRecord {
                run_id: "run".into(),
                status: CompensationRunStatus::ManualIntervention,
                original_error: Some("manual review".into()),
                attempted: 1,
                failures: vec!["manual review".into()],
                updated_unix_ms: 3,
            })
            .await
            .is_err());

        let manual = MemoryCompensationStateStore::default();
        manual
            .save(CompensationRunRecord {
                run_id: "manual-run".into(),
                status: CompensationRunStatus::ManualIntervention,
                original_error: Some("approval required".into()),
                attempted: 2,
                failures: vec!["charge reversal needs review".into()],
                updated_unix_ms: 1,
            })
            .await
            .unwrap();
        assert!(manual
            .save(CompensationRunRecord {
                run_id: "manual-run".into(),
                status: CompensationRunStatus::Running,
                original_error: None,
                attempted: 0,
                failures: Vec::new(),
                updated_unix_ms: 2,
            })
            .await
            .is_err());
        assert!(manual
            .save(CompensationRunRecord {
                run_id: "manual-run".into(),
                status: CompensationRunStatus::Completed,
                original_error: None,
                attempted: 2,
                failures: Vec::new(),
                updated_unix_ms: 3,
            })
            .await
            .is_err());
    }
}
