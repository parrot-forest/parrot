//! Adapter that exposes an existing Agent graph as an orchestration node.
//! Agent remains a peer application. This crate owns only the conversion and
//! lifecycle boundary, so Provider, MCP, media and Agent budgets stay in the
//! Agent crates.

pub mod mcp_fact;
pub mod mcp_ledger;
mod recovery;
#[cfg(feature = "receipt-http")]
pub mod settlement;
#[cfg(feature = "postgres")]
mod worker;

#[cfg(feature = "postgres")]
pub use worker::AgentWorker;

pub use mcp_fact::McpFactProvider;

use async_trait::async_trait;
use parrot_agent_core::{
    AgentValue, MediaRef, MediaStore, Metadata as AgentMetadata, TraceContext as AgentTraceContext,
};
use parrot_agent_durable::{
    ChildRunAdmission, ChildRunRecord, ChildRunStatus, ChildRunStore, RunJournal,
};
use parrot_agent_runtime::{CancellationFlag as AgentCancellationFlag, GraphRunner, RunOverrides};
use parrot_orchestration_core::{
    MediaReference, NodeContext, NodeOutcome, NodeSpec, OrchestrationValue,
};
use parrot_orchestration_runtime::{CancellationHandle, NodeError, NodeExecutor, ResourceCost};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::{Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

#[derive(Debug, thiserror::Error)]
pub enum AgentActivityError {
    #[error("agent value conversion failed: {0}")]
    Conversion(String),
    #[error("agent run failed: {0}")]
    Agent(String),
    #[error("agent child run terminal state could not be persisted: {0}")]
    ChildRunPersistence(String),
    #[error("agent activity reconciliation is unavailable without a child run store")]
    ReconciliationUnavailable,
    #[error("agent activity reconciliation conflict: {0}")]
    ReconciliationConflict(String),
    #[error("agent activity run not found: {0}")]
    RunNotFound(String),
    #[error("agent activity run is already active: {0}")]
    RunAlreadyActive(String),
}

type MediaUriPolicy = dyn Fn(&str, &str) -> bool + Send + Sync;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentActivityStatus {
    Running,
    Paused,
    Unknown,
    Completed,
    Failed,
    Cancelled,
}

/// A terminal outcome reported by a remote Agent worker after the original
/// child admission returned an Unknown result. The parent orchestration
/// runtime still resolves its own operation checkpoint separately.
#[derive(Clone, Debug, PartialEq)]
pub enum AgentActivityReconciliation {
    Completed { output: AgentValue },
    Failed { reason: String },
    Cancelled { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentActivityInspection {
    pub run_id: String,
    pub status: AgentActivityStatus,
    pub last_error: Option<String>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ControlKey {
    scope: Option<(String, String, String, u64)>,
    run: String,
    node: String,
    step: String,
}

impl ControlKey {
    fn from_context(ctx: &NodeContext) -> Self {
        Self {
            scope: Some((
                ctx.tenant_id.clone(),
                ctx.application_id.clone(),
                ctx.runtime_id.clone(),
                ctx.flow_version,
            )),
            run: ctx.run_id.clone(),
            node: ctx.node_id.clone(),
            step: ctx.step_id.clone(),
        }
    }

    fn matches_record(&self, record: &ChildRunRecord) -> bool {
        self.run == record.parent_run_id
            && self.node == record.node_id
            && self.step == record.step_id
    }
}

enum ControlAction {
    Pause(String),
    Resume,
    Cancel(String),
}

type Controls = BTreeMap<ControlKey, AgentActivityControl>;

struct AgentActivityControl {
    attempt: u32,
    owner: Arc<()>,
    cancellation: AgentCancellationFlag,
    inspection: AgentActivityInspection,
    active: bool,
}

pub struct AgentActivity {
    worker_binding: Option<String>,
    receipt: std::sync::OnceLock<(ResourceCost, u32)>,
    runner: Arc<GraphRunner>,
    controls: Arc<Mutex<Controls>>,
    media_uri_policy: Option<Arc<MediaUriPolicy>>,
    media_store: Option<Arc<dyn MediaStore>>,
    child_runs: Option<Arc<dyn ChildRunStore>>,
}

struct ActivityGuard {
    deadline: Instant,
    controls: Arc<Mutex<Controls>>,
    key: ControlKey,
    owner: Arc<()>,
    cancellation: AgentCancellationFlag,
    child_store: Option<Arc<dyn ChildRunStore>>,
    child_record: Option<ChildRunRecord>,
    child_revision: u64,
    on_drop: DropAction,
}

enum DropAction {
    Cancel,
    Reconcile,
    Finished,
}

fn confirm_child_write(
    expected: u64,
    result: Result<u64, parrot_agent_durable::StoreError>,
) -> Result<(), parrot_agent_durable::StoreError> {
    if result? <= expected {
        return Err(parrot_agent_durable::StoreError::Failure(
            "child write returned a non-advancing revision".into(),
        ));
    }
    Ok(())
}

// A panic while updating an inspection record must not bring down the
// orchestration runtime. The map remains internally consistent for the
// operations guarded by this mutex, so recovering the guard lets callers
// surface the original lifecycle error and continue cleanup.
fn lock_controls<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        // A dropped orchestration future must stop the child Agent run as
        // well. The control record remains as an audit record, while the
        // active slot is released by this guard.
        self.cancellation.cancel();
        if matches!(self.on_drop, DropAction::Finished) {
            return;
        }
        let pending = self.pending_outcome();
        let expired = Instant::now() >= self.deadline;
        let unresolved =
            expired || matches!(self.on_drop, DropAction::Reconcile) || pending.is_some();
        let persist_cancel =
            !unresolved && self.child_store.is_some() && self.child_record.is_some();
        let mut controls = lock_controls(&self.controls);
        if let Some(control) = controls.get_mut(&self.key) {
            if control.active && Arc::ptr_eq(&self.owner, &control.owner) {
                control.active = false;
                if unresolved || persist_cancel {
                    control.inspection.status = AgentActivityStatus::Unknown;
                    control.inspection.last_error = Some(pending.unwrap_or_else(|| {
                        if expired {
                            "AgentActivity deadline expired".into()
                        } else if persist_cancel {
                            "agent child cancellation unconfirmed".into()
                        } else {
                            "agent child persistence interrupted".into()
                        }
                    }));
                } else {
                    control.inspection.status = AgentActivityStatus::Cancelled;
                    control.inspection.last_error = Some("agent activity future dropped".into());
                }
            }
        }
        drop(controls);
        if !persist_cancel {
            return;
        }
        let (Some(store), Some(mut record), Ok(handle)) = (
            self.child_store.take(),
            self.child_record.take(),
            tokio::runtime::Handle::try_current(),
        ) else {
            return;
        };
        record.status = ChildRunStatus::Cancelled;
        record.error = Some("agent activity future dropped".into());
        let revision = self.child_revision;
        let deadline = self.deadline;
        let controls = self.controls.clone();
        let key = self.key.clone();
        let owner = self.owner.clone();
        handle.spawn(async move {
            let ack = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => return,
                ack = store.update_if_revision(record, revision) => ack,
            };
            // Re-entry can install a different owner while the old CAS is in flight.
            let mut controls = lock_controls(&controls);
            let Some(control) = controls.get_mut(&key).filter(|control| {
                Arc::ptr_eq(&owner, &control.owner)
                    && !control.active
                    && control.inspection.status == AgentActivityStatus::Unknown
            }) else {
                return;
            };
            match confirm_child_write(revision, ack) {
                Ok(()) => {
                    control.inspection.status = AgentActivityStatus::Cancelled;
                    control.inspection.last_error = Some("agent activity future dropped".into());
                }
                Err(error) => {
                    control.inspection.last_error =
                        Some(format!("agent child cancellation unconfirmed: {error}"));
                }
            }
        });
    }
}

impl ActivityGuard {
    fn pending_outcome(&self) -> Option<String> {
        let id = &self.child_record.as_ref()?.child_run_id;
        self.cancellation
            .pending_provider(id)
            .map(|error| error.to_string())
            .or_else(|| {
                self.cancellation
                    .pending_journal_write(id)
                    .then(|| "agent journal result commit interrupted".into())
            })
    }

    async fn mark(
        &mut self,
        status: ChildRunStatus,
        result: Option<AgentValue>,
        error: Option<String>,
    ) -> Result<(), AgentActivityError> {
        let persisted = if let (Some(store), Some(mut record)) =
            (self.child_store.clone(), self.child_record.clone())
        {
            record.status = status;
            record.result = result;
            record.error = error;
            // Once the terminal write starts, a dropped future cannot tell
            // whether this revision was committed. Never race it with Cancelled.
            self.on_drop = DropAction::Reconcile;
            confirm_child_write(
                self.child_revision,
                store.update_if_revision(record, self.child_revision).await,
            )
            .map_err(|store_error| AgentActivityError::ChildRunPersistence(store_error.to_string()))
        } else {
            Ok(())
        };
        self.on_drop = DropAction::Finished;
        persisted
    }
}

fn terminal_persistence_unknown(
    activity: &AgentActivity,
    control_key: &ControlKey,
    operation_id: &str,
    error: AgentActivityError,
) -> NodeOutcome {
    let reason = error.to_string();
    activity.finish_run(
        control_key,
        AgentActivityStatus::Unknown,
        Some(reason.clone()),
    );
    NodeOutcome::Unknown {
        operation_id: operation_id.into(),
        reason,
    }
}

impl AgentActivity {
    pub fn new(runner: Arc<GraphRunner>) -> Self {
        Self {
            worker_binding: None,
            receipt: Default::default(),
            runner,
            controls: Arc::new(Mutex::new(BTreeMap::new())),
            media_uri_policy: None,
            media_store: None,
            child_runs: None,
        }
    }

    pub fn with_media_uri_policy(
        mut self,
        policy: impl Fn(&str, &str) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.media_uri_policy = Some(Arc::new(policy));
        self
    }

    /// Binds the tenant-aware MediaStore gateway. URI values are authorized
    /// asynchronously before Agent execution and converted using the store's
    /// canonical `MediaRef`, including checksum and size metadata.
    pub fn with_media_store(mut self, store: Arc<dyn MediaStore>) -> Self {
        self.media_store = Some(store);
        self
    }

    /// Routes child Agent graph execution through the same durable Journal
    /// backend used by the Agent runner. This keeps a retry or process restart
    /// attached to the existing child run id instead of creating a new run.
    pub fn with_journal(mut self, journal: Arc<dyn RunJournal>) -> Self {
        self.runner = Arc::new((*self.runner).clone().with_journal(journal));
        self
    }

    /// Adds a durable parent/child relationship ledger. The ledger is
    /// independent of the Journal itself so orchestration inspection can find
    /// child status without replaying the whole Agent event log.
    pub fn with_child_run_store(mut self, store: Arc<dyn ChildRunStore>) -> Self {
        self.child_runs = Some(store);
        self
    }
    pub fn runner(&self) -> &Arc<GraphRunner> {
        &self.runner
    }

    /// Run-only controls require a unique exact parent. Use the step APIs for parallel children.
    pub fn pause(&self, run_id: &str, reason: impl Into<String>) -> Result<(), AgentActivityError> {
        self.apply_control(run_id, None, ControlAction::Pause(reason.into()))
    }

    pub fn resume(&self, run_id: &str) -> Result<(), AgentActivityError> {
        self.apply_control(run_id, None, ControlAction::Resume)
    }

    pub fn cancel(
        &self,
        run_id: &str,
        reason: impl Into<String>,
    ) -> Result<(), AgentActivityError> {
        self.apply_control(run_id, None, ControlAction::Cancel(reason.into()))
    }

    /// Returns None for a missing or ambiguous parent.
    pub fn inspect(&self, run_id: &str) -> Option<AgentActivityInspection> {
        let controls = lock_controls(&self.controls);
        let key = Self::unique_key(&controls, run_id).ok()?;
        Some(controls.get(&key)?.inspection.clone())
    }

    /// Target the admitted scope and attempt. Authorization belongs to the caller.
    pub fn pause_step(
        &self,
        ctx: &NodeContext,
        reason: impl Into<String>,
    ) -> Result<(), AgentActivityError> {
        self.apply_control(&ctx.run_id, Some(ctx), ControlAction::Pause(reason.into()))
    }

    pub fn resume_step(&self, ctx: &NodeContext) -> Result<(), AgentActivityError> {
        self.apply_control(&ctx.run_id, Some(ctx), ControlAction::Resume)
    }

    pub fn cancel_step(
        &self,
        ctx: &NodeContext,
        reason: impl Into<String>,
    ) -> Result<(), AgentActivityError> {
        self.apply_control(&ctx.run_id, Some(ctx), ControlAction::Cancel(reason.into()))
    }

    pub fn inspect_step(&self, ctx: &NodeContext) -> Option<AgentActivityInspection> {
        lock_controls(&self.controls)
            .get(&ControlKey::from_context(ctx))
            .filter(|control| control.attempt == ctx.attempt)
            .map(|control| control.inspection.clone())
    }

    fn unique_key(controls: &Controls, run_id: &str) -> Result<ControlKey, AgentActivityError> {
        let mut matches = controls.keys().filter(|key| key.run == run_id);
        let key = matches
            .next()
            .ok_or_else(|| AgentActivityError::RunNotFound(run_id.into()))?;
        if matches.next().is_some() {
            return Err(AgentActivityError::Agent(
                "ambiguous parent run, supply the child context".into(),
            ));
        }
        Ok(key.clone())
    }

    fn apply_control(
        &self,
        run_id: &str,
        ctx: Option<&NodeContext>,
        action: ControlAction,
    ) -> Result<(), AgentActivityError> {
        let mut controls = lock_controls(&self.controls);
        let key = match ctx {
            Some(ctx) => ControlKey::from_context(ctx),
            None => Self::unique_key(&controls, run_id)?,
        };
        let control = controls
            .get_mut(&key)
            .filter(|c| {
                c.active
                    && matches!(
                        c.inspection.status,
                        AgentActivityStatus::Running | AgentActivityStatus::Paused
                    )
                    && ctx.is_none_or(|ctx| c.attempt == ctx.attempt)
            })
            .ok_or_else(|| AgentActivityError::RunNotFound(run_id.into()))?;
        match action {
            ControlAction::Pause(reason) => {
                control.cancellation.pause();
                control.inspection.status = AgentActivityStatus::Paused;
                control.inspection.last_error = Some(reason);
            }
            ControlAction::Resume => {
                control.cancellation.resume();
                control.inspection.status = AgentActivityStatus::Running;
                control.inspection.last_error = None;
            }
            ControlAction::Cancel(reason) => {
                control.cancellation.cancel();
                control.inspection.status = AgentActivityStatus::Cancelled;
                control.inspection.last_error = Some(reason);
            }
        }
        Ok(())
    }

    /// Reconciles a child that was admitted by this adapter but completed in
    /// another process. The child ledger is updated with one revision CAS and
    /// repeated reports of the same terminal outcome are idempotent. This
    /// method intentionally does not resolve the parent orchestration
    /// checkpoint. The caller must pass the verified output to the runtime's
    /// resolution API using the original operation id.
    ///
    /// For journaled runs, use `recover_attempt` with the original node and
    /// context. An id-only report cannot prove the input binding or usage.
    pub async fn reconcile_child(
        &self,
        child_run_id: &str,
        outcome: AgentActivityReconciliation,
    ) -> Result<AgentActivityInspection, AgentActivityError> {
        let store = self
            .child_runs
            .as_ref()
            .ok_or(AgentActivityError::ReconciliationUnavailable)?;
        if self.runner.has_journal() {
            return Err(AgentActivityError::ReconciliationConflict(
                "journaled child requires recovery with its original node and context".into(),
            ));
        }
        let existing = store
            .get(child_run_id)
            .await
            .map_err(|error| AgentActivityError::ReconciliationConflict(error.to_string()))?
            .ok_or_else(|| AgentActivityError::RunNotFound(child_run_id.into()))?;
        if existing.child_run_id != child_run_id {
            return Err(AgentActivityError::ReconciliationConflict(
                "child lookup returned a different child".into(),
            ));
        }
        if store
            .requires_journal(child_run_id)
            .await
            .map_err(|error| AgentActivityError::ReconciliationConflict(error.to_string()))?
        {
            return Err(AgentActivityError::ReconciliationConflict(
                "child admission requires a journal receipt".into(),
            ));
        }
        if lock_controls(&self.controls)
            .iter()
            .any(|(k, c)| k.matches_record(&existing) && c.active)
        {
            return Err(AgentActivityError::ReconciliationConflict(
                "local child execution is still active".into(),
            ));
        }

        let (status, result, error) = match outcome {
            AgentActivityReconciliation::Completed { output } => {
                from_agent_value(output.clone())
                    .map_err(|error| AgentActivityError::Conversion(error.to_string()))?;
                (ChildRunStatus::Completed, Some(output), None)
            }
            AgentActivityReconciliation::Failed { reason } => {
                (ChildRunStatus::Failed, None, Some(reason))
            }
            AgentActivityReconciliation::Cancelled { reason } => {
                (ChildRunStatus::Cancelled, None, Some(reason))
            }
        };

        if is_terminal_child_status(&existing.status) {
            let same =
                existing.status == status && existing.result == result && existing.error == error;
            if !same {
                return Err(AgentActivityError::ReconciliationConflict(
                    "child already has a different terminal outcome".into(),
                ));
            }
            return Ok(self.record_reconciliation_inspection(&existing, status, error));
        }

        let revision = store.revision(child_run_id).await.map_err(|store_error| {
            AgentActivityError::ReconciliationConflict(store_error.to_string())
        })?;
        let mut next = existing.clone();
        next.status = status.clone();
        next.result = result;
        next.error = error.clone();
        confirm_child_write(
            revision,
            store.update_if_revision(next.clone(), revision).await,
        )
        .map_err(|store_error| {
            AgentActivityError::ReconciliationConflict(store_error.to_string())
        })?;
        Ok(self.record_reconciliation_inspection(&next, status, error))
    }

    fn record_reconciliation_inspection(
        &self,
        record: &ChildRunRecord,
        status: ChildRunStatus,
        error: Option<String>,
    ) -> AgentActivityInspection {
        let activity_status = match status {
            ChildRunStatus::Running => AgentActivityStatus::Running,
            ChildRunStatus::Completed => AgentActivityStatus::Completed,
            ChildRunStatus::Failed => AgentActivityStatus::Failed,
            ChildRunStatus::Cancelled => AgentActivityStatus::Cancelled,
        };
        let inspection = AgentActivityInspection {
            run_id: record.parent_run_id.clone(),
            status: activity_status,
            last_error: error,
        };
        let mut controls = lock_controls(&self.controls);
        // A durable relationship has no attempt or scope fields. Do not guess
        // between local scopes or overwrite a newly registered execution.
        let mut matches = controls
            .iter_mut()
            .filter(|(k, _)| k.matches_record(record));
        if let Some((_, control)) = matches.next() {
            if !control.active && matches.next().is_none() {
                control.inspection = inspection.clone();
            }
        } else {
            let key = ControlKey {
                scope: None,
                run: record.parent_run_id.clone(),
                node: record.node_id.clone(),
                step: record.step_id.clone(),
            };
            controls.insert(
                key,
                AgentActivityControl {
                    attempt: 0,
                    owner: Arc::new(()),
                    cancellation: AgentCancellationFlag::new(),
                    inspection: inspection.clone(),
                    active: false,
                },
            );
        }
        inspection
    }

    fn register_run(
        &self,
        control_key: &ControlKey,
        attempt: u32,
        cancellation: AgentCancellationFlag,
    ) -> Result<Arc<()>, NodeError> {
        let run_id = &control_key.run;
        let mut controls = lock_controls(&self.controls);
        if controls
            .get(control_key)
            .is_some_and(|control| control.active)
        {
            return Err(NodeError::NonRetryable(
                AgentActivityError::RunAlreadyActive(run_id.clone()).to_string(),
            ));
        }
        if controls.len() >= 1024 {
            controls.retain(|_, control| control.active);
        }
        let owner = Arc::new(());
        let mut legacy = control_key.clone();
        legacy.scope = None;
        controls.remove(&legacy);
        controls.insert(
            control_key.clone(),
            AgentActivityControl {
                attempt,
                owner: owner.clone(),
                cancellation,
                inspection: AgentActivityInspection {
                    run_id: run_id.clone(),
                    status: AgentActivityStatus::Running,
                    last_error: None,
                },
                active: true,
            },
        );
        Ok(owner)
    }

    fn finish_run(
        &self,
        control_key: &ControlKey,
        status: AgentActivityStatus,
        last_error: Option<String>,
    ) {
        if let Some(control) = lock_controls(&self.controls).get_mut(control_key) {
            control.inspection.status = status;
            control.inspection.last_error = last_error;
            control.active = false;
        }
    }
}

impl AgentActivity {
    async fn request_values(
        &self,
        context: &NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<Option<(AgentValue, AgentMetadata)>, NodeError> {
        let mut authorized_media = BTreeMap::new();
        if let Some(store) = &self.media_store {
            let authorize = async {
                for value in std::iter::once(&context.input).chain(context.metadata.values()) {
                    authorize_media_values(
                        value,
                        &context.tenant_id,
                        store.as_ref(),
                        &mut authorized_media,
                    )
                    .await?;
                }
                Ok::<_, AgentActivityError>(())
            };
            let deadline = async {
                match context.deadline_unix_ms {
                    Some(end) => {
                        tokio::time::sleep(std::time::Duration::from_millis(
                            end.saturating_sub(now_unix_ms()),
                        ))
                        .await
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(NodeError::Cancelled),
                _ = deadline => return Ok(None),
                result = authorize => result.map_err(|e| NodeError::Failed(e.to_string()))?,
            }
        }
        let policy = self.media_uri_policy.as_deref();
        let input = to_agent_value(
            context.input.clone(),
            &context.tenant_id,
            policy,
            &authorized_media,
        )
        .map_err(|e| NodeError::Failed(e.to_string()))?;
        let mut metadata = context
            .metadata
            .clone()
            .into_iter()
            .map(|(key, value)| {
                to_agent_value(value, &context.tenant_id, policy, &authorized_media)
                    .map(|value| (key, value))
            })
            .collect::<Result<AgentMetadata, _>>()
            .map_err(|error| NodeError::Failed(error.to_string()))?;
        metadata.insert(
            "parrot.application_id".into(),
            AgentValue::Text(context.application_id.clone()),
        );
        metadata.insert(
            "parrot.runtime_id".into(),
            AgentValue::Text(context.runtime_id.clone()),
        );
        metadata.insert(
            "parrot.tenant_id".into(),
            AgentValue::Text(context.tenant_id.clone()),
        );
        metadata.insert(
            "parrot.node_id".into(),
            AgentValue::Text(context.node_id.clone()),
        );
        metadata.insert(
            "parrot.step_id".into(),
            AgentValue::Text(context.step_id.clone()),
        );
        if let Some(binding) = &self.worker_binding {
            metadata.insert(
                "parrot.agent.worker".into(),
                AgentValue::Text(binding.clone()),
            );
        }

        Ok(Some((input, metadata)))
    }

    fn request_binding(
        &self,
        version: u64,
        input: &AgentValue,
        metadata: &AgentMetadata,
    ) -> Result<[u8; 32], NodeError> {
        use sha2::{Digest, Sha256};
        let encoded = serde_json::to_vec(&(
            "parrot-agent-child-v1",
            version,
            self.runner.graph(),
            input,
            metadata,
        ))
        .map_err(|e| NodeError::NonRetryable(e.to_string()))?;
        Ok(Sha256::digest(encoded).into())
    }

    fn delegated_usage(
        b: &parrot_orchestration_core::BudgetSnapshot,
    ) -> parrot_agent_core::UsageBudget {
        parrot_agent_core::UsageBudget {
            max_calls: u64::from(
                b.max_external_calls
                    .saturating_sub(b.consumed_external_calls),
            ),
            max_bytes: b.max_bytes.saturating_sub(b.consumed_bytes),
            max_cost_micros: b.max_cost_micros.saturating_sub(b.consumed_cost_micros),
            max_input_tokens: u64::MAX,
            max_output_tokens: u64::MAX,
        }
    }

    fn journal_meter(
        run: &parrot_agent_durable::Journal,
        budget: &parrot_orchestration_core::BudgetSnapshot,
    ) -> Result<Option<(ResourceCost, u32)>, NodeError> {
        let Some(saved) = run.usage else {
            return Ok(None);
        };
        let totals = saved.totals;
        let invalid = || NodeError::NonRetryable("agent journal exceeds delegated budget".into());
        let delegated = Self::delegated_usage(budget);
        parrot_agent_core::UsageTotals::default()
            .accumulate(saved.limit, totals)
            .map_err(|_| invalid())?;
        let mut steps = u32::try_from(run.checkpoint.state.version).map_err(|_| invalid())?;
        if matches!(
            run.status,
            parrot_agent_durable::JournalStatus::Failed
                | parrot_agent_durable::JournalStatus::Cancelled
        ) {
            // A confirmed stop consumed its attempt without advancing the state.
            steps = steps.checked_add(1).ok_or_else(invalid)?;
        }
        let cost = ResourceCost {
            bytes: totals.bytes,
            cost_micros: totals.cost_micros,
            external_calls: u32::try_from(totals.calls).map_err(|_| invalid())?,
        };
        if steps == 0
            || steps > budget.steps_remaining()
            || saved.limit.max_bytes > delegated.max_bytes
            || saved.limit.max_calls > delegated.max_calls
            || saved.limit.max_cost_micros > delegated.max_cost_micros
        {
            return Err(invalid());
        }
        Ok(Some((cost, steps)))
    }
}

#[async_trait]
impl NodeExecutor for AgentActivity {
    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        self.child_runs
            .as_ref()
            .map(|_| format!("{}:{}", ctx.run_id, ctx.step_id))
    }
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<
        parrot_orchestration_runtime::ResolutionProof,
        parrot_orchestration_runtime::RuntimeError,
    > {
        self.child_proof(node, ctx, operation, recovery::ReceiptMode::Inspect)
            .await
    }
    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, parrot_orchestration_runtime::RuntimeError> {
        self.recover_child(node, ctx).await
    }
    async fn confirm_stop(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
        proof: &parrot_orchestration_runtime::ResolutionProof,
    ) -> Result<(), parrot_orchestration_runtime::RuntimeError> {
        self.child_proof(node, ctx, operation, recovery::ReceiptMode::Stop(proof))
            .await
            .and_then(|current| recovery::check_stop(current, proof))
    }
    async fn confirm_resolution(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
        output: &OrchestrationValue,
    ) -> Result<(), parrot_orchestration_runtime::RuntimeError> {
        self.confirm_child(node, ctx, operation, output).await
    }
    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        Some(Arc::new(Self {
            worker_binding: self.worker_binding.clone(),
            receipt: Default::default(),
            runner: self.runner.clone(),
            controls: self.controls.clone(),
            media_uri_policy: self.media_uri_policy.clone(),
            media_store: self.media_store.clone(),
            child_runs: self.child_runs.clone(),
        }))
    }

    fn usage(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
        _: &OrchestrationValue,
        reserved: ResourceCost,
    ) -> ResourceCost {
        self.receipt.get().map(|r| r.0).unwrap_or(reserved)
    }

    fn child_steps(&self) -> Option<u32> {
        self.receipt.get().map(|r| r.1)
    }

    fn failed_child_usage(&self) -> Option<(ResourceCost, u32)> {
        self.receipt.get().copied()
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        // Cancellation observed before admission must not authorize media,
        // create a child relationship, or start an Agent graph. This mirrors
        // the admission contract of the Actor and FSM adapters.
        if cancellation.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        let started = Instant::now();
        let operation_id = format!("{}:{}", context.run_id, context.step_id);
        let budget = &context.budget;
        let available = budget
            .max_wall_time_ms
            .saturating_sub(budget.consumed_wall_time_ms);
        if budget.steps_remaining() == 0
            || available == 0
            || budget.consumed_external_calls > budget.max_external_calls
            || budget.consumed_cost_micros > budget.max_cost_micros
            || budget.consumed_bytes > budget.max_bytes
        {
            return Err(NodeError::NonRetryable(
                AgentActivityError::Agent("orchestration budget exhausted".into()).to_string(),
            ));
        }
        let window = context
            .deadline_unix_ms
            .map(|end| end.saturating_sub(now_unix_ms()))
            .unwrap_or(available)
            .min(available)
            .min(node.timeout_ms.unwrap_or(u64::MAX));
        let deadline = started
            .checked_add(std::time::Duration::from_millis(window))
            .ok_or_else(|| NodeError::NonRetryable("AgentActivity deadline overflow".into()))?;
        // Cover admission, journal I/O and the final child CAS with the same
        // clock. A missing acknowledgement cannot prove the child stopped.
        // Keep the child graph out of the select frame on small worker stacks.
        let execute =
            Box::pin(self.execute_before(node, context, cancellation, deadline, &operation_id));
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => Ok(NodeOutcome::Unknown {
                operation_id: operation_id.clone(),
                reason: "AgentActivity deadline expired".into(),
            }),
            result = execute => result,
        }
    }
}

impl AgentActivity {
    async fn execute_before(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
        deadline: Instant,
        id: &str,
    ) -> Result<NodeOutcome, NodeError> {
        let operation_id = id.to_owned();
        let control_key = ControlKey::from_context(&context);
        if let Some(store) = &self.child_runs {
            store
                .validate_scope(
                    &context.application_id,
                    &context.runtime_id,
                    &context.tenant_id,
                )
                .map_err(|e| NodeError::NonRetryable(e.to_string()))?;
        }
        self.runner
            .validate_journal_scope(
                &context.application_id,
                &context.runtime_id,
                &context.tenant_id,
            )
            .map_err(|e| NodeError::NonRetryable(e.to_string()))?;
        if Instant::now() >= deadline
            || context
                .deadline_unix_ms
                .is_some_and(|end| end <= now_unix_ms())
        {
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "AgentActivity parent deadline expired before child admission".into(),
            });
        }
        let Some((input, metadata)) = self.request_values(&context, cancellation).await? else {
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "AgentActivity parent deadline expired during media authorization".into(),
            });
        };

        // Media authorization and policy conversion can perform blocking or
        // remote work. Re-check the absolute parent deadline immediately
        // before creating the child control/relationship record so that this
        // work cannot move an already-expired request into Agent execution.
        if Instant::now() >= deadline
            || context
                .deadline_unix_ms
                .is_some_and(|deadline| deadline <= now_unix_ms())
        {
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "AgentActivity parent deadline expired during admission".into(),
            });
        }
        if cancellation.is_cancelled() {
            return Err(NodeError::Cancelled);
        }

        let parent_span_id = Some(context.trace.span_id.clone());
        let mut overrides = RunOverrides {
            trace: Some(AgentTraceContext {
                trace_id: context.trace.trace_id.clone(),
                span_id: context.trace.span_id.clone(),
                // The Agent graph is a child of the current orchestration
                // node. GraphRunner will use this span as the child node's
                // parent, preserving the full application trace hierarchy.
                parent_span_id,
            }),
            metadata,
            max_steps: Some(context.budget.steps_remaining()),
            max_wall_time_ms: None,
        };
        let agent_cancellation = AgentCancellationFlag::new();
        let owner = self.register_run(&control_key, context.attempt, agent_cancellation.clone())?;
        let mut guard = ActivityGuard {
            deadline,
            owner,
            controls: self.controls.clone(),
            key: control_key.clone(),
            cancellation: agent_cancellation.clone(),
            child_store: self.child_runs.clone(),
            child_record: None,
            child_revision: 0,
            // Only a fresh, confirmed admission grants cancellation ownership.
            on_drop: DropAction::Reconcile,
        };
        let child_run_id = format!(
            "{}/agent/{}/{}",
            context.run_id, context.node_id, context.step_id
        );
        let mut child_record = ChildRunRecord {
            child_run_id: child_run_id.clone(),
            parent_run_id: context.run_id.clone(),
            node_id: context.node_id.clone(),
            step_id: context.step_id.clone(),
            status: ChildRunStatus::Running,
            error: None,
            result: None,
        };
        if let Some(store) = &self.child_runs {
            let binding =
                self.request_binding(context.flow_version, &input, &overrides.metadata)?;
            let admitted = if self.runner.has_journal() {
                store.admit_journaled(child_record, binding).await
            } else {
                store.admit_bound(child_record, binding).await
            };
            let admission = match admitted {
                Ok(admission) => admission,
                Err(error @ parrot_agent_durable::StoreError::CommitUnknown(_)) => {
                    return Ok(terminal_persistence_unknown(
                        self,
                        &control_key,
                        &operation_id,
                        AgentActivityError::ChildRunPersistence(error.to_string()),
                    ));
                }
                Err(e) => {
                    self.finish_run(
                        &control_key,
                        AgentActivityStatus::Failed,
                        Some(e.to_string()),
                    );
                    return Err(NodeError::NonRetryable(e.to_string()));
                }
            };
            let valid = match &admission {
                ChildRunAdmission::Created(row) => {
                    row.child_run_id == child_run_id
                        && control_key.matches_record(row)
                        && row.status == ChildRunStatus::Running
                        && row.error.is_none()
                        && row.result.is_none()
                }
                ChildRunAdmission::Existing(row) => {
                    row.child_run_id == child_run_id && control_key.matches_record(row)
                }
            };
            if !valid {
                return Ok(terminal_persistence_unknown(
                    self,
                    &control_key,
                    &operation_id,
                    AgentActivityError::ChildRunPersistence(
                        "invalid child admission receipt".into(),
                    ),
                ));
            }
            match admission {
                ChildRunAdmission::Created(record) => child_record = record,
                ChildRunAdmission::Existing(record) => {
                    match self
                        .replay_journal(
                            &context,
                            &operation_id,
                            binding,
                            &child_run_id,
                            &input,
                            &overrides.metadata,
                        )
                        .await
                    {
                        Ok(Some(outcome)) => return Ok(outcome),
                        Ok(None)
                            if self.runner.has_journal()
                                || store.requires_journal(&child_run_id).await.unwrap_or(true) =>
                        {
                            let reason = "Agent child journal has no confirmed terminal receipt";
                            self.finish_run(
                                &control_key,
                                AgentActivityStatus::Unknown,
                                Some(reason.into()),
                            );
                            return Ok(NodeOutcome::Unknown {
                                operation_id,
                                reason: reason.into(),
                            });
                        }
                        Ok(None) => {}
                        Err(error) => {
                            return Ok(terminal_persistence_unknown(
                                self,
                                &control_key,
                                &operation_id,
                                AgentActivityError::ChildRunPersistence(error.to_string()),
                            ))
                        }
                    }
                    match record.status {
                        ChildRunStatus::Running => {
                            let reason = "Agent child run is already admitted; completion must be reconciled before retry";
                            self.finish_run(
                                &control_key,
                                AgentActivityStatus::Unknown,
                                Some(reason.into()),
                            );
                            return Ok(NodeOutcome::Unknown {
                                operation_id,
                                reason: reason.into(),
                            });
                        }
                        ChildRunStatus::Completed => {
                            let Some(output) = record.result.as_ref() else {
                                let reason = "persisted Agent child run completed without a result";
                                self.finish_run(
                                    &control_key,
                                    AgentActivityStatus::Failed,
                                    Some(reason.into()),
                                );
                                return Err(NodeError::Failed(reason.into()));
                            };
                            let output = match from_agent_value(output.clone()) {
                                Ok(output) => output,
                                Err(error) => {
                                    let message = error.to_string();
                                    let mut failed = record.clone();
                                    failed.status = ChildRunStatus::Failed;
                                    failed.result = None;
                                    failed.error = Some(message.clone());
                                    let quarantine = async {
                                        let revision = store.revision(&failed.child_run_id).await?;
                                        confirm_child_write(
                                            revision,
                                            store
                                                .quarantine_completed_if_revision(failed, revision)
                                                .await,
                                        )
                                    };
                                    if let Err(error) = quarantine.await {
                                        return Ok(terminal_persistence_unknown(
                                            self,
                                            &control_key,
                                            &operation_id,
                                            AgentActivityError::ChildRunPersistence(
                                                error.to_string(),
                                            ),
                                        ));
                                    }
                                    self.finish_run(
                                        &control_key,
                                        AgentActivityStatus::Failed,
                                        Some(message.clone()),
                                    );
                                    return Err(NodeError::Failed(message));
                                }
                            };
                            self.finish_run(&control_key, AgentActivityStatus::Completed, None);
                            return Ok(NodeOutcome::Completed {
                                output,
                                state_patch: None,
                            });
                        }
                        ChildRunStatus::Failed => {
                            let reason = record
                                .error
                                .unwrap_or_else(|| "persisted Agent child run failed".into());
                            self.finish_run(
                                &control_key,
                                AgentActivityStatus::Failed,
                                Some(reason.clone()),
                            );
                            return Err(NodeError::Failed(reason));
                        }
                        ChildRunStatus::Cancelled => {
                            let reason = record.error.unwrap_or_else(|| {
                                "persisted Agent child run was cancelled".into()
                            });
                            self.finish_run(
                                &control_key,
                                AgentActivityStatus::Cancelled,
                                Some(reason),
                            );
                            return Err(NodeError::Cancelled);
                        }
                    }
                }
            }
        }
        let child_revision = if let Some(store) = &self.child_runs {
            // The creator may lose the child to remote settlement before
            // the revision read returns. Do not start from a stale receipt.
            let check = async {
                let revision = store.revision(&child_run_id).await?;
                if store.get(&child_run_id).await?.as_ref() != Some(&child_record) {
                    return Err(parrot_agent_durable::StoreError::Failure(
                        "child changed during admission".into(),
                    ));
                }
                Ok(revision)
            };
            match check.await {
                Ok(revision) => revision,
                Err(error) => {
                    return Ok(terminal_persistence_unknown(
                        self,
                        &control_key,
                        &operation_id,
                        AgentActivityError::ChildRunPersistence(error.to_string()),
                    ))
                }
            }
        } else {
            0
        };
        guard.child_record = Some(child_record.clone());
        guard.child_revision = child_revision;
        guard.on_drop = DropAction::Cancel;
        if cancellation.is_cancelled() {
            agent_cancellation.cancel();
            if let Err(error) = guard
                .mark(
                    ChildRunStatus::Cancelled,
                    None,
                    Some("orchestration cancellation before Agent start".into()),
                )
                .await
            {
                return Ok(terminal_persistence_unknown(
                    self,
                    &control_key,
                    &operation_id,
                    error,
                ));
            }
            self.finish_run(
                &control_key,
                AgentActivityStatus::Cancelled,
                Some("orchestration cancellation before Agent start".into()),
            );
            return Err(NodeError::Cancelled);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        let remaining_ms = (remaining.as_nanos().div_ceil(1_000_000) as u64).min(
            context
                .deadline_unix_ms
                .map(|end| end.saturating_sub(now_unix_ms()))
                .unwrap_or(u64::MAX),
        );
        if remaining_ms == 0 {
            if let Err(error) = guard
                .mark(
                    ChildRunStatus::Cancelled,
                    None,
                    Some("parent deadline expired before Agent start".into()),
                )
                .await
            {
                return Ok(terminal_persistence_unknown(
                    self,
                    &control_key,
                    &operation_id,
                    error,
                ));
            }
            self.finish_run(
                &control_key,
                AgentActivityStatus::Cancelled,
                Some("parent deadline expired before Agent start".into()),
            );
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "AgentActivity parent deadline expired before Agent start".into(),
            });
        }
        overrides.max_wall_time_ms = Some(remaining_ms);
        let usage = parrot_agent_runtime::RunUsage::new(Self::delegated_usage(&context.budget));
        let usage = match parrot_orchestration_runtime::metrics::Metrics::current() {
            Some(m) => usage.with_provider_token_counter(m.provider_token_counter()),
            None => usage,
        };
        let run = usage.scope(Box::pin(self.runner.run_with_context(
            child_run_id.clone(),
            input,
            &agent_cancellation,
            overrides,
        )));
        use parrot_orchestration_runtime::observation::{observe, Outcome};
        let run = observe("orchestration.agent", run, |result| {
            if result.is_ok() {
                Outcome::Completed
            } else {
                Outcome::Failed
            }
        });
        tokio::pin!(run);
        let result = tokio::select! {
            result = &mut run => result,
            _ = cancellation.cancelled() => {
                agent_cancellation.cancel();
                if let Some(reason) = guard.pending_outcome() {
                    guard.on_drop = DropAction::Finished;
                    self.finish_run(&control_key, AgentActivityStatus::Unknown, Some(reason.clone()));
                    return Ok(NodeOutcome::Unknown { operation_id, reason });
                }
                if let Err(error) = guard
                    .mark(
                        ChildRunStatus::Cancelled,
                        None,
                        Some("orchestration cancellation".into()),
                    )
                    .await
                {
                    return Ok(terminal_persistence_unknown(
                        self,
                        &control_key,
                        &operation_id,
                        error,
                    ));
                }
                self.finish_run(
                    &control_key,
                    AgentActivityStatus::Cancelled,
                    Some("orchestration cancellation".into()),
                );
                return Err(NodeError::Cancelled);
            }
        };
        if Instant::now() >= deadline
            || context
                .deadline_unix_ms
                .is_some_and(|end| end <= now_unix_ms())
        {
            guard.on_drop = DropAction::Finished;
            let reason = "AgentActivity deadline expired during execution".to_string();
            self.finish_run(
                &control_key,
                AgentActivityStatus::Unknown,
                Some(reason.clone()),
            );
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason,
            });
        }
        if let Err(parrot_agent_runtime::RuntimeError::Storage(
            parrot_agent_durable::StoreError::CommitUnknown(id),
        )) = &result
        {
            guard.on_drop = DropAction::Finished;
            return Ok(terminal_persistence_unknown(
                self,
                &control_key,
                &operation_id,
                AgentActivityError::ChildRunPersistence(format!("unknown journal commit for {id}")),
            ));
        }
        let pending = agent_cancellation.pending_provider(&child_run_id);
        if let Some(error) = pending.as_ref().or_else(|| {
            result.as_ref().err().filter(|error| {
                matches!(
                    error,
                    parrot_agent_runtime::RuntimeError::ProviderOutcomeUnknown { .. }
                )
            })
        }) {
            guard.on_drop = DropAction::Finished;
            let reason = error.to_string();
            self.finish_run(
                &control_key,
                AgentActivityStatus::Unknown,
                Some(reason.clone()),
            );
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason,
            });
        }
        let result = result.and_then(|output| {
            if let Some(error) = usage.failure() {
                return Err(parrot_agent_runtime::RuntimeError::Node {
                    node: context.node_id.clone(),
                    reason: error.to_string(),
                });
            }
            Ok(output)
        });
        let output = match result {
            Ok(result) => {
                // Convert before persisting Completed. A malformed AgentValue
                // must leave a Failed child record, otherwise recovery would
                // replay a terminal child whose orchestration output was never
                // accepted by the adapter.
                let output = match from_agent_value(result.output.clone()) {
                    Ok(output) => output,
                    Err(error) => {
                        let message = error.to_string();
                        if let Err(persistence_error) = guard
                            .mark(ChildRunStatus::Failed, None, Some(message.clone()))
                            .await
                        {
                            return Ok(terminal_persistence_unknown(
                                self,
                                &control_key,
                                &operation_id,
                                persistence_error,
                            ));
                        }
                        self.finish_run(
                            &control_key,
                            AgentActivityStatus::Failed,
                            Some(message.clone()),
                        );
                        return Err(NodeError::Failed(message));
                    }
                };
                if let Err(error) = guard
                    .mark(ChildRunStatus::Completed, Some(result.output), None)
                    .await
                {
                    return Ok(terminal_persistence_unknown(
                        self,
                        &control_key,
                        &operation_id,
                        error,
                    ));
                }
                self.finish_run(&control_key, AgentActivityStatus::Completed, None);
                let totals = usage.totals();
                let _ = self.receipt.set((
                    ResourceCost {
                        external_calls: totals.calls as u32,
                        bytes: totals.bytes,
                        cost_micros: totals.cost_micros,
                    },
                    result.steps,
                ));
                output
            }
            Err(error) => {
                let node_error = map_agent_error(error);
                if let Err(persistence_error) = guard
                    .mark(
                        if matches!(node_error, NodeError::Cancelled) {
                            ChildRunStatus::Cancelled
                        } else {
                            ChildRunStatus::Failed
                        },
                        None,
                        Some(node_error.to_string()),
                    )
                    .await
                {
                    return Ok(terminal_persistence_unknown(
                        self,
                        &control_key,
                        &operation_id,
                        persistence_error,
                    ));
                }
                let status = if matches!(node_error, NodeError::Cancelled) {
                    AgentActivityStatus::Cancelled
                } else {
                    AgentActivityStatus::Failed
                };
                self.finish_run(&control_key, status, Some(node_error.to_string()));
                if let Ok(parrot_orchestration_runtime::ResolutionProof::Stopped {
                    cause,
                    metering: Some(meter),
                }) = self.resolution_proof(node, &context, &operation_id).await
                {
                    if self.receipt.set(meter).is_ok() {
                        return Ok(recovery::stopped_outcome(cause));
                    }
                }
                return Err(node_error);
            }
        };
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
}

fn map_agent_error(error: parrot_agent_runtime::RuntimeError) -> NodeError {
    match error {
        parrot_agent_runtime::RuntimeError::Cancelled(_) => NodeError::Cancelled,
        e @ (parrot_agent_runtime::RuntimeError::StepBudgetExceeded
        | parrot_agent_runtime::RuntimeError::WallTimeExceeded
        | parrot_agent_runtime::RuntimeError::InvalidInput(_)
        | parrot_agent_runtime::RuntimeError::Graph(_)) => {
            NodeError::NonRetryable(AgentActivityError::Agent(e.to_string()).to_string())
        }
        error => NodeError::Failed(AgentActivityError::Agent(error.to_string()).to_string()),
    }
}

fn is_terminal_child_status(status: &ChildRunStatus) -> bool {
    matches!(
        status,
        ChildRunStatus::Completed | ChildRunStatus::Failed | ChildRunStatus::Cancelled
    )
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// A URI may resolve to different revisions or representations in one request.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct MediaAuthorization {
    tenant: String,
    uri: String,
    media_type: String,
    metadata: BTreeMap<String, String>,
}

fn to_agent_value(
    value: OrchestrationValue,
    tenant_id: &str,
    media_uri_policy: Option<&MediaUriPolicy>,
    authorized_media: &BTreeMap<MediaAuthorization, MediaRef>,
) -> Result<AgentValue, AgentActivityError> {
    Ok(match value {
        OrchestrationValue::Null => AgentValue::Null,
        OrchestrationValue::Bool(v) => AgentValue::Bool(v),
        OrchestrationValue::Integer(v) => AgentValue::Integer(v),
        OrchestrationValue::Number(v) if v.is_finite() => AgentValue::Float(v),
        OrchestrationValue::Number(_) => {
            return Err(AgentActivityError::Conversion("non-finite number".into()))
        }
        OrchestrationValue::Text(v) => AgentValue::Text(v),
        OrchestrationValue::Bytes(v) => AgentValue::Bytes(v),
        OrchestrationValue::Media(v) => {
            let media_type = v.media_type.clone();
            let media = match (v.uri, v.bytes, v.reference) {
                (_, _, Some(reference)) => parrot_agent_core::MediaRef {
                    source: parrot_agent_core::MediaSource::Reference {
                        namespace: reference.namespace,
                        key: reference.key,
                    },
                    media_type,
                    size_bytes: metadata_u64(&v.metadata, "size_bytes"),
                    duration_ms: metadata_u64(&v.metadata, "duration_ms"),
                    width: metadata_u64(&v.metadata, "width")
                        .and_then(|value| u32::try_from(value).ok()),
                    height: metadata_u64(&v.metadata, "height")
                        .and_then(|value| u32::try_from(value).ok()),
                    checksum: metadata_checksum(&v.metadata),
                    version: v.metadata.get("version").cloned(),
                    expires_at_ms: metadata_u64(&v.metadata, "expires_at_ms"),
                },
                (Some(uri), _, None) => {
                    if let Some(authorized) = authorized_media.get(&MediaAuthorization {
                        tenant: tenant_id.into(),
                        uri: uri.clone(),
                        media_type: media_type.clone(),
                        metadata: v.metadata.clone(),
                    }) {
                        return Ok(AgentValue::Media(authorized.clone()));
                    }
                    let allowed = media_uri_policy
                        .map(|policy| policy(tenant_id, &uri))
                        .unwrap_or(false);
                    if !allowed {
                        return Err(AgentActivityError::Conversion(
                            "media URI is not validated by the tenant MediaStore policy".into(),
                        ));
                    }
                    parrot_agent_core::MediaRef {
                        source: parrot_agent_core::MediaSource::Uri {
                            value: uri,
                            allowlisted: true,
                        },
                        media_type,
                        size_bytes: metadata_u64(&v.metadata, "size_bytes"),
                        duration_ms: metadata_u64(&v.metadata, "duration_ms"),
                        width: metadata_u64(&v.metadata, "width")
                            .and_then(|value| u32::try_from(value).ok()),
                        height: metadata_u64(&v.metadata, "height")
                            .and_then(|value| u32::try_from(value).ok()),
                        checksum: None,
                        version: v.metadata.get("version").cloned(),
                        expires_at_ms: metadata_u64(&v.metadata, "expires_at_ms"),
                    }
                }
                (None, Some(bytes), None) => parrot_agent_core::MediaRef::inline(media_type, bytes),
                (None, None, None) => {
                    return Err(AgentActivityError::Conversion(
                        "media has neither uri nor bytes".into(),
                    ))
                }
            };
            media
                .validate(parrot_agent_core::MediaLimits::default())
                .map_err(|error| AgentActivityError::Conversion(error.to_string()))?;
            AgentValue::Media(media)
        }
        OrchestrationValue::List(v) => AgentValue::List(
            v.into_iter()
                .map(|value| to_agent_value(value, tenant_id, media_uri_policy, authorized_media))
                .collect::<Result<_, _>>()?,
        ),
        OrchestrationValue::Map(v) => AgentValue::Map(
            v.into_iter()
                .map(|(key, value)| {
                    Ok((
                        key,
                        to_agent_value(value, tenant_id, media_uri_policy, authorized_media)?,
                    ))
                })
                .collect::<Result<_, AgentActivityError>>()?,
        ),
    })
}

async fn authorize_media_values(
    value: &OrchestrationValue,
    tenant_id: &str,
    store: &dyn MediaStore,
    authorized: &mut BTreeMap<MediaAuthorization, MediaRef>,
) -> Result<(), AgentActivityError> {
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        match value {
            OrchestrationValue::Media(media) => {
                if let Some(uri) = &media.uri {
                    let resolved = store
                        .authorize_uri(tenant_id, uri, &media.media_type, &media.metadata)
                        .await
                        .map_err(|error| AgentActivityError::Conversion(error.to_string()))?;
                    resolved
                        .validate(parrot_agent_core::MediaLimits::default())
                        .map_err(|error| AgentActivityError::Conversion(error.to_string()))?;
                    authorized.insert(
                        MediaAuthorization {
                            tenant: tenant_id.into(),
                            uri: uri.clone(),
                            media_type: media.media_type.clone(),
                            metadata: media.metadata.clone(),
                        },
                        resolved,
                    );
                }
            }
            OrchestrationValue::List(values) => pending.extend(values),
            OrchestrationValue::Map(values) => pending.extend(values.values()),
            _ => {}
        }
    }
    Ok(())
}

fn metadata_u64(metadata: &BTreeMap<String, String>, key: &str) -> Option<u64> {
    metadata.get(key).and_then(|value| value.parse().ok())
}

fn metadata_checksum(metadata: &BTreeMap<String, String>) -> Option<[u8; 32]> {
    let value = metadata.get("sha256")?;
    if value.len() != 64 {
        return None;
    }
    let mut checksum = [0u8; 32];
    let (chunks, remainder) = value.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    for (index, chunk) in chunks.iter().enumerate() {
        checksum[index] = u8::from_str_radix(std::str::from_utf8(chunk).ok()?, 16).ok()?;
    }
    Some(checksum)
}

fn from_agent_value(value: AgentValue) -> Result<OrchestrationValue, AgentActivityError> {
    match value {
        AgentValue::Null => Ok(OrchestrationValue::Null),
        AgentValue::Bool(v) => Ok(OrchestrationValue::Bool(v)),
        AgentValue::Integer(v) => Ok(OrchestrationValue::Integer(v)),
        AgentValue::Float(v) if v.is_finite() => Ok(OrchestrationValue::Number(v)),
        AgentValue::Float(_) => Err(AgentActivityError::Conversion("non-finite float".into())),
        AgentValue::Text(v) | AgentValue::Symbol(v) => Ok(OrchestrationValue::Text(v)),
        AgentValue::Bytes(v) => Ok(OrchestrationValue::Bytes(v)),
        AgentValue::Media(v) => {
            let mut metadata = BTreeMap::new();
            if let Some(value) = v.size_bytes {
                metadata.insert("size_bytes".into(), value.to_string());
            }
            if let Some(value) = v.duration_ms {
                metadata.insert("duration_ms".into(), value.to_string());
            }
            if let Some(value) = v.width {
                metadata.insert("width".into(), value.to_string());
            }
            if let Some(value) = v.height {
                metadata.insert("height".into(), value.to_string());
            }
            if let Some(value) = v.checksum {
                metadata.insert(
                    "sha256".into(),
                    value.iter().map(|byte| format!("{byte:02x}")).collect(),
                );
            }
            Ok(OrchestrationValue::Media(
                parrot_orchestration_core::MediaValue {
                    media_type: v.media_type,
                    uri: match &v.source {
                        parrot_agent_core::MediaSource::Uri { value, .. } => Some(value.clone()),
                        _ => None,
                    },
                    bytes: match &v.source {
                        parrot_agent_core::MediaSource::Inline(data) => Some(data.clone()),
                        _ => None,
                    },
                    reference: match &v.source {
                        parrot_agent_core::MediaSource::Reference { namespace, key } => {
                            Some(MediaReference {
                                namespace: namespace.clone(),
                                key: key.clone(),
                            })
                        }
                        _ => None,
                    },
                    metadata,
                },
            ))
        }
        AgentValue::Reference { namespace, key } => Ok(OrchestrationValue::Map(
            [
                (
                    String::from("namespace"),
                    OrchestrationValue::Text(namespace),
                ),
                (String::from("key"), OrchestrationValue::Text(key)),
            ]
            .into_iter()
            .collect(),
        )),
        AgentValue::List(values) => Ok(OrchestrationValue::List(
            values
                .into_iter()
                .map(from_agent_value)
                .collect::<Result<_, _>>()?,
        )),
        AgentValue::Map(values) => Ok(OrchestrationValue::Map(
            values
                .into_iter()
                .map(|(key, value)| Ok((key, from_agent_value(value)?)))
                .collect::<Result<_, AgentActivityError>>()?,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use parrot_agent_core::{MediaError, MediaReader, MediaSource, MemoryMediaStore};
    use parrot_orchestration_core::MediaValue;

    #[test]
    fn poisoned_control_lock_is_recovered_without_panicking() {
        let controls = Arc::new(Mutex::new(BTreeMap::<String, AgentActivityControl>::new()));
        let poisoned = Arc::clone(&controls);
        let join = std::thread::spawn(move || {
            let _guard = poisoned.lock().expect("test lock acquisition");
            panic!("poison the control lock");
        })
        .join();
        assert!(join.is_err());

        let guard = lock_controls(&controls);
        assert!(guard.is_empty());
    }

    #[test]
    fn media_value_round_trips_without_losing_inline_bytes() {
        let value = OrchestrationValue::Media(MediaValue {
            media_type: "audio/wav".into(),
            uri: None,
            bytes: Some(vec![1, 2, 3]),
            reference: None,
            metadata: Default::default(),
        });
        let agent = to_agent_value(value.clone(), "tenant", None, &BTreeMap::new()).unwrap();
        assert!(matches!(agent, AgentValue::Media(_)));
        let round_trip = from_agent_value(agent).unwrap();
        let OrchestrationValue::Media(media) = round_trip else {
            panic!("expected media output");
        };
        assert_eq!(media.media_type, "audio/wav");
        assert_eq!(media.bytes, Some(vec![1, 2, 3]));
        assert_eq!(media.metadata.get("size_bytes"), Some(&"3".to_owned()));
        assert!(media.metadata.contains_key("sha256"));
    }

    #[test]
    fn media_reference_round_trips_without_uri_coercion() {
        let value = OrchestrationValue::Media(MediaValue {
            media_type: "image/png".into(),
            uri: None,
            bytes: None,
            reference: Some(MediaReference {
                namespace: "tenant-a".into(),
                key: "sha256:abc".into(),
            }),
            metadata: Default::default(),
        });
        let agent = to_agent_value(value.clone(), "tenant-a", None, &BTreeMap::new()).unwrap();
        let round_trip = from_agent_value(agent).unwrap();
        assert_eq!(round_trip, value);
    }

    struct AuthorizedStore {
        inner: MemoryMediaStore,
    }

    #[async_trait]
    impl MediaStore for AuthorizedStore {
        async fn put(&self, media_type: &str, data: Vec<u8>) -> Result<MediaRef, MediaError> {
            self.inner.put(media_type, data).await
        }

        async fn open(&self, media: &MediaRef) -> Result<MediaReader, MediaError> {
            self.inner.open(media).await
        }

        async fn delete(&self, media: &MediaRef) -> Result<(), MediaError> {
            self.inner.delete(media).await
        }

        async fn authorize_uri(
            &self,
            tenant_id: &str,
            uri: &str,
            media_type: &str,
            _metadata: &BTreeMap<String, String>,
        ) -> Result<MediaRef, MediaError> {
            if tenant_id != "tenant" || uri != "media://allowed" {
                return Err(MediaError::Unavailable);
            }
            Ok(MediaRef {
                source: MediaSource::Reference {
                    namespace: "tenant".into(),
                    key: "sha256:allowed".into(),
                },
                media_type: media_type.into(),
                size_bytes: Some(7),
                duration_ms: None,
                width: None,
                height: None,
                checksum: Some([7; 32]),
                version: None,
                expires_at_ms: None,
            })
        }
    }

    #[tokio::test]
    async fn media_authorizations_are_scoped_to_the_complete_request() {
        let store = AuthorizedStore {
            inner: MemoryMediaStore::default(),
        };
        let media = |mime: &str, revision: &str| {
            OrchestrationValue::Media(MediaValue {
                media_type: mime.into(),
                uri: Some("media://allowed".into()),
                bytes: None,
                reference: None,
                metadata: BTreeMap::from([("revision".into(), revision.into())]),
            })
        };
        let values = OrchestrationValue::List(vec![
            media("image/png", "1"),
            media("audio/mpeg", "1"),
            media("image/png", "2"),
        ]);
        let mut cache = BTreeMap::new();
        authorize_media_values(&values, "tenant", &store, &mut cache)
            .await
            .unwrap();
        assert_eq!(cache.len(), 3);
        assert!(to_agent_value(media("image/png", "1"), "other", None, &cache).is_err());
        assert!(to_agent_value(media("image/png", "3"), "tenant", None, &cache).is_err());
        let AgentValue::List(items) = to_agent_value(values, "tenant", None, &cache).unwrap()
        else {
            panic!("expected media list")
        };
        for (item, mime) in items.iter().zip(["image/png", "audio/mpeg", "image/png"]) {
            assert!(matches!(item, AgentValue::Media(media) if media.media_type == mime));
        }
    }

    #[tokio::test]
    async fn media_store_authorization_is_required_for_uri_values() {
        let store = AuthorizedStore {
            inner: MemoryMediaStore::default(),
        };
        let value = OrchestrationValue::Media(MediaValue {
            media_type: "image/png".into(),
            uri: Some("media://allowed".into()),
            bytes: None,
            reference: None,
            metadata: Default::default(),
        });
        let mut authorized = BTreeMap::new();
        authorize_media_values(&value, "tenant", &store, &mut authorized)
            .await
            .unwrap();
        let converted = to_agent_value(value, "tenant", None, &authorized).unwrap();
        assert!(matches!(
            converted,
            AgentValue::Media(MediaRef {
                source: MediaSource::Reference { .. },
                checksum: Some(checksum),
                ..
            }) if checksum == [7; 32]
        ));
    }
}
