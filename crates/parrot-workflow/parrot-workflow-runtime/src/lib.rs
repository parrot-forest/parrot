//! Workflow nodes and runtime adapter.

pub mod activity;
mod commands;
#[cfg(test)]
mod compensation_tests;
mod migration;
pub use migration::{
    DurableMigrationError, MigrationPlan, MigrationReceipt, WorkflowMigrationRequest,
};

#[cfg(test)]
extern crate tokio_orchestration as tokio;

use async_trait::async_trait;
use parrot_orchestration_core::{
    BudgetSnapshot, ExecutionProfile, NodeContext, NodeOutcome, NodeSpec, OrchestrationValue,
    SchemaDescriptor, SchemaKind, SchemaSource, WaitHandle,
};
use parrot_orchestration_runtime::{
    AcceptedInput, CancellationHandle, CheckpointStore, DurableRuntime, IdempotencyStore,
    InlineRuntime, NodeError, NodeExecutor, NodeRegistry, ResolutionProof, ResolutionStop,
    ResourceCost, RunCheckpoint, RunContextOverrides, RunResult, RuntimeError, TimerRecord,
    TimerStore,
};
use parrot_workflow_core::{
    CompensationEntry, CompensationStack, CompensationStateStore, ExternalEventInbox,
    HumanTaskRecord, HumanTaskStatus, HumanTaskStore, SubflowCompletionCommand, SubflowRecord,
    SubflowStatus, SubflowStore, WorkflowDefinition, ACTIVITY, COMPENSATION, HUMAN_TASK, SUBFLOW,
    TIMER, WAIT_EVENT,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use tokio_orchestration::sync::{Mutex, RwLock};

pub struct ActivityNode {
    executor: Arc<dyn NodeExecutor>,
    compensation_stack: Option<Arc<dyn CompensationStack>>,
}

impl ActivityNode {
    pub fn new(executor: Arc<dyn NodeExecutor>) -> Self {
        Self {
            executor,
            compensation_stack: None,
        }
    }

    pub fn with_compensation_stack(mut self, stack: Arc<dyn CompensationStack>) -> Self {
        self.compensation_stack = Some(stack);
        self
    }
}

#[async_trait]
impl NodeExecutor for ActivityNode {
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        let proof = self.executor.resolution_proof(node, ctx, operation).await?;
        if let ResolutionProof::Ready(output) | ResolutionProof::Metered { output, .. } = &proof {
            if !self.compensation_confirmed(node, ctx, output).await {
                return Ok(ResolutionProof::Pending);
            }
        }
        Ok(proof)
    }
    fn failed_child_usage(&self) -> Option<(ResourceCost, u32)> {
        self.executor.failed_child_usage()
    }
    async fn accepted_input(&self, ctx: &NodeContext) -> Result<AcceptedInput, NodeError> {
        self.executor.accepted_input(ctx).await
    }
    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        let receipt = self.executor.recover_attempt(node, ctx).await?;
        if let Some(NodeOutcome::Completed { output, .. }) = &receipt {
            if !self.compensation_confirmed(node, ctx, output).await {
                return Ok(None);
            }
        }
        Ok(receipt)
    }

    async fn confirm_stop(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        id: &str,
        proof: &ResolutionProof,
    ) -> Result<(), RuntimeError> {
        self.executor.confirm_stop(node, ctx, id, proof).await
    }

    async fn confirm_resolution(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        id: &str,
        output: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        self.executor
            .confirm_resolution(node, ctx, id, output)
            .await?;
        if !self.compensation_confirmed(node, ctx, output).await {
            return Err(RuntimeError::Unknown {
                node: node.id.clone(),
                operation_id: id.into(),
                reason: "missing matching compensation registration".into(),
            });
        }
        Ok(())
    }

    async fn input_receipt_id(&self, ctx: &NodeContext) -> Result<Option<String>, NodeError> {
        self.executor.input_receipt_id(ctx).await
    }

    fn interrupted_operation_id(&self, node: &NodeSpec, context: &NodeContext) -> Option<String> {
        self.executor
            .interrupted_operation_id(node, context)
            .or_else(|| {
                self.compensation_target(node)
                    .map(|_| Self::compensation_operation(context))
            })
    }

    async fn on_commit(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        self.executor.on_commit(node, context, output).await
    }

    async fn on_abort(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        self.executor.on_abort(node, context, output).await
    }

    fn bind_schemas(
        &self,
        schemas: Arc<parrot_orchestration_core::SchemaRegistry>,
    ) -> Result<Option<Arc<dyn NodeExecutor>>, RuntimeError> {
        Ok(self.executor.bind_schemas(schemas)?.map(|executor| {
            Arc::new(Self {
                executor,
                compensation_stack: self.compensation_stack.clone(),
            }) as Arc<dyn NodeExecutor>
        }))
    }

    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        Some(Arc::new(Self {
            executor: self.executor.child_attempt()?,
            compensation_stack: self.compensation_stack.clone(),
        }))
    }

    fn child_steps(&self) -> Option<u32> {
        self.executor.child_steps()
    }

    fn reservation(&self, node: &NodeSpec, context: &NodeContext) -> ResourceCost {
        self.executor.reservation(node, context)
    }

    fn usage(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        output: &OrchestrationValue,
        reserved: ResourceCost,
    ) -> ResourceCost {
        self.executor.usage(node, context, output, reserved)
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.check_compensation_scope(node, &context)?;
        let result = self.executor.execute(node, context.clone()).await?;
        Ok(self.record_compensation(node, &context, result).await)
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.check_compensation_scope(node, &context)?;
        let result = self
            .executor
            .execute_with_cancel(node, context.clone(), cancellation)
            .await?;
        Ok(self.record_compensation(node, &context, result).await)
    }
}

impl ActivityNode {
    fn check_compensation_scope(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<(), NodeError> {
        if node
            .metadata
            .contains_key("parrot.workflow.auto_compensation")
            && (self.compensation_stack.is_none() || ctx.tenant_id.trim().is_empty())
        {
            return Err(NodeError::NonRetryable(
                "automatic compensation requires a tenant and a stack".into(),
            ));
        }
        Ok(())
    }

    fn compensation_target<'a>(
        &'a self,
        node: &'a NodeSpec,
    ) -> Option<(&'a dyn CompensationStack, &'a str)> {
        let stack = self.compensation_stack.as_deref()?;
        let OrchestrationValue::Map(config) = &node.config else {
            return None;
        };
        let OrchestrationValue::Text(id) = config.get("compensation")? else {
            return None;
        };
        (!id.is_empty()).then_some((stack, id))
    }

    fn compensation_operation(context: &NodeContext) -> String {
        format!("{}:{}:compensation", context.run_id, context.step_id)
    }

    fn entry(
        context: &NodeContext,
        target: &str,
        output: &OrchestrationValue,
    ) -> CompensationEntry {
        CompensationEntry {
            source_activity_id: context.node_id.clone(),
            compensation_node_id: target.into(),
            input: output.clone(),
            completed_sequence: context.attempt as u64,
        }
    }

    async fn compensation_confirmed(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        output: &OrchestrationValue,
    ) -> bool {
        let Some((stack, target)) = self.compensation_target(node) else {
            return true;
        };
        stack
            .registered(
                &activity::HeartbeatActivity::key(ctx),
                &Self::entry(ctx, target, output),
            )
            .await
            .unwrap_or(false)
    }

    async fn record_compensation(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        outcome: NodeOutcome,
    ) -> NodeOutcome {
        let Some((stack, compensation_node_id)) = self.compensation_target(node) else {
            return outcome;
        };
        let NodeOutcome::Completed { output, .. } = &outcome else {
            return outcome;
        };
        if stack
            .register(
                activity::HeartbeatActivity::key(context),
                Self::entry(context, compensation_node_id, output),
            )
            .await
            .is_err()
        {
            // The activity has already succeeded. Retrying it to repair an
            // ambiguous stack write could repeat an external side effect.
            return NodeOutcome::Unknown {
                operation_id: self
                    .executor
                    .interrupted_operation_id(node, context)
                    .unwrap_or_else(|| Self::compensation_operation(context)),
                reason: "activity completed but compensation registration is unconfirmed".into(),
            };
        }
        outcome
    }
}

#[derive(Clone, Default)]
pub struct TimerNode {
    timer_store: Option<Arc<dyn TimerStore>>,
}

impl TimerNode {
    pub fn with_timer_store(mut self, timer_store: Arc<dyn TimerStore>) -> Self {
        self.timer_store = Some(timer_store);
        self
    }
}

#[async_trait]
impl NodeExecutor for TimerNode {
    fn interrupted_operation_id(&self, node: &NodeSpec, context: &NodeContext) -> Option<String> {
        self.timer_store
            .as_ref()
            .and_then(|_| parrot_workflow_core::timer_operation_id(node, context).ok())
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let duration_ms = match &node.config {
            OrchestrationValue::Map(map) => match map.get("duration_ms") {
                Some(OrchestrationValue::Integer(ms)) if *ms >= 0 => *ms as u64,
                _ => 0,
            },
            _ => 0,
        };
        if let Some(timer_store) = &self.timer_store {
            let timer_id = parrot_workflow_core::timer_operation_id(node, &context)
                .map_err(NodeError::NonRetryable)?;
            if let Err(error) = timer_store
                .schedule(TimerRecord {
                    timer_id: timer_id.clone(),
                    run_id: context.run_id,
                    due_unix_ms: now_unix_ms().saturating_add(duration_ms),
                })
                .await
            {
                return match error {
                    // A committed timer can still be delivered. Bind resolution
                    // to its public id, never to a backend transaction id.
                    parrot_orchestration_runtime::DurableError::Unknown { .. } => {
                        Ok(NodeOutcome::Unknown {
                            operation_id: timer_id,
                            reason: "timer scheduling acknowledgement unavailable".into(),
                        })
                    }
                    other => Err(NodeError::Failed(other.to_string())),
                };
            }
            return Ok(NodeOutcome::Waiting(WaitHandle {
                key: timer_id,
                reason: "durable timer is waiting for scheduler delivery".into(),
            }));
        }
        tokio_orchestration::time::sleep(Duration::from_millis(duration_ms)).await;
        Ok(NodeOutcome::Completed {
            output: context.input,
            state_patch: None,
        })
    }
}

#[derive(Clone)]
pub struct WaitEventNode {
    pub event_type: String,
    pub correlation_key: String,
    pub inbox: Option<Arc<dyn ExternalEventInbox>>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct EventClaimKey {
    inbox: usize,
    application: String,
    runtime: String,
    version: u64,
    tenant: String,
    run: String,
    node: String,
    step: String,
    attempt: u32,
}

type ClaimSlot = Arc<Mutex<Option<parrot_workflow_core::ExternalEventClaim>>>;
type EventClaims = BTreeMap<EventClaimKey, (std::sync::Weak<dyn ExternalEventInbox>, ClaimSlot)>;

fn pending_event_claims() -> &'static std::sync::Mutex<EventClaims> {
    static CLAIMS: OnceLock<std::sync::Mutex<EventClaims>> = OnceLock::new();
    CLAIMS.get_or_init(Default::default)
}

// Do not hold the directory lock across user inbox calls. The weak owner keeps
// the allocation identity unique without retaining a discarded inbox.
struct ClaimAccess {
    key: EventClaimKey,
    slot: ClaimSlot,
}

impl Drop for ClaimAccess {
    fn drop(&mut self) {
        let mut claims = pending_event_claims()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if Arc::strong_count(&self.slot) == 2
            && self.slot.try_lock().is_ok_and(|value| value.is_none())
        {
            claims.remove(&self.key);
        }
    }
}

impl WaitEventNode {
    pub fn with_inbox(mut self, inbox: Arc<dyn ExternalEventInbox>) -> Self {
        self.inbox = Some(inbox);
        self
    }

    fn wait_key(node_id: &str, event_type: &str, correlation_key: &str) -> String {
        format!("{node_id}:{event_type}:{correlation_key}")
    }

    fn claim_access(inbox: &Arc<dyn ExternalEventInbox>, context: &NodeContext) -> ClaimAccess {
        let key = EventClaimKey {
            inbox: Arc::as_ptr(inbox) as *const () as usize,
            application: context.application_id.clone(),
            runtime: context.runtime_id.clone(),
            version: context.flow_version,
            tenant: context.tenant_id.clone(),
            run: context.run_id.clone(),
            node: context.node_id.clone(),
            step: context.step_id.clone(),
            attempt: context.attempt,
        };
        let mut claims = pending_event_claims()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        claims.retain(|_, (owner, _)| owner.strong_count() != 0);
        let slot = claims
            .entry(key.clone())
            .or_insert_with(|| (Arc::downgrade(inbox), ClaimSlot::default()))
            .1
            .clone();
        ClaimAccess { key, slot }
    }

    async fn finish_claim(&self, context: &NodeContext, committed: bool) -> Result<(), NodeError> {
        let Some(inbox) = &self.inbox else {
            return Ok(());
        };
        let access = Self::claim_access(inbox, context);
        let mut slot = access.slot.lock().await;
        let Some(claim) = slot.as_ref() else {
            return Ok(());
        };
        if committed {
            inbox.ack(claim).await.map_err(|error| {
                NodeError::Failed(format!(
                    "external event acknowledgement failed after checkpoint commit: {error}"
                ))
            })?;
        } else {
            inbox.nack(claim).await.map_err(|error| {
                NodeError::Failed(format!("external event claim release failed: {error}"))
            })?;
        }
        *slot = None;
        Ok(())
    }
}

#[async_trait]
impl NodeExecutor for WaitEventNode {
    async fn input_receipt_id(&self, ctx: &NodeContext) -> Result<Option<String>, NodeError> {
        Ok(self.accepted_input(ctx).await?.receipt_id)
    }

    async fn accepted_input(&self, ctx: &NodeContext) -> Result<AcceptedInput, NodeError> {
        let Some(inbox) = &self.inbox else {
            return Ok(AcceptedInput::default());
        };
        let access = Self::claim_access(inbox, ctx);
        let slot = access.slot.lock().await;
        let claim = slot
            .as_ref()
            .ok_or_else(|| NodeError::NonRetryable("missing wait event claim".into()))?;
        Ok(AcceptedInput {
            receipt_id: inbox.receipt_id(claim),
            event_type: Some(claim.event.event_type.clone()),
        })
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let (event_type, correlation_key) = match &node.config {
            OrchestrationValue::Map(map) => (
                match map.get("event_type") {
                    Some(OrchestrationValue::Text(value)) => value.clone(),
                    _ => self.event_type.clone(),
                },
                match map.get("correlation_key") {
                    Some(OrchestrationValue::Text(value)) => value.clone(),
                    _ => self.correlation_key.clone(),
                },
            ),
            _ => (self.event_type.clone(), self.correlation_key.clone()),
        };
        if correlation_key.starts_with(commands::EVENT_ROUTE_PREFIX) {
            return Err(NodeError::NonRetryable(
                "reserved workflow event correlation key".into(),
            ));
        }
        if let Some(inbox) = &self.inbox {
            let access = Self::claim_access(inbox, &context);
            let mut slot = access.slot.lock().await;
            if slot
                .as_ref()
                .is_some_and(|claim| claim.expires_unix_ms <= now_unix_ms())
            {
                *slot = None;
            }
            if slot.is_none() {
                *slot = inbox
                    .claim_for_step(&context, &event_type, &correlation_key)
                    .await
                    .map_err(NodeError::Failed)?;
            }
            if let Some(claim) = slot.as_ref() {
                let event = &claim.event;
                if event.tenant_id != context.tenant_id
                    || event.event_type != event_type
                    || event.correlation_key != correlation_key
                    || claim.expires_unix_ms <= now_unix_ms()
                {
                    return Err(NodeError::Failed(
                        "external event scope or expiry mismatch".into(),
                    ));
                }
                return Ok(NodeOutcome::Completed {
                    output: event.payload.clone(),
                    state_patch: None,
                });
            }
        }
        Ok(NodeOutcome::Waiting(WaitHandle {
            key: Self::wait_key(&node.id, &event_type, &correlation_key),
            reason: format!("waiting for {}", event_type),
        }))
    }

    async fn on_commit(
        &self,
        _node: &NodeSpec,
        context: &NodeContext,
        _output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        self.finish_claim(context, true).await
    }

    async fn on_abort(
        &self,
        _node: &NodeSpec,
        context: &NodeContext,
        _output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        self.finish_claim(context, false).await
    }
}

#[derive(Clone)]
pub struct HumanTaskNode {
    pub task_id: String,
    pub store: Option<Arc<dyn HumanTaskStore>>,
}

impl HumanTaskNode {
    pub fn with_store(mut self, store: Arc<dyn HumanTaskStore>) -> Self {
        self.store = Some(store);
        self
    }
}

pub struct SubflowNode {
    independent: bool,
    receipt: OnceLock<(ResourceCost, Option<u32>)>,
    runtime: Arc<WorkflowRuntime>,
    relationships: Option<Arc<dyn SubflowStore>>,
    versions: Option<Arc<WorkflowVersionRegistry>>,
}

impl SubflowNode {
    pub fn new(runtime: Arc<WorkflowRuntime>) -> Self {
        Self {
            independent: false,
            receipt: OnceLock::new(),
            runtime,
            relationships: None,
            versions: None,
        }
    }

    pub fn with_relationship_store(mut self, store: Arc<dyn SubflowStore>) -> Self {
        self.independent = false;
        self.relationships = Some(store);
        self
    }

    /// A separate worker owns the child. No child code executes in the parent.
    pub fn with_independent_store(mut self, store: Arc<dyn SubflowStore>) -> Self {
        self.independent = true;
        self.relationships = Some(store);
        self
    }

    /// Binds a version registry used to resolve the exact child workflow
    /// declared by a lowered `SubflowSpec`. The fallback runtime remains
    /// available for legacy graphs whose node config has no target identity.
    pub fn with_version_registry(mut self, registry: Arc<WorkflowVersionRegistry>) -> Self {
        self.versions = Some(registry);
        self
    }
}

#[async_trait]
impl NodeExecutor for SubflowNode {
    fn failed_child_usage(&self) -> Option<(ResourceCost, u32)> {
        let (usage, steps) = self.receipt.get()?;
        Some((*usage, (*steps)?))
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        let operation = format!("{}/subflow/{}", ctx.run_id, ctx.node_id);
        Ok(match self.resolution_proof(node, ctx, &operation).await? {
            ResolutionProof::Ready(output) | ResolutionProof::Metered { output, .. } => {
                Some(NodeOutcome::Completed {
                    output,
                    state_patch: None,
                })
            }
            ResolutionProof::Pending => Some(NodeOutcome::Unknown {
                operation_id: operation,
                reason: "child receipt pending".into(),
            }),
            ResolutionProof::External => None,
            ResolutionProof::Stopped { cause, .. } => Some(match cause {
                ResolutionStop::Failed(message) => {
                    NodeOutcome::Failed(parrot_orchestration_core::NodeFailure {
                        code: "workflow.subflow.failed".into(),
                        message,
                        retryable: false,
                    })
                }
                ResolutionStop::Cancelled => NodeOutcome::Cancelled,
            }),
        })
    }
    async fn resolution_proof(
        &self,
        _node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        let Some(store) = &self.relationships else {
            return Ok(ResolutionProof::External);
        };
        store
            .validate_parent(ctx)
            .map_err(RuntimeError::InvalidInput)?;
        if operation != format!("{}/subflow/{}", ctx.run_id, ctx.node_id) {
            return Err(RuntimeError::InvalidInput("wrong child operation".into()));
        }
        let Some(record) = store
            .get(operation)
            .await
            .map_err(RuntimeError::InvalidInput)?
        else {
            return Ok(ResolutionProof::Pending);
        };
        record
            .validate_for(operation)
            .map_err(RuntimeError::InvalidInput)?;
        if record.parent_run_id != ctx.run_id
            || record.parent_node_id != ctx.node_id
            || record.parent_budget_version != ctx.state.version
        {
            return Err(RuntimeError::InvalidInput("wrong child receipt".into()));
        }
        match (record.status, record.result, record.error) {
            (SubflowStatus::Completed, Some(output), None) => {
                Ok(match (record.usage, record.child_steps) {
                    (Some(usage), Some(steps)) => ResolutionProof::Metered {
                        output,
                        usage,
                        steps,
                    },
                    _ => ResolutionProof::Ready(output),
                })
            }
            (status @ (SubflowStatus::Failed | SubflowStatus::Cancelled), None, Some(reason))
                if !reason.trim().is_empty() =>
            {
                Ok(ResolutionProof::Stopped {
                    cause: if status == SubflowStatus::Failed {
                        ResolutionStop::Failed(reason)
                    } else {
                        ResolutionStop::Cancelled
                    },
                    metering: record.usage.zip(record.child_steps),
                })
            }
            _ => Ok(ResolutionProof::Pending),
        }
    }
    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        Some(Arc::new(Self {
            independent: self.independent,
            receipt: OnceLock::new(),
            runtime: self.runtime.clone(),
            relationships: self.relationships.clone(),
            versions: self.versions.clone(),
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
        self.receipt.get().and_then(|r| r.1)
    }

    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        Some(format!("{}/subflow/{}", ctx.run_id, ctx.node_id))
    }

    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(_node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let child_run_id = format!("{}/subflow/{}", context.run_id, context.node_id);
        // Reconciliation must still work after the child deployment is retired.
        if let Some(store) = &self.relationships {
            store
                .validate_parent(&context)
                .map_err(NodeError::NonRetryable)?;
            if let Some(record) = store.get(&child_run_id).await.map_err(NodeError::Failed)? {
                return self.recover_existing(record, &context, child_run_id);
            }
        }
        let (child_runtime, child_input) = self.resolve_target(node, &context).await?;
        let delegated = context
            .capabilities
            .delegated()
            .map_err(|e| NodeError::NonRetryable(e.to_string()))?;
        let mut relationship = SubflowRecord {
            child_steps: None,
            parent_run_id: context.run_id.clone(),
            parent_node_id: context.node_id.clone(),
            child_run_id: child_run_id.clone(),
            parent_budget_version: context.state.version,
            status: SubflowStatus::Running,
            error: None,
            result: None,
            usage: None,
        };
        if let Some(store) = &self.relationships {
            if self.independent {
                if cancellation.is_cancelled() {
                    return Err(NodeError::Cancelled);
                }
                let start = parrot_workflow_core::SubflowStart {
                    parent: context.clone(),
                    flow: child_runtime.inline_runtime().flow().clone(),
                    input: child_input,
                };
                return match store.schedule(relationship, start).await {
                    Ok(record) => self.recover_existing(record, &context, child_run_id),
                    Err(reason) => Ok(NodeOutcome::Unknown {
                        operation_id: child_run_id,
                        reason,
                    }),
                };
            }
            let (record, acquired) = store
                .claim_start(relationship.clone())
                .await
                .map_err(NodeError::NonRetryable)?;
            if !acquired {
                return self.recover_existing(record, &context, child_run_id);
            }
        }
        let mut budget = context.budget;
        // The synchronous child replaces the parent task in the same worker slot.
        budget.release_concurrency();
        let policy = &child_runtime.inline_runtime().flow().policies;
        budget.max_steps = budget.steps_remaining().min(policy.max_steps);
        budget.consumed_steps = 0;
        budget.max_wall_time_ms = budget
            .max_wall_time_ms
            .saturating_sub(budget.consumed_wall_time_ms)
            .min(policy.max_wall_time_ms);
        budget.consumed_wall_time_ms = 0;
        let mut failed_usage = None;
        let result = child_runtime
            .inline_runtime()
            .run_metered_with_failure(
                child_run_id.clone(),
                child_input,
                cancellation,
                false,
                budget,
                RunContextOverrides {
                    tenant_id: context.tenant_id,
                    trace: context.trace,
                    deadline_unix_ms: context.deadline_unix_ms,
                    capabilities: Some(delegated),
                    fencing_token: 0,
                    initial_state: Some(context.state.value),
                    metadata: context.metadata,
                },
                &mut failed_usage,
            )
            .await;
        let result = match result {
            Ok((result, usage)) => {
                if let Some(store) = &self.relationships {
                    relationship.status = SubflowStatus::Completed;
                    relationship.result = Some(result.output.clone());
                    relationship.usage = Some(usage);
                    relationship.child_steps = Some(result.steps);
                    if let Err(error) = store.update(relationship).await {
                        return Ok(NodeOutcome::Unknown {
                            operation_id: child_run_id,
                            reason: format!("child completion was not confirmed: {error}"),
                        });
                    }
                }
                let _ = self.receipt.set((usage, Some(result.steps)));
                result
            }
            Err(
                error @ (RuntimeError::Unknown { .. }
                | RuntimeError::Waiting { .. }
                | RuntimeError::Suspended { .. }),
            ) => {
                return Ok(NodeOutcome::Unknown {
                    operation_id: child_run_id,
                    reason: error.to_string(),
                });
            }
            Err(error) => {
                if let Some(store) = &self.relationships {
                    let write = if let Some((usage, steps)) = failed_usage {
                        // The terminal record is immutable. Store its charge in
                        // the same write, before exposing the failure to a parent.
                        relationship.status = SubflowStatus::Failed;
                        relationship.error = Some(error.to_string());
                        relationship.usage = Some(usage);
                        relationship.child_steps = Some(steps);
                        store.update(relationship).await
                    } else {
                        let command = if matches!(error, RuntimeError::Cancelled(_)) {
                            SubflowCompletionCommand::Cancelled {
                                child_run_id: child_run_id.clone(),
                                reason: error.to_string(),
                            }
                        } else {
                            SubflowCompletionCommand::Failed {
                                child_run_id: child_run_id.clone(),
                                error: error.to_string(),
                            }
                        };
                        store.apply_completion(command).await
                    };
                    if let Err(reason) = write {
                        return Ok(NodeOutcome::Unknown {
                            operation_id: child_run_id,
                            reason,
                        });
                    }
                }
                return if matches!(error, RuntimeError::Cancelled(_)) {
                    Err(NodeError::Cancelled)
                } else if matches!(error, RuntimeError::NodeFailed { .. }) {
                    if let Some((usage, steps)) = failed_usage {
                        let _ = self.receipt.set((usage, Some(steps)));
                    }
                    Ok(NodeOutcome::Failed(
                        parrot_orchestration_core::NodeFailure {
                            code: "workflow.subflow.failed".into(),
                            message: error.to_string(),
                            retryable: false,
                        },
                    ))
                } else {
                    Err(NodeError::Failed(error.to_string()))
                };
            }
        };
        Ok(NodeOutcome::Completed {
            output: result.output,
            state_patch: None,
        })
    }
}

impl SubflowNode {
    fn recover_existing(
        &self,
        relationship: SubflowRecord,
        context: &NodeContext,
        child_run_id: String,
    ) -> Result<NodeOutcome, NodeError> {
        relationship
            .validate_for(&child_run_id)
            .map_err(NodeError::NonRetryable)?;
        if relationship.parent_run_id != context.run_id
            || relationship.parent_node_id != context.node_id
            || relationship.parent_budget_version != context.state.version
        {
            return Err(NodeError::NonRetryable(
                "subflow identity or budget version mismatch".into(),
            ));
        }
        match relationship.status {
            SubflowStatus::Completed => {
                if let Some(usage) = relationship.usage {
                    let _ = self.receipt.set((usage, relationship.child_steps));
                }
                let Some(output) = relationship.result else {
                    return Err(NodeError::Failed(
                        "completed subflow record has no result".into(),
                    ));
                };
                Ok(NodeOutcome::Completed {
                    output,
                    state_patch: None,
                })
            }
            SubflowStatus::Failed => {
                if let (Some(usage), Some(steps)) = (relationship.usage, relationship.child_steps) {
                    let _ = self.receipt.set((usage, Some(steps)));
                }
                Ok(NodeOutcome::Failed(
                    parrot_orchestration_core::NodeFailure {
                        code: "workflow.subflow.failed".into(),
                        message: relationship
                            .error
                            .unwrap_or_else(|| "child workflow failed".into()),
                        retryable: false,
                    },
                ))
            }
            SubflowStatus::Cancelled => Ok(NodeOutcome::Cancelled),
            SubflowStatus::Running => {
                if relationship.usage.is_some()
                    || relationship.child_steps.is_some()
                    || relationship.result.is_some()
                    || relationship.error.is_some()
                {
                    return Err(NodeError::Failed(
                        "running subflow record has inconsistent terminal fields".into(),
                    ));
                }
                if self.independent {
                    return Ok(NodeOutcome::Waiting(WaitHandle {
                        key: child_run_id,
                        reason: "awaiting independent child".into(),
                    }));
                }
                Ok(NodeOutcome::Unknown {
                    operation_id: child_run_id,
                    reason: "child workflow is already running and requires reconciliation".into(),
                })
            }
        }
    }

    async fn resolve_target(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
    ) -> Result<(Arc<WorkflowRuntime>, OrchestrationValue), NodeError> {
        let OrchestrationValue::Map(config) = &node.config else {
            return Ok((self.runtime.clone(), context.input.clone()));
        };
        let Some(OrchestrationValue::Text(workflow_id)) = config.get("workflow_id") else {
            return Ok((self.runtime.clone(), context.input.clone()));
        };
        let Some(OrchestrationValue::Text(version_text)) = config.get("workflow_version") else {
            return Err(NodeError::NonRetryable(
                "subflow workflow_version is missing".into(),
            ));
        };
        let workflow_version = version_text.parse::<u64>().map_err(|_| {
            NodeError::NonRetryable("subflow workflow_version is not a valid integer".into())
        })?;
        let runtime = if let Some(registry) = &self.versions {
            registry
                .resolve(workflow_id, workflow_version)
                .await
                .ok_or_else(|| {
                    NodeError::NonRetryable(format!(
                        "subflow target {workflow_id}@{workflow_version} is not registered"
                    ))
                })?
        } else {
            if self.runtime.definition().id != *workflow_id
                || self.runtime.definition().version != workflow_version
            {
                return Err(NodeError::NonRetryable(format!(
                    "subflow target {workflow_id}@{workflow_version} does not match bound runtime"
                )));
            }
            self.runtime.clone()
        };
        let input = match config.get("input") {
            Some(OrchestrationValue::Null) | None => context.input.clone(),
            Some(value) => value.clone(),
        };
        Ok((runtime, input))
    }
}

pub struct CompensationNode {
    executor: ActivityNode,
}

mod compensation;
pub use compensation::{CompensationReport, CompensationRunner};
pub use parrot_workflow_core::compensation::{CompensationFailure, CompensationFailurePolicy};

impl CompensationNode {
    pub fn new(executor: Arc<dyn NodeExecutor>) -> Self {
        Self {
            executor: ActivityNode::new(executor),
        }
    }
}

#[async_trait]
impl NodeExecutor for CompensationNode {
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        self.executor.resolution_proof(node, ctx, operation).await
    }

    fn failed_child_usage(&self) -> Option<(ResourceCost, u32)> {
        self.executor.failed_child_usage()
    }

    async fn accepted_input(&self, ctx: &NodeContext) -> Result<AcceptedInput, NodeError> {
        self.executor.accepted_input(ctx).await
    }
    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        self.executor.recover_attempt(node, ctx).await
    }

    async fn confirm_stop(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        id: &str,
        proof: &ResolutionProof,
    ) -> Result<(), RuntimeError> {
        self.executor.confirm_stop(node, ctx, id, proof).await
    }

    async fn confirm_resolution(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        id: &str,
        output: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        self.executor
            .confirm_resolution(node, ctx, id, output)
            .await
    }

    async fn input_receipt_id(&self, ctx: &NodeContext) -> Result<Option<String>, NodeError> {
        self.executor.input_receipt_id(ctx).await
    }

    fn interrupted_operation_id(&self, node: &NodeSpec, context: &NodeContext) -> Option<String> {
        self.executor.interrupted_operation_id(node, context)
    }

    async fn on_commit(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        self.executor.on_commit(node, context, output).await
    }

    async fn on_abort(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        output: &OrchestrationValue,
    ) -> Result<(), NodeError> {
        self.executor.on_abort(node, context, output).await
    }

    fn bind_schemas(
        &self,
        schemas: Arc<parrot_orchestration_core::SchemaRegistry>,
    ) -> Result<Option<Arc<dyn NodeExecutor>>, RuntimeError> {
        self.executor.bind_schemas(schemas)
    }

    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        self.executor.child_attempt()
    }

    fn child_steps(&self) -> Option<u32> {
        self.executor.child_steps()
    }

    fn reservation(&self, node: &NodeSpec, context: &NodeContext) -> ResourceCost {
        self.executor.reservation(node, context)
    }

    fn usage(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        output: &OrchestrationValue,
        reserved: ResourceCost,
    ) -> ResourceCost {
        self.executor.usage(node, context, output, reserved)
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.executor.execute(node, context).await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        self.executor
            .execute_with_cancel(node, context, cancellation)
            .await
    }
}

#[async_trait]
impl NodeExecutor for HumanTaskNode {
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        self.proof(node, ctx, operation, &Default::default()).await
    }
    fn bind_schemas(
        &self,
        schemas: Arc<parrot_orchestration_core::SchemaRegistry>,
    ) -> Result<Option<Arc<dyn NodeExecutor>>, RuntimeError> {
        Ok(Some(Arc::new(BoundHumanTask(self.clone(), schemas))))
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_registered(node, context, &Default::default(), true)
            .await
    }
}

struct BoundHumanTask(
    HumanTaskNode,
    Arc<parrot_orchestration_core::SchemaRegistry>,
);

#[async_trait]
impl NodeExecutor for BoundHumanTask {
    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        if self.0.store.is_none() {
            return Ok(None);
        }
        self.0
            .execute_registered(node, ctx.clone(), &self.1, false)
            .await
            .map(Some)
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))
    }
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        self.0.proof(node, ctx, operation, &self.1).await
    }
    fn bind_schemas(
        &self,
        schemas: Arc<parrot_orchestration_core::SchemaRegistry>,
    ) -> Result<Option<Arc<dyn NodeExecutor>>, RuntimeError> {
        self.0.bind_schemas(schemas)
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.0
            .execute_registered(node, context, &self.1, true)
            .await
    }
}

impl HumanTaskNode {
    async fn proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
        schemas: &parrot_orchestration_core::SchemaRegistry,
    ) -> Result<ResolutionProof, RuntimeError> {
        if self.store.is_none() {
            return Ok(ResolutionProof::External);
        }
        if Self::task_key(node, ctx, &self.task_id).map_err(RuntimeError::InvalidInput)?
            != operation
        {
            return Err(RuntimeError::InvalidInput(
                "wrong approval operation".into(),
            ));
        }
        match self
            .execute_registered(node, ctx.clone(), schemas, false)
            .await
            .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?
        {
            NodeOutcome::Completed { output, .. } => Ok(ResolutionProof::Ready(output)),
            NodeOutcome::Cancelled => {
                if let Some(store) = &self.store {
                    if store
                        .run_cancelled(operation)
                        .await
                        .map_err(RuntimeError::InvalidInput)?
                    {
                        return Ok(ResolutionProof::Stopped {
                            cause: ResolutionStop::Cancelled,
                            metering: None,
                        });
                    }
                }
                Ok(ResolutionProof::Pending)
            }
            _ => Ok(ResolutionProof::Pending),
        }
    }

    fn task_key(node: &NodeSpec, ctx: &NodeContext, fallback: &str) -> Result<String, String> {
        use sha2::{Digest, Sha256};
        let OrchestrationValue::Map(map) = &node.config else {
            return Ok(fallback.to_owned());
        };
        let id = match map.get("task_id") {
            Some(OrchestrationValue::Text(id)) if !id.trim().is_empty() => id.as_str(),
            None => fallback,
            _ => return Err("invalid approval task id".into()),
        };
        match map.get("task_scope") {
            None => return Ok(id.to_owned()),
            Some(OrchestrationValue::Text(scope)) if scope == "step" => {}
            _ => return Err("invalid approval task scope".into()),
        }
        // Length framing keeps identifiers unambiguous. The bounded key fits
        // encoded file names. Retries of the same step reuse the admission.
        let mut digest = Sha256::new();
        digest.update(b"parrot.workflow.approval.v1");
        digest.update(ctx.flow_version.to_be_bytes());
        for field in [
            ctx.application_id.as_str(),
            &ctx.runtime_id,
            &ctx.tenant_id,
            &ctx.run_id,
            &ctx.node_id,
            &ctx.step_id,
            id,
        ] {
            if field.trim().is_empty() {
                return Err("missing step-scoped approval identity".into());
            }
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field.as_bytes());
        }
        Ok(format!("approval-v1-{:x}", digest.finalize()))
    }

    fn initial_task(task_id: &str, node: &NodeSpec, context: &NodeContext) -> HumanTaskRecord {
        HumanTaskRecord {
            task_id: task_id.to_owned(),
            run_id: context.run_id.clone(),
            tenant_id: context.tenant_id.clone(),
            assignee: match &node.config {
                OrchestrationValue::Map(map) => match map.get("assignee") {
                    Some(OrchestrationValue::Text(value)) => value.clone(),
                    _ => String::new(),
                },
                _ => String::new(),
            },
            candidate_groups: Vec::new(),
            title: match &node.config {
                OrchestrationValue::Map(map) => match map.get("title") {
                    Some(OrchestrationValue::Text(value)) => value.clone(),
                    _ => task_id.to_owned(),
                },
                _ => task_id.to_owned(),
            },
            input: context.input.clone(),
            status: HumanTaskStatus::Created,
            due_unix_ms: context.deadline_unix_ms,
            version: 0,
            result: None,
        }
    }

    async fn execute_registered(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        schemas: &parrot_orchestration_core::SchemaRegistry,
        create: bool,
    ) -> Result<NodeOutcome, NodeError> {
        let task_id =
            Self::task_key(node, &context, &self.task_id).map_err(NodeError::NonRetryable)?;
        if let Some(store) = &self.store {
            let record = Self::initial_task(&task_id, node, &context);
            let record = if create {
                store
                    .open_task(record, &context, &node.output_schema)
                    .await
                    .map_err(NodeError::NonRetryable)?
            } else {
                let Some(saved) = store
                    .read_task(&record, &context, &node.output_schema)
                    .await
                    .map_err(NodeError::NonRetryable)?
                else {
                    return Ok(NodeOutcome::Waiting(WaitHandle {
                        key: task_id,
                        reason: "missing approval receipt".into(),
                    }));
                };
                saved
            };
            // A shared store may index tasks by task_id alone. Check the
            // binding before exposing even a cancellation or expiry.
            if record.task_id != task_id
                || record.tenant_id != context.tenant_id
                || record.run_id != context.run_id
                || record.input != context.input
            {
                return Err(NodeError::NonRetryable(
                    "human task does not belong to this request".into(),
                ));
            }
            let decided = matches!(
                record.status,
                HumanTaskStatus::Approved | HumanTaskStatus::Rejected
            );
            if decided != record.result.is_some() {
                return Err(NodeError::NonRetryable(
                    "human task status and result disagree".into(),
                ));
            }
            if record.status == HumanTaskStatus::Cancelled {
                return Ok(NodeOutcome::Cancelled);
            }
            if record.status == HumanTaskStatus::Expired {
                return Ok(NodeOutcome::Failed(
                    parrot_orchestration_core::NodeFailure {
                        code: "workflow.human_task.expired".into(),
                        message: task_id,
                        retryable: false,
                    },
                ));
            }
            if let Some(result) = record.result {
                schemas
                    .validate(&node.output_schema, &result)
                    .map_err(|error| {
                        NodeError::NonRetryable(format!("invalid human task result: {error}"))
                    })?;
                return Ok(NodeOutcome::Completed {
                    output: result,
                    state_patch: None,
                });
            }
        }
        Ok(NodeOutcome::Waiting(WaitHandle {
            key: task_id,
            reason: "human task approval required".into(),
        }))
    }
}

pub struct WorkflowRuntime {
    definition: Arc<WorkflowDefinition>,
    runtime: InlineRuntime,
}

/// Versioned workflow lookup used by long-running callers. A caller chooses
/// the version at run admission, so a later deployment cannot silently change
/// the graph for an existing run.
type WorkflowVersionKey = (String, u64);
type WorkflowVersionMap = Arc<RwLock<BTreeMap<WorkflowVersionKey, Arc<WorkflowRuntime>>>>;

#[derive(Clone, Default)]
pub struct WorkflowVersionRegistry {
    versions: WorkflowVersionMap,
    migrations: WorkflowMigrationMap,
}

type MigrationEdges = BTreeMap<(u64, u64), Arc<dyn WorkflowCheckpointMigration>>;
type WorkflowMigrationMap = Arc<RwLock<BTreeMap<String, MigrationEdges>>>;

/// Synchronous checkpoint migration boundary for a deployed workflow version.
/// Implementations must preserve the run identity and return a checkpoint
/// whose `flow_version` equals `to_version`.
pub trait WorkflowCheckpointMigration: Send + Sync {
    fn source_version(&self) -> u64;
    fn target_version(&self) -> u64;
    /// SHA-256 of the trusted migration artifact. Required for live migrations.
    fn artifact_digest(&self) -> Option<[u8; 32]> {
        None
    }
    /// The identity mapping is implicit for nodes whose ids have not changed.
    fn node_mapping(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }
    fn migrate(&self, checkpoint: RunCheckpoint) -> Result<RunCheckpoint, String>;
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkflowMigrationError {
    #[error("workflow migration path from version {from} to {to} is not registered")]
    MissingPath { from: u64, to: u64 },
    #[error("workflow migration {from}->{to} returned version {actual}")]
    VersionMismatch { from: u64, to: u64, actual: u64 },
    #[error("workflow migration {from}->{to} failed: {reason}")]
    Failed { from: u64, to: u64, reason: String },
}

impl WorkflowVersionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, workflow: Arc<WorkflowRuntime>) -> Result<(), RuntimeError> {
        let version = workflow.definition().version;
        let workflow_id = workflow.definition().id.clone();
        let mut versions = self.versions.write().await;
        let std::collections::btree_map::Entry::Vacant(slot) =
            versions.entry((workflow_id.clone(), version))
        else {
            return Err(RuntimeError::NodeFailed {
                node: format!("workflow-version-{workflow_id}@{version}"),
                message: "workflow version already registered".into(),
            });
        };
        slot.insert(workflow);
        Ok(())
    }

    pub async fn get(&self, version: u64) -> Option<Arc<WorkflowRuntime>> {
        let versions = self.versions.read().await;
        let mut matches = versions
            .iter()
            .filter(|((_, candidate), _)| *candidate == version)
            .map(|(_, workflow)| workflow.clone());
        let first = matches.next()?;
        matches.next().is_none().then_some(first)
    }

    /// Resolves a child workflow by both logical id and immutable version.
    /// Version alone is not sufficient because unrelated workflows can use
    /// the same deployment number.
    pub async fn resolve(&self, workflow_id: &str, version: u64) -> Option<Arc<WorkflowRuntime>> {
        self.versions
            .read()
            .await
            .get(&(workflow_id.to_owned(), version))
            .cloned()
    }

    /// Offline compatibility path. Unscoped edges cannot migrate a deployed graph.
    pub async fn register_migration(
        &self,
        migration: Arc<dyn WorkflowCheckpointMigration>,
    ) -> Result<(), WorkflowMigrationError> {
        self.insert_migration(String::new(), migration).await
    }

    pub async fn register_migration_for(
        &self,
        workflow_id: &str,
        migration: Arc<dyn WorkflowCheckpointMigration>,
    ) -> Result<(), WorkflowMigrationError> {
        let from = migration.source_version();
        let to = migration.target_version();
        if workflow_id.trim().is_empty() {
            return Err(WorkflowMigrationError::Failed {
                from,
                to,
                reason: "empty workflow id".into(),
            });
        }
        self.insert_migration(workflow_id.to_owned(), migration)
            .await
    }

    async fn insert_migration(
        &self,
        workflow_id: String,
        migration: Arc<dyn WorkflowCheckpointMigration>,
    ) -> Result<(), WorkflowMigrationError> {
        let from = migration.source_version();
        let to = migration.target_version();
        if from == 0 || to == 0 || from == to {
            return Err(WorkflowMigrationError::Failed {
                from,
                to,
                reason: "migration versions must be non-zero and different".into(),
            });
        }
        let mut migrations = self.migrations.write().await;
        let edges = migrations.entry(workflow_id).or_default();
        let std::collections::btree_map::Entry::Vacant(slot) = edges.entry((from, to)) else {
            return Err(WorkflowMigrationError::Failed {
                from,
                to,
                reason: "migration already registered".into(),
            });
        };
        slot.insert(migration);
        Ok(())
    }

    /// Migrates a checkpoint through the shortest registered version path.
    /// The breadth-first search uses the ordered map key, so path selection is
    /// deterministic when several migrations are available.
    pub async fn migrate_checkpoint(
        &self,
        checkpoint: RunCheckpoint,
        target_version: u64,
    ) -> Result<RunCheckpoint, WorkflowMigrationError> {
        let source_version = checkpoint.flow_version;
        let versions = self.versions.read().await;
        let maps = self.migrations.read().await;
        let scoped = !versions.is_empty() || maps.keys().any(|k| !k.is_empty());
        let workflow_id = &checkpoint.flow_id;
        let missing = || WorkflowMigrationError::MissingPath {
            from: source_version,
            to: target_version,
        };
        let deployment = |version| {
            versions
                .get(&(workflow_id.clone(), version))
                .cloned()
                .ok_or_else(missing)
        };
        if scoped {
            deployment(source_version)?
                .runtime
                .validate_checkpoint(&checkpoint)
                .map_err(|e| WorkflowMigrationError::Failed {
                    from: source_version,
                    to: target_version,
                    reason: e.to_string(),
                })?;
        }
        if source_version == target_version {
            return Ok(checkpoint);
        }
        let migrations = maps
            .get(if scoped { workflow_id.as_str() } else { "" })
            .ok_or_else(missing)?;
        let mut queue = std::collections::VecDeque::from([source_version]);
        let mut previous = std::collections::BTreeMap::<u64, (u64, (u64, u64))>::new();
        while let Some(version) = queue.pop_front() {
            for &(from, to) in migrations.keys().filter(|(from, _)| *from == version) {
                if previous.contains_key(&to) || to == source_version {
                    continue;
                }
                previous.insert(to, (version, (from, to)));
                if to == target_version {
                    break;
                }
                queue.push_back(to);
            }
            if previous.contains_key(&target_version) {
                break;
            }
        }
        if !previous.contains_key(&target_version) {
            return Err(WorkflowMigrationError::MissingPath {
                from: source_version,
                to: target_version,
            });
        }
        let mut path = Vec::new();
        let mut cursor = target_version;
        while cursor != source_version {
            let (previous_version, edge) = previous[&cursor];
            path.push(edge);
            cursor = previous_version;
        }
        path.reverse();
        // User migrations run outside the registry lock on an immutable path.
        let plan: Vec<_> = path
            .into_iter()
            .map(|edge| {
                let target = scoped.then(|| deployment(edge.1)).transpose()?;
                Ok((edge, migrations[&edge].clone(), target))
            })
            .collect::<Result<_, WorkflowMigrationError>>()?;
        drop(maps);
        drop(versions);
        let run_id = checkpoint.run_id.clone();
        let flow_id = checkpoint.flow_id.clone();
        let revision = checkpoint.checkpoint_version;
        let fence = checkpoint.fencing_token;
        let mut migrated = checkpoint;
        for ((from, to), migration, target) in plan {
            migrated = migration
                .migrate(migrated)
                .map_err(|reason| WorkflowMigrationError::Failed { from, to, reason })?;
            if migrated.run_id != run_id
                || migrated.flow_id != flow_id
                || migrated.checkpoint_version != revision
                || migrated.fencing_token != fence
            {
                return Err(WorkflowMigrationError::Failed {
                    from,
                    to,
                    reason: "migration changed run identity, checkpoint revision or fencing token"
                        .into(),
                });
            }
            if migrated.flow_version != to {
                return Err(WorkflowMigrationError::VersionMismatch {
                    from,
                    to,
                    actual: migrated.flow_version,
                });
            }
            if let Some(target) = target {
                target.runtime.validate_checkpoint(&migrated).map_err(|e| {
                    WorkflowMigrationError::Failed {
                        from,
                        to,
                        reason: e.to_string(),
                    }
                })?;
            }
        }
        Ok(migrated)
    }
}

impl WorkflowRuntime {
    pub fn new(
        mut definition: WorkflowDefinition,
        registry: NodeRegistry,
    ) -> Result<Self, RuntimeError> {
        let lowered = definition
            .lower()
            .map_err(|error| RuntimeError::NodeFailed {
                node: definition.id.clone(),
                message: error.to_string(),
            })?;
        definition.flow = lowered;
        Ok(Self {
            runtime: InlineRuntime::new(
                "workflow",
                definition.id.clone(),
                definition.flow.clone(),
                registry,
            )?,
            definition: Arc::new(definition),
        })
    }

    pub fn definition(&self) -> &WorkflowDefinition {
        &self.definition
    }

    /// The lowered graph and registered executors for a shared control plane.
    pub fn inline_runtime(&self) -> &InlineRuntime {
        &self.runtime
    }

    pub fn with_schema_registry(
        mut self,
        schemas: Arc<parrot_orchestration_core::SchemaRegistry>,
    ) -> Result<Self, RuntimeError> {
        self.runtime = self.runtime.with_schema_registry(schemas)?;
        Ok(self)
    }

    pub async fn run_durable<S, I>(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        checkpoints: Arc<S>,
        idempotency: Arc<I>,
    ) -> Result<RunResult, RuntimeError>
    where
        S: CheckpointStore + 'static,
        I: IdempotencyStore + 'static,
    {
        DurableRuntime::new(self.runtime.clone(), checkpoints, idempotency)
            .run(idempotency_key, run_id, input)
            .await
    }

    pub async fn resolve_durable<S, I>(
        &self,
        idempotency_key: impl Into<String>,
        run_id: impl Into<String>,
        operation_id: impl Into<String>,
        output: OrchestrationValue,
        checkpoints: Arc<S>,
        idempotency: Arc<I>,
    ) -> Result<RunResult, RuntimeError>
    where
        S: CheckpointStore + 'static,
        I: IdempotencyStore + 'static,
    {
        DurableRuntime::new(self.runtime.clone(), checkpoints, idempotency)
            .resolve(idempotency_key, run_id, operation_id, output)
            .await
    }

    pub async fn run(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
    ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError> {
        self.runtime.run(run_id, input).await
    }

    /// Runs a workflow with host context and an explicit bounded budget. This
    /// is the application-level entry point used when a workflow invokes an
    /// AgentActivity or another child application.
    pub async fn run_with_cancel_and_context(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
    ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError> {
        self.runtime
            .run_with_cancel_and_budget_context(run_id, input, cancellation, false, budget, context)
            .await
    }

    /// Context-aware workflow admission with a durable checkpoint boundary.
    /// This entry point is useful for workflow schedulers that need tenant and
    /// deadline propagation while retaining claim recovery semantics.
    pub async fn run_with_cancel_and_budget_context_and_checkpoint(
        &self,
        run_id: impl Into<String>,
        input: OrchestrationValue,
        cancellation: &CancellationHandle,
        budget: BudgetSnapshot,
        context: RunContextOverrides,
        store: Arc<dyn CheckpointStore>,
    ) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError> {
        self.runtime
            .run_with_cancel_and_budget_context_and_checkpoint(
                run_id,
                input,
                cancellation,
                false,
                budget,
                context,
                store,
            )
            .await
    }
}

pub fn workflow_registry(activity: Arc<dyn NodeExecutor>) -> NodeRegistry {
    let stack = Arc::new(parrot_workflow_core::MemoryCompensationStack::default());
    NodeRegistry::default()
        .with_executor(
            ACTIVITY,
            Arc::new(ActivityNode::new(activity.clone()).with_compensation_stack(stack.clone())),
        )
        .with_executor(
            parrot_workflow_core::COMPENSATE_STACK,
            Arc::new(
                CompensationRunner::new(stack, activity.clone()).with_state_store(Arc::new(
                    parrot_workflow_core::MemoryCompensationStateStore::default(),
                )),
            ),
        )
        .with_executor(TIMER, Arc::new(TimerNode::default()))
        .with_executor(
            WAIT_EVENT,
            Arc::new(WaitEventNode {
                event_type: "event".into(),
                correlation_key: "default".into(),
                inbox: None,
            }),
        )
        .with_executor(
            HUMAN_TASK,
            Arc::new(HumanTaskNode {
                task_id: "task".into(),
                store: None,
            }),
        )
        .with_executor(COMPENSATION, Arc::new(CompensationNode::new(activity)))
}

pub fn workflow_registry_with_timer_store(
    activity: Arc<dyn NodeExecutor>,
    timer_store: Arc<dyn TimerStore>,
) -> NodeRegistry {
    workflow_registry(activity).with_executor(
        TIMER,
        Arc::new(TimerNode::default().with_timer_store(timer_store)),
    )
}

/// Builds a workflow registry with all durable workflow resources wired in.
/// The stores are deliberately injected so an application can use the same
/// durable service as orchestration runtime or provide a dedicated tenant
/// scoped implementation.
pub fn workflow_registry_with_durable_stores(
    activity: Arc<dyn NodeExecutor>,
    timer_store: Arc<dyn TimerStore>,
    inbox: Arc<dyn ExternalEventInbox>,
    human_tasks: Arc<dyn HumanTaskStore>,
    compensation_stack: Arc<dyn CompensationStack>,
) -> NodeRegistry {
    NodeRegistry::default()
        .with_application_commands(Arc::new(commands::WorkflowCommands {
            inbox: inbox.clone(),
            tasks: human_tasks.clone(),
        }))
        .with_executor(
            parrot_workflow_core::COMPENSATE_STACK,
            Arc::new(CompensationRunner::new(
                compensation_stack.clone(),
                activity.clone(),
            )),
        )
        .with_executor(
            ACTIVITY,
            Arc::new(
                ActivityNode::new(activity.clone())
                    .with_compensation_stack(compensation_stack.clone()),
            ),
        )
        .with_executor(
            TIMER,
            Arc::new(TimerNode::default().with_timer_store(timer_store)),
        )
        .with_executor(
            WAIT_EVENT,
            Arc::new(WaitEventNode {
                event_type: "event".into(),
                correlation_key: "default".into(),
                inbox: Some(inbox),
            }),
        )
        .with_executor(
            HUMAN_TASK,
            Arc::new(HumanTaskNode {
                task_id: "task".into(),
                store: Some(human_tasks),
            }),
        )
        .with_executor(COMPENSATION, Arc::new(CompensationNode::new(activity)))
}

/// Builds the standard workflow registry and binds a child workflow as a
/// first-class `workflow.subflow` node. The child runtime can share the same
/// registry or use a dedicated runtime chosen by the application.
pub fn workflow_registry_with_subflow(
    activity: Arc<dyn NodeExecutor>,
    subflow: Arc<WorkflowRuntime>,
) -> NodeRegistry {
    workflow_registry(activity).with_executor(SUBFLOW, Arc::new(SubflowNode::new(subflow)))
}

pub fn workflow_registry_with_subflow_store(
    activity: Arc<dyn NodeExecutor>,
    subflow: Arc<WorkflowRuntime>,
    relationships: Arc<dyn SubflowStore>,
) -> NodeRegistry {
    workflow_registry(activity).with_executor(
        SUBFLOW,
        Arc::new(SubflowNode::new(subflow).with_relationship_store(relationships)),
    )
}

/// Builds a subflow registry that resolves the target `workflow_id` and
/// `workflow_version` from a shared version registry. This keeps the parent
/// graph immutable while allowing several deployed child versions to coexist.
pub fn workflow_registry_with_subflow_version_registry(
    activity: Arc<dyn NodeExecutor>,
    fallback_subflow: Arc<WorkflowRuntime>,
    versions: Arc<WorkflowVersionRegistry>,
    relationships: Option<Arc<dyn SubflowStore>>,
) -> NodeRegistry {
    let mut node = SubflowNode::new(fallback_subflow).with_version_registry(versions);
    if let Some(relationships) = relationships {
        node = node.with_relationship_store(relationships);
    }
    workflow_registry(activity).with_executor(SUBFLOW, Arc::new(node))
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{
        ExecutionPolicies, ExecutionProfile, FlowDefinition, SchemaDescriptor, SchemaKind,
        SchemaSource, TransitionSpec,
    };
    use parrot_orchestration_runtime::{
        CheckpointStatus, CheckpointStore, DurableError, MemoryCheckpointStore,
        MemoryIdempotencyStore, MemoryTimerStore, RunCheckpoint,
    };
    use parrot_workflow_core::{
        ActivitySpec, CompensationEntry, CompensationRunRecord, CompensationRunStatus,
        ExternalEvent, ExternalEventClaim, ExternalEventInbox, RetryPolicy, SubflowSpec,
    };
    use std::collections::BTreeMap;

    struct Identity;
    #[async_trait]
    impl NodeExecutor for Identity {
        async fn execute(
            &self,
            _node: &NodeSpec,
            context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            Ok(NodeOutcome::Completed {
                output: context.input,
                state_patch: None,
            })
        }
    }

    #[derive(Clone, Default)]
    struct RecordingInbox {
        events: Arc<tokio_orchestration::sync::RwLock<Vec<ExternalEvent>>>,
        claims: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, ExternalEventClaim>>>,
    }

    #[async_trait]
    impl ExternalEventInbox for RecordingInbox {
        async fn publish(&self, event: ExternalEvent) -> Result<(), String> {
            let mut events = self.events.write().await;
            if !events
                .iter()
                .any(|existing| existing.event_id == event.event_id)
            {
                events.push(event);
            }
            Ok(())
        }

        async fn take(
            &self,
            tenant_id: &str,
            event_type: &str,
            correlation_key: &str,
        ) -> Result<Option<ExternalEvent>, String> {
            let mut events = self.events.write().await;
            Ok(events
                .iter()
                .position(|event| {
                    event.tenant_id == tenant_id
                        && event.event_type == event_type
                        && event.correlation_key == correlation_key
                })
                .map(|index| events.remove(index)))
        }

        async fn claim(
            &self,
            tenant_id: &str,
            event_type: &str,
            correlation_key: &str,
        ) -> Result<Option<ExternalEventClaim>, String> {
            let Some(event) = self.take(tenant_id, event_type, correlation_key).await? else {
                return Ok(None);
            };
            let claim = ExternalEventClaim {
                claim_id: format!("{}:{}", event.tenant_id, event.event_id),
                event,
                expires_unix_ms: u64::MAX,
            };
            self.claims
                .write()
                .await
                .insert(claim.claim_id.clone(), claim.clone());
            Ok(Some(claim))
        }

        async fn ack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
            self.claims.write().await.remove(&claim.claim_id);
            Ok(())
        }

        async fn nack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
            self.claims.write().await.remove(&claim.claim_id);
            self.publish(claim.event.clone()).await
        }
    }

    #[derive(Clone, Default)]
    struct FailingCheckpointStore;

    #[async_trait]
    impl CheckpointStore for FailingCheckpointStore {
        async fn load(&self, _run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
            Ok(None)
        }

        async fn save(&self, _checkpoint: RunCheckpoint) -> Result<(), DurableError> {
            Err(DurableError::Store(
                "checkpoint write intentionally failed".into(),
            ))
        }

        async fn compare_and_set_fenced(
            &self,
            _run_id: &str,
            _expected_version: u64,
            _token: u64,
            _checkpoint: RunCheckpoint,
        ) -> Result<(), DurableError> {
            Err(DurableError::Store(
                "checkpoint write intentionally failed".into(),
            ))
        }
    }

    fn schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn node(id: &str, kind: &str, config: OrchestrationValue) -> NodeSpec {
        NodeSpec {
            id: id.into(),
            kind: kind.into(),
            version: "1".into(),
            input_schema: schema("input"),
            output_schema: schema("output"),
            config,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }
    }

    #[derive(Default)]
    struct Payment {
        calls: Mutex<Vec<&'static str>>,
        started: tokio::sync::Notify,
    }

    #[async_trait]
    impl NodeExecutor for Payment {
        fn interrupted_operation_id(&self, node: &NodeSpec, _: &NodeContext) -> Option<String> {
            Some(format!("{}:order-1", node.id))
        }

        async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
            self.calls.lock().await.push("dispatch");
            if matches!(ctx.run_id.as_str(), "timeout" | "cancel") {
                self.started.notify_one();
                return std::future::pending().await;
            }
            Ok(NodeOutcome::Completed {
                output: ctx.input,
                state_patch: None,
            })
        }

        async fn on_commit(
            &self,
            _: &NodeSpec,
            ctx: &NodeContext,
            output: &OrchestrationValue,
        ) -> Result<(), NodeError> {
            assert_eq!(output, &ctx.input);
            self.calls.lock().await.push("commit");
            if ctx.run_id == "lost-ack" {
                return Err(NodeError::NonRetryable("lost payment receipt".into()));
            }
            Ok(())
        }

        async fn on_abort(
            &self,
            _: &NodeSpec,
            ctx: &NodeContext,
            output: &OrchestrationValue,
        ) -> Result<(), NodeError> {
            assert_eq!(output, &ctx.input);
            self.calls.lock().await.push("abort");
            Ok(())
        }
    }

    fn payment_runtime(kind: &str, payment: Arc<Payment>) -> InlineRuntime {
        let mut spec = node("payment", kind, OrchestrationValue::Null);
        spec.max_attempts = 2;
        spec.timeout_ms = Some(50);
        let mut flow = wait_event_definition().flow;
        flow.nodes = vec![spec];
        InlineRuntime::new("orders", "local", flow, workflow_registry(payment)).unwrap()
    }

    #[tokio_orchestration::test]
    async fn payment_timeout_preserves_operation_without_retry() {
        for kind in [ACTIVITY, COMPENSATION] {
            let payment = Arc::new(Payment::default());
            let store = Arc::new(MemoryCheckpointStore::default());
            let result = payment_runtime(kind, payment.clone())
                .run_with_checkpoint_store(
                    "timeout",
                    OrchestrationValue::text("order-1"),
                    &CancellationHandle::new(),
                    false,
                    store.clone(),
                )
                .await;
            assert_eq!(
                *payment.calls.lock().await,
                ["dispatch"],
                "{kind}: {result:?}"
            );
            assert!(
                matches!(result, Err(RuntimeError::Unknown { operation_id, .. })
                if operation_id == "payment:order-1")
            );
            assert!(
                matches!(store.load("timeout").await.unwrap().unwrap().status,
                CheckpointStatus::Unknown { operation_id, .. } if operation_id == "payment:order-1")
            );
        }
    }

    #[tokio_orchestration::test]
    async fn payment_commit_and_ack_failure_do_not_resend() {
        for kind in [ACTIVITY, COMPENSATION] {
            for run in ["success", "lost-ack"] {
                let payment = Arc::new(Payment::default());
                let store = Arc::new(MemoryCheckpointStore::default());
                let result = payment_runtime(kind, payment.clone())
                    .run_with_checkpoint_store(
                        run,
                        OrchestrationValue::text("order-1"),
                        &CancellationHandle::new(),
                        false,
                        store,
                    )
                    .await;
                assert_eq!(
                    *payment.calls.lock().await,
                    ["dispatch", "commit"],
                    "{kind}"
                );
                if run == "success" {
                    assert!(result.is_ok());
                } else {
                    assert!(
                        matches!(result, Err(RuntimeError::NodeFailed { message, .. })
                        if message.contains("lost payment receipt"))
                    );
                }
            }
        }
    }

    #[tokio_orchestration::test]
    async fn payment_cancel_after_dispatch_keeps_operation() {
        for kind in [ACTIVITY, COMPENSATION] {
            let payment = Arc::new(Payment::default());
            let runtime = payment_runtime(kind, payment.clone());
            let cancel = CancellationHandle::new();
            let until_started = async {
                payment.started.notified().await;
                cancel.cancel();
            };
            let (result, _) = tokio::join!(
                runtime.run_with_checkpoint_store(
                    "cancel",
                    OrchestrationValue::Null,
                    &cancel,
                    false,
                    Arc::new(MemoryCheckpointStore::default())
                ),
                tokio::time::timeout(Duration::from_secs(1), until_started)
            );
            assert!(cancel.is_cancelled());
            assert!(
                matches!(result, Err(RuntimeError::Unknown { operation_id, .. })
                if operation_id == "payment:order-1"),
                "{kind}"
            );
            assert_eq!(*payment.calls.lock().await, ["dispatch"]);
        }
    }

    #[tokio_orchestration::test]
    async fn payment_checkpoint_failure_aborts_after_dispatch() {
        struct FailResult(MemoryCheckpointStore);
        #[async_trait]
        impl CheckpointStore for FailResult {
            async fn load(&self, id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
                self.0.load(id).await
            }
            async fn save(&self, cp: RunCheckpoint) -> Result<(), DurableError> {
                self.0.save(cp).await
            }
            async fn compare_and_set_fenced(
                &self,
                run: &str,
                expected: u64,
                token: u64,
                cp: RunCheckpoint,
            ) -> Result<(), DurableError> {
                if cp.completed_nodes.contains("payment") {
                    return Err(DurableError::Store("payment result write failed".into()));
                }
                self.0
                    .compare_and_set_fenced(run, expected, token, cp)
                    .await
            }
        }

        for kind in [ACTIVITY, COMPENSATION] {
            let payment = Arc::new(Payment::default());
            let result = payment_runtime(kind, payment.clone())
                .run_with_checkpoint_store(
                    "abort",
                    OrchestrationValue::text("order-1"),
                    &CancellationHandle::new(),
                    false,
                    Arc::new(FailResult(MemoryCheckpointStore::default())),
                )
                .await;
            assert!(
                matches!(result, Err(RuntimeError::NodeFailed { message, .. })
                if message.contains("payment result write failed"))
            );
            assert_eq!(*payment.calls.lock().await, ["dispatch", "abort"], "{kind}");
        }
    }

    struct LostPush;
    #[async_trait]
    impl CompensationStack for LostPush {
        async fn push(&self, _: &str, _: CompensationEntry) -> Result<(), String> {
            Err("receipt lost".into())
        }
        async fn pop(&self, _: &str) -> Result<Option<CompensationEntry>, String> {
            unreachable!()
        }
        async fn clear(&self, _: &str) -> Result<(), String> {
            unreachable!()
        }
    }

    #[tokio_orchestration::test]
    async fn payment_compensation_fallback_is_scoped_to_the_step() {
        let activity =
            ActivityNode::new(Arc::new(Identity)).with_compensation_stack(Arc::new(LostPush));
        let mut spec = node("payment", ACTIVITY, OrchestrationValue::Null);
        let mut context = wait_context();
        assert_eq!(activity.interrupted_operation_id(&spec, &context), None);
        spec.config = OrchestrationValue::Map(BTreeMap::from([(
            "compensation".into(),
            OrchestrationValue::text("refund"),
        )]));
        let id = activity.interrupted_operation_id(&spec, &context).unwrap();
        assert!(
            matches!(activity.execute(&spec, context.clone()).await.unwrap(),
            NodeOutcome::Unknown { operation_id, .. } if operation_id == id)
        );
        context.step_id.push_str("-next");
        assert_ne!(
            activity.interrupted_operation_id(&spec, &context).unwrap(),
            id
        );
    }

    #[tokio_orchestration::test]
    async fn payment_compensation_write_failure_requires_reconciliation() {
        let payment = Arc::new(Payment::default());
        let mut flow = wait_event_definition().flow;
        let mut spec = node(
            "payment",
            ACTIVITY,
            OrchestrationValue::Map(BTreeMap::from([(
                "compensation".into(),
                OrchestrationValue::text("refund"),
            )])),
        );
        spec.max_attempts = 2;
        flow.nodes = vec![spec];
        let registry = workflow_registry_with_durable_stores(
            payment.clone(),
            Arc::new(MemoryTimerStore::default()),
            Arc::new(RecordingInbox::default()),
            Arc::new(parrot_workflow_core::MemoryHumanTaskStore::default()),
            Arc::new(LostPush),
        );
        let store = Arc::new(MemoryCheckpointStore::default());
        let runtime = InlineRuntime::new("orders", "local", flow, registry).unwrap();
        let result = runtime
            .run_with_checkpoint_store(
                "push",
                OrchestrationValue::text("order-1"),
                &CancellationHandle::new(),
                false,
                store.clone(),
            )
            .await;
        assert_eq!(*payment.calls.lock().await, ["dispatch"], "{result:?}");
        assert!(
            matches!(result, Err(RuntimeError::Unknown { operation_id, .. })
            if operation_id == "payment:order-1")
        );
        assert!(matches!(store.load("push").await.unwrap().unwrap().status,
            CheckpointStatus::Unknown { operation_id, .. } if operation_id == "payment:order-1"));
        let cp = store.load("push").await.unwrap().unwrap();
        let resolution = runtime
            .resume_from_checkpoint_with_resolution(
                cp.clone(),
                "payment:order-1",
                OrchestrationValue::text("paid"),
                &CancellationHandle::new(),
                false,
                store.clone(),
            )
            .await;
        assert!(
            matches!(resolution, Err(RuntimeError::Unknown { .. })),
            "{resolution:?}"
        );
        assert_eq!(store.load("push").await.unwrap().unwrap(), cp);
    }

    fn wait_event_definition() -> WorkflowDefinition {
        WorkflowDefinition {
            id: "wait-event-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "wait-event-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node(
                    "wait",
                    WAIT_EVENT,
                    OrchestrationValue::Map(BTreeMap::from([
                        ("event_type".into(), OrchestrationValue::text("order.paid")),
                        (
                            "correlation_key".into(),
                            OrchestrationValue::text("order-1"),
                        ),
                    ])),
                )],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        }
    }

    fn paid_event() -> ExternalEvent {
        ExternalEvent {
            event_id: "event-commit-1".into(),
            tenant_id: "tenant".into(),
            event_type: "order.paid".into(),
            correlation_key: "order-1".into(),
            payload: OrchestrationValue::text("paid"),
            occurred_unix_ms: 1,
            source: "payments".into(),
        }
    }

    #[tokio_orchestration::test]
    async fn timer_workflow_runs_through_application_runtime() {
        let definition = WorkflowDefinition {
            id: "timer-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "timer-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node(
                    "timer",
                    TIMER,
                    OrchestrationValue::Map(BTreeMap::from([(
                        String::from("duration_ms"),
                        OrchestrationValue::Integer(0),
                    )])),
                )],
                transitions: Vec::<TransitionSpec>::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let workflow =
            WorkflowRuntime::new(definition, workflow_registry(Arc::new(Identity))).unwrap();
        let result = workflow
            .run("timer-run", OrchestrationValue::text("ok"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("ok"));
    }

    #[tokio_orchestration::test]
    async fn workflow_activity_observes_declared_retry_delay() {
        #[derive(Default)]
        struct Busy(Mutex<Vec<std::time::Instant>>);
        #[async_trait]
        impl NodeExecutor for Busy {
            async fn execute(
                &self,
                _: &NodeSpec,
                ctx: NodeContext,
            ) -> Result<NodeOutcome, NodeError> {
                self.0.lock().await.push(std::time::Instant::now());
                if ctx.attempt == 1 {
                    return Err(NodeError::Failed("busy".into()));
                }
                Ok(NodeOutcome::Completed {
                    output: ctx.input,
                    state_patch: None,
                })
            }
        }
        let mut definition = wait_event_definition();
        definition.wait_events.clear();
        definition.flow.nodes = vec![node("entry", ACTIVITY, OrchestrationValue::Null)];
        definition.activities.push(ActivitySpec {
            id: "lookup".into(),
            name: "lookup".into(),
            input: OrchestrationValue::Null,
            retry_policy: RetryPolicy {
                max_attempts: 2,
                backoff_ms: 80,
            },
            compensation: None,
        });
        let mut flow = definition.lower().unwrap();
        flow.nodes.retain(|n| n.id == "lookup");
        let busy = Arc::new(Busy::default());
        let rt = InlineRuntime::new("app", "local", flow, workflow_registry(busy.clone())).unwrap();
        rt.run("retry-delay", OrchestrationValue::text("lookup"))
            .await
            .unwrap();
        let starts = busy.0.lock().await;
        assert_eq!(starts.len(), 2);
        let interval = starts[1].duration_since(starts[0]);
        assert!(
            interval >= Duration::from_millis(80),
            "retry dispatched after {interval:?}"
        );
    }

    #[test]
    fn workflow_resources_lower_to_runtime_nodes() {
        let definition = WorkflowDefinition {
            id: "lowered".into(),
            version: 1,
            flow: FlowDefinition {
                id: "lowered".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("existing", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: vec![ActivitySpec {
                id: "declared-activity".into(),
                name: "charge".into(),
                input: OrchestrationValue::text("x"),
                retry_policy: RetryPolicy {
                    max_attempts: 3,
                    backoff_ms: 10,
                },
                compensation: None,
            }],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![SubflowSpec {
                id: "declared-subflow".into(),
                workflow_id: "child-workflow".into(),
                workflow_version: 7,
                input: Some(OrchestrationValue::text("child-input")),
            }],
            compensation: BTreeMap::new(),
        };
        let lowered = definition.lower().unwrap();
        let activity = lowered.node("declared-activity").unwrap();
        assert_eq!(activity.kind, ACTIVITY);
        assert_eq!(activity.max_attempts, 3);
        let subflow = lowered.node("declared-subflow").unwrap();
        assert_eq!(subflow.kind, SUBFLOW);
        let OrchestrationValue::Map(config) = &subflow.config else {
            panic!("subflow lowering must preserve target config");
        };
        assert_eq!(
            config.get("workflow_id"),
            Some(&OrchestrationValue::text("child-workflow"))
        );
        assert_eq!(
            config.get("workflow_version"),
            Some(&OrchestrationValue::text("7"))
        );
    }

    #[test]
    fn workflow_lowering_links_global_compensation_to_activity() {
        let definition = WorkflowDefinition {
            id: "compensation-lowering".into(),
            version: 1,
            flow: FlowDefinition {
                id: "compensation-lowering".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("entry", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: vec![ActivitySpec {
                id: "charge".into(),
                name: "charge-card".into(),
                input: OrchestrationValue::Null,
                retry_policy: RetryPolicy::default(),
                compensation: None,
            }],
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::from([("charge".into(), "refund".into())]),
        };

        let lowered = definition
            .lower()
            .expect("global compensation should lower");
        let activity = lowered.node("charge").expect("activity node");
        let OrchestrationValue::Map(config) = &activity.config else {
            panic!("activity config must remain a map");
        };
        assert_eq!(
            config.get("compensation"),
            Some(&OrchestrationValue::text("refund"))
        );
        assert_eq!(
            lowered.node("refund").map(|node| node.kind.as_str()),
            Some(COMPENSATION)
        );
    }

    #[test]
    fn workflow_lowering_rejects_compensation_for_non_activity() {
        let definition = WorkflowDefinition {
            id: "invalid-compensation".into(),
            version: 1,
            flow: FlowDefinition {
                id: "invalid-compensation".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("timer", TIMER, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::from([("timer".into(), "refund".into())]),
        };

        assert!(matches!(
            definition.lower(),
            Err(parrot_workflow_core::WorkflowError::InvalidCompensationSource { activity_id })
                if activity_id == "timer"
        ));
    }

    #[test]
    fn workflow_rejects_invalid_subflow_target() {
        let definition = WorkflowDefinition {
            id: "invalid-subflow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "invalid-subflow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("existing", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: vec![SubflowSpec {
                id: "broken".into(),
                workflow_id: String::new(),
                workflow_version: 0,
                input: None,
            }],
            compensation: BTreeMap::new(),
        };
        assert!(matches!(
            definition.lower(),
            Err(parrot_workflow_core::WorkflowError::InvalidSubflow { id }) if id == "broken"
        ));
    }

    #[tokio_orchestration::test]
    async fn durable_timer_lost_schedule_receipt_keeps_one_resolvable_operation() {
        check_lost_timer_schedule(false).await;
        check_lost_timer_schedule(true).await;
    }

    async fn check_lost_timer_schedule(scoped: bool) {
        #[derive(Default)]
        struct LostAck {
            inner: MemoryTimerStore,
            calls: Mutex<usize>,
        }
        #[async_trait]
        impl TimerStore for LostAck {
            async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
                *self.calls.lock().await += 1;
                self.inner.schedule(timer).await?;
                Err(DurableError::Unknown {
                    operation_id: "internal-db-write".into(),
                    reason: "commit acknowledgement lost".into(),
                })
            }

            async fn due(&self, _: u64) -> Result<Vec<TimerRecord>, DurableError> {
                unreachable!()
            }
        }

        let timer = Arc::new(LostAck::default());
        let mut flow = wait_event_definition().flow;
        let mut spec = node("reminder", TIMER, OrchestrationValue::Null);
        if scoped {
            spec.config = OrchestrationValue::Map(BTreeMap::from([(
                "timer_scope".into(),
                OrchestrationValue::text("step"),
            )]));
        }
        spec.max_attempts = 3;
        flow.nodes = vec![spec];
        let runtime = InlineRuntime::new(
            "orders",
            "local",
            flow,
            workflow_registry_with_timer_store(Arc::new(Identity), timer.clone()),
        )
        .unwrap();
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        let stop = CancellationHandle::new();
        let result = runtime
            .run_with_checkpoint_store(
                "order",
                OrchestrationValue::Null,
                &stop,
                false,
                checkpoints.clone(),
            )
            .await;
        assert_eq!(*timer.calls.lock().await, 1, "{result:?}");
        let cp = checkpoints.load("order").await.unwrap().unwrap();
        let active = &cp.active_nodes[0];
        let key = parrot_workflow_core::timer_operation_id(&active.node, &active.context).unwrap();
        if scoped {
            assert!(key.starts_with("timer-v1-"));
            let mut ctx = active.context.clone();
            ctx.attempt += 1;
            assert_eq!(
                key,
                parrot_workflow_core::timer_operation_id(&active.node, &ctx).unwrap()
            );
            ctx.tenant_id.push('x');
            assert_ne!(
                key,
                parrot_workflow_core::timer_operation_id(&active.node, &ctx).unwrap()
            );
        } else {
            assert_eq!(key, "order:timer:reminder");
        }
        assert!(
            matches!(result, Err(RuntimeError::Unknown { operation_id, .. })
            if operation_id == key)
        );
        assert!(
            matches!(&cp.status, CheckpointStatus::Unknown { operation_id, .. }
            if operation_id == &key)
        );
        let claims = timer
            .inner
            .claim_due(u64::MAX, "worker".into(), 10_000)
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].timer.timer_id, key);
        let outcome = runtime
            .resume_from_checkpoint_with_resolution(
                cp,
                &claims[0].timer.timer_id,
                OrchestrationValue::text("delivered"),
                &stop,
                false,
                checkpoints,
            )
            .await
            .unwrap();
        timer.inner.ack(&claims[0]).await.unwrap();
        assert_eq!(outcome.output, OrchestrationValue::text("delivered"));
        assert_eq!(*timer.calls.lock().await, 1);
    }

    #[tokio_orchestration::test]
    async fn durable_timer_uses_timer_store_and_resumes_after_delivery() {
        let timer_store = Arc::new(MemoryTimerStore::default());
        let definition = WorkflowDefinition {
            id: "durable-timer-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "durable-timer-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node(
                    "timer",
                    TIMER,
                    OrchestrationValue::Map(BTreeMap::from([(
                        String::from("duration_ms"),
                        OrchestrationValue::Integer(10),
                    )])),
                )],
                transitions: Vec::<TransitionSpec>::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let workflow = WorkflowRuntime::new(
            definition,
            workflow_registry_with_timer_store(Arc::new(Identity), timer_store.clone()),
        )
        .unwrap();
        let checkpoints = Arc::new(MemoryCheckpointStore::default());
        let idempotency = Arc::new(MemoryIdempotencyStore::default());
        let waiting = workflow
            .run_durable(
                "durable-timer-key",
                "durable-timer-run",
                OrchestrationValue::text("before"),
                checkpoints.clone(),
                idempotency.clone(),
            )
            .await;
        assert!(matches!(waiting, Err(RuntimeError::Waiting { .. })));
        let due = timer_store
            .claim_due(u64::MAX, "workflow-test".into(), 1_000)
            .await
            .expect("timer delivery should succeed");
        assert_eq!(due.len(), 1);
        timer_store.ack(&due[0]).await.unwrap();
        let result = workflow
            .resolve_durable(
                "durable-timer-resolution",
                "durable-timer-run",
                due[0].timer.timer_id.clone(),
                OrchestrationValue::text("after"),
                checkpoints,
                idempotency,
            )
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("after"));
    }

    #[tokio_orchestration::test]
    async fn workflow_versions_are_selected_explicitly() {
        let definition = WorkflowDefinition {
            id: "versioned-flow".into(),
            version: 2,
            flow: FlowDefinition {
                id: "versioned-flow".into(),
                version: 2,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("activity", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let workflow = Arc::new(
            WorkflowRuntime::new(definition, workflow_registry(Arc::new(Identity))).unwrap(),
        );
        let registry = WorkflowVersionRegistry::default();
        registry.register(workflow.clone()).await.unwrap();
        assert_eq!(registry.get(2).await.unwrap().definition().version, 2);
        assert!(registry.get(1).await.is_none());
    }

    #[tokio_orchestration::test]
    async fn workflow_registry_allows_same_version_for_distinct_workflow_ids() {
        let definition = |id: &str| WorkflowDefinition {
            id: id.into(),
            version: 1,
            flow: FlowDefinition {
                id: id.into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("activity", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let first = Arc::new(
            WorkflowRuntime::new(
                definition("first-flow"),
                workflow_registry(Arc::new(Identity)),
            )
            .unwrap(),
        );
        let second = Arc::new(
            WorkflowRuntime::new(
                definition("second-flow"),
                workflow_registry(Arc::new(Identity)),
            )
            .unwrap(),
        );
        let registry = WorkflowVersionRegistry::default();
        registry.register(first.clone()).await.unwrap();
        registry.register(second.clone()).await.unwrap();
        assert_eq!(
            registry
                .resolve("first-flow", 1)
                .await
                .unwrap()
                .definition()
                .id,
            "first-flow"
        );
        assert_eq!(
            registry
                .resolve("second-flow", 1)
                .await
                .unwrap()
                .definition()
                .id,
            "second-flow"
        );
        assert!(registry.get(1).await.is_none());
        let replacement = Arc::new(
            WorkflowRuntime::new(
                definition("first-flow"),
                workflow_registry(Arc::new(Identity)),
            )
            .unwrap(),
        );
        assert!(
            registry.register(replacement).await.is_err(),
            "duplicate logical id/version must be rejected"
        );
        assert!(Arc::ptr_eq(
            &first,
            &registry.resolve("first-flow", 1).await.unwrap()
        ));
    }

    struct BumpVersion;

    impl WorkflowCheckpointMigration for BumpVersion {
        fn source_version(&self) -> u64 {
            1
        }

        fn target_version(&self) -> u64 {
            2
        }

        fn migrate(&self, mut checkpoint: RunCheckpoint) -> Result<RunCheckpoint, String> {
            checkpoint.flow_version = 2;
            checkpoint.state.version = checkpoint.state.version.saturating_add(1);
            Ok(checkpoint)
        }
    }

    fn migration_checkpoint() -> RunCheckpoint {
        RunCheckpoint {
            admission: None,
            run_id: "migration-run".into(),
            flow_id: "versioned-flow".into(),
            flow_version: 1,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::text("value")),
            checkpoint_version: 0,
            fencing_token: 0,
            output: None,
            steps: 3,
            completed: false,
            input: Some(OrchestrationValue::text("value")),
            pending: BTreeMap::new(),
            completed_nodes: std::collections::BTreeSet::new(),
            terminal: Vec::new(),
            events: Vec::new(),
            active_nodes: Vec::new(),
            status: CheckpointStatus::InProgress,
        }
    }

    struct RewriteCheckpoint(fn(&mut RunCheckpoint));

    impl WorkflowCheckpointMigration for RewriteCheckpoint {
        fn source_version(&self) -> u64 {
            1
        }
        fn target_version(&self) -> u64 {
            2
        }
        fn migrate(&self, mut checkpoint: RunCheckpoint) -> Result<RunCheckpoint, String> {
            checkpoint.flow_version = 2;
            (self.0)(&mut checkpoint);
            Ok(checkpoint)
        }
    }

    #[tokio_orchestration::test]
    async fn workflow_migration_cannot_replace_an_admitted_edge() {
        let registry = WorkflowVersionRegistry::new();
        registry
            .register_migration(Arc::new(BumpVersion))
            .await
            .unwrap();
        assert!(registry
            .register_migration(Arc::new(RewriteCheckpoint(|c| c.steps = 900)))
            .await
            .is_err());
        let result = registry
            .migrate_checkpoint(migration_checkpoint(), 2)
            .await
            .unwrap();
        assert_eq!(result.steps, 3);
        assert_eq!(result.state.version, 1);
    }

    #[tokio_orchestration::test]
    async fn workflow_migration_preserves_run_and_storage_identity() {
        for change in [
            RewriteCheckpoint(|c| c.run_id.push('x')),
            RewriteCheckpoint(|c| c.flow_id.push('x')),
            RewriteCheckpoint(|c| c.checkpoint_version += 1),
            RewriteCheckpoint(|c| c.fencing_token += 1),
        ] {
            let registry = WorkflowVersionRegistry::new();
            registry.register_migration(Arc::new(change)).await.unwrap();
            assert!(matches!(
                registry.migrate_checkpoint(migration_checkpoint(), 2).await,
                Err(WorkflowMigrationError::Failed { from: 1, to: 2, .. })
            ));
        }
    }

    #[tokio_orchestration::test]
    async fn workflow_checkpoint_migration_requires_registered_path() {
        let registry = WorkflowVersionRegistry::default();
        let checkpoint = migration_checkpoint();
        assert!(matches!(
            registry.migrate_checkpoint(checkpoint.clone(), 2).await,
            Err(WorkflowMigrationError::MissingPath { from: 1, to: 2 })
        ));
        registry
            .register_migration(Arc::new(BumpVersion))
            .await
            .unwrap();
        let migrated = registry.migrate_checkpoint(checkpoint, 2).await.unwrap();
        assert_eq!(migrated.flow_version, 2);
        assert_eq!(migrated.state.version, 1);
    }

    #[tokio_orchestration::test]
    async fn external_event_ack_happens_after_checkpoint_commit() {
        let inbox = Arc::new(RecordingInbox::default());
        inbox.publish(paid_event()).await.unwrap();
        let workflow = WorkflowRuntime::new(
            wait_event_definition(),
            workflow_registry_with_durable_stores(
                Arc::new(Identity),
                Arc::new(MemoryTimerStore::default()),
                inbox.clone(),
                Arc::new(parrot_workflow_core::MemoryHumanTaskStore::default()),
                Arc::new(parrot_workflow_core::MemoryCompensationStack::default()),
            ),
        )
        .unwrap();
        let result = workflow
            .run_with_cancel_and_budget_context_and_checkpoint(
                "event-commit-run",
                OrchestrationValue::text("before"),
                &CancellationHandle::new(),
                BudgetSnapshot::new(100, 10_000),
                RunContextOverrides {
                    tenant_id: "tenant".into(),
                    ..Default::default()
                },
                Arc::new(MemoryCheckpointStore::default()),
            )
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("paid"));
        assert!(inbox.claims.read().await.is_empty());
        assert!(inbox
            .take("tenant", "order.paid", "order-1")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio_orchestration::test]
    async fn external_event_claim_is_returned_when_checkpoint_commit_fails() {
        let inbox = Arc::new(RecordingInbox::default());
        inbox.publish(paid_event()).await.unwrap();
        let workflow = WorkflowRuntime::new(
            wait_event_definition(),
            workflow_registry_with_durable_stores(
                Arc::new(Identity),
                Arc::new(MemoryTimerStore::default()),
                inbox.clone(),
                Arc::new(parrot_workflow_core::MemoryHumanTaskStore::default()),
                Arc::new(parrot_workflow_core::MemoryCompensationStack::default()),
            ),
        )
        .unwrap();
        let result = workflow
            .run_with_cancel_and_budget_context_and_checkpoint(
                "event-abort-run",
                OrchestrationValue::text("before"),
                &CancellationHandle::new(),
                BudgetSnapshot::new(100, 10_000),
                RunContextOverrides {
                    tenant_id: "tenant".into(),
                    ..Default::default()
                },
                Arc::new(FailingCheckpointStore),
            )
            .await;
        assert!(matches!(result, Err(RuntimeError::NodeFailed { .. })));
        assert!(inbox.claims.read().await.is_empty());
        assert_eq!(
            inbox
                .take("tenant", "order.paid", "order-1")
                .await
                .unwrap()
                .map(|event| event.event_id),
            Some("event-commit-1".into())
        );
    }

    #[tokio_orchestration::test]
    async fn wait_event_uses_node_configuration() {
        let wait_node = WaitEventNode {
            event_type: "default".into(),
            correlation_key: "default".into(),
            inbox: None,
        };
        let context = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "r".into(),
            flow_version: 1,
            tenant_id: "t".into(),
            run_id: "run".into(),
            node_id: "wait".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::Null,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let spec = node(
            "wait",
            WAIT_EVENT,
            OrchestrationValue::Map(BTreeMap::from([
                (
                    String::from("event_type"),
                    OrchestrationValue::text("approved"),
                ),
                (
                    String::from("correlation_key"),
                    OrchestrationValue::text("order-1"),
                ),
            ])),
        );
        let outcome = wait_node.execute(&spec, context).await.unwrap();
        assert!(
            matches!(outcome, NodeOutcome::Waiting(WaitHandle { key, .. }) if key == "wait:approved:order-1")
        );
    }

    #[test]
    fn wait_event_keys_are_unique_across_event_types_and_nodes() {
        assert_ne!(
            WaitEventNode::wait_key("wait-a", "order.paid", "order-1"),
            WaitEventNode::wait_key("wait-a", "order.cancelled", "order-1")
        );
        assert_ne!(
            WaitEventNode::wait_key("wait-a", "order.paid", "order-1"),
            WaitEventNode::wait_key("wait-b", "order.paid", "order-1")
        );
    }

    #[test]
    fn approval_key_is_stable_across_retries_and_separates_visits() {
        use OrchestrationValue as Value;
        let mut ctx = wait_context();
        ctx.run_id = "r".repeat(1024);
        let mut config = BTreeMap::from([("task_id".into(), Value::text("review"))]);
        let key = |ctx: &NodeContext, config: &BTreeMap<String, Value>| {
            HumanTaskNode::task_key(
                &node("review", HUMAN_TASK, Value::Map(config.clone())),
                ctx,
                "task",
            )
        };
        assert_eq!(key(&ctx, &config).unwrap(), "review");
        config.insert("task_scope".into(), Value::text("step"));
        let initial = key(&ctx, &config).unwrap();
        assert!(initial.len() < 100);
        ctx.attempt += 1;
        assert_eq!(initial, key(&ctx, &config).unwrap());
        for axis in 0..6 {
            let mut other = ctx.clone();
            [
                &mut other.application_id,
                &mut other.runtime_id,
                &mut other.tenant_id,
                &mut other.run_id,
                &mut other.node_id,
                &mut other.step_id,
            ][axis]
                .push('2');
            assert_ne!(initial, key(&other, &config).unwrap());
        }
        ctx.flow_version += 1;
        assert_ne!(initial, key(&ctx, &config).unwrap());
        ctx.tenant_id.clear();
        assert!(key(&ctx, &config).is_err());
        config.insert("task_scope".into(), Value::text("unknown"));
        assert!(key(&wait_context(), &config).is_err());
    }

    #[tokio_orchestration::test]
    async fn business_wait_cannot_claim_a_control_plane_route() {
        let inbox = Arc::new(RecordingInbox::default());
        let mut event = paid_event();
        event.correlation_key = format!("{}private", commands::EVENT_ROUTE_PREFIX);
        inbox.publish(event.clone()).await.unwrap();
        let wait = WaitEventNode {
            event_type: event.event_type.clone(),
            correlation_key: event.correlation_key.clone(),
            inbox: Some(inbox.clone()),
        };
        let spec = node("wait", WAIT_EVENT, OrchestrationValue::Null);
        let mut context = wait_context();
        context.tenant_id = event.tenant_id.clone();
        assert!(matches!(
            wait.execute(&spec, context).await,
            Err(NodeError::NonRetryable(_))
        ));
        assert_eq!(*inbox.events.read().await, vec![event]);
    }

    #[tokio_orchestration::test]
    async fn activity_compensation_and_human_task_keep_explicit_node_semantics() {
        let context = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "r".into(),
            flow_version: 1,
            tenant_id: "t".into(),
            run_id: "run".into(),
            node_id: "node".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::text("payload"),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let spec = node("activity", ACTIVITY, OrchestrationValue::Null);
        let activity = ActivityNode::new(Arc::new(Identity));
        assert!(matches!(
            activity.execute(&spec, context.clone()).await.unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("payload")
        ));

        let compensation = CompensationNode::new(Arc::new(Identity));
        assert!(matches!(
            compensation.execute(&node("comp", COMPENSATION, OrchestrationValue::Null), context.clone()).await.unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("payload")
        ));

        let human = HumanTaskNode {
            task_id: "fallback-task".into(),
            store: None,
        };
        let outcome = human
            .execute(
                &node(
                    "approval",
                    HUMAN_TASK,
                    OrchestrationValue::Map(BTreeMap::from([(
                        String::from("task_id"),
                        OrchestrationValue::text("approve-order-1"),
                    )])),
                ),
                context,
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Waiting(WaitHandle { key, .. }) if key == "approve-order-1"
        ));
    }

    #[tokio_orchestration::test]
    async fn compensation_runner_executes_lifo_and_supports_continue_policy() {
        let stack = Arc::new(parrot_workflow_core::MemoryCompensationStack::default());
        for (sequence, id) in [(1, "undo-a"), (2, "undo-b")] {
            stack
                .push(
                    "run",
                    CompensationEntry {
                        source_activity_id: id.into(),
                        compensation_node_id: id.into(),
                        input: OrchestrationValue::Integer(sequence),
                        completed_sequence: sequence as u64,
                    },
                )
                .await
                .unwrap();
        }
        let runner = CompensationRunner::new(stack.clone(), Arc::new(Identity));
        let context = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "tenant".into(),
            run_id: "run".into(),
            node_id: "compensate".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::Null,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let report = runner
            .run(
                "run",
                context,
                &CancellationHandle::new(),
                CompensationFailurePolicy::Continue,
            )
            .await
            .unwrap();
        assert_eq!(report.attempted, 2);
        assert!(report.failures.is_empty());
        assert!(stack.pop("run").await.unwrap().is_none());
    }

    #[tokio_orchestration::test]
    async fn compensation_runner_does_not_replay_manual_intervention_state() {
        let stack = Arc::new(parrot_workflow_core::MemoryCompensationStack::default());
        stack
            .push(
                "manual-run",
                CompensationEntry {
                    source_activity_id: "charge".into(),
                    compensation_node_id: "refund".into(),
                    input: OrchestrationValue::Null,
                    completed_sequence: 1,
                },
            )
            .await
            .unwrap();
        let state = Arc::new(parrot_workflow_core::MemoryCompensationStateStore::default());
        state
            .save(CompensationRunRecord {
                run_id: "manual-run".into(),
                status: CompensationRunStatus::ManualIntervention,
                original_error: Some("refund requires review".into()),
                attempted: 1,
                failures: vec!["refund requires review".into()],
                updated_unix_ms: 1,
            })
            .await
            .unwrap();
        let runner =
            CompensationRunner::new(stack.clone(), Arc::new(Identity)).with_state_store(state);
        let context = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "tenant".into(),
            run_id: "manual-run".into(),
            node_id: "compensate".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::Null,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let report = runner
            .run(
                "manual-run",
                context,
                &CancellationHandle::new(),
                CompensationFailurePolicy::ManualIntervention,
            )
            .await
            .unwrap();
        assert!(report.manual_intervention_required);
        assert_eq!(report.attempted, 1);
        assert!(stack.pop("manual-run").await.unwrap().is_some());
    }

    fn wait_context() -> NodeContext {
        NodeContext {
            application_id: "workflow".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "tenant".into(),
            run_id: "run".into(),
            node_id: "wait".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::Null,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        }
    }

    #[tokio_orchestration::test]
    async fn external_event_claims_do_not_cross_inboxes_or_application_scopes() {
        let spec = node("wait", WAIT_EVENT, OrchestrationValue::Null);
        let mut ctx = wait_context();
        ctx.run_id = "isolated-events".into();
        let mut other = ctx.clone();
        other.application_id = "second-application".into();
        let first = Arc::new(RecordingInbox::default());
        let second = Arc::new(RecordingInbox::default());
        let make = |inbox| WaitEventNode {
            event_type: "order.paid".into(),
            correlation_key: "order-1".into(),
            inbox: Some(inbox),
        };
        let a = make(first.clone());
        let b = make(second.clone());
        let mut event = paid_event();
        first.publish(event.clone()).await.unwrap();
        event.payload = OrchestrationValue::text("second");
        second.publish(event).await.unwrap();
        assert!(matches!(a.execute(&spec, ctx.clone()).await.unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("paid")));
        assert!(matches!(b.execute(&spec, ctx.clone()).await.unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("second")));
        assert!(matches!(
            a.execute(&spec, other.clone()).await.unwrap(),
            NodeOutcome::Waiting(_)
        ));
        a.on_abort(&spec, &other, &OrchestrationValue::Null)
            .await
            .unwrap();
        assert_eq!(first.claims.read().await.len(), 1);
        b.on_abort(&spec, &ctx, &OrchestrationValue::Null)
            .await
            .unwrap();
        a.on_commit(&spec, &ctx, &OrchestrationValue::text("paid"))
            .await
            .unwrap();
        assert!(first.claims.read().await.is_empty());
        assert!(second.claims.read().await.is_empty());
        assert_eq!(
            second
                .take("tenant", "order.paid", "order-1")
                .await
                .unwrap()
                .unwrap()
                .payload,
            OrchestrationValue::text("second")
        );
    }

    #[tokio_orchestration::test]
    async fn human_task_recovery_rejects_foreign_and_inconsistent_results() {
        use parrot_workflow_core::MemoryHumanTaskStore;
        let spec = node("approval", HUMAN_TASK, OrchestrationValue::Null);
        let context = wait_context();
        let approved = HumanTaskRecord {
            task_id: "approval".into(),
            run_id: context.run_id.clone(),
            tenant_id: context.tenant_id.clone(),
            assignee: "alice".into(),
            candidate_groups: vec![],
            title: "approval".into(),
            input: context.input.clone(),
            status: HumanTaskStatus::Approved,
            due_unix_ms: None,
            version: 1,
            result: Some(OrchestrationValue::text("confidential")),
        };
        for (case, record) in [
            (
                "tenant",
                HumanTaskRecord {
                    tenant_id: "foreign".into(),
                    ..approved.clone()
                },
            ),
            (
                "run",
                HumanTaskRecord {
                    run_id: "other".into(),
                    ..approved.clone()
                },
            ),
            (
                "input",
                HumanTaskRecord {
                    input: OrchestrationValue::Integer(42),
                    ..approved.clone()
                },
            ),
            (
                "pending",
                HumanTaskRecord {
                    status: HumanTaskStatus::Created,
                    ..approved.clone()
                },
            ),
            (
                "missing result",
                HumanTaskRecord {
                    result: None,
                    ..approved
                },
            ),
        ] {
            let store = Arc::new(MemoryHumanTaskStore::default());
            store.create(record).await.unwrap();
            let human = HumanTaskNode {
                task_id: "approval".into(),
                store: Some(store),
            };
            assert!(
                matches!(
                    human.execute(&spec, context.clone()).await,
                    Err(NodeError::NonRetryable(_))
                ),
                "accepted mismatched {case}"
            );
        }
    }

    #[tokio_orchestration::test]
    async fn waiting_nodes_claim_inbox_events_and_human_task_results() {
        let context = wait_context();
        let inbox = Arc::new(parrot_workflow_core::MemoryExternalEventInbox::default());
        inbox
            .publish(parrot_workflow_core::ExternalEvent {
                event_id: "event-1".into(),
                tenant_id: "tenant".into(),
                event_type: "order.paid".into(),
                correlation_key: "order-1".into(),
                payload: OrchestrationValue::text("paid"),
                occurred_unix_ms: 1,
                source: "payments".into(),
            })
            .await
            .unwrap();
        let wait = WaitEventNode {
            event_type: "order.paid".into(),
            correlation_key: "order-1".into(),
            inbox: Some(inbox),
        };
        assert!(matches!(
            wait.execute(&node("wait", WAIT_EVENT, OrchestrationValue::Null), context.clone())
                .await
                .unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("paid")
        ));

        let store = Arc::new(parrot_workflow_core::MemoryHumanTaskStore::default());
        let human = HumanTaskNode {
            task_id: "approval".into(),
            store: Some(store.clone()),
        };
        let task = node(
            "approval",
            HUMAN_TASK,
            OrchestrationValue::Map(BTreeMap::from([
                ("task_id".into(), OrchestrationValue::text("approval")),
                ("assignee".into(), OrchestrationValue::text("alice")),
            ])),
        );
        assert!(matches!(
            human.execute(&task, context.clone()).await.unwrap(),
            NodeOutcome::Waiting(_)
        ));
        store
            .complete(
                "approval",
                "tenant",
                "alice",
                0,
                parrot_workflow_core::HumanTaskDecision::Approve {
                    output: OrchestrationValue::text("approved"),
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            human.execute(&task, context.clone()).await.unwrap(),
            NodeOutcome::Completed { output, .. } if output == OrchestrationValue::text("approved")
        ));
        let mut incompatible = task;
        incompatible.output_schema =
            SchemaDescriptor::native("approval", 1, SchemaKind::Bool).unwrap();
        assert!(matches!(
            human.execute(&incompatible, context).await,
            Err(NodeError::NonRetryable(_))
        ));
    }

    #[tokio_orchestration::test]
    async fn subflow_charges_actual_usage_before_parent_continues() {
        for (limit, explicit, steps, allowed) in [
            (2, false, 2, false),
            (1, false, 10, false),
            (2, true, 3, true),
            (2, false, 10, true),
        ] {
            let mut pay = node("pay", ACTIVITY, OrchestrationValue::Null);
            for (key, amount) in [("external_calls", 1), ("bytes", 10), ("cost_micros", 20)] {
                pay.metadata.insert(
                    format!("parrot.budget.{key}"),
                    OrchestrationValue::Integer(amount),
                );
            }
            let mut child_def = wait_event_definition();
            child_def.wait_events.clear();
            child_def.flow.nodes = vec![pay.clone()];
            child_def.flow.transitions.clear();
            let child = Arc::new(
                WorkflowRuntime::new(child_def.clone(), workflow_registry(Arc::new(Identity)))
                    .unwrap(),
            );
            let mut child_node = node("child", SUBFLOW, OrchestrationValue::Null);
            if explicit {
                child_node.metadata.insert(
                    "parrot.budget.external_calls".into(),
                    OrchestrationValue::Integer(2),
                );
            }
            let mut parent = child_def;
            parent.flow.id = "parent".into();
            parent.id = parent.flow.id.clone();
            parent.flow.nodes = vec![child_node, pay];
            parent.flow.transitions = vec![TransitionSpec {
                from: "child".into(),
                to: "pay".into(),
                condition: parrot_orchestration_core::TransitionCondition::Always,
            }];
            let relationships = Arc::new(parrot_workflow_core::MemorySubflowStore::default());
            let parent = WorkflowRuntime::new(
                parent,
                workflow_registry_with_subflow_store(
                    Arc::new(Identity),
                    child,
                    relationships.clone(),
                ),
            )
            .unwrap();
            for _ in 0..2 {
                let store = Arc::new(MemoryCheckpointStore::default());
                let result = parent
                    .run_with_cancel_and_budget_context_and_checkpoint(
                        "run",
                        OrchestrationValue::Null,
                        &CancellationHandle::new(),
                        BudgetSnapshot {
                            max_external_calls: limit,
                            max_bytes: 20,
                            max_cost_micros: 40,
                            ..BudgetSnapshot::new(steps, 10000)
                        },
                        RunContextOverrides::default(),
                        store.clone(),
                    )
                    .await;
                assert_eq!(
                    result.is_ok(),
                    allowed,
                    "limit={limit}, explicit={explicit}, err={:?}",
                    result.err()
                );
                let cp = store.load("run").await.unwrap().unwrap();
                let b = cp.admission.unwrap().budget;
                assert_eq!(cp.steps, if allowed { 3 } else { 2 });
                assert_eq!(b.consumed_steps, cp.steps);
                let charged = if allowed { 2 } else { 1 };
                assert_eq!(
                    (
                        b.consumed_external_calls,
                        b.consumed_bytes,
                        b.consumed_cost_micros
                    ),
                    (charged, u64::from(charged) * 10, u64::from(charged) * 20)
                );
                assert_eq!(cp.completed_nodes.contains("pay"), allowed);
                let receipt = relationships
                    .get("run/subflow/child")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    receipt.usage,
                    Some(ResourceCost {
                        external_calls: 1,
                        bytes: 10,
                        cost_micros: 20
                    })
                );
            }
        }
    }

    #[tokio_orchestration::test]
    async fn auto_compensation_only_runs_after_confirmed_child_failure() {
        use parrot_orchestration_core::{TransitionCondition, TransitionSpec};
        use parrot_orchestration_runtime::MemoryNode;
        use parrot_workflow_core::SubflowFailurePolicy;
        let definition = |id: &str, nodes| WorkflowDefinition {
            id: id.into(),
            version: 1,
            flow: FlowDefinition {
                id: id.into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes,
                transitions: vec![],
                policies: ExecutionPolicies::default(),
            },
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        };
        use CompensationFailurePolicy::{Continue, ManualIntervention, Stop};
        for (fail, refund_error, policy) in [
            (false, false, Stop),
            (true, false, Continue),
            (true, true, Continue),
            (true, true, Stop),
            (true, true, ManualIntervention),
        ] {
            let mut parent = definition(
                "parent",
                vec![
                    node("a", ACTIVITY, OrchestrationValue::Map(Default::default())),
                    node("b", ACTIVITY, OrchestrationValue::Map(Default::default())),
                    node("call", SUBFLOW, OrchestrationValue::Null),
                ],
            );
            parent.compensation =
                BTreeMap::from([("a".into(), "undo-a".into()), ("b".into(), "undo-b".into())]);
            for (from, to) in [("a", "b"), ("b", "call")] {
                parent.flow.transitions.push(TransitionSpec {
                    from: from.into(),
                    to: to.into(),
                    condition: TransitionCondition::Always,
                });
            }
            let parent = parent
                .with_subflow_failure_policy("call", SubflowFailurePolicy::Compensate { policy })
                .unwrap();
            let work = MemoryNode::new(move |_| {
                if fail {
                    Err("declined".into())
                } else {
                    Ok(OrchestrationValue::text("paid"))
                }
            });
            let child = WorkflowRuntime::new(
                definition(
                    "child",
                    vec![node("work", "work", OrchestrationValue::Null)],
                ),
                NodeRegistry::default().with_executor("work", Arc::new(work)),
            )
            .unwrap();
            let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
            let log = calls.clone();
            let exec = MemoryNode::new(move |ctx| {
                log.lock().unwrap().push(ctx.node_id.clone());
                if ctx.node_id == "undo-b" && refund_error {
                    return Err("refund rejected".into());
                }
                Ok(OrchestrationValue::text(ctx.node_id))
            });
            let rt = WorkflowRuntime::new(
                parent,
                workflow_registry_with_subflow(Arc::new(exec), Arc::new(child)),
            )
            .unwrap();
            assert!(rt
                .run("missing-tenant", OrchestrationValue::text("order"))
                .await
                .is_err());
            assert!(calls.lock().unwrap().is_empty());
            let result = rt
                .run_with_cancel_and_context(
                    "parent-1",
                    OrchestrationValue::text("order"),
                    &CancellationHandle::new(),
                    BudgetSnapshot::new(50, 30000),
                    RunContextOverrides {
                        tenant_id: "tenant-a".into(),
                        ..Default::default()
                    },
                )
                .await;
            if fail {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("declined"), "{error}");
                assert_eq!(error.contains("refund rejected"), refund_error, "{error}");
                assert_eq!(
                    error.contains("manual intervention"),
                    policy == ManualIntervention
                );
                let expected = if refund_error && policy != Continue {
                    vec!["a", "b", "undo-b"]
                } else {
                    vec!["a", "b", "undo-b", "undo-a"]
                };
                assert_eq!(*calls.lock().unwrap(), expected);
            } else {
                assert_eq!(result.unwrap().output, OrchestrationValue::text("paid"));
                assert_eq!(*calls.lock().unwrap(), vec!["a", "b"]);
            }
        }
    }

    #[tokio_orchestration::test]
    async fn retry_child_keeps_input_and_successors_after_restartable_failures() {
        use parrot_orchestration_core::{TransitionCondition, TransitionSpec};
        use parrot_orchestration_runtime::MemoryNode;
        use parrot_workflow_core::{SubflowFailurePolicy, SubflowRetrySafety};
        let definition = |id: &str, nodes| WorkflowDefinition {
            id: id.into(),
            version: 1,
            flow: FlowDefinition {
                id: id.into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes,
                transitions: vec![],
                policies: ExecutionPolicies::default(),
            },
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        };
        let mut parent = definition(
            "parent",
            vec![
                node("call", SUBFLOW, OrchestrationValue::Null),
                node("finish", "finish", OrchestrationValue::Null),
            ],
        );
        parent.flow.transitions.push(TransitionSpec {
            from: "call".into(),
            to: "finish".into(),
            condition: TransitionCondition::Always,
        });
        let retry = |max_attempts, safety| {
            parent.clone().with_subflow_failure_policy(
                "call",
                SubflowFailurePolicy::Retry {
                    max_attempts,
                    backoff_ms: 1,
                    safety,
                },
            )
        };
        for attempts in [0, 1, 65, u32::MAX] {
            assert!(retry(attempts, SubflowRetrySafety::ReadOnly).is_err());
        }
        assert!(retry(
            2,
            SubflowRetrySafety::Idempotent {
                business_key: " ".into()
            }
        )
        .is_err());
        let plan = retry(4, SubflowRetrySafety::ReadOnly).unwrap();
        let mut corrupt = plan.flow.clone();
        let edge = corrupt
            .transitions
            .iter_mut()
            .find(|e| e.condition.is_failure())
            .unwrap();
        edge.condition = TransitionCondition::RetryOnFailure {
            attempt: 3,
            backoff_ms: 1,
        };
        assert!(corrupt.validate().is_err());
        for target in [1i64, 2, 4] {
            let work = MemoryNode::new(move |ctx| {
                assert_eq!(ctx.input, OrchestrationValue::text("original"));
                if ctx.metadata["parrot.workflow.retry.attempt"]
                    == OrchestrationValue::Integer(target)
                {
                    Ok(OrchestrationValue::text("ok"))
                } else {
                    Err("temporary".into())
                }
            });
            let child = WorkflowRuntime::new(
                definition(
                    "child",
                    vec![node("work", "work", OrchestrationValue::Null)],
                ),
                NodeRegistry::default().with_executor("work", Arc::new(work)),
            )
            .unwrap();
            let finish = MemoryNode::new(|ctx| {
                assert_eq!(ctx.input, OrchestrationValue::text("ok"));
                Ok(OrchestrationValue::text("complete"))
            });
            let rt = WorkflowRuntime::new(
                plan.clone(),
                NodeRegistry::default()
                    .with_executor(SUBFLOW, Arc::new(SubflowNode::new(Arc::new(child))))
                    .with_executor("finish", Arc::new(finish)),
            )
            .unwrap();
            let result = rt
                .run("p", OrchestrationValue::text("original"))
                .await
                .unwrap();
            assert_eq!(result.output, OrchestrationValue::text("complete"));
            assert_eq!(result.steps, 2 * target as u32 + 1);
        }
    }

    #[tokio_orchestration::test]
    async fn failed_child_metering_survives_interrupted_parent_and_replay() {
        use parrot_orchestration_runtime::MemoryNode;
        use parrot_workflow_core::{MemorySubflowStore, SubflowFailurePolicy};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Interrupted(Arc<MemoryCheckpointStore>);
        #[async_trait]
        impl CheckpointStore for Interrupted {
            async fn load(&self, id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
                self.0.load(id).await
            }
            async fn save(&self, cp: RunCheckpoint) -> Result<(), DurableError> {
                self.0.save(cp).await
            }
            async fn compare_and_set_fenced(
                &self,
                run: &str,
                expected: u64,
                token: u64,
                cp: RunCheckpoint,
            ) -> Result<(), DurableError> {
                if cp.completed_nodes.contains("child") {
                    return Err(DurableError::Store("parent interrupted".into()));
                }
                self.0
                    .compare_and_set_fenced(run, expected, token, cp)
                    .await
            }
        }
        let mut pay = node("pay", "pay", OrchestrationValue::Null);
        for (key, amount) in [("external_calls", 1), ("bytes", 10), ("cost_micros", 20)] {
            pay.metadata.insert(
                format!("parrot.budget.{key}"),
                OrchestrationValue::Integer(amount),
            );
        }
        let mut def = wait_event_definition();
        def.wait_events.clear();
        def.flow.transitions.clear();
        def.flow.nodes = vec![pay];
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let pay = MemoryNode::new(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Err("declined".into())
        });
        let child = WorkflowRuntime::new(
            def.clone(),
            NodeRegistry::default().with_executor("pay", Arc::new(pay)),
        )
        .unwrap();
        def.flow.id = "parent".into();
        def.id = def.flow.id.clone();
        def.flow.nodes = vec![
            node("child", SUBFLOW, OrchestrationValue::Null),
            node("catch", "catch", OrchestrationValue::Null),
        ];
        let def = def
            .with_subflow_failure_policy(
                "child",
                SubflowFailurePolicy::Route {
                    node_id: "catch".into(),
                },
            )
            .unwrap();
        let records = Arc::new(MemorySubflowStore::default());
        let parent = WorkflowRuntime::new(
            def,
            NodeRegistry::default()
                .with_executor(
                    SUBFLOW,
                    Arc::new(
                        SubflowNode::new(Arc::new(child)).with_relationship_store(records.clone()),
                    ),
                )
                .with_executor(
                    "catch",
                    Arc::new(MemoryNode::new(|_| Ok(OrchestrationValue::text("caught")))),
                ),
        )
        .unwrap();
        for interrupt in [true, false] {
            let store = Arc::new(MemoryCheckpointStore::default());
            let checkpoint: Arc<dyn CheckpointStore> = if interrupt {
                Arc::new(Interrupted(store.clone()))
            } else {
                store.clone()
            };
            let result = parent
                .run_with_cancel_and_budget_context_and_checkpoint(
                    "run",
                    OrchestrationValue::Null,
                    &CancellationHandle::new(),
                    BudgetSnapshot {
                        max_external_calls: 5,
                        max_bytes: 50,
                        max_cost_micros: 100,
                        ..BudgetSnapshot::new(10, 60000)
                    },
                    Default::default(),
                    checkpoint,
                )
                .await;
            let receipt = records.get("run/subflow/child").await.unwrap().unwrap();
            assert_eq!(receipt.status, SubflowStatus::Failed);
            assert_eq!(receipt.child_steps, Some(1));
            assert_eq!(
                receipt.usage,
                Some(ResourceCost {
                    external_calls: 1,
                    bytes: 10,
                    cost_micros: 20
                })
            );
            let result = if interrupt {
                assert!(matches!(result, Err(RuntimeError::NodeFailed { message, .. }) if message.contains("parent interrupted")));
                let cp = store.load("run").await.unwrap().unwrap();
                parent.inline_runtime().resume_from_checkpoint(cp, &CancellationHandle::new(), false, store.clone()).await
            } else { result }.unwrap();
            assert_eq!(result.output, OrchestrationValue::text("caught"));
            assert_eq!(result.steps, 3);
            let budget = store
                .load("run")
                .await
                .unwrap()
                .unwrap()
                .admission
                .unwrap()
                .budget;
            assert_eq!(
                (
                    budget.consumed_steps,
                    budget.consumed_external_calls,
                    budget.consumed_bytes,
                    budget.consumed_cost_micros
                ),
                (3, 1, 10, 20)
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio_orchestration::test]
    async fn failure_route_selects_only_confirmed_inline_failures() {
        use parrot_orchestration_runtime::MemoryNode;
        use parrot_workflow_core::SubflowFailurePolicy::{Fail, Route};
        let definition = |id: &str, nodes| WorkflowDefinition {
            id: id.into(),
            version: 1,
            flow: FlowDefinition {
                id: id.into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes,
                transitions: vec![],
                policies: ExecutionPolicies::default(),
            },
            activities: vec![],
            timers: vec![],
            wait_events: vec![],
            human_tasks: vec![],
            subflows: vec![],
            compensation: Default::default(),
        };
        let parent = definition(
            "parent",
            vec![
                node("call", SUBFLOW, OrchestrationValue::Null),
                node("catch", "catch", OrchestrationValue::Null),
            ],
        );
        assert!(parent
            .clone()
            .with_subflow_failure_policy("catch", Fail)
            .is_err());
        assert!(parent
            .clone()
            .with_subflow_failure_policy(
                "call",
                Route {
                    node_id: "absent".into()
                }
            )
            .is_err());
        let route = Route {
            node_id: "catch".into(),
        };
        let parent = parent
            .with_subflow_failure_policy("call", route.clone())
            .unwrap();
        assert_eq!(
            parent
                .clone()
                .with_subflow_failure_policy("call", route)
                .unwrap(),
            parent
        );
        assert!(parent
            .clone()
            .with_subflow_failure_policy("call", Fail)
            .is_err());
        for fails in [false, true] {
            let work = MemoryNode::new(move |_| {
                if fails {
                    Err("denied".into())
                } else {
                    Ok(OrchestrationValue::text("allowed"))
                }
            });
            let child = WorkflowRuntime::new(
                definition(
                    "child",
                    vec![node("work", "work", OrchestrationValue::Null)],
                ),
                NodeRegistry::default().with_executor("work", Arc::new(work)),
            )
            .unwrap();
            let handler = MemoryNode::new(move |ctx| {
                assert!(fails);
                let OrchestrationValue::Map(error) = ctx.input else {
                    panic!("missing error")
                };
                assert_eq!(error["node_id"], OrchestrationValue::text("call"));
                Ok(OrchestrationValue::text("handled"))
            });
            let rt = WorkflowRuntime::new(
                parent.clone(),
                NodeRegistry::default()
                    .with_executor(SUBFLOW, Arc::new(SubflowNode::new(Arc::new(child))))
                    .with_executor("catch", Arc::new(handler)),
            )
            .unwrap();
            let result = rt
                .run("p", OrchestrationValue::text("order"))
                .await
                .unwrap();
            assert_eq!(
                result.output,
                OrchestrationValue::text(if fails { "handled" } else { "allowed" })
            );
            assert_eq!(result.steps, if fails { 3 } else { 2 });
        }
    }

    #[tokio_orchestration::test]
    async fn subflow_node_runs_a_child_workflow() {
        let child_definition = WorkflowDefinition {
            id: "child-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "child-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("child", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let child = Arc::new(
            WorkflowRuntime::new(child_definition, workflow_registry(Arc::new(Identity))).unwrap(),
        );
        let relationships = Arc::new(parrot_workflow_core::MemorySubflowStore::default());
        let parent_definition = WorkflowDefinition {
            id: "parent-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "parent-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("child", SUBFLOW, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let parent = WorkflowRuntime::new(
            parent_definition,
            workflow_registry_with_subflow_store(Arc::new(Identity), child, relationships.clone()),
        )
        .unwrap();
        let result = parent
            .run("parent-run", OrchestrationValue::text("nested"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("nested"));
        let relationship = relationships
            .get("parent-run/subflow/child")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(relationship.status, SubflowStatus::Completed);
        assert_eq!(
            relationship.result,
            Some(OrchestrationValue::text("nested"))
        );
    }

    #[tokio_orchestration::test]
    async fn subflow_resolves_declared_version_and_input() {
        let child_definition = |version| WorkflowDefinition {
            id: "child-flow".into(),
            version,
            flow: FlowDefinition {
                id: "child-flow".into(),
                version,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("child", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let child_v1 = Arc::new(
            WorkflowRuntime::new(child_definition(1), workflow_registry(Arc::new(Identity)))
                .unwrap(),
        );
        let child_v2 = Arc::new(
            WorkflowRuntime::new(child_definition(2), workflow_registry(Arc::new(Identity)))
                .unwrap(),
        );
        let versions = Arc::new(WorkflowVersionRegistry::new());
        versions.register(child_v1.clone()).await.unwrap();
        versions.register(child_v2).await.unwrap();
        let parent_definition = WorkflowDefinition {
            id: "parent-versioned".into(),
            version: 1,
            flow: FlowDefinition {
                id: "parent-versioned".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node(
                    "child",
                    SUBFLOW,
                    OrchestrationValue::Map(BTreeMap::from([
                        ("workflow_id".into(), OrchestrationValue::text("child-flow")),
                        ("workflow_version".into(), OrchestrationValue::text("2")),
                        ("input".into(), OrchestrationValue::text("declared-input")),
                    ])),
                )],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let parent = WorkflowRuntime::new(
            parent_definition,
            workflow_registry_with_subflow_version_registry(
                Arc::new(Identity),
                child_v1,
                versions,
                None,
            ),
        )
        .unwrap();
        let result = parent
            .run("versioned-parent", OrchestrationValue::text("parent-input"))
            .await
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("declared-input"));
    }

    #[tokio_orchestration::test]
    async fn subflow_rejects_partial_metering_from_external_store_before_replay() {
        struct PartialReceipt;
        #[async_trait]
        impl SubflowStore for PartialReceipt {
            async fn get(&self, id: &str) -> Result<Option<SubflowRecord>, String> {
                Ok(Some(SubflowRecord {
                    parent_run_id: "run".into(),
                    parent_node_id: "wait".into(),
                    parent_budget_version: 0,
                    child_run_id: id.into(),
                    status: SubflowStatus::Completed,
                    result: Some(OrchestrationValue::text("done")),
                    error: None,
                    usage: None,
                    child_steps: Some(1),
                }))
            }
            async fn claim_start(&self, _: SubflowRecord) -> Result<(SubflowRecord, bool), String> {
                panic!("malformed receipt must not restart the child")
            }
            async fn update(&self, _: SubflowRecord) -> Result<(), String> {
                panic!("malformed receipt must not be overwritten")
            }
        }
        let runtime = WorkflowRuntime::new(
            wait_event_definition(),
            workflow_registry(Arc::new(Identity)),
        )
        .unwrap();
        let executor =
            SubflowNode::new(Arc::new(runtime)).with_relationship_store(Arc::new(PartialReceipt));
        let spec = node("wait", SUBFLOW, OrchestrationValue::Null);
        let context = wait_context();
        assert!(matches!(executor.execute(&spec, context.clone()).await,
            Err(NodeError::NonRetryable(message)) if message.contains("metering")));
        assert!(
            matches!(executor.resolution_proof(&spec, &context, "run/subflow/wait").await,
            Err(RuntimeError::InvalidInput(message)) if message.contains("metering"))
        );
    }

    #[tokio_orchestration::test]
    async fn subflow_does_not_restart_an_existing_running_child() {
        let child_definition = WorkflowDefinition {
            id: "child-flow".into(),
            version: 1,
            flow: FlowDefinition {
                id: "child-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![node("child", ACTIVITY, OrchestrationValue::Null)],
                transitions: Vec::new(),
                policies: ExecutionPolicies::default(),
            },
            activities: Vec::new(),
            timers: Vec::new(),
            wait_events: Vec::new(),
            human_tasks: Vec::new(),
            subflows: Vec::new(),
            compensation: BTreeMap::new(),
        };
        let child = Arc::new(
            WorkflowRuntime::new(child_definition, workflow_registry(Arc::new(Identity))).unwrap(),
        );
        let relationships = Arc::new(parrot_workflow_core::MemorySubflowStore::default());
        relationships
            .admit(SubflowRecord {
                child_steps: None,
                usage: None,
                parent_run_id: "parent-run".into(),
                parent_node_id: "child".into(),
                child_run_id: "parent-run/subflow/child".into(),
                parent_budget_version: 0,
                status: SubflowStatus::Running,
                error: None,
                result: None,
            })
            .await
            .unwrap();
        let subflow_node = SubflowNode::new(child)
            .with_version_registry(Arc::new(WorkflowVersionRegistry::default()))
            .with_relationship_store(relationships);
        let context = NodeContext {
            application_id: "workflow".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "tenant".into(),
            run_id: "parent-run".into(),
            node_id: "child".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::text("input"),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: None,
        };
        let outcome = subflow_node
            .execute(
                &node(
                    "child",
                    SUBFLOW,
                    OrchestrationValue::Map(BTreeMap::from([
                        (
                            "workflow_id".into(),
                            OrchestrationValue::text("retired-child"),
                        ),
                        ("workflow_version".into(), OrchestrationValue::text("9")),
                    ])),
                ),
                context,
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, .. }
                if operation_id == "parent-run/subflow/child"
        ));
    }
}
