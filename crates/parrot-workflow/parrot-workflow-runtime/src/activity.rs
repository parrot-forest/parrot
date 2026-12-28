//! Long activities report business progress independently of worker lease renewal.
use super::{now_unix_ms, CancellationHandle, NodeError, NodeExecutor, RuntimeError};
use async_trait::async_trait;
use parrot_orchestration_core::{
    NodeContext, NodeFailure, NodeOutcome, NodeSpec, OrchestrationValue as Value, ResourceCost,
};
pub use parrot_workflow_core::activity::*;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio_orchestration::sync::watch;

fn digest(value: &impl serde::Serialize) -> Result<[u8; 32], ActivityError> {
    Ok(Sha256::digest(serde_json::to_vec(value).map_err(|_| ActivityError::Invalid)?).into())
}

fn input_digest(node: &NodeSpec, ctx: &NodeContext) -> Result<[u8; 32], ActivityError> {
    digest(&(node, &ctx.input, &ctx.state, &ctx.metadata))
}

/// The operation ID is an idempotency key across retries. Implementations
/// must never dispatch a new write from the read-only reconciliation method.
#[async_trait]
pub trait LongActivity: Send + Sync {
    async fn run(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        activity: &mut ActivityContext<'_>,
    ) -> Result<Value, ActivityError>;

    async fn reconcile(
        &self,
        _key: &ActivityKey,
        _operation_id: &str,
    ) -> Result<Value, ActivityError> {
        Err(ActivityError::Unknown)
    }
}

pub struct ActivityContext<'a> {
    owner: &'a HeartbeatActivity,
    record: ActivityRecord,
    cancellation: &'a CancellationHandle,
    deadline: watch::Sender<u64>,
}

impl ActivityContext<'_> {
    pub fn run_id(&self) -> &str {
        &self.record.key.run_id
    }
    pub fn activity_id(&self) -> &str {
        &self.record.key.activity_id
    }
    pub fn operation_id(&self) -> &str {
        &self.record.operation_id
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled() || now_unix_ms() >= self.record.expires_unix_ms
    }

    /// A successful heartbeat is durable before the watchdog advances.
    pub async fn heartbeat(&mut self, details: Value) -> Result<(), ActivityError> {
        if self.cancellation.is_cancelled() {
            return Err(ActivityError::Cancelled);
        }
        self.record = self
            .owner
            .store
            .update_activity(
                &self.record.key,
                self.record.revision,
                ActivityUpdate::Heartbeat(details),
            )
            .await?;
        self.deadline.send_replace(self.record.expires_unix_ms);
        Ok(())
    }

    pub async fn reconcile(&self, operation_id: &str) -> Result<Value, ActivityError> {
        if operation_id != self.operation_id() {
            return Err(ActivityError::Conflict);
        }
        if self.is_cancelled() {
            return Err(ActivityError::Cancelled);
        }
        self.owner
            .handler
            .reconcile(&self.record.key, operation_id)
            .await
    }
}

#[derive(Clone)]
pub struct HeartbeatActivity {
    store: Arc<dyn ActivityStore>,
    handler: Arc<dyn LongActivity>,
    worker: String,
    heartbeat_ms: u64,
    effect: ActivityEffect,
}

impl HeartbeatActivity {
    pub fn new(
        store: Arc<dyn ActivityStore>,
        handler: Arc<dyn LongActivity>,
        worker: impl Into<String>,
        heartbeat_ms: u64,
        effect: ActivityEffect,
    ) -> Result<Self, ActivityError> {
        let worker = worker.into();
        if worker.trim().is_empty() || heartbeat_ms == 0 || heartbeat_ms > i64::MAX as u64 {
            return Err(ActivityError::Invalid);
        }
        Ok(Self {
            store,
            handler,
            worker,
            heartbeat_ms,
            effect,
        })
    }

    pub fn key(ctx: &NodeContext) -> ActivityKey {
        ActivityKey {
            application_id: ctx.application_id.clone(),
            runtime_id: ctx.runtime_id.clone(),
            tenant_id: ctx.tenant_id.clone(),
            run_id: ctx.run_id.clone(),
            flow_version: ctx.flow_version,
            activity_id: ctx.node_id.clone(),
            step_id: ctx.step_id.clone(),
        }
    }

    pub fn operation_id(ctx: &NodeContext) -> String {
        let identity = serde_json::to_vec(&Self::key(ctx)).expect("string and integer identity");
        format!("activity:v1:{:x}", Sha256::digest(identity))
    }

    async fn existing(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<ActivityRecord>, ActivityError> {
        let key = Self::key(ctx);
        let Some(record) = self.store.load_activity(&key).await? else {
            return Ok(None);
        };
        record.validate(&key)?;
        if record.operation_id != Self::operation_id(ctx)
            || record.input_digest != input_digest(node, ctx)?
            || record.effect != self.effect
            || record.attempt > node.max_attempts
            || ctx
                .deadline_unix_ms
                .is_some_and(|limit| record.deadline_unix_ms > limit)
        {
            return Err(ActivityError::Conflict);
        }
        Ok(Some(record))
    }

    /// Explicitly look up an interrupted operation and save a confirmed
    /// result. Use the original active node and context from the checkpoint.
    pub async fn reconcile(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        id: &str,
    ) -> Result<Value, ActivityError> {
        if id != Self::operation_id(ctx) || node.id != ctx.node_id {
            return Err(ActivityError::Conflict);
        }
        let mut record = self
            .existing(node, ctx)
            .await?
            .ok_or(ActivityError::Unknown)?;
        if record.attempt != ctx.attempt {
            return Err(ActivityError::Conflict);
        }
        if record.status == ActivityStatus::Started {
            record = self
                .store
                .update_activity(&record.key, record.revision, ActivityUpdate::Expire)
                .await?;
        }
        match &record.status {
            ActivityStatus::Completed {
                output,
                output_digest,
            } if *output_digest == digest(output)? => return Ok(output.clone()),
            ActivityStatus::Unknown => {}
            _ => return Err(ActivityError::Conflict),
        }
        let output = self.handler.reconcile(&record.key, id).await?;
        output
            .validate(Default::default())
            .map_err(|_| ActivityError::Invalid)?;
        let update = ActivityUpdate::Reconcile {
            operation_id: id.to_owned(),
            output: output.clone(),
            output_digest: digest(&output)?,
        };
        self.store
            .update_activity(&record.key, record.revision, update)
            .await?;
        Ok(output)
    }

    async fn run_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        cancel: &CancellationHandle,
    ) -> Result<NodeOutcome, ActivityError> {
        let key = Self::key(ctx);
        let operation_id = Self::operation_id(ctx);
        let prior = self.existing(node, ctx).await?;
        if let Some(old) = &prior {
            if old.attempt == ctx.attempt {
                return receipt(old);
            }
        }
        let deadline = ctx.deadline_unix_ms.unwrap_or_else(|| {
            now_unix_ms().saturating_add(
                ctx.budget
                    .max_wall_time_ms
                    .saturating_sub(ctx.budget.consumed_wall_time_ms),
            )
        });
        if cancel.is_cancelled() {
            return Err(ActivityError::Cancelled);
        }
        let record = self
            .store
            .update_activity(
                &key,
                prior.map_or(0, |old| old.revision),
                ActivityUpdate::Start {
                    operation_id: operation_id.clone(),
                    input_digest: input_digest(node, ctx)?,
                    effect: self.effect,
                    worker: self.worker.clone(),
                    attempt: ctx.attempt,
                    heartbeat_timeout_ms: self.heartbeat_ms,
                    deadline_unix_ms: deadline,
                },
            )
            .await?;
        let (deadline, mut expiry) = watch::channel(record.expires_unix_ms);
        let mut activity = ActivityContext {
            record,
            owner: self,
            cancellation: cancel,
            deadline,
        };
        let result = {
            let future = self.handler.run(node, ctx, &mut activity);
            tokio_orchestration::pin!(future);
            loop {
                let limit = *expiry.borrow_and_update();
                let remaining = limit.saturating_sub(now_unix_ms());
                if remaining == 0 {
                    break Err(ActivityError::Expired);
                }
                tokio_orchestration::select! {
                    biased;
                    _=cancel.cancelled()=>break Err(ActivityError::Cancelled),
                    _=expiry.changed()=>continue,
                    _=tokio_orchestration::time::sleep(Duration::from_millis(remaining))=>continue,
                    result=&mut future=>break result,
                }
            }
        };
        let update = match result {
            Ok(output) => {
                output
                    .validate(Default::default())
                    .map_err(|_| ActivityError::Invalid)?;
                ActivityUpdate::Finish(ActivityStatus::Completed {
                    output_digest: digest(&output)?,
                    output,
                })
            }
            Err(ActivityError::Expired) => ActivityUpdate::Expire,
            Err(ActivityError::Failed { code, retryable }) => {
                ActivityUpdate::Finish(ActivityStatus::Failed {
                    code,
                    retryable: retryable && self.effect != ActivityEffect::ExternalWrite,
                })
            }
            Err(_) => ActivityUpdate::Finish(ActivityStatus::Unknown),
        };
        let saved = self
            .store
            .update_activity(&key, activity.record.revision, update)
            .await?;
        receipt(&saved)
    }
}

fn receipt(record: &ActivityRecord) -> Result<NodeOutcome, ActivityError> {
    match &record.status {
        ActivityStatus::Completed {
            output,
            output_digest,
        } if *output_digest == digest(output)? => Ok(NodeOutcome::Completed {
            output: output.clone(),
            state_patch: None,
        }),
        ActivityStatus::Failed { code, retryable } => Ok(NodeOutcome::Failed(NodeFailure {
            code: code.clone(),
            message: "activity reported a definitive failure".into(),
            retryable: *retryable && record.effect != ActivityEffect::ExternalWrite,
        })),
        ActivityStatus::Unknown => Ok(NodeOutcome::Unknown {
            operation_id: record.operation_id.clone(),
            reason: "activity requires reconciliation".into(),
        }),
        _ => Err(ActivityError::Unknown),
    }
}

#[async_trait]
impl NodeExecutor for HeartbeatActivity {
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        ResourceCost {
            external_calls: u32::from(self.effect != ActivityEffect::Pure),
            ..Default::default()
        }
    }
    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        Some(Self::operation_id(ctx))
    }
    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, ctx, &CancellationHandle::new())
            .await
    }
    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        ctx: NodeContext,
        cancel: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        if cancel.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        if node.id != ctx.node_id || ctx.attempt == 0 || ctx.attempt > node.max_attempts {
            return Err(NodeError::NonRetryable("activity context mismatch".into()));
        }
        Ok(self
            .run_attempt(node, &ctx, cancel)
            .await
            .unwrap_or_else(|error| NodeOutcome::Unknown {
                operation_id: Self::operation_id(&ctx),
                reason: error.to_string(),
            }))
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        let Ok(Some(mut record)) = self.existing(node, ctx).await else {
            return Ok(None);
        };
        if record.attempt != ctx.attempt {
            return Ok(None);
        }
        if record.status == ActivityStatus::Started {
            let Ok(expired) = self
                .store
                .update_activity(&record.key, record.revision, ActivityUpdate::Expire)
                .await
            else {
                return Ok(None);
            };
            record = expired;
        }
        Ok(receipt(&record).ok())
    }

    async fn confirm_resolution(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        id: &str,
        output: &Value,
    ) -> Result<(), RuntimeError> {
        if id == Self::operation_id(ctx)
            && matches!(self.recover_attempt(node,ctx).await?,Some(NodeOutcome::Completed{output:confirmed,..}) if &confirmed==output)
        {
            return Ok(());
        }
        Err(RuntimeError::Unknown {
            node: node.id.clone(),
            operation_id: Self::operation_id(ctx),
            reason: "missing confirmed activity receipt".into(),
        })
    }
}
