//! Agent deployments on the shared PostgreSQL worker queue.
use super::*;
use parrot_orchestration_durable::postgres::{PostgresQueueDispatcher, PostgresWorkerQueue};
use parrot_orchestration_runtime::{
    PolicyScope, ResolutionProof, ResolutionStop, RuntimeError, WorkItem, WorkerDescriptor,
    WorkerError,
};
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

const BINDING: &str = "parrot.agent.worker";

/// A trusted deployment for one node, tenant and graph. Construct this on both
/// hosts from local configuration. Bind the returned node before publishing
/// the parent graph. Both stores must be shared by scheduler and workers.
pub struct AgentWorker {
    scope: PolicyScope,
    flow_version: u64,
    node: NodeSpec,
    resource: String,
    activity: Arc<AgentActivity>,
}

fn invalid() -> WorkerError {
    WorkerError::Rejected("agent deployment or claim mismatch".into())
}

impl AgentWorker {
    /// Use a release digest covering the executor code and its configuration.
    /// Changing a binding requires a new deployment. The digest is a routing
    /// guard. Queue credentials and live grants remain the authority.
    pub fn new(
        scope: PolicyScope,
        flow_version: u64,
        release: [u8; 32],
        mut node: NodeSpec,
        activity: AgentActivity,
        journal: Arc<dyn RunJournal>,
        children: Arc<dyn ChildRunStore>,
    ) -> Result<Self, WorkerError> {
        scope.validate().map_err(|_| invalid())?;
        if flow_version == 0
            || release == [0; 32]
            || node.metadata.contains_key(BINDING)
            || node.id.trim().is_empty()
            || node.kind.trim().is_empty()
            || node.version.trim().is_empty()
        {
            return Err(invalid());
        }
        journal
            .validate_journal_scope(&scope.application, &scope.runtime, &scope.tenant)
            .map_err(|_| invalid())?;
        children
            .validate_scope(&scope.application, &scope.runtime, &scope.tenant)
            .map_err(|_| invalid())?;
        let bytes = serde_json::to_vec(&(
            "parrot.agent.worker.v1",
            &scope.application,
            &scope.runtime,
            &scope.tenant,
            flow_version,
            release,
            &node,
            activity.runner.graph(),
        ))
        .map_err(|_| invalid())?;
        let resource = format!("agent:{:x}", Sha256::digest(bytes));
        node.metadata
            .insert(BINDING.into(), OrchestrationValue::text(&resource));
        let mut activity = activity
            .with_journal(journal)
            .with_child_run_store(children);
        activity.worker_binding = Some(resource.clone());
        Ok(Self {
            scope,
            flow_version,
            node,
            resource,
            activity: Arc::new(activity),
        })
    }

    /// Exact node for the parent graph, including the immutable routing digest.
    pub fn node(&self) -> &NodeSpec {
        &self.node
    }

    /// Limit polling to this deployment. Use a distinct id per worker process.
    pub fn descriptor(&self, worker_id: &str, max_concurrency: u32) -> WorkerDescriptor {
        WorkerDescriptor {
            worker_id: worker_id.into(),
            runtime_ids: [self.scope.runtime.clone()].into(),
            node_kinds: [self.node.kind.clone()].into(),
            resource_classes: [self.resource.clone()].into(),
            max_concurrency,
            version: self.resource.clone(),
        }
    }

    fn matches(&self, node: &NodeSpec, ctx: &NodeContext) -> bool {
        node == &self.node
            && ctx.node_id == node.id
            && ctx.flow_version == self.flow_version
            && ctx.application_id == self.scope.application
            && ctx.runtime_id == self.scope.runtime
            && ctx.tenant_id == self.scope.tenant
            && !ctx.step_id.trim().is_empty()
            && !ctx.run_id.trim().is_empty()
    }

    fn admits(&self, node: &NodeSpec, ctx: &NodeContext) -> bool {
        self.matches(node, ctx)
            && ctx
                .capabilities
                .for_node(node, &ctx.tenant_id, now_unix_ms())
                .as_ref()
                .ok()
                == Some(&ctx.capabilities)
    }

    /// Binder for PostgresWorkerQueue::serve_worker_with. The queue validates
    /// the entire claim under its fencing lease immediately before execution.
    pub fn bind(&self, item: &WorkItem) -> Result<Arc<dyn NodeExecutor>, WorkerError> {
        if item.fencing_token == 0
            || item.run_id != item.context.run_id
            || item.tenant_id != item.context.tenant_id
            || !self.admits(&item.node, &item.context)
        {
            return Err(invalid());
        }
        self.activity.child_attempt().ok_or_else(invalid)
    }

    /// Register in the parent's node registry with the normal local runtime
    /// dispatcher. Only this node is sent to the queue. A missing parent
    /// checkpoint is rejected. The parent never executes the Agent graph.
    pub fn remote(
        self: &Arc<Self>,
        queue: PostgresWorkerQueue,
        priority: i32,
    ) -> Arc<dyn NodeExecutor> {
        Arc::new(RemoteAgentActivity {
            deployment: self.clone(),
            dispatcher: Arc::new(PostgresQueueDispatcher {
                queue,
                priority,
                resource: self.resource.clone(),
            }),
            receipt: OnceLock::new(),
        })
    }
}

struct RemoteAgentActivity {
    deployment: Arc<AgentWorker>,
    dispatcher: Arc<PostgresQueueDispatcher>,
    receipt: OnceLock<(ResourceCost, u32)>,
}

fn pending(operation_id: String) -> NodeOutcome {
    NodeOutcome::Unknown {
        operation_id,
        reason: "remote Agent requires a verified journal receipt".into(),
    }
}

impl RemoteAgentActivity {
    async fn proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        op: &str,
        mode: recovery::ReceiptMode<'_>,
    ) -> Result<ResolutionProof, RuntimeError> {
        if !self.deployment.matches(node, ctx) {
            return Err(RuntimeError::InvalidInput(
                "agent deployment mismatch".into(),
            ));
        }
        self.deployment
            .activity
            .child_proof(node, ctx, op, mode)
            .await
    }
}

#[async_trait]
impl NodeExecutor for RemoteAgentActivity {
    fn interrupted_operation_id(&self, node: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        self.deployment.activity.interrupted_operation_id(node, ctx)
    }

    fn child_attempt(&self) -> Option<Arc<dyn NodeExecutor>> {
        Some(Arc::new(Self {
            deployment: self.deployment.clone(),
            dispatcher: self.dispatcher.clone(),
            receipt: OnceLock::new(),
        }))
    }

    fn child_steps(&self) -> Option<u32> {
        self.receipt.get().map(|r| r.1)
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
        if !self.deployment.admits(node, &ctx) {
            return Err(NodeError::NonRetryable("agent deployment mismatch".into()));
        }
        let op = self
            .interrupted_operation_id(node, &ctx)
            .ok_or_else(|| NodeError::NonRetryable("missing agent operation".into()))?;
        if ctx.deadline_unix_ms.is_some_and(|d| d <= now_unix_ms()) {
            return Ok(pending(op));
        }
        let Some(outcome) = self
            .dispatcher
            .dispatch_admitted(self.deployment.activity.clone(), node, ctx.clone(), cancel)
            .await?
        else {
            return Ok(NodeOutcome::Cancelled);
        };
        match &outcome {
            NodeOutcome::Completed {
                output,
                state_patch: None,
            } => {
                if let Ok(ResolutionProof::Metered { usage, steps, .. }) = self
                    .proof(node, &ctx, &op, recovery::ReceiptMode::Confirm(output))
                    .await
                {
                    if self.receipt.set((usage, steps)).is_ok() {
                        return Ok(outcome);
                    }
                }
                Ok(pending(op))
            }
            NodeOutcome::Cancelled | NodeOutcome::Failed(_) => {
                match self.resolution_proof(node, &ctx, &op).await {
                    Ok(ResolutionProof::Stopped {
                        cause: ResolutionStop::Failed(message),
                        ..
                    }) => Ok(NodeOutcome::Failed(
                        parrot_orchestration_core::NodeFailure {
                            code: "agent_child_failed".into(),
                            message,
                            retryable: false,
                        },
                    )),
                    Ok(ResolutionProof::Stopped {
                        cause: ResolutionStop::Cancelled,
                        ..
                    }) => Ok(NodeOutcome::Cancelled),
                    _ => Ok(pending(op)),
                }
            }
            _ => Ok(pending(op)),
        }
    }

    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        op: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        self.proof(node, ctx, op, recovery::ReceiptMode::Inspect)
            .await
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        if !self.deployment.matches(node, ctx) {
            return Err(RuntimeError::InvalidInput(
                "agent deployment mismatch".into(),
            ));
        }
        self.deployment.activity.recover_child(node, ctx).await
    }

    async fn confirm_stop(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        op: &str,
        proof: &ResolutionProof,
    ) -> Result<(), RuntimeError> {
        self.proof(node, ctx, op, recovery::ReceiptMode::Stop(proof))
            .await
            .and_then(|current| recovery::check_stop(current, proof))
    }

    async fn confirm_resolution(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        op: &str,
        output: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        match self
            .proof(node, ctx, op, recovery::ReceiptMode::Confirm(output))
            .await?
        {
            ResolutionProof::Metered { .. } => Ok(()),
            _ => Err(RuntimeError::InvalidInput(
                "missing agent usage receipt".into(),
            )),
        }
    }
}
