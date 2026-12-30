use super::*;
use parrot_workflow_core::{
    compensation::{
        CompensationAction, CompensationClaim, CompensationProgress, CompensationReceipt,
        CompensationScope,
    },
    CompensationRunRecord, CompensationRunStatus,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompensationReport {
    pub attempted: usize,
    pub failures: Vec<CompensationFailure>,
    pub manual_intervention_required: bool,
}

/// The stack is authoritative for dispatch. The optional state store is a
/// projection and can lag behind the stack after a crash.
pub struct CompensationRunner {
    stack: Arc<dyn CompensationStack>,
    executor: Arc<dyn NodeExecutor>,
    state_store: Option<Arc<dyn CompensationStateStore>>,
}

fn policy(node: &NodeSpec) -> Result<CompensationFailurePolicy, String> {
    use CompensationFailurePolicy::*;
    match &node.config {
        OrchestrationValue::Text(v) if v == "stop" => Ok(Stop),
        OrchestrationValue::Text(v) if v == "continue" => Ok(Continue),
        OrchestrationValue::Text(v) if v == "manual" => Ok(ManualIntervention),
        _ => Err("invalid compensation policy".into()),
    }
}

fn original(ctx: &NodeContext) -> Result<String, String> {
    if let OrchestrationValue::Map(data) = &ctx.input {
        if let (Some(OrchestrationValue::Text(source)), Some(OrchestrationValue::Text(message))) =
            (data.get("node_id"), data.get("message"))
        {
            if ctx.node_id == format!("{source}::compensate") {
                return Ok(message.clone());
            }
        }
    }
    Err("missing original child failure".into())
}

fn stopped(message: String) -> NodeOutcome {
    NodeOutcome::Failed(parrot_orchestration_core::NodeFailure {
        code: "workflow.subflow.compensated".into(),
        message,
        retryable: false,
    })
}

fn result_message(cause: &str, failures: &[String], manual: bool) -> String {
    if failures.is_empty() {
        return cause.into();
    }
    let status = if manual {
        "manual intervention"
    } else {
        "compensation failed"
    };
    format!("{cause}; {status}: {}", failures.join(", "))
}

#[async_trait]
impl NodeExecutor for CompensationRunner {
    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        Some(format!("{}:compensation-stack", ctx.step_id))
    }

    async fn execute(&self, node: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, ctx, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        ctx: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let cause = original(&ctx).map_err(NodeError::NonRetryable)?;
        let mode = policy(node).map_err(NodeError::NonRetryable)?;
        self.validate_context(&ctx)
            .map_err(NodeError::NonRetryable)?;
        let run = ctx.run_id.clone();
        if let Some(state) = &self.state_store {
            match state.get(&run).await.map_err(NodeError::NonRetryable)? {
                Some(saved) if saved.original_error.as_ref() != Some(&cause) => {
                    return Err(NodeError::NonRetryable(
                        "compensation cause conflict".into(),
                    ))
                }
                Some(_) => {}
                None => state
                    .save(CompensationRunRecord {
                        run_id: run.clone(),
                        original_error: Some(cause.clone()),
                        status: CompensationRunStatus::Pending,
                        failures: vec![],
                        attempted: 0,
                        updated_unix_ms: now_unix_ms(),
                    })
                    .await
                    .map_err(NodeError::NonRetryable)?,
            }
        }
        let operation_id = format!("{}:compensation-stack", ctx.step_id);
        match self.run(&run, ctx, cancellation, mode).await {
            Ok(report) => {
                let failures = report
                    .failures
                    .into_iter()
                    .map(|f| f.reason)
                    .collect::<Vec<_>>();
                Ok(stopped(result_message(
                    &cause,
                    &failures,
                    report.manual_intervention_required,
                )))
            }
            Err(RuntimeError::NodeFailed { node, message })
                if node != "workflow.compensation.store" =>
            {
                Ok(stopped(result_message(&cause, &[message], false)))
            }
            Err(RuntimeError::Unknown {
                operation_id: downstream,
                reason,
                ..
            }) => Ok(NodeOutcome::Unknown {
                operation_id,
                reason: format!("{downstream}: {reason}"),
            }),
            Err(e) => Ok(NodeOutcome::Unknown {
                operation_id,
                reason: e.to_string(),
            }),
        }
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        let operation = format!("{}:compensation-stack", ctx.step_id);
        match self.resolution_proof(node, ctx, &operation).await? {
            ResolutionProof::Stopped {
                cause: ResolutionStop::Failed(message),
                ..
            } => Ok(Some(stopped(message))),
            _ => Ok(None),
        }
    }

    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        if operation != format!("{}:compensation-stack", ctx.step_id) {
            return Err(store_error("compensation operation mismatch".into()));
        }
        self.validate_context(ctx).map_err(store_error)?;
        let Some(state) = &self.state_store else {
            return Ok(ResolutionProof::Pending);
        };
        let Some(saved) = state.get(&ctx.run_id).await.map_err(store_error)? else {
            return Ok(ResolutionProof::Pending);
        };
        let cause = original(ctx).map_err(store_error)?;
        if saved.run_id != ctx.run_id || saved.original_error.as_ref() != Some(&cause) {
            return Err(store_error("compensation cause conflict".into()));
        }
        if matches!(
            saved.status,
            CompensationRunStatus::Running | CompensationRunStatus::Pending
        ) {
            return Ok(ResolutionProof::Pending);
        }
        let scope = CompensationScope {
            application_id: ctx.application_id.clone(),
            runtime_id: ctx.runtime_id.clone(),
            tenant_id: ctx.tenant_id.clone(),
            flow_version: ctx.flow_version,
            run_id: ctx.run_id.clone(),
            policy: policy(node).map_err(store_error)?,
        };
        self.stack
            .verify_terminal(&scope, &saved)
            .await
            .map_err(store_error)?;
        Ok(ResolutionProof::Stopped {
            cause: ResolutionStop::Failed(result_message(
                &cause,
                &saved.failures,
                saved.status == CompensationRunStatus::ManualIntervention,
            )),
            metering: None,
        })
    }
}

fn store_error(message: String) -> RuntimeError {
    RuntimeError::NodeFailed {
        node: "workflow.compensation.store".into(),
        message,
    }
}

impl CompensationRunner {
    fn validate_context(&self, ctx: &NodeContext) -> Result<(), String> {
        self.stack.validate_stack_context(ctx)?;
        if let Some(store) = &self.state_store {
            store.validate_state_context(ctx)?;
        }
        Ok(())
    }

    pub fn new(stack: Arc<dyn CompensationStack>, executor: Arc<dyn NodeExecutor>) -> Self {
        let state_store = stack.state_store();
        Self {
            stack,
            executor,
            state_store,
        }
    }

    pub fn with_state_store(mut self, store: Arc<dyn CompensationStateStore>) -> Self {
        self.state_store = Some(store);
        self
    }

    pub async fn run(
        &self,
        run_id: &str,
        base_context: NodeContext,
        cancellation: &CancellationHandle,
        policy: CompensationFailurePolicy,
    ) -> Result<CompensationReport, RuntimeError> {
        if run_id != base_context.run_id {
            return Err(RuntimeError::InvalidInput(
                "compensation run mismatch".into(),
            ));
        }
        self.validate_context(&base_context).map_err(store_error)?;
        let scope = CompensationScope {
            application_id: base_context.application_id.clone(),
            runtime_id: base_context.runtime_id.clone(),
            run_id: run_id.into(),
            tenant_id: base_context.tenant_id.clone(),
            flow_version: base_context.flow_version,
            policy,
        };
        let previous = match &self.state_store {
            Some(store) => store.get(run_id).await.map_err(store_error)?,
            None => None,
        };
        if let Some(old) = &previous {
            if old.run_id != run_id {
                return Err(store_error("invalid compensation record".into()));
            }
            if matches!(
                old.status,
                CompensationRunStatus::Completed | CompensationRunStatus::ManualIntervention
            ) {
                let failures = self
                    .stack
                    .terminal_failures(&scope, old)
                    .await
                    .map_err(store_error)?;
                return Ok(CompensationReport {
                    attempted: old.attempted as usize,
                    failures,
                    manual_intervention_required: old.status
                        == CompensationRunStatus::ManualIntervention,
                });
            }
        }
        let allow_start = previous
            .as_ref()
            .is_none_or(|old| old.status == CompensationRunStatus::Pending);
        let original = previous.and_then(|record| record.original_error);
        loop {
            if cancellation.is_cancelled() {
                return Err(RuntimeError::Cancelled("compensation cancelled".into()));
            }
            let progress = self
                .stack
                .claim(&scope, allow_start)
                .await
                .map_err(store_error)?;
            let dispatch = matches!(progress.action, CompensationAction::Dispatch(_));
            let claim = match &progress.action {
                CompensationAction::Dispatch(claim) | CompensationAction::Reconcile(claim) => claim,
                CompensationAction::Finished => {
                    let status = if progress.failures.is_empty() {
                        CompensationRunStatus::Completed
                    } else if policy == CompensationFailurePolicy::ManualIntervention {
                        CompensationRunStatus::ManualIntervention
                    } else {
                        CompensationRunStatus::Failed
                    };
                    self.project(run_id, &progress, status, original).await?;
                    if policy == CompensationFailurePolicy::Stop {
                        if let Some(failure) = progress.failures.first() {
                            return Err(RuntimeError::NodeFailed {
                                node: failure.compensation_node_id.clone(),
                                message: failure.reason.clone(),
                            });
                        }
                    }
                    return Ok(CompensationReport {
                        attempted: progress.attempted as usize,
                        failures: progress.failures,
                        manual_intervention_required: status
                            == CompensationRunStatus::ManualIntervention,
                    });
                }
            };
            match self
                .execute(claim, &base_context, cancellation, dispatch)
                .await
            {
                Ok(receipt) => {
                    let pending = match &receipt {
                        CompensationReceipt::Pending {
                            operation_id,
                            reason,
                        } => Some(RuntimeError::Unknown {
                            node: claim.entry.compensation_node_id.clone(),
                            operation_id: operation_id.clone(),
                            reason: reason.clone(),
                        }),
                        _ => None,
                    };
                    if let Err(reason) = self.stack.record(claim, receipt).await {
                        return Err(pending.unwrap_or_else(|| unknown(claim, reason)));
                    }
                    if let Some(error) = pending {
                        self.project(run_id, &progress, CompensationRunStatus::Running, original)
                            .await?;
                        return Err(error);
                    }
                }
                Err(error) => {
                    self.project(run_id, &progress, CompensationRunStatus::Running, original)
                        .await?;
                    return Err(error);
                }
            }
        }
    }

    async fn execute(
        &self,
        claim: &CompensationClaim,
        base: &NodeContext,
        cancellation: &CancellationHandle,
        dispatch: bool,
    ) -> Result<CompensationReceipt, RuntimeError> {
        let schema = SchemaDescriptor {
            id: "workflow.compensation.any".into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        };
        let node = NodeSpec {
            id: claim.entry.compensation_node_id.clone(),
            kind: COMPENSATION.into(),
            version: "1".into(),
            input_schema: schema.clone(),
            output_schema: schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: Default::default(),
        };
        let mut context = base.clone();
        context.node_id = node.id.clone();
        context.step_id = step_id(claim);
        context.attempt = 1;
        context.input = claim.entry.input.clone();
        let outcome = if dispatch {
            if cancellation.is_cancelled() {
                return Err(RuntimeError::Cancelled("compensation cancelled".into()));
            }
            match self
                .executor
                .execute_with_cancel(&node, context, cancellation)
                .await
            {
                Ok(outcome) => outcome,
                Err(NodeError::Cancelled) => NodeOutcome::Cancelled,
                Err(error) => return Ok(CompensationReceipt::Failed(error.to_string())),
            }
        } else {
            // A lost acknowledgement is not permission to repeat an effect.
            self.executor
                .recover_attempt(&node, &context)
                .await?
                .ok_or_else(|| unknown(claim, "missing compensation receipt".into()))?
        };
        match outcome {
            NodeOutcome::Completed { .. } => Ok(CompensationReceipt::Completed),
            NodeOutcome::Failed(failure) => Ok(CompensationReceipt::Failed(format!(
                "{}: {}",
                failure.code, failure.message
            ))),
            NodeOutcome::Unknown {
                operation_id,
                reason,
            } if claim.pending.is_none() && !operation_id.trim().is_empty() => {
                Ok(CompensationReceipt::Pending {
                    operation_id,
                    reason,
                })
            }
            NodeOutcome::Unknown { reason, .. } => Err(unknown(claim, reason)),
            NodeOutcome::Waiting(wait) => Err(RuntimeError::Waiting {
                node: node.id,
                wait,
            }),
            NodeOutcome::Suspended(reason) => Err(RuntimeError::Suspended {
                node: node.id,
                reason: reason.reason,
            }),
            NodeOutcome::Cancelled => Err(RuntimeError::Cancelled("compensation cancelled".into())),
        }
    }

    async fn project(
        &self,
        run_id: &str,
        progress: &CompensationProgress,
        status: CompensationRunStatus,
        original_error: Option<String>,
    ) -> Result<(), RuntimeError> {
        if let Some(store) = &self.state_store {
            store
                .save(CompensationRunRecord {
                    run_id: run_id.into(),
                    status,
                    original_error,
                    attempted: progress.attempted,
                    failures: progress.failures.iter().map(|f| f.reason.clone()).collect(),
                    updated_unix_ms: now_unix_ms(),
                })
                .await
                .map_err(store_error)?;
        }
        Ok(())
    }
}

fn step_id(claim: &CompensationClaim) -> String {
    format!("{}:compensate:{}", claim.scope.run_id, claim.attempt)
}

fn unknown(claim: &CompensationClaim, reason: String) -> RuntimeError {
    let (operation_id, reason) = claim
        .pending
        .clone()
        .unwrap_or_else(|| (step_id(claim), reason));
    RuntimeError::Unknown {
        node: claim.entry.compensation_node_id.clone(),
        operation_id,
        reason,
    }
}
