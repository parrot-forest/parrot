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

fn store_error(message: String) -> RuntimeError {
    RuntimeError::NodeFailed {
        node: "workflow.compensation.store".into(),
        message,
    }
}

impl CompensationRunner {
    pub fn new(stack: Arc<dyn CompensationStack>, executor: Arc<dyn NodeExecutor>) -> Self {
        Self {
            stack,
            executor,
            state_store: None,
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
                self.stack
                    .verify_terminal(&scope, old)
                    .await
                    .map_err(store_error)?;
                return Ok(CompensationReport {
                    attempted: old.attempted as usize,
                    failures: old
                        .failures
                        .iter()
                        .map(|reason| CompensationFailure {
                            compensation_node_id: "persisted".into(),
                            reason: reason.clone(),
                        })
                        .collect(),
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
