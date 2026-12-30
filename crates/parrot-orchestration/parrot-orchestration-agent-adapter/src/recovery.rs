//! Reconcile only verified receipts. Inspection never admits or executes a child.
use super::*;
use parrot_orchestration_runtime::{ResolutionProof as Proof, ResolutionStop, RuntimeError};

fn invalid() -> RuntimeError {
    RuntimeError::InvalidInput("agent child receipt does not match admission".into())
}

pub(super) enum ReceiptMode<'a> {
    Inspect,
    Recover,
    Confirm(&'a OrchestrationValue),
    Stop(&'a Proof),
}

pub(super) fn stopped_outcome(cause: ResolutionStop) -> NodeOutcome {
    match cause {
        ResolutionStop::Failed(message) => {
            NodeOutcome::Failed(parrot_orchestration_core::NodeFailure {
                code: "agent_child_failed".into(),
                message,
                retryable: false,
            })
        }
        ResolutionStop::Cancelled => NodeOutcome::Cancelled,
    }
}

pub(super) fn check_stop(current: Proof, expected: &Proof) -> Result<(), RuntimeError> {
    if matches!(current, Proof::Stopped { .. }) && &current == expected {
        Ok(())
    } else {
        Err(invalid())
    }
}

impl AgentActivity {
    pub(super) async fn child_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
        mode: ReceiptMode<'_>,
    ) -> Result<Proof, RuntimeError> {
        let Some(store) = &self.child_runs else {
            return Ok(Proof::External);
        };
        if ctx.node_id != node.id
            || self.interrupted_operation_id(node, ctx).as_deref() != Some(operation)
        {
            return Err(invalid());
        }
        store
            .validate_scope(&ctx.application_id, &ctx.runtime_id, &ctx.tenant_id)
            .map_err(|_| invalid())?;
        self.runner
            .validate_journal_scope(&ctx.application_id, &ctx.runtime_id, &ctx.tenant_id)
            .map_err(|_| invalid())?;
        let id = format!("{}/agent/{}/{}", ctx.run_id, ctx.node_id, ctx.step_id);
        let Some((input, metadata)) = self
            .request_values(ctx, &CancellationHandle::new())
            .await
            .map_err(|_| invalid())?
        else {
            return Ok(Proof::Pending);
        };
        let binding = self
            .request_binding(ctx.flow_version, &input, &metadata)
            .map_err(|_| invalid())?;
        let Some((record, revision)) = store
            .read_bound(&id, binding)
            .await
            .map_err(|_| invalid())?
        else {
            return Ok(Proof::Pending);
        };
        let journal = self
            .runner
            .terminal_journal(&id, &input, &metadata)
            .await
            .map_err(|_| invalid())?;
        if journal.is_none()
            && (self.runner.has_journal()
                || store.requires_journal(&id).await.map_err(|_| invalid())?)
        {
            return Ok(Proof::Pending);
        }
        self.receipt_proof(ctx, operation, mode, binding, (record, revision), journal)
            .await
    }

    async fn receipt_proof(
        &self,
        ctx: &NodeContext,
        operation: &str,
        mode: ReceiptMode<'_>,
        binding: [u8; 32],
        (record, revision): (ChildRunRecord, u64),
        journal: Option<parrot_agent_durable::Journal>,
    ) -> Result<Proof, RuntimeError> {
        let store = self.child_runs.as_ref().ok_or_else(invalid)?;
        if record.child_run_id != format!("{}/agent/{}/{}", ctx.run_id, ctx.node_id, ctx.step_id)
            || record.parent_run_id != ctx.run_id
            || record.node_id != ctx.node_id
            || record.step_id != ctx.step_id
        {
            return Err(invalid());
        }
        let persist = |done: ChildRunRecord| async move {
            if super::confirm_child_write(
                revision,
                store.update_if_revision(done.clone(), revision).await,
            )
            .is_err()
            {
                let saved = store
                    .read_bound(&done.child_run_id, binding)
                    .await
                    .map_err(|_| invalid())?;
                if !saved.is_some_and(|(r, current)| current > revision && r == done) {
                    return Err(RuntimeError::Unknown {
                        node: ctx.node_id.clone(),
                        operation_id: operation.into(),
                        reason: "agent child terminal CAS unconfirmed".into(),
                    });
                }
            }
            Ok(())
        };
        if let Some(run) = journal
            .as_ref()
            .filter(|run| run.status != parrot_agent_durable::JournalStatus::Completed)
        {
            use parrot_agent_core::AgentEvent;
            use parrot_agent_durable::JournalStatus;
            let (status, reason) = match (&run.status, run.events.last()) {
                (JournalStatus::Failed, Some(AgentEvent::RunFailed { error, .. })) => {
                    (ChildRunStatus::Failed, error.clone())
                }
                (JournalStatus::Cancelled, Some(AgentEvent::Interrupt { reason, .. })) => {
                    (ChildRunStatus::Cancelled, reason.clone())
                }
                _ => return Err(invalid()),
            };
            if matches!(mode, ReceiptMode::Confirm(_))
                || record.result.is_some()
                || (record.status != ChildRunStatus::Running && record.status != status)
                || (record.status == ChildRunStatus::Running && record.error.is_some())
                || reason.trim().is_empty()
            {
                return Err(invalid());
            }
            let metering = Self::journal_meter(run, &ctx.budget).map_err(|_| invalid())?;
            if self.worker_binding.is_some() && metering.is_none() {
                return Ok(Proof::Pending);
            }
            let cause = if status == ChildRunStatus::Cancelled {
                ResolutionStop::Cancelled
            } else {
                ResolutionStop::Failed(reason.clone())
            };
            let proof = Proof::Stopped { cause, metering };
            if matches!(mode, ReceiptMode::Stop(expected) if expected != &proof) {
                return Err(invalid());
            }
            if !matches!(mode, ReceiptMode::Inspect) && record.status == ChildRunStatus::Running {
                let mut done = record;
                done.status = status;
                done.error = Some(reason);
                persist(done).await?;
            }
            return Ok(proof);
        }
        if matches!(
            record.status,
            ChildRunStatus::Failed | ChildRunStatus::Cancelled
        ) {
            if journal.is_some() || record.result.is_some() {
                return Err(invalid());
            }
            let reason = record
                .error
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(invalid)?;
            let cause = if record.status == ChildRunStatus::Cancelled {
                ResolutionStop::Cancelled
            } else {
                ResolutionStop::Failed(reason)
            };
            return Ok(Proof::Stopped {
                cause,
                metering: None,
            });
        }
        if record.error.is_some() || matches!(mode, ReceiptMode::Stop(_)) {
            return Err(invalid());
        }
        let (value, usage) = if let Some(run) = journal {
            let meter = Self::journal_meter(&run, &ctx.budget).map_err(|_| invalid())?;
            let output = run.checkpoint.state.value;
            if (record.status == ChildRunStatus::Completed
                && record.result.as_ref() != Some(&output))
                || (record.status == ChildRunStatus::Running && record.result.is_some())
            {
                return Err(invalid());
            }
            (output, meter)
        } else if record.status == ChildRunStatus::Completed {
            (record.result.clone().ok_or_else(invalid)?, None)
        } else {
            return Ok(Proof::Pending);
        };
        // A remote child needs a metered journal before even the relationship
        // CAS. Local activities may still read legacy unmetered completions.
        if self.worker_binding.is_some() && usage.is_none() {
            return Ok(Proof::Pending);
        }
        self.runner
            .graph()
            .output_schema
            .validate(&value)
            .map_err(|_| invalid())?;
        let output = from_agent_value(value.clone()).map_err(|_| invalid())?;
        if matches!(mode, ReceiptMode::Confirm(expected) if expected != &output) {
            return Err(invalid());
        }
        if !matches!(mode, ReceiptMode::Inspect) && record.status == ChildRunStatus::Running {
            let mut done = record;
            done.status = ChildRunStatus::Completed;
            done.result = Some(value);
            persist(done).await?;
        }
        Ok(match usage {
            Some((usage, steps)) => Proof::Metered {
                output,
                usage,
                steps,
            },
            None => Proof::Ready(output),
        })
    }

    /// A duplicate dispatch must use the same proof and metering as checkpoint
    /// recovery, even when the relationship still says Running.
    pub(super) async fn replay_journal(
        &self,
        ctx: &NodeContext,
        operation: &str,
        binding: [u8; 32],
        child_id: &str,
        input: &AgentValue,
        metadata: &AgentMetadata,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        let Some(journal) = self
            .runner
            .terminal_journal(child_id, input, metadata)
            .await
            .map_err(|_| invalid())?
        else {
            return Ok(None);
        };
        let store = self.child_runs.as_ref().ok_or_else(invalid)?;
        let snapshot = store
            .read_bound(&journal.checkpoint.run_id, binding)
            .await
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        let proof = self
            .receipt_proof(
                ctx,
                operation,
                ReceiptMode::Recover,
                binding,
                snapshot,
                Some(journal),
            )
            .await?;
        let meter = match &proof {
            Proof::Metered { usage, steps, .. } => Some((*usage, *steps)),
            Proof::Stopped { metering, .. } => *metering,
            _ => None,
        };
        if let Some(meter) = meter {
            if self.receipt.set(meter).is_err() && self.receipt.get() != Some(&meter) {
                return Err(invalid());
            }
        }
        let (outcome, status, error) = match proof {
            Proof::Ready(output) | Proof::Metered { output, .. } => (
                NodeOutcome::Completed {
                    output,
                    state_patch: None,
                },
                AgentActivityStatus::Completed,
                None,
            ),
            Proof::Stopped { cause, .. } => {
                let (status, message) = match &cause {
                    ResolutionStop::Cancelled => (
                        AgentActivityStatus::Cancelled,
                        "executor confirmed cancellation".into(),
                    ),
                    ResolutionStop::Failed(message) => {
                        (AgentActivityStatus::Failed, message.clone())
                    }
                };
                (stopped_outcome(cause), status, Some(message))
            }
            Proof::Pending | Proof::External => return Err(invalid()),
        };
        self.finish_run(&ControlKey::from_context(ctx), status, error);
        Ok(Some(outcome))
    }

    pub(super) async fn recover_child(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        let Some(id) = self.interrupted_operation_id(node, ctx) else {
            return Ok(None);
        };
        Ok(
            match self
                .child_proof(node, ctx, &id, ReceiptMode::Recover)
                .await?
            {
                Proof::Ready(output) | Proof::Metered { output, .. } => {
                    Some(NodeOutcome::Completed {
                        output,
                        state_patch: None,
                    })
                }
                Proof::Stopped { cause, .. } => Some(stopped_outcome(cause)),
                Proof::Pending => Some(NodeOutcome::Unknown {
                    operation_id: id,
                    reason: "agent child receipt is pending".into(),
                }),
                Proof::External => None,
            },
        )
    }

    pub(super) async fn confirm_child(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
        output: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        if self.child_runs.is_none() {
            return Ok(());
        }
        match self
            .child_proof(node, ctx, operation, ReceiptMode::Confirm(output))
            .await?
        {
            Proof::Ready(_) | Proof::Metered { .. } => Ok(()),
            _ => Err(invalid()),
        }
    }
}
