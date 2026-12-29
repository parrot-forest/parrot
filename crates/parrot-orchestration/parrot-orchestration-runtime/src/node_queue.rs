//! Persistent admission for controller-backed local dispatch.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DispatchTicket {
    #[serde(default)]
    pub settled: bool,
    pub attempt: u32,
    pub position: u32,
    pub expires_unix_ms: u64,
    pub reserved: ResourceCost,
    pub child_steps: u32,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DispatchReceipt {
    pub outcome: NodeOutcome,
    pub usage: ResourceCost,
    pub steps: Option<u32>,
}

pub enum DispatchState {
    Queued,
    Dispatched,
    Finished(Box<DispatchReceipt>),
}

/// The checkpoint commit must create each ticket atomically with its attempt.
/// A missing entry never authorizes dispatch. A claim is irreversible.
#[async_trait]
pub trait DispatchQueue: Send + Sync {
    async fn state(
        &self,
        ctx: &NodeContext,
        ticket: &DispatchTicket,
    ) -> Result<DispatchState, DurableError>;
    /// False means the original queue deadline elapsed before the claim.
    async fn claim(
        &self,
        ctx: &NodeContext,
        ticket: &DispatchTicket,
        revision: u64,
        fence: u64,
    ) -> Result<bool, DurableError>;
    async fn finish(
        &self,
        ctx: &NodeContext,
        ticket: &DispatchTicket,
        revision: u64,
        fence: u64,
        receipt: &DispatchReceipt,
    ) -> Result<(), DurableError>;
}

pub(super) fn uncertain(ctx: &NodeContext, binding: Option<&OperationBinding>) -> RuntimeError {
    RuntimeError::Unknown {
        node: ctx.node_id.clone(),
        operation_id: binding
            .map(|b| b.operation_id.clone())
            .unwrap_or_else(|| format!("{}:in-flight", ctx.run_id)),
        reason: "cannot confirm durable node dispatch or receipt".into(),
    }
}

impl InlineRuntime {
    pub(super) fn initial_tickets(
        &self,
        cp: &mut RunCheckpoint,
        store: &CheckpointWriter,
        prepared: &[wave::Allocation],
    ) {
        if !self.uses_local_receipts() || store.store.dispatch_queue().is_none() {
            return;
        }
        let Some(admission) = cp.admission.as_mut() else {
            return;
        };
        for (i, item) in prepared.iter().enumerate() {
            if let Some(ticket) = &item.ticket {
                admission.dispatch_queue.insert(
                    item.context.step_id.clone(),
                    DispatchTicket {
                        settled: false,
                        attempt: item.context.attempt,
                        position: i as u32,
                        expires_unix_ms: ticket.expires_unix_ms(),
                        reserved: item.cost,
                        child_steps: item.steps,
                    },
                );
            }
        }
    }
}

pub(super) struct BoundDispatch<'a> {
    queue: &'a dyn DispatchQueue,
    ticket: &'a DispatchTicket,
    binding: Option<&'a OperationBinding>,
    revision: u64,
    fence: u64,
}

impl<'a> BoundDispatch<'a> {
    pub fn new(budget: &'a WaveBudget, ctx: &NodeContext) -> Result<Option<Self>, RuntimeError> {
        let Some((store, cp)) = &budget.durable else {
            return Ok(None);
        };
        let Some(ticket) = cp
            .admission
            .as_ref()
            .and_then(|a| a.dispatch_queue.get(&ctx.step_id))
        else {
            return Ok(None);
        };
        let binding = budget.ledger.operations.get(&ctx.step_id);
        if ctx.attempt != ticket.attempt {
            return Err(uncertain(ctx, binding));
        }
        let queue = store
            .store
            .dispatch_queue()
            .ok_or_else(|| uncertain(ctx, binding))?;
        Ok(Some(Self {
            queue,
            ticket,
            binding,
            revision: budget.revision,
            fence: cp.fencing_token,
        }))
    }

    pub async fn begin(&self, ctx: &NodeContext) -> Result<bool, RuntimeError> {
        self.queue
            .claim(ctx, self.ticket, self.revision, self.fence)
            .await
            .map_err(|_| uncertain(ctx, self.binding))
    }

    pub async fn finish(
        &self,
        ctx: &NodeContext,
        node: &NodeSpec,
        executor: &dyn NodeExecutor,
        attempt: &Attempt,
    ) -> Result<(ResourceCost, Option<u32>), RuntimeError> {
        let outcome = match attempt {
            Attempt::Break(outcome) => outcome.clone(),
            Attempt::Continue(code) => {
                NodeOutcome::Failed(parrot_orchestration_core::NodeFailure {
                    code: code.clone(),
                    message: "retry authorized by durable attempt".into(),
                    retryable: true,
                })
            }
        };
        let (usage, steps) = match &outcome {
            NodeOutcome::Completed { output, .. } => (
                executor.usage(node, ctx, output, self.ticket.reserved),
                executor.child_steps(),
            ),
            NodeOutcome::Failed(_) | NodeOutcome::Cancelled
                if matches!(outcome, NodeOutcome::Cancelled)
                    || node.failure_policy()? != Some(EdgeErrorPolicy::MarkUnknown) =>
            {
                executor
                    .failed_child_usage()
                    .map(|(cost, steps)| (cost, Some(steps)))
                    .unwrap_or((self.ticket.reserved, None))
            }
            _ => (self.ticket.reserved, None),
        };
        self.queue
            .finish(
                ctx,
                self.ticket,
                self.revision,
                self.fence,
                &DispatchReceipt {
                    outcome,
                    usage,
                    steps,
                },
            )
            .await
            .map_err(|_| uncertain(ctx, self.binding))?;
        Ok((usage, steps))
    }
}

pub(super) struct Recovered {
    pub outcomes: Vec<Result<NodeExecution, RuntimeError>>,
    pub queued: Vec<(usize, DispatchTicket)>,
    pub settled: Vec<(usize, DispatchTicket, Box<DispatchReceipt>)>,
}

impl InlineRuntime {
    pub(super) async fn resume_queued(
        &self,
        recovered: &mut Recovered,
        budget: &mut WaveBudget,
        cancel: &CancellationHandle,
        deadline: Instant,
        events: &mut RunEvents,
    ) -> Result<(), RuntimeError> {
        for (i, saved, receipt) in recovered.settled.drain(..) {
            if saved.settled {
                continue;
            }
            let (node, ctx, _, _) = recovered.outcomes[i]
                .as_ref()
                .map_err(|_| RuntimeError::InvalidInput("missing dispatch".into()))?;
            if matches!(receipt.outcome, NodeOutcome::Completed { .. })
                || (matches!(
                    receipt.outcome,
                    NodeOutcome::Failed(_) | NodeOutcome::Cancelled
                ) && receipt.steps.is_some())
            {
                if saved.child_steps > 0
                    && budget.ledger.child_reservations.remove(&ctx.step_id)
                        != Some((saved.reserved, saved.child_steps))
                {
                    return Err(uncertain(ctx, budget.ledger.operations.get(&ctx.step_id)));
                }
                budget.settle(
                    &node.id,
                    saved.reserved,
                    receipt.usage,
                    saved.child_steps,
                    receipt.steps,
                )?;
                budget.mark_settled(ctx);
            }
        }
        if recovered.queued.is_empty() {
            return Ok(());
        }
        let controller = self
            .concurrency
            .as_ref()
            .ok_or_else(|| RuntimeError::InvalidInput("dispatch controller required".into()))?;
        let b = &budget.ledger.budget;
        let available = b.max_concurrency - b.active_concurrency;
        let mut jobs = vec![];
        let mut prepared = vec![];
        recovered.queued.sort_by_key(|(_, t)| t.position);
        for (i, saved) in &recovered.queued {
            let (node, ctx, _, base) = recovered.outcomes[*i]
                .as_ref()
                .map_err(|_| RuntimeError::InvalidInput("missing queue context".into()))?;
            let executor = base.child_attempt().unwrap_or_else(|| base.clone());
            if saved.child_steps > 0
                && budget.ledger.child_reservations.get(&ctx.step_id)
                    != Some(&(saved.reserved, saved.child_steps))
            {
                return Err(uncertain(ctx, budget.ledger.operations.get(&ctx.step_id)));
            }
            jobs.push((node.clone(), base.clone(), ctx.clone()));
            prepared.push(wave::Allocation {
                context: ctx.clone(),
                executor,
                ticket: None,
                cost: saved.reserved,
                steps: saved.child_steps,
            });
        }
        let tickets =
            controller.enqueue(jobs.iter().map(|(node, _, ctx)| (node, ctx)), available)?;
        for ((prepared, mut t), (_, saved)) in
            prepared.iter_mut().zip(tickets).zip(&recovered.queued)
        {
            t.clamp_expiry(saved.expires_unix_ms);
            prepared.ticket = Some(t);
        }
        let results = self
            .execute_batch(
                &jobs,
                cancel,
                deadline,
                budget,
                events,
                wave::BatchStart::Initial(&mut prepared),
            )
            .await?;
        for ((i, _), outcome) in recovered.queued.drain(..).zip(results) {
            recovered.outcomes[i] = outcome;
        }
        Ok(())
    }
}

impl WaveBudget {
    /// A sibling retry may checkpoint this refund before the wave completes.
    pub(super) fn mark_settled(&mut self, ctx: &NodeContext) {
        if let Some(binding) = self.ledger.operations.get_mut(&ctx.step_id) {
            binding.clear_reservation();
        }
        if let Some(ticket) = self
            .durable
            .as_mut()
            .and_then(|(_, cp)| cp.admission.as_mut())
            .and_then(|a| a.dispatch_queue.get_mut(&ctx.step_id))
        {
            ticket.settled = true;
        }
    }
}
