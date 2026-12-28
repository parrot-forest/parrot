//! Initial reservations are a single decision, independent of dispatch width.
use super::*;

pub(super) type Job = (NodeSpec, Arc<dyn NodeExecutor>, NodeContext);

pub(super) struct Allocation {
    pub ticket: Option<concurrency::Ticket>,
    pub executor: Arc<dyn NodeExecutor>,
    pub context: NodeContext,
    pub cost: ResourceCost,
    pub steps: u32,
}

pub(super) enum BatchStart<'a> {
    Initial(&'a mut [Allocation]),
    Recovery(&'a [String]),
}

struct Quote {
    executor: Arc<dyn NodeExecutor>,
    binding: Option<OperationBinding>,
    cost: ResourceCost,
    child: bool,
    steps: u32,
}

// Deduct all fixed requirements first. Only the surplus is divisible.
struct Share {
    remaining: u64,
    automatic: u64,
}

impl Share {
    fn new(remaining: impl Into<u64>) -> Self {
        Self {
            remaining: remaining.into(),
            automatic: 0,
        }
    }

    fn deduct(&mut self, minimum: impl Into<u64>, auto: bool) -> Option<()> {
        self.remaining = self.remaining.checked_sub(minimum.into())?;
        self.automatic += u64::from(auto);
        Some(())
    }

    fn extra(&mut self, auto: bool) -> u64 {
        if !auto {
            return 0;
        }
        let amount = self.remaining.div_ceil(self.automatic);
        self.remaining -= amount;
        self.automatic -= 1;
        amount
    }
}

impl WaveBudget {
    /// This ledger is provisional. On failure the caller discards the whole
    /// wave, including every staged operation and child reservation.
    pub(super) fn allocate_initial(
        &mut self,
        jobs: &[Job],
    ) -> Result<Vec<Allocation>, RuntimeError> {
        let limits = &self.ledger.budget;
        let mut bytes = Share::new(limits.max_bytes - limits.consumed_bytes);
        let mut calls = Share::new(limits.max_external_calls - limits.consumed_external_calls);
        let mut cost = Share::new(limits.max_cost_micros - limits.consumed_cost_micros);
        let mut steps = Share::new(
            limits
                .max_steps
                .checked_sub(self.steps)
                .and_then(|n| n.checked_sub(self.parent_slots))
                .ok_or(RuntimeError::StepBudgetExceeded)?,
        );
        let mut quotes = Vec::with_capacity(jobs.len());
        for (node, base, ctx) in jobs {
            let attempt = base.child_attempt();
            let child = attempt.is_some();
            let executor = attempt.unwrap_or_else(|| base.clone());
            let binding = retry::bind(
                node,
                ctx,
                executor.as_ref(),
                self.ledger.operations.get(&ctx.step_id),
                false,
            )?;
            let minimum = resources::for_node(node, executor.reservation(node, ctx))?;
            let auto = |key: &str| child && !node.metadata.contains_key(key);
            let exhausted = |resource| RuntimeError::ResourceExhausted {
                node: node.id.clone(),
                resource,
            };
            bytes
                .deduct(minimum.bytes, auto("parrot.budget.bytes"))
                .ok_or_else(|| exhausted("bytes"))?;
            calls
                .deduct(minimum.external_calls, auto("parrot.budget.external_calls"))
                .ok_or_else(|| exhausted("external_calls"))?;
            cost.deduct(minimum.cost_micros, auto("parrot.budget.cost_micros"))
                .ok_or_else(|| exhausted("cost_micros"))?;
            let held = if child {
                let limit = resources::child_limit(node)?;
                let minimum = limit.unwrap_or(1);
                steps
                    .deduct(minimum, limit.is_none())
                    .ok_or(RuntimeError::StepBudgetExceeded)?;
                minimum
            } else {
                0
            };
            quotes.push(Quote {
                executor,
                binding,
                cost: minimum,
                child,
                steps: held,
            });
        }
        let mut prepared = Vec::with_capacity(jobs.len());
        for ((node, _, ctx), mut quote) in jobs.iter().zip(quotes) {
            let auto = |key: &str| quote.child && !node.metadata.contains_key(key);
            quote.cost.bytes += bytes.extra(auto("parrot.budget.bytes"));
            quote.cost.external_calls += calls.extra(auto("parrot.budget.external_calls")) as u32;
            quote.cost.cost_micros += cost.extra(auto("parrot.budget.cost_micros"));
            quote.steps += steps.extra(auto("parrot.budget.child_steps")) as u32;
            let mut context = ctx.clone();
            self.reserve(&mut context, quote.cost, quote.steps, quote.binding)?;
            self.staged_steps.push(ctx.step_id.clone());
            prepared.push(Allocation {
                ticket: None,
                executor: quote.executor,
                context,
                cost: quote.cost,
                steps: quote.steps,
            });
        }
        Ok(prepared)
    }
}
