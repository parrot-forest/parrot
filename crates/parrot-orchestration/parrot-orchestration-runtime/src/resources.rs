use super::*;

/// Authority retained even at a pause boundary where there is no active node.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunAdmission {
    /// Persisted before dispatch. Inactive steps are removed at the next boundary.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub operations: BTreeMap<String, OperationBinding>,
    /// Per-step checkpoint revision at dispatch. Siblings can finish before
    /// a different step retries at a newer revision.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dispatch_revisions: BTreeMap<String, u64>,
    /// Stable Start intent. Older or directly executed snapshots have no proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_digest: Option<[u8; 32]>,
    pub budget: BudgetSnapshot,
    pub context: RunContextOverrides,
    /// A sibling stopped while other external effects still need reconciliation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred_failure: Option<CheckpointStatus>,
}

impl RunAdmission {
    pub(super) fn validate(
        &self,
        cp: &RunCheckpoint,
        flow: &FlowDefinition,
    ) -> Result<(), RuntimeError> {
        let b = &self.budget;
        for (step, binding) in &self.operations {
            let active = cp
                .active_nodes
                .iter()
                .find(|a| &a.context.step_id == step)
                .ok_or_else(|| RuntimeError::InvalidInput("orphan operation binding".into()))?;
            binding.verify(&active.node, &active.context)?;
        }
        if let Some(status) = &self.deferred_failure {
            if !matches!(
                status,
                CheckpointStatus::Failed { .. } | CheckpointStatus::Cancelled
            ) || !matches!(
                cp.status,
                CheckpointStatus::Waiting { .. } | CheckpointStatus::Unknown { .. }
            ) || cp.active_nodes.is_empty()
                || cp.completed
                || cp.output.is_some()
            {
                return Err(RuntimeError::InvalidInput(
                    "invalid deferred failure".into(),
                ));
            }
        }
        if b.max_steps == 0
            || b.max_steps > flow.policies.max_steps
            || b.consumed_steps != cp.steps
            || b.consumed_steps > b.max_steps
            || b.max_wall_time_ms == 0
            || b.max_wall_time_ms > flow.policies.max_wall_time_ms
            || b.consumed_wall_time_ms > b.max_wall_time_ms
            || b.active_concurrency >= b.max_concurrency
            || b.consumed_bytes > b.max_bytes
            || b.consumed_external_calls > b.max_external_calls
            || b.consumed_cost_micros > b.max_cost_micros
            || self.context.deadline_unix_ms.is_none()
            || self.context.capabilities.is_none()
            || self.context.initial_state.is_some()
            || self.context.fencing_token != 0
        {
            return Err(RuntimeError::InvalidInput(
                "invalid checkpoint admission".into(),
            ));
        }
        for node in &cp.active_nodes {
            let ctx = &node.context;
            self.validate_override(&RunContextOverrides {
                tenant_id: ctx.tenant_id.clone(),
                deadline_unix_ms: ctx.deadline_unix_ms,
                capabilities: Some(ctx.capabilities.clone()),
                ..Default::default()
            })?;
        }
        Ok(())
    }

    pub(super) fn validate_override(&self, next: &RunContextOverrides) -> Result<(), RuntimeError> {
        let saved = &self.context;
        if next.tenant_id != saved.tenant_id
            || next.deadline_unix_ms.is_none()
            || next.deadline_unix_ms > saved.deadline_unix_ms
            || !matches!((&saved.capabilities, &next.capabilities), (Some(a),Some(b)) if b.is_narrower_than(a))
        {
            return Err(RuntimeError::InvalidInput(
                "resume cannot change tenant, extend deadline or widen capabilities".into(),
            ));
        }
        Ok(())
    }
}

pub(super) fn for_node(
    node: &NodeSpec,
    minimum: ResourceCost,
) -> Result<ResourceCost, RuntimeError> {
    let invalid =
        |field: &str| RuntimeError::InvalidInput(format!("invalid {field} for {}", node.id));
    let amount = |field: &str| match node.metadata.get(field) {
        None => Ok(0),
        Some(OrchestrationValue::Integer(value)) => {
            u64::try_from(*value).map_err(|_| invalid(field))
        }
        _ => Err(invalid(field)),
    };
    child_limit(node)?;
    let calls = u32::try_from(amount("parrot.budget.external_calls")?)
        .map_err(|_| invalid("external_calls"))?;
    Ok(ResourceCost {
        bytes: amount("parrot.budget.bytes")?.max(minimum.bytes),
        external_calls: calls.max(minimum.external_calls),
        cost_micros: amount("parrot.budget.cost_micros")?.max(minimum.cost_micros),
    })
}

fn child_limit(node: &NodeSpec) -> Result<Option<u32>, RuntimeError> {
    match node.metadata.get("parrot.budget.child_steps") {
        None => Ok(None),
        Some(OrchestrationValue::Integer(n)) if *n > 0 && *n <= i64::from(u32::MAX) => {
            Ok(Some(*n as u32))
        }
        _ => Err(RuntimeError::InvalidInput(format!(
            "invalid child step limit for {}",
            node.id
        ))),
    }
}

#[derive(Clone)]
pub(super) struct RunBudget {
    pub operations: BTreeMap<String, OperationBinding>,
    pub start_digest: Option<[u8; 32]>,
    pub budget: BudgetSnapshot,
    pub deferred_failure: Option<CheckpointStatus>,
    start: Instant,
    context: RunContextOverrides,
}

impl RunBudget {
    pub fn new(budget: BudgetSnapshot, start: Instant, context: RunContextOverrides) -> Self {
        Self {
            operations: BTreeMap::new(),
            start_digest: None,
            budget,
            deferred_failure: None,
            start,
            context,
        }
    }

    pub fn checkpoint(&self, steps: u32) -> RunAdmission {
        let mut budget = self.budget.clone();
        budget.consumed_steps = steps;
        budget.consumed_wall_time_ms = budget.max_wall_time_ms.min(
            budget
                .consumed_wall_time_ms
                .saturating_add(self.start.elapsed().as_millis() as u64),
        );
        RunAdmission {
            operations: self.operations.clone(),
            dispatch_revisions: BTreeMap::new(),
            start_digest: self.start_digest,
            budget,
            deferred_failure: self.deferred_failure.clone(),
            context: self.context.clone(),
        }
    }
}

/// A single writer stages each round before any of its nodes are dispatched.
pub(super) struct WaveBudget {
    /// Previous steps plus nested reservations, excluding this wave's parent nodes.
    pub steps: u32,
    pub parent_slots: u32,
    pub staged_steps: Vec<String>,
    pub dirty: bool,
    pub ledger: RunBudget,
    pub revision: u64,
    pub durable: Option<(Arc<CheckpointWriter>, RunCheckpoint)>,
}

impl WaveBudget {
    pub fn reserve(
        &mut self,
        node: &NodeSpec,
        ctx: &mut NodeContext,
        cost: ResourceCost,
        children_left: u32,
        binding: Option<OperationBinding>,
    ) -> Result<u32, RuntimeError> {
        let current = self.ledger.checkpoint(ctx.budget.consumed_steps).budget;
        let mut next = current.clone();
        let exhausted = |resource| RuntimeError::ResourceExhausted {
            node: ctx.node_id.clone(),
            resource,
        };
        next.consume_bytes(cost.bytes)
            .map_err(|_| exhausted("bytes"))?;
        next.consume_cost(cost.cost_micros)
            .map_err(|_| exhausted("cost_micros"))?;
        next.consumed_external_calls = next
            .consumed_external_calls
            .checked_add(cost.external_calls)
            .filter(|n| *n <= next.max_external_calls)
            .ok_or_else(|| exhausted("external_calls"))?;
        let concurrency = ctx.budget.active_concurrency;
        ctx.budget = current;
        let delegated = children_left != 0;
        let mut child_steps = 0;
        if delegated {
            let start = self
                .steps
                .checked_add(self.parent_slots)
                .ok_or(RuntimeError::StepBudgetExceeded)?;
            let available = ctx.budget.max_steps.saturating_sub(start);
            child_steps = child_limit(node)?
                .unwrap_or_else(|| available.div_ceil(children_left))
                .min(available);
            if child_steps == 0 {
                return Err(RuntimeError::StepBudgetExceeded);
            }
            ctx.budget.consumed_steps = start;
            ctx.budget.max_steps = start + child_steps;
        }
        ctx.budget.active_concurrency = concurrency;
        if delegated || cost.bytes > 0 {
            ctx.budget.max_bytes = next.consumed_bytes;
        }
        if delegated || cost.external_calls > 0 {
            ctx.budget.max_external_calls = next.consumed_external_calls;
        }
        if delegated || cost.cost_micros > 0 {
            ctx.budget.max_cost_micros = next.consumed_cost_micros;
        }
        if let Some(binding) = binding {
            if self
                .ledger
                .operations
                .insert(ctx.step_id.clone(), binding)
                .is_none()
            {
                self.dirty = true;
            }
        }
        if let Some((_, cp)) = &mut self.durable {
            self.staged_steps.push(ctx.step_id.clone());
            let active = cp
                .active_nodes
                .iter_mut()
                .find(|a| a.context.step_id == ctx.step_id)
                .ok_or_else(|| RuntimeError::InvalidInput("missing active reservation".into()))?;
            if active.context != *ctx {
                self.dirty = true;
                active.context = ctx.clone();
            }
            if matches!(active.outcome, ActiveNodeOutcome::RetryScheduled { .. }) {
                active.outcome = ActiveNodeOutcome::InFlight;
                self.dirty = true;
            }
        }
        self.ledger.budget.consumed_bytes = next.consumed_bytes;
        self.ledger.budget.consumed_external_calls = next.consumed_external_calls;
        self.ledger.budget.consumed_cost_micros = next.consumed_cost_micros;
        self.steps += child_steps;
        self.dirty |= cost != ResourceCost::default() || child_steps > 0;
        Ok(child_steps)
    }

    pub async fn flush(&mut self) -> Result<(), RuntimeError> {
        if let Some((store, cp)) = &mut self.durable {
            cp.steps = self.steps;
            let mut admission = self.ledger.checkpoint(cp.steps);
            if let Some(previous) = &cp.admission {
                admission
                    .dispatch_revisions
                    .clone_from(&previous.dispatch_revisions);
            }
            let next = self.revision.saturating_add(u64::from(self.dirty));
            for step in self.staged_steps.drain(..) {
                admission.dispatch_revisions.insert(step, next);
            }
            cp.admission = Some(admission);
            if self.dirty {
                persist_checkpoint(store, cp.clone(), &mut self.revision).await?;
            }
        }
        self.dirty = false;
        Ok(())
    }

    pub fn settle(
        &mut self,
        node: &str,
        reserved: ResourceCost,
        used: ResourceCost,
        child_steps: u32,
        actual: Option<u32>,
    ) -> Result<(), RuntimeError> {
        let actual = actual.unwrap_or(child_steps);
        if used.external_calls > reserved.external_calls
            || actual > child_steps
            || (child_steps != 0 && actual == 0)
            || used.bytes > reserved.bytes
            || used.cost_micros > reserved.cost_micros
        {
            return Err(RuntimeError::InvalidOutput {
                node: node.into(),
                reason: "usage exceeds reservation".into(),
            });
        }
        self.steps -= child_steps - actual;
        let b = &mut self.ledger.budget;
        b.consumed_external_calls -= reserved.external_calls - used.external_calls;
        b.consumed_bytes -= reserved.bytes - used.bytes;
        b.consumed_cost_micros -= reserved.cost_micros - used.cost_micros;
        Ok(())
    }
}
