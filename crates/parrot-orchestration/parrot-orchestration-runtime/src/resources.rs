use super::*;

/// Authority retained even at a pause boundary where there is no active node.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunAdmission {
    /// Immutable resource and deadline bounds for locally queued attempts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dispatch_queue: BTreeMap<String, DispatchTicket>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub joins: Option<JoinState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loops: Option<LoopState>,
    /// Unsettled child allocations keyed by the parent's unique step.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub child_reservations: BTreeMap<String, (ResourceCost, u32)>,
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
    /// Key digest to resolution intent, committed in the same CAS as the step.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub resolution_digests: BTreeMap<String, [u8; 32]>,
    pub budget: BudgetSnapshot,
    pub context: RunContextOverrides,
    /// A sibling stopped while other external effects still need reconciliation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred_failure: Option<CheckpointStatus>,
    /// Parallel to checkpoint.pending for graphs with explicit edge priorities.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_routes: Option<BTreeMap<String, Vec<PendingRoute>>>,
    /// Application, runtime, graph and referenced executor contracts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_digest: Option<[u8; 32]>,
}

impl RunAdmission {
    pub(super) fn validate(
        &self,
        cp: &RunCheckpoint,
        flow: &FlowDefinition,
    ) -> Result<(), RuntimeError> {
        let b = &self.budget;
        if self.resolution_digests.len() > cp.steps as usize
            || self.resolution_digests.keys().any(|key| {
                key.len() != 64
                    || !key
                        .bytes()
                        .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
            })
        {
            return Err(RuntimeError::InvalidInput(
                "invalid resolution history".into(),
            ));
        }
        if !self.dispatch_queue.is_empty() {
            let bad = || RuntimeError::InvalidInput("invalid dispatch queue".into());
            if !matches!(cp.status, CheckpointStatus::InFlight { .. })
                || self.dispatch_queue.len() != cp.active_nodes.len()
            {
                return Err(bad());
            }
            for (pos, active) in cp.active_nodes.iter().enumerate() {
                let ctx = &active.context;
                let item = self.dispatch_queue.get(&ctx.step_id).ok_or_else(bad)?;
                if item.position as usize != pos
                    || item.attempt != ctx.attempt
                    || item.expires_unix_ms == 0
                    || item.reserved.bytes > b.max_bytes
                    || item.reserved.external_calls > b.max_external_calls
                    || item.reserved.cost_micros > b.max_cost_micros
                    || item.child_steps > b.max_steps
                    || !self.dispatch_revisions.contains_key(&ctx.step_id)
                {
                    return Err(bad());
                }
            }
        }
        let mut available = b.clone();
        for (step, (reserved, steps)) in &self.child_reservations {
            let invalid = || RuntimeError::InvalidInput("invalid child reservation".into());
            let ctx = &cp
                .active_nodes
                .iter()
                .find(|a| a.context.step_id == *step)
                .ok_or_else(invalid)?
                .context;
            let budget = &ctx.budget;
            if *steps == 0
                || budget.max_steps.checked_sub(budget.consumed_steps) != Some(*steps)
                || budget.max_bytes.checked_sub(budget.consumed_bytes) != Some(reserved.bytes)
                || budget
                    .max_cost_micros
                    .checked_sub(budget.consumed_cost_micros)
                    != Some(reserved.cost_micros)
                || budget
                    .max_external_calls
                    .checked_sub(budget.consumed_external_calls)
                    != Some(reserved.external_calls)
            {
                return Err(invalid());
            }
            available.consumed_steps = available
                .consumed_steps
                .checked_sub(*steps)
                .ok_or_else(invalid)?;
            available.consumed_bytes = available
                .consumed_bytes
                .checked_sub(reserved.bytes)
                .ok_or_else(invalid)?;
            available.consumed_external_calls = available
                .consumed_external_calls
                .checked_sub(reserved.external_calls)
                .ok_or_else(invalid)?;
            available.consumed_cost_micros = available
                .consumed_cost_micros
                .checked_sub(reserved.cost_micros)
                .ok_or_else(invalid)?;
        }
        for (step, binding) in &self.operations {
            let active = cp
                .active_nodes
                .iter()
                .find(|a| &a.context.step_id == step)
                .ok_or_else(|| RuntimeError::InvalidInput("orphan operation binding".into()))?;
            binding.verify(&active.node, &active.context)?;
            binding.verify_reservation(&active.context)?;
            if let Some(cost) = binding.reserved_usage() {
                let invalid =
                    || RuntimeError::InvalidInput("invalid outstanding operation usage".into());
                if self.child_reservations.contains_key(step)
                    || self
                        .dispatch_queue
                        .get(step)
                        .is_some_and(|t| t.settled || t.child_steps != 0 || t.reserved != cost)
                {
                    return Err(invalid());
                }
                available.consumed_bytes = available
                    .consumed_bytes
                    .checked_sub(cost.bytes)
                    .ok_or_else(invalid)?;
                available.consumed_external_calls = available
                    .consumed_external_calls
                    .checked_sub(cost.external_calls)
                    .ok_or_else(invalid)?;
                available.consumed_cost_micros = available
                    .consumed_cost_micros
                    .checked_sub(cost.cost_micros)
                    .ok_or_else(invalid)?;
            }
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

pub(super) fn child_limit(node: &NodeSpec) -> Result<Option<u32>, RuntimeError> {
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
    pub deployment_digest: Option<[u8; 32]>,
    pub child_reservations: BTreeMap<String, (ResourceCost, u32)>,
    pub operations: BTreeMap<String, OperationBinding>,
    pub start_digest: Option<[u8; 32]>,
    pub resolution_digests: BTreeMap<String, [u8; 32]>,
    pub budget: BudgetSnapshot,
    pub deferred_failure: Option<CheckpointStatus>,
    start: Instant,
    context: RunContextOverrides,
}

impl RunBudget {
    pub fn release_unstarted(
        &mut self,
        ctx: &NodeContext,
        steps: &mut u32,
    ) -> Result<(), RuntimeError> {
        self.apply_usage(ctx, steps, ResourceCost::default(), 0)
    }

    pub fn settle_receipt(
        &mut self,
        ctx: &NodeContext,
        steps: &mut u32,
        used: ResourceCost,
        actual: u32,
    ) -> Result<(), RuntimeError> {
        if actual == 0 && self.child_reservations.contains_key(&ctx.step_id) {
            return Err(RuntimeError::InvalidOutput {
                node: ctx.node_id.clone(),
                reason: "invalid child usage receipt".into(),
            });
        }
        self.apply_usage(ctx, steps, used, actual)
    }

    fn apply_usage(
        &mut self,
        ctx: &NodeContext,
        steps: &mut u32,
        used: ResourceCost,
        actual: u32,
    ) -> Result<(), RuntimeError> {
        let allocation = self
            .child_reservations
            .get(&ctx.step_id)
            .copied()
            .or_else(|| {
                self.operations
                    .get(&ctx.step_id)
                    .and_then(OperationBinding::reserved_usage)
                    .map(|cost| (cost, 0))
            });
        let Some((reserved, held)) = allocation else {
            // Legacy checkpoints do not prove the allocation. Keep the charge.
            return Ok(());
        };
        let invalid = || RuntimeError::InvalidOutput {
            node: ctx.node_id.clone(),
            reason: "invalid metered receipt".into(),
        };
        if actual > held
            || used.bytes > reserved.bytes
            || used.external_calls > reserved.external_calls
            || used.cost_micros > reserved.cost_micros
        {
            return Err(invalid());
        }
        let mut b = self.budget.clone();
        let next_steps = steps.checked_sub(held - actual).ok_or_else(invalid)?;
        b.consumed_bytes = b
            .consumed_bytes
            .checked_sub(reserved.bytes - used.bytes)
            .ok_or_else(invalid)?;
        b.consumed_external_calls = b
            .consumed_external_calls
            .checked_sub(reserved.external_calls - used.external_calls)
            .ok_or_else(invalid)?;
        b.consumed_cost_micros = b
            .consumed_cost_micros
            .checked_sub(reserved.cost_micros - used.cost_micros)
            .ok_or_else(invalid)?;
        self.budget = b;
        *steps = next_steps;
        self.child_reservations.remove(&ctx.step_id);
        if let Some(binding) = self.operations.get_mut(&ctx.step_id) {
            binding.clear_reservation();
        }
        Ok(())
    }

    pub fn new(budget: BudgetSnapshot, start: Instant, context: RunContextOverrides) -> Self {
        Self {
            deployment_digest: None,
            child_reservations: Default::default(),
            operations: BTreeMap::new(),
            start_digest: None,
            resolution_digests: BTreeMap::new(),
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
            dispatch_queue: BTreeMap::new(),
            joins: None,
            loops: None,
            deployment_digest: self.deployment_digest,
            pending_routes: None,
            child_reservations: self.child_reservations.clone(),
            operations: self.operations.clone(),
            dispatch_revisions: BTreeMap::new(),
            start_digest: self.start_digest,
            resolution_digests: self.resolution_digests.clone(),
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
    pub fn release_queued(
        &mut self,
        ctx: &NodeContext,
        reserved: ResourceCost,
        child_steps: u32,
    ) -> Result<(), RuntimeError> {
        if child_steps > 0 {
            self.ledger.release_unstarted(ctx, &mut self.steps)
        } else {
            self.settle(&ctx.node_id, reserved, ResourceCost::default(), 0, None)
        }
    }

    pub fn reserve(
        &mut self,
        ctx: &mut NodeContext,
        cost: ResourceCost,
        child_steps: u32,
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
        let delegated = child_steps != 0;
        if delegated {
            let start = self
                .steps
                .checked_add(self.parent_slots)
                .ok_or(RuntimeError::StepBudgetExceeded)?;
            let available = ctx.budget.max_steps.saturating_sub(start);
            if child_steps > available {
                return Err(RuntimeError::StepBudgetExceeded);
            }
            ctx.budget.consumed_steps = start;
            ctx.budget.max_steps = start + child_steps;
            self.ledger
                .child_reservations
                .insert(ctx.step_id.clone(), (cost, child_steps));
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
        if let Some(mut binding) = binding {
            if !delegated {
                binding.reserve(ctx, cost)?;
            } else {
                binding.clear_reservation();
            }
            self.dirty |= self.ledger.operations.get(&ctx.step_id) != Some(&binding);
            self.ledger.operations.insert(ctx.step_id.clone(), binding);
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
                // Reserving resources changes the ledger, not the scheduler's choices.
                admission.joins.clone_from(&previous.joins);
                admission.loops.clone_from(&previous.loops);
                admission
                    .pending_routes
                    .clone_from(&previous.pending_routes);
                admission
                    .dispatch_revisions
                    .clone_from(&previous.dispatch_revisions);
                admission
                    .dispatch_queue
                    .clone_from(&previous.dispatch_queue);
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
        let invalid = || RuntimeError::InvalidOutput {
            node: node.into(),
            reason: "refund exceeds outstanding reservation".into(),
        };
        let steps = self
            .steps
            .checked_sub(child_steps - actual)
            .ok_or_else(invalid)?;
        let mut b = self.ledger.budget.clone();
        b.consumed_external_calls = b
            .consumed_external_calls
            .checked_sub(reserved.external_calls - used.external_calls)
            .ok_or_else(invalid)?;
        b.consumed_bytes = b
            .consumed_bytes
            .checked_sub(reserved.bytes - used.bytes)
            .ok_or_else(invalid)?;
        b.consumed_cost_micros = b
            .consumed_cost_micros
            .checked_sub(reserved.cost_micros - used.cost_micros)
            .ok_or_else(invalid)?;
        self.steps = steps;
        self.ledger.budget = b;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_child_settlement_is_atomic_bounded_and_replay_safe() {
        let mut limits = BudgetSnapshot::new(20, 1000);
        limits.consumed_bytes = 100;
        limits.consumed_cost_micros = 100;
        limits.consumed_external_calls = 10;
        let mut ledger = RunBudget::new(limits, Instant::now(), Default::default());
        let ctx = NodeContext {
            application_id: "app".into(),
            runtime_id: "rt".into(),
            tenant_id: "tenant".into(),
            run_id: "parent".into(),
            step_id: "one".into(),
            node_id: "child".into(),
            flow_version: 1,
            attempt: 1,
            state: RunState::new(OrchestrationValue::Null),
            input: OrchestrationValue::Null,
            budget: Default::default(),
            trace: Default::default(),
            metadata: Default::default(),
            deadline_unix_ms: None,
            capabilities: Default::default(),
        };
        let reserved = ResourceCost {
            bytes: 50,
            cost_micros: 50,
            external_calls: 5,
        };
        for step in ["one", "two"] {
            ledger.child_reservations.insert(step.into(), (reserved, 9));
        }
        let mut steps = 20;
        let before = ledger.budget.clone();
        for (count, usage) in [
            (0, reserved),
            (10, reserved),
            (
                1,
                ResourceCost {
                    bytes: 51,
                    ..reserved
                },
            ),
            (
                1,
                ResourceCost {
                    external_calls: 6,
                    ..reserved
                },
            ),
            (
                1,
                ResourceCost {
                    cost_micros: 51,
                    ..reserved
                },
            ),
        ] {
            assert!(ledger
                .settle_receipt(&ctx, &mut steps, usage, count)
                .is_err());
            assert_eq!(steps, 20);
            assert_eq!(ledger.child_reservations.len(), 2);
            assert_eq!(ledger.budget, before);
        }
        let usage = ResourceCost {
            bytes: 2,
            cost_micros: 4,
            external_calls: 1,
        };
        for _ in 0..2 {
            ledger.settle_receipt(&ctx, &mut steps, usage, 1).unwrap();
            assert_eq!(steps, 12);
            assert_eq!(ledger.child_reservations.len(), 1);
            assert_eq!(ledger.budget.consumed_cost_micros, 54);
            assert_eq!(ledger.budget.consumed_bytes, 52);
            assert_eq!(ledger.budget.consumed_external_calls, 6);
        }
        let mut old = serde_json::to_value(ledger.checkpoint(steps)).unwrap();
        old.as_object_mut().unwrap().remove("child_reservations");
        assert!(old.get("pending_routes").is_none());
        let restored = serde_json::from_value::<RunAdmission>(old).unwrap();
        assert!(restored.child_reservations.is_empty());
        assert!(restored.pending_routes.is_none());
    }
}
