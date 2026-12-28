use super::*;
use parrot_orchestration_core::{NodeFailure, SideEffectClass};

pub(super) type Attempt = std::ops::ControlFlow<NodeOutcome, String>;

fn invalid() -> RuntimeError {
    RuntimeError::InvalidInput("inconsistent retry schedule".into())
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OperationBinding {
    pub operation_id: String,
    intent: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reservation: Option<OperationReservation>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct OperationReservation {
    cost: ResourceCost,
    digest: [u8; 32],
}

impl OperationBinding {
    fn new(node: &NodeSpec, ctx: &NodeContext, id: String) -> Result<Self, RuntimeError> {
        use sha2::{Digest, Sha256};
        if id.trim().is_empty() || id.len() > 1024 || id.chars().any(char::is_control) {
            return Err(RuntimeError::InvalidInput("invalid operation id".into()));
        }
        let encoded = serde_json::to_vec(&(
            "parrot.operation.v1",
            &id,
            &ctx.application_id,
            &ctx.runtime_id,
            &ctx.tenant_id,
            &ctx.run_id,
            ctx.flow_version,
            &ctx.step_id,
            &ctx.node_id,
            node,
            &ctx.input,
            &ctx.state,
            &ctx.metadata,
        ))
        .map_err(|_| RuntimeError::InvalidInput("invalid operation intent".into()))?;
        Ok(Self {
            operation_id: id,
            intent: Sha256::digest(encoded).into(),
            reservation: None,
        })
    }

    pub fn verify(&self, node: &NodeSpec, ctx: &NodeContext) -> Result<(), RuntimeError> {
        if Self::new(node, ctx, self.operation_id.clone())?.intent != self.intent {
            return Err(RuntimeError::InvalidInput(
                "operation intent mismatch".into(),
            ));
        }
        Ok(())
    }

    /// Amount still held for the current ordinary (non-child) attempt.
    /// Older checkpoints do not supply evidence for a refund.
    pub fn reserved_usage(&self) -> Option<ResourceCost> {
        self.reservation.as_ref().map(|r| r.cost)
    }

    fn reservation_digest(
        &self,
        ctx: &NodeContext,
        cost: ResourceCost,
    ) -> Result<[u8; 32], RuntimeError> {
        use sha2::{Digest, Sha256};
        let bytes = serde_json::to_vec(&(
            "parrot.operation-reservation.v1",
            self.intent,
            ctx.attempt,
            &ctx.budget,
            cost,
        ))
        .map_err(|_| invalid())?;
        Ok(Sha256::digest(bytes).into())
    }

    pub(super) fn reserve(
        &mut self,
        ctx: &NodeContext,
        cost: ResourceCost,
    ) -> Result<(), RuntimeError> {
        self.reservation = Some(OperationReservation {
            cost,
            digest: self.reservation_digest(ctx, cost)?,
        });
        Ok(())
    }

    pub(super) fn clear_reservation(&mut self) {
        self.reservation = None;
    }

    pub(super) fn verify_reservation(&self, ctx: &NodeContext) -> Result<(), RuntimeError> {
        if let Some(r) = &self.reservation {
            if self.reservation_digest(ctx, r.cost)? != r.digest {
                return Err(RuntimeError::InvalidInput(
                    "invalid operation reservation".into(),
                ));
            }
        }
        Ok(())
    }
    pub(super) fn mismatch(&self, node: &NodeSpec) -> RuntimeError {
        RuntimeError::Unknown {
            node: node.id.clone(),
            operation_id: self.operation_id.clone(),
            reason: "operation id differs from the admitted operation".into(),
        }
    }
}

pub(super) fn bind(
    node: &NodeSpec,
    ctx: &NodeContext,
    executor: &dyn NodeExecutor,
    saved: Option<&OperationBinding>,
    resuming: bool,
) -> Result<Option<OperationBinding>, RuntimeError> {
    let id = executor.interrupted_operation_id(node, ctx);
    if let Some(original) = saved {
        original.verify(node, ctx)?;
        if id.as_ref() != Some(&original.operation_id) {
            return Err(original.mismatch(node));
        }
        return Ok(Some(original.clone()));
    }
    if (node.failure_policy()? == Some(EdgeErrorPolicy::MarkUnknown)
        || matches!(
            node.retry_policy()?.effect,
            Some(
                SideEffectClass::Idempotent
                    | SideEffectClass::ExternalWrite
                    | SideEffectClass::Unknown
            )
        ))
        && (id.is_none() || resuming)
    {
        return Err(RuntimeError::InvalidInput(
            "missing durable operation id".into(),
        ));
    }
    id.map(|value| OperationBinding::new(node, ctx, value))
        .transpose()
}

fn event(ctx: &NodeContext, code: &str, at: u64, due: u64) -> OrchestrationEvent {
    use OrchestrationValue as V;
    OrchestrationEvent {
        event_id: node_event_id(&ctx.step_id, ctx.attempt, "retry"),
        run_id: ctx.run_id.clone(),
        step_id: Some(ctx.step_id.clone()),
        node_id: Some(ctx.node_id.clone()),
        kind: EventKind::NodeRetryScheduled,
        payload: Some(V::Map(BTreeMap::from([
            ("attempt".into(), V::Integer(i64::from(ctx.attempt) + 1)),
            ("delay_ms".into(), V::Integer((due - at) as i64)),
            ("due_unix_ms".into(), V::Integer(due as i64)),
            ("code".into(), V::text(code)),
        ]))),
    }
}

pub(super) fn scheduled_failure(
    cp: &RunCheckpoint,
    active: &ActiveNode,
) -> Result<Option<NodeOutcome>, RuntimeError> {
    let ActiveNodeOutcome::RetryScheduled {
        code,
        scheduled_unix_ms: at,
        due_unix_ms: due,
    } = &active.outcome
    else {
        return Ok(None);
    };
    let ctx = &active.context;
    let p = active.node.retry_policy()?;
    let delay = p.delay_ms(&ctx.run_id, &ctx.node_id, ctx.attempt);
    if !p.permits(ctx.attempt, active.node.max_attempts, code)
        || at.checked_add(delay) != Some(*due)
        || *due > i64::MAX as u64
        || ctx.deadline_unix_ms.is_some_and(|limit| *due >= limit)
        || !matches!(cp.status, CheckpointStatus::InFlight { .. })
    {
        return Err(invalid());
    }
    let expected = event(ctx, code, *at, *due);
    let mut matches = cp.events.iter().filter(|e| e.event_id == expected.event_id);
    if matches.next() != Some(&expected) || matches.next().is_some() {
        return Err(invalid());
    }
    Ok(Some(NodeOutcome::Failed(NodeFailure {
        code: code.clone(),
        message: "confirmed failure awaiting retry".into(),
        retryable: true,
    })))
}

impl InlineRuntime {
    pub(super) async fn schedule_retry(
        &self,
        ctx: &NodeContext,
        node: &NodeSpec,
        code: &str,
        deadline: Instant,
        budget: &mut WaveBudget,
        events: &mut RunEvents,
    ) -> Result<Option<Instant>, RuntimeError> {
        let policy = node.retry_policy()?;
        if !policy.permits(ctx.attempt, node.max_attempts, code)
            || code.trim().is_empty()
            || code.len() > 128
            || code.chars().any(char::is_control)
        {
            return Err(invalid());
        }
        let existing = budget
            .durable
            .as_ref()
            .and_then(|(_, cp)| {
                cp.active_nodes
                    .iter()
                    .find(|a| a.context.step_id == ctx.step_id)
            })
            .and_then(|a| match &a.outcome {
                ActiveNodeOutcome::RetryScheduled { due_unix_ms, .. } => Some(*due_unix_ms),
                _ => None,
            });
        let now = now_unix_ms();
        let delay = existing
            .map(|due| due.saturating_sub(now))
            .unwrap_or_else(|| policy.delay_ms(&ctx.run_id, &node.id, ctx.attempt));
        let Some(due) = now.checked_add(delay).filter(|v| *v <= i64::MAX as u64) else {
            return Ok(None);
        };
        let Some(wake) = Instant::now().checked_add(Duration::from_millis(delay)) else {
            return Ok(None);
        };
        let next = Duration::from_millis(node.timeout_ms.unwrap_or(0));
        if wake >= deadline
            || next > deadline.saturating_duration_since(wake)
            || ctx.deadline_unix_ms.is_some_and(|end| due >= end)
        {
            return Ok(None);
        }
        if existing.is_some() {
            if let Some(store) = self.event_store.as_ref().filter(|_| !events.atomic) {
                let id = node_event_id(&ctx.step_id, ctx.attempt, "retry");
                let ev = events
                    .iter()
                    .find(|e| e.event_id == id)
                    .ok_or_else(invalid)?;
                store
                    .append(ev.clone())
                    .await
                    .map_err(|e| RuntimeError::NodeFailed {
                        node: "event-store".into(),
                        message: e.to_string(),
                    })?;
            }
        } else {
            let ev = event(ctx, code, now, due);
            if let Some((_, cp)) = &mut budget.durable {
                let active = cp
                    .active_nodes
                    .iter_mut()
                    .find(|a| a.context.step_id == ctx.step_id)
                    .ok_or_else(invalid)?;
                active.outcome = ActiveNodeOutcome::RetryScheduled {
                    code: code.into(),
                    scheduled_unix_ms: now,
                    due_unix_ms: due,
                };
                cp.events.push(ev.clone());
                budget.dirty = true;
                budget.flush().await?;
            }
            self.record(events, ev).await?;
        }
        Ok(Some(wake))
    }
}
