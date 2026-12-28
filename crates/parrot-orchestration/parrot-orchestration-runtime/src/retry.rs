use super::*;
use parrot_orchestration_core::{NodeFailure, SideEffectClass};

pub(super) type Attempt = std::ops::ControlFlow<NodeOutcome, String>;

fn invalid() -> RuntimeError {
    RuntimeError::InvalidInput("inconsistent retry schedule".into())
}

pub(super) fn operation(
    node: &NodeSpec,
    ctx: &NodeContext,
    executor: &dyn NodeExecutor,
) -> Result<Option<String>, RuntimeError> {
    let id = executor.interrupted_operation_id(node, ctx);
    if matches!(
        node.retry_policy()?.effect,
        Some(
            SideEffectClass::Idempotent | SideEffectClass::ExternalWrite | SideEffectClass::Unknown
        )
    ) {
        let mut first = ctx.clone();
        first.attempt = 1;
        if id.as_deref().is_none_or(|k| {
            k.trim().is_empty() || k.len() > 1024 || k.chars().any(char::is_control)
        }) || (ctx.attempt > 1 && executor.interrupted_operation_id(node, &first) != id)
        {
            return Err(RuntimeError::InvalidInput(
                "missing or unstable retry operation id".into(),
            ));
        }
    }
    Ok(id)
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
        events: &mut Vec<OrchestrationEvent>,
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
            if let Some(store) = &self.event_store {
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
