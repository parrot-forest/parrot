use super::{now_unix_ms, DecisionNodeExecutor};
use parrot_decision_core::{
    DecisionError, ProbabilityRequest, ProbabilityRequestContext, ProbabilityResult,
};
use parrot_orchestration_core::{NodeContext, NodeOutcome, NodeSpec, OrchestrationValue as Value};
use parrot_orchestration_runtime::{ActiveNode, ActiveNodeOutcome, CancellationHandle, NodeError};
use std::{collections::BTreeMap, time::Duration};

/// Registration keys for rule, one-shot probability and stateful FSM policies.
/// Register the stateful key with the FSM adapter, which owns its snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecisionProfile {
    DeterministicRule,
    StatelessProbabilistic,
    StatefulFsm,
}

impl DecisionProfile {
    pub const fn node_kind(self) -> &'static str {
        match self {
            Self::DeterministicRule => "decision.rule",
            Self::StatelessProbabilistic => "decision.probability",
            Self::StatefulFsm => "fsm.actor",
        }
    }
}

fn invalid(message: &str) -> DecisionError {
    DecisionError::Probability(message.into())
}

fn output(request: &ProbabilityRequest, result: ProbabilityResult) -> Result<Value, DecisionError> {
    result.validate_for(request)?;
    Ok(Value::Map(BTreeMap::from([
        ("distribution".into(), result.output),
        ("samples".into(), Value::Integer(i64::from(result.samples))),
        (
            "seed".into(),
            request
                .seed
                .map_or(Value::Null, |n| Value::Integer(n as i64)),
        ),
        (
            "probability_digest".into(),
            Value::text(result.replay_digest),
        ),
        ("policy_id".into(), Value::text(request.policy_id.clone())),
        (
            "policy_version".into(),
            Value::text(request.policy_version.clone()),
        ),
    ])))
}

impl DecisionNodeExecutor {
    fn probability_invocation(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
    ) -> Result<(ProbabilityRequest, ProbabilityRequestContext), DecisionError> {
        if node.kind != DecisionProfile::StatelessProbabilistic.node_kind()
            || node.id != context.node_id
            || node.version != self.rules.version
        {
            return Err(invalid("probability node identity or version mismatch"));
        }
        let Value::Map(config) = &node.config else {
            return Err(invalid("probability configuration must be a map"));
        };
        if !matches!(config.get("policy_id"), Some(Value::Text(id)) if *id == self.rules.id)
            || config
                .keys()
                .any(|k| !matches!(k.as_str(), "policy_id" | "seed" | "max_samples"))
        {
            return Err(invalid("invalid probability policy or configuration key"));
        }
        let seed = match config.get("seed") {
            None | Some(Value::Null) => None,
            Some(Value::Integer(n)) if *n >= 0 => Some(*n as u64),
            _ => return Err(invalid("invalid probability seed")),
        };
        let samples = match config.get("max_samples") {
            Some(Value::Integer(n)) if *n > 0 => {
                u32::try_from(*n).map_err(|_| invalid("invalid probability max_samples"))?
            }
            _ => return Err(invalid("invalid probability max_samples")),
        };
        let max_samples = samples.min(context.budget.steps_remaining());
        if max_samples == 0 {
            return Err(invalid("invalid or exhausted probability budget"));
        }
        self.schemas
            .validate(&self.rules.input_schema, &context.input)
            .map_err(|e| invalid(&e.to_string()))?;
        let identity = format!("{}:{}", context.run_id, context.step_id);
        Ok((
            ProbabilityRequest {
                policy_id: self.rules.id.clone(),
                policy_version: self.rules.version.clone(),
                input: context.input.clone(),
                seed,
                max_samples,
            },
            ProbabilityRequestContext {
                tenant_id: context.tenant_id.clone(),
                request_id: identity.clone(),
                trace_id: context.trace.trace_id.clone(),
                span_id: context.trace.span_id.clone(),
                deadline_unix_ms: context.deadline_unix_ms,
                budget: context.budget.clone(),
                idempotency_key: Some(identity),
                replay_digest: Some(self.compiled.digest().to_owned()),
            },
        ))
    }

    pub(super) async fn execute_probability_node(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let (request, mut ctx) = self
            .probability_invocation(node, context)
            .map_err(|e| NodeError::NonRetryable(e.to_string()))?;
        let backend = self
            .probability_backend
            .as_ref()
            .ok_or_else(|| NodeError::NonRetryable("missing probability backend".into()))?;
        let now = now_unix_ms();
        let remaining = ctx
            .budget
            .max_wall_time_ms
            .saturating_sub(ctx.budget.consumed_wall_time_ms);
        let deadline = ctx
            .deadline_unix_ms
            .unwrap_or(u64::MAX)
            .min(now.saturating_add(remaining.min(node.timeout_ms.unwrap_or(u64::MAX))));
        ctx.deadline_unix_ms = Some(deadline);
        let unknown = |reason: &str| {
            Ok(NodeOutcome::Unknown {
                operation_id: format!("{}:{}", context.run_id, context.step_id),
                reason: reason.into(),
            })
        };
        if deadline <= now {
            return unknown("probability deadline elapsed before admission");
        }
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return unknown("probability execution interrupted"),
            _ = tokio::time::sleep(Duration::from_millis(deadline - now)) => return unknown("probability receipt timed out"),
            result = backend.evaluate_probability_with_context(request.clone(), ctx) => result,
        };
        match result {
            Ok(r) => match output(&request, r) {
                Ok(output) => Ok(NodeOutcome::Completed {
                    output,
                    state_patch: None,
                }),
                Err(_) => unknown("invalid probability receipt"),
            },
            Err(DecisionError::OutcomeUnknown { .. }) => unknown("probability receipt unconfirmed"),
            Err(error) => Err(NodeError::NonRetryable(error.to_string())),
        }
    }

    /// Resolve only the operation saved by the runtime. The caller supplies
    /// a fresh deadline for the read and passes the output to runtime resolution.
    pub async fn reconcile_probability_node(
        &self,
        active: &ActiveNode,
        deadline_unix_ms: u64,
    ) -> Result<Value, DecisionError> {
        let (request, mut ctx) = self.probability_invocation(&active.node, &active.context)?;
        let ActiveNodeOutcome::Unknown { operation_id, .. } = &active.outcome else {
            return Err(invalid("probability checkpoint is not unknown"));
        };
        if Some(operation_id) != ctx.idempotency_key.as_ref() {
            return Err(invalid("probability checkpoint operation mismatch"));
        }
        let remaining = deadline_unix_ms.saturating_sub(now_unix_ms());
        let timeout = || DecisionError::OutcomeUnknown {
            reason: "probability receipt lookup deadline exceeded".into(),
            retryable: true,
            operation_id: Some(operation_id.clone()),
        };
        if remaining == 0 {
            return Err(timeout());
        }
        ctx.deadline_unix_ms = Some(deadline_unix_ms);
        let backend = self
            .probability_backend
            .as_ref()
            .ok_or_else(|| invalid("missing probability backend"))?;
        let answer = tokio::time::timeout(
            Duration::from_millis(remaining),
            backend.reconcile_probability_with_context(request.clone(), ctx),
        )
        .await
        .map_err(|_| timeout())??;
        output(&request, answer)
    }
}
