//! Stage pure action outputs in the same CAS as the orchestration checkpoint.
//! The FSM running the candidate transition must use isolated scratch state.
//! Restore from the committed event after a conflict or an uncertain commit.

use super::{
    now_unix_ms, to_tagged_json, DurableFsmBackend, FsmAdapterError, FsmBackend, FsmOperation,
    FsmRequest,
};
use async_trait::async_trait;
use parrot_fsm_core::{ActionOutput, FsmContext, InstanceSnapshot, StateKey, TransitionResult};
use parrot_orchestration_core::{
    EventKind, NodeContext, OrchestrationEvent, OrchestrationValue, ValueLimits,
};
use parrot_orchestration_runtime::{
    DurableCommitRequest, DurableError, IdempotencyStore, OutboxPublisher, OutboxRecord,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const INTENT: &str = "parrot-fsm-effect:v1:";

fn invalid(message: &str) -> FsmAdapterError {
    FsmAdapterError::Configuration(message.into())
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, FsmAdapterError> {
    serde_json::to_vec(value).map_err(|e| FsmAdapterError::Conversion(e.to_string()))
}

/// A pure FSM action may return this marker alongside ordinary business outputs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FsmEffectIntent {
    pub action: String,
    pub payload: OrchestrationValue,
}

impl FsmEffectIntent {
    fn validate(&self) -> Result<(), FsmAdapterError> {
        if self.action.trim().is_empty() {
            return Err(invalid("empty FSM effect action"));
        }
        self.payload
            .validate(ValueLimits::default())
            .map_err(|e| invalid(&e.to_string()))
    }

    pub fn action_output(&self) -> Result<ActionOutput, FsmAdapterError> {
        self.validate()?;
        let body = serde_json::to_string(self).map_err(|e| invalid(&e.to_string()))?;
        Ok(ActionOutput::ok().with_output(format!("{INTENT}{body}")))
    }
}

/// The publisher accepts only envelopes produced by the transition staging API.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    transition: String,
    index: usize,
    action: String,
    request: FsmRequest,
}

fn effect_key(transition: &str, index: usize) -> String {
    format!("{INTENT}{transition}:{index}")
}

/// Consume the candidate so a staging error cannot leak a partially prepared
/// request. Submit the returned value with AtomicDurableStore::commit.
pub fn stage_fsm_transition<S: StateKey, C: FsmContext>(
    mut commit: DurableCommitRequest,
    context: &NodeContext,
    snapshot: &InstanceSnapshot<S, C>,
    result: &TransitionResult<S>,
) -> Result<DurableCommitRequest, FsmAdapterError> {
    if [
        &context.application_id,
        &context.runtime_id,
        &context.tenant_id,
        &context.run_id,
        &context.node_id,
        &context.step_id,
        &snapshot.machine_id,
        &snapshot.definition_version,
        &snapshot.instance_id,
        &result.execution_id,
    ]
    .iter()
    .any(|key| key.trim().is_empty())
        || commit.checkpoint.run_id != context.run_id
        || commit.checkpoint.flow_version != context.flow_version
        || result.duplicate
        || !result.transitioned
        || result.failed_phase.is_some()
        || result.error_message.is_some()
        || result.snapshot_version != snapshot.version
        || result.to_state != snapshot.current_state
        || context
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= now_unix_ms())
    {
        return Err(invalid("FSM transition does not match live checkpoint"));
    }
    let transition = format!(
        "{:x}",
        Sha256::digest(encode(&(
            &context.application_id,
            &context.runtime_id,
            &context.tenant_id,
            &context.run_id,
            context.flow_version,
            &context.node_id,
            &context.step_id,
            &snapshot.machine_id,
            &snapshot.definition_version,
            &snapshot.instance_id,
            snapshot.version,
        ))?)
    );
    let mut budget = context.budget.clone();
    let mut ids = Vec::new();
    for (index, body) in result
        .outputs
        .iter()
        .filter_map(|s| s.strip_prefix(INTENT))
        .enumerate()
    {
        let intent: FsmEffectIntent =
            serde_json::from_str(body).map_err(|e| invalid(&e.to_string()))?;
        intent.validate()?;
        context
            .capabilities
            .require(&format!("fsm.effect.{}", intent.action))
            .map_err(|e| invalid(&e.to_string()))?;
        budget
            .consume_external_call()
            .map_err(|e| invalid(&e.to_string()))?;
        budget
            .consume_bytes(body.len() as u64)
            .map_err(|e| invalid(&e.to_string()))?;
        let operation_id = effect_key(&transition, index);
        if commit
            .effects
            .iter()
            .any(|e| e.outbox_id == operation_id || e.operation_id == operation_id)
        {
            return Err(invalid("duplicate FSM effect in candidate"));
        }
        let request = FsmRequest {
            operation: FsmOperation::Actor,
            machine_id: snapshot.machine_id.clone(),
            definition_version: snapshot.definition_version.clone(),
            instance_id: snapshot.instance_id.clone(),
            input: to_tagged_json(&intent.payload)?,
            tenant_id: context.tenant_id.clone(),
            trace_id: context.trace.trace_id.clone(),
            span_id: context.trace.span_id.clone(),
            deadline_unix_ms: context.deadline_unix_ms,
            budget: budget.clone(),
            idempotency_key: operation_id.clone(),
            metadata: serde_json::json!({"action": intent.action, "run_id": context.run_id, "step_id": context.step_id}),
        };
        let envelope = Envelope {
            transition: transition.clone(),
            index,
            action: intent.action,
            request,
        };
        commit.effects.push(OutboxRecord {
            outbox_id: operation_id.clone(),
            tenant_id: context.tenant_id.clone(),
            operation_id: operation_id.clone(),
            payload: OrchestrationValue::Bytes(encode(&envelope)?),
            attempts: 0,
            delivered: false,
        });
        ids.push(operation_id);
    }
    let event_id = format!("fsm-transition:v1:{transition}");
    if commit
        .events
        .iter()
        .chain(&commit.checkpoint.events)
        .any(|e| e.event_id == event_id)
    {
        return Err(invalid("duplicate FSM transition in candidate"));
    }
    let event = OrchestrationEvent {
        event_id,
        run_id: context.run_id.clone(),
        step_id: Some(context.step_id.clone()),
        node_id: Some(context.node_id.clone()),
        kind: EventKind::DecisionEvaluated,
        payload: Some(OrchestrationValue::Bytes(encode(&(
            snapshot, result, ids, budget,
        ))?)),
    };
    commit.checkpoint.events.push(event.clone());
    commit.events.push(event);
    Ok(commit)
}

/// Read the committed canonical snapshot, decisions and operation IDs from a
/// transition event. Never rerun the action to reconstruct the intent.
pub fn recover_fsm_transition<S: StateKey, C: FsmContext>(
    event: &OrchestrationEvent,
) -> Result<FsmTransitionReceipt<S, C>, FsmAdapterError> {
    let Some(OrchestrationValue::Bytes(bytes)) = &event.payload else {
        return Err(invalid("missing FSM transaction payload"));
    };
    let transition = event
        .event_id
        .strip_prefix("fsm-transition:v1:")
        .filter(|_| event.kind == EventKind::DecisionEvaluated)
        .ok_or_else(|| invalid("wrong FSM transaction event"))?;
    let (snapshot, result, ids, budget): (
        InstanceSnapshot<S, C>,
        TransitionResult<S>,
        Vec<String>,
        _,
    ) = serde_json::from_slice(bytes).map_err(|e| invalid(&e.to_string()))?;
    if snapshot.version != result.snapshot_version
        || snapshot.current_state != result.to_state
        || ids.len()
            != result
                .outputs
                .iter()
                .filter(|o| o.starts_with(INTENT))
                .count()
        || ids
            .iter()
            .enumerate()
            .any(|(i, key)| *key != effect_key(transition, i))
    {
        return Err(invalid("inconsistent FSM transaction receipt"));
    }
    Ok(FsmTransitionReceipt {
        snapshot,
        result,
        operation_ids: ids,
        budget,
    })
}

pub struct FsmTransitionReceipt<S: StateKey, C: FsmContext> {
    pub snapshot: InstanceSnapshot<S, C>,
    pub result: TransitionResult<S>,
    pub operation_ids: Vec<String>,
    pub budget: parrot_orchestration_core::BudgetSnapshot,
}

struct CheckedTarget(Arc<dyn FsmBackend>);

#[async_trait]
impl FsmBackend for CheckedTarget {
    async fn execute(&self, request: FsmRequest) -> Result<crate::FsmResponse, FsmAdapterError> {
        let expected = request.idempotency_key.clone();
        if request.deadline_unix_ms.is_some_and(|d| d <= now_unix_ms()) {
            return Err(invalid("expired FSM effect"));
        }
        let mut receipt = self.0.execute(request).await?;
        receipt.unknown |= receipt.operation_id.as_ref() != Some(&expected);
        Ok(receipt)
    }

    async fn reconcile(
        &self,
        request: &FsmRequest,
    ) -> Result<Option<crate::FsmResponse>, FsmAdapterError> {
        Ok(self
            .0
            .reconcile(request)
            .await?
            .filter(|r| r.operation_id.as_ref() == Some(&request.idempotency_key)))
    }
}

/// Dedicated outbox route for an authorized tenant and action. The target's
/// reconcile implementation must query its ledger without executing the action.
pub struct FsmEffectPublisher {
    tenant_id: String,
    action: String,
    backend: DurableFsmBackend,
}

impl FsmEffectPublisher {
    pub fn new(
        tenant_id: impl Into<String>,
        action: impl Into<String>,
        target: Arc<dyn FsmBackend>,
        ledger: Arc<dyn IdempotencyStore>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            action: action.into(),
            backend: DurableFsmBackend {
                effect_keys: true,
                ..DurableFsmBackend::new(Arc::new(CheckedTarget(target)), ledger, "fsm-effects-v1")
            },
        }
    }
}

#[async_trait]
impl OutboxPublisher for FsmEffectPublisher {
    async fn publish(&self, record: &OutboxRecord) -> Result<(), DurableError> {
        let OrchestrationValue::Bytes(bytes) = &record.payload else {
            return Err(DurableError::Fenced);
        };
        let envelope: Envelope = serde_json::from_slice(bytes).map_err(|_| DurableError::Fenced)?;
        let request = envelope.request;
        if record.delivered
            || self.tenant_id.trim().is_empty()
            || self.action.trim().is_empty()
            || envelope.transition.len() != 64
            || !envelope.transition.bytes().all(|b| b.is_ascii_hexdigit())
            || record.tenant_id != self.tenant_id
            || request.tenant_id != self.tenant_id
            || envelope.action != self.action
            || request.metadata.get("action").and_then(|v| v.as_str()) != Some(&self.action)
            || record.outbox_id != record.operation_id
            || request.idempotency_key != record.operation_id
            || record.operation_id != effect_key(&envelope.transition, envelope.index)
            || request.operation != FsmOperation::Actor
        {
            return Err(DurableError::Fenced);
        }
        let unknown = |reason: String| DurableError::Unknown {
            operation_id: record.operation_id.clone(),
            reason,
        };
        let admitted = self
            .backend
            .admitted(&request, &self.backend.key(&request))
            .await
            .map_err(|e| unknown(e.to_string()))?;
        let result = if admitted {
            self.backend.reconcile(&request).await
        } else if request
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= now_unix_ms())
        {
            return Err(DurableError::Fenced);
        } else {
            self.backend.execute(request).await
        }
        .map_err(|e| unknown(e.to_string()))?;
        if result.unknown || result.operation_id.as_deref() != Some(&record.operation_id) {
            return Err(unknown("unconfirmed FSM effect receipt".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
