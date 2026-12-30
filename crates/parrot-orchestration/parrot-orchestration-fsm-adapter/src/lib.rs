//! FSM integration for orchestration and Decision applications.
//!
//! The adapter deliberately owns no FSM state machine implementation. It
//! accepts a backend supplied by `parrot-fsm-core` or a remote/actor backend
//! and only translates orchestration context, budgets and cancellation into a
//! versioned operation contract. Values cross the boundary as an explicit
//! tagged JSON projection. The projection is transport data and never becomes
//! the authoritative FSM datum.

use async_trait::async_trait;
use parrot_decision_core::{AsyncTemporalStateStore, DecisionError, TemporalState};
use parrot_orchestration_core::{NodeContext, NodeOutcome, NodeSpec, OrchestrationValue};
use parrot_orchestration_runtime::{
    CancellationHandle, DurableError, IdempotencyLease, IdempotencyStore, NodeError, NodeExecutor,
    RunResult,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_orchestration as tokio;

mod effects;
#[cfg(test)]
mod lease_tests;
#[cfg(test)]
mod receipt_tests;
#[cfg(test)]
mod scope_tests;
#[cfg(feature = "actor")]
mod temporal_machine;
#[cfg(feature = "actor")]
pub use temporal_machine::temporal_machine;
#[cfg(test)]
mod temporal_tests;
pub use effects::{
    recover_fsm_transition, stage_fsm_transition, FsmEffectIntent, FsmEffectPublisher,
    FsmTransitionReceipt,
};

/// Decision's one-shot probabilistic policy backend. It delegates all random
/// sampling and replay material to the same FSM backend used by stateful FSM
/// nodes, so Decision does not maintain a second probability engine.
pub struct FsmProbabilityBackend {
    backend: Arc<dyn FsmBackend>,
    machine_id: String,
    definition_version: String,
}

impl FsmProbabilityBackend {
    pub fn new(
        backend: Arc<dyn FsmBackend>,
        machine_id: impl Into<String>,
        definition_version: impl Into<String>,
    ) -> Self {
        Self {
            backend,
            machine_id: machine_id.into(),
            definition_version: definition_version.into(),
        }
    }
}

/// Async temporal-state bridge backed by a dedicated FSM instance per key.
/// The FSM owns the authoritative state and CAS, while
/// the bridge preserves the Decision `TemporalState` contract for callers that
/// need cooldowns, windows or counters in a remote worker.
#[derive(Clone)]
pub struct FsmTemporalStateBridge {
    backend: Arc<dyn FsmBackend>,
    machine_id: String,
    definition_version: String,
}

impl FsmTemporalStateBridge {
    pub fn new(
        backend: Arc<dyn FsmBackend>,
        machine_id: impl Into<String>,
        definition_version: impl Into<String>,
    ) -> Self {
        Self {
            backend,
            machine_id: machine_id.into(),
            definition_version: definition_version.into(),
        }
    }

    fn request(
        &self,
        operation: FsmOperation,
        key: &str,
        expected_sequence: Option<u64>,
        state: Option<&TemporalState>,
        context: &parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<FsmRequest, DecisionError> {
        context.validate()?;
        if key.trim().is_empty() || key.contains('\0') {
            return Err(DecisionError::Temporal(
                "temporal key must not be empty".into(),
            ));
        }
        let mut values = BTreeMap::from([(String::from("key"), OrchestrationValue::text(key))]);
        if let Some(expected_sequence) = expected_sequence {
            let expected_sequence = i64::try_from(expected_sequence).map_err(|_| {
                DecisionError::Temporal(
                    "FSM temporal expected_sequence exceeds signed integer range".into(),
                )
            })?;
            values.insert(
                "expected_sequence".into(),
                OrchestrationValue::Integer(expected_sequence),
            );
        }
        if let Some(state) = state {
            values.insert("state".into(), temporal_state_value(state)?);
        }
        let input = to_tagged_json(&OrchestrationValue::Map(values))
            .map_err(|error| DecisionError::Temporal(error.to_string()))?;
        let operation_name = match operation {
            FsmOperation::Evaluate => "temporal_load",
            FsmOperation::Transition => "temporal_compare_and_set",
            _ => "temporal",
        };
        let idempotency_key = if operation == FsmOperation::Evaluate {
            // A load is a new observation, even when the caller reuses a write context.
            format!("temporal-read:{}", uuid::Uuid::new_v4())
        } else {
            context.idempotency_key.clone().unwrap_or_else(|| {
                format!("temporal:{}:{}:{}", context.request_id, operation_name, key)
            })
        };
        Ok(FsmRequest {
            operation,
            machine_id: self.machine_id.clone(),
            definition_version: self.definition_version.clone(),
            instance_id: format!("temporal:{}:{}", context.tenant_id, key),
            input,
            tenant_id: context.tenant_id.clone(),
            trace_id: context.trace_id.clone(),
            span_id: context.span_id.clone(),
            deadline_unix_ms: context.deadline_unix_ms,
            budget: context.budget.clone(),
            idempotency_key,
            metadata: serde_json::json!({
                "command": operation_name,
                "key": key,
                "expected_sequence": expected_sequence,
                "replay_digest": context.replay_digest,
            }),
        })
    }

    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, DecisionError> {
        let operation_id = request.idempotency_key.clone();
        let deadline = request.deadline_unix_ms;
        let call = async {
            if request.operation == FsmOperation::Evaluate {
                self.backend.load_temporal(request).await
            } else {
                self.backend.execute(request).await
            }
        };
        let response = within_deadline(deadline, call)
            .await
            .ok_or_else(|| temporal_unknown(operation_id.clone()))?
            .map_err(|error| match error {
                FsmAdapterError::Cancelled => DecisionError::OutcomeUnknown {
                    reason: "FSM temporal operation was cancelled".into(),
                    retryable: false,
                    operation_id: Some(operation_id.clone()),
                },
                error => DecisionError::Temporal(error.to_string()),
            })?;
        if response.unknown
            || response
                .operation_id
                .as_ref()
                .is_some_and(|id| id != &operation_id)
        {
            return Err(temporal_unknown(operation_id));
        }
        Ok(response)
    }

    async fn load_with_context(
        &self,
        key: &str,
        context: &parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<Option<TemporalState>, DecisionError> {
        let response = self
            .execute(self.request(FsmOperation::Evaluate, key, None, None, context)?)
            .await?;
        let value = from_tagged_json(&response.output)
            .map_err(|error| DecisionError::Temporal(error.to_string()))?;
        if matches!(value, OrchestrationValue::Null) {
            return Ok(None);
        }
        parse_temporal_state(value).map(Some)
    }

    async fn compare_and_set_with_context(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
        context: &parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<bool, DecisionError> {
        let request = self.request(
            FsmOperation::Transition,
            key,
            Some(expected_sequence),
            Some(&state),
            context,
        )?;
        if expected_sequence.checked_add(1) != Some(state.sequence) {
            return Ok(false);
        }
        let operation_id = request.idempotency_key.clone();
        let response = self.execute(request).await?;
        temporal_accepted(&response.output).ok_or_else(|| temporal_unknown(operation_id))
    }

    /// Look up a previously submitted CAS without submitting another transition.
    /// Supply the original key, proposed state, context and operation identity.
    /// An expired dispatch deadline does not preclude reading an existing receipt.
    pub async fn reconcile_compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: &TemporalState,
        context: &parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<bool, DecisionError> {
        let request = self.request(
            FsmOperation::Transition,
            key,
            Some(expected_sequence),
            Some(state),
            context,
        )?;
        if expected_sequence.checked_add(1) != Some(state.sequence) {
            return Err(DecisionError::Temporal(
                "invalid temporal CAS revision".into(),
            ));
        }
        match self.backend.reconcile(&request).await {
            Ok(Some(reply)) if reply.confirms(&request) => temporal_accepted(&reply.output)
                .ok_or_else(|| temporal_unknown(request.idempotency_key)),
            Err(FsmAdapterError::Configuration(message)) => Err(DecisionError::Temporal(message)),
            _ => Err(temporal_unknown(request.idempotency_key)),
        }
    }

    pub async fn load(
        &self,
        key: &str,
        context: &parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<Option<TemporalState>, DecisionError> {
        self.load_with_context(key, context).await
    }

    pub async fn compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
        context: &parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<bool, DecisionError> {
        self.compare_and_set_with_context(key, expected_sequence, state, context)
            .await
    }
}

#[async_trait]
impl AsyncTemporalStateStore for FsmTemporalStateBridge {
    async fn load(&self, key: &str) -> Result<Option<TemporalState>, DecisionError> {
        let context = parrot_decision_core::ProbabilityRequestContext::for_policy(
            &self.machine_id,
            &self.definition_version,
            None,
            1,
        );
        self.load_with_context(key, &context).await
    }

    async fn compare_and_set(
        &self,
        key: &str,
        expected_sequence: u64,
        state: TemporalState,
    ) -> Result<bool, DecisionError> {
        let mut context = parrot_decision_core::ProbabilityRequestContext::for_policy(
            &self.machine_id,
            &self.definition_version,
            None,
            1,
        );
        // Trait calls have no retry identity. Two identical CAS attempts must
        // contend at the target instead of replaying the same success.
        context.idempotency_key = Some(format!("temporal-cas:{}", uuid::Uuid::new_v4()));
        self.compare_and_set_with_context(key, expected_sequence, state, &context)
            .await
    }
}

fn temporal_unknown(operation_id: String) -> DecisionError {
    DecisionError::OutcomeUnknown {
        reason: "FSM temporal operation has no confirmed receipt".into(),
        retryable: false,
        operation_id: Some(operation_id),
    }
}

fn temporal_accepted(output: &Value) -> Option<bool> {
    match from_tagged_json(output).ok()? {
        OrchestrationValue::Bool(accepted) => Some(accepted),
        OrchestrationValue::Map(values) => match values.get("accepted") {
            Some(OrchestrationValue::Bool(accepted)) => Some(*accepted),
            _ => None,
        },
        _ => None,
    }
}

fn temporal_state_value(state: &TemporalState) -> Result<OrchestrationValue, DecisionError> {
    let integer = |name: &str, value: u64| {
        i64::try_from(value)
            .map(OrchestrationValue::Integer)
            .map_err(|_| {
                DecisionError::Temporal(format!(
                    "FSM temporal state field {name} exceeds signed integer range"
                ))
            })
    };
    Ok(OrchestrationValue::Map(BTreeMap::from([
        ("sequence".into(), integer("sequence", state.sequence)?),
        ("count".into(), integer("count", state.count)?),
        (
            "last_event_at".into(),
            state
                .last_event_at
                .map_or(Ok(OrchestrationValue::Null), |value| {
                    integer("last_event_at", value)
                })?,
        ),
    ])))
}

fn parse_temporal_state(value: OrchestrationValue) -> Result<TemporalState, DecisionError> {
    let OrchestrationValue::Map(values) = value else {
        return Err(DecisionError::Temporal(
            "FSM temporal state must be a map".into(),
        ));
    };
    let integer = |name: &str| -> Result<u64, DecisionError> {
        match values.get(name) {
            Some(OrchestrationValue::Integer(value)) if *value >= 0 => Ok(*value as u64),
            _ => Err(DecisionError::Temporal(format!(
                "FSM temporal state field {name} must be a non-negative integer"
            ))),
        }
    };
    let last_event_at = match values.get("last_event_at") {
        Some(OrchestrationValue::Null) | None => None,
        Some(OrchestrationValue::Integer(value)) if *value >= 0 => Some(*value as u64),
        _ => {
            return Err(DecisionError::Temporal(
                "FSM temporal state last_event_at must be null or a non-negative integer".into(),
            ))
        }
    };
    Ok(TemporalState {
        sequence: integer("sequence")?,
        count: integer("count")?,
        last_event_at,
    })
}

#[async_trait]
impl parrot_decision_core::DecisionProbabilityBackend for FsmProbabilityBackend {
    async fn evaluate_probability(
        &self,
        request: parrot_decision_core::ProbabilityRequest,
    ) -> Result<parrot_decision_core::ProbabilityResult, parrot_decision_core::DecisionError> {
        let context = parrot_decision_core::ProbabilityRequestContext::for_policy(
            &request.policy_id,
            &request.policy_version,
            request.seed,
            request.max_samples,
        );
        self.evaluate_with_context(request, context, ProbabilityCall::Execute)
            .await
    }

    async fn evaluate_probability_with_context(
        &self,
        request: parrot_decision_core::ProbabilityRequest,
        context: parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<parrot_decision_core::ProbabilityResult, parrot_decision_core::DecisionError> {
        self.evaluate_with_context(request, context, ProbabilityCall::Execute)
            .await
    }

    async fn reconcile_probability_with_context(
        &self,
        request: parrot_decision_core::ProbabilityRequest,
        context: parrot_decision_core::ProbabilityRequestContext,
    ) -> Result<parrot_decision_core::ProbabilityResult, DecisionError> {
        self.evaluate_with_context(request, context, ProbabilityCall::Reconcile)
            .await
    }
}

enum ProbabilityCall {
    Execute,
    Reconcile,
}

impl FsmProbabilityBackend {
    async fn evaluate_with_context(
        &self,
        request: parrot_decision_core::ProbabilityRequest,
        context: parrot_decision_core::ProbabilityRequestContext,
        call: ProbabilityCall,
    ) -> Result<parrot_decision_core::ProbabilityResult, parrot_decision_core::DecisionError> {
        if request.max_samples == 0 {
            return Err(parrot_decision_core::DecisionError::Probability(
                "FSM probability sample budget must be greater than zero".into(),
            ));
        }
        let operation_id = context.idempotency_key.clone().unwrap_or_else(|| {
            format!(
                "{}:{}:{:?}",
                request.policy_id, request.policy_version, request.seed
            )
        });
        if context
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= now_unix_ms())
        {
            return Err(parrot_decision_core::DecisionError::OutcomeUnknown {
                reason: "FSM probability parent deadline expired before backend admission".into(),
                retryable: false,
                operation_id: Some(operation_id),
            });
        }
        let mut budget = context.budget;
        let sample_budget = request.max_samples;
        let remaining_steps = budget.steps_remaining();
        if remaining_steps == 0 {
            return Err(parrot_decision_core::DecisionError::Probability(
                "FSM probability budget exhausted".into(),
            ));
        }
        let admitted_samples = remaining_steps.min(sample_budget);
        budget.max_steps = budget.consumed_steps.saturating_add(admitted_samples);
        let operation = FsmRequest {
            operation: FsmOperation::Distribution,
            machine_id: self.machine_id.clone(),
            definition_version: self.definition_version.clone(),
            instance_id: if context.request_id.is_empty() {
                format!("decision:{}", request.policy_id)
            } else {
                context.request_id.clone()
            },
            input: to_tagged_json(&request.input).map_err(|error| {
                parrot_decision_core::DecisionError::Probability(error.to_string())
            })?,
            tenant_id: context.tenant_id,
            trace_id: context.trace_id,
            span_id: context.span_id,
            deadline_unix_ms: context.deadline_unix_ms,
            budget,
            idempotency_key: operation_id.clone(),
            metadata: serde_json::json!({
                "policy_id": request.policy_id,
                "policy_version": request.policy_version,
                "seed": request.seed,
                "max_samples": request.max_samples,
                "request_id": context.request_id,
                "replay_digest": context.replay_digest.clone().unwrap_or_else(|| format!("{}:{}", request.policy_id, request.policy_version)),
            }),
        };
        let expired = || DecisionError::OutcomeUnknown {
            reason: "FSM probability deadline expired".into(),
            retryable: true,
            operation_id: Some(operation_id.clone()),
        };
        let response = match call {
            ProbabilityCall::Execute => {
                within_deadline(operation.deadline_unix_ms, self.backend.execute(operation))
                    .await
                    .ok_or_else(expired)?
            }
            ProbabilityCall::Reconcile => match within_deadline(
                operation.deadline_unix_ms,
                self.backend.reconcile(&operation),
            )
            .await
            .ok_or_else(expired)?
            {
                Ok(Some(receipt)) if receipt.confirms(&operation) => Ok(receipt),
                Err(error @ FsmAdapterError::Configuration(_)) => Err(error),
                _ => {
                    return Err(DecisionError::OutcomeUnknown {
                        reason: "no matching FSM probability receipt".into(),
                        retryable: true,
                        operation_id: Some(operation_id),
                    })
                }
            },
        }
        .map_err(|error| DecisionError::Probability(error.to_string()))?;
        if response.unknown {
            return Err(parrot_decision_core::DecisionError::OutcomeUnknown {
                reason: "FSM probability operation accepted but completion is unknown".into(),
                retryable: true,
                operation_id: response.operation_id.or(Some(operation_id)),
            });
        }
        let replay_digest = response.replay_digest.unwrap_or_else(|| {
            context
                .replay_digest
                .clone()
                .unwrap_or_else(|| format!("{}:{}", request.policy_id, request.policy_version))
        });
        let result = parrot_decision_core::ProbabilityResult {
            output: from_tagged_json(&response.output).map_err(|error| {
                parrot_decision_core::DecisionError::Probability(error.to_string())
            })?,
            seed: response.seed.or(request.seed),
            samples: response.samples.unwrap_or(admitted_samples),
            replay_digest,
        };
        result.validate_for(&request)?;
        if result.samples > admitted_samples {
            return Err(parrot_decision_core::DecisionError::Probability(
                "probability response exceeds the outer orchestration budget".into(),
            ));
        }
        Ok(result)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsmOperation {
    Transition,
    Evaluate,
    Distribution,
    Belief,
    Simulate,
    Replay,
    Actor,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FsmRequest {
    pub operation: FsmOperation,
    pub machine_id: String,
    pub definition_version: String,
    pub instance_id: String,
    pub input: Value,
    pub tenant_id: String,
    pub trace_id: String,
    pub span_id: String,
    pub deadline_unix_ms: Option<u64>,
    pub budget: parrot_orchestration_core::BudgetSnapshot,
    pub idempotency_key: String,
    pub metadata: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FsmResponse {
    pub output: Value,
    #[serde(default)]
    pub operation_id: Option<String>,
    #[serde(default)]
    pub unknown: bool,
    /// Optional backend accounting. Older backends may omit these fields and
    /// the adapter will use the admitted request values for compatibility.
    #[serde(default)]
    pub seed: Option<u64>,
    #[serde(default)]
    pub samples: Option<u32>,
    /// Canonical digest of the FSM definition/snapshot/RNG record when the
    /// backend has one. Decision falls back to its request replay identity
    /// only when this field is absent.
    #[serde(default)]
    pub replay_digest: Option<String>,
}

/// Adds durable idempotency admission to any FSM backend. Successful
/// responses are stored behind a fenced lease and replayed after a process
/// restart. An accepted backend response marked `unknown` keeps its lease so
/// a retry cannot silently duplicate an external FSM effect before recovery.
/// Stores must support fenced renewal even without periodic heartbeats. The
/// target still needs idempotency: ownership can change after the last check.
/// If a backend provides an operation ID, it must echo the request's
/// idempotency key. Only a synchronous success may omit that ID, and such
/// receipts are never proof for a remote ledger lookup.
pub struct DurableFsmBackend {
    inner: Arc<dyn FsmBackend>,
    idempotency: Arc<dyn IdempotencyStore>,
    key_prefix: String,
    effect_keys: bool,
    lease_ttl_ms: Option<u64>,
}

impl DurableFsmBackend {
    pub fn new(
        inner: Arc<dyn FsmBackend>,
        idempotency: Arc<dyn IdempotencyStore>,
        namespace: impl Into<String>,
    ) -> Self {
        Self {
            inner,
            idempotency,
            key_prefix: namespace.into(),
            effect_keys: false,
            lease_ttl_ms: None,
        }
    }

    /// Enables periodic renewal for long FSM operations. The first renewal
    /// applies this TTL before the callback. Heartbeats follow the actual
    /// remaining lifetime, with another check before terminal commit.
    pub fn with_lease_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.lease_ttl_ms = Some(ttl_ms.max(2));
        self
    }

    fn live_claim(lease: &IdempotencyLease, key: &str) -> bool {
        lease.key == key && !lease.token.trim().is_empty() && lease.expires_unix_ms > now_unix_ms()
    }

    // A renewal request may ask for a longer lifetime than it currently
    // owns. Its reply must arrive before the *old* grant runs out.
    fn store_deadline(&self, lease: &IdempotencyLease) -> u64 {
        self.lease_ttl_ms.map_or(lease.expires_unix_ms, |ttl| {
            lease.expires_unix_ms.min(now_unix_ms().saturating_add(ttl))
        })
    }

    async fn write_claim(&self, lease: &IdempotencyLease, value: RunResult) -> bool {
        matches!(
            within_deadline(
                Some(self.store_deadline(lease)),
                self.idempotency.put_lease(lease, value)
            )
            .await,
            Some(Ok(()))
        )
    }

    async fn release_claim(&self, lease: &IdempotencyLease) {
        let _ = within_deadline(
            Some(self.store_deadline(lease)),
            self.idempotency.release_lease(lease),
        )
        .await;
    }

    async fn confirm_lease(&self, lease: &mut IdempotencyLease) -> Result<(), DurableError> {
        let remaining = lease.expires_unix_ms.saturating_sub(now_unix_ms());
        if remaining == 0 {
            return Err(DurableError::Fenced);
        }
        let ttl = self.lease_ttl_ms.unwrap_or(remaining);
        let confirmed = within_deadline(
            Some(self.store_deadline(lease)),
            self.idempotency.renew_lease(lease, ttl),
        )
        .await
        .ok_or(DurableError::Fenced)??;
        if confirmed.token != lease.token || !Self::live_claim(&confirmed, &lease.key) {
            return Err(DurableError::Fenced);
        }
        *lease = confirmed;
        Ok(())
    }

    // The result claim can be superseded while recording intent or even
    // before the store delivers its reply. Recheck before polling the backend.
    // Keep heartbeats in this future so dropping it also stops renewal.
    async fn with_renewal<T>(
        &self,
        lease: &mut IdempotencyLease,
        dispatch_deadline: Option<u64>,
        call: impl std::future::Future<Output = T>,
    ) -> Result<T, DurableError> {
        self.confirm_lease(lease).await?;
        if dispatch_deadline.is_some_and(|deadline| deadline <= now_unix_ms()) {
            return Err(DurableError::Fenced);
        }
        let Some(ttl) = self.lease_ttl_ms else {
            return within_deadline(Some(lease.expires_unix_ms), call)
                .await
                .ok_or(DurableError::Fenced);
        };
        tokio::pin!(call);
        loop {
            let remaining = lease.expires_unix_ms.saturating_sub(now_unix_ms());
            if remaining == 0 {
                return Err(DurableError::Fenced);
            }
            let delay = (remaining.min(ttl) / 2).max(1);
            tokio::select! {
                biased;
                _ = tokio::time::sleep(Duration::from_millis(delay)) => {
                    self.confirm_lease(lease).await?;
                }
                result = &mut call => {
                    return (now_unix_ms() < lease.expires_unix_ms).then_some(result).ok_or(DurableError::Fenced);
                }
            }
        }
    }

    async fn persist_terminal(
        &self,
        request: &FsmRequest,
        lease: &mut IdempotencyLease,
        response: FsmResponse,
        dispatch_deadline: Option<u64>,
    ) -> Result<FsmResponse, FsmAdapterError> {
        if !response.valid_terminal(request) {
            return Ok(Self::unknown(request, "unconfirmed FSM receipt"));
        }
        let result = Self::encode_response(&response)?;
        if self.lease_ttl_ms.is_some() && self.confirm_lease(lease).await.is_err() {
            return Ok(Self::unknown(
                request,
                "FSM completion lease could not be confirmed",
            ));
        }
        if dispatch_deadline.is_some_and(|end| end <= now_unix_ms()) {
            return Ok(Self::unknown(request, "FSM deadline elapsed before commit"));
        }
        if self.write_claim(lease, result).await {
            Ok(response)
        } else {
            Ok(Self::unknown(
                request,
                "FSM terminal write could not be confirmed",
            ))
        }
    }

    fn key(&self, request: &FsmRequest) -> String {
        if self.effect_keys {
            use sha2::{Digest, Sha256};
            // The effect operation id already binds the tenant, machine and
            // transition. Bound file-backed keys without changing legacy keys.
            return format!(
                "fsm-result:v1:{:x}",
                Sha256::digest(request.idempotency_key.as_bytes())
            );
        }
        format!(
            "{}:{}:{}:{}:{:?}:{}:{}",
            self.key_prefix,
            request.tenant_id,
            request.machine_id,
            request.definition_version,
            request.operation,
            request.instance_id,
            request.idempotency_key
        )
    }

    fn intent_key(result_key: &str) -> String {
        use sha2::{Digest, Sha256};
        format!("fsm-intent:v1:{:x}", Sha256::digest(result_key.as_bytes()))
    }

    // The original format has six separators. An extra colon makes the
    // field boundaries ambiguous. Existing intents must remain authoritative:
    // changing the result key unconditionally can repeat an accepted effect.
    async fn ledger_key(
        &self,
        request: &FsmRequest,
        initialize: bool,
    ) -> Result<Option<String>, FsmAdapterError> {
        use sha2::{Digest, Sha256};
        let old = self.key(request);
        if self.effect_keys || old.matches(':').count() == 6 {
            return Ok(Some(old));
        }
        let guard = Self::intent_key(&old);
        let marker = RunResult {
            run_id: guard.clone(),
            output: OrchestrationValue::text("fsm-scope:v2"),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            steps: 0,
            events: Vec::new(),
        };
        let storage_error = |error: DurableError| FsmAdapterError::Backend(error.to_string());
        match self.idempotency.get(&guard).await.map_err(storage_error)? {
            Some(existing) if existing != marker => return Ok(Some(old)),
            Some(_) => {}
            None => {
                // Reserve the v1 intent slot using the same fencing protocol as
                // an old worker. Read-only recovery never initializes a route.
                if !initialize
                    || self
                        .idempotency
                        .get(&old)
                        .await
                        .map_err(storage_error)?
                        .is_some()
                {
                    return Ok(Some(old));
                }
                let Some(lease) = self
                    .idempotency
                    .claim_lease(&guard)
                    .await
                    .map_err(storage_error)?
                else {
                    return Ok(None);
                };
                if !Self::live_claim(&lease, &guard) || !self.write_claim(&lease, marker).await {
                    return Ok(None);
                }
            }
        }
        let identity = serde_json::to_vec(&(
            &self.key_prefix,
            &request.tenant_id,
            &request.machine_id,
            &request.definition_version,
            &request.operation,
            &request.instance_id,
            &request.idempotency_key,
        ))
        .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?;
        Ok(Some(format!(
            "fsm-result:v2:{:x}",
            Sha256::digest(identity)
        )))
    }

    fn encode_response(response: &FsmResponse) -> Result<RunResult, FsmAdapterError> {
        let bytes = serde_json::to_vec(response)
            .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?;
        Ok(RunResult {
            run_id: response.ledger_run_id().to_owned(),
            output: OrchestrationValue::Bytes(bytes),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            steps: 1,
            events: Vec::new(),
        })
    }

    // The result lease alone does not distinguish a crashed worker from an
    // operation that was never dispatched. Keep an immutable admission record
    // for the lifetime of the result, including after lease expiration.
    fn admission(
        &self,
        request: &FsmRequest,
        key: &str,
    ) -> Result<(String, RunResult), FsmAdapterError> {
        use sha2::{Digest, Sha256};
        let intent_key = Self::intent_key(key);
        let bytes = serde_json::to_vec(&(
            &self.key_prefix,
            &request.tenant_id,
            &request.machine_id,
            &request.definition_version,
            &request.operation,
            &request.instance_id,
            &request.idempotency_key,
            &request.input,
            &request.metadata,
        ))
        .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?;
        let intent = RunResult {
            run_id: intent_key.clone(),
            output: OrchestrationValue::Bytes(Sha256::digest(bytes).to_vec()),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            steps: 0,
            events: Vec::new(),
        };
        Ok((intent_key, intent))
    }

    async fn admitted(&self, request: &FsmRequest, key: &str) -> Result<bool, FsmAdapterError> {
        let (key, expected) = self.admission(request, key)?;
        match self
            .idempotency
            .get(&key)
            .await
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
        {
            None => Ok(false),
            Some(actual) if actual == expected => Ok(true),
            Some(_) => Err(FsmAdapterError::Configuration(
                "FSM idempotency key reused for a different request".into(),
            )),
        }
    }

    async fn replay(
        &self,
        request: &FsmRequest,
        key: &str,
        result: RunResult,
    ) -> Result<FsmResponse, FsmAdapterError> {
        if !self.admitted(request, key).await? {
            return Ok(Self::unknown(
                request,
                "legacy result without a request digest requires reconciliation",
            ));
        }
        // Never redispatch or overwrite an existing but unverifiable receipt.
        Ok(Self::decode_response(result)
            .filter(|response| response.valid_terminal(request))
            .unwrap_or_else(|| Self::unknown(request, "invalid stored FSM receipt")))
    }

    async fn record_dispatch(
        &self,
        request: &FsmRequest,
        result_key: &str,
    ) -> Result<bool, FsmAdapterError> {
        let (key, intent) = self.admission(request, result_key)?;
        let Some(lease) = self
            .idempotency
            .claim_lease(&key)
            .await
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
        else {
            self.admitted(request, result_key).await?;
            return Ok(false);
        };
        if !Self::live_claim(&lease, &key) {
            return Err(FsmAdapterError::Configuration(
                "FSM dispatch requires fenced idempotency leases".into(),
            ));
        }
        Ok(self.write_claim(&lease, intent).await)
    }

    fn decode_response(result: RunResult) -> Option<FsmResponse> {
        let OrchestrationValue::Bytes(bytes) = result.output else {
            return None;
        };
        let response: FsmResponse = serde_json::from_slice(&bytes).ok()?;
        (result.run_id == response.ledger_run_id()).then_some(response)
    }

    fn unknown(request: &FsmRequest, reason: impl Into<String>) -> FsmResponse {
        let _ = reason.into();
        FsmResponse {
            output: serde_json::json!({"$type":"null"}),
            operation_id: Some(request.idempotency_key.clone()),
            unknown: true,
            seed: None,
            samples: None,
            replay_digest: None,
        }
    }

    /// Reads a completed operation without claiming a lease or contacting
    /// the engine. A remote status endpoint must authorize the tenant before
    /// invoking this method. An absent result is not evidence of non-delivery.
    pub async fn lookup_terminal(
        &self,
        request: &FsmRequest,
    ) -> Result<Option<FsmResponse>, FsmAdapterError> {
        if request.idempotency_key.trim().is_empty() {
            return Err(FsmAdapterError::Configuration(
                "durable FSM backend requires a non-empty idempotency key".into(),
            ));
        }
        let Some(key) = self.ledger_key(request, false).await? else {
            return Ok(None);
        };
        let Some(result) = self
            .idempotency
            .get(&key)
            .await
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
        else {
            return Ok(None);
        };
        let response = self.replay(request, &key, result).await?;
        Ok(response.confirms(request).then_some(response))
    }

    /// Reconciles an operation whose original worker reported `unknown`.
    ///
    /// The backend is allowed to claim the operation only after the previous
    /// fencing lease has expired. A backend that can query its operation ledger
    /// implements [`FsmBackend::reconcile`]. If it cannot prove a terminal
    /// result, this method preserves the Unknown outcome and leaves the lease
    /// available for the next recovery pass.
    pub async fn reconcile(&self, request: &FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        if request.idempotency_key.trim().is_empty() {
            return Err(FsmAdapterError::Configuration(
                "durable FSM backend requires a non-empty idempotency key".into(),
            ));
        }
        let Some(key) = self.ledger_key(request, false).await? else {
            return Ok(Self::unknown(request, "FSM ledger migration in progress"));
        };
        if let Some(result) = self
            .idempotency
            .get(&key)
            .await
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
        {
            return self.replay(request, &key, result).await;
        }
        if !self.admitted(request, &key).await? {
            return Ok(Self::unknown(
                request,
                "no confirmed FSM dispatch to reconcile",
            ));
        }
        let Some(mut lease) = self
            .idempotency
            .claim_lease(&key)
            .await
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
        else {
            return Ok(Self::unknown(
                request,
                "the original FSM worker still owns the operation lease",
            ));
        };
        if !Self::live_claim(&lease, &key) {
            return Ok(Self::unknown(request, "invalid FSM recovery claim"));
        }
        // An expired dispatch deadline must not prevent read-only recovery.
        let result = self
            .with_renewal(&mut lease, None, self.inner.reconcile(request))
            .await;
        match result {
            Ok(Ok(Some(response))) if response.confirms(request) => {
                self.persist_terminal(request, &mut lease, response, None)
                    .await
            }
            Err(_) => Ok(Self::unknown(request, "FSM reconciliation lost its lease")),
            Ok(other) => {
                // Reconciliation only reads the ledger. An inconclusive lookup
                // can safely release its own lease for the next pass.
                self.release_claim(&lease).await;
                other?;
                Ok(Self::unknown(request, "no matching terminal FSM result"))
            }
        }
    }
}

impl FsmResponse {
    fn ledger_run_id(&self) -> &str {
        self.operation_id.as_deref().unwrap_or("fsm-operation")
    }

    // Legacy synchronous engines can omit accounting. Explicit fields must
    // agree before caching, otherwise a bad response poisons every replay.
    fn valid_terminal(&self, request: &FsmRequest) -> bool {
        if self.unknown
            || self
                .operation_id
                .as_ref()
                .is_some_and(|id| id != &request.idempotency_key)
        {
            return false;
        }
        if request.operation == FsmOperation::Transition
            && request.metadata["command"] == "temporal_compare_and_set"
        {
            return temporal_accepted(&self.output).is_some();
        }
        if request.operation != FsmOperation::Distribution
            || request.metadata.get("policy_id").is_none()
        {
            return true;
        }
        self.seed
            .is_none_or(|seed| Some(seed) == request.metadata["seed"].as_u64())
            && self
                .samples
                .is_none_or(|n| n > 0 && n <= request.budget.steps_remaining())
            && self
                .replay_digest
                .as_ref()
                .is_none_or(|id| !id.trim().is_empty())
            && from_tagged_json(&self.output).is_ok()
    }

    fn confirms(&self, request: &FsmRequest) -> bool {
        self.operation_id.is_some() && self.valid_terminal(request)
    }
}

#[async_trait]
impl FsmBackend for DurableFsmBackend {
    async fn load_temporal(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        if request.operation != FsmOperation::Evaluate
            || request.metadata["command"] != "temporal_load"
        {
            return Err(FsmAdapterError::Configuration(
                "expected a temporal load".into(),
            ));
        }
        self.inner.load_temporal(request).await
    }

    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        // Completed receipts remain readable after the original dispatch deadline.
        // Never turn an expired read into a new admission.
        let deadline = request.deadline_unix_ms.filter(|end| *end > now_unix_ms());
        within_deadline(deadline, self.dispatch(&request))
            .await
            .unwrap_or_else(|| Ok(Self::unknown(&request, "FSM dispatch deadline elapsed")))
    }

    async fn reconcile(
        &self,
        request: &FsmRequest,
    ) -> Result<Option<FsmResponse>, FsmAdapterError> {
        DurableFsmBackend::reconcile(self, request).await.map(Some)
    }
}

impl DurableFsmBackend {
    async fn dispatch(&self, request: &FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        if request.idempotency_key.trim().is_empty() {
            return Err(FsmAdapterError::Configuration(
                "durable FSM backend requires a non-empty idempotency key".into(),
            ));
        }
        let initialize = request.deadline_unix_ms.is_none_or(|d| d > now_unix_ms());
        let Some(key) = self.ledger_key(request, initialize).await? else {
            return Ok(Self::unknown(request, "FSM ledger migration in progress"));
        };
        if let Some(result) = self
            .idempotency
            .get(&key)
            .await
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
        {
            return self.replay(request, &key, result).await;
        }
        if request.deadline_unix_ms.is_some_and(|d| d <= now_unix_ms()) {
            return Ok(Self::unknown(request, "FSM dispatch deadline elapsed"));
        }
        let Some(mut lease) = self
            .idempotency
            .claim_lease(&key)
            .await
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
        else {
            if let Some(result) = self
                .idempotency
                .get(&key)
                .await
                .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
            {
                return self.replay(request, &key, result).await;
            }
            return Ok(Self::unknown(
                request,
                "another worker currently owns the FSM operation lease",
            ));
        };
        if !Self::live_claim(&lease, &key) {
            return Ok(Self::unknown(request, "invalid FSM dispatch claim"));
        }
        if request.deadline_unix_ms.is_some_and(|d| d <= now_unix_ms()) {
            return Ok(Self::unknown(request, "FSM dispatch deadline elapsed"));
        }
        match within_deadline(
            Some(self.store_deadline(&lease)),
            self.record_dispatch(request, &key),
        )
        .await
        {
            Some(Ok(true)) => {}
            None => {
                return Ok(Self::unknown(
                    request,
                    "FSM dispatch intent could not be confirmed",
                ))
            }
            Some(other) => {
                self.release_claim(&lease).await;
                other?;
                return Ok(Self::unknown(
                    request,
                    "FSM dispatch may already have occurred; reconcile before retry",
                ));
            }
        }
        match self
            .with_renewal(
                &mut lease,
                request.deadline_unix_ms,
                self.inner.execute(request.clone()),
            )
            .await
        {
            _ if request.deadline_unix_ms.is_some_and(|d| d <= now_unix_ms()) => {
                Ok(Self::unknown(request, "FSM dispatch deadline elapsed"))
            }
            Err(_) => Ok(Self::unknown(request, "FSM execution lost its lease")),
            Ok(Err(error)) => {
                self.release_claim(&lease).await;
                Err(error)
            }
            Ok(Ok(response)) => {
                self.persist_terminal(request, &mut lease, response, request.deadline_unix_ms)
                    .await
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FsmAdapterError {
    #[error("invalid FSM configuration: {0}")]
    Configuration(String),
    #[error("FSM backend failed: {0}")]
    Backend(String),
    #[error("FSM response conversion failed: {0}")]
    Conversion(String),
    #[error("FSM operation was cancelled")]
    Cancelled,
}

/// Backend boundary shared by pure in-memory FSMs, actor engines and remote
/// federation clients. Implementations must make operation admission and
/// idempotency explicit and return `unknown=true` when acceptance is known but
/// completion is not.
#[async_trait]
pub trait FsmBackend: Send + Sync {
    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError>;

    /// Read the current temporal snapshot without recording a side-effect
    /// intent. Implementations must not mutate state for temporal_load.
    async fn load_temporal(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        self.execute(request).await
    }

    /// Returns a terminal response from an operation ledger, if one is
    /// available. Echo the original idempotency key as the operation ID.
    /// Implementations must not execute a new side effect here.
    /// The default keeps existing backends source compatible and leaves the
    /// operation Unknown for a later recovery pass.
    async fn reconcile(
        &self,
        _request: &FsmRequest,
    ) -> Result<Option<FsmResponse>, FsmAdapterError> {
        Ok(None)
    }
}

/// A closure-backed backend is useful for embedding a typed
/// `StateMachineEngine` without forcing its generic state/context types into
/// the orchestration API. Production hosts should use a backend that records
/// definition digest, seed and replay data before invoking the engine.
pub struct FnFsmBackend<F> {
    function: F,
}

impl<F> FnFsmBackend<F> {
    pub fn new(function: F) -> Self {
        Self { function }
    }
}

#[async_trait]
impl<F, Fut> FsmBackend for FnFsmBackend<F>
where
    F: Fn(FsmRequest) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<FsmResponse, FsmAdapterError>> + Send,
{
    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        (self.function)(request).await
    }
}

/// Wraps the repository's canonical actor registry backend without changing
/// its JSON wire implementation. The feature is optional so a lightweight
/// Decision binary can use only `parrot-fsm-core` and a local backend.
#[cfg(feature = "actor")]
pub struct DynEngineBackend {
    engine: Arc<dyn parrot_fsm_actor::DynFsmEngine>,
}

#[cfg(feature = "actor")]
impl DynEngineBackend {
    pub fn new(engine: Arc<dyn parrot_fsm_actor::DynFsmEngine>) -> Self {
        Self { engine }
    }

    fn distribution(&self, request: &FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        use sha2::{Digest, Sha256};
        let (args, budget) = distribution_args(request)?;
        let required = |name: &str| {
            args.get(name)
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| FsmAdapterError::Conversion(format!("missing distribution {name}")))
        };
        let state = required("state")?;
        let event = required("event")?;
        let map = |key: &str| {
            args.get(key)
                .map(|v| {
                    serde_json::from_value(v.clone()).map_err(|e| {
                        FsmAdapterError::Conversion(format!("invalid distribution {key}: {e}"))
                    })
                })
                .transpose()
                .map(|m| m.unwrap_or_default())
        };
        let result = self
            .engine
            .step_distribution_json(state, event, map("context")?, map("input")?, budget)
            .map_err(|error| FsmAdapterError::Backend(error.to_string()))?;
        let samples = validate_distribution(&result, state, event, budget.max_joint_states)?;
        let bytes = serde_json::to_vec(&(
            &request.tenant_id,
            &request.machine_id,
            &request.definition_version,
            &request.metadata,
            &args,
            budget,
            &result,
        ))
        .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?;
        Ok(FsmResponse {
            output: plain_json_to_tagged(result)?,
            operation_id: Some(request.idempotency_key.clone()),
            unknown: false,
            seed: request.metadata.get("seed").and_then(Value::as_u64),
            samples: Some(samples),
            replay_digest: Some(format!("fsm-distribution:v1:{:x}", Sha256::digest(bytes))),
        })
    }
}

#[cfg(feature = "actor")]
fn distribution_args(
    request: &FsmRequest,
) -> Result<(Map<String, Value>, parrot_fsm_core::ExactInferenceBudget), FsmAdapterError> {
    // Decision supplies a single tagged Map. FsmNode supplies a plain
    // operation envelope whose input, budget and context are tagged separately.
    let mut args = if request.input.get("$type").is_some() {
        match to_plain_json(&from_tagged_json(&request.input)?)? {
            Value::Object(args) => args,
            _ => {
                return Err(FsmAdapterError::Conversion(
                    "distribution needs a map".into(),
                ))
            }
        }
    } else {
        let mut args =
            request.input.as_object().cloned().ok_or_else(|| {
                FsmAdapterError::Conversion("distribution needs an object".into())
            })?;
        for key in ["input", "context", "budget"] {
            if let Some(v) = args.get_mut(key) {
                if v.get("$type").is_some() {
                    *v = to_plain_json(&from_tagged_json(v)?)?;
                }
            }
        }
        args
    };
    if args.contains_key("inference_budget") && args.contains_key("budget") {
        return Err(FsmAdapterError::Conversion(
            "ambiguous distribution budget".into(),
        ));
    }
    let mut budget = parrot_fsm_core::ExactInferenceBudget::default();
    if let Some(value) = args
        .remove("inference_budget")
        .or_else(|| args.remove("budget"))
    {
        let overrides = value
            .as_object()
            .ok_or_else(|| FsmAdapterError::Conversion("invalid inference budget".into()))?;
        let mut defaults = serde_json::json!(budget);
        for (key, v) in overrides {
            if defaults.get(key).is_none() {
                return Err(FsmAdapterError::Conversion(format!(
                    "unknown inference budget field {key}"
                )));
            }
            defaults[key] = v.clone();
        }
        budget = serde_json::from_value(defaults)
            .map_err(|e| FsmAdapterError::Conversion(e.to_string()))?;
    }
    budget.max_joint_states = budget
        .max_joint_states
        .min(request.budget.steps_remaining() as usize);
    if budget.max_joint_states == 0
        || budget.max_rv_support == 0
        || (budget.expand_auto_steps && budget.max_auto_iterations == 0)
    {
        return Err(FsmAdapterError::Configuration(
            "exhausted distribution budget".into(),
        ));
    }
    Ok((args, budget))
}

#[cfg(feature = "actor")]
fn validate_distribution(
    value: &Value,
    state: &str,
    event: &str,
    max: usize,
) -> Result<u32, FsmAdapterError> {
    let invalid = || FsmAdapterError::Conversion("invalid or mismatched FSM distribution".into());
    let samples = value["joint_states_evaluated"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .filter(|v| *v > 0 && *v as usize <= max)
        .ok_or_else(invalid)?;
    let exact = value["exact"].as_bool().ok_or_else(invalid)?;
    let probabilities = value["probabilities"].as_object().ok_or_else(invalid)?;
    if value["from_state"] != state || value["event"] != event || probabilities.is_empty() {
        return Err(invalid());
    }
    let mut sum = parrot_fsm_core::ExactProb::ZERO;
    for p in probabilities.values() {
        let probability: parrot_fsm_core::ExactProb =
            serde_json::from_value(p.clone()).map_err(|_| invalid())?;
        if let parrot_fsm_core::ExactProb::Exact { num, den } = probability {
            if den == 0 || num > den || den > i64::MAX as u64 {
                return Err(invalid());
            }
        }
        let mass = probability.to_f64();
        if !(0.0..=1.0).contains(&mass) || (exact && !probability.is_exact()) {
            return Err(invalid());
        }
        sum = sum.add(probability);
    }
    if (exact && sum != parrot_fsm_core::ExactProb::ONE) || (sum.to_f64() - 1.0).abs() > 1e-9 {
        return Err(invalid());
    }
    Ok(samples)
}

#[cfg(feature = "actor")]
#[async_trait]
impl FsmBackend for DynEngineBackend {
    async fn reconcile(
        &self,
        request: &FsmRequest,
    ) -> Result<Option<FsmResponse>, FsmAdapterError> {
        if request.operation != FsmOperation::Transition
            || request.metadata["command"] != "temporal_compare_and_set"
        {
            return Ok(None);
        }
        self.temporal_request(request.clone(), true).await.map(Some)
    }

    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        if matches!(
            request.metadata["command"].as_str(),
            Some("temporal_load" | "temporal_compare_and_set")
        ) {
            return self.temporal_request(request, false).await;
        }
        let input = &request.input;
        let object = input.as_object().ok_or_else(|| {
            FsmAdapterError::Conversion("FSM request input must be an object".into())
        })?;
        let instance_id = request.instance_id.as_str();
        let input_map =
            |value: Option<&Value>| -> Result<parrot_fsm_core::InputMap, FsmAdapterError> {
                let value =
                    value.ok_or_else(|| FsmAdapterError::Conversion("missing input".into()))?;
                let value = from_tagged_json(value)?;
                let value = to_plain_json(&value)?;
                value
                    .as_object()
                    .map(|object| {
                        object
                            .iter()
                            .map(|(key, value)| (key.clone(), value.clone()))
                            .collect()
                    })
                    .ok_or_else(|| {
                        FsmAdapterError::Conversion("FSM input must be an object".into())
                    })
            };
        let result =
            match request.operation {
                FsmOperation::Transition | FsmOperation::Actor => {
                    let event = object
                        .get("event")
                        .and_then(Value::as_str)
                        .ok_or_else(|| FsmAdapterError::Conversion("missing event".into()))?;
                    self.engine
                        .fire_json(
                            instance_id,
                            object.get("event_id").and_then(Value::as_str),
                            event,
                            input_map(object.get("input"))?,
                            object.get("rng_mode").and_then(Value::as_str),
                            object.get("seed").and_then(Value::as_u64),
                            object.get("salt").and_then(Value::as_str),
                            Some(request.trace_id.as_str()),
                        )
                        .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
                }
                FsmOperation::Evaluate => self
                    .engine
                    .evaluate_json(
                        instance_id,
                        object.get("event_id").and_then(Value::as_str),
                        input_map(object.get("input"))?,
                    )
                    .map_err(|error| FsmAdapterError::Backend(error.to_string()))?,
                FsmOperation::Distribution => return self.distribution(&request),
                FsmOperation::Belief => self
                    .engine
                    .evolve_belief_json(
                        object
                            .get("initial_state")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                FsmAdapterError::Conversion("missing initial_state".into())
                            })?,
                        serde_json::from_value(
                            object
                                .get("events")
                                .cloned()
                                .unwrap_or_else(|| serde_json::json!([])),
                        )
                        .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
                        context_map(object.get("context"))?,
                        serde_json::from_value(
                            object
                                .get("budget")
                                .cloned()
                                .unwrap_or_else(|| serde_json::json!({})),
                        )
                        .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
                    )
                    .map_err(|error| FsmAdapterError::Backend(error.to_string()))?,
                FsmOperation::Simulate => self
                    .engine
                    .simulate_json(
                        object
                            .get("initial_state")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                FsmAdapterError::Conversion("missing initial_state".into())
                            })?,
                        serde_json::from_value(
                            object
                                .get("plan")
                                .cloned()
                                .unwrap_or_else(|| serde_json::json!({})),
                        )
                        .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
                        context_map(object.get("context"))?,
                        serde_json::from_value(
                            object
                                .get("config")
                                .cloned()
                                .unwrap_or_else(|| serde_json::json!({})),
                        )
                        .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
                    )
                    .map_err(|error| FsmAdapterError::Backend(error.to_string()))?,
                FsmOperation::Replay => {
                    self.engine
                        .replay_step_json(
                            object.get("snapshot").cloned().ok_or_else(|| {
                                FsmAdapterError::Conversion("missing snapshot".into())
                            })?,
                            object.get("event").and_then(Value::as_str).ok_or_else(|| {
                                FsmAdapterError::Conversion("missing event".into())
                            })?,
                            input_map(object.get("input"))?,
                            serde_json::from_value(object.get("record").cloned().ok_or_else(
                                || FsmAdapterError::Conversion("missing record".into()),
                            )?)
                            .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
                        )
                        .map_err(|error| FsmAdapterError::Backend(error.to_string()))?
                }
            };
        Ok(FsmResponse {
            // DynFsmEngine speaks canonical FSM JSON. The orchestration
            // boundary remains an explicit tagged projection, so normalize
            // backend results before FsmNode decodes them.
            output: plain_json_to_tagged(result)?,
            operation_id: None,
            unknown: false,
            seed: None,
            samples: None,
            replay_digest: None,
        })
    }
}

#[cfg(feature = "actor")]
fn plain_json_to_tagged(value: Value) -> Result<Value, FsmAdapterError> {
    Ok(match value {
        Value::Null => serde_json::json!({"$type":"null"}),
        Value::Bool(value) => serde_json::json!({"$type":"bool","value":value}),
        Value::Number(value) if value.as_i64().is_some() => {
            serde_json::json!({"$type":"integer","value":value.as_i64()})
        }
        Value::Number(value) if value.as_f64().is_some_and(f64::is_finite) => {
            serde_json::json!({"$type":"number","value":value.as_f64()})
        }
        Value::Number(_) => {
            return Err(FsmAdapterError::Conversion(
                "FSM backend returned a non-finite number".into(),
            ))
        }
        Value::String(value) => serde_json::json!({"$type":"text","value":value}),
        Value::Array(values) => serde_json::json!({
            "$type":"list",
            "value":values.into_iter().map(plain_json_to_tagged).collect::<Result<Vec<_>,_>>()?
        }),
        Value::Object(values) => {
            let mut entries = values.into_iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            serde_json::json!({
                "$type":"map",
                "value":entries.into_iter().map(|(key, value)| Ok(serde_json::json!({
                    "key": key,
                    "value": plain_json_to_tagged(value)?
                }))).collect::<Result<Vec<_>, FsmAdapterError>>()?
            })
        }
    })
}

/// A graph node that invokes an FSM backend using the operation and machine
/// identifiers in `NodeSpec.config`.
pub struct FsmNode {
    backend: Arc<dyn FsmBackend>,
}

impl FsmNode {
    pub fn new(backend: Arc<dyn FsmBackend>) -> Self {
        Self { backend }
    }

    fn request(
        &self,
        node: &NodeSpec,
        context: &NodeContext,
    ) -> Result<FsmRequest, FsmAdapterError> {
        let config = match &node.config {
            OrchestrationValue::Map(values) => values,
            _ => {
                return Err(FsmAdapterError::Configuration(
                    "FSM node config must be a map".into(),
                ))
            }
        };
        let text = |key: &str| -> Result<String, FsmAdapterError> {
            config
                .get(key)
                .and_then(|value| match value {
                    OrchestrationValue::Text(value) => Some(value.clone()),
                    _ => None,
                })
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| FsmAdapterError::Configuration(format!("missing {key}")))
        };
        let operation = match text("operation")?.as_str() {
            "transition" => FsmOperation::Transition,
            "evaluate" => FsmOperation::Evaluate,
            "distribution" => FsmOperation::Distribution,
            "belief" => FsmOperation::Belief,
            "simulate" => FsmOperation::Simulate,
            "replay" => FsmOperation::Replay,
            "actor" => FsmOperation::Actor,
            other => {
                return Err(FsmAdapterError::Configuration(format!(
                    "unsupported operation {other}"
                )))
            }
        };
        let machine_id = text("machine_id")?;
        let definition_version = text("definition_version")?;
        let instance_id = config
            .get("instance_id")
            .and_then(|value| match value {
                OrchestrationValue::Text(value) => Some(value.clone()),
                _ => None,
            })
            .unwrap_or_else(|| context.run_id.clone());
        let mut input = to_tagged_json(&context.input)?;
        let configured_event = config
            .get("event")
            .and_then(|value| match value {
                OrchestrationValue::Text(value) => Some(value.clone()),
                _ => None,
            })
            .or_else(|| match &context.input {
                OrchestrationValue::Map(values) => {
                    values.get("event").and_then(|value| match value {
                        OrchestrationValue::Text(value) => Some(value.clone()),
                        _ => None,
                    })
                }
                _ => None,
            });
        let mut operation_input = Map::new();
        operation_input.insert("input".into(), input);
        if let Some(event) = configured_event {
            operation_input.insert("event".into(), Value::String(event));
        }
        if let Some(event_id) = config.get("event_id").and_then(|value| match value {
            OrchestrationValue::Text(value) => Some(value.clone()),
            _ => None,
        }) {
            operation_input.insert("event_id".into(), Value::String(event_id));
        } else if matches!(operation, FsmOperation::Transition | FsmOperation::Actor) {
            // The FSM engine's durable dedup window is keyed by event_id. Use
            // the orchestration operation identity when callers did not
            // provide an explicit event id, so recovery cannot apply the same
            // transition twice after an Unknown outcome.
            operation_input.insert(
                "event_id".into(),
                Value::String(format!(
                    "{}:{}:{}",
                    context.run_id, context.node_id, context.step_id
                )),
            );
        }
        if let Some(state) = config.get("state").and_then(|value| match value {
            OrchestrationValue::Text(value) => Some(value.clone()),
            _ => None,
        }) {
            operation_input.insert("state".into(), Value::String(state));
        }
        if let Some(initial_state) = config.get("initial_state").and_then(|value| match value {
            OrchestrationValue::Text(value) => Some(value.clone()),
            _ => None,
        }) {
            operation_input.insert("initial_state".into(), Value::String(initial_state));
        }
        if let Some(value) = config.get("events") {
            operation_input.insert("events".into(), to_tagged_json(value)?);
        }
        if let Some(value) = config.get("plan") {
            operation_input.insert("plan".into(), to_tagged_json(value)?);
        }
        if let Some(value) = config.get("simulation_config") {
            operation_input.insert("config".into(), to_tagged_json(value)?);
        }
        if let Some(value) = config.get("snapshot") {
            operation_input.insert("snapshot".into(), to_tagged_json(value)?);
        }
        if let Some(value) = config.get("record") {
            operation_input.insert("record".into(), to_tagged_json(value)?);
        }
        if let Some(value) = config.get("inference_budget") {
            operation_input.insert("budget".into(), to_tagged_json(value)?);
        }
        if let Some(value) = config.get("context") {
            operation_input.insert("context".into(), to_tagged_json(value)?);
        }
        input = Value::Object(operation_input);
        Ok(FsmRequest {
            operation,
            machine_id,
            definition_version,
            instance_id,
            input,
            tenant_id: context.tenant_id.clone(),
            trace_id: context.trace.trace_id.clone(),
            span_id: context.trace.span_id.clone(),
            deadline_unix_ms: context.deadline_unix_ms,
            budget: context.budget.clone(),
            idempotency_key: format!("{}:{}:{}", context.run_id, context.node_id, context.step_id),
            metadata: to_tagged_json(&OrchestrationValue::Map(context.metadata.clone()))?,
        })
    }
}

#[allow(dead_code)]
fn context_map(value: Option<&Value>) -> Result<parrot_fsm_core::ContextMap, FsmAdapterError> {
    let value = value.ok_or_else(|| FsmAdapterError::Conversion("missing context".into()))?;
    let value = from_tagged_json(value)?;
    let value = to_plain_json(&value)?;
    value
        .as_object()
        .map(|object| {
            object
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        })
        .ok_or_else(|| FsmAdapterError::Conversion("FSM context must be an object".into()))
}

#[allow(dead_code)]
fn to_plain_json(value: &OrchestrationValue) -> Result<Value, FsmAdapterError> {
    Ok(match value {
        OrchestrationValue::Null => Value::Null,
        OrchestrationValue::Bool(value) => Value::Bool(*value),
        OrchestrationValue::Integer(value) => Value::Number((*value).into()),
        OrchestrationValue::Number(value) if value.is_finite() => {
            serde_json::Number::from_f64(*value)
                .map(Value::Number)
                .ok_or_else(|| FsmAdapterError::Conversion("non-finite number".into()))?
        }
        OrchestrationValue::Number(_) => {
            return Err(FsmAdapterError::Conversion("non-finite number".into()))
        }
        OrchestrationValue::Text(value) => Value::String(value.clone()),
        OrchestrationValue::Bytes(value) => serde_json::json!({"$bytes": value}),
        OrchestrationValue::Media(value) => {
            serde_json::json!({"$media": {"media_type": value.media_type, "uri": value.uri, "bytes": value.bytes, "reference": value.reference, "metadata": value.metadata}})
        }
        OrchestrationValue::List(values) => Value::Array(
            values
                .iter()
                .map(to_plain_json)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        OrchestrationValue::Map(values) => Value::Object(
            values
                .iter()
                .map(|(key, value)| Ok((key.clone(), to_plain_json(value)?)))
                .collect::<Result<_, FsmAdapterError>>()?,
        ),
    })
}

#[async_trait]
impl NodeExecutor for FsmNode {
    fn interrupted_operation_id(&self, node: &NodeSpec, context: &NodeContext) -> Option<String> {
        self.request(node, context)
            .ok()
            .map(|request| request.idempotency_key)
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let request = self
            .request(node, &context)
            .map_err(|error| NodeError::NonRetryable(error.to_string()))?;
        let operation_id = request.idempotency_key.clone();
        if cancellation.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        if request
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= now_unix_ms())
        {
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "FSM parent deadline expired before backend admission".into(),
            });
        }
        let call = within_deadline(request.deadline_unix_ms, self.backend.execute(request));
        let response =
            match futures::future::select(Box::pin(call), Box::pin(cancellation.cancelled())).await
            {
                futures::future::Either::Left((Some(result), _)) => result,
                futures::future::Either::Left((None, _)) => {
                    return Ok(NodeOutcome::Unknown {
                        operation_id,
                        reason: "FSM parent deadline expired during execution".into(),
                    });
                }
                futures::future::Either::Right((_, _)) => {
                    // Dropping the backend future cannot prove that the
                    // operation was never admitted. Preserve a stable
                    // checkpoint so recovery reconciles the FSM operation
                    // instead of replaying a possible external effect.
                    return Ok(NodeOutcome::Unknown {
                        operation_id,
                        reason: "FSM operation cancellation raced backend admission".into(),
                    });
                }
            }
            .map_err(|error| match error {
                FsmAdapterError::Cancelled => NodeError::Cancelled,
                error => NodeError::Failed(error.to_string()),
            })?;
        if response.unknown {
            return Ok(NodeOutcome::Unknown {
                operation_id: response.operation_id.unwrap_or(operation_id),
                reason: "FSM backend accepted the operation but completion is unknown".into(),
            });
        }
        Ok(NodeOutcome::Completed {
            output: from_tagged_json(&response.output)
                .map_err(|error| NodeError::NonRetryable(error.to_string()))?,
            state_patch: None,
        })
    }
}

async fn within_deadline<T>(
    deadline: Option<u64>,
    call: impl std::future::Future<Output = T>,
) -> Option<T> {
    let Some(end) = deadline else {
        return Some(call.await);
    };
    let remaining = end.saturating_sub(now_unix_ms());
    if remaining == 0 {
        return None;
    }
    let result = tokio::time::timeout(Duration::from_millis(remaining), call)
        .await
        .ok()?;
    // An implementation may return synchronously after a single long poll.
    (now_unix_ms() < end).then_some(result)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn to_tagged_json(value: &OrchestrationValue) -> Result<Value, FsmAdapterError> {
    Ok(match value {
        OrchestrationValue::Null => serde_json::json!({"$type":"null"}),
        OrchestrationValue::Bool(value) => serde_json::json!({"$type":"bool","value":value}),
        OrchestrationValue::Integer(value) => serde_json::json!({"$type":"integer","value":value}),
        OrchestrationValue::Number(value) if value.is_finite() => {
            serde_json::json!({"$type":"number","value":value})
        }
        OrchestrationValue::Number(_) => {
            return Err(FsmAdapterError::Conversion("non-finite number".into()))
        }
        OrchestrationValue::Text(value) => serde_json::json!({"$type":"text","value":value}),
        OrchestrationValue::Bytes(value) => serde_json::json!({"$type":"bytes","value":value}),
        OrchestrationValue::List(values) => {
            serde_json::json!({"$type":"list","value":values.iter().map(to_tagged_json).collect::<Result<Vec<_>,_>>()?})
        }
        OrchestrationValue::Map(values) => {
            serde_json::json!({"$type":"map","value":values.iter().map(|(key,value)| Ok(serde_json::json!({"key":key,"value":to_tagged_json(value)?}))).collect::<Result<Vec<_>, FsmAdapterError>>()?})
        }
        OrchestrationValue::Media(value) => {
            serde_json::json!({"$type":"media","media_type":value.media_type,"uri":value.uri,"bytes":value.bytes,"reference":value.reference,"metadata":value.metadata})
        }
    })
}

fn from_tagged_json(value: &Value) -> Result<OrchestrationValue, FsmAdapterError> {
    let object = value
        .as_object()
        .ok_or_else(|| FsmAdapterError::Conversion("FSM output must use tagged objects".into()))?;
    let kind = object
        .get("$type")
        .and_then(Value::as_str)
        .ok_or_else(|| FsmAdapterError::Conversion("missing FSM output type".into()))?;
    let field = |name: &str| {
        object
            .get(name)
            .ok_or_else(|| FsmAdapterError::Conversion(format!("missing {name}")))
    };
    Ok(match kind {
        "null" => OrchestrationValue::Null,
        "bool" => OrchestrationValue::Bool(
            field("value")?
                .as_bool()
                .ok_or_else(|| FsmAdapterError::Conversion("invalid bool".into()))?,
        ),
        "integer" => OrchestrationValue::Integer(
            field("value")?
                .as_i64()
                .ok_or_else(|| FsmAdapterError::Conversion("invalid integer".into()))?,
        ),
        "number" => OrchestrationValue::Number(
            field("value")?
                .as_f64()
                .filter(|value| value.is_finite())
                .ok_or_else(|| FsmAdapterError::Conversion("invalid number".into()))?,
        ),
        "text" => OrchestrationValue::Text(
            field("value")?
                .as_str()
                .ok_or_else(|| FsmAdapterError::Conversion("invalid text".into()))?
                .into(),
        ),
        "bytes" => OrchestrationValue::Bytes(
            serde_json::from_value(field("value")?.clone())
                .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
        ),
        "list" => OrchestrationValue::List(
            field("value")?
                .as_array()
                .ok_or_else(|| FsmAdapterError::Conversion("invalid list".into()))?
                .iter()
                .map(from_tagged_json)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        "map" => OrchestrationValue::Map(
            field("value")?
                .as_array()
                .ok_or_else(|| FsmAdapterError::Conversion("invalid map".into()))?
                .iter()
                .map(|entry| {
                    let entry = entry
                        .as_object()
                        .ok_or_else(|| FsmAdapterError::Conversion("invalid map entry".into()))?;
                    let key = entry
                        .get("key")
                        .and_then(Value::as_str)
                        .ok_or_else(|| FsmAdapterError::Conversion("invalid map key".into()))?;
                    Ok((
                        key.to_owned(),
                        from_tagged_json(entry.get("value").ok_or_else(|| {
                            FsmAdapterError::Conversion("missing map value".into())
                        })?)?,
                    ))
                })
                .collect::<Result<_, FsmAdapterError>>()?,
        ),
        "media" => OrchestrationValue::Media(parrot_orchestration_core::MediaValue {
            media_type: field("media_type")?
                .as_str()
                .ok_or_else(|| FsmAdapterError::Conversion("invalid media type".into()))?
                .into(),
            uri: serde_json::from_value(object.get("uri").cloned().unwrap_or(Value::Null))
                .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
            bytes: serde_json::from_value(object.get("bytes").cloned().unwrap_or(Value::Null))
                .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
            reference: serde_json::from_value(
                object.get("reference").cloned().unwrap_or(Value::Null),
            )
            .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
            metadata: serde_json::from_value(field("metadata")?.clone())
                .map_err(|error| FsmAdapterError::Conversion(error.to_string()))?,
        }),
        other => {
            return Err(FsmAdapterError::Conversion(format!(
                "unknown FSM output type {other}"
            )))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_decision_core::DecisionProbabilityBackend;
    use parrot_orchestration_core::{
        BudgetSnapshot, CapabilitySet, ExecutionProfile, Metadata, NodeContext, NodeSpec, RunState,
        SchemaDescriptor, SchemaKind, SchemaSource, TraceContext,
    };
    use std::collections::BTreeMap;

    #[cfg(feature = "actor")]
    use parrot_fsm_actor::{FsmWireTransport, RemoteFsmClient, WireError, WireReply};

    fn schema() -> SchemaDescriptor {
        SchemaDescriptor {
            id: "any".into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }
    pub(super) fn node() -> NodeSpec {
        NodeSpec {
            id: "fsm".into(),
            kind: "fsm.transition".into(),
            version: "1".into(),
            input_schema: schema(),
            output_schema: schema(),
            config: OrchestrationValue::Map(BTreeMap::from([
                (
                    String::from("operation"),
                    OrchestrationValue::text("transition"),
                ),
                (
                    String::from("machine_id"),
                    OrchestrationValue::text("orders"),
                ),
                (
                    String::from("definition_version"),
                    OrchestrationValue::text("v1"),
                ),
            ])),
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        }
    }
    pub(super) fn context() -> NodeContext {
        NodeContext {
            application_id: "test".into(),
            runtime_id: "inline".into(),
            flow_version: 1,
            tenant_id: "tenant".into(),
            run_id: "run".into(),
            node_id: "fsm".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::Map(BTreeMap::from([(
                String::from("event"),
                OrchestrationValue::text("approve"),
            )])),
            state: RunState::new(OrchestrationValue::Null),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(10, 1000),
            trace: TraceContext {
                trace_id: "trace".into(),
                span_id: "span".into(),
                parent_span_id: None,
            },
            deadline_unix_ms: None,
        }
    }

    #[tokio_orchestration::test]
    async fn tagged_values_round_trip_and_backend_receives_contract() {
        let seen = Arc::new(std::sync::Mutex::new(None));
        let seen_clone = seen.clone();
        let backend = Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
            let seen = seen_clone.clone();
            async move {
                *seen.lock().unwrap() = Some(request);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"text","value":"approved"}),
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: None,
                })
            }
        })) as Arc<dyn FsmBackend>;
        let output = FsmNode::new(backend)
            .execute(&node(), context())
            .await
            .unwrap();
        assert!(
            matches!(output, NodeOutcome::Completed { output: OrchestrationValue::Text(value), .. } if value == "approved")
        );
        let request = seen.lock().unwrap().clone().unwrap();
        assert_eq!(request.machine_id, "orders");
        assert_eq!(request.idempotency_key, "run:fsm:step");
    }

    #[cfg(feature = "actor")]
    #[test]
    fn distribution_rejects_wrong_identity_budget_and_inexact_mass() {
        let good = serde_json::json!({
            "from_state":"Pending","event":"score","exact":true,"joint_states_evaluated":1,
            "probabilities":{"Approved":{"precision":"exact","num":1,"den":1}}
        });
        let check = |value: &Value| validate_distribution(value, "Pending", "score", 1);
        assert_eq!(check(&good).unwrap(), 1);
        for (key, value) in [
            ("from_state", serde_json::json!("Other")),
            ("event", serde_json::json!("other")),
            ("joint_states_evaluated", serde_json::json!(0)),
            ("joint_states_evaluated", serde_json::json!(2)),
        ] {
            let mut wrong = good.clone();
            wrong[key] = value;
            assert!(check(&wrong).is_err());
        }
        for p in [
            serde_json::json!({"precision":"exact","num":0,"den":0}),
            serde_json::json!({"precision":"exact","num":99999999999u64,"den":100000000000u64}),
            serde_json::json!({"precision":"approx","value":1.0}),
            serde_json::json!({"precision":"exact","num":2,"den":1}),
        ] {
            let mut wrong = good.clone();
            wrong["probabilities"]["Approved"] = p;
            assert!(check(&wrong).is_err());
        }
    }

    #[cfg(feature = "actor")]
    struct FakeWire {
        payload: serde_json::Value,
    }

    #[cfg(feature = "actor")]
    impl FsmWireTransport for FakeWire {
        fn send_wire(
            &self,
            _uri: &str,
            _type_key: &str,
            _payload: Vec<u8>,
            _trace_parent: Option<&str>,
        ) -> Result<WireReply, WireError> {
            Ok(WireReply {
                type_key: "bin:parrot.fsm.TransitionReply#v1".into(),
                payload: serde_json::to_vec(&self.payload).unwrap(),
                correlation_id: Some("wire-correlation".into()),
                reply_to: None,
            })
        }
    }

    #[cfg(feature = "actor")]
    #[tokio_orchestration::test]
    async fn remote_fsm_client_results_are_normalized_to_tagged_orchestration_values() {
        let engine = Arc::new(RemoteFsmClient::new(
            "parrot://fsm-node/user/parrot-fsm",
            "orders",
            false,
            Arc::new(FakeWire {
                payload: serde_json::json!({"state":"approved","version":2}),
            }),
        ));
        let backend = Arc::new(DynEngineBackend::new(engine));
        let output = FsmNode::new(backend)
            .execute(&node(), context())
            .await
            .expect("remote FSM result should decode");
        assert!(matches!(
            output,
            NodeOutcome::Completed {
                output: OrchestrationValue::Map(values),
                ..
            } if matches!(values.get("state"), Some(OrchestrationValue::Text(value)) if value == "approved")
                && matches!(values.get("version"), Some(OrchestrationValue::Integer(2)))
        ));
    }

    #[tokio_orchestration::test]
    async fn probability_backend_forwards_seed_budget_and_replay_identity() {
        let seen = Arc::new(std::sync::Mutex::new(None));
        let seen_clone = seen.clone();
        let backend = Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
            let seen = seen_clone.clone();
            async move {
                *seen.lock().unwrap() = Some(request);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"text","value":"approve"}),
                    operation_id: Some("fsm-op-1".into()),
                    unknown: false,
                    seed: Some(42),
                    samples: Some(17),
                    replay_digest: Some("fsm-replay-digest".into()),
                })
            }
        })) as Arc<dyn FsmBackend>;
        let probability = FsmProbabilityBackend::new(backend, "orders", "definition-v3");
        let result = probability
            .evaluate_probability(parrot_decision_core::ProbabilityRequest {
                policy_id: "policy".into(),
                policy_version: "v2".into(),
                input: OrchestrationValue::text("input"),
                seed: Some(42),
                max_samples: 17,
            })
            .await
            .unwrap();
        assert_eq!(result.seed, Some(42));
        assert_eq!(result.samples, 17);
        assert_eq!(result.output, OrchestrationValue::text("approve"));
        assert_eq!(result.replay_digest, "fsm-replay-digest");
        let request = seen.lock().unwrap().clone().unwrap();
        assert_eq!(request.operation, FsmOperation::Distribution);
        assert_eq!(request.machine_id, "orders");
        assert_eq!(request.definition_version, "definition-v3");
        assert_eq!(request.budget.steps_remaining(), 17);
        assert_eq!(request.metadata["seed"], serde_json::json!(42));
        assert_eq!(request.idempotency_key, "policy:v2:Some(42)");
    }

    #[tokio_orchestration::test]
    async fn probability_backend_preserves_unknown_as_error() {
        let backend = Arc::new(FnFsmBackend::new(|_request: FsmRequest| async move {
            Ok(FsmResponse {
                output: serde_json::json!({"$type":"null"}),
                operation_id: Some("fsm-op-unknown".into()),
                unknown: true,
                seed: None,
                samples: None,
                replay_digest: None,
            })
        })) as Arc<dyn FsmBackend>;
        let probability = FsmProbabilityBackend::new(backend, "orders", "v1");
        let error = probability
            .evaluate_probability(parrot_decision_core::ProbabilityRequest {
                policy_id: "policy".into(),
                policy_version: "v1".into(),
                input: OrchestrationValue::Null,
                seed: None,
                max_samples: 1,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            parrot_decision_core::DecisionError::OutcomeUnknown {
                retryable: true,
                operation_id: Some(operation_id),
                ..
            } if operation_id == "fsm-op-unknown"
        ));
    }

    #[tokio_orchestration::test]
    async fn probability_backend_rejects_expired_parent_deadline_before_admission() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_backend = calls.clone();
        let backend = Arc::new(FnFsmBackend::new(move |_request: FsmRequest| {
            let calls = calls_for_backend.clone();
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"null"}),
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: Some(1),
                    replay_digest: Some("unused".into()),
                })
            }
        })) as Arc<dyn FsmBackend>;
        let probability = FsmProbabilityBackend::new(backend, "orders", "v1");
        let error = probability
            .evaluate_probability_with_context(
                parrot_decision_core::ProbabilityRequest {
                    policy_id: "policy".into(),
                    policy_version: "v1".into(),
                    input: OrchestrationValue::Null,
                    seed: Some(7),
                    max_samples: 1,
                },
                parrot_decision_core::ProbabilityRequestContext {
                    tenant_id: "tenant".into(),
                    request_id: "request".into(),
                    trace_id: "trace".into(),
                    span_id: "span".into(),
                    deadline_unix_ms: Some(now_unix_ms().saturating_sub(1)),
                    budget: BudgetSnapshot::new(1, 100),
                    idempotency_key: Some("expired-operation".into()),
                    replay_digest: Some("replay".into()),
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            parrot_decision_core::DecisionError::OutcomeUnknown {
                retryable: false,
                operation_id: Some(operation_id),
                ..
            } if operation_id == "expired-operation"
        ));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio_orchestration::test]
    async fn probability_backend_propagates_request_context_and_bounds_budget() {
        let seen = Arc::new(std::sync::Mutex::new(None));
        let seen_clone = seen.clone();
        let backend = Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
            let seen = seen_clone.clone();
            async move {
                *seen.lock().unwrap() = Some(request);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"text","value":"approve"}),
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: None,
                })
            }
        })) as Arc<dyn FsmBackend>;
        let probability = FsmProbabilityBackend::new(backend, "orders", "definition-v3");
        let context = parrot_decision_core::ProbabilityRequestContext {
            tenant_id: "tenant-a".into(),
            request_id: "run-1:probability".into(),
            trace_id: "trace-1".into(),
            span_id: "span-2".into(),
            deadline_unix_ms: Some(now_unix_ms().saturating_add(60_000)),
            budget: BudgetSnapshot::new(5, 250),
            idempotency_key: Some("run-1:probability:v3".into()),
            replay_digest: Some("replay-digest-v3".into()),
        };
        let result = probability
            .evaluate_probability_with_context(
                parrot_decision_core::ProbabilityRequest {
                    policy_id: "policy".into(),
                    policy_version: "v2".into(),
                    input: OrchestrationValue::text("input"),
                    seed: Some(42),
                    max_samples: 17,
                },
                context,
            )
            .await
            .unwrap();
        assert_eq!(result.samples, 5);
        let request = seen.lock().unwrap().clone().unwrap();
        assert_eq!(request.tenant_id, "tenant-a");
        assert_eq!(request.instance_id, "run-1:probability");
        assert_eq!(request.trace_id, "trace-1");
        assert_eq!(request.span_id, "span-2");
        assert!(request
            .deadline_unix_ms
            .is_some_and(|deadline| deadline > now_unix_ms()));
        assert_eq!(request.budget.max_steps, 5);
        assert_eq!(request.idempotency_key, "run-1:probability:v3");
        assert_eq!(request.metadata["replay_digest"], "replay-digest-v3");
    }

    #[tokio_orchestration::test]
    async fn fsm_temporal_bridge_reuses_instance_and_cas_contract() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = seen.clone();
        let backend = Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
            let seen = seen_clone.clone();
            async move {
                seen.lock().unwrap().push(request.clone());
                let output = match request.metadata["command"].as_str() {
                    Some("temporal_load") => serde_json::json!({
                        "$type": "map",
                        "value": [
                            {"key": "sequence", "value": {"$type": "integer", "value": 3}},
                            {"key": "count", "value": {"$type": "integer", "value": 2}},
                            {"key": "last_event_at", "value": {"$type": "integer", "value": 900}}
                        ]
                    }),
                    Some("temporal_compare_and_set") => {
                        serde_json::json!({"$type": "bool", "value": true})
                    }
                    _ => serde_json::json!({"$type": "null"}),
                };
                Ok(FsmResponse {
                    output,
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: Some("temporal-replay-v1".into()),
                })
            }
        })) as Arc<dyn FsmBackend>;
        let bridge = FsmTemporalStateBridge::new(backend, "risk-machine", "definition-v2");
        let context = parrot_decision_core::ProbabilityRequestContext {
            tenant_id: "tenant-a".into(),
            request_id: "run-1".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: Some(now_unix_ms() + 10_000),
            budget: BudgetSnapshot::new(5, 250),
            idempotency_key: Some("run-1:temporal".into()),
            replay_digest: Some("run-replay-v1".into()),
        };
        let state = bridge.load("risk", &context).await.unwrap().unwrap();
        assert_eq!(state.sequence, 3);
        assert_eq!(state.count, 2);
        assert_eq!(state.last_event_at, Some(900));
        assert!(bridge
            .compare_and_set(
                "risk",
                3,
                TemporalState {
                    sequence: 4,
                    count: 3,
                    last_event_at: Some(1_000),
                },
                &context,
            )
            .await
            .unwrap());
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].machine_id, "risk-machine");
        assert_eq!(requests[0].instance_id, "temporal:tenant-a:risk");
        assert_eq!(requests[0].metadata["replay_digest"], "run-replay-v1");
        assert_eq!(requests[1].operation, FsmOperation::Transition);
        assert_eq!(requests[1].metadata["expected_sequence"], 3);
    }

    #[tokio_orchestration::test]
    async fn fsm_temporal_bridge_rejects_unsigned_values_that_do_not_fit_wire_integer() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_backend = calls.clone();
        let backend = Arc::new(FnFsmBackend::new(move |_request: FsmRequest| {
            let calls = calls_for_backend.clone();
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"bool","value":true}),
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: None,
                })
            }
        })) as Arc<dyn FsmBackend>;
        let bridge = FsmTemporalStateBridge::new(backend, "risk-machine", "definition-v2");
        let context = parrot_decision_core::ProbabilityRequestContext::for_policy(
            "risk-machine",
            "definition-v2",
            None,
            1,
        );
        let too_large = i64::MAX as u64 + 1;
        let error = bridge
            .compare_and_set(
                "risk",
                too_large,
                TemporalState {
                    sequence: 1,
                    count: 1,
                    last_event_at: Some(1),
                },
                &context,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            DecisionError::Temporal(message)
                if message.contains("expected_sequence exceeds signed integer range")
        ));

        for state in [
            TemporalState {
                sequence: too_large,
                count: 1,
                last_event_at: Some(1),
            },
            TemporalState {
                sequence: 1,
                count: too_large,
                last_event_at: Some(1),
            },
            TemporalState {
                sequence: 1,
                count: 1,
                last_event_at: Some(too_large),
            },
        ] {
            let error = bridge
                .compare_and_set("risk", 0, state, &context)
                .await
                .unwrap_err();
            assert!(
                matches!(error, DecisionError::Temporal(message) if message.contains("exceeds signed integer range"))
            );
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio_orchestration::test]
    async fn probability_backend_rejects_zero_budget_and_inconsistent_response_accounting() {
        let backend = Arc::new(FnFsmBackend::new(|request: FsmRequest| async move {
            Ok(FsmResponse {
                output: serde_json::json!({"$type":"text","value":"approve"}),
                operation_id: None,
                unknown: false,
                seed: Some(99),
                samples: Some(request.budget.steps_remaining().saturating_add(1)),
                replay_digest: Some("replay".into()),
            })
        })) as Arc<dyn FsmBackend>;
        let probability = FsmProbabilityBackend::new(backend, "orders", "v1");
        let zero_budget = probability
            .evaluate_probability(parrot_decision_core::ProbabilityRequest {
                policy_id: "policy".into(),
                policy_version: "v1".into(),
                input: OrchestrationValue::Null,
                seed: Some(42),
                max_samples: 0,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            zero_budget,
            parrot_decision_core::DecisionError::Probability(message)
                if message.contains("greater than zero")
        ));

        let inconsistent = probability
            .evaluate_probability(parrot_decision_core::ProbabilityRequest {
                policy_id: "policy".into(),
                policy_version: "v1".into(),
                input: OrchestrationValue::Null,
                seed: Some(42),
                max_samples: 2,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            inconsistent,
            parrot_decision_core::DecisionError::Probability(message)
                if message.contains("seed differs") || message.contains("exceeds")
        ));
    }

    #[tokio_orchestration::test]
    async fn backend_cancellation_is_not_reclassified_as_retryable_failure() {
        let backend = Arc::new(FnFsmBackend::new(|_request: FsmRequest| async move {
            Err(FsmAdapterError::Cancelled)
        })) as Arc<dyn FsmBackend>;
        let error = FsmNode::new(backend)
            .execute(&node(), context())
            .await
            .unwrap_err();
        assert!(matches!(error, NodeError::Cancelled));
    }

    #[tokio_orchestration::test]
    async fn durable_fsm_backend_replays_success_after_restart_without_reinvoking_backend() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_backend = calls.clone();
        let inner = Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
            let calls = calls_for_backend.clone();
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"text","value":"done"}),
                    operation_id: Some(request.idempotency_key),
                    unknown: false,
                    seed: Some(7),
                    samples: Some(1),
                    replay_digest: Some("fsm-replay-v1".into()),
                })
            }
        })) as Arc<dyn FsmBackend>;
        let store = Arc::new(parrot_orchestration_runtime::MemoryIdempotencyStore::default());
        let backend = DurableFsmBackend::new(inner, store, "decision");
        let request = FsmRequest {
            operation: FsmOperation::Transition,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "instance-1".into(),
            input: serde_json::json!({"$type":"map","value":[]}),
            tenant_id: "tenant-a".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1000),
            idempotency_key: "operation-1".into(),
            metadata: serde_json::json!({}),
        };
        let first = backend.execute(request.clone()).await.unwrap();
        let mut changed = request.clone();
        changed.input = serde_json::json!({"different": true});
        assert!(matches!(
            backend.execute(changed.clone()).await,
            Err(FsmAdapterError::Configuration(_))
        ));
        assert!(matches!(
            backend.reconcile(&changed).await,
            Err(FsmAdapterError::Configuration(_))
        ));
        let mut request = request;
        request.trace_id = "new-trace".into();
        let second = backend.execute(request).await.unwrap();
        assert_eq!(first, second);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio_orchestration::test]
    async fn durable_fsm_backend_reports_unknown_while_another_worker_holds_lease() {
        let store = Arc::new(
            parrot_orchestration_runtime::MemoryIdempotencyStore::default()
                .with_lease_ttl_ms(10_000),
        );
        let inner = Arc::new(FnFsmBackend::new(|_request: FsmRequest| async move {
            std::future::pending::<Result<FsmResponse, FsmAdapterError>>().await
        })) as Arc<dyn FsmBackend>;
        let first = DurableFsmBackend::new(inner.clone(), store.clone(), "decision");
        let second = DurableFsmBackend::new(inner, store, "decision");
        let request = FsmRequest {
            operation: FsmOperation::Transition,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "instance-1".into(),
            input: serde_json::json!({"$type":"map","value":[]}),
            tenant_id: "tenant-a".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1000),
            idempotency_key: "operation-1".into(),
            metadata: serde_json::json!({}),
        };
        let key = first.key(&request);
        let lease = first.idempotency.claim_lease(&key).await.unwrap();
        assert!(lease.is_some());
        let response = second.execute(request).await.unwrap();
        assert!(response.unknown);
    }

    #[tokio_orchestration::test]
    async fn durable_fsm_backend_renews_long_running_lease_before_commit() {
        const TTL_MS: u64 = 1000;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let admitted = entered.clone();
        let complete = release.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_backend = calls.clone();
        let inner = Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
            let calls = calls_for_backend.clone();
            let entered = admitted.clone();
            let release = complete.clone();
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                entered.notify_one();
                release.notified().await;
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"text","value":"done"}),
                    operation_id: Some(request.idempotency_key),
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: Some("renewed-replay".into()),
                })
            }
        })) as Arc<dyn FsmBackend>;
        let store = Arc::new(
            parrot_orchestration_runtime::MemoryIdempotencyStore::default()
                .with_lease_ttl_ms(TTL_MS),
        );
        let first = Arc::new(
            DurableFsmBackend::new(inner.clone(), store.clone(), "decision")
                .with_lease_ttl_ms(TTL_MS),
        );
        let second =
            DurableFsmBackend::new(inner, store.clone(), "decision").with_lease_ttl_ms(TTL_MS);
        let request = FsmRequest {
            operation: FsmOperation::Transition,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "instance-1".into(),
            input: serde_json::json!({"$type":"map","value":[]}),
            tenant_id: "tenant-a".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1000),
            idempotency_key: "operation-renew".into(),
            metadata: serde_json::json!({}),
        };
        let running = {
            let first = first.clone();
            let request = request.clone();
            tokio::spawn(async move { first.execute(request).await.unwrap() })
        };
        let guard = Duration::from_secs(5);
        tokio::time::timeout(guard, entered.notified())
            .await
            .expect("backend never started");
        // Cross the initial expiry while the operation is still pending.
        tokio::time::sleep(Duration::from_millis(TTL_MS + 200)).await;
        assert!(
            store
                .claim_lease(&first.key(&request))
                .await
                .unwrap()
                .is_none(),
            "lease expired despite renewal"
        );
        let during = tokio::time::timeout(guard, second.execute(request.clone()))
            .await
            .unwrap()
            .unwrap();
        assert!(during.unknown);
        release.notify_one();
        let completed = tokio::time::timeout(guard, running).await.unwrap().unwrap();
        assert!(!completed.unknown, "unexpected completion: {completed:?}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let replayed = second.execute(request).await.unwrap();
        assert_eq!(replayed, completed);
    }

    #[tokio_orchestration::test]
    async fn expired_completion_cannot_commit_after_renewal_stalls() {
        let store = Arc::new(
            parrot_orchestration_runtime::MemoryIdempotencyStore::default().with_lease_ttl_ms(2),
        );
        let inner = Arc::new(FnFsmBackend::new(|request: FsmRequest| async move {
            // This synchronous section deliberately starves the renewal future.
            std::thread::sleep(Duration::from_millis(20));
            Ok(FsmResponse {
                output: serde_json::json!({"$type":"text","value":"late"}),
                operation_id: Some(request.idempotency_key),
                unknown: false,
                seed: None,
                samples: None,
                replay_digest: None,
            })
        })) as Arc<dyn FsmBackend>;
        let backend = DurableFsmBackend::new(inner, store.clone(), "decision").with_lease_ttl_ms(2);
        let request = FsmRequest {
            operation: FsmOperation::Transition,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "instance-1".into(),
            input: serde_json::json!({"$type":"map","value":[]}),
            tenant_id: "tenant-a".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1000),
            idempotency_key: "operation-stalled".into(),
            metadata: serde_json::json!({}),
        };
        let key = backend.key(&request);
        let result = backend.execute(request).await.unwrap();
        assert!(result.unknown);
        assert!(store.get(&key).await.unwrap().is_none());
    }

    struct ReconciliationBackend;

    #[async_trait]
    impl FsmBackend for ReconciliationBackend {
        async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
            Ok(FsmResponse {
                output: serde_json::json!({"$type":"null"}),
                operation_id: Some(request.idempotency_key),
                unknown: true,
                seed: None,
                samples: None,
                replay_digest: None,
            })
        }

        async fn reconcile(
            &self,
            request: &FsmRequest,
        ) -> Result<Option<FsmResponse>, FsmAdapterError> {
            Ok(Some(FsmResponse {
                output: serde_json::json!({"$type":"text","value":"recovered"}),
                operation_id: Some(request.idempotency_key.clone()),
                unknown: false,
                seed: Some(11),
                samples: Some(1),
                replay_digest: Some("recovered-digest".into()),
            }))
        }
    }

    struct RetryingReconciliationBackend {
        attempts: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl FsmBackend for RetryingReconciliationBackend {
        async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
            Ok(FsmResponse {
                output: serde_json::json!({"$type":"null"}),
                operation_id: Some(request.idempotency_key),
                unknown: true,
                seed: None,
                samples: None,
                replay_digest: None,
            })
        }

        async fn reconcile(
            &self,
            request: &FsmRequest,
        ) -> Result<Option<FsmResponse>, FsmAdapterError> {
            let attempt = self
                .attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt == 0 {
                return Ok(Some(FsmResponse {
                    output: serde_json::json!({"$type":"null"}),
                    operation_id: Some(request.idempotency_key.clone()),
                    unknown: true,
                    seed: None,
                    samples: None,
                    replay_digest: None,
                }));
            }
            Ok(Some(FsmResponse {
                output: serde_json::json!({"$type":"text","value":"recovered"}),
                operation_id: match attempt {
                    1 => None,
                    2 => Some("unrelated".into()),
                    _ => Some(request.idempotency_key.clone()),
                },
                unknown: false,
                seed: Some(13),
                samples: Some(1),
                replay_digest: Some("retry-recovered".into()),
            }))
        }
    }

    #[tokio_orchestration::test]
    async fn dropping_fsm_execution_stops_renewal_and_allows_ledger_recovery() {
        let store = Arc::new(
            parrot_orchestration_runtime::MemoryIdempotencyStore::default().with_lease_ttl_ms(80),
        );
        let admitted = Arc::new(tokio::sync::Notify::new());
        let started = admitted.clone();
        let slow = Arc::new(FnFsmBackend::new(move |_: FsmRequest| {
            started.notify_one();
            std::future::pending::<Result<FsmResponse, FsmAdapterError>>()
        }));
        let active = DurableFsmBackend::new(slow, store.clone(), "decision").with_lease_ttl_ms(80);
        let retry = DurableFsmBackend::new(
            Arc::new(FnFsmBackend::new(|_: FsmRequest| async {
                panic!("an expired dispatch lease must not allow the external effect to run again")
            })),
            store.clone(),
            "decision",
        );
        let recovery: Arc<dyn FsmBackend> = Arc::new(
            DurableFsmBackend::new(Arc::new(ReconciliationBackend), store, "decision")
                .with_lease_ttl_ms(80),
        );
        let request = FsmRequest {
            operation: FsmOperation::Transition,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "instance-1".into(),
            input: serde_json::json!({"$type":"map","value":[]}),
            tenant_id: "tenant-a".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1000),
            idempotency_key: "operation-drop".into(),
            metadata: serde_json::json!({}),
        };
        let run = request.clone();
        let task = tokio::spawn(async move { active.execute(run).await });
        tokio::time::timeout(Duration::from_secs(2), admitted.notified())
            .await
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(recovery.reconcile(&request).await.unwrap().unwrap().unknown);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(retry.execute(request.clone()).await.unwrap().unknown);
        let recovered = recovery.reconcile(&request).await.unwrap().unwrap();
        assert_eq!(recovered.output["value"], "recovered");
        assert_eq!(recovery.execute(request).await.unwrap(), recovered);
    }

    #[tokio_orchestration::test]
    async fn durable_fsm_backend_reconciles_unknown_after_fencing_lease_expires() {
        let store = parrot_orchestration_runtime::MemoryIdempotencyStore::default();
        // Expire only the original attempt. The new owner shares the ledger
        // but needs a normal lease to persist the confirmed receipt.
        let original = DurableFsmBackend::new(
            Arc::new(ReconciliationBackend),
            Arc::new(store.clone().with_lease_ttl_ms(100)),
            "decision",
        );
        let backend =
            DurableFsmBackend::new(Arc::new(ReconciliationBackend), Arc::new(store), "decision");
        let request = FsmRequest {
            operation: FsmOperation::Transition,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "instance-1".into(),
            input: serde_json::json!({"$type":"map","value":[]}),
            tenant_id: "tenant-a".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1000),
            idempotency_key: "operation-reconcile".into(),
            metadata: serde_json::json!({}),
        };
        let unknown = original.execute(request.clone()).await.unwrap();
        assert!(unknown.unknown);
        assert!(backend.reconcile(&request).await.unwrap().unknown);
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let recovered = backend.reconcile(&request).await.unwrap();
        assert!(!recovered.unknown);
        assert_eq!(recovered.output["value"], "recovered");
        let replay = backend.execute(request).await.unwrap();
        assert_eq!(replay, recovered);
    }

    #[tokio_orchestration::test]
    async fn durable_fsm_backend_releases_unknown_reconciliation_lease_for_next_pass() {
        let store = parrot_orchestration_runtime::MemoryIdempotencyStore::default();
        let inner = Arc::new(RetryingReconciliationBackend {
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        let original = DurableFsmBackend::new(
            inner.clone(),
            Arc::new(store.clone().with_lease_ttl_ms(100)),
            "decision",
        );
        let backend = DurableFsmBackend::new(inner.clone(), Arc::new(store), "decision");
        let request = FsmRequest {
            operation: FsmOperation::Transition,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "instance-1".into(),
            input: serde_json::json!({"$type":"map","value":[]}),
            tenant_id: "tenant-a".into(),
            trace_id: "trace-1".into(),
            span_id: "span-1".into(),
            deadline_unix_ms: None,
            budget: BudgetSnapshot::new(10, 1000),
            idempotency_key: "operation-reconcile-retry".into(),
            metadata: serde_json::json!({}),
        };
        assert!(original.execute(request.clone()).await.unwrap().unknown);
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        for _ in 0..3 {
            let inconclusive = backend.reconcile(&request).await.unwrap();
            assert!(inconclusive.unknown);
            assert_eq!(
                inconclusive.operation_id.as_ref(),
                Some(&request.idempotency_key)
            );
            assert!(backend.lookup_terminal(&request).await.unwrap().is_none());
        }
        let recovered = backend.reconcile(&request).await.unwrap();
        assert!(!recovered.unknown);
        assert_eq!(recovered.output["value"], "recovered");
        assert_eq!(
            backend.lookup_terminal(&request).await.unwrap(),
            Some(recovered)
        );
        assert_eq!(inner.attempts.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    #[tokio_orchestration::test]
    async fn invalid_probability_receipts_do_not_poison_the_terminal_ledger() {
        let mut request = FsmRequest {
            operation: FsmOperation::Distribution,
            machine_id: "orders".into(),
            definition_version: "v1".into(),
            instance_id: "request-1".into(),
            tenant_id: "tenant".into(),
            trace_id: "trace".into(),
            span_id: "span".into(),
            deadline_unix_ms: None,
            input: serde_json::json!({"$type":"null"}),
            budget: BudgetSnapshot::new(2, 1000),
            metadata: serde_json::json!({"seed":11, "policy_id":"credit"}),
            idempotency_key: "operation".into(),
        };
        let good = ReconciliationBackend
            .reconcile(&request)
            .await
            .unwrap()
            .unwrap();
        for bad in [
            FsmResponse {
                seed: Some(12),
                ..good.clone()
            },
            FsmResponse {
                samples: Some(0),
                ..good.clone()
            },
            FsmResponse {
                samples: Some(3),
                ..good.clone()
            },
            FsmResponse {
                output: Value::Null,
                ..good.clone()
            },
            FsmResponse {
                replay_digest: Some(" ".into()),
                ..good.clone()
            },
            FsmResponse {
                operation_id: Some("foreign".into()),
                ..good.clone()
            },
        ] {
            let store = Arc::new(parrot_orchestration_runtime::MemoryIdempotencyStore::default());
            let backend = DurableFsmBackend::new(
                Arc::new(FnFsmBackend::new(move |_| {
                    std::future::ready(Ok(bad.clone()))
                })),
                store.clone(),
                "decision",
            );
            assert!(backend.execute(request.clone()).await.unwrap().unknown);
            assert!(store.get(&backend.key(&request)).await.unwrap().is_none());
            assert!(backend
                .admitted(&request, &backend.key(&request))
                .await
                .unwrap());
        }
        let backend = DurableFsmBackend::new(
            Arc::new(FnFsmBackend::new(move |_| {
                std::future::ready(Ok(good.clone()))
            })),
            Arc::new(parrot_orchestration_runtime::MemoryIdempotencyStore::default()),
            "decision",
        );
        let result = backend.execute(request.clone()).await.unwrap();
        assert!(!result.unknown);
        assert_eq!(
            backend.lookup_terminal(&request).await.unwrap(),
            Some(result)
        );
        request.tenant_id = "different".into();
        assert!(backend.lookup_terminal(&request).await.unwrap().is_none());
    }

    #[tokio_orchestration::test]
    async fn unsupported_probability_lookup_never_calls_execute() {
        let backend = FnFsmBackend::new(|_: FsmRequest| async { panic!("unexpected execution") });
        let policy = FsmProbabilityBackend::new(Arc::new(backend), "orders", "v1");
        let error = policy
            .reconcile_probability_with_context(
                parrot_decision_core::ProbabilityRequest {
                    policy_id: "credit".into(),
                    policy_version: "v1".into(),
                    input: OrchestrationValue::Null,
                    seed: None,
                    max_samples: 1,
                },
                parrot_decision_core::ProbabilityRequestContext::for_policy(
                    "credit", "v1", None, 1,
                ),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, DecisionError::OutcomeUnknown { operation_id: Some(id), .. } if id == "credit:v1:None")
        );
    }

    #[tokio_orchestration::test]
    async fn transition_requests_use_operation_identity_as_default_event_id() {
        let seen = Arc::new(std::sync::Mutex::new(None));
        let seen_clone = seen.clone();
        let backend = Arc::new(FnFsmBackend::new(move |request: FsmRequest| {
            let seen = seen_clone.clone();
            async move {
                *seen.lock().unwrap() = Some(request.input);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"null"}),
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: None,
                })
            }
        })) as Arc<dyn FsmBackend>;
        FsmNode::new(backend)
            .execute(&node(), context())
            .await
            .unwrap();
        let input = seen.lock().unwrap().clone().unwrap();
        assert_eq!(
            input["event_id"],
            serde_json::Value::String("run:fsm:step".into())
        );
    }

    #[tokio_orchestration::test]
    async fn cancellation_winning_against_inflight_backend_returns_unknown_checkpoint() {
        let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started_clone = started.clone();
        let backend = Arc::new(FnFsmBackend::new(move |_request: FsmRequest| {
            let started = started_clone.clone();
            async move {
                started.store(true, std::sync::atomic::Ordering::SeqCst);
                std::future::pending::<Result<FsmResponse, FsmAdapterError>>().await
            }
        })) as Arc<dyn FsmBackend>;
        let cancellation = CancellationHandle::new();
        let executor = Arc::new(FsmNode::new(backend));
        let node = node();
        let task_executor = executor.clone();
        let task_node = node.clone();
        let task_cancellation = cancellation.clone();
        let task = tokio::spawn(async move {
            task_executor
                .execute_with_cancel(&task_node, context(), &task_cancellation)
                .await
        });
        while !started.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        cancellation.cancel();
        let outcome = task.await.unwrap().unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, .. } if operation_id == "run:fsm:step"
        ));
    }

    #[tokio_orchestration::test]
    async fn cancelled_fsm_node_is_rejected_before_backend_admission() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let backend = Arc::new(FnFsmBackend::new(move |_request: FsmRequest| {
            let calls = calls_clone.clone();
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"null"}),
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: None,
                })
            }
        })) as Arc<dyn FsmBackend>;
        let cancellation = CancellationHandle::new();
        cancellation.cancel();
        let error = FsmNode::new(backend)
            .execute_with_cancel(&node(), context(), &cancellation)
            .await
            .expect_err("cancelled FSM nodes must not enter the backend");
        assert!(matches!(error, NodeError::Cancelled));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio_orchestration::test]
    async fn expired_fsm_parent_deadline_returns_unknown_before_backend_admission() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let backend = Arc::new(FnFsmBackend::new(move |_request: FsmRequest| {
            let calls = calls_clone.clone();
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(FsmResponse {
                    output: serde_json::json!({"$type":"null"}),
                    operation_id: None,
                    unknown: false,
                    seed: None,
                    samples: None,
                    replay_digest: None,
                })
            }
        })) as Arc<dyn FsmBackend>;
        let mut expired = context();
        expired.deadline_unix_ms = Some(1);
        let outcome = FsmNode::new(backend)
            .execute(&node(), expired)
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, reason }
                if operation_id == "run:fsm:step"
                    && reason.contains("deadline expired")
        ));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
}
