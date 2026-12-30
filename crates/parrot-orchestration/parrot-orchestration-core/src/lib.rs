//! Engine-independent contracts shared by Parrot orchestration applications.
//!
//! This crate intentionally has no dependency on Parrot Actor Runtime, an LLM
//! provider, MCP, or a Scheme VM. Applications register their own node kinds on
//! top of these stable values, graph contracts, events, and outcomes.

mod capability;
mod event;
mod graph;
mod join;
pub use join::JoinPolicy;
mod loops;
mod resource;
pub use loops::LoopPolicy;
pub use resource::ResourceRequest;
mod retry;
mod schema;
mod schema_registry;
mod value;

pub use capability::{CapabilityGrant, CapabilityPolicy};
pub use event::{EventEnvelope, EventId, EventKind, EventType, OrchestrationEvent};
pub use graph::{
    EdgeErrorPolicy, ExecutionPolicies, ExecutionProfile, FlowDefinition, FlowError, FlowId,
    FlowVersion, NodeSpec, NodeTypeId, StatePatch, TransitionCondition, TransitionSpec,
};
pub use retry::{NodeRetryPolicy, SideEffectClass};
pub use schema::{SchemaDescriptor, SchemaError, SchemaKind, SchemaSource};
pub use schema_registry::{
    CompatibilityMode, RegisteredSchema, SchemaRef, SchemaRegistry, SchemaSnapshot, SchemaValidator,
};
pub use value::{
    MediaReference, MediaValue, Metadata, OrchestrationValue, ValueError, ValueLimits,
};

pub type RunId = String;
pub type NodeId = String;
pub type StepId = String;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CapabilitySet {
    pub names: std::collections::BTreeSet<String>,
    pub policy: Option<CapabilityPolicy>,
}

impl CapabilitySet {
    pub fn allows(&self, capability: &str) -> bool {
        self.names.contains(capability)
    }

    pub fn require(&self, capability: &str) -> Result<(), CapabilityError> {
        if self.allows(capability) {
            Ok(())
        } else {
            Err(CapabilityError::Denied(capability.to_owned()))
        }
    }
    pub fn grant(mut self, capability: impl Into<String>) -> Self {
        self.names.insert(capability.into());
        self
    }
}

/// A reservation or settled charge for a node or nested run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResourceCost {
    pub bytes: u64,
    pub external_calls: u32,
    pub cost_micros: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BudgetSnapshot {
    pub max_steps: u32,
    pub consumed_steps: u32,
    pub max_wall_time_ms: u64,
    pub consumed_wall_time_ms: u64,
    #[serde(default)]
    pub max_concurrency: u32,
    #[serde(default)]
    pub active_concurrency: u32,
    #[serde(default)]
    pub max_bytes: u64,
    #[serde(default)]
    pub consumed_bytes: u64,
    #[serde(default)]
    pub max_external_calls: u32,
    #[serde(default)]
    pub consumed_external_calls: u32,
    #[serde(default)]
    pub max_cost_micros: u64,
    #[serde(default)]
    pub consumed_cost_micros: u64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CapabilityError {
    #[error("capability denied: {0}")]
    Denied(String),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum BudgetError {
    #[error("step budget exhausted")]
    StepsExhausted,
    #[error("wall-time budget exhausted")]
    WallTimeExhausted,
    #[error("concurrency budget exhausted")]
    ConcurrencyExhausted,
    #[error("byte budget exhausted")]
    BytesExhausted,
    #[error("external call budget exhausted")]
    ExternalCallsExhausted,
    #[error("cost budget exhausted")]
    CostExhausted,
}

impl BudgetSnapshot {
    pub fn new(max_steps: u32, max_wall_time_ms: u64) -> Self {
        Self {
            max_steps,
            consumed_steps: 0,
            max_wall_time_ms,
            consumed_wall_time_ms: 0,
            max_concurrency: 1,
            active_concurrency: 0,
            max_bytes: u64::MAX,
            consumed_bytes: 0,
            max_external_calls: u32::MAX,
            consumed_external_calls: 0,
            max_cost_micros: u64::MAX,
            consumed_cost_micros: 0,
        }
    }

    pub fn consume_step(&mut self) -> Result<(), BudgetError> {
        if self.consumed_steps >= self.max_steps {
            return Err(BudgetError::StepsExhausted);
        }
        self.consumed_steps = self.consumed_steps.saturating_add(1);
        Ok(())
    }

    pub fn consume_wall_time(&mut self, elapsed_ms: u64) -> Result<(), BudgetError> {
        consume_u64_budget(
            &mut self.consumed_wall_time_ms,
            self.max_wall_time_ms,
            elapsed_ms,
            BudgetError::WallTimeExhausted,
        )
    }

    pub fn steps_remaining(&self) -> u32 {
        self.max_steps.saturating_sub(self.consumed_steps)
    }

    pub fn reserve_concurrency(&mut self) -> Result<(), BudgetError> {
        if self.max_concurrency == 0 || self.active_concurrency >= self.max_concurrency {
            return Err(BudgetError::ConcurrencyExhausted);
        }
        self.active_concurrency = self.active_concurrency.saturating_add(1);
        Ok(())
    }

    pub fn release_concurrency(&mut self) {
        self.active_concurrency = self.active_concurrency.saturating_sub(1);
    }

    pub fn consume_bytes(&mut self, bytes: u64) -> Result<(), BudgetError> {
        consume_u64_budget(
            &mut self.consumed_bytes,
            self.max_bytes,
            bytes,
            BudgetError::BytesExhausted,
        )
    }

    pub fn consume_external_call(&mut self) -> Result<(), BudgetError> {
        if self.consumed_external_calls >= self.max_external_calls {
            return Err(BudgetError::ExternalCallsExhausted);
        }
        self.consumed_external_calls = self.consumed_external_calls.saturating_add(1);
        Ok(())
    }

    pub fn consume_cost(&mut self, micros: u64) -> Result<(), BudgetError> {
        consume_u64_budget(
            &mut self.consumed_cost_micros,
            self.max_cost_micros,
            micros,
            BudgetError::CostExhausted,
        )
    }
}

/// Accumulate a bounded `u64` budget without allowing arithmetic overflow to
/// turn an exhausted budget into a successful one. A non-overflowing
/// over-limit value is retained for diagnostics, preserving monotonic usage.
fn consume_u64_budget(
    consumed: &mut u64,
    maximum: u64,
    amount: u64,
    exhausted: BudgetError,
) -> Result<(), BudgetError> {
    if *consumed > maximum {
        return Err(exhausted);
    }
    let Some(next) = consumed.checked_add(amount) else {
        *consumed = maximum;
        return Err(exhausted);
    };
    if next > maximum {
        *consumed = next;
        return Err(exhausted);
    }
    *consumed = next;
    Ok(())
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TraceContext {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunState {
    pub value: OrchestrationValue,
    pub version: u64,
    pub updated_by: Option<NodeId>,
}

impl RunState {
    pub fn new(value: OrchestrationValue) -> Self {
        Self {
            value,
            version: 0,
            updated_by: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodeContext {
    pub application_id: String,
    pub runtime_id: String,
    pub flow_version: FlowVersion,
    pub tenant_id: String,
    pub run_id: RunId,
    pub node_id: NodeId,
    pub step_id: StepId,
    pub attempt: u32,
    pub input: OrchestrationValue,
    pub state: RunState,
    pub metadata: Metadata,
    #[serde(default)]
    pub capabilities: CapabilitySet,
    #[serde(default)]
    pub budget: BudgetSnapshot,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WaitHandle {
    pub key: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SuspendReason {
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodeFailure {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum NodeOutcome {
    Completed {
        output: OrchestrationValue,
        state_patch: Option<StatePatch>,
    },
    Waiting(WaitHandle),
    Suspended(SuspendReason),
    Failed(NodeFailure),
    /// The side effect may have been accepted remotely, but its result is not
    /// known. Durable applications must reconcile this operation by idempotency
    /// key before retrying it.
    Unknown {
        operation_id: String,
        reason: String,
    },
    Cancelled,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_and_budget_are_explicit_contracts() {
        let capabilities = CapabilitySet::default().grant("workflow.execute");
        assert!(capabilities.require("workflow.execute").is_ok());
        assert_eq!(
            capabilities.require("provider.call"),
            Err(CapabilityError::Denied("provider.call".into()))
        );
        let mut budget = BudgetSnapshot::new(2, 10);
        assert!(budget.consume_step().is_ok());
        assert!(budget.consume_step().is_ok());
        assert_eq!(budget.steps_remaining(), 0);
        assert_eq!(budget.consume_step(), Err(BudgetError::StepsExhausted));
        assert_eq!(
            budget.consume_wall_time(11),
            Err(BudgetError::WallTimeExhausted)
        );
    }

    #[test]
    fn u64_budget_overflow_is_exhausted_and_monotonic() {
        let mut budget = BudgetSnapshot::new(1, u64::MAX);
        budget.consumed_wall_time_ms = u64::MAX - 1;
        assert_eq!(
            budget.consume_wall_time(2),
            Err(BudgetError::WallTimeExhausted)
        );
        assert_eq!(budget.consumed_wall_time_ms, u64::MAX);

        budget.max_bytes = u64::MAX;
        budget.consumed_bytes = u64::MAX - 1;
        assert_eq!(budget.consume_bytes(2), Err(BudgetError::BytesExhausted));
        assert_eq!(budget.consumed_bytes, u64::MAX);

        budget.max_cost_micros = u64::MAX;
        budget.consumed_cost_micros = u64::MAX - 1;
        assert_eq!(budget.consume_cost(2), Err(BudgetError::CostExhausted));
        assert_eq!(budget.consumed_cost_micros, u64::MAX);
    }
}
