use crate::{EffectClass, ToolDefinition, ToolError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;

/// A caller-owned capability boundary for Agent operations.
///
/// An empty allow-list means that no named operation is implicitly trusted.
/// This keeps policy construction explicit for hosts that expose tools or
/// providers to a script or remote client.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityPolicy {
    pub network: bool,
    pub filesystem: bool,
    pub media: bool,
    pub allowed_tools: BTreeSet<String>,
    pub allowed_providers: BTreeSet<String>,
}

impl CapabilityPolicy {
    pub fn allows_tool(&self, tool: &ToolDefinition) -> bool {
        (self.allowed_tools.is_empty() || self.allowed_tools.contains(&tool.name))
            && (!tool.capabilities.network || self.network)
            && (!tool.capabilities.filesystem || self.filesystem)
            && (!tool.capabilities.media || self.media)
    }

    pub fn allows_provider(&self, provider: &str) -> bool {
        self.allowed_providers.contains(provider)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageBudget {
    pub max_calls: u64,
    pub max_input_tokens: u64,
    pub max_output_tokens: u64,
    pub max_bytes: u64,
    pub max_cost_micros: u64,
}

impl Default for UsageBudget {
    fn default() -> Self {
        Self {
            max_calls: 1_000,
            max_input_tokens: 1_000_000,
            max_output_tokens: 1_000_000,
            max_bytes: 64 * 1024 * 1024,
            max_cost_micros: 10_000_000,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageTotals {
    pub calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub bytes: u64,
    pub cost_micros: u64,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BudgetError {
    #[error("usage budget exceeded for {0}")]
    Exceeded(&'static str),
}

impl UsageTotals {
    pub fn charge(
        &mut self,
        budget: UsageBudget,
        input_tokens: u64,
        output_tokens: u64,
        bytes: u64,
        cost_micros: u64,
    ) -> Result<(), BudgetError> {
        let next = Self {
            calls: self.calls.saturating_add(1),
            input_tokens: self.input_tokens.saturating_add(input_tokens),
            output_tokens: self.output_tokens.saturating_add(output_tokens),
            bytes: self.bytes.saturating_add(bytes),
            cost_micros: self.cost_micros.saturating_add(cost_micros),
        };
        if next.calls > budget.max_calls {
            return Err(BudgetError::Exceeded("calls"));
        }
        if next.input_tokens > budget.max_input_tokens {
            return Err(BudgetError::Exceeded("input_tokens"));
        }
        if next.output_tokens > budget.max_output_tokens {
            return Err(BudgetError::Exceeded("output_tokens"));
        }
        if next.bytes > budget.max_bytes {
            return Err(BudgetError::Exceeded("bytes"));
        }
        if next.cost_micros > budget.max_cost_micros {
            return Err(BudgetError::Exceeded("cost_micros"));
        }
        *self = next;
        Ok(())
    }
}

pub fn validate_tool_effect(
    tool: &ToolDefinition,
    has_idempotency_key: bool,
) -> Result<(), ToolError> {
    if matches!(tool.effect_class, EffectClass::NonIdempotentWrite) && !has_idempotency_key {
        return Err(ToolError::InvalidInput(
            "non-idempotent tools require an idempotency key".into(),
        ));
    }
    Ok(())
}
