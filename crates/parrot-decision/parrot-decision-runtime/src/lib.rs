//! Decision application adapters for the orchestration runtime.

use async_trait::async_trait;
use parrot_decision_core::RuleSet;
use parrot_orchestration_core::{NodeOutcome, NodeSpec};
use parrot_orchestration_runtime::{NodeError, NodeExecutor};
use std::sync::Arc;

pub struct DecisionNodeExecutor {
    rules: Arc<RuleSet>,
}

impl DecisionNodeExecutor {
    pub fn new(rules: RuleSet) -> Result<Self, parrot_decision_core::DecisionError> {
        rules.validate()?;
        Ok(Self {
            rules: Arc::new(rules),
        })
    }

    pub fn rules(&self) -> &RuleSet {
        &self.rules
    }
}

#[async_trait]
impl NodeExecutor for DecisionNodeExecutor {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: parrot_orchestration_core::NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let result = self
            .rules
            .evaluate(&context.input)
            .map_err(|error| NodeError::Failed(error.to_string()))?;
        Ok(NodeOutcome::Completed {
            output: result.output,
            state_patch: None,
        })
    }
}
