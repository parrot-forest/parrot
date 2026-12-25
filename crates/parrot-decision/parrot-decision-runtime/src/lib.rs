//! Decision application adapters for the orchestration runtime.

use async_trait::async_trait;
use parrot_decision_core::{ConflictStrategy, DecisionResult, RuleSet};
use parrot_orchestration_core::{NodeOutcome, NodeSpec};
use parrot_orchestration_runtime::{NodeError, NodeExecutor};
use std::sync::Arc;

pub struct DecisionNodeExecutor {
    rules: Arc<RuleSet>,
    strategy: ConflictStrategy,
}

impl DecisionNodeExecutor {
    pub fn new(rules: RuleSet) -> Result<Self, parrot_decision_core::DecisionError> {
        rules.validate()?;
        Ok(Self {
            rules: Arc::new(rules),
            strategy: ConflictStrategy::HighestPriority,
        })
    }

    pub fn with_strategy(mut self, strategy: ConflictStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    pub fn strategy(&self) -> ConflictStrategy {
        self.strategy
    }

    pub fn evaluate(
        &self,
        input: &parrot_orchestration_core::OrchestrationValue,
    ) -> Result<DecisionResult, parrot_decision_core::DecisionError> {
        self.rules.evaluate_with(input, self.strategy)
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
            .evaluate(&context.input)
            .map_err(|error| NodeError::Failed(error.to_string()))?;
        Ok(NodeOutcome::Completed {
            output: result.output,
            state_patch: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_decision_core::{Predicate, Rule, RuleSet};
    use parrot_orchestration_core::{SchemaDescriptor, SchemaKind, SchemaSource};

    fn any_schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn rules() -> RuleSet {
        RuleSet {
            id: "policy".into(),
            version: "v1".into(),
            input_schema: any_schema("input"),
            output_schema: any_schema("output"),
            rules: vec![
                Rule {
                    id: "a".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: parrot_orchestration_core::OrchestrationValue::text("a"),
                },
                Rule {
                    id: "b".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: parrot_orchestration_core::OrchestrationValue::text("b"),
                },
            ],
            default_output: parrot_orchestration_core::OrchestrationValue::Null,
        }
    }

    #[test]
    fn executor_keeps_explicit_conflict_strategy() {
        let executor = DecisionNodeExecutor::new(rules())
            .unwrap()
            .with_strategy(ConflictStrategy::ErrorOnTie);
        assert_eq!(executor.strategy(), ConflictStrategy::ErrorOnTie);
        assert!(executor
            .evaluate(&parrot_orchestration_core::OrchestrationValue::Null)
            .is_err());
    }
}
