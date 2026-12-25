//! Deterministic decision contracts built on the orchestration value model.

use parrot_orchestration_core::{OrchestrationValue, SchemaDescriptor};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Predicate {
    Always,
    Equals {
        path: String,
        value: OrchestrationValue,
    },
    Exists {
        path: String,
    },
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Rule {
    pub id: String,
    pub priority: i32,
    pub predicate: Predicate,
    pub output: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RuleSet {
    pub id: String,
    pub version: String,
    pub input_schema: SchemaDescriptor,
    pub output_schema: SchemaDescriptor,
    pub rules: Vec<Rule>,
    pub default_output: OrchestrationValue,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RuleMatch {
    pub rule_id: String,
    pub priority: i32,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionExplanation {
    pub matched: Vec<RuleMatch>,
    pub evaluated_rules: Vec<String>,
    pub policy_version: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DecisionResult {
    pub output: OrchestrationValue,
    pub explanation: DecisionExplanation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConflictStrategy {
    HighestPriority,
    FirstMatch,
    Collect,
    ErrorOnTie,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DecisionError {
    #[error("decision id must not be empty")]
    EmptyId,
    #[error("decision version must not be empty")]
    EmptyVersion,
    #[error("rule id must not be empty")]
    EmptyRuleId,
    #[error("duplicate rule id {0}")]
    DuplicateRule(String),
    #[error("input validation failed: {0}")]
    InvalidInput(String),
    #[error("output validation failed: {0}")]
    InvalidOutput(String),
    #[error("decision has conflicting matches at priority {0}")]
    Conflict(i32),
}

impl RuleSet {
    pub fn validate(&self) -> Result<(), DecisionError> {
        if self.id.trim().is_empty() {
            return Err(DecisionError::EmptyId);
        }
        if self.version.trim().is_empty() {
            return Err(DecisionError::EmptyVersion);
        }
        let mut ids = std::collections::BTreeSet::new();
        for rule in &self.rules {
            if rule.id.trim().is_empty() {
                return Err(DecisionError::EmptyRuleId);
            }
            if !ids.insert(rule.id.clone()) {
                return Err(DecisionError::DuplicateRule(rule.id.clone()));
            }
        }
        Ok(())
    }

    pub fn evaluate(&self, input: &OrchestrationValue) -> Result<DecisionResult, DecisionError> {
        self.evaluate_with(input, ConflictStrategy::HighestPriority)
    }

    pub fn evaluate_with(
        &self,
        input: &OrchestrationValue,
        strategy: ConflictStrategy,
    ) -> Result<DecisionResult, DecisionError> {
        self.validate()?;
        self.input_schema
            .validate(input)
            .map_err(|error| DecisionError::InvalidInput(error.to_string()))?;
        let mut rules = self.rules.iter().collect::<Vec<_>>();
        rules.sort_by(|left, right| {
            right
                .priority
                .cmp(&left.priority)
                .then(left.id.cmp(&right.id))
        });
        let mut evaluated_rules = Vec::with_capacity(rules.len());
        let mut matched = Vec::new();
        let mut output = None;
        for rule in &rules {
            evaluated_rules.push(rule.id.clone());
            if predicate_matches(&rule.predicate, input) {
                matched.push(RuleMatch {
                    rule_id: rule.id.clone(),
                    priority: rule.priority,
                });
                if output.is_none() {
                    output = Some(rule.output.clone());
                }
            }
        }
        let output = match strategy {
            ConflictStrategy::HighestPriority | ConflictStrategy::FirstMatch => {
                output.unwrap_or_else(|| self.default_output.clone())
            }
            ConflictStrategy::Collect => {
                if matched.is_empty() {
                    self.default_output.clone()
                } else {
                    OrchestrationValue::List(
                        rules
                            .iter()
                            .filter(|rule| predicate_matches(&rule.predicate, input))
                            .map(|rule| rule.output.clone())
                            .collect(),
                    )
                }
            }
            ConflictStrategy::ErrorOnTie => {
                if matched.len() > 1 && matched[0].priority == matched[1].priority {
                    return Err(DecisionError::Conflict(matched[0].priority));
                }
                output.unwrap_or_else(|| self.default_output.clone())
            }
        };
        self.output_schema
            .validate(&output)
            .map_err(|error| DecisionError::InvalidOutput(error.to_string()))?;
        Ok(DecisionResult {
            output,
            explanation: DecisionExplanation {
                matched,
                evaluated_rules,
                policy_version: self.version.clone(),
            },
        })
    }
}

fn predicate_matches(predicate: &Predicate, input: &OrchestrationValue) -> bool {
    match predicate {
        Predicate::Always => true,
        Predicate::Equals { path, value } => value_at_path(input, path) == Some(value),
        Predicate::Exists { path } => value_at_path(input, path).is_some(),
        Predicate::All(predicates) => predicates
            .iter()
            .all(|predicate| predicate_matches(predicate, input)),
        Predicate::Any(predicates) => predicates
            .iter()
            .any(|predicate| predicate_matches(predicate, input)),
        Predicate::Not(predicate) => !predicate_matches(predicate, input),
    }
}

fn value_at_path<'a>(value: &'a OrchestrationValue, path: &str) -> Option<&'a OrchestrationValue> {
    if path.is_empty() {
        return Some(value);
    }
    let mut current = value;
    for segment in path.split('.') {
        let OrchestrationValue::Map(map) = current else {
            return None;
        };
        current = map.get(segment)?;
    }
    Some(current)
}

pub fn object(
    entries: impl IntoIterator<Item = (impl Into<String>, OrchestrationValue)>,
) -> OrchestrationValue {
    OrchestrationValue::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect::<BTreeMap<_, _>>(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{SchemaDescriptor, SchemaKind, SchemaSource};

    fn any(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    #[test]
    fn evaluates_highest_priority_rule_and_explains_matches() {
        let rules = RuleSet {
            id: "eligibility".into(),
            version: "2026-12-24".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![
                Rule {
                    id: "default".into(),
                    priority: 0,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("review"),
                },
                Rule {
                    id: "vip".into(),
                    priority: 10,
                    predicate: Predicate::Equals {
                        path: "customer.tier".into(),
                        value: OrchestrationValue::text("vip"),
                    },
                    output: OrchestrationValue::text("approve"),
                },
            ],
            default_output: OrchestrationValue::text("reject"),
        };
        let result = rules
            .evaluate(&object([(
                "customer",
                object([("tier", OrchestrationValue::text("vip"))]),
            )]))
            .unwrap();
        assert_eq!(result.output, OrchestrationValue::text("approve"));
        assert_eq!(result.explanation.matched[0].rule_id, "vip");
        assert_eq!(result.explanation.policy_version, "2026-12-24");
    }

    #[test]
    fn conflict_policy_is_explicit_and_deterministic() {
        let rules = RuleSet {
            id: "policy".into(),
            version: "v1".into(),
            input_schema: any("input"),
            output_schema: any("output"),
            rules: vec![
                Rule {
                    id: "a".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("a"),
                },
                Rule {
                    id: "b".into(),
                    priority: 1,
                    predicate: Predicate::Always,
                    output: OrchestrationValue::text("b"),
                },
            ],
            default_output: OrchestrationValue::text("default"),
        };
        assert!(matches!(
            rules.evaluate_with(&OrchestrationValue::Null, ConflictStrategy::ErrorOnTie),
            Err(DecisionError::Conflict(1))
        ));
        let collected = rules
            .evaluate_with(&OrchestrationValue::Null, ConflictStrategy::Collect)
            .unwrap();
        assert_eq!(
            collected.output,
            OrchestrationValue::List(vec![
                OrchestrationValue::text("a"),
                OrchestrationValue::text("b")
            ])
        );
    }
}
