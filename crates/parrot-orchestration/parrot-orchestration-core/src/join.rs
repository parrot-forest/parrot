use crate::{FlowDefinition, FlowError, NodeSpec, OrchestrationValue as V, TransitionCondition};
use std::collections::BTreeMap;

const KEY: &str = "parrot.join.v1";

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum JoinPolicy {
    All,
    Any,
    Quorum { required: u32 },
    FirstSuccessful,
    Custom { reducer_id: String },
}

impl JoinPolicy {
    /// None means the node needs all its predecessors to settle.
    pub fn threshold(&self) -> Option<usize> {
        match self {
            Self::Any | Self::FirstSuccessful => Some(1),
            Self::Quorum { required } => Some(*required as usize),
            Self::All | Self::Custom { .. } => None,
        }
    }
    pub fn accepts_branch_failure(&self) -> bool {
        matches!(self, Self::FirstSuccessful | Self::Quorum { .. })
    }
}

impl NodeSpec {
    pub fn with_join_policy(mut self, policy: JoinPolicy) -> Result<Self, FlowError> {
        let value = match policy {
            JoinPolicy::All => V::text("all"),
            JoinPolicy::Any => V::text("any"),
            JoinPolicy::FirstSuccessful => V::text("first-successful"),
            JoinPolicy::Quorum { required } => V::Map(BTreeMap::from([(
                "required".into(),
                V::Integer(required.into()),
            )])),
            JoinPolicy::Custom { reducer_id } => {
                V::Map(BTreeMap::from([("reducer_id".into(), V::Text(reducer_id))]))
            }
        };
        self.metadata.insert(KEY.into(), value);
        self.join_policy()?;
        Ok(self)
    }

    pub fn join_policy(&self) -> Result<Option<JoinPolicy>, FlowError> {
        let invalid = || FlowError::InvalidJoin(self.id.clone());
        Ok(Some(match self.metadata.get(KEY) {
            None => return Ok(None),
            Some(V::Text(tag)) if tag == "all" => JoinPolicy::All,
            Some(V::Text(tag)) if tag == "any" => JoinPolicy::Any,
            Some(V::Text(tag)) if tag == "first-successful" => JoinPolicy::FirstSuccessful,
            Some(V::Map(map)) if map.len() == 1 => {
                match (map.get("required"), map.get("reducer_id")) {
                    (Some(V::Integer(n)), None) if *n > 0 => JoinPolicy::Quorum {
                        required: u32::try_from(*n).map_err(|_| invalid())?,
                    },
                    (None, Some(V::Text(id))) if !id.is_empty() && id.trim() == id => {
                        JoinPolicy::Custom {
                            reducer_id: id.clone(),
                        }
                    }
                    _ => return Err(invalid()),
                }
            }
            _ => return Err(invalid()),
        }))
    }
}

impl FlowDefinition {
    pub(crate) fn validate_joins(&self) -> Result<(), FlowError> {
        for node in &self.nodes {
            let Some(policy) = node.join_policy()? else {
                continue;
            };
            let mut count = 0;
            for edge in self.transitions.iter().filter(|e| e.to == node.id) {
                if matches!(
                    edge.condition.predicate(),
                    TransitionCondition::RetryOnFailure { .. }
                ) || (edge.condition.is_failure() && policy.accepts_branch_failure())
                {
                    return Err(FlowError::InvalidJoin(node.id.clone()));
                }
                count += 1;
            }
            // A loop needs per-iteration branch identities. Never reuse a
            // sealed decision for the next visit to a cyclic node.
            if count < 2
                || self.policies.allow_cycles
                || policy.threshold().is_some_and(|k| k > count)
            {
                return Err(FlowError::InvalidJoin(node.id.clone()));
            }
        }
        Ok(())
    }
}
