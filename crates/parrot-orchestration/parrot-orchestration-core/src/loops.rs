use crate::{FlowDefinition, FlowError, NodeSpec, OrchestrationValue as Value};
use std::collections::{BTreeMap, BTreeSet};

const KEY: &str = "parrot.loop.v1";

/// Charge once per scheduled visit to this header, including its initial entry.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopPolicy {
    pub max_iterations: u32,
    pub counter_key: String,
    /// Allow a later visit from outside the header's strongly connected component.
    /// Internal back edges are always permitted within the iteration limit.
    pub allow_reentry: bool,
}

impl NodeSpec {
    pub fn with_loop_policy(mut self, policy: LoopPolicy) -> Result<Self, FlowError> {
        self.metadata.insert(
            KEY.into(),
            Value::Map(BTreeMap::from([
                (
                    "max_iterations".into(),
                    Value::Integer(policy.max_iterations.into()),
                ),
                ("counter_key".into(), Value::Text(policy.counter_key)),
                ("allow_reentry".into(), Value::Bool(policy.allow_reentry)),
            ])),
        );
        self.loop_policy()?;
        Ok(self)
    }

    pub fn loop_policy(&self) -> Result<Option<LoopPolicy>, FlowError> {
        let Some(value) = self.metadata.get(KEY) else {
            return Ok(None);
        };
        let invalid = || FlowError::InvalidLoop(self.id.clone());
        let Value::Map(map) = value else {
            return Err(invalid());
        };
        let (Some(Value::Integer(limit)), Some(Value::Text(key)), Some(Value::Bool(reentry))) = (
            map.get("max_iterations"),
            map.get("counter_key"),
            map.get("allow_reentry"),
        ) else {
            return Err(invalid());
        };
        let max_iterations = u32::try_from(*limit).map_err(|_| invalid())?;
        if max_iterations == 0 || key.trim().is_empty() || key.trim() != key || map.len() != 3 {
            return Err(invalid());
        }
        Ok(Some(LoopPolicy {
            max_iterations,
            counter_key: key.clone(),
            allow_reentry: *reentry,
        }))
    }
}

impl FlowDefinition {
    /// Every cycle must cross a declared header. Kahn's algorithm on the
    /// remaining vertices also catches cycles nested inside another loop.
    pub(crate) fn validate_loops(&self) -> Result<(), FlowError> {
        let mut indegree = BTreeMap::new();
        let mut outgoing: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        let mut keys = BTreeSet::new();
        let mut headers = Vec::new();
        for node in &self.nodes {
            if let Some(policy) = node.loop_policy()? {
                if !self.policies.allow_cycles || !keys.insert(policy.counter_key) {
                    return Err(FlowError::InvalidLoop(node.id.clone()));
                }
                headers.push(node.id.as_str());
            } else {
                indegree.insert(node.id.as_str(), 0usize);
            }
        }
        for edge in &self.transitions {
            outgoing.entry(&edge.from).or_default().push(&edge.to);
            if indegree.contains_key(edge.from.as_str()) {
                if let Some(n) = indegree.get_mut(edge.to.as_str()) {
                    *n += 1;
                }
            }
        }
        let mut ready: Vec<_> = indegree
            .iter()
            .filter_map(|(&id, &n)| (n == 0).then_some(id))
            .collect();
        let mut count = 0;
        while let Some(id) = ready.pop() {
            count += 1;
            for next in outgoing.get(id).into_iter().flatten() {
                if let Some(n) = indegree.get_mut(next) {
                    *n -= 1;
                    if *n == 0 {
                        ready.push(next);
                    }
                }
            }
        }
        if count != indegree.len() {
            return Err(if self.policies.allow_cycles {
                FlowError::UnboundedLoop
            } else {
                FlowError::Cycle
            });
        }
        for id in headers {
            let mut seen = BTreeSet::new();
            let mut pending = vec![id];
            while let Some(from) = pending.pop() {
                for &next in outgoing.get(from).into_iter().flatten() {
                    if seen.insert(next) {
                        pending.push(next);
                    }
                }
                if seen.contains(id) {
                    break;
                }
            }
            if !seen.contains(id) {
                return Err(FlowError::InvalidLoop(id.into()));
            }
        }
        Ok(())
    }
}
