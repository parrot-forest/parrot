use crate::{CapabilitySet, OrchestrationValue, SchemaDescriptor};
use std::collections::{BTreeMap, BTreeSet};

pub type FlowId = String;
pub type FlowVersion = u64;
pub type NodeTypeId = String;

const FAILURE_POLICY: &str = "parrot.failure.v1";

/// Disposition of confirmed business failures after local retries.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EdgeErrorPolicy {
    StopRun,
    RouteTo { node_id: String },
    Ignore,
    MarkUnknown,
}

impl NodeSpec {
    /// RouteTo is represented by the existing OnFailure edge in the graph.
    pub fn failure_policy(&self) -> Result<Option<EdgeErrorPolicy>, FlowError> {
        match self.metadata.get(FAILURE_POLICY) {
            None => Ok(None),
            Some(OrchestrationValue::Text(tag)) => match tag.as_str() {
                "stop" => Ok(Some(EdgeErrorPolicy::StopRun)),
                "ignore" => Ok(Some(EdgeErrorPolicy::Ignore)),
                "unknown" => Ok(Some(EdgeErrorPolicy::MarkUnknown)),
                _ => Err(FlowError::InvalidFailurePolicy(self.id.clone())),
            },
            _ => Err(FlowError::InvalidFailurePolicy(self.id.clone())),
        }
    }
}

impl FlowDefinition {
    /// Select one failure disposition per source. This builder does not
    /// silently replace retry or recovery edges supplied by the host.
    pub fn with_error_policy(
        mut self,
        source: &str,
        policy: EdgeErrorPolicy,
    ) -> Result<Self, FlowError> {
        let node = self
            .nodes
            .iter_mut()
            .find(|n| n.id == source)
            .ok_or_else(|| FlowError::UnknownNode(source.into()))?;
        if node.failure_policy()?.is_some()
            || self
                .transitions
                .iter()
                .any(|e| e.from == source && e.condition.is_failure())
        {
            return Err(FlowError::AmbiguousFailureRoute(source.into()));
        }
        let tag = match policy {
            EdgeErrorPolicy::RouteTo { node_id } => {
                if self.node(&node_id).is_none() {
                    return Err(FlowError::UnknownNode(node_id));
                }
                self.transitions.push(TransitionSpec {
                    from: source.into(),
                    to: node_id,
                    condition: TransitionCondition::OnFailure,
                });
                return Ok(self);
            }
            EdgeErrorPolicy::StopRun => "stop",
            EdgeErrorPolicy::Ignore => "ignore",
            EdgeErrorPolicy::MarkUnknown => "unknown",
        };
        node.metadata
            .insert(FAILURE_POLICY.into(), OrchestrationValue::text(tag));
        Ok(self)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ExecutionProfile {
    #[default]
    Inline,
    TokioTask {
        pool: String,
    },
    ParrotActor {
        runtime_id: String,
    },
    DedicatedActorRuntime {
        runtime_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NodeSpec {
    pub id: String,
    pub kind: NodeTypeId,
    pub version: String,
    pub input_schema: SchemaDescriptor,
    pub output_schema: SchemaDescriptor,
    pub config: OrchestrationValue,
    pub execution: ExecutionProfile,
    pub timeout_ms: Option<u64>,
    pub max_attempts: u32,
    #[serde(default)]
    pub required_capabilities: CapabilitySet,
    pub metadata: BTreeMap<String, OrchestrationValue>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum TransitionCondition {
    Always,
    OutputEquals(OrchestrationValue),
    OutputExists,
    StateEquals {
        path: String,
        value: OrchestrationValue,
    },
    StateExists {
        path: String,
    },
    EventAccepted {
        event_type: String,
    },
    /// Selected only for a confirmed failure after local retries are exhausted.
    OnFailure,
    /// A fresh attempt receives the original input after a confirmed failure.
    RetryOnFailure {
        attempt: u32,
        backoff_ms: u64,
    },
    /// Appended to preserve existing variant indices. Nesting is invalid.
    Prioritized {
        priority: u32,
        when: Box<TransitionCondition>,
    },
}

impl TransitionCondition {
    /// Evaluate a successful step using its post-patch state and its own
    /// accepted event. Neither an earlier receipt nor an output is an event.
    pub fn matches_success(
        &self,
        output: &OrchestrationValue,
        state: &OrchestrationValue,
        event: Option<&str>,
    ) -> bool {
        match self.predicate() {
            Self::Prioritized { .. } => false,
            Self::Always => true,
            Self::OutputEquals(expected) => expected == output,
            Self::OutputExists => !matches!(output, OrchestrationValue::Null),
            Self::StateEquals { path, value } => state.at_pointer(path) == Some(value),
            Self::StateExists { path } => state.at_pointer(path).is_some(),
            Self::EventAccepted { event_type } => event == Some(event_type.as_str()),
            Self::OnFailure | Self::RetryOnFailure { .. } => false,
        }
    }

    pub fn is_failure(&self) -> bool {
        matches!(
            self.predicate(),
            Self::OnFailure | Self::RetryOnFailure { .. }
        )
    }

    pub fn predicate(&self) -> &Self {
        match self {
            Self::Prioritized { when, .. } => when,
            other => other,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TransitionSpec {
    pub from: String,
    pub to: String,
    pub condition: TransitionCondition,
}

impl TransitionSpec {
    /// Lower numbers dispatch first. This does not suppress other matching edges.
    pub fn with_priority(mut self, priority: u32) -> Self {
        match &mut self.condition {
            TransitionCondition::Prioritized {
                priority: current, ..
            } => *current = priority,
            _ => {
                self.condition = TransitionCondition::Prioritized {
                    priority,
                    when: Box::new(self.condition),
                }
            }
        }
        self
    }

    pub fn priority(&self) -> Option<u32> {
        match self.condition {
            TransitionCondition::Prioritized { priority, .. } => Some(priority),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionPolicies {
    pub max_steps: u32,
    pub max_wall_time_ms: u64,
    pub allow_cycles: bool,
}

impl Default for ExecutionPolicies {
    fn default() -> Self {
        Self {
            max_steps: 1_000,
            max_wall_time_ms: 60_000,
            allow_cycles: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FlowDefinition {
    pub id: FlowId,
    pub version: FlowVersion,
    pub input_schema: SchemaDescriptor,
    pub state_schema: SchemaDescriptor,
    pub output_schema: SchemaDescriptor,
    pub nodes: Vec<NodeSpec>,
    pub transitions: Vec<TransitionSpec>,
    pub policies: ExecutionPolicies,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StatePatch {
    pub value: OrchestrationValue,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FlowError {
    #[error("flow id must not be empty")]
    EmptyId,
    #[error("flow version must be non-zero")]
    ZeroVersion,
    #[error("flow must contain at least one node")]
    EmptyNodes,
    #[error("duplicate node id {0}")]
    DuplicateNode(String),
    #[error("node id must not be empty")]
    EmptyNodeId,
    #[error("node kind must not be empty")]
    EmptyNodeKind,
    #[error("node {0} requires a nonempty version")]
    EmptyNodeVersion(String),
    #[error("node {0} timeout must be positive")]
    ZeroTimeout(String),
    #[error("node {0} must allow at least one attempt")]
    ZeroAttempts(String),
    #[error("node {node} has invalid retry policy: {reason}")]
    InvalidRetry { node: String, reason: String },
    #[error("unknown node {0}")]
    UnknownNode(String),
    #[error("duplicate transition {from}->{to}")]
    DuplicateTransition { from: String, to: String },
    #[error("node {0} has multiple failure routes")]
    AmbiguousFailureRoute(String),
    #[error("node {0} has an invalid failure policy")]
    InvalidFailurePolicy(String),
    #[error("node {0} has an invalid resource request")]
    InvalidResource(String),
    #[error("invalid condition on edge {from}->{to}")]
    InvalidCondition { from: String, to: String },
    #[error("duplicate outgoing priority {priority} at {from}")]
    DuplicatePriority { from: String, priority: u32 },
    #[error("invalid retry edge from {0}")]
    InvalidRetryEdge(String),
    #[error("cycles are not allowed")]
    Cycle,
    #[error("cycle bypasses all declared loop headers")]
    UnboundedLoop,
    #[error("invalid join policy or predecessor set at {0}")]
    InvalidJoin(String),
    #[error("invalid or misplaced loop policy on node {0}")]
    InvalidLoop(String),
    #[error("max steps must be non-zero")]
    ZeroStepBudget,
    #[error("max wall time must be non-zero")]
    ZeroWallTimeBudget,
    #[error("node {0} is not reachable from any entry node")]
    UnreachableNode(String),
    #[error("node {node} has an invalid execution profile: {reason}")]
    InvalidExecutionProfile { node: String, reason: String },
}

impl FlowDefinition {
    pub fn validate(&self) -> Result<(), FlowError> {
        if self.id.trim().is_empty() {
            return Err(FlowError::EmptyId);
        }
        if self.version == 0 {
            return Err(FlowError::ZeroVersion);
        }
        if self.nodes.is_empty() {
            return Err(FlowError::EmptyNodes);
        }
        if self.policies.max_steps == 0 {
            return Err(FlowError::ZeroStepBudget);
        }
        if self.policies.max_wall_time_ms == 0 {
            return Err(FlowError::ZeroWallTimeBudget);
        }
        for node in &self.nodes {
            if node.id.trim().is_empty() {
                return Err(FlowError::EmptyNodeId);
            }
            if node.kind.trim().is_empty() {
                return Err(FlowError::EmptyNodeKind);
            }
            if node.version.trim().is_empty() {
                return Err(FlowError::EmptyNodeVersion(node.id.clone()));
            }
            if node.timeout_ms == Some(0) {
                return Err(FlowError::ZeroTimeout(node.id.clone()));
            }
            if node.max_attempts == 0 {
                return Err(FlowError::ZeroAttempts(node.id.clone()));
            }
            node.retry_policy()?;
            node.resource_request()?;
            match &node.execution {
                ExecutionProfile::TokioTask { pool } if pool.trim().is_empty() => {
                    return Err(FlowError::InvalidExecutionProfile {
                        node: node.id.clone(),
                        reason: "TokioTask requires a pool name".into(),
                    })
                }
                ExecutionProfile::ParrotActor { runtime_id }
                | ExecutionProfile::DedicatedActorRuntime { runtime_id }
                    if runtime_id.trim().is_empty() =>
                {
                    return Err(FlowError::InvalidExecutionProfile {
                        node: node.id.clone(),
                        reason: "Actor profile requires a runtime id".into(),
                    })
                }
                _ => {}
            }
        }
        let ids = self
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<BTreeSet<_>>();
        if ids.len() != self.nodes.len() {
            let mut seen = BTreeSet::new();
            for node in &self.nodes {
                if !seen.insert(&node.id) {
                    return Err(FlowError::DuplicateNode(node.id.clone()));
                }
            }
        }
        let mut edges = BTreeSet::new();
        let mut failure_routes = BTreeSet::new();
        for node in &self.nodes {
            if node.failure_policy()?.is_some() {
                failure_routes.insert(&node.id);
            }
        }
        let mut priorities = BTreeSet::new();
        for transition in &self.transitions {
            if let Some(priority) = transition.priority() {
                if !priorities.insert((&transition.from, priority)) {
                    return Err(FlowError::DuplicatePriority {
                        from: transition.from.clone(),
                        priority,
                    });
                }
            }
            let valid = match transition.condition.predicate() {
                TransitionCondition::Prioritized { .. } => false,
                TransitionCondition::StateEquals { path, .. }
                | TransitionCondition::StateExists { path } => {
                    OrchestrationValue::valid_pointer(path)
                }
                TransitionCondition::EventAccepted { event_type } => {
                    !event_type.trim().is_empty() && !event_type.chars().any(char::is_control)
                }
                _ => true,
            };
            if !valid {
                return Err(FlowError::InvalidCondition {
                    from: transition.from.clone(),
                    to: transition.to.clone(),
                });
            }
            if !ids.contains(transition.from.as_str()) {
                return Err(FlowError::UnknownNode(transition.from.clone()));
            }
            if !ids.contains(transition.to.as_str()) {
                return Err(FlowError::UnknownNode(transition.to.clone()));
            }
            if !edges.insert((transition.from.clone(), transition.to.clone())) {
                return Err(FlowError::DuplicateTransition {
                    from: transition.from.clone(),
                    to: transition.to.clone(),
                });
            }
            if let TransitionCondition::RetryOnFailure {
                attempt,
                backoff_ms,
            } = *transition.condition.predicate()
            {
                let previous = self
                    .transitions
                    .iter()
                    .find_map(|edge| match *edge.condition.predicate() {
                        TransitionCondition::RetryOnFailure { attempt, .. }
                            if edge.to == transition.from =>
                        {
                            Some(attempt)
                        }
                        _ => None,
                    })
                    .unwrap_or(1);
                if previous.checked_add(1) != Some(attempt)
                    || attempt > self.policies.max_steps
                    || backoff_ms >= self.policies.max_wall_time_ms
                    || backoff_ms > i64::MAX as u64
                    || self.policies.allow_cycles
                    || self
                        .transitions
                        .iter()
                        .filter(|edge| edge.to == transition.to)
                        .count()
                        != 1
                {
                    return Err(FlowError::InvalidRetryEdge(transition.from.clone()));
                }
            }
            if transition.condition.is_failure() && !failure_routes.insert(&transition.from) {
                return Err(FlowError::AmbiguousFailureRoute(transition.from.clone()));
            }
        }
        self.validate_loops()?;
        self.validate_joins()?;
        let entries = self.entry_nodes();
        // A fully cyclic definition has no graph-theoretic zero-incoming
        // vertex. Runtime admission still requires an explicit entry node,
        // while validation keeps legacy cycle definitions loadable so a host
        // can attach its entry policy before constructing a runtime.
        if entries.is_empty() && self.policies.allow_cycles {
            return Ok(());
        }
        let mut reachable = BTreeSet::new();
        let mut pending = entries
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>();
        while let Some(id) = pending.pop() {
            if !reachable.insert(id) {
                continue;
            }
            pending.extend(
                self.transitions
                    .iter()
                    .filter(|edge| edge.from == id)
                    .map(|edge| edge.to.as_str()),
            );
        }
        if let Some(node) = self
            .nodes
            .iter()
            .find(|node| !reachable.contains(node.id.as_str()))
        {
            return Err(FlowError::UnreachableNode(node.id.clone()));
        }
        Ok(())
    }

    pub fn entry_nodes(&self) -> Vec<&NodeSpec> {
        let incoming = self
            .transitions
            .iter()
            .map(|edge| edge.to.as_str())
            .collect::<BTreeSet<_>>();
        self.nodes
            .iter()
            .filter(|node| !incoming.contains(node.id.as_str()))
            .collect()
    }

    pub fn node(&self, id: &str) -> Option<&NodeSpec> {
        self.nodes.iter().find(|node| node.id == id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SchemaDescriptor, SchemaKind, SchemaSource};

    fn schema() -> SchemaDescriptor {
        SchemaDescriptor {
            id: "any".into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn node(id: &str) -> NodeSpec {
        NodeSpec {
            id: id.into(),
            kind: "memory".into(),
            version: "1".into(),
            input_schema: schema(),
            output_schema: schema(),
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        }
    }

    fn flow(nodes: Vec<NodeSpec>, transitions: Vec<TransitionSpec>) -> FlowDefinition {
        FlowDefinition {
            id: "flow".into(),
            version: 1,
            input_schema: schema(),
            state_schema: schema(),
            output_schema: schema(),
            nodes,
            transitions,
            policies: ExecutionPolicies::default(),
        }
    }

    #[test]
    fn state_pointer_preserves_native_values_and_null() {
        use OrchestrationValue as V;
        let state = V::Map(BTreeMap::from([
            ("".into(), V::Null),
            ("a/b".into(), V::List(vec![V::Bytes(vec![1]), V::Null])),
            ("~1".into(), V::Bool(true)),
        ]));
        assert_eq!(state.at_pointer(""), Some(&state));
        assert_eq!(state.at_pointer("/"), Some(&V::Null));
        assert_eq!(state.at_pointer("/~01"), Some(&V::Bool(true)));
        assert_eq!(state.at_pointer("/a~1b/0"), Some(&V::Bytes(vec![1])));
        assert_eq!(state.at_pointer("/a~1b/1"), Some(&V::Null));
        for path in [
            "a/b",
            "/~",
            "/~2",
            "/a~1b/00",
            "/a~1b/2",
            "/a~1b/0/0",
            "/a~1b/-",
            "/a~1b/+1",
            "/a~1b/\u{661}",
            "/a~1b/18446744073709551616",
        ] {
            assert_eq!(state.at_pointer(path), None, "{path}");
        }
        for (path, expected) in [("/", true), ("/absent", false)] {
            let condition = TransitionCondition::StateEquals {
                path: path.into(),
                value: V::Null,
            };
            assert_eq!(condition.matches_success(&V::Null, &state, None), expected);
        }
    }

    #[test]
    fn priority_keeps_legacy_edge_encoding_and_failure_predicates() {
        let old = serde_json::json!({"from":"a", "to":"b", "condition":"OnFailure"});
        let edge: TransitionSpec = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(edge.priority(), None);
        assert_eq!(serde_json::to_value(&edge).unwrap(), old);
        let ranked = edge.with_priority(0);
        let decoded: TransitionSpec =
            serde_json::from_slice(&serde_json::to_vec(&ranked).unwrap()).unwrap();
        assert_eq!(decoded, ranked);
        assert!(decoded.condition.is_failure());
        let mut definition = flow(vec![node("a"), node("b")], vec![decoded]);
        definition.transitions[0].condition = TransitionCondition::Prioritized {
            priority: 1,
            when: Box::new(TransitionCondition::RetryOnFailure {
                attempt: 3,
                backoff_ms: 0,
            }),
        };
        assert!(matches!(
            definition.validate(),
            Err(FlowError::InvalidRetryEdge(_))
        ));
    }

    #[test]
    fn priority_validates_predicate_and_scope() {
        let edge = |to: &str| TransitionSpec {
            from: "a".into(),
            to: to.into(),
            condition: TransitionCondition::Always,
        };
        let mut f = flow(
            vec![node("a"), node("b"), node("c")],
            vec![edge("b").with_priority(1), edge("c").with_priority(1)],
        );
        assert!(matches!(
            f.validate(),
            Err(FlowError::DuplicatePriority { .. })
        ));
        f.transitions[1] = edge("c").with_priority(1).with_priority(2);
        assert_eq!(f.transitions[1].priority(), Some(2));
        f.validate().unwrap();
        for when in [
            TransitionCondition::StateExists { path: "~".into() },
            edge("c").with_priority(3).condition,
        ] {
            f.transitions[1].condition = TransitionCondition::Prioritized {
                priority: 2,
                when: Box::new(when),
            };
            assert!(matches!(
                f.validate(),
                Err(FlowError::InvalidCondition { .. })
            ));
        }
    }

    #[test]
    fn invalid_state_and_event_edges_are_rejected() {
        for condition in [
            TransitionCondition::StateExists { path: "a".into() },
            TransitionCondition::StateEquals {
                path: "/a~".into(),
                value: OrchestrationValue::Null,
            },
            TransitionCondition::EventAccepted {
                event_type: " ".into(),
            },
            TransitionCondition::EventAccepted {
                event_type: "ok\n".into(),
            },
        ] {
            let invalid = flow(
                vec![node("a"), node("b")],
                vec![TransitionSpec {
                    from: "a".into(),
                    to: "b".into(),
                    condition,
                }],
            );
            assert!(matches!(
                invalid.validate(),
                Err(FlowError::InvalidCondition { .. })
            ));
        }
    }

    #[test]
    fn rejects_invalid_node_contracts() {
        let mut empty_id = node("node");
        empty_id.id.clear();
        assert_eq!(
            flow(vec![empty_id], vec![]).validate(),
            Err(FlowError::EmptyNodeId)
        );
        let mut empty_kind = node("node");
        empty_kind.kind.clear();
        assert_eq!(
            flow(vec![empty_kind], vec![]).validate(),
            Err(FlowError::EmptyNodeKind)
        );
        let mut no_attempts = node("node");
        no_attempts.max_attempts = 0;
        assert_eq!(
            flow(vec![no_attempts], vec![]).validate(),
            Err(FlowError::ZeroAttempts("node".into()))
        );
    }

    #[test]
    fn rejects_cycles_by_default_and_allows_explicit_cycle_policy() {
        let mut cyclic = flow(
            vec![node("a"), node("b")],
            vec![
                TransitionSpec {
                    from: "a".into(),
                    to: "b".into(),
                    condition: TransitionCondition::Always,
                },
                TransitionSpec {
                    from: "b".into(),
                    to: "a".into(),
                    condition: TransitionCondition::Always,
                },
            ],
        );
        assert_eq!(cyclic.validate(), Err(FlowError::Cycle));
        cyclic.policies.allow_cycles = true;
        assert_eq!(cyclic.validate(), Err(FlowError::UnboundedLoop));
        cyclic.nodes[0] = node("a")
            .with_loop_policy(crate::LoopPolicy {
                max_iterations: 3,
                counter_key: "visits".into(),
                allow_reentry: false,
            })
            .unwrap();
        assert!(cyclic.validate().is_ok());
    }

    #[test]
    fn entry_nodes_are_stable_in_definition_order() {
        let flow = flow(vec![node("second"), node("first")], vec![]);
        assert_eq!(
            flow.entry_nodes()
                .into_iter()
                .map(|node| node.id.as_str())
                .collect::<Vec<_>>(),
            vec!["second", "first"]
        );
    }
}
