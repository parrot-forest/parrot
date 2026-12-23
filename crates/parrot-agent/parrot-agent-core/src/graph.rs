use crate::{AgentSchema, AgentValue, Metadata};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use thiserror::Error;

pub type GraphId = String;
pub type GraphVersion = u32;
pub type NodeId = String;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeKind {
    Rust,
    Actor,
    Provider,
    Tool,
    Subgraph,
    Transform,
    Join,
    HumanApproval,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EdgeCondition {
    Always,
    OnFailure,
    StatePathExists(String),
    StateEquals { path: String, value: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeDefinition {
    pub from: NodeId,
    pub to: NodeId,
    pub condition: EdgeCondition,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeDefinition {
    pub id: NodeId,
    pub kind: NodeKind,
    pub input_schema: AgentSchema,
    pub output_schema: AgentSchema,
    pub state_reads: Vec<String>,
    pub state_writes: Vec<String>,
    pub timeout_ms: Option<u64>,
    pub metadata: Metadata,
}

impl NodeDefinition {
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout_ms.map(Duration::from_millis)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphBudget {
    pub max_steps: u32,
    pub max_wall_time_ms: u64,
    pub max_input_bytes: usize,
}

impl Default for GraphBudget {
    fn default() -> Self {
        Self {
            max_steps: 256,
            max_wall_time_ms: 10 * 60 * 1000,
            max_input_bytes: 8 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GraphDefinition {
    pub id: GraphId,
    pub version: GraphVersion,
    pub input_schema: AgentSchema,
    pub state_schema: AgentSchema,
    pub output_schema: AgentSchema,
    pub nodes: Vec<NodeDefinition>,
    pub edges: Vec<EdgeDefinition>,
    pub budgets: GraphBudget,
    pub metadata: Metadata,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum GraphError {
    #[error("invalid graph structure: {0}")]
    Invalid(String),
    #[error("graph id is empty")]
    EmptyId,
    #[error("graph version must be greater than zero")]
    InvalidVersion,
    #[error("graph has no nodes")]
    EmptyNodes,
    #[error("duplicate node id {0}")]
    DuplicateNode(String),
    #[error("edge references unknown node {0}")]
    UnknownNode(String),
    #[error("graph must have exactly one entry node")]
    InvalidEntry,
    #[error("graph must have at least one terminal node")]
    NoTerminal,
}

impl GraphDefinition {
    pub fn validate(&self) -> Result<(), GraphError> {
        if self.id.trim().is_empty() {
            return Err(GraphError::EmptyId);
        }
        if self.version == 0 {
            return Err(GraphError::InvalidVersion);
        }
        if self.nodes.is_empty() {
            return Err(GraphError::EmptyNodes);
        }
        let mut ids = BTreeSet::new();
        for node in &self.nodes {
            if node.id.trim().is_empty() {
                return Err(GraphError::Invalid("empty node id".into()));
            }
            if !ids.insert(node.id.clone()) {
                return Err(GraphError::DuplicateNode(node.id.clone()));
            }
        }
        let mut incoming = BTreeMap::<&str, usize>::new();
        let mut outgoing = BTreeMap::<&str, usize>::new();
        for edge in &self.edges {
            if !ids.contains(&edge.from) {
                return Err(GraphError::UnknownNode(edge.from.clone()));
            }
            if !ids.contains(&edge.to) {
                return Err(GraphError::UnknownNode(edge.to.clone()));
            }
            *incoming.entry(&edge.to).or_default() += 1;
            *outgoing.entry(&edge.from).or_default() += 1;
        }
        if self
            .nodes
            .iter()
            .filter(|node| !incoming.contains_key(node.id.as_str()))
            .count()
            != 1
        {
            return Err(GraphError::InvalidEntry);
        }
        if self
            .nodes
            .iter()
            .filter(|node| !outgoing.contains_key(node.id.as_str()))
            .count()
            == 0
        {
            return Err(GraphError::NoTerminal);
        }
        let mut seen = BTreeSet::new();
        let mut stack = vec![self.entry().ok_or(GraphError::InvalidEntry)?];
        while let Some(n) = stack.pop() {
            if seen.insert(&n.id) {
                stack.extend(self.next_nodes(&n.id));
            }
        }
        if seen.len() != self.nodes.len() {
            return Err(GraphError::Invalid("unreachable component".into()));
        }
        for (i, edge) in self.edges.iter().enumerate() {
            if self.edges[..i].contains(edge) {
                return Err(GraphError::Invalid("duplicate edge".into()));
            }
        }
        Ok(())
    }
    pub fn entry(&self) -> Option<&NodeDefinition> {
        self.nodes
            .iter()
            .find(|node| !self.edges.iter().any(|edge| edge.to == node.id))
    }
    pub fn next_nodes<'a>(
        &'a self,
        node: &'a NodeId,
    ) -> impl Iterator<Item = &'a NodeDefinition> + 'a {
        self.edges
            .iter()
            .filter(move |edge| &edge.from == node)
            .filter_map(|edge| self.nodes.iter().find(|candidate| candidate.id == edge.to))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunState {
    pub value: AgentValue,
    pub version: u64,
    pub updated_by: Option<String>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum StateError {
    #[error("reducer requires a list")]
    ExpectedList,
    #[error("reducer requires a map")]
    ExpectedMap,
    #[error("numeric reducer requires numbers")]
    ExpectedNumber,
    #[error("state conflict at {0}")]
    Conflict(String),
}

pub trait StateReducer: Send + Sync {
    fn reduce(&self, current: &AgentValue, update: &AgentValue) -> Result<AgentValue, StateError>;
}

struct Replace;
impl StateReducer for Replace {
    fn reduce(&self, _current: &AgentValue, update: &AgentValue) -> Result<AgentValue, StateError> {
        Ok(update.clone())
    }
}
struct Append;
impl StateReducer for Append {
    fn reduce(&self, current: &AgentValue, update: &AgentValue) -> Result<AgentValue, StateError> {
        match (current, update) {
            (AgentValue::List(a), AgentValue::List(b)) => Ok(AgentValue::List(
                a.iter().cloned().chain(b.iter().cloned()).collect(),
            )),
            _ => Err(StateError::ExpectedList),
        }
    }
}
struct Merge;
impl StateReducer for Merge {
    fn reduce(&self, current: &AgentValue, update: &AgentValue) -> Result<AgentValue, StateError> {
        match (current, update) {
            (AgentValue::Map(a), AgentValue::Map(b)) => {
                let mut merged = a.clone();
                merged.extend(b.clone());
                Ok(AgentValue::Map(merged))
            }
            _ => Err(StateError::ExpectedMap),
        }
    }
}
struct Add;
impl StateReducer for Add {
    fn reduce(&self, current: &AgentValue, update: &AgentValue) -> Result<AgentValue, StateError> {
        match (current, update) {
            (AgentValue::Integer(a), AgentValue::Integer(b)) => {
                Ok(AgentValue::Integer(a.saturating_add(*b)))
            }
            (AgentValue::Float(a), AgentValue::Float(b)) => Ok(AgentValue::Float(a + b)),
            _ => Err(StateError::ExpectedNumber),
        }
    }
}

pub mod builtin_reducers {
    use super::{Add, Append, Merge, Replace, StateReducer};
    pub fn replace() -> impl StateReducer {
        Replace
    }
    pub fn append() -> impl StateReducer {
        Append
    }
    pub fn merge_object() -> impl StateReducer {
        Merge
    }
    pub fn numeric_add() -> impl StateReducer {
        Add
    }
}
