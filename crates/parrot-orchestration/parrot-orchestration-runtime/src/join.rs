use super::*;
use parrot_orchestration_core::JoinPolicy;
use sha2::{Digest, Sha256};

/// Pure reducer. Routes and values have matching indices, ordered by
/// priority and source id. Implementations must be deterministic and local.
pub trait JoinReducer: Send + Sync {
    fn reduce(
        &self,
        routes: &[PendingRoute],
        values: &[OrchestrationValue],
    ) -> Result<OrchestrationValue, String>;
}

#[derive(Clone)]
pub(super) struct Binding {
    version: String,
    reducer: Arc<dyn JoinReducer>,
}

impl NodeRegistry {
    pub fn register_join_reducer(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        reducer: Arc<dyn JoinReducer>,
    ) -> Result<(), RuntimeError> {
        let id = id.into();
        let version = version.into();
        if id.trim().is_empty() || version.trim().is_empty() || self.reducers.contains_key(&id) {
            return Err(RuntimeError::InvalidInput(
                "invalid or duplicate join reducer".into(),
            ));
        }
        Arc::make_mut(&mut self.reducers).insert(id, Binding { version, reducer });
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JoinSelection {
    pub sources: Vec<PendingRoute>,
    pub values_digest: [u8; 32],
    pub dispatched_input_digest: Option<[u8; 32]>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JoinState {
    pub deployment: [u8; 32],
    pub selections: BTreeMap<String, JoinSelection>,
}

fn digest(value: &impl serde::Serialize) -> Result<[u8; 32], RuntimeError> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, value)
        .map_err(|e| RuntimeError::InvalidInput(e.to_string()))?;
    Ok(hash.finalize().into())
}

fn mismatch() -> RuntimeError {
    RuntimeError::InvalidInput("checkpoint join selection mismatch".into())
}

#[derive(Clone, Default)]
pub(super) struct JoinPlan {
    policies: BTreeMap<String, JoinPolicy>,
    deployment: Option<[u8; 32]>,
}

impl JoinPlan {
    pub fn new(flow: &FlowDefinition, registry: &NodeRegistry) -> Result<Self, RuntimeError> {
        let mut policies = BTreeMap::new();
        let mut versions = BTreeMap::new();
        for node in &flow.nodes {
            let Some(policy) = node.join_policy()? else {
                continue;
            };
            if let JoinPolicy::Custom { reducer_id } = &policy {
                let binding = registry.reducers.get(reducer_id).ok_or_else(|| {
                    RuntimeError::InvalidInput(format!("unknown join reducer {reducer_id}"))
                })?;
                versions.insert(reducer_id.clone(), &binding.version);
            }
            policies.insert(node.id.clone(), policy);
        }
        let deployment = if policies.is_empty() {
            None
        } else {
            Some(digest(&(flow, versions))?)
        };
        Ok(Self {
            policies,
            deployment,
        })
    }

    pub fn initial(&self) -> Option<JoinState> {
        self.deployment.map(|deployment| JoinState {
            deployment,
            selections: BTreeMap::new(),
        })
    }

    pub fn contains(&self, id: &str) -> bool {
        self.policies.contains_key(id)
    }

    pub fn accepts_failure(&self, flow: &FlowDefinition, source: &str) -> bool {
        let mut found = false;
        for edge in flow.transitions.iter().filter(|e| e.from == source) {
            if !self
                .policies
                .get(&edge.to)
                .is_some_and(JoinPolicy::accepts_branch_failure)
            {
                return false;
            }
            found = true;
        }
        found
    }

    pub fn ready(&self, id: &str, available: usize, settled: bool) -> bool {
        self.policies
            .get(id)
            .and_then(JoinPolicy::threshold)
            .map_or(settled, |k| available >= k)
    }

    /// Seal threshold choices after a complete logical wave (or one durable
    /// resolution). A later receipt still settles its own operation.
    pub fn seal(&self, pending: &mut PendingInputs) -> Result<(), RuntimeError> {
        let Some(state) = &mut pending.joins else {
            return Ok(());
        };
        for (id, policy) in &self.policies {
            let Some(k) = policy.threshold() else {
                continue;
            };
            if state.selections.contains_key(id) {
                continue;
            }
            let Some(values) = pending.values.get_mut(id).filter(|v| v.len() >= k) else {
                continue;
            };
            let sources = pending
                .routes
                .as_mut()
                .and_then(|r| r.get_mut(id))
                .ok_or_else(mismatch)?;
            sources.truncate(k);
            values.truncate(k);
            state.selections.insert(
                id.clone(),
                JoinSelection {
                    sources: sources.clone(),
                    values_digest: digest(values)?,
                    dispatched_input_digest: None,
                },
            );
        }
        Ok(())
    }

    pub fn check_thresholds(
        &self,
        flow: &FlowDefinition,
        pending: &PendingInputs,
        completed: &BTreeSet<String>,
        events: &[OrchestrationEvent],
    ) -> Result<(), RuntimeError> {
        for (id, policy) in &self.policies {
            if !policy.accepts_branch_failure() || completed.contains(id) || pending.sealed(id) {
                continue;
            }
            if flow
                .transitions
                .iter()
                .filter(|e| e.to == *id)
                .all(|e| completed.contains(&e.from))
                && flow.transitions.iter().filter(|e| e.to == *id).any(|edge| {
                    events.iter().any(|ev| {
                        ev.kind == EventKind::NodeScheduled
                            && ev.node_id.as_ref() == Some(&edge.from)
                    })
                })
            {
                return Err(RuntimeError::NodeFailed {
                    node: id.clone(),
                    message: "join success threshold not reached".into(),
                });
            }
        }
        Ok(())
    }

    pub fn validate(&self, cp: &RunCheckpoint, flow: &FlowDefinition) -> Result<(), RuntimeError> {
        let saved = cp.admission.as_ref().and_then(|a| a.joins.as_ref());
        if saved.map(|s| s.deployment) != self.deployment {
            return Err(mismatch());
        }
        let Some(state) = saved else { return Ok(()) };
        let routes = cp
            .admission
            .as_ref()
            .and_then(|a| a.pending_routes.as_ref())
            .ok_or_else(mismatch)?;
        if state.selections.keys().any(|id| !self.contains(id)) {
            return Err(mismatch());
        }
        let completed: BTreeMap<_, _> = cp
            .events
            .iter()
            .filter(|e| e.kind == EventKind::NodeCompleted && e.run_id == cp.run_id)
            .filter_map(|e| Some((e.node_id.as_ref()?, e.payload.as_ref()?)))
            .collect();
        for (id, policy) in &self.policies {
            if let (Some(sources), Some(values)) = (routes.get(id), cp.pending.get(id)) {
                for (route, value) in sources.iter().zip(values) {
                    let edge = flow
                        .transitions
                        .iter()
                        .find(|e| e.from == route.source && e.to == *id)
                        .ok_or_else(mismatch)?;
                    if !edge.condition.is_failure()
                        && completed.get(&route.source).copied() != Some(value)
                    {
                        return Err(mismatch());
                    }
                }
            }
            let mut scheduled = cp
                .events
                .iter()
                .filter(|e| e.kind == EventKind::NodeScheduled && e.node_id.as_ref() == Some(id));
            let event = scheduled.next();
            if scheduled.next().is_some() {
                return Err(mismatch());
            }
            let active = cp.active_nodes.iter().find(|a| a.node.id == *id);
            let Some(selection) = state.selections.get(id) else {
                if event.is_some()
                    || active.is_some()
                    || policy
                        .threshold()
                        .is_some_and(|k| cp.pending.get(id).is_some_and(|v| v.len() >= k))
                {
                    return Err(mismatch());
                }
                continue;
            };
            let sources = &selection.sources;
            let mut unique = BTreeSet::new();
            if sources.is_empty()
                || sources.windows(2).any(|w| w[0].key() > w[1].key())
                || policy.threshold().is_some_and(|k| sources.len() != k)
                || sources.iter().any(|r| {
                    !unique.insert(&r.source)
                        || !cp.completed_nodes.contains(&r.source)
                        || !flow.transitions.iter().any(|e| {
                            e.to == *id && e.from == r.source && e.priority() == r.priority
                        })
                })
            {
                return Err(mismatch());
            }
            if let Some(expected) = selection.dispatched_input_digest {
                let scheduled = event.ok_or_else(mismatch)?;
                if cp.pending.contains_key(id)
                    || scheduled.run_id != cp.run_id
                    || digest(&(
                        sources,
                        selection.values_digest,
                        scheduled.payload.as_ref().ok_or_else(mismatch)?,
                    ))? != expected
                {
                    return Err(mismatch());
                }
                if let Some(a) = active {
                    if scheduled.step_id.as_ref() != Some(&a.context.step_id)
                        || scheduled.payload.as_ref() != Some(&a.context.input)
                    {
                        return Err(mismatch());
                    }
                }
            } else if event.is_some()
                || active.is_some()
                || routes.get(id) != Some(sources)
                || digest(cp.pending.get(id).ok_or_else(mismatch)?)? != selection.values_digest
            {
                return Err(mismatch());
            }
        }
        Ok(())
    }
}

impl InlineRuntime {
    pub(super) fn prepare_joins(
        &self,
        pending: &mut PendingInputs,
        ready: &[String],
    ) -> Result<BTreeMap<String, OrchestrationValue>, RuntimeError> {
        let mut inputs = BTreeMap::new();
        let mut records = BTreeMap::new();
        for id in ready {
            let Some(policy) = self.joins.policies.get(id) else {
                continue;
            };
            let values = pending.values.get(id).ok_or_else(mismatch)?;
            let sources = pending
                .routes
                .as_ref()
                .and_then(|r| r.get(id))
                .ok_or_else(mismatch)?;
            let failed = |message| RuntimeError::NodeFailed {
                node: id.clone(),
                message,
            };
            let input = match policy {
                JoinPolicy::Custom { reducer_id } => {
                    let binding = self
                        .registry
                        .reducers
                        .get(reducer_id)
                        .ok_or_else(mismatch)?;
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        binding.reducer.reduce(sources, values)
                    }))
                    .map_err(|_| failed("join reducer panicked".into()))?
                    .map_err(failed)?
                }
                _ => combine_inputs(values.clone()),
            };
            input
                .validate(self.value_limits)
                .map_err(|e| failed(e.to_string()))?;
            let node = self.flow.node(id).ok_or_else(mismatch)?;
            self.schemas
                .validate(&node.input_schema, &input)
                .map_err(|e| failed(e.to_string()))?;
            let values_digest = digest(values)?;
            records.insert(
                id.clone(),
                JoinSelection {
                    sources: sources.clone(),
                    values_digest,
                    dispatched_input_digest: Some(digest(&(sources, values_digest, &input))?),
                },
            );
            inputs.insert(id.clone(), input);
        }
        if let Some(state) = pending.joins.as_mut() {
            state.selections.extend(records);
        }
        Ok(inputs)
    }
}
