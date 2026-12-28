use super::*;
use parrot_orchestration_core::TransitionSpec;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PendingRoute {
    pub source: String,
    pub priority: Option<u32>,
}

impl PendingRoute {
    pub(super) fn key(&self) -> (OptionRank, &str) {
        (rank(self.priority), &self.source)
    }
}

// MAX is a valid explicit priority, so unspecified edges need a distinct rank.
pub(super) type OptionRank = u64;
fn rank(priority: Option<u32>) -> OptionRank {
    priority.map_or(u64::MAX, u64::from)
}

pub(super) struct PendingInputs {
    pub joins: Option<JoinState>,
    pub loops: loops::LoopTracker,
    pub values: BTreeMap<String, Vec<OrchestrationValue>>,
    pub routes: Option<BTreeMap<String, Vec<PendingRoute>>>,
}

impl PendingInputs {
    pub fn new(
        flow: &FlowDefinition,
        input: &OrchestrationValue,
        saved: Option<&RunCheckpoint>,
        joins: &join::JoinPlan,
        omitted: &BTreeMap<String, u32>,
    ) -> Result<Self, RuntimeError> {
        let loops = loops::LoopTracker::new(flow, saved, omitted)?;
        if let Some(cp) = saved {
            return Ok(Self {
                joins: cp.admission.as_ref().and_then(|a| a.joins.clone()),
                loops,
                values: cp.pending.clone(),
                routes: cp.admission.as_ref().and_then(|a| a.pending_routes.clone()),
            });
        }
        let joins = joins.initial();
        let ranked = joins.is_some()
            || loops.state.is_some()
            || flow.transitions.iter().any(|e| e.priority().is_some());
        Ok(Self {
            joins,
            loops,
            values: flow
                .entry_nodes()
                .into_iter()
                .map(|entry| (entry.id.clone(), vec![input.clone()]))
                .collect(),
            routes: ranked.then(BTreeMap::new),
        })
    }

    pub fn validate(
        cp: &RunCheckpoint,
        flow: &FlowDefinition,
        omitted: &BTreeMap<String, u32>,
    ) -> Result<(), RuntimeError> {
        let invalid = || RuntimeError::InvalidInput("checkpoint pending route mismatch".into());
        let loops = loops::LoopTracker::new(flow, Some(cp), omitted)?;
        let ranked = cp.admission.as_ref().is_some_and(|a| a.joins.is_some())
            || loops.state.is_some()
            || flow.transitions.iter().any(|e| e.priority().is_some());
        let routes = cp
            .admission
            .as_ref()
            .and_then(|a| a.pending_routes.as_ref());
        if ranked != routes.is_some() {
            return Err(invalid());
        }
        let Some(routes) = routes else { return Ok(()) };
        if routes.keys().any(|id| !cp.pending.contains_key(id)) {
            return Err(invalid());
        }
        for (id, inputs) in &cp.pending {
            let Some(sources) = routes.get(id) else {
                if inputs.len() != 1 || flow.transitions.iter().any(|e| e.to == *id) {
                    return Err(invalid());
                }
                continue;
            };
            if sources.is_empty()
                || sources.len() != inputs.len()
                || sources.windows(2).any(|pair| pair[0].key() > pair[1].key())
            {
                return Err(invalid());
            }
            let mut seen = BTreeSet::new();
            for route in sources {
                if !flow.transitions.iter().any(|e| {
                    e.from == route.source && e.to == *id && e.priority() == route.priority
                }) || (!flow.policies.allow_cycles
                    && (!cp.completed_nodes.contains(&route.source) || !seen.insert(&route.source)))
                {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }

    pub fn sealed(&self, id: &str) -> bool {
        self.joins
            .as_ref()
            .is_some_and(|j| j.selections.contains_key(id))
    }

    pub fn push(&mut self, edge: &TransitionSpec, input: OrchestrationValue) {
        if self.sealed(&edge.to) {
            return;
        }
        let inputs = self.values.entry(edge.to.clone()).or_default();
        if let Some(routes) = &mut self.routes {
            let sources = routes.entry(edge.to.clone()).or_default();
            let route = PendingRoute {
                source: edge.from.clone(),
                priority: edge.priority(),
            };
            let index = sources.partition_point(|s| s.key() <= route.key());
            sources.insert(index, route);
            inputs.insert(index, input);
        } else {
            inputs.push(input);
        }
    }

    pub fn remove(&mut self, id: &str) -> Option<Vec<OrchestrationValue>> {
        if let Some(routes) = &mut self.routes {
            routes.remove(id);
        }
        self.values.remove(id)
    }

    pub fn order(&self, ready: &mut [String]) {
        if let Some(routes) = &self.routes {
            let priority =
                |id: &String| rank(routes.get(id).and_then(|items| items.first()?.priority));
            ready.sort_unstable_by(|a, b| priority(a).cmp(&priority(b)).then_with(|| a.cmp(b)));
        }
    }
}
