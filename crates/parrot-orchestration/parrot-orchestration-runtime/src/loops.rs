use super::*;
use parrot_orchestration_core::LoopPolicy;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LoopState {
    pub flow_digest: [u8; 32],
    pub iterations: BTreeMap<String, u32>,
}

struct Header {
    policy: LoopPolicy,
    internal: BTreeSet<String>,
}

pub(super) struct LoopTracker {
    pub state: Option<LoopState>,
    headers: BTreeMap<String, Header>,
}

impl LoopTracker {
    pub fn new(
        flow: &FlowDefinition,
        saved: Option<&RunCheckpoint>,
        omitted: &BTreeMap<String, u32>,
    ) -> Result<Self, RuntimeError> {
        let mut headers = BTreeMap::new();
        let mut iterations = BTreeMap::new();
        let invalid = || RuntimeError::InvalidInput("checkpoint loop history mismatch".into());
        let previous = saved.and_then(|cp| cp.admission.as_ref()?.loops.as_ref());
        if flow.policies.allow_cycles {
            let mut outgoing: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
            for e in &flow.transitions {
                outgoing.entry(&e.from).or_default().push(&e.to);
            }
            for node in &flow.nodes {
                let Some(policy) = node.loop_policy()? else {
                    continue;
                };
                iterations.insert(
                    policy.counter_key.clone(),
                    omitted.get(&node.id).copied().unwrap_or(0),
                );
                let mut reachable = BTreeSet::new();
                let mut pending = vec![node.id.as_str()];
                while let Some(id) = pending.pop() {
                    if reachable.insert(id) {
                        pending.extend(outgoing.get(id).into_iter().flatten().copied());
                    }
                }
                let internal = flow
                    .transitions
                    .iter()
                    .filter(|e| e.to == node.id && reachable.contains(e.from.as_str()))
                    .map(|e| e.from.clone())
                    .collect();
                headers.insert(node.id.clone(), Header { policy, internal });
            }
        }
        if headers.is_empty() {
            if previous.is_some() {
                return Err(invalid());
            }
            return Ok(Self {
                headers,
                state: None,
            });
        }
        let mut digest = Sha256::new();
        serde_json::to_writer(&mut digest, flow).map_err(|_| invalid())?;
        if let Some(cp) = saved {
            let mut steps = BTreeSet::new();
            let mut latest = BTreeMap::new();
            for e in cp
                .events
                .iter()
                .filter(|e| e.kind == EventKind::NodeScheduled)
            {
                let id = e.node_id.as_ref().ok_or_else(invalid)?;
                let step = e.step_id.as_ref().ok_or_else(invalid)?;
                if e.run_id != cp.run_id
                    || e.event_id != format!("{step}:scheduled")
                    || !steps.insert(step)
                    || flow.node(id).is_none()
                {
                    return Err(invalid());
                }
                latest.insert(id, step);
                if let Some(h) = headers.get(id) {
                    let count = iterations
                        .get_mut(&h.policy.counter_key)
                        .ok_or_else(invalid)?;
                    *count = count.checked_add(1).ok_or_else(invalid)?;
                    if *count > h.policy.max_iterations {
                        return Err(invalid());
                    }
                }
            }
            if cp.active_nodes.iter().any(|a| {
                a.context.node_id != a.node.id
                    || latest.get(&a.node.id).copied() != Some(&a.context.step_id)
            }) {
                return Err(invalid());
            }
        }
        let state = LoopState {
            flow_digest: digest.finalize().into(),
            iterations,
        };
        if saved.is_some() && previous != Some(&state) {
            return Err(invalid());
        }
        Ok(Self {
            headers,
            state: Some(state),
        })
    }

    pub fn internal(&self, header: &str, source: &str) -> bool {
        self.headers
            .get(header)
            .is_some_and(|h| h.internal.contains(source))
    }

    /// Reserve the whole wave or leave all counters untouched.
    pub fn reserve(
        &mut self,
        ready: &[String],
        routes: Option<&BTreeMap<String, Vec<PendingRoute>>>,
    ) -> Result<(), RuntimeError> {
        let Some(state) = &mut self.state else {
            return Ok(());
        };
        for id in ready {
            let Some(header) = self.headers.get(id) else {
                continue;
            };
            let p = &header.policy;
            let count = state.iterations[&p.counter_key];
            let incoming = routes
                .and_then(|r| r.get(id))
                .ok_or_else(|| RuntimeError::InvalidInput("missing loop input route".into()))?;
            if count >= p.max_iterations {
                return Err(RuntimeError::ResourceExhausted {
                    node: id.clone(),
                    resource: "loop_iterations",
                });
            }
            if count > 0
                && !p.allow_reentry
                && incoming
                    .iter()
                    .any(|r| !header.internal.contains(&r.source))
            {
                return Err(RuntimeError::ResourceExhausted {
                    node: id.clone(),
                    resource: "loop_reentry",
                });
            }
        }
        for id in ready {
            if let Some(header) = self.headers.get(id) {
                *state
                    .iterations
                    .get_mut(&header.policy.counter_key)
                    .expect("initialized loop key") += 1;
            }
        }
        Ok(())
    }
}
