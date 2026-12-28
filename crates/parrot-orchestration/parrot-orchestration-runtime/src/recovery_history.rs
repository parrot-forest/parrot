//! Execution evidence for stores which verify the complete ordered event
//! stream independently and enforce unique event IDs and contiguous offsets.
use super::*;

type Entry = (usize, OrchestrationEvent);

/// Streaming reduction bounded by the deployed graph and active attempts.
/// The caller must authenticate the history against its checkpoint before
/// using the resulting runtime and must bind the writer to the same prefix.
pub struct RecoveryHistory {
    runtime: InlineRuntime,
    run: String,
    revision: u64,
    seen: usize,
    latest: BTreeMap<String, Entry>,
    completed: BTreeMap<String, Entry>,
    failures: BTreeMap<String, Entry>,
    retries: BTreeMap<String, Entry>,
    witnesses: BTreeMap<String, Entry>,
    active: BTreeSet<String>,
    cancelled: Option<Entry>,
    started: Option<Entry>,
}
fn invalid() -> RuntimeError {
    RuntimeError::InvalidInput("invalid recovery history".into())
}
impl RecoveryHistory {
    pub fn new(runtime: &InlineRuntime, cp: &RunCheckpoint) -> Result<Self, RuntimeError> {
        if cp.flow_id != runtime.flow.id
            || cp.flow_version != runtime.flow.version
            || !cp.events.is_empty()
        {
            return Err(invalid());
        }
        let active = cp
            .active_nodes
            .iter()
            .filter(|a| matches!(a.outcome, ActiveNodeOutcome::RetryScheduled { .. }))
            .map(|a| node_event_id(&a.context.step_id, a.context.attempt, "retry"))
            .collect();
        let mut runtime = runtime.clone();
        runtime.omitted_schedules.clear();
        Ok(Self {
            runtime,
            run: cp.run_id.clone(),
            revision: cp.checkpoint_version,
            seen: 0,
            active,
            latest: Default::default(),
            completed: Default::default(),
            failures: Default::default(),
            retries: Default::default(),
            witnesses: Default::default(),
            cancelled: None,
            started: None,
        })
    }
    pub fn push(&mut self, e: OrchestrationEvent) -> Result<(), RuntimeError> {
        if e.run_id != self.run {
            return Err(invalid());
        }
        let pos = self.seen;
        self.seen = self.seen.checked_add(1).ok_or_else(invalid)?;
        if e.kind == EventKind::RunCancelled {
            self.cancelled = Some((pos, e));
            return Ok(());
        }
        if e.kind == EventKind::NodeStarted && self.started.is_none() {
            self.started = Some((pos, e));
            return Ok(());
        }
        if self.active.contains(&e.event_id) {
            self.witnesses.insert(e.event_id.clone(), (pos, e));
            return Ok(());
        }
        if !matches!(
            e.kind,
            EventKind::NodeScheduled
                | EventKind::NodeCompleted
                | EventKind::NodeFailed
                | EventKind::NodeRetryScheduled
        ) {
            return Ok(());
        }
        let Some(id) = e
            .node_id
            .as_deref()
            .filter(|id| self.runtime.flow.node(id).is_some())
        else {
            if e.kind == EventKind::NodeScheduled && self.runtime.flow.policies.allow_cycles {
                return Err(invalid());
            }
            return Ok(());
        };
        match e.kind {
            EventKind::NodeScheduled => {
                if self.runtime.flow.policies.allow_cycles {
                    let step = e.step_id.as_ref().ok_or_else(invalid)?;
                    if e.event_id != format!("{step}:scheduled") {
                        return Err(invalid());
                    }
                }
                if self.latest.contains_key(id) {
                    if self.runtime.joins.contains(id) {
                        return Err(invalid());
                    }
                    let n = self.runtime.omitted_schedules.entry(id.into()).or_default();
                    *n = n.checked_add(1).ok_or_else(invalid)?;
                }
                self.latest.insert(id.into(), (pos, e));
            }
            EventKind::NodeCompleted if e.payload.is_some() => {
                self.completed.insert(id.into(), (pos, e));
            }
            EventKind::NodeFailed => {
                self.failures.insert(id.into(), (pos, e));
            }
            EventKind::NodeRetryScheduled => {
                let Some(OrchestrationValue::Map(data)) = &e.payload else {
                    return Ok(());
                };
                let Some(OrchestrationValue::Text(target)) = data.get("target") else {
                    return Ok(());
                };
                if !self.runtime.flow.transitions.iter().any(|edge| {
                    edge.from == id
                        && edge.to == *target
                        && matches!(
                            edge.condition.predicate(),
                            TransitionCondition::RetryOnFailure { .. }
                        )
                }) {
                    return Ok(());
                }
                let failed = self
                    .failures
                    .get(id)
                    .filter(|(_, prior)| prior.step_id == e.step_id)
                    .ok_or_else(invalid)?;
                self.witnesses
                    .insert(failed.1.event_id.clone(), failed.clone());
                if self.retries.insert(target.clone(), (pos, e)).is_some() {
                    return Err(invalid());
                }
            }
            _ => {}
        }
        Ok(())
    }
    /// Installs only execution evidence. The store retains the original log.
    pub fn finish(
        self,
        cp: &mut RunCheckpoint,
        count: usize,
    ) -> Result<InlineRuntime, RuntimeError> {
        if cp.run_id != self.run
            || cp.checkpoint_version != self.revision
            || self.seen != count
            || !cp.events.is_empty()
        {
            return Err(invalid());
        }
        let mut rows: Vec<_> = self
            .latest
            .into_values()
            .chain(self.completed.into_values())
            .chain(self.witnesses.into_values())
            .chain(self.retries.into_values())
            .chain(self.cancelled)
            .chain(self.started)
            .collect();
        rows.sort_unstable_by_key(|(index, _)| *index);
        cp.events = rows.into_iter().map(|(_, e)| e).collect();
        self.runtime.validate_checkpoint(cp)?;
        Ok(self.runtime)
    }
}
