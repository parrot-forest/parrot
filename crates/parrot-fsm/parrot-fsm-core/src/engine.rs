use crate::definition::{
    BranchWeight, CompiledMachine, CompiledRule, RemainderPolicy, StateMachineDefinition,
    StochasticBranchGroup, TransitionDefinition, Trigger,
};
use crate::distribution::{rv_values_equal, CmpOp, DistributionSpec};
use crate::error::{FsmError, ValidationReport};
use crate::guard::GuardExpr;
use crate::rng::{
    CsprngSource, DecisionRecord, EvaluatedBranch, RandomSource, RealizedDraw, ReplaySource,
    RuleEvalTrace, SeededSource, TrialScope,
};
use crate::snapshot::{
    DedupEntry, ExecutionOptions, FailureDiagnostics, FailurePhase, InstanceSnapshot,
    InstanceStatus, StepRecord, TransitionResult,
};
use crate::spi::{
    ActionContext, ActionHandler, Clock, ConditionEvaluator, DistributionEvaluator, EvalContext,
    ExecutionListener, InMemoryPersistence, NoopListener, PersistenceProvider, SystemClock,
};
use crate::types::{ContextMap, FsmContext, InputMap, RvValue, StateKey, VarId};
use serde_json::Value;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT_EXEC_ID: AtomicU64 = AtomicU64::new(1);

#[inline]
fn next_exec_id() -> String {
    let n = NEXT_EXEC_ID.fetch_add(1, Ordering::Relaxed);
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    let mut v = n;
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    let mut s = String::with_capacity(2 + (buf.len() - i));
    s.push_str("ex");
    s.push_str(std::str::from_utf8(&buf[i..]).unwrap());
    s
}

#[inline]
fn fnv1a_pair(a: &str, b: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for byte in a.as_bytes() {
        h ^= *byte as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^= 0xff;
    h = h.wrapping_mul(0x100000001b3);
    for byte in b.as_bytes() {
        h ^= *byte as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

thread_local! {
    static EXECUTING_INSTANCES: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

struct ReentrancyGuard {
    hash: u64,
}

pub(crate) fn inside_instance_operation() -> bool {
    EXECUTING_INSTANCES.with(|instances| !instances.borrow().is_empty())
}

impl ReentrancyGuard {
    #[inline]
    fn acquire(machine_id: &str, instance_id: &str) -> Result<Self, FsmError> {
        let hash = fnv1a_pair(machine_id, instance_id);
        let ok = EXECUTING_INSTANCES.with(|vec| {
            let mut v = vec.borrow_mut();
            if v.contains(&hash) {
                false
            } else {
                v.push(hash);
                true
            }
        });
        if !ok {
            return Err(FsmError::ReentrantMutation {
                instance_id: instance_id.to_owned(),
            });
        }
        Ok(Self { hash })
    }
}

impl Drop for ReentrancyGuard {
    #[inline]
    fn drop(&mut self) {
        EXECUTING_INSTANCES.with(|vec| {
            let mut v = vec.borrow_mut();
            if let Some(pos) = v.iter().rposition(|&x| x == self.hash) {
                v.swap_remove(pos);
            }
        });
    }
}

/// Optional per-call override for `fire_with_options`.
#[derive(Default)]
pub struct FireRequest {
    pub event: String,
    pub event_id: Option<String>,
    pub input: InputMap,
    pub rng_override: Option<Arc<dyn RandomSource>>,
    pub trace_parent: Option<String>,
}

impl FireRequest {
    pub fn new(event: impl Into<String>) -> Self {
        Self {
            event: event.into(),
            event_id: None,
            input: InputMap::new(),
            rng_override: None,
            trace_parent: None,
        }
    }

    pub fn with_event_id(mut self, event_id: impl Into<String>) -> Self {
        self.event_id = Some(event_id.into());
        self
    }

    pub fn with_input(mut self, input: InputMap) -> Self {
        self.input = input;
        self
    }

    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rng_override = Some(Arc::new(SeededSource::new(seed)));
        self
    }

    pub fn with_rng(mut self, rng: Arc<dyn RandomSource>) -> Self {
        self.rng_override = Some(rng);
        self
    }

    pub fn with_trace_parent(mut self, trace_parent: impl Into<String>) -> Self {
        self.trace_parent = Some(trace_parent.into());
        self
    }
}

pub(crate) struct RoutingOutcome<S: StateKey> {
    pub matched: bool,
    pub target: S,
    pub transition_id: Option<String>,
    pub actions: Vec<String>,
    pub decision: Option<DecisionRecord>,
    pub realized_rvs: BTreeMap<VarId, RvValue>,
}

/// Core deterministic-first & probabilistic state machine engine.
///
/// Thread-safe (`Send + Sync`) and designed to be shared via `Arc`.
pub struct StateMachineEngine<S: StateKey, C: FsmContext = ContextMap> {
    pub(crate) compiled: CompiledMachine<S>,
    pub(crate) validation_report: ValidationReport,
    pub(crate) action_handlers: HashMap<String, Arc<dyn ActionHandler<C>>>,
    pub(crate) condition_evaluators: HashMap<String, Arc<dyn ConditionEvaluator<C>>>,
    pub(crate) distribution_evaluators: HashMap<String, Arc<dyn DistributionEvaluator<C>>>,
    pub(crate) persistence: Arc<dyn PersistenceProvider<S, C>>,
    pub(crate) random_source: Arc<dyn RandomSource>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) listener: Arc<dyn ExecutionListener<S>>,
    pub(crate) options: ExecutionOptions,
}

impl<S: StateKey, C: FsmContext> StateMachineEngine<S, C> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        definition: StateMachineDefinition<S>,
        action_handlers: HashMap<String, Arc<dyn ActionHandler<C>>>,
        condition_evaluators: HashMap<String, Arc<dyn ConditionEvaluator<C>>>,
        distribution_evaluators: HashMap<String, Arc<dyn DistributionEvaluator<C>>>,
        persistence: Option<Arc<dyn PersistenceProvider<S, C>>>,
        random_source: Option<Arc<dyn RandomSource>>,
        clock: Option<Arc<dyn Clock>>,
        listener: Option<Arc<dyn ExecutionListener<S>>>,
        options: ExecutionOptions,
    ) -> Result<Self, FsmError> {
        let (compiled, mut report) =
            CompiledMachine::compile(definition, options.max_expr_depth, options.max_rvs_per_step)?;

        for name in compiled.required_action_names() {
            if !action_handlers.contains_key(&name) {
                report.push_error(
                    "MISSING_ACTION_HANDLER",
                    format!("actions.{}", name),
                    format!("action handler '{}' is referenced but not registered", name),
                );
            }
        }
        for name in compiled.required_condition_evaluators() {
            if !condition_evaluators.contains_key(&name) {
                report.push_error(
                    "MISSING_CONDITION_EVALUATOR",
                    format!("conditions.{}", name),
                    format!(
                        "condition evaluator '{}' is referenced but not registered",
                        name
                    ),
                );
            }
        }
        for name in compiled.required_distribution_evaluators() {
            if !distribution_evaluators.contains_key(&name) {
                report.push_error(
                    "MISSING_DISTRIBUTION_EVALUATOR",
                    format!("distributions.{}", name),
                    format!(
                        "distribution evaluator '{}' is referenced but not registered",
                        name
                    ),
                );
            }
        }
        if !report.is_valid() {
            return Err(FsmError::Validation(report));
        }

        Ok(Self {
            compiled,
            validation_report: report,
            action_handlers,
            condition_evaluators,
            distribution_evaluators,
            persistence: persistence.unwrap_or_else(|| Arc::new(InMemoryPersistence::new())),
            random_source: random_source.unwrap_or_else(|| Arc::new(CsprngSource::new())),
            clock: clock.unwrap_or_else(|| Arc::new(SystemClock)),
            listener: listener.unwrap_or_else(|| Arc::new(NoopListener)),
            options,
        })
    }

    pub fn definition(&self) -> &CompiledMachine<S> {
        &self.compiled
    }

    /// Bind the deployment's immutable handler revision to snapshot identity.
    /// Supply the same revision across restarts only for the same handler set.
    pub fn with_handler_revision(mut self, revision: u64) -> Result<Self, FsmError> {
        self.compiled.bind_handler_revision(revision)?;
        Ok(self)
    }

    pub fn validation_warnings(&self) -> &[crate::error::ValidationIssue] {
        &self.validation_report.warnings
    }

    pub fn options(&self) -> ExecutionOptions {
        self.options
    }

    pub fn create(
        &self,
        instance_id: &str,
        context: C,
    ) -> Result<InstanceSnapshot<S, C>, FsmError> {
        self.create_from(instance_id, self.compiled.initial_state().clone(), context)
    }

    pub fn create_from(
        &self,
        instance_id: &str,
        state: S,
        context: C,
    ) -> Result<InstanceSnapshot<S, C>, FsmError> {
        require_non_empty(instance_id, "instance_id")?;
        if self.compiled.state_def(&state).is_none() {
            return Err(FsmError::StateNotFound(state.as_wire_str().into_owned()));
        }
        let _reentry = ReentrancyGuard::acquire(self.compiled.machine_id(), instance_id)?;

        let mut out: Option<InstanceSnapshot<S, C>> = None;
        self.persistence.with_instance_lock(instance_id, &mut || {
            if self.persistence.load(instance_id)?.is_some() {
                return Err(FsmError::InstanceAlreadyExists(instance_id.to_owned()));
            }
            let now = self.clock.now_ms();
            let st_def = self.compiled.state_def(&state).unwrap();
            let deadline_ms = st_def.timeout_ms.map(|ms| now.saturating_add(ms));

            let mut snap = InstanceSnapshot {
                instance_id: instance_id.to_owned(),
                machine_id: self.compiled.machine_id().to_owned(),
                definition_version: self.compiled.definition_version().to_owned(),
                version: 1,
                status: InstanceStatus::Running,
                current_state: state.clone(),
                context: context.clone(),
                created_at_ms: now,
                entered_at_ms: now,
                deadline_ms,
                paused_at_ms: None,
                resumed_at_ms: None,
                history: VecDeque::new(),
                dedup_window: VecDeque::new(),
                outputs: VecDeque::new(),
                last_failure: None,
            };

            let empty_input = InputMap::new();
            let empty_rvs = BTreeMap::new();
            let mut outputs = Vec::new();
            let mut completed_actions = Vec::new();
            let mut ctx_delta = BTreeMap::new();

            if let Err((failed_action, reason)) = self.run_action_list(
                &mut snap,
                &st_def.entry_actions,
                "entry",
                None,
                &empty_input,
                &empty_rvs,
                None,
                &mut outputs,
                &mut completed_actions,
                &mut ctx_delta,
            ) {
                self.mark_failed(
                    &mut snap,
                    FailurePhase::Entry,
                    Some(failed_action),
                    reason,
                    completed_actions,
                    outputs,
                    ctx_delta,
                    None,
                    now,
                );
            } else {
                self.push_outputs(&mut snap, &outputs);
                if st_def.final_state {
                    snap.status = InstanceStatus::Completed;
                    snap.deadline_ms = None;
                } else {
                    let mut steps = Vec::new();
                    let mut decisions = Vec::new();
                    let mut step_outputs = Vec::new();
                    let _ = self.run_auto_steps(
                        &mut snap,
                        &empty_input,
                        None,
                        None,
                        self.random_source.as_ref(),
                        &mut steps,
                        &mut decisions,
                        &mut step_outputs,
                    )?;
                    self.push_outputs(&mut snap, &step_outputs);
                }
            }

            if !self.persistence.create_if_absent(snap.clone())? {
                return Err(FsmError::InstanceAlreadyExists(instance_id.to_owned()));
            }
            out = Some(snap);
            Ok(())
        })?;

        Ok(out.expect("snapshot populated under lock"))
    }

    pub fn get_instance(
        &self,
        instance_id: &str,
    ) -> Result<Option<InstanceSnapshot<S, C>>, FsmError> {
        let Some(snap) = self.persistence.load_committed(instance_id)? else {
            return Ok(None);
        };
        if snap.machine_id != self.compiled.machine_id() {
            return Ok(None);
        }
        Ok(Some(snap))
    }

    pub fn has_running_instance(&self, instance_id: &str) -> Result<bool, FsmError> {
        Ok(self
            .get_instance(instance_id)?
            .map(|s| s.is_running())
            .unwrap_or(false))
    }

    pub fn delete(&self, instance_id: &str) -> Result<bool, FsmError> {
        require_non_empty(instance_id, "instance_id")?;
        let _reentry = ReentrancyGuard::acquire(self.compiled.machine_id(), instance_id)?;
        let mut deleted = false;
        self.persistence.with_instance_lock(instance_id, &mut || {
            deleted = self.persistence.delete(instance_id)?;
            Ok(())
        })?;
        Ok(deleted)
    }

    pub fn pause(&self, instance_id: &str) -> Result<InstanceSnapshot<S, C>, FsmError> {
        require_non_empty(instance_id, "instance_id")?;
        let _reentry = ReentrancyGuard::acquire(self.compiled.machine_id(), instance_id)?;
        let mut out = None;
        self.persistence.with_instance_lock(instance_id, &mut || {
            let mut snap = self.load_checked(instance_id)?;
            if snap.status == InstanceStatus::Running {
                let expected = snap.version;
                snap.status = InstanceStatus::Paused;
                snap.paused_at_ms = Some(self.clock.now_ms());
                self.commit_cas(&mut snap, expected)?;
            }
            out = Some(snap);
            Ok(())
        })?;
        Ok(out.unwrap())
    }

    pub fn restore(&self, instance_id: &str) -> Result<Option<InstanceSnapshot<S, C>>, FsmError> {
        require_non_empty(instance_id, "instance_id")?;
        let _reentry = ReentrancyGuard::acquire(self.compiled.machine_id(), instance_id)?;
        let mut out = None;
        self.persistence.with_instance_lock(instance_id, &mut || {
            let Some(mut snap) = self.persistence.load(instance_id)? else {
                return Ok(());
            };
            if snap.machine_id != self.compiled.machine_id() {
                return Ok(());
            }
            if snap.status == InstanceStatus::Paused {
                let expected = snap.version;
                let now = self.clock.now_ms();
                if let (Some(dl), Some(paused_at)) = (snap.deadline_ms, snap.paused_at_ms) {
                    let paused_ms = now.saturating_sub(paused_at);
                    snap.deadline_ms = Some(dl.saturating_add(paused_ms));
                }
                snap.status = InstanceStatus::Running;
                snap.resumed_at_ms = Some(now);
                snap.paused_at_ms = None;
                self.commit_cas(&mut snap, expected)?;
            }
            out = Some(snap);
            Ok(())
        })?;
        Ok(out)
    }

    pub fn reopen(
        &self,
        instance_id: &str,
        target_state: S,
        reason: &str,
    ) -> Result<InstanceSnapshot<S, C>, FsmError> {
        require_non_empty(instance_id, "instance_id")?;
        let st_def = self
            .compiled
            .state_def(&target_state)
            .ok_or_else(|| FsmError::StateNotFound(target_state.as_wire_str().into_owned()))?;
        let _reentry = ReentrancyGuard::acquire(self.compiled.machine_id(), instance_id)?;

        let mut out = None;
        self.persistence.with_instance_lock(instance_id, &mut || {
            let mut snap = self.load_checked(instance_id)?;
            let expected = snap.version;
            let now = self.clock.now_ms();
            let from = snap.current_state.clone();
            snap.current_state = target_state.clone();
            snap.status = if st_def.final_state {
                InstanceStatus::Completed
            } else {
                InstanceStatus::Running
            };
            snap.entered_at_ms = now;
            snap.deadline_ms = if st_def.final_state {
                None
            } else {
                st_def.timeout_ms.map(|ms| now.saturating_add(ms))
            };
            snap.paused_at_ms = None;
            snap.last_failure = None;
            self.push_history(
                &mut snap,
                StepRecord {
                    step_index: 0,
                    from_state: from,
                    to_state: target_state.clone(),
                    event: Some(format!("__reopen:{}", reason)),
                    transition_id: None,
                    timestamp_ms: now,
                    decision: None,
                },
            );
            self.commit_cas(&mut snap, expected)?;
            out = Some(snap);
            Ok(())
        })?;
        Ok(out.unwrap())
    }

    pub fn fire(
        &self,
        instance_id: &str,
        event: &str,
        input: InputMap,
    ) -> Result<TransitionResult<S>, FsmError> {
        require_non_empty(event, "event")?;
        self.operate(
            instance_id,
            None,
            Trigger::Event(event.to_owned()),
            Some(event),
            &input,
            self.random_source.as_ref(),
            None,
            None,
        )
    }

    pub fn fire_with_id(
        &self,
        instance_id: &str,
        event_id: &str,
        event: &str,
        input: InputMap,
    ) -> Result<TransitionResult<S>, FsmError> {
        require_non_empty(event_id, "event_id")?;
        require_non_empty(event, "event")?;
        self.operate(
            instance_id,
            Some(event_id),
            Trigger::Event(event.to_owned()),
            Some(event),
            &input,
            self.random_source.as_ref(),
            None,
            None,
        )
    }

    pub fn fire_with_options(
        &self,
        instance_id: &str,
        req: FireRequest,
    ) -> Result<TransitionResult<S>, FsmError> {
        require_non_empty(&req.event, "event")?;
        let rng = req
            .rng_override
            .as_deref()
            .unwrap_or_else(|| self.random_source.as_ref());
        self.operate(
            instance_id,
            req.event_id.as_deref(),
            Trigger::Event(req.event.clone()),
            Some(&req.event),
            &req.input,
            rng,
            None,
            req.trace_parent.as_deref(),
        )
    }

    pub fn evaluate(
        &self,
        instance_id: &str,
        event_id: Option<&str>,
        input: InputMap,
    ) -> Result<TransitionResult<S>, FsmError> {
        self.operate(
            instance_id,
            event_id,
            Trigger::Auto,
            None,
            &input,
            self.random_source.as_ref(),
            None,
            None,
        )
    }

    pub fn handle_timeout(
        &self,
        instance_id: &str,
        expected_version: u64,
        expected_state: &S,
    ) -> Result<TransitionResult<S>, FsmError> {
        let empty = InputMap::new();
        self.operate(
            instance_id,
            None,
            Trigger::Timeout,
            Some("__timeout"),
            &empty,
            self.random_source.as_ref(),
            Some((expected_version, expected_state)),
            None,
        )
    }

    /// Side-effect-free (no persistence write) bit-for-bit replay of one stochastic step
    /// against an immutable snapshot using a persisted `DecisionRecord`.
    pub fn replay_step(
        &self,
        snapshot: &InstanceSnapshot<S, C>,
        event: &str,
        input: &InputMap,
        record: &DecisionRecord,
    ) -> Result<TransitionResult<S>, FsmError> {
        if snapshot.machine_id != self.compiled.machine_id() {
            return Err(FsmError::DefinitionMismatch {
                instance_id: snapshot.instance_id.clone(),
                expected: self.compiled.machine_id().to_owned(),
                actual: snapshot.machine_id.clone(),
            });
        }
        if snapshot.definition_version != self.compiled.definition_version() {
            return Err(FsmError::DefinitionMismatch {
                instance_id: snapshot.instance_id.clone(),
                expected: self.compiled.definition_version().to_owned(),
                actual: snapshot.definition_version.clone(),
            });
        }
        let replay_rng = ReplaySource::from_record(record);
        let trigger = Trigger::Event(event.to_owned());
        let outcome = self.route_single_step(
            snapshot,
            &trigger,
            Some(event),
            input,
            None,
            record.step_index,
            &replay_rng,
        )?;
        if outcome.transition_id != record.chosen_transition_id {
            return Err(FsmError::ReplayMismatch(format!(
                "expected transition {:?}, replayed {:?}",
                record.chosen_transition_id, outcome.transition_id
            )));
        }
        let target_final = self
            .compiled
            .state_def(&outcome.target)
            .map(|d| d.final_state)
            .unwrap_or(false);
        let decisions = outcome.decision.into_iter().collect();
        Ok(TransitionResult {
            execution_id: next_exec_id(),
            transitioned: outcome.matched,
            duplicate: false,
            from_state: snapshot.current_state.clone(),
            to_state: outcome.target,
            transition_id: outcome.transition_id,
            snapshot_version: snapshot.version,
            completed: target_final,
            outputs: Vec::new(),
            steps: Vec::new(),
            decisions,
            output_available_at_ms: None,
            failed_phase: None,
            error_message: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn operate(
        &self,
        instance_id: &str,
        event_id: Option<&str>,
        trigger: Trigger,
        event_label: Option<&str>,
        input: &InputMap,
        rng: &dyn RandomSource,
        timeout_guard: Option<(u64, &S)>,
        trace_parent: Option<&str>,
    ) -> Result<TransitionResult<S>, FsmError> {
        require_non_empty(instance_id, "instance_id")?;
        let started = std::time::Instant::now();
        let _span = tracing::debug_span!(
            "parrot_fsm.operate",
            fsm.machine_id = %self.compiled.machine_id(),
            fsm.instance_id = %instance_id,
            fsm.event = event_label.unwrap_or("__auto"),
            fsm.has_trace = trace_parent.is_some(),
        )
        .entered();
        let _reentry = ReentrancyGuard::acquire(self.compiled.machine_id(), instance_id)?;

        let mut result_out: Option<TransitionResult<S>> = None;
        self.persistence.with_instance_lock(instance_id, &mut || {
            let (mut snap, was_taken) = self.take_checked(instance_id)?;

            // Helper to restore untouched snapshot if we return early on an error/no-op
            macro_rules! restore_and_return {
                ($ret:expr) => {{
                    if was_taken {
                        let _ = self.persistence.restore_untouched(snap);
                    }
                    return $ret;
                }};
            }

            // 1. Idempotency check BEFORE any RNG draw or guard evaluation!
            if let Some(eid) = event_id {
                if let Some(existing) = snap.dedup_window.iter().find(|e| e.event_id == eid) {
                    let mut dup = existing.result.clone();
                    dup.duplicate = true;
                    result_out = Some(dup);
                    restore_and_return!(Ok(()));
                }
            }

            // 2. Stale-version + stale-state guard for timeouts
            if let Some((exp_ver, exp_state)) = timeout_guard {
                if snap.version != exp_ver || &snap.current_state != exp_state || !snap.is_running()
                {
                    result_out = Some(TransitionResult {
                        execution_id: next_exec_id(),
                        transitioned: false,
                        duplicate: false,
                        from_state: snap.current_state.clone(),
                        to_state: snap.current_state.clone(),
                        transition_id: None,
                        snapshot_version: snap.version,
                        completed: snap.is_completed(),
                        outputs: Vec::new(),
                        steps: Vec::new(),
                        decisions: Vec::new(),
                        output_available_at_ms: None,
                        failed_phase: None,
                        error_message: None,
                    });
                    restore_and_return!(Ok(()));
                }
                self.listener.on_timeout(
                    self.compiled.machine_id(),
                    instance_id,
                    &snap.current_state,
                );
            }

            // 3. Status guards
            match snap.status {
                InstanceStatus::Running => {}
                InstanceStatus::Paused => {
                    restore_and_return!(Err(FsmError::InstancePaused {
                        instance_id: instance_id.to_owned(),
                    }));
                }
                InstanceStatus::Completed => {
                    let st_str = snap.current_state.as_wire_str().into_owned();
                    restore_and_return!(Err(FsmError::TerminalState {
                        instance_id: instance_id.to_owned(),
                        state: st_str,
                    }));
                }
                InstanceStatus::Failed => {
                    restore_and_return!(Err(FsmError::InstanceFailed {
                        instance_id: instance_id.to_owned(),
                    }));
                }
            }

            let expected_version = snap.version;
            let start_state = snap.current_state.clone();
            let now = self.clock.now_ms();
            let exec_id = next_exec_id();

            // 4. Route primary step (deterministic fast path or shared TrialScope)
            let outcome =
                match self.route_single_step(&snap, &trigger, event_label, input, event_id, 0, rng)
                {
                    Ok(o) => o,
                    Err(e) => restore_and_return!(Err(e)),
                };

            let mut all_outputs = Vec::new();
            let mut all_steps = Vec::new();
            let mut all_decisions = Vec::new();
            let mut failed_phase = None;
            let mut error_message = None;

            if let Some(dec) = &outcome.decision {
                self.listener
                    .on_decision(self.compiled.machine_id(), instance_id, dec);
                all_decisions.push(dec.clone());
            }

            if !outcome.matched {
                // Stay in current state: run `during_actions` if declared
                let has_during = self
                    .compiled
                    .state_def(&snap.current_state)
                    .map(|d| !d.during_actions.is_empty())
                    .unwrap_or(false);
                if has_during {
                    let during_actions = &self
                        .compiled
                        .state_def(&snap.current_state)
                        .unwrap()
                        .during_actions;
                    let mut completed_actions = Vec::new();
                    let mut ctx_delta = BTreeMap::new();
                    if let Err((act, reason)) = self.run_action_list(
                        &mut snap,
                        during_actions,
                        "during",
                        event_label,
                        input,
                        &outcome.realized_rvs,
                        trace_parent,
                        &mut all_outputs,
                        &mut completed_actions,
                        &mut ctx_delta,
                    ) {
                        failed_phase = Some(FailurePhase::During);
                        error_message = Some(format!("action '{}' failed: {}", act, reason));
                        self.mark_failed(
                            &mut snap,
                            FailurePhase::During,
                            Some(act),
                            reason,
                            completed_actions,
                            all_outputs.clone(),
                            ctx_delta,
                            outcome.decision.clone(),
                            now,
                        );
                    }
                }
                if snap.status == InstanceStatus::Running && !all_outputs.is_empty() {
                    self.push_outputs(&mut snap, &all_outputs);
                }

                let res = TransitionResult {
                    execution_id: exec_id,
                    transitioned: false,
                    duplicate: false,
                    from_state: start_state.clone(),
                    to_state: snap.current_state.clone(),
                    transition_id: None,
                    snapshot_version: expected_version + 1,
                    completed: snap.is_completed(),
                    outputs: all_outputs,
                    steps: all_steps,
                    decisions: all_decisions,
                    output_available_at_ms: None,
                    failed_phase,
                    error_message,
                };

                // Persist if failed, had outputs, had a stochastic decision, or has event_id to dedup
                if failed_phase.is_some()
                    || !res.outputs.is_empty()
                    || !res.decisions.is_empty()
                    || event_id.is_some()
                {
                    if let Some(eid) = event_id {
                        self.push_dedup(&mut snap, eid, &res);
                    }
                    self.commit_owned(snap, expected_version, was_taken)?;
                } else {
                    let mut clean = res;
                    clean.snapshot_version = snap.version;
                    result_out = Some(clean);
                    restore_and_return!(Ok(()));
                }

                result_out = Some(res);
                return Ok(());
            }

            // 5. Execute transition lifecycle: exit -> transition actions -> state switch -> entry
            let transition_id = outcome.transition_id.clone();
            let mut transition_failed = false;
            let mut completed_actions = Vec::new();
            let mut ctx_delta = BTreeMap::new();

            // Bind any realized RVs configured with `bind_to_context`
            for (var_id, val) in &outcome.realized_rvs {
                if let Some(spec) = self
                    .compiled
                    .rv_spec_in_bucket(&start_state, &trigger, var_id)
                {
                    if let Some(ctx_key) = &spec.bind_to_context {
                        let mut delta = BTreeMap::new();
                        delta.insert(ctx_key.clone(), val.to_json_value());
                        if let Err(e) = snap.context.apply_delta(&delta) {
                            restore_and_return!(Err(e));
                        }
                        ctx_delta.insert(ctx_key.clone(), val.to_json_value());
                    }
                }
            }

            let is_self_loop = outcome.target == start_state;
            let from_def = self.compiled.state_def(&start_state).unwrap();
            let to_def = self.compiled.state_def(&outcome.target).unwrap();

            if !is_self_loop && !from_def.exit_actions.is_empty() {
                if let Err((act, reason)) = self.run_action_list(
                    &mut snap,
                    &from_def.exit_actions,
                    "exit",
                    event_label,
                    input,
                    &outcome.realized_rvs,
                    trace_parent,
                    &mut all_outputs,
                    &mut completed_actions,
                    &mut ctx_delta,
                ) {
                    transition_failed = true;
                    failed_phase = Some(FailurePhase::Exit);
                    error_message = Some(format!("action '{}' failed: {}", act, reason));
                    self.mark_failed(
                        &mut snap,
                        FailurePhase::Exit,
                        Some(act),
                        reason,
                        completed_actions.clone(),
                        all_outputs.clone(),
                        ctx_delta.clone(),
                        outcome.decision.clone(),
                        now,
                    );
                }
            }

            // Phase: transition actions
            if !transition_failed && !outcome.actions.is_empty() {
                if let Err((act, reason)) = self.run_action_list(
                    &mut snap,
                    &outcome.actions,
                    "transition",
                    event_label,
                    input,
                    &outcome.realized_rvs,
                    trace_parent,
                    &mut all_outputs,
                    &mut completed_actions,
                    &mut ctx_delta,
                ) {
                    transition_failed = true;
                    failed_phase = Some(FailurePhase::Transition);
                    error_message = Some(format!("action '{}' failed: {}", act, reason));
                    self.mark_failed(
                        &mut snap,
                        FailurePhase::Transition,
                        Some(act),
                        reason,
                        completed_actions.clone(),
                        all_outputs.clone(),
                        ctx_delta.clone(),
                        outcome.decision.clone(),
                        now,
                    );
                }
            }

            // Switch state & record step
            if !transition_failed {
                snap.current_state = outcome.target.clone();
                snap.entered_at_ms = now;
                snap.deadline_ms = if to_def.final_state {
                    None
                } else {
                    to_def.timeout_ms.map(|ms| now.saturating_add(ms))
                };

                let step = StepRecord {
                    step_index: 0,
                    from_state: start_state.clone(),
                    to_state: outcome.target.clone(),
                    event: event_label.map(str::to_owned),
                    transition_id: transition_id.clone(),
                    timestamp_ms: now,
                    decision: outcome.decision.clone(),
                };
                self.listener
                    .on_transition(self.compiled.machine_id(), instance_id, &step);
                self.push_history(&mut snap, step.clone());
                all_steps.push(step);

                // Phase: entry (or during on self-loop)
                let post_actions = if is_self_loop {
                    &to_def.during_actions
                } else {
                    &to_def.entry_actions
                };
                if !post_actions.is_empty() {
                    let post_phase = if is_self_loop {
                        FailurePhase::During
                    } else {
                        FailurePhase::Entry
                    };
                    let post_phase_str = if is_self_loop { "during" } else { "entry" };

                    if let Err((act, reason)) = self.run_action_list(
                        &mut snap,
                        post_actions,
                        post_phase_str,
                        event_label,
                        input,
                        &outcome.realized_rvs,
                        trace_parent,
                        &mut all_outputs,
                        &mut completed_actions,
                        &mut ctx_delta,
                    ) {
                        transition_failed = true;
                        failed_phase = Some(post_phase);
                        error_message = Some(format!("action '{}' failed: {}", act, reason));
                        self.mark_failed(
                            &mut snap,
                            post_phase,
                            Some(act),
                            reason,
                            completed_actions,
                            all_outputs.clone(),
                            ctx_delta,
                            outcome.decision.clone(),
                            now,
                        );
                    }
                }
            }

            // Complete if final, else run bounded AUTO micro-steps
            if !transition_failed {
                if to_def.final_state {
                    snap.status = InstanceStatus::Completed;
                    snap.deadline_ms = None;
                } else if !self
                    .compiled
                    .exact_rules_slice(&snap.current_state, &Trigger::Auto)
                    .is_empty()
                {
                    let mut auto_outputs = Vec::new();
                    match self.run_auto_steps(
                        &mut snap,
                        input,
                        event_id,
                        trace_parent,
                        rng,
                        &mut all_steps,
                        &mut all_decisions,
                        &mut auto_outputs,
                    ) {
                        Ok(Some((fp, err))) => {
                            failed_phase = Some(fp);
                            error_message = Some(err);
                        }
                        Ok(None) => {}
                        Err(e) => restore_and_return!(Err(e)),
                    }
                    all_outputs.extend(auto_outputs);
                }
                if !all_outputs.is_empty() {
                    self.push_outputs(&mut snap, &all_outputs);
                }
            }

            let output_available_at_ms = self
                .compiled
                .state_def(&snap.current_state)
                .and_then(|d| d.completion_delay_ms)
                .map(|delay| now.saturating_add(delay));

            let res = TransitionResult {
                execution_id: exec_id,
                transitioned: !transition_failed || snap.current_state != start_state,
                duplicate: false,
                from_state: start_state,
                to_state: snap.current_state.clone(),
                transition_id,
                snapshot_version: expected_version + 1,
                completed: snap.is_completed(),
                outputs: all_outputs,
                steps: all_steps,
                decisions: all_decisions,
                output_available_at_ms,
                failed_phase,
                error_message,
            };

            if let Some(eid) = event_id {
                self.push_dedup(&mut snap, eid, &res);
            }
            self.commit_owned(snap, expected_version, was_taken)?;
            result_out = Some(res);
            Ok(())
        })?;

        let final_res = result_out.expect("result populated under lock");
        self.listener.on_fire_complete(
            self.compiled.machine_id(),
            instance_id,
            started.elapsed().as_micros() as u64,
            !final_res.decisions.is_empty(),
            final_res.duplicate,
            final_res.transitioned,
        );
        Ok(final_res)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_auto_steps(
        &self,
        snap: &mut InstanceSnapshot<S, C>,
        input: &InputMap,
        event_id: Option<&str>,
        trace_parent: Option<&str>,
        rng: &dyn RandomSource,
        all_steps: &mut Vec<StepRecord<S>>,
        all_decisions: &mut Vec<DecisionRecord>,
        all_outputs: &mut Vec<String>,
    ) -> Result<Option<(FailurePhase, String)>, FsmError> {
        let mut step_idx: u32 = 1;
        while snap.status == InstanceStatus::Running {
            if (step_idx as usize) > self.options.max_auto_steps {
                return Err(FsmError::MaxAutoStepsExceeded {
                    instance_id: snap.instance_id.clone(),
                    limit: self.options.max_auto_steps,
                });
            }
            let rules = self.compiled.rules_for(&snap.current_state, &Trigger::Auto);
            if rules.is_empty() {
                break;
            }
            let outcome = self.route_single_step(
                snap,
                &Trigger::Auto,
                Some("__auto"),
                input,
                event_id,
                step_idx,
                rng,
            )?;
            if let Some(dec) = &outcome.decision {
                self.listener
                    .on_decision(self.compiled.machine_id(), &snap.instance_id, dec);
                all_decisions.push(dec.clone());
            }
            if !outcome.matched {
                break;
            }
            let now = self.clock.now_ms();
            let from = snap.current_state.clone();
            let from_def = self.compiled.state_def(&from).unwrap().clone();
            let to_def = self.compiled.state_def(&outcome.target).unwrap().clone();
            let mut completed_actions = Vec::new();
            let mut ctx_delta = BTreeMap::new();

            for (var_id, val) in &outcome.realized_rvs {
                if let Some(spec) = self
                    .compiled
                    .rv_spec_in_bucket(&from, &Trigger::Auto, var_id)
                {
                    if let Some(ctx_key) = &spec.bind_to_context {
                        let mut delta = BTreeMap::new();
                        delta.insert(ctx_key.clone(), val.to_json_value());
                        snap.context.apply_delta(&delta)?;
                        ctx_delta.insert(ctx_key.clone(), val.to_json_value());
                    }
                }
            }

            if outcome.target != from {
                if let Err((act, reason)) = self.run_action_list(
                    snap,
                    &from_def.exit_actions,
                    "exit",
                    Some("__auto"),
                    input,
                    &outcome.realized_rvs,
                    trace_parent,
                    all_outputs,
                    &mut completed_actions,
                    &mut ctx_delta,
                ) {
                    let msg = format!("action '{}' failed: {}", act, reason);
                    self.mark_failed(
                        snap,
                        FailurePhase::Exit,
                        Some(act),
                        reason,
                        completed_actions,
                        all_outputs.clone(),
                        ctx_delta,
                        outcome.decision,
                        now,
                    );
                    return Ok(Some((FailurePhase::Exit, msg)));
                }
            }

            if let Err((act, reason)) = self.run_action_list(
                snap,
                &outcome.actions,
                "transition",
                Some("__auto"),
                input,
                &outcome.realized_rvs,
                trace_parent,
                all_outputs,
                &mut completed_actions,
                &mut ctx_delta,
            ) {
                let msg = format!("action '{}' failed: {}", act, reason);
                self.mark_failed(
                    snap,
                    FailurePhase::Transition,
                    Some(act),
                    reason,
                    completed_actions,
                    all_outputs.clone(),
                    ctx_delta,
                    outcome.decision,
                    now,
                );
                return Ok(Some((FailurePhase::Transition, msg)));
            }

            snap.current_state = outcome.target.clone();
            snap.entered_at_ms = now;
            snap.deadline_ms = if to_def.final_state {
                None
            } else {
                to_def.timeout_ms.map(|ms| now.saturating_add(ms))
            };

            let step = StepRecord {
                step_index: step_idx,
                from_state: from,
                to_state: outcome.target.clone(),
                event: Some("__auto".into()),
                transition_id: outcome.transition_id.clone(),
                timestamp_ms: now,
                decision: outcome.decision.clone(),
            };
            self.listener
                .on_transition(self.compiled.machine_id(), &snap.instance_id, &step);
            self.push_history(snap, step.clone());
            all_steps.push(step);

            if let Err((act, reason)) = self.run_action_list(
                snap,
                &to_def.entry_actions,
                "entry",
                Some("__auto"),
                input,
                &outcome.realized_rvs,
                trace_parent,
                all_outputs,
                &mut completed_actions,
                &mut ctx_delta,
            ) {
                let msg = format!("action '{}' failed: {}", act, reason);
                self.mark_failed(
                    snap,
                    FailurePhase::Entry,
                    Some(act),
                    reason,
                    completed_actions,
                    all_outputs.clone(),
                    ctx_delta,
                    outcome.decision,
                    now,
                );
                return Ok(Some((FailurePhase::Entry, msg)));
            }

            if to_def.final_state {
                snap.status = InstanceStatus::Completed;
                snap.deadline_ms = None;
                break;
            }
            step_idx += 1;
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn route_single_step(
        &self,
        snap: &InstanceSnapshot<S, C>,
        trigger: &Trigger,
        event_label: Option<&str>,
        input: &InputMap,
        event_id: Option<&str>,
        step_index: u32,
        rng: &dyn RandomSource,
    ) -> Result<RoutingOutcome<S>, FsmError> {
        // FAST PATH: Purely deterministic machine with exact slice lookup -> ZERO Vec allocation,
        // ZERO TrialScope, ZERO RNG, ZERO DecisionRecord!
        if self.compiled.is_purely_deterministic() {
            let exact_rules = self
                .compiled
                .exact_rules_slice(&snap.current_state, trigger);
            let any_rules = if matches!(trigger, Trigger::Event(_)) {
                self.compiled
                    .exact_rules_slice(&snap.current_state, &Trigger::AnyEvent)
            } else {
                &[]
            };
            if exact_rules.is_empty() && any_rules.is_empty() {
                return Ok(RoutingOutcome {
                    matched: false,
                    target: snap.current_state.clone(),
                    transition_id: None,
                    actions: Vec::new(),
                    decision: None,
                    realized_rvs: BTreeMap::new(),
                });
            }
            let empty_rvs = BTreeMap::new();
            if any_rules.is_empty() {
                for rule in exact_rules {
                    if let CompiledRule::Transition(t) = rule {
                        let matched = self.eval_deterministic_guard(
                            &t.guard,
                            &snap.instance_id,
                            event_label,
                            &snap.context,
                            input,
                            &empty_rvs,
                        )?;
                        if matched {
                            return Ok(RoutingOutcome {
                                matched: true,
                                target: t.to.clone(),
                                transition_id: Some(t.id.clone()),
                                actions: t.actions.clone(),
                                decision: None,
                                realized_rvs: empty_rvs,
                            });
                        }
                    }
                }
                return Ok(RoutingOutcome {
                    matched: false,
                    target: snap.current_state.clone(),
                    transition_id: None,
                    actions: Vec::new(),
                    decision: None,
                    realized_rvs: empty_rvs,
                });
            }
        }

        let rules = self.compiled.rules_for(&snap.current_state, trigger);
        if rules.is_empty() {
            return Ok(RoutingOutcome {
                matched: false,
                target: snap.current_state.clone(),
                transition_id: None,
                actions: Vec::new(),
                decision: None,
                realized_rvs: BTreeMap::new(),
            });
        }

        // FAST PATH: Purely deterministic bucket -> ZERO TrialScope, ZERO RNG, ZERO DecisionRecord!
        if !self
            .compiled
            .is_bucket_stochastic(&snap.current_state, trigger)
        {
            let empty_rvs = BTreeMap::new();
            for rule in rules {
                if let CompiledRule::Transition(t) = rule {
                    let matched = self.eval_deterministic_guard(
                        &t.guard,
                        &snap.instance_id,
                        event_label,
                        &snap.context,
                        input,
                        &empty_rvs,
                    )?;
                    if matched {
                        return Ok(RoutingOutcome {
                            matched: true,
                            target: t.to.clone(),
                            transition_id: Some(t.id.clone()),
                            actions: t.actions.clone(),
                            decision: None,
                            realized_rvs: empty_rvs,
                        });
                    }
                }
            }
            return Ok(RoutingOutcome {
                matched: false,
                target: snap.current_state.clone(),
                transition_id: None,
                actions: Vec::new(),
                decision: None,
                realized_rvs: empty_rvs,
            });
        }

        // STOCHASTIC / MULTI-RV PATH: Shared TrialScope across all candidate rules
        let mut scope = TrialScope::new(
            rng,
            self.compiled.machine_id().to_owned(),
            self.compiled.definition_version().to_owned(),
            snap.instance_id.clone(),
            snap.version,
            event_id.map(str::to_owned),
            step_index,
        );

        for rule in rules {
            match rule {
                CompiledRule::Transition(t) => {
                    let matched = self.eval_guard_with_scope(
                        &t.guard,
                        &snap.current_state,
                        trigger,
                        &snap.instance_id,
                        event_label,
                        &snap.context,
                        input,
                        &mut scope,
                    )?;
                    scope.rule_trace.push(RuleEvalTrace {
                        rule_id: t.id.clone(),
                        priority: t.priority,
                        matched,
                        reason: None,
                    });
                    if matched {
                        let realized = scope.realizations.clone();
                        let decision = scope.into_decision_record(Some(t.id.clone()));
                        return Ok(RoutingOutcome {
                            matched: true,
                            target: t.to.clone(),
                            transition_id: Some(t.id.clone()),
                            actions: t.actions.clone(),
                            decision,
                            realized_rvs: realized,
                        });
                    }
                }
                CompiledRule::StochasticGroup(group) => {
                    let group_ok = self.eval_guard_with_scope(
                        &group.guard,
                        &snap.current_state,
                        trigger,
                        &snap.instance_id,
                        event_label,
                        &snap.context,
                        input,
                        &mut scope,
                    )?;
                    if !group_ok {
                        scope.rule_trace.push(RuleEvalTrace {
                            rule_id: group.id.clone(),
                            priority: group.priority,
                            matched: false,
                            reason: Some("group guard false".into()),
                        });
                        continue;
                    }
                    let outcome = self.eval_stochastic_group(
                        group,
                        &snap.current_state,
                        trigger,
                        &snap.instance_id,
                        event_label,
                        &snap.context,
                        input,
                        &mut scope,
                    )?;
                    scope.rule_trace.push(RuleEvalTrace {
                        rule_id: group.id.clone(),
                        priority: group.priority,
                        matched: outcome.0,
                        reason: None,
                    });
                    let (matched, target, tid, actions) = outcome;
                    let realized = scope.realizations.clone();
                    let decision = scope.into_decision_record(tid.clone());
                    return Ok(RoutingOutcome {
                        matched,
                        target,
                        transition_id: tid,
                        actions,
                        decision,
                        realized_rvs: realized,
                    });
                }
            }
        }

        let realized = scope.realizations.clone();
        let decision = scope.into_decision_record(None);
        Ok(RoutingOutcome {
            matched: false,
            target: snap.current_state.clone(),
            transition_id: None,
            actions: Vec::new(),
            decision,
            realized_rvs: realized,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_stochastic_group(
        &self,
        group: &StochasticBranchGroup<S>,
        current_state: &S,
        trigger: &Trigger,
        instance_id: &str,
        event_label: Option<&str>,
        context: &C,
        input: &InputMap,
        scope: &mut TrialScope<'_>,
    ) -> Result<(bool, S, Option<String>, Vec<String>), FsmError> {
        let mut eligible: Vec<(usize, f64)> = Vec::new();
        let mut evaluated_meta: Vec<EvaluatedBranch> = Vec::with_capacity(group.branches.len());

        for (idx, branch) in group.branches.iter().enumerate() {
            let ok = self.eval_guard_with_scope(
                &branch.guard,
                current_state,
                trigger,
                instance_id,
                event_label,
                context,
                input,
                scope,
            )?;
            if !ok {
                evaluated_meta.push(EvaluatedBranch {
                    branch_id: branch.id.clone(),
                    target_state: branch.to.as_wire_str().into_owned(),
                    eligible: false,
                    normalized_probability: 0.0,
                });
                continue;
            }
            let w = match &branch.weight {
                BranchWeight::Prob(p) => p.to_f64(),
                BranchWeight::Weight(w) => w.to_f64(),
                BranchWeight::Dynamic { evaluator } => {
                    let ev = self.distribution_evaluators.get(evaluator).ok_or_else(|| {
                        FsmError::DistributionFailed {
                            evaluator: evaluator.clone(),
                            message: "distribution evaluator not registered".into(),
                        }
                    })?;
                    let empty_params = BTreeMap::new();
                    let eval_ctx = EvalContext {
                        machine_id: self.compiled.machine_id(),
                        instance_id,
                        event: event_label,
                        context,
                        input,
                        params: &empty_params,
                        realized_rvs: &scope.realizations,
                    };
                    ev.branch_weight(&eval_ctx)
                        .map_err(|msg| FsmError::DistributionFailed {
                            evaluator: evaluator.clone(),
                            message: msg,
                        })?
                }
            };
            if w > 0.0 {
                eligible.push((idx, w));
            }
            evaluated_meta.push(EvaluatedBranch {
                branch_id: branch.id.clone(),
                target_state: branch.to.as_wire_str().into_owned(),
                eligible: w > 0.0,
                normalized_probability: w,
            });
        }

        let total_w: f64 = eligible.iter().map(|(_, w)| *w).sum();

        // Compute normalized probabilities under the declared RemainderPolicy
        let (norm_probs, remainder_prob): (Vec<(usize, f64)>, f64) = match &group.remainder {
            RemainderPolicy::Renormalize => {
                if total_w <= 0.0 {
                    scope.normalized_branches = Some(evaluated_meta);
                    return Ok((false, current_state.clone(), None, Vec::new()));
                }
                let probs: Vec<(usize, f64)> =
                    eligible.iter().map(|(i, w)| (*i, w / total_w)).collect();
                (probs, 0.0)
            }
            RemainderPolicy::Stay | RemainderPolicy::Fallback(_) => {
                if total_w > 1.0 + 1e-9 {
                    return Err(FsmError::StochasticFailure {
                        group_id: group.id.clone(),
                        message: format!(
                            "eligible branch probabilities sum to {:.6} > 1.0 under {:?}",
                            total_w, group.remainder
                        ),
                    });
                }
                let probs: Vec<(usize, f64)> = eligible.to_vec();
                (probs, (1.0 - total_w).max(0.0))
            }
            RemainderPolicy::Fail => {
                if total_w <= 0.0 {
                    return Err(FsmError::StochasticFailure {
                        group_id: group.id.clone(),
                        message:
                            "no eligible branches with positive weight under RemainderPolicy::Fail"
                                .into(),
                    });
                }
                if (total_w - 1.0).abs() > 1e-6 {
                    return Err(FsmError::StochasticFailure {
                        group_id: group.id.clone(),
                        message: format!(
                            "eligible branch probabilities sum to {:.6} != 1.0 under RemainderPolicy::Fail",
                            total_w
                        ),
                    });
                }
                let probs: Vec<(usize, f64)> =
                    eligible.iter().map(|(i, w)| (*i, w / total_w)).collect();
                (probs, 0.0)
            }
        };

        for (idx, p) in &norm_probs {
            evaluated_meta[*idx].normalized_probability = *p;
        }
        scope.normalized_branches = Some(evaluated_meta);

        // Draw one uniform U(0,1) for this group and record it in TrialScope for exact replay
        let synth_var = format!("__group:{}:u01", group.id);
        let u = scope.draw_synthetic_u01(&synth_var)?;
        scope.record_draw(RealizedDraw {
            var_id: synth_var,
            distribution_summary: format!("StochasticGroup({})", group.id),
            value: RvValue::Float(u),
            probability_mass: None,
        });

        let mut acc = 0.0;
        for (idx, p) in &norm_probs {
            acc += *p;
            if u < acc {
                let b = &group.branches[*idx];
                return Ok((
                    true,
                    b.to.clone(),
                    Some(format!("{}:{}", group.id, b.id)),
                    b.actions.clone(),
                ));
            }
        }

        // Fell into remainder probability mass (or floating point tail)
        if remainder_prob > 0.0 {
            match &group.remainder {
                RemainderPolicy::Stay => Ok((false, current_state.clone(), None, Vec::new())),
                RemainderPolicy::Fallback(fb) => Ok((
                    true,
                    fb.clone(),
                    Some(format!("{}:__fallback", group.id)),
                    Vec::new(),
                )),
                _ => Ok((false, current_state.clone(), None, Vec::new())),
            }
        } else if let Some((last_idx, _)) = norm_probs.last() {
            let b = &group.branches[*last_idx];
            Ok((
                true,
                b.to.clone(),
                Some(format!("{}:{}", group.id, b.id)),
                b.actions.clone(),
            ))
        } else {
            Ok((false, current_state.clone(), None, Vec::new()))
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn ensure_rv_sampled(
        &self,
        var_id: &str,
        current_state: &S,
        trigger: &Trigger,
        instance_id: &str,
        event_label: Option<&str>,
        context: &C,
        input: &InputMap,
        scope: &mut TrialScope<'_>,
    ) -> Result<RvValue, FsmError> {
        if let Some(existing) = scope.realizations.get(var_id) {
            return Ok(existing.clone());
        }
        let spec = self
            .compiled
            .rv_spec_in_bucket(current_state, trigger, var_id)
            .ok_or_else(|| {
                FsmError::Internal(format!("undeclared random variable '{}'", var_id))
            })?;

        // First sample any upstream dependencies (DAG is guaranteed acyclic at compile time)
        let mut deps = Vec::new();
        spec.distribution.collect_dependencies(&mut deps);
        for dep in deps {
            self.ensure_rv_sampled(
                &dep,
                current_state,
                trigger,
                instance_id,
                event_label,
                context,
                input,
                scope,
            )?;
        }

        // Check replay override first
        let coord = scope.coord_for(var_id);
        if let Some(replayed) = scope.rng.replay_value(&coord) {
            scope.record_draw(RealizedDraw {
                var_id: var_id.to_owned(),
                distribution_summary: spec.distribution.summary(),
                value: replayed.clone(),
                probability_mass: None,
            });
            return Ok(replayed);
        }

        // Resolve Conditional and Dynamic distributions to a concrete DistributionSpec
        let resolved_ref = spec.distribution.resolve_conditional(&scope.realizations)?;
        let owned_dynamic;
        let concrete: &DistributionSpec = match resolved_ref {
            DistributionSpec::Dynamic { evaluator, .. } => {
                let ev = self.distribution_evaluators.get(evaluator).ok_or_else(|| {
                    FsmError::DistributionFailed {
                        evaluator: evaluator.clone(),
                        message: "distribution evaluator not registered".into(),
                    }
                })?;
                let empty_params = BTreeMap::new();
                let eval_ctx = EvalContext {
                    machine_id: self.compiled.machine_id(),
                    instance_id,
                    event: event_label,
                    context,
                    input,
                    params: &empty_params,
                    realized_rvs: &scope.realizations,
                };
                owned_dynamic =
                    ev.distribution(&eval_ctx)
                        .map_err(|msg| FsmError::DistributionFailed {
                            evaluator: evaluator.clone(),
                            message: msg,
                        })?;
                if let Err(msg) = owned_dynamic.validate() {
                    return Err(FsmError::DistributionFailed {
                        evaluator: evaluator.clone(),
                        message: msg,
                    });
                }
                &owned_dynamic
            }
            other => other,
        };

        let mut substream = scope.rng.substream(&scope.trial_nonce, &coord);
        let (val, mass) = concrete.sample_concrete(&mut substream)?;
        scope.record_draw(RealizedDraw {
            var_id: var_id.to_owned(),
            distribution_summary: concrete.summary(),
            value: val.clone(),
            probability_mass: mass,
        });
        Ok(val)
    }

    pub(crate) fn eval_deterministic_guard(
        &self,
        guard: &GuardExpr,
        instance_id: &str,
        event_label: Option<&str>,
        context: &C,
        input: &InputMap,
        realized_rvs: &BTreeMap<VarId, RvValue>,
    ) -> Result<bool, FsmError> {
        match guard {
            GuardExpr::Always => Ok(true),
            GuardExpr::Never => Ok(false),
            GuardExpr::CtxExists { key } => Ok(context.get_value(key).is_some()),
            GuardExpr::CtxEq { key, value } => Ok(context.get_value(key).as_ref() == Some(value)),
            GuardExpr::CtxCmp { key, cmp, value } => Ok(compare_json_opt(
                context.get_value(key).as_ref(),
                *cmp,
                value,
            )),
            GuardExpr::CtxIn { key, values } => Ok(context
                .get_value(key)
                .map(|v| values.iter().any(|x| x == &v))
                .unwrap_or(false)),
            GuardExpr::PayloadEq { key, value } => Ok(input.get(key) == Some(value)),
            GuardExpr::PayloadCmp { key, cmp, value } => {
                Ok(compare_json_opt(input.get(key), *cmp, value))
            }
            GuardExpr::Custom { name, params } => {
                let ev = self.condition_evaluators.get(name).ok_or_else(|| {
                    FsmError::ConditionFailed {
                        evaluator: name.clone(),
                        message: "condition evaluator not registered".into(),
                    }
                })?;
                let eval_ctx = EvalContext {
                    machine_id: self.compiled.machine_id(),
                    instance_id,
                    event: event_label,
                    context,
                    input,
                    params,
                    realized_rvs,
                };
                let outcome = ev
                    .evaluate(&eval_ctx)
                    .map_err(|msg| FsmError::ConditionFailed {
                        evaluator: name.clone(),
                        message: msg,
                    })?;
                Ok(outcome.matched)
            }
            GuardExpr::RvBool { var } => Ok(realized_rvs
                .get(var)
                .and_then(RvValue::as_bool)
                .unwrap_or(false)),
            GuardExpr::RvEq { var, value } => Ok(realized_rvs
                .get(var)
                .map(|v| rv_values_equal(v, value))
                .unwrap_or(false)),
            GuardExpr::RvIn { var, values } => Ok(realized_rvs
                .get(var)
                .map(|v| values.iter().any(|x| rv_values_equal(v, x)))
                .unwrap_or(false)),
            GuardExpr::RvCmp {
                var,
                cmp,
                threshold,
            } => Ok(eval_rv_cmp(realized_rvs.get(var), *cmp, threshold.as_f64())),
            GuardExpr::RvBetween {
                var,
                low,
                high,
                inclusive_low,
                inclusive_high,
            } => Ok(realized_rvs
                .get(var)
                .and_then(RvValue::as_f64)
                .map(|v| {
                    let lo_ok = if *inclusive_low {
                        v >= low.as_f64()
                    } else {
                        v > low.as_f64()
                    };
                    let hi_ok = if *inclusive_high {
                        v <= high.as_f64()
                    } else {
                        v < high.as_f64()
                    };
                    lo_ok && hi_ok
                })
                .unwrap_or(false)),
            GuardExpr::RvCmpCtx { var, cmp, ctx_key } => {
                let Some(rhs) = context.get_value(ctx_key).and_then(|v| v.as_f64()) else {
                    return Ok(false);
                };
                Ok(eval_rv_cmp(realized_rvs.get(var), *cmp, rhs))
            }
            GuardExpr::RvCmpRv { left, cmp, right } => {
                let Some(rhs) = realized_rvs.get(right).and_then(RvValue::as_f64) else {
                    return Ok(false);
                };
                Ok(eval_rv_cmp(realized_rvs.get(left), *cmp, rhs))
            }
            GuardExpr::And { exprs } => {
                for e in exprs {
                    if !self.eval_deterministic_guard(
                        e,
                        instance_id,
                        event_label,
                        context,
                        input,
                        realized_rvs,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            GuardExpr::Or { exprs } => {
                for e in exprs {
                    if self.eval_deterministic_guard(
                        e,
                        instance_id,
                        event_label,
                        context,
                        input,
                        realized_rvs,
                    )? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            GuardExpr::Not { expr } => Ok(!self.eval_deterministic_guard(
                expr,
                instance_id,
                event_label,
                context,
                input,
                realized_rvs,
            )?),
            GuardExpr::Xor { left, right } => {
                let l = self.eval_deterministic_guard(
                    left,
                    instance_id,
                    event_label,
                    context,
                    input,
                    realized_rvs,
                )?;
                let r = self.eval_deterministic_guard(
                    right,
                    instance_id,
                    event_label,
                    context,
                    input,
                    realized_rvs,
                )?;
                Ok(l ^ r)
            }
            GuardExpr::Implies {
                premise,
                conclusion,
            } => {
                let p = self.eval_deterministic_guard(
                    premise,
                    instance_id,
                    event_label,
                    context,
                    input,
                    realized_rvs,
                )?;
                if !p {
                    return Ok(true);
                }
                self.eval_deterministic_guard(
                    conclusion,
                    instance_id,
                    event_label,
                    context,
                    input,
                    realized_rvs,
                )
            }
            GuardExpr::AtLeast { k, exprs } => {
                let mut count = 0usize;
                for (i, e) in exprs.iter().enumerate() {
                    if self.eval_deterministic_guard(
                        e,
                        instance_id,
                        event_label,
                        context,
                        input,
                        realized_rvs,
                    )? {
                        count += 1;
                        if count >= *k {
                            return Ok(true);
                        }
                    }
                    let remaining = exprs.len() - i - 1;
                    if count + remaining < *k {
                        return Ok(false);
                    }
                }
                Ok(count >= *k)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_guard_with_scope(
        &self,
        guard: &GuardExpr,
        current_state: &S,
        trigger: &Trigger,
        instance_id: &str,
        event_label: Option<&str>,
        context: &C,
        input: &InputMap,
        scope: &mut TrialScope<'_>,
    ) -> Result<bool, FsmError> {
        match guard {
            GuardExpr::RvBool { var } => {
                let v = self.ensure_rv_sampled(
                    var,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                Ok(v.as_bool().unwrap_or(false))
            }
            GuardExpr::RvEq { var, value } => {
                let v = self.ensure_rv_sampled(
                    var,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                Ok(rv_values_equal(&v, value))
            }
            GuardExpr::RvIn { var, values } => {
                let v = self.ensure_rv_sampled(
                    var,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                Ok(values.iter().any(|x| rv_values_equal(&v, x)))
            }
            GuardExpr::RvCmp {
                var,
                cmp,
                threshold,
            } => {
                let v = self.ensure_rv_sampled(
                    var,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                Ok(eval_rv_cmp(Some(&v), *cmp, threshold.as_f64()))
            }
            GuardExpr::RvBetween {
                var,
                low,
                high,
                inclusive_low,
                inclusive_high,
            } => {
                let v = self.ensure_rv_sampled(
                    var,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                Ok(v.as_f64()
                    .map(|x| {
                        let lo_ok = if *inclusive_low {
                            x >= low.as_f64()
                        } else {
                            x > low.as_f64()
                        };
                        let hi_ok = if *inclusive_high {
                            x <= high.as_f64()
                        } else {
                            x < high.as_f64()
                        };
                        lo_ok && hi_ok
                    })
                    .unwrap_or(false))
            }
            GuardExpr::RvCmpCtx { var, cmp, ctx_key } => {
                let v = self.ensure_rv_sampled(
                    var,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                let Some(rhs) = context.get_value(ctx_key).and_then(|val| val.as_f64()) else {
                    return Ok(false);
                };
                Ok(eval_rv_cmp(Some(&v), *cmp, rhs))
            }
            GuardExpr::RvCmpRv { left, cmp, right } => {
                let l = self.ensure_rv_sampled(
                    left,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                let r = self.ensure_rv_sampled(
                    right,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                let Some(rhs) = r.as_f64() else {
                    return Ok(false);
                };
                Ok(eval_rv_cmp(Some(&l), *cmp, rhs))
            }
            GuardExpr::And { exprs } => {
                for e in exprs {
                    if !self.eval_guard_with_scope(
                        e,
                        current_state,
                        trigger,
                        instance_id,
                        event_label,
                        context,
                        input,
                        scope,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            GuardExpr::Or { exprs } => {
                for e in exprs {
                    if self.eval_guard_with_scope(
                        e,
                        current_state,
                        trigger,
                        instance_id,
                        event_label,
                        context,
                        input,
                        scope,
                    )? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            GuardExpr::Not { expr } => Ok(!self.eval_guard_with_scope(
                expr,
                current_state,
                trigger,
                instance_id,
                event_label,
                context,
                input,
                scope,
            )?),
            GuardExpr::Xor { left, right } => {
                let l = self.eval_guard_with_scope(
                    left,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                let r = self.eval_guard_with_scope(
                    right,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                Ok(l ^ r)
            }
            GuardExpr::Implies {
                premise,
                conclusion,
            } => {
                let p = self.eval_guard_with_scope(
                    premise,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )?;
                if !p {
                    return Ok(true);
                }
                self.eval_guard_with_scope(
                    conclusion,
                    current_state,
                    trigger,
                    instance_id,
                    event_label,
                    context,
                    input,
                    scope,
                )
            }
            GuardExpr::AtLeast { k, exprs } => {
                let mut count = 0usize;
                for (i, e) in exprs.iter().enumerate() {
                    if self.eval_guard_with_scope(
                        e,
                        current_state,
                        trigger,
                        instance_id,
                        event_label,
                        context,
                        input,
                        scope,
                    )? {
                        count += 1;
                        if count >= *k {
                            return Ok(true);
                        }
                    }
                    let remaining = exprs.len() - i - 1;
                    if count + remaining < *k {
                        return Ok(false);
                    }
                }
                Ok(count >= *k)
            }
            other => self.eval_deterministic_guard(
                other,
                instance_id,
                event_label,
                context,
                input,
                &scope.realizations,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run_action_list(
        &self,
        snap: &mut InstanceSnapshot<S, C>,
        action_names: &[String],
        phase: &str,
        event: Option<&str>,
        input: &InputMap,
        realized_rvs: &BTreeMap<VarId, RvValue>,
        trace_parent: Option<&str>,
        outputs: &mut Vec<String>,
        completed_actions: &mut Vec<String>,
        ctx_delta: &mut BTreeMap<String, Value>,
    ) -> Result<(), (String, String)> {
        for name in action_names {
            let Some(handler) = self.action_handlers.get(name) else {
                return Err((name.clone(), "action handler not registered".into()));
            };
            let mut act_ctx = ActionContext {
                machine_id: self.compiled.machine_id(),
                instance_id: &snap.instance_id,
                phase,
                action_name: name,
                event,
                context: &mut snap.context,
                input,
                realized_rvs,
                trace_parent,
            };
            match handler.execute(&mut act_ctx) {
                Ok(res) => {
                    if !res.context_delta.is_empty() {
                        if let Err(e) = snap.context.apply_delta(&res.context_delta) {
                            return Err((name.clone(), e.to_string()));
                        }
                        for (k, v) in res.context_delta {
                            ctx_delta.insert(k, v);
                        }
                    }
                    outputs.extend(res.outputs);
                    completed_actions.push(name.clone());
                }
                Err(reason) => {
                    return Err((name.clone(), reason));
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn mark_failed(
        &self,
        snap: &mut InstanceSnapshot<S, C>,
        phase: FailurePhase,
        failed_action: Option<String>,
        reason: String,
        completed_actions: Vec<String>,
        partial_outputs: Vec<String>,
        context_delta: BTreeMap<String, Value>,
        decision: Option<DecisionRecord>,
        now_ms: u64,
    ) {
        self.listener.on_action_failed(
            self.compiled.machine_id(),
            &snap.instance_id,
            phase,
            failed_action.as_deref().unwrap_or("<unknown>"),
            &reason,
        );
        self.push_outputs(snap, &partial_outputs);
        snap.status = InstanceStatus::Failed;
        snap.deadline_ms = None;
        snap.last_failure = Some(FailureDiagnostics {
            phase,
            failed_action,
            reason,
            completed_actions,
            partial_outputs,
            context_delta,
            decision,
            timestamp_ms: now_ms,
        });
    }

    fn take_checked(&self, instance_id: &str) -> Result<(InstanceSnapshot<S, C>, bool), FsmError> {
        let (snap, taken) = self
            .persistence
            .take_for_update(instance_id)?
            .ok_or_else(|| FsmError::InstanceNotFound(instance_id.to_owned()))?;
        if snap.machine_id != self.compiled.machine_id() {
            if taken {
                let _ = self.persistence.restore_untouched(snap);
            }
            return Err(FsmError::InstanceNotFound(instance_id.to_owned()));
        }
        if snap.definition_version != self.compiled.definition_version() {
            let actual = snap.definition_version.clone();
            if taken {
                let _ = self.persistence.restore_untouched(snap);
            }
            return Err(FsmError::DefinitionMismatch {
                instance_id: instance_id.to_owned(),
                expected: self.compiled.definition_version().to_owned(),
                actual,
            });
        }
        Ok((snap, taken))
    }

    fn commit_owned(
        &self,
        mut snap: InstanceSnapshot<S, C>,
        expected_version: u64,
        was_taken: bool,
    ) -> Result<(), FsmError> {
        snap.version = expected_version + 1;
        let instance_id = snap.instance_id.clone();
        let actual = snap.version;
        let ok = if was_taken {
            self.persistence.commit_taken(expected_version, snap)?
        } else {
            self.persistence.compare_and_set(expected_version, snap)?
        };
        if !ok {
            return Err(FsmError::VersionConflict {
                instance_id,
                expected: expected_version,
                actual,
            });
        }
        Ok(())
    }

    fn load_checked(&self, instance_id: &str) -> Result<InstanceSnapshot<S, C>, FsmError> {
        let snap = self
            .persistence
            .load(instance_id)?
            .ok_or_else(|| FsmError::InstanceNotFound(instance_id.to_owned()))?;
        if snap.machine_id != self.compiled.machine_id() {
            return Err(FsmError::InstanceNotFound(instance_id.to_owned()));
        }
        if snap.definition_version != self.compiled.definition_version() {
            return Err(FsmError::DefinitionMismatch {
                instance_id: instance_id.to_owned(),
                expected: self.compiled.definition_version().to_owned(),
                actual: snap.definition_version,
            });
        }
        Ok(snap)
    }

    fn commit_cas(
        &self,
        snap: &mut InstanceSnapshot<S, C>,
        expected_version: u64,
    ) -> Result<(), FsmError> {
        snap.version = expected_version + 1;
        let ok = self
            .persistence
            .compare_and_set(expected_version, snap.clone())?;
        if !ok {
            return Err(FsmError::VersionConflict {
                instance_id: snap.instance_id.clone(),
                expected: expected_version,
                actual: snap.version,
            });
        }
        Ok(())
    }

    fn push_history(&self, snap: &mut InstanceSnapshot<S, C>, record: StepRecord<S>) {
        if self.options.max_history == 0 {
            return;
        }
        while snap.history.len() >= self.options.max_history {
            snap.history.pop_front();
        }
        snap.history.push_back(record);
    }

    fn push_outputs(&self, snap: &mut InstanceSnapshot<S, C>, outputs: &[String]) {
        if self.options.max_outputs == 0 {
            return;
        }
        for out in outputs {
            while snap.outputs.len() >= self.options.max_outputs {
                snap.outputs.pop_front();
            }
            snap.outputs.push_back(out.clone());
        }
    }

    fn push_dedup(
        &self,
        snap: &mut InstanceSnapshot<S, C>,
        event_id: &str,
        result: &TransitionResult<S>,
    ) {
        if self.options.max_dedup_window == 0 {
            return;
        }
        while snap.dedup_window.len() >= self.options.max_dedup_window {
            snap.dedup_window.pop_front();
        }
        snap.dedup_window.push_back(DedupEntry {
            event_id: event_id.to_owned(),
            result: result.clone(),
        });
    }
}

pub(crate) fn compare_json_opt(lhs: Option<&Value>, cmp: CmpOp, rhs: &Value) -> bool {
    let Some(l) = lhs else {
        return false;
    };
    if let (Some(a), Some(b)) = (l.as_f64(), rhs.as_f64()) {
        return cmp.compare_f64(a, b);
    }
    if let (Some(a), Some(b)) = (l.as_str(), rhs.as_str()) {
        return match cmp {
            CmpOp::Eq => a == b,
            CmpOp::Ne => a != b,
            CmpOp::Lt => a < b,
            CmpOp::Le => a <= b,
            CmpOp::Gt => a > b,
            CmpOp::Ge => a >= b,
        };
    }
    match cmp {
        CmpOp::Eq => l == rhs,
        CmpOp::Ne => l != rhs,
        _ => false,
    }
}

fn eval_rv_cmp(lhs: Option<&RvValue>, cmp: CmpOp, rhs: f64) -> bool {
    lhs.and_then(RvValue::as_f64)
        .map(|a| cmp.compare_f64(a, rhs))
        .unwrap_or(false)
}

fn require_non_empty(val: &str, field: &str) -> Result<(), FsmError> {
    if val.trim().is_empty() {
        Err(FsmError::InvalidArgument(format!(
            "{} cannot be empty",
            field
        )))
    } else {
        Ok(())
    }
}

#[allow(dead_code)]
fn _assert_transition_def_used<S: StateKey>(_t: &TransitionDefinition<S>) {}
