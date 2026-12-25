use parrot_fsm_core::prelude::*;
use parking_lot::RwLock;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Type-erased engine interface allowing heterogeneous state machines (enum or String states)
/// to be managed behind a single `/user/parrot-fsm` service actor and Wire 1.0 dispatcher.
pub trait DynFsmEngine: Send + Sync {
    fn machine_id(&self) -> &str;
    fn definition_version(&self) -> &str;
    fn is_purely_deterministic(&self) -> bool;

    fn create_json(
        &self,
        instance_id: &str,
        initial_state: Option<&str>,
        context: ContextMap,
    ) -> Result<Value, FsmError>;

    fn get_json(&self, instance_id: &str) -> Result<Option<Value>, FsmError>;

    #[allow(clippy::too_many_arguments)]
    fn fire_json(
        &self,
        instance_id: &str,
        event_id: Option<&str>,
        event: &str,
        input: InputMap,
        rng_mode: Option<&str>,
        seed: Option<u64>,
        salt: Option<&str>,
        trace_parent: Option<&str>,
    ) -> Result<Value, FsmError>;

    fn evaluate_json(
        &self,
        instance_id: &str,
        event_id: Option<&str>,
        input: InputMap,
    ) -> Result<Value, FsmError>;

    fn handle_timeout_json(
        &self,
        instance_id: &str,
        expected_version: u64,
        expected_state: &str,
    ) -> Result<Value, FsmError>;

    fn pause_json(&self, instance_id: &str) -> Result<Value, FsmError>;
    fn restore_json(&self, instance_id: &str) -> Result<Option<Value>, FsmError>;
    fn reopen_json(
        &self,
        instance_id: &str,
        target_state: &str,
        reason: &str,
    ) -> Result<Value, FsmError>;

    fn step_distribution_json(
        &self,
        state: &str,
        event: &str,
        ctx: ContextMap,
        input: InputMap,
        budget: ExactInferenceBudget,
    ) -> Result<Value, FsmError>;

    fn evolve_belief_json(
        &self,
        initial_state: &str,
        events: Vec<EventStep>,
        ctx: ContextMap,
        budget: ExactInferenceBudget,
    ) -> Result<Value, FsmError>;

    fn simulate_json(
        &self,
        initial_state: &str,
        plan: SimulationPlan,
        ctx: ContextMap,
        config: SimulationConfig,
    ) -> Result<Value, FsmError>;

    fn replay_step_json(
        &self,
        snapshot_val: Value,
        event: &str,
        input: InputMap,
        record: DecisionRecord,
    ) -> Result<Value, FsmError>;
}

/// Adapter wrapping any strongly-typed `Arc<StateMachineEngine<S, C>>` as a `DynFsmEngine`.
pub struct TypedEngineAdapter<S: StateKey, C: FsmContext = ContextMap> {
    engine: Arc<StateMachineEngine<S, C>>,
}

impl<S: StateKey, C: FsmContext> TypedEngineAdapter<S, C> {
    pub fn new(engine: Arc<StateMachineEngine<S, C>>) -> Self {
        Self { engine }
    }
}

impl<S: StateKey, C: FsmContext> DynFsmEngine for TypedEngineAdapter<S, C> {
    fn machine_id(&self) -> &str {
        self.engine.definition().machine_id()
    }

    fn definition_version(&self) -> &str {
        self.engine.definition().definition_version()
    }

    fn is_purely_deterministic(&self) -> bool {
        self.engine.definition().is_purely_deterministic()
    }

    fn create_json(
        &self,
        instance_id: &str,
        initial_state: Option<&str>,
        context: ContextMap,
    ) -> Result<Value, FsmError> {
        let ctx = C::from_map(context)?;
        let snap = match initial_state {
            Some(s) => {
                let st = S::from_wire_str(s)?;
                self.engine.create_from(instance_id, st, ctx)?
            }
            None => self.engine.create(instance_id, ctx)?,
        };
        serde_json::to_value(snap).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn get_json(&self, instance_id: &str) -> Result<Option<Value>, FsmError> {
        match self.engine.get_instance(instance_id)? {
            Some(snap) => {
                Ok(Some(serde_json::to_value(snap).map_err(|e| FsmError::Internal(e.to_string()))?))
            }
            None => Ok(None),
        }
    }

    fn fire_json(
        &self,
        instance_id: &str,
        event_id: Option<&str>,
        event: &str,
        input: InputMap,
        rng_mode: Option<&str>,
        seed: Option<u64>,
        salt: Option<&str>,
        trace_parent: Option<&str>,
    ) -> Result<Value, FsmError> {
        let mut req = FireRequest::new(event).with_input(input);
        if let Some(eid) = event_id {
            req = req.with_event_id(eid);
        }
        if let Some(tp) = trace_parent {
            req = req.with_trace_parent(tp);
        }
        if let Some(mode) = rng_mode {
            match mode {
                "csprng" => req = req.with_rng(Arc::new(CsprngSource::new())),
                "seeded" => {
                    let s = seed.ok_or_else(|| {
                        FsmError::InvalidArgument("rngMode='seeded' requires integer 'seed'".into())
                    })?;
                    req = req.with_seed(s);
                }
                "derived" => {
                    let slt = salt.unwrap_or("parrot-fsm-default-salt");
                    req = req.with_rng(Arc::new(DerivedDeterministicSource::new(slt.as_bytes())));
                }
                other => {
                    return Err(FsmError::InvalidArgument(format!(
                        "unsupported rngMode '{}'",
                        other
                    )));
                }
            }
        }
        let res = self.engine.fire_with_options(instance_id, req)?;
        serde_json::to_value(res).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn evaluate_json(
        &self,
        instance_id: &str,
        event_id: Option<&str>,
        input: InputMap,
    ) -> Result<Value, FsmError> {
        let res = self.engine.evaluate(instance_id, event_id, input)?;
        serde_json::to_value(res).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn handle_timeout_json(
        &self,
        instance_id: &str,
        expected_version: u64,
        expected_state: &str,
    ) -> Result<Value, FsmError> {
        let st = S::from_wire_str(expected_state)?;
        let res = self
            .engine
            .handle_timeout(instance_id, expected_version, &st)?;
        serde_json::to_value(res).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn pause_json(&self, instance_id: &str) -> Result<Value, FsmError> {
        let snap = self.engine.pause(instance_id)?;
        serde_json::to_value(snap).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn restore_json(&self, instance_id: &str) -> Result<Option<Value>, FsmError> {
        match self.engine.restore(instance_id)? {
            Some(snap) => {
                Ok(Some(serde_json::to_value(snap).map_err(|e| FsmError::Internal(e.to_string()))?))
            }
            None => Ok(None),
        }
    }

    fn reopen_json(
        &self,
        instance_id: &str,
        target_state: &str,
        reason: &str,
    ) -> Result<Value, FsmError> {
        let st = S::from_wire_str(target_state)?;
        let snap = self.engine.reopen(instance_id, st, reason)?;
        serde_json::to_value(snap).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn step_distribution_json(
        &self,
        state: &str,
        event: &str,
        ctx: ContextMap,
        input: InputMap,
        budget: ExactInferenceBudget,
    ) -> Result<Value, FsmError> {
        let st = S::from_wire_str(state)?;
        let typed_ctx = C::from_map(ctx)?;
        let dist = self
            .engine
            .step_distribution(&st, event, &typed_ctx, &input, budget)?;
        serde_json::to_value(dist).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn evolve_belief_json(
        &self,
        initial_state: &str,
        events: Vec<EventStep>,
        ctx: ContextMap,
        budget: ExactInferenceBudget,
    ) -> Result<Value, FsmError> {
        let st = S::from_wire_str(initial_state)?;
        let typed_ctx = C::from_map(ctx)?;
        let belief = self.engine.evolve_belief(
            &BeliefState::point(st),
            &events,
            &typed_ctx,
            budget,
        )?;
        serde_json::to_value(belief).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn simulate_json(
        &self,
        initial_state: &str,
        plan: SimulationPlan,
        ctx: ContextMap,
        config: SimulationConfig,
    ) -> Result<Value, FsmError> {
        let st = S::from_wire_str(initial_state)?;
        let typed_ctx = C::from_map(ctx)?;
        let report = self.engine.simulate(&st, &plan, &typed_ctx, config)?;
        serde_json::to_value(report).map_err(|e| FsmError::Internal(e.to_string()))
    }

    fn replay_step_json(
        &self,
        snapshot_val: Value,
        event: &str,
        input: InputMap,
        record: DecisionRecord,
    ) -> Result<Value, FsmError> {
        let snap: InstanceSnapshot<S, C> = serde_json::from_value(snapshot_val)
            .map_err(|e| FsmError::InvalidArgument(format!("invalid snapshot: {}", e)))?;
        let res = self.engine.replay_step(&snap, event, &input, &record)?;
        serde_json::to_value(res).map_err(|e| FsmError::Internal(e.to_string()))
    }
}

/// Thread-safe registry of state machine engines hosted by `/user/parrot-fsm` or Scheme bridges.
#[derive(Default, Clone)]
pub struct FsmEngineRegistry {
    engines: Arc<RwLock<HashMap<String, Arc<dyn DynFsmEngine>>>>,
}

impl FsmEngineRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<S: StateKey, C: FsmContext>(
        &self,
        engine: Arc<StateMachineEngine<S, C>>,
    ) -> Arc<dyn DynFsmEngine> {
        let id = engine.definition().machine_id().to_owned();
        let dyn_eng: Arc<dyn DynFsmEngine> = Arc::new(TypedEngineAdapter::new(engine));
        self.engines.write().insert(id, dyn_eng.clone());
        dyn_eng
    }

    pub fn register_dyn(&self, engine: Arc<dyn DynFsmEngine>) {
        self.engines
            .write()
            .insert(engine.machine_id().to_owned(), engine);
    }

    pub fn get(&self, machine_id: &str) -> Option<Arc<dyn DynFsmEngine>> {
        self.engines.read().get(machine_id).cloned()
    }

    pub fn unregister(&self, machine_id: &str) -> bool {
        self.engines.write().remove(machine_id).is_some()
    }

    pub fn list_machines(&self) -> Vec<Value> {
        let guard = self.engines.read();
        let mut items: BTreeMap<String, Value> = BTreeMap::new();
        for (id, eng) in guard.iter() {
            items.insert(
                id.clone(),
                json!({
                    "machineId": id,
                    "definitionVersion": eng.definition_version(),
                    "deterministic": eng.is_purely_deterministic(),
                }),
            );
        }
        items.into_values().collect()
    }
}
