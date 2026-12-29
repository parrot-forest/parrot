use crate::registry::DynFsmEngine;
use crate::wire::{
    json_to_sexpr, sexpr_to_json, WireError, WireReply, TYPE_CREATE, TYPE_DISTRIBUTION,
    TYPE_EVALUATE, TYPE_FIRE, TYPE_GET, TYPE_PAUSE, TYPE_REOPEN, TYPE_REPLAY, TYPE_RESTORE,
    TYPE_SIMULATE, TYPE_TIMEOUT,
};
use parrot_fsm_core::prelude::*;
use parrot_remote::sexpr::{self, DATUM_SUFFIX};
use serde_json::{json, Value};
use std::sync::Arc;

/// Transport abstraction for sending Wire 1.0 FSM requests (`JSON` or `+datum`) to a remote
/// `/user/parrot-fsm` node (implemented by `parrot-remote` frames, local actor bridge, or custom RPC).
pub trait FsmWireTransport: Send + Sync {
    fn send_wire(
        &self,
        uri: &str,
        type_key: &str,
        payload: Vec<u8>,
        trace_parent: Option<&str>,
    ) -> Result<WireReply, WireError>;
}

/// Transparent `DynFsmEngine` client that routes all FSM operations to a remote `/user/parrot-fsm`
/// endpoint over Wire 1.0 (`+datum` S-Expr 1.0 by default, or JSON).
///
/// Enables both Rust callers and Scheme `(fsm-remote-ref "parrot://...")` to drive remote
/// Rust or JVM `merak-fsm` nodes with the exact same interface as local engines!
pub struct RemoteFsmClient {
    uri: String,
    machine_id: String,
    use_datum: bool,
    transport: Arc<dyn FsmWireTransport>,
}

impl RemoteFsmClient {
    pub fn new(
        uri: impl Into<String>,
        machine_id: impl Into<String>,
        use_datum: bool,
        transport: Arc<dyn FsmWireTransport>,
    ) -> Self {
        Self {
            uri: uri.into(),
            machine_id: machine_id.into(),
            use_datum,
            transport,
        }
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    fn call(
        &self,
        base_type: &str,
        body: Value,
        trace_parent: Option<&str>,
    ) -> Result<Value, FsmError> {
        let (type_key, payload) = if self.use_datum {
            let expr = json_to_sexpr(&body);
            (
                format!("{}{}", base_type, DATUM_SUFFIX),
                sexpr::render(&expr).into_bytes(),
            )
        } else {
            let bytes = serde_json::to_vec(&body).map_err(|e| FsmError::Internal(e.to_string()))?;
            (base_type.to_owned(), bytes)
        };

        let reply = self
            .transport
            .send_wire(&self.uri, &type_key, payload, trace_parent)
            .map_err(|e| match e.code {
                400 => FsmError::InvalidArgument(e.message),
                404 if e.error == "fsm.machine-not-found" => FsmError::InvalidArgument(e.message),
                404 => FsmError::InstanceNotFound(e.message),
                409 => FsmError::VersionConflict {
                    instance_id: self.machine_id.clone(),
                    expected: 0,
                    actual: 0,
                },
                _ => FsmError::Internal(format!("remote wire error {}: {}", e.code, e.message)),
            })?;

        if sexpr::is_datum_type_key(&reply.type_key) {
            let txt = std::str::from_utf8(&reply.payload)
                .map_err(|e| FsmError::Internal(e.to_string()))?;
            let expr = sexpr::parse(txt).map_err(|e| FsmError::Internal(e.to_string()))?;
            Ok(sexpr_to_json(&expr))
        } else {
            serde_json::from_slice(&reply.payload).map_err(|e| FsmError::Internal(e.to_string()))
        }
    }
}

impl DynFsmEngine for RemoteFsmClient {
    fn machine_id(&self) -> &str {
        &self.machine_id
    }

    fn definition_version(&self) -> &str {
        "remote"
    }

    fn is_purely_deterministic(&self) -> bool {
        false
    }

    fn create_json(
        &self,
        instance_id: &str,
        initial_state: Option<&str>,
        context: ContextMap,
    ) -> Result<Value, FsmError> {
        let mut body = json!({
            "machineId": self.machine_id,
            "instanceId": instance_id,
            "context": context,
        });
        if let Some(st) = initial_state {
            body["initialState"] = json!(st);
        }
        self.call(TYPE_CREATE, body, None)
    }

    fn get_json(&self, instance_id: &str) -> Result<Option<Value>, FsmError> {
        let body = json!({
            "machineId": self.machine_id,
            "instanceId": instance_id,
        });
        match self.call(TYPE_GET, body, None) {
            Ok(v) => Ok(Some(v)),
            Err(FsmError::InstanceNotFound(_)) => Ok(None),
            Err(e) => Err(e),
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
        let mut body = json!({
            "machineId": self.machine_id,
            "instanceId": instance_id,
            "event": event,
            "input": input,
        });
        if let Some(eid) = event_id {
            body["eventId"] = json!(eid);
        }
        if let Some(m) = rng_mode {
            body["rngMode"] = json!(m);
        }
        if let Some(s) = seed {
            body["seed"] = json!(s);
        }
        if let Some(sl) = salt {
            body["salt"] = json!(sl);
        }
        self.call(TYPE_FIRE, body, trace_parent)
    }

    fn evaluate_json(
        &self,
        instance_id: &str,
        event_id: Option<&str>,
        input: InputMap,
    ) -> Result<Value, FsmError> {
        let mut body = json!({
            "machineId": self.machine_id,
            "instanceId": instance_id,
            "input": input,
        });
        if let Some(eid) = event_id {
            body["eventId"] = json!(eid);
        }
        self.call(TYPE_EVALUATE, body, None)
    }

    fn handle_timeout_json(
        &self,
        instance_id: &str,
        expected_version: u64,
        expected_state: &str,
    ) -> Result<Value, FsmError> {
        let body = json!({
            "machineId": self.machine_id,
            "instanceId": instance_id,
            "expectedVersion": expected_version,
            "expectedState": expected_state,
        });
        self.call(TYPE_TIMEOUT, body, None)
    }

    fn pause_json(&self, instance_id: &str) -> Result<Value, FsmError> {
        self.call(
            TYPE_PAUSE,
            json!({ "machineId": self.machine_id, "instanceId": instance_id }),
            None,
        )
    }

    fn restore_json(&self, instance_id: &str) -> Result<Option<Value>, FsmError> {
        match self.call(
            TYPE_RESTORE,
            json!({ "machineId": self.machine_id, "instanceId": instance_id }),
            None,
        ) {
            Ok(v) => Ok(Some(v)),
            Err(FsmError::InstanceNotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn reopen_json(
        &self,
        instance_id: &str,
        target_state: &str,
        reason: &str,
    ) -> Result<Value, FsmError> {
        self.call(
            TYPE_REOPEN,
            json!({
                "machineId": self.machine_id,
                "instanceId": instance_id,
                "targetState": target_state,
                "reason": reason,
            }),
            None,
        )
    }

    fn step_distribution_json(
        &self,
        state: &str,
        event: &str,
        ctx: ContextMap,
        input: InputMap,
        budget: ExactInferenceBudget,
    ) -> Result<Value, FsmError> {
        self.call(
            TYPE_DISTRIBUTION,
            json!({
                "machineId": self.machine_id,
                "state": state,
                "event": event,
                "context": ctx,
                "input": input,
                "maxJointStates": budget.max_joint_states,
                "maxRvSupport": budget.max_rv_support,
                "expandAutoSteps": budget.expand_auto_steps,
                "maxAutoIterations": budget.max_auto_iterations,
            }),
            None,
        )
    }

    fn evolve_belief_json(
        &self,
        initial_state: &str,
        events: Vec<EventStep>,
        ctx: ContextMap,
        budget: ExactInferenceBudget,
    ) -> Result<Value, FsmError> {
        self.call(
            TYPE_DISTRIBUTION,
            json!({
                "machineId": self.machine_id,
                "state": initial_state,
                "events": events,
                "context": ctx,
                "maxJointStates": budget.max_joint_states,
                "maxRvSupport": budget.max_rv_support,
                "expandAutoSteps": budget.expand_auto_steps,
                "maxAutoIterations": budget.max_auto_iterations,
            }),
            None,
        )
    }

    fn simulate_json(
        &self,
        initial_state: &str,
        plan: SimulationPlan,
        ctx: ContextMap,
        config: SimulationConfig,
    ) -> Result<Value, FsmError> {
        self.call(
            TYPE_SIMULATE,
            json!({
                "machineId": self.machine_id,
                "state": initial_state,
                "plan": plan,
                "context": ctx,
                "trials": config.trials,
                "seed": config.seed,
                "maxTraceSamples": config.max_trace_samples,
            }),
            None,
        )
    }

    fn replay_step_json(
        &self,
        snapshot_val: Value,
        event: &str,
        input: InputMap,
        record: DecisionRecord,
    ) -> Result<Value, FsmError> {
        self.call(
            TYPE_REPLAY,
            json!({
                "machineId": self.machine_id,
                "snapshot": snapshot_val,
                "event": event,
                "input": input,
                "decision": record,
            }),
            None,
        )
    }
}
