//! Native Decision temporal state machine. One instance owns one tenant/key.
use super::*;
use parrot_fsm_core::{
    ActionOutput, ContextMap, ExecutionOptions, InputMap, StateMachine, StateMachineBuilder,
};
use sha2::{Digest, Sha256};

const READY: &str = "TemporalReady";
const CAS: &str = "decision.temporal.cas.v1";
const STATE: &str = "temporal_state";

/// Build a dedicated deterministic FSM for Decision counters and windows.
/// Register the resulting engine with the FSM service and give the bridge
/// its compiled definition version. Choose a persistence provider before
/// calling `build_engine()`. Keep a non-zero event deduplication window.
pub fn temporal_machine(machine_id: impl Into<String>) -> StateMachineBuilder<String, ContextMap> {
    StateMachine::builder::<String>(machine_id)
        .initial_state(READY.into())
        .state(READY.into())
        .done()
        .transition(READY.into(), READY.into())
        .id(CAS)
        .on(CAS)
        .action(CAS)
        .done()
        .execution_options(ExecutionOptions {
            max_history: 0,
            max_outputs: 0,
            ..Default::default()
        })
        .action_handler(CAS, |ctx| {
            // Invalid data must not mark the instance failed or produce a
            // receipt that could be mistaken for a normal sequence conflict.
            Ok(apply(ctx.context, ctx.input).unwrap_or_default())
        })
}

// Use one canonical state payload. The FSM +datum codec represents JSON
// null as the symbol null, which cannot round-trip an optional timestamp.
fn decode_state(value: &Value) -> Option<TemporalState> {
    let state: TemporalState = serde_json::from_str(value.as_str()?).ok()?;
    temporal_state_value(&state).ok()?;
    (state.sequence > 0).then_some(state)
}

fn apply(context: &ContextMap, input: &InputMap) -> Option<ActionOutput> {
    let expected = input.get("expected")?.as_u64()?;
    let proposed = input.get(STATE)?;
    let state = decode_state(proposed)?;
    let binding = input.get("binding")?.as_str()?;
    if expected.checked_add(1) != Some(state.sequence)
        || input
            .get("deadline")
            .is_some_and(|v| v.as_u64().is_none_or(|d| d <= now_unix_ms()))
    {
        return None;
    }
    let sequence = match context.get(STATE) {
        Some(value) => decode_state(value)?.sequence,
        None => 0,
    };
    if sequence != expected {
        return Some(ActionOutput::ok().with_output(format!("conflict:{binding}")));
    }
    Some(
        ActionOutput::ok()
            .with_context(STATE, proposed.clone())
            .with_output(format!("applied:{binding}")),
    )
}

fn digest(value: impl Serialize) -> Result<String, FsmAdapterError> {
    let data =
        serde_json::to_vec(&value).map_err(|e| FsmAdapterError::Conversion(e.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(data)))
}

fn invalid() -> FsmAdapterError {
    FsmAdapterError::Configuration("invalid temporal FSM identity, version or input".into())
}

struct Cas {
    event_id: String,
    binding: String,
    input: InputMap,
}

impl Cas {
    fn new(
        req: &FsmRequest,
        args: &BTreeMap<String, OrchestrationValue>,
    ) -> Result<Self, FsmAdapterError> {
        let expected = req.metadata["expected_sequence"]
            .as_u64()
            .ok_or_else(invalid)?;
        let state = parse_temporal_state(args.get("state").ok_or_else(invalid)?.clone())
            .map_err(|_| invalid())?;
        if args.len() != 3
            || expected.checked_add(1) != Some(state.sequence)
            || args.get("expected_sequence") != Some(&OrchestrationValue::Integer(expected as i64))
        {
            return Err(invalid());
        }
        let event_id = digest(("decision.temporal.event.v1", &req.idempotency_key))?;
        let binding = digest((
            CAS,
            &req.machine_id,
            &req.definition_version,
            &req.tenant_id,
            &req.instance_id,
            &event_id,
            &req.input,
            &req.metadata,
        ))?;
        let payload = serde_json::to_string(&state).map_err(|_| invalid())?;
        let mut input = InputMap::from([
            ("expected".into(), Value::from(expected)),
            (STATE.into(), Value::String(payload)),
            ("binding".into(), Value::String(binding.clone())),
        ]);
        if let Some(deadline) = req.deadline_unix_ms {
            input.insert(
                "deadline".into(),
                Value::from(deadline.min(i64::MAX as u64)),
            );
        }
        Ok(Self {
            event_id,
            binding,
            input,
        })
    }

    fn receipt(&self, result: &Value) -> Option<bool> {
        if result["transitioned"] != true
            || result["transition_id"] != CAS
            || result["from_state"] != READY
            || result["to_state"] != READY
            || !result["failed_phase"].is_null()
            || !result["error_message"].is_null()
        {
            return None;
        }
        let [output] = result["outputs"].as_array()?.as_slice() else {
            return None;
        };
        let (status, binding) = output.as_str()?.split_once(':')?;
        if binding != self.binding {
            return None;
        }
        match status {
            "applied" => Some(true),
            "conflict" => Some(false),
            _ => None,
        }
    }
}

fn reply(req: &FsmRequest, value: OrchestrationValue) -> Result<FsmResponse, FsmAdapterError> {
    Ok(FsmResponse {
        output: to_tagged_json(&value)?,
        operation_id: Some(req.idempotency_key.clone()),
        unknown: false,
        seed: None,
        samples: None,
        replay_digest: None,
    })
}

fn backend_error(err: parrot_fsm_core::FsmError) -> FsmAdapterError {
    FsmAdapterError::Backend(err.to_string())
}

fn dispatch(
    engine: &dyn parrot_fsm_actor::DynFsmEngine,
    req: &FsmRequest,
    lookup: bool,
    cancelled: impl Fn() -> bool,
) -> Result<FsmResponse, FsmAdapterError> {
    let version = temporal_machine(engine.machine_id())
        .build_compiled()
        .map_err(backend_error)?;
    let key = req.metadata["key"].as_str().ok_or_else(invalid)?;
    let OrchestrationValue::Map(args) = from_tagged_json(&req.input)? else {
        return Err(invalid());
    };
    if req.machine_id != engine.machine_id()
        || req.definition_version != version.definition_version()
        || !matches!(engine.definition_version(), "remote")
            && engine.definition_version() != req.definition_version
        || req.tenant_id.trim().is_empty()
        || key.trim().is_empty()
        || key.contains('\0')
        || req.idempotency_key.trim().is_empty()
        || req.instance_id != format!("temporal:{}:{}", req.tenant_id, key)
        || args.get("key") != Some(&OrchestrationValue::text(key))
    {
        return Err(invalid());
    }
    let cas = match (&req.operation, req.metadata["command"].as_str()) {
        (FsmOperation::Evaluate, Some("temporal_load")) if !lookup && args.len() == 1 => None,
        (FsmOperation::Transition, Some("temporal_compare_and_set")) => Some(Cas::new(req, &args)?),
        _ => return Err(invalid()),
    };
    // The native machine has its own storage namespace. Keep legacy bridge
    // and ledger IDs stable while separating even ambiguous tenant:key pairs.
    let id = format!(
        "temporal-v1:{}",
        digest((&req.machine_id, &req.tenant_id, key))?
    );
    let stopped =
        || cancelled() || (!lookup && req.deadline_unix_ms.is_some_and(|end| end <= now_unix_ms()));
    if stopped() {
        return Err(FsmAdapterError::Cancelled);
    }
    let mut snapshot = engine.get_json(&id).map_err(backend_error)?;
    if snapshot.is_none() && cas.is_some() && !lookup {
        if stopped() {
            return Err(FsmAdapterError::Cancelled);
        }
        let context = ContextMap::from([("protocol".into(), Value::from(CAS))]);
        snapshot = match engine.create_json(&id, None, context) {
            Ok(snap) => Some(snap),
            Err(
                parrot_fsm_core::FsmError::InstanceAlreadyExists(_)
                | parrot_fsm_core::FsmError::VersionConflict { .. },
            ) if !stopped() => engine.get_json(&id).map_err(backend_error)?,
            Err(error) => return Err(backend_error(error)),
        };
    }
    let unknown = || DurableFsmBackend::unknown(req, "no matching temporal receipt");
    let Some(snap) = snapshot else {
        return if cas.is_some() {
            Ok(unknown())
        } else {
            reply(req, OrchestrationValue::Null)
        };
    };
    if snap["instance_id"] != id
        || snap["machine_id"] != req.machine_id
        || snap["definition_version"] != req.definition_version
        || snap["current_state"] != READY
        || snap["context"]["protocol"] != CAS
    {
        return Err(invalid());
    }
    let Some(cas) = cas else {
        let value = match snap["context"].get(STATE) {
            None => OrchestrationValue::Null,
            Some(value) => temporal_state_value(&decode_state(value).ok_or_else(invalid)?)
                .map_err(|_| invalid())?,
        };
        return reply(req, value);
    };
    let entries = snap["dedup_window"].as_array().ok_or_else(invalid)?;
    let receipt = if let Some(entry) = entries
        .iter()
        .find(|entry| entry["event_id"] == cas.event_id)
    {
        cas.receipt(&entry["result"])
    } else if lookup || stopped() || snap["status"] != "RUNNING" {
        None
    } else {
        engine
            .fire_json(
                &id,
                Some(&cas.event_id),
                CAS,
                cas.input.clone(),
                None,
                None,
                None,
                Some(&req.trace_id),
            )
            .ok()
            .and_then(|value| cas.receipt(&value))
    };
    match receipt {
        Some(accepted) => reply(req, OrchestrationValue::Bool(accepted)),
        None => Ok(unknown()),
    }
}

impl DynEngineBackend {
    // DynFsmEngine is synchronous, including its remote transport. Keep the
    // executor available to renew leases and deliver timeouts during I/O.
    pub(super) async fn temporal_request(
        &self,
        req: FsmRequest,
        lookup: bool,
    ) -> Result<FsmResponse, FsmAdapterError> {
        let engine = self.engine.clone();
        let deadline = req.deadline_unix_ms.filter(|_| !lookup);
        // Dropping a JoinHandle detaches blocking work. Use the receiver's
        // lifetime to prevent the next RPC after a timeout or lease loss.
        let (tx, response) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let result = dispatch(engine.as_ref(), &req, lookup, || tx.is_closed());
            let _ = tx.send(result);
        });
        let result = match deadline {
            None => response.await,
            Some(end) => tokio::time::timeout(
                Duration::from_millis(end.saturating_sub(now_unix_ms())),
                response,
            )
            .await
            .map_err(|_| FsmAdapterError::Cancelled)?,
        };
        result.map_err(|_| FsmAdapterError::Cancelled)?
    }
}
