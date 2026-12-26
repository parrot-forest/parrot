use crate::registry::FsmEngineRegistry;
use parrot_fsm_core::prelude::*;
use parrot_remote::sexpr::{self, SExpr, DATUM_SUFFIX, MAX_PAYLOAD_BYTES};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const TYPE_CREATE: &str = "bin:parrot.fsm.Create#v1";
pub const TYPE_FIRE: &str = "bin:parrot.fsm.Fire#v1";
pub const TYPE_EVALUATE: &str = "bin:parrot.fsm.Evaluate#v1";
pub const TYPE_GET: &str = "bin:parrot.fsm.Get#v1";
pub const TYPE_TIMEOUT: &str = "bin:parrot.fsm.Timeout#v1";
pub const TYPE_PAUSE: &str = "bin:parrot.fsm.Pause#v1";
pub const TYPE_RESTORE: &str = "bin:parrot.fsm.Restore#v1";
pub const TYPE_REOPEN: &str = "bin:parrot.fsm.Reopen#v1";
pub const TYPE_DISTRIBUTION: &str = "bin:parrot.fsm.Distribution#v1";
pub const TYPE_SIMULATE: &str = "bin:parrot.fsm.Simulate#v1";
pub const TYPE_REPLAY: &str = "bin:parrot.fsm.Replay#v1";

pub const TYPE_SNAPSHOT: &str = "bin:parrot.fsm.Snapshot#v1";
pub const TYPE_TRANSITION: &str = "bin:parrot.fsm.Transition#v1";
pub const TYPE_DISTRIBUTION_REPLY: &str = "bin:parrot.fsm.DistributionReply#v1";
pub const TYPE_SIMULATION_REPLY: &str = "bin:parrot.fsm.SimulationReply#v1";

pub const CODE_BAD_REQUEST: u16 = 400;
pub const CODE_FORBIDDEN: u16 = 403;
pub const CODE_NOT_FOUND: u16 = 404;
pub const CODE_CONFLICT: u16 = 409;
pub const CODE_INTERNAL: u16 = 500;
pub const CODE_DRAINING: u16 = 503;

/// Server-side safety quotas for Wire 1.0 analytical & simulation requests.
#[derive(Debug, Clone, Copy)]
pub struct WireQuotas {
    pub max_payload_bytes: usize,
    pub max_sim_trials: usize,
    pub max_joint_states: usize,
    pub max_horizon: usize,
}

impl Default for WireQuotas {
    fn default() -> Self {
        Self {
            max_payload_bytes: MAX_PAYLOAD_BYTES,
            max_sim_trials: 100_000,
            max_joint_states: 65_536,
            max_horizon: 128,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireReply {
    pub type_key: String,
    pub payload: Vec<u8>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireError {
    pub code: u16,
    pub error: String,
    pub retryable: bool,
    pub message: String,
}

impl WireError {
    pub fn new(
        code: u16,
        error: impl Into<String>,
        retryable: bool,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            error: error.into(),
            retryable,
            message: message.into(),
        }
    }

    pub fn detail_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| {
            format!(
                "{{\"code\":{},\"error\":\"{}\",\"retryable\":{}}}",
                self.code, self.error, self.retryable
            )
        })
    }

    pub fn from_fsm_error(err: FsmError) -> Self {
        match err {
            FsmError::InvalidArgument(m) | FsmError::StateNotFound(m) => {
                Self::new(CODE_BAD_REQUEST, "fsm.bad-request", false, m)
            }
            FsmError::InstanceNotFound(m) => {
                Self::new(CODE_NOT_FOUND, "fsm.instance-not-found", false, m)
            }
            FsmError::InstanceAlreadyExists(m) => {
                Self::new(CODE_CONFLICT, "fsm.instance-exists", false, m)
            }
            FsmError::VersionConflict { .. } => {
                Self::new(CODE_CONFLICT, "fsm.version-conflict", true, err.to_string())
            }
            FsmError::TerminalState { .. } => {
                Self::new(CODE_CONFLICT, "fsm.terminal-state", false, err.to_string())
            }
            FsmError::InstancePaused { .. } | FsmError::InstanceFailed { .. } => {
                Self::new(CODE_CONFLICT, "fsm.invalid-status", false, err.to_string())
            }
            FsmError::InferenceBudgetExceeded(_) | FsmError::MaxAutoStepsExceeded { .. } => {
                Self::new(
                    CODE_CONFLICT,
                    "fsm.capacity-exceeded",
                    true,
                    err.to_string(),
                )
            }
            FsmError::InferenceUnsupported(m) | FsmError::ReplayMismatch(m) => {
                Self::new(CODE_BAD_REQUEST, "fsm.bad-request", false, m)
            }
            other => Self::new(CODE_INTERNAL, "fsm.internal", false, other.to_string()),
        }
    }
}

/// Wire 1.0 dual-protocol codec & dispatcher (`JSON` + `+datum` S-Expr 1.0).
pub struct FsmWireCodec;

impl FsmWireCodec {
    pub fn dispatch(
        registry: &FsmEngineRegistry,
        allowed_machines: Option<&BTreeSet<String>>,
        quotas: WireQuotas,
        type_key: &str,
        payload: &[u8],
    ) -> Result<WireReply, WireError> {
        Self::dispatch_with_trace(registry, allowed_machines, quotas, type_key, payload, None)
    }

    pub fn dispatch_with_trace(
        registry: &FsmEngineRegistry,
        allowed_machines: Option<&BTreeSet<String>>,
        quotas: WireQuotas,
        type_key: &str,
        payload: &[u8],
        trace_parent: Option<&str>,
    ) -> Result<WireReply, WireError> {
        if payload.len() > quotas.max_payload_bytes {
            return Err(WireError::new(
                CODE_BAD_REQUEST,
                "fsm.bad-request",
                false,
                "payload exceeds Wire budget",
            ));
        }
        let is_datum = sexpr::is_datum_type_key(type_key);
        let base_type = sexpr::strip_datum_suffix(type_key);

        let root: Value = if is_datum {
            let text = std::str::from_utf8(payload).map_err(|e| {
                WireError::new(CODE_BAD_REQUEST, "fsm.bad-request", false, e.to_string())
            })?;
            let expr = sexpr::parse(text).map_err(|e| {
                WireError::new(CODE_BAD_REQUEST, "fsm.bad-request", false, e.to_string())
            })?;
            sexpr_to_json(&expr)
        } else {
            serde_json::from_slice(payload).map_err(|e| {
                WireError::new(CODE_BAD_REQUEST, "fsm.bad-request", false, e.to_string())
            })?
        };

        let correlation_id = get_str(&root, "correlationId");
        let reply_to = get_str(&root, "replyTo");
        let body = if reply_to.is_some() && root.get("request").is_some() {
            root.get("request").unwrap()
        } else {
            &root
        };

        let (reply_type, reply_val) = Self::dispatch_body(
            registry,
            allowed_machines,
            quotas,
            base_type,
            body,
            trace_parent,
        )?;

        let out_bytes = if is_datum {
            let expr = json_to_sexpr(&reply_val);
            sexpr::render(&expr).into_bytes()
        } else {
            serde_json::to_vec(&reply_val)
                .map_err(|e| WireError::new(CODE_INTERNAL, "fsm.internal", false, e.to_string()))?
        };

        if out_bytes.len() > quotas.max_payload_bytes {
            return Err(WireError::new(
                CODE_INTERNAL,
                "fsm.payload-too-large",
                false,
                "reply exceeds Wire budget",
            ));
        }

        let final_type = if is_datum {
            format!("{}{}", reply_type, DATUM_SUFFIX)
        } else {
            reply_type.to_owned()
        };

        Ok(WireReply {
            type_key: final_type,
            payload: out_bytes,
            correlation_id,
            reply_to,
        })
    }

    /// Wrap an asynchronous `replyTo` success envelope (JSON or `+datum`, aligned with `merak-fsm`).
    pub fn wrap_async_reply(
        correlation_id: &str,
        inner_type_key: &str,
        inner_payload: &[u8],
    ) -> Result<Vec<u8>, WireError> {
        let is_datum = sexpr::is_datum_type_key(inner_type_key);
        let body: Value = if is_datum {
            let txt = std::str::from_utf8(inner_payload)
                .map_err(|e| WireError::new(CODE_INTERNAL, "fsm.internal", false, e.to_string()))?;
            let expr = sexpr::parse(txt)
                .map_err(|e| WireError::new(CODE_INTERNAL, "fsm.internal", false, e.to_string()))?;
            sexpr_to_json(&expr)
        } else {
            serde_json::from_slice(inner_payload)
                .map_err(|e| WireError::new(CODE_INTERNAL, "fsm.internal", false, e.to_string()))?
        };
        let env = json!({
            "correlationId": correlation_id,
            "typeKey": inner_type_key,
            "ok": true,
            "body": body,
        });
        if is_datum {
            Ok(sexpr::render(&json_to_sexpr(&env)).into_bytes())
        } else {
            serde_json::to_vec(&env)
                .map_err(|e| WireError::new(CODE_INTERNAL, "fsm.internal", false, e.to_string()))
        }
    }

    /// Wrap an asynchronous `replyTo` error envelope (JSON or `+datum`, aligned with `merak-fsm`).
    pub fn wrap_async_error(
        correlation_id: &str,
        error: &WireError,
        is_datum: bool,
    ) -> Result<Vec<u8>, WireError> {
        let env = json!({
            "correlationId": correlation_id,
            "ok": false,
            "code": error.code,
            "error": {
                "code": error.code,
                "error": error.error,
                "retryable": error.retryable,
                "message": error.message,
            }
        });
        if is_datum {
            Ok(sexpr::render(&json_to_sexpr(&env)).into_bytes())
        } else {
            serde_json::to_vec(&env)
                .map_err(|e| WireError::new(CODE_INTERNAL, "fsm.internal", false, e.to_string()))
        }
    }

    fn dispatch_body(
        registry: &FsmEngineRegistry,
        allowed_machines: Option<&BTreeSet<String>>,
        quotas: WireQuotas,
        base_type: &str,
        body: &Value,
        trace_parent: Option<&str>,
    ) -> Result<(&'static str, Value), WireError> {
        let machine_id = get_str(body, "machineId").ok_or_else(|| {
            WireError::new(
                CODE_BAD_REQUEST,
                "fsm.bad-request",
                false,
                "machineId is required",
            )
        })?;
        if let Some(allowed) = allowed_machines {
            if !allowed.contains(&machine_id) {
                return Err(WireError::new(
                    CODE_FORBIDDEN,
                    "fsm.forbidden",
                    false,
                    format!("machine '{}' is not allowed", machine_id),
                ));
            }
        }
        let engine = registry.get(&machine_id).ok_or_else(|| {
            WireError::new(
                CODE_NOT_FOUND,
                "fsm.machine-not-found",
                false,
                format!("machine '{}' not found", machine_id),
            )
        })?;

        match base_type {
            TYPE_CREATE => {
                let id = require_str(body, "instanceId")?;
                let initial_state = get_str(body, "initialState");
                let ctx = get_map(body, "context");
                let val = engine
                    .create_json(&id, initial_state.as_deref(), ctx)
                    .map_err(WireError::from_fsm_error)?;
                Ok((TYPE_SNAPSHOT, val))
            }
            TYPE_GET => {
                let id = require_str(body, "instanceId")?;
                let snap = engine
                    .get_json(&id)
                    .map_err(WireError::from_fsm_error)?
                    .ok_or_else(|| {
                        WireError::new(
                            CODE_NOT_FOUND,
                            "fsm.instance-not-found",
                            false,
                            format!("instance '{}' not found", id),
                        )
                    })?;
                Ok((TYPE_SNAPSHOT, snap))
            }
            TYPE_FIRE => {
                let id = require_str(body, "instanceId")?;
                let event = require_str(body, "event")?;
                let event_id = get_str(body, "eventId");
                let input = get_map(body, "input");
                let rng_mode = get_str(body, "rngMode");
                let seed = body.get("seed").and_then(Value::as_u64);
                let salt = get_str(body, "salt");
                let val = engine
                    .fire_json(
                        &id,
                        event_id.as_deref(),
                        &event,
                        input,
                        rng_mode.as_deref(),
                        seed,
                        salt.as_deref(),
                        trace_parent,
                    )
                    .map_err(WireError::from_fsm_error)?;
                Ok((TYPE_TRANSITION, val))
            }
            TYPE_EVALUATE => {
                let id = require_str(body, "instanceId")?;
                let event_id = get_str(body, "eventId");
                let input = get_map(body, "input");
                let val = engine
                    .evaluate_json(&id, event_id.as_deref(), input)
                    .map_err(WireError::from_fsm_error)?;
                Ok((TYPE_TRANSITION, val))
            }
            TYPE_TIMEOUT => {
                let id = require_str(body, "instanceId")?;
                let expected_version = body
                    .get("expectedVersion")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| {
                        WireError::new(
                            CODE_BAD_REQUEST,
                            "fsm.bad-request",
                            false,
                            "expectedVersion is required",
                        )
                    })?;
                let expected_state = require_str(body, "expectedState")?;
                let val = engine
                    .handle_timeout_json(&id, expected_version, &expected_state)
                    .map_err(WireError::from_fsm_error)?;
                Ok((TYPE_TRANSITION, val))
            }
            TYPE_PAUSE => {
                let id = require_str(body, "instanceId")?;
                let val = engine.pause_json(&id).map_err(WireError::from_fsm_error)?;
                Ok((TYPE_SNAPSHOT, val))
            }
            TYPE_RESTORE => {
                let id = require_str(body, "instanceId")?;
                let val = engine
                    .restore_json(&id)
                    .map_err(WireError::from_fsm_error)?
                    .ok_or_else(|| {
                        WireError::new(
                            CODE_NOT_FOUND,
                            "fsm.instance-not-found",
                            false,
                            format!("instance '{}' not found", id),
                        )
                    })?;
                Ok((TYPE_SNAPSHOT, val))
            }
            TYPE_REOPEN => {
                let id = require_str(body, "instanceId")?;
                let target_state = require_str(body, "targetState")?;
                let reason = get_str(body, "reason").unwrap_or_else(|| "wire-reopen".into());
                let val = engine
                    .reopen_json(&id, &target_state, &reason)
                    .map_err(WireError::from_fsm_error)?;
                Ok((TYPE_SNAPSHOT, val))
            }
            TYPE_DISTRIBUTION => {
                let state = require_str(body, "state")?;
                let ctx = get_map(body, "context");
                let mut budget = ExactInferenceBudget::default();
                let invalid = |key: &str| {
                    WireError::new(
                        CODE_BAD_REQUEST,
                        "fsm.bad-request",
                        false,
                        format!("invalid inference budget: {key}"),
                    )
                };
                let limit = |key: &str, fallback: usize, ceiling: usize| {
                    let requested = match body.get(key) {
                        None => fallback,
                        Some(v) => v
                            .as_u64()
                            .and_then(|n| usize::try_from(n).ok())
                            .filter(|n| *n > 0)
                            .ok_or_else(|| invalid(key))?,
                    };
                    Ok::<usize, WireError>(requested.min(ceiling))
                };
                budget.max_joint_states = limit(
                    "maxJointStates",
                    budget.max_joint_states,
                    quotas.max_joint_states,
                )?;
                budget.max_rv_support =
                    limit("maxRvSupport", budget.max_rv_support, budget.max_rv_support)?;
                if let Some(v) = body.get("expandAutoSteps") {
                    budget.expand_auto_steps =
                        v.as_bool().ok_or_else(|| invalid("expandAutoSteps"))?;
                }
                if budget.expand_auto_steps {
                    budget.max_auto_iterations = limit(
                        "maxAutoIterations",
                        budget.max_auto_iterations,
                        budget.max_auto_iterations,
                    )?;
                }

                if let Some(events_val) = body.get("events").and_then(Value::as_array) {
                    if events_val.len() > quotas.max_horizon {
                        return Err(WireError::new(
                            CODE_CONFLICT,
                            "fsm.capacity-exceeded",
                            false,
                            format!("events horizon exceeds limit {}", quotas.max_horizon),
                        ));
                    }
                    let mut steps = Vec::with_capacity(events_val.len());
                    for ev in events_val {
                        if let Some(s) = ev.as_str() {
                            steps.push(EventStep::new(s));
                        } else {
                            let mut ev_norm = ev.clone();
                            if let Some(obj) = ev_norm.as_object_mut() {
                                if matches!(obj.get("input"), Some(Value::Array(a)) if a.is_empty())
                                {
                                    obj.insert("input".into(), Value::Object(Map::new()));
                                }
                            }
                            let step: EventStep = serde_json::from_value(ev_norm).map_err(|e| {
                                WireError::new(
                                    CODE_BAD_REQUEST,
                                    "fsm.bad-request",
                                    false,
                                    e.to_string(),
                                )
                            })?;
                            steps.push(step);
                        }
                    }
                    let val = engine
                        .evolve_belief_json(&state, steps, ctx, budget)
                        .map_err(WireError::from_fsm_error)?;
                    Ok((TYPE_DISTRIBUTION_REPLY, val))
                } else {
                    let event = require_str(body, "event")?;
                    let input = get_map(body, "input");
                    let val = engine
                        .step_distribution_json(&state, &event, ctx, input, budget)
                        .map_err(WireError::from_fsm_error)?;
                    Ok((TYPE_DISTRIBUTION_REPLY, val))
                }
            }
            TYPE_SIMULATE => {
                let state = require_str(body, "state")?;
                let ctx = get_map(body, "context");
                let trials = body.get("trials").and_then(Value::as_u64).unwrap_or(1_000) as usize;
                if trials == 0 || trials > quotas.max_sim_trials {
                    return Err(WireError::new(
                        CODE_CONFLICT,
                        "fsm.capacity-exceeded",
                        false,
                        format!("trials must be in 1..={}", quotas.max_sim_trials),
                    ));
                }
                let seed = body.get("seed").and_then(Value::as_u64).unwrap_or(42);
                let plan_val = body.get("plan").ok_or_else(|| {
                    WireError::new(
                        CODE_BAD_REQUEST,
                        "fsm.bad-request",
                        false,
                        "plan is required",
                    )
                })?;
                let plan: SimulationPlan =
                    serde_json::from_value(plan_val.clone()).map_err(|e| {
                        WireError::new(CODE_BAD_REQUEST, "fsm.bad-request", false, e.to_string())
                    })?;
                let cfg = SimulationConfig {
                    trials,
                    seed,
                    max_trace_samples: body
                        .get("maxTraceSamples")
                        .and_then(Value::as_u64)
                        .unwrap_or(3)
                        .min(20) as usize,
                    parallel: true,
                    action_mode: SimActionMode::DryRunNoActions,
                };
                let val = engine
                    .simulate_json(&state, plan, ctx, cfg)
                    .map_err(WireError::from_fsm_error)?;
                Ok((TYPE_SIMULATION_REPLY, val))
            }
            TYPE_REPLAY => {
                let snap = body.get("snapshot").cloned().ok_or_else(|| {
                    WireError::new(
                        CODE_BAD_REQUEST,
                        "fsm.bad-request",
                        false,
                        "snapshot is required",
                    )
                })?;
                let event = require_str(body, "event")?;
                let input = get_map(body, "input");
                let dec_val = body.get("decision").cloned().ok_or_else(|| {
                    WireError::new(
                        CODE_BAD_REQUEST,
                        "fsm.bad-request",
                        false,
                        "decision is required",
                    )
                })?;
                let decision: DecisionRecord = serde_json::from_value(dec_val).map_err(|e| {
                    WireError::new(CODE_BAD_REQUEST, "fsm.bad-request", false, e.to_string())
                })?;
                let val = engine
                    .replay_step_json(snap, &event, input, decision)
                    .map_err(WireError::from_fsm_error)?;
                Ok((TYPE_TRANSITION, val))
            }
            other => Err(WireError::new(
                CODE_BAD_REQUEST,
                "fsm.bad-request",
                false,
                format!("unsupported FSM typeKey: {}", other),
            )),
        }
    }
}

fn get_str(val: &Value, key: &str) -> Option<String> {
    val.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn require_str(val: &Value, key: &str) -> Result<String, WireError> {
    get_str(val, key).ok_or_else(|| {
        WireError::new(
            CODE_BAD_REQUEST,
            "fsm.bad-request",
            false,
            format!("{} is required", key),
        )
    })
}

fn get_map(val: &Value, key: &str) -> BTreeMap<String, Value> {
    val.get(key)
        .and_then(Value::as_object)
        .map(|obj| obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default()
}

/// Convert L0 S-Expr (`parrot_remote::sexpr::SExpr`) into canonical JSON `Value`.
/// Association lists `((k . v) ...)` map to JSON objects; exact rationals become f64 or object.
pub fn sexpr_to_json(expr: &SExpr) -> Value {
    match expr {
        SExpr::Bool(b) => Value::Bool(*b),
        SExpr::Int(i) => json!(*i),
        SExpr::Float(f) => json!(*f),
        SExpr::Rational(n, d) => {
            if *d == 0 {
                Value::Null
            } else {
                json!((*n as f64) / (*d as f64))
            }
        }
        SExpr::Str(s) | SExpr::Sym(s) => Value::String(s.clone()),
        SExpr::Bytes(b) => Value::Array(b.iter().map(|x| json!(*x)).collect()),
        SExpr::Vector(items) => Value::Array(items.iter().map(sexpr_to_json).collect()),
        SExpr::List(items) => {
            if items.is_empty() {
                return Value::Array(Vec::new());
            }
            // Detect alist: all items are Pair(Sym|Str, val) OR R6RS-normalized List([Sym, ...])
            let is_alist = items.iter().all(|it| match it {
                SExpr::Pair(k, _) => matches!(k.as_ref(), SExpr::Sym(_) | SExpr::Str(_)),
                SExpr::List(elems) => !elems.is_empty() && matches!(&elems[0], SExpr::Sym(_)),
                _ => false,
            }) && items.iter().any(|it| matches!(it, SExpr::Pair(_, _)));
            if is_alist {
                let mut map = Map::new();
                for it in items {
                    match it {
                        SExpr::Pair(k, v) => {
                            let key = match k.as_ref() {
                                SExpr::Sym(s) | SExpr::Str(s) => s.clone(),
                                _ => unreachable!(),
                            };
                            map.insert(key, sexpr_to_json(v));
                        }
                        SExpr::List(elems) => {
                            let key = match &elems[0] {
                                SExpr::Sym(s) => s.clone(),
                                _ => unreachable!(),
                            };
                            let tail_list = SExpr::List(elems[1..].to_vec());
                            map.insert(key, sexpr_to_json(&tail_list));
                        }
                        _ => unreachable!(),
                    }
                }
                Value::Object(map)
            } else {
                Value::Array(items.iter().map(sexpr_to_json).collect())
            }
        }
        SExpr::Pair(a, b) => Value::Array(vec![sexpr_to_json(a), sexpr_to_json(b)]),
    }
}

/// Convert canonical JSON `Value` into L0 S-Expr (`parrot_remote::sexpr::SExpr`).
pub fn json_to_sexpr(val: &Value) -> SExpr {
    match val {
        Value::Null => SExpr::Sym("null".into()),
        Value::Bool(b) => SExpr::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                SExpr::Int(i)
            } else if let Some(u) = n.as_u64() {
                if u <= i64::MAX as u64 {
                    SExpr::Int(u as i64)
                } else {
                    SExpr::Float(u as f64)
                }
            } else {
                SExpr::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(s) => SExpr::Str(s.clone()),
        Value::Array(arr) => SExpr::List(arr.iter().map(json_to_sexpr).collect()),
        Value::Object(map) => {
            let pairs = map
                .iter()
                .map(|(k, v)| {
                    SExpr::Pair(Box::new(SExpr::Sym(k.clone())), Box::new(json_to_sexpr(v)))
                })
                .collect();
            SExpr::List(pairs)
        }
    }
}
