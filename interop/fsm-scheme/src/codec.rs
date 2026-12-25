use parrot_fsm_core::prelude::*;
use parrot_scheme::{Datum, Number, parse_portable_sexpr};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// Parse a `Datum::Number` into an exact rational `(num, den)` if exact, else `f64`.
pub fn datum_to_prob(datum: &Datum) -> Result<Prob, FsmError> {
    let Datum::Number(n) = datum else {
        return Err(FsmError::InvalidArgument(format!(
            "expected probability number, got {:?}",
            datum
        )));
    };
    let written = n.write();
    if let Some((num_s, den_s)) = written.split_once('/') {
        let num = num_s.parse::<u64>().map_err(|_| {
            FsmError::InvalidArgument(format!(
                "invalid rational probability numerator: {}",
                written
            ))
        })?;
        let den = den_s.parse::<u64>().map_err(|_| {
            FsmError::InvalidArgument(format!(
                "invalid rational probability denominator: {}",
                written
            ))
        })?;
        let p = Prob::rational(num, den);
        p.validate().map_err(FsmError::InvalidArgument)?;
        return Ok(p);
    }
    if let Ok(i) = n.as_integer() {
        if let Ok(u) = u64::try_from(i) {
            let p = Prob::rational(u, 1);
            p.validate().map_err(FsmError::InvalidArgument)?;
            return Ok(p);
        }
    }
    let f = n.as_f64();
    let p = Prob::float(f);
    p.validate().map_err(FsmError::InvalidArgument)?;
    Ok(p)
}

/// Parse a `Datum::Number` into a non-negative `Weight`, preserving exact rationals & integers.
pub fn datum_to_weight(datum: &Datum) -> Result<Weight, FsmError> {
    let Datum::Number(n) = datum else {
        return Err(FsmError::InvalidArgument(format!(
            "expected weight number, got {:?}",
            datum
        )));
    };
    let written = n.write();
    if let Some((num_s, den_s)) = written.split_once('/') {
        let num = num_s.parse::<u64>().map_err(|_| {
            FsmError::InvalidArgument(format!("invalid rational weight numerator: {}", written))
        })?;
        let den = den_s.parse::<u64>().map_err(|_| {
            FsmError::InvalidArgument(format!("invalid rational weight denominator: {}", written))
        })?;
        let w = Weight::rational(num, den);
        w.validate().map_err(FsmError::InvalidArgument)?;
        return Ok(w);
    }
    if let Ok(i) = n.as_integer() {
        if let Ok(u) = u64::try_from(i) {
            return Ok(Weight::integer(u));
        }
    }
    let w = Weight::float(n.as_f64());
    w.validate().map_err(FsmError::InvalidArgument)?;
    Ok(w)
}

/// Export an `ExactProb` to Scheme `Datum`, preserving R6RS exact rationals (`num/den`).
pub fn exact_prob_to_datum(p: ExactProb) -> Datum {
    match p {
        ExactProb::Exact { num, den } => {
            if den == 1 {
                if let Ok(i) = i64::try_from(num) {
                    return Datum::Number(Number::integer(i));
                }
            }
            let text = format!("{}/{}", num, den);
            parse_portable_sexpr(&text)
                .unwrap_or_else(|_| Datum::Number(Number::Inexact(p.to_f64())))
        }
        ExactProb::Approx { value } => Datum::Number(Number::Inexact(value)),
    }
}

pub fn datum_to_symbol_or_string(datum: &Datum) -> Result<String, FsmError> {
    match datum {
        Datum::Symbol(s) | Datum::String(s) => Ok(s.clone()),
        other => Err(FsmError::InvalidArgument(format!(
            "expected symbol or string, got {:?}",
            other
        ))),
    }
}

pub fn datum_to_f64(datum: &Datum) -> Result<f64, FsmError> {
    match datum {
        Datum::Number(n) => {
            let f = n.as_f64();
            if f.is_finite() {
                Ok(f)
            } else {
                Err(FsmError::InvalidArgument("non-finite number".into()))
            }
        }
        other => Err(FsmError::InvalidArgument(format!(
            "expected number, got {:?}",
            other
        ))),
    }
}

pub fn datum_to_i64(datum: &Datum) -> Result<i64, FsmError> {
    match datum {
        Datum::Number(n) => n
            .as_integer()
            .ok()
            .and_then(|i| i64::try_from(i).ok())
            .ok_or_else(|| FsmError::InvalidArgument("expected exact i64 integer".into())),
        other => Err(FsmError::InvalidArgument(format!(
            "expected integer, got {:?}",
            other
        ))),
    }
}

pub fn datum_to_rv_number(datum: &Datum) -> Result<RvNumber, FsmError> {
    match datum {
        Datum::Number(n) => {
            if let Ok(i) = n.as_integer()
                && let Ok(v) = i64::try_from(i)
            {
                return Ok(RvNumber::Int(v));
            }
            let f = n.as_f64();
            if f.is_finite() {
                Ok(RvNumber::Float(f))
            } else {
                Err(FsmError::InvalidArgument("non-finite number".into()))
            }
        }
        other => Err(FsmError::InvalidArgument(format!(
            "expected number, got {:?}",
            other
        ))),
    }
}

pub fn datum_to_rv_value(datum: &Datum) -> Result<RvValue, FsmError> {
    match datum {
        Datum::Boolean(b) => Ok(RvValue::Bool(*b)),
        Datum::Symbol(s) | Datum::String(s) => Ok(RvValue::Symbol(s.clone())),
        Datum::Number(n) => {
            if let Ok(i) = n.as_integer()
                && let Ok(v) = i64::try_from(i)
            {
                return Ok(RvValue::Int(v));
            }
            let f = n.as_f64();
            if f.is_finite() {
                Ok(RvValue::Float(f))
            } else {
                Err(FsmError::InvalidArgument("non-finite number".into()))
            }
        }
        Datum::List(items, None)
            if items.len() == 2 && matches!(&items[0], Datum::Symbol(q) if q == "quote") =>
        {
            datum_to_rv_value(&items[1])
        }
        other => Err(FsmError::InvalidArgument(format!(
            "unsupported RV value datum: {:?}",
            other
        ))),
    }
}

pub fn rv_value_to_datum(val: &RvValue) -> Datum {
    match val {
        RvValue::Bool(b) => Datum::Boolean(*b),
        RvValue::Symbol(s) => Datum::Symbol(s.clone()),
        RvValue::Int(i) => Datum::Number(Number::integer(*i)),
        RvValue::Float(f) => Datum::Number(Number::Inexact(*f)),
    }
}

pub fn rv_map_to_datum(rvs: &BTreeMap<VarId, RvValue>) -> Datum {
    let entries = rvs
        .iter()
        .map(|(k, v)| {
            Datum::List(
                vec![Datum::Symbol(k.clone())],
                Some(Box::new(rv_value_to_datum(v))),
            )
        })
        .collect();
    Datum::List(entries, None)
}

/// Convert a Scheme `Datum` (scalars, vectors, lists, dotted alists) into JSON `Value`.
pub fn datum_to_json(datum: &Datum) -> Result<Value, FsmError> {
    match datum {
        Datum::Boolean(b) => Ok(Value::Bool(*b)),
        Datum::Number(n) => {
            if let Ok(i) = n.as_integer()
                && let Ok(v) = i64::try_from(i)
            {
                return Ok(json!(v));
            }
            let f = n.as_f64();
            if f.is_finite() {
                Ok(json!(f))
            } else {
                Err(FsmError::InvalidArgument(
                    "non-finite float in datum".into(),
                ))
            }
        }
        Datum::String(s) => Ok(Value::String(s.clone())),
        Datum::Symbol(s) => {
            if s == "null" {
                Ok(Value::Null)
            } else {
                Ok(Value::String(s.clone()))
            }
        }
        Datum::Bytevector(b) => Ok(Value::Array(b.iter().map(|x| json!(*x)).collect())),
        Datum::Vector(items) => {
            let mut arr = Vec::with_capacity(items.len());
            for it in items {
                arr.push(datum_to_json(it)?);
            }
            Ok(Value::Array(arr))
        }
        Datum::List(items, None) => {
            if items.is_empty() {
                return Ok(Value::Array(Vec::new()));
            }
            // Quote unwrap: `'foo` -> `"foo"`
            if items.len() == 2 && matches!(&items[0], Datum::Symbol(q) if q == "quote") {
                return datum_to_json(&items[1]);
            }
            // In R6RS Scheme, `(k . (v1 v2))` normalizes to `(k v1 v2)`.
            // Treat a list as a JSON object when every entry is either a dotted pair `(k . v)`
            // or a symbol-headed pair `(sym e1 ...)` (which is how R6RS represents `(sym . (e1 ...))`).
            let is_alist = items.iter().all(|it| match it {
                Datum::List(head, Some(_)) => {
                    head.len() == 1 && matches!(&head[0], Datum::Symbol(_) | Datum::String(_))
                }
                Datum::List(elems, None) => {
                    !elems.is_empty() && matches!(&elems[0], Datum::Symbol(_))
                }
                _ => false,
            });
            if is_alist {
                let mut map = Map::new();
                for it in items {
                    match it {
                        Datum::List(head, Some(tail)) => {
                            let k = match &head[0] {
                                Datum::Symbol(s) | Datum::String(s) => s.clone(),
                                _ => unreachable!(),
                            };
                            map.insert(k, datum_to_json(tail)?);
                        }
                        Datum::List(elems, None) => {
                            let k = match &elems[0] {
                                Datum::Symbol(s) => s.clone(),
                                _ => unreachable!(),
                            };
                            let tail_list = Datum::List(elems[1..].to_vec(), None);
                            map.insert(k, datum_to_json(&tail_list)?);
                        }
                        _ => unreachable!(),
                    }
                }
                return Ok(Value::Object(map));
            }
            let mut arr = Vec::with_capacity(items.len());
            for it in items {
                arr.push(datum_to_json(it)?);
            }
            Ok(Value::Array(arr))
        }
        Datum::List(head, Some(tail)) => {
            let mut arr = Vec::with_capacity(head.len() + 1);
            for it in head {
                arr.push(datum_to_json(it)?);
            }
            arr.push(datum_to_json(tail)?);
            Ok(Value::Array(arr))
        }
        other => Err(FsmError::InvalidArgument(format!(
            "unsupported datum for JSON conversion: {:?}",
            other
        ))),
    }
}

/// Convert JSON `Value` into canonical Scheme `Datum` (JSON objects become dotted alists).
pub fn json_to_datum(val: &Value) -> Datum {
    json_to_datum_inner(val, false)
}

/// Convert JSON `Value` into idiomatic Scheme `Datum` converting snake_case keys to kebab-case
/// (e.g. `to_state` -> `to-state`, matching TECH_DESIGN_11 §8.2.2).
pub fn json_to_kebab_datum(val: &Value) -> Datum {
    json_to_datum_inner(val, true)
}

fn json_to_datum_inner(val: &Value, kebab_keys: bool) -> Datum {
    match val {
        Value::Null => Datum::Symbol("null".into()),
        Value::Bool(b) => Datum::Boolean(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Datum::Number(Number::integer(i))
            } else if let Some(u) = n.as_u64() {
                if u <= i64::MAX as u64 {
                    Datum::Number(Number::integer(u as i64))
                } else {
                    Datum::Number(Number::Inexact(u as f64))
                }
            } else {
                Datum::Number(Number::Inexact(n.as_f64().unwrap_or(0.0)))
            }
        }
        Value::String(s) => Datum::String(s.clone()),
        Value::Array(arr) => Datum::List(
            arr.iter()
                .map(|v| json_to_datum_inner(v, kebab_keys))
                .collect(),
            None,
        ),
        Value::Object(map) => {
            let pairs = map
                .iter()
                .map(|(k, v)| {
                    let sym = if kebab_keys {
                        k.replace('_', "-")
                    } else {
                        k.clone()
                    };
                    Datum::List(
                        vec![Datum::Symbol(sym)],
                        Some(Box::new(json_to_datum_inner(v, kebab_keys))),
                    )
                })
                .collect();
            Datum::List(pairs, None)
        }
    }
}

/// Recursively convert kebab-case JSON object keys back to snake_case (used by `fsm-replay`).
pub fn kebab_json_to_snake(val: Value) -> Value {
    match val {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                out.insert(k.replace('-', "_"), kebab_json_to_snake(v));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.into_iter().map(kebab_json_to_snake).collect()),
        other => other,
    }
}

pub fn datum_to_context_map(datum: &Datum) -> Result<ContextMap, FsmError> {
    if matches!(datum, Datum::List(items, None) if items.is_empty())
        || matches!(datum, Datum::Boolean(false))
    {
        return Ok(ContextMap::new());
    }
    let val = datum_to_json(datum)?;
    match val {
        Value::Object(map) => Ok(map.into_iter().collect()),
        Value::Array(arr) if arr.is_empty() => Ok(ContextMap::new()),
        other => Err(FsmError::InvalidArgument(format!(
            "expected alist/object for context/input map, got {:?}",
            other
        ))),
    }
}

pub fn context_map_to_datum(map: &ContextMap) -> Datum {
    let pairs = map
        .iter()
        .map(|(k, v)| {
            Datum::List(
                vec![Datum::Symbol(k.clone())],
                Some(Box::new(json_to_datum(v))),
            )
        })
        .collect();
    Datum::List(pairs, None)
}
