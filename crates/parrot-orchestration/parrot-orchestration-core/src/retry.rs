use crate::{FlowError, NodeSpec, OrchestrationValue as Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const KEY: &str = "parrot.retry.v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub enum SideEffectClass {
    Pure,
    Idempotent,
    ExternalRead,
    ExternalWrite,
    Unknown,
}

/// Per-step policy. NodeSpec::max_attempts includes the initial dispatch.
/// None for the effect preserves a legacy executor's own retry classification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRetryPolicy {
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub multiplier_milli: u32,
    pub jitter_milli: u32,
    pub seed: u64,
    pub retry_budget: Option<u32>,
    pub retryable_codes: Option<BTreeSet<String>>,
    pub effect: Option<SideEffectClass>,
}

impl Default for NodeRetryPolicy {
    fn default() -> Self {
        Self::fixed(0)
    }
}

impl NodeRetryPolicy {
    pub fn fixed(delay_ms: u64) -> Self {
        Self {
            initial_backoff_ms: delay_ms,
            max_backoff_ms: delay_ms,
            multiplier_milli: 1000,
            jitter_milli: 0,
            seed: 0,
            retry_budget: None,
            retryable_codes: None,
            effect: None,
        }
    }

    pub fn permits(&self, attempt: u32, max_attempts: u32, code: &str) -> bool {
        attempt != 0
            && attempt < max_attempts
            && self
                .retry_budget
                .is_none_or(|remaining| attempt <= remaining)
            && self
                .retryable_codes
                .as_ref()
                .is_none_or(|codes| codes.contains(code))
            && !matches!(
                self.effect,
                Some(SideEffectClass::ExternalWrite | SideEffectClass::Unknown)
            )
    }

    /// Use integer milliseconds, rounding each increase up and capping after jitter.
    pub fn delay_ms(&self, run: &str, node: &str, attempt: u32) -> u64 {
        let cap = self.max_backoff_ms;
        let mut delay = self.initial_backoff_ms.min(cap);
        if self.multiplier_milli > 1000 && delay > 0 {
            for _ in 1..attempt {
                if delay >= cap {
                    break;
                }
                delay = (u128::from(delay) * u128::from(self.multiplier_milli))
                    .div_ceil(1000)
                    .min(u128::from(cap)) as u64;
            }
        }
        if self.jitter_milli == 0 || delay == 0 || delay == cap {
            return delay;
        }
        let mut hash = Sha256::new();
        hash.update(self.seed.to_be_bytes());
        for name in [run, node] {
            hash.update((name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
        hash.update(attempt.to_be_bytes());
        let sample = u32::from_be_bytes(hash.finalize()[..4].try_into().expect("four bytes"));
        let jitter = sample % self.jitter_milli;
        (u128::from(delay) * (1000 + u128::from(jitter)) / 1000).min(u128::from(cap)) as u64
    }

    pub fn metadata(&self) -> Result<(String, Value), &'static str> {
        let integer = |v| {
            i64::try_from(v)
                .map(Value::Integer)
                .map_err(|_| "interval out of range")
        };
        let mut map = BTreeMap::from([
            ("initial_ms".into(), integer(self.initial_backoff_ms)?),
            ("max_ms".into(), integer(self.max_backoff_ms)?),
            (
                "multiplier_milli".into(),
                Value::Integer(self.multiplier_milli.into()),
            ),
            (
                "jitter_milli".into(),
                Value::Integer(self.jitter_milli.into()),
            ),
            ("seed".into(), Value::text(self.seed.to_string())),
        ]);
        if let Some(n) = self.retry_budget {
            map.insert("budget".into(), Value::Integer(n.into()));
        }
        if let Some(codes) = &self.retryable_codes {
            map.insert(
                "codes".into(),
                Value::List(codes.iter().map(Value::text).collect()),
            );
        }
        if let Some(class) = self.effect {
            map.insert(
                "effect".into(),
                Value::text(match class {
                    SideEffectClass::Pure => "pure",
                    SideEffectClass::Idempotent => "idempotent",
                    SideEffectClass::ExternalRead => "read",
                    SideEffectClass::ExternalWrite => "write",
                    SideEffectClass::Unknown => "unknown",
                }),
            );
        }
        let value = Value::Map(map);
        Self::decode(&value)?;
        Ok((KEY.into(), value))
    }

    fn decode(value: &Value) -> Result<Self, &'static str> {
        let Value::Map(fields) = value else {
            return Err("expected retry map");
        };
        let mut p = Self::default();
        for (name, value) in fields {
            let uint = || match value {
                Value::Integer(v) => u32::try_from(*v).map_err(|_| "invalid retry integer"),
                _ => Err("expected retry integer"),
            };
            match (name.as_str(), value) {
                ("initial_ms", Value::Integer(v)) => {
                    p.initial_backoff_ms = u64::try_from(*v).map_err(|_| "negative interval")?
                }
                ("max_ms", Value::Integer(v)) => {
                    p.max_backoff_ms = u64::try_from(*v).map_err(|_| "negative cap")?
                }
                ("multiplier_milli", _) => p.multiplier_milli = uint()?,
                ("jitter_milli", _) => p.jitter_milli = uint()?,
                ("seed", Value::Text(v)) => p.seed = v.parse().map_err(|_| "invalid seed")?,
                ("budget", _) => p.retry_budget = Some(uint()?),
                ("codes", Value::List(v)) if v.len() <= 256 => {
                    let mut codes = BTreeSet::new();
                    for c in v {
                        let Value::Text(s) = c else {
                            return Err("invalid error code");
                        };
                        if s.trim().is_empty()
                            || s.len() > 128
                            || s.chars().any(char::is_control)
                            || !codes.insert(s.clone())
                        {
                            return Err("invalid or duplicate error code");
                        }
                    }
                    p.retryable_codes = Some(codes);
                }
                ("effect", Value::Text(s)) => {
                    p.effect = Some(match s.as_str() {
                        "pure" => SideEffectClass::Pure,
                        "idempotent" => SideEffectClass::Idempotent,
                        "read" => SideEffectClass::ExternalRead,
                        "write" => SideEffectClass::ExternalWrite,
                        "unknown" => SideEffectClass::Unknown,
                        _ => return Err("unknown side effect"),
                    })
                }
                _ => return Err("invalid retry field"),
            }
        }
        if p.initial_backoff_ms > p.max_backoff_ms
            || p.multiplier_milli < 1000
            || p.jitter_milli > 1000
        {
            return Err("invalid retry interval or multiplier");
        }
        Ok(p)
    }
}

impl NodeSpec {
    pub fn retry_policy(&self) -> Result<NodeRetryPolicy, FlowError> {
        self.metadata
            .get(KEY)
            .map(NodeRetryPolicy::decode)
            .transpose()
            .map(Option::unwrap_or_default)
            .map_err(|reason| FlowError::InvalidRetry {
                node: self.id.clone(),
                reason: reason.into(),
            })
    }

    pub fn with_retry_policy(mut self, policy: NodeRetryPolicy) -> Result<Self, FlowError> {
        let (key, value) = policy
            .metadata()
            .map_err(|reason| FlowError::InvalidRetry {
                node: self.id.clone(),
                reason: reason.into(),
            })?;
        self.metadata.insert(key, value);
        Ok(self)
    }
}
