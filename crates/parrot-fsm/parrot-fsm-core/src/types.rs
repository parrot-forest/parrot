use crate::error::FsmError;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::Hash;

/// Standard JSON-compatible context map (default context type).
pub type ContextMap = BTreeMap<String, Value>;

/// Standard JSON-compatible event input map.
pub type InputMap = BTreeMap<String, Value>;

/// Identifier of a named random variable.
pub type VarId = String;

/// Constraint for state identifiers.
///
/// Blanket-implemented for any Rust unit `enum` deriving `Debug, Clone, PartialEq, Eq, PartialOrd,
/// Ord, Hash, Serialize, Deserialize` as well as `String`, so deterministic state machines require
/// zero trait boilerplate.
pub trait StateKey:
    Clone + Eq + Hash + Ord + fmt::Debug + Serialize + DeserializeOwned + Send + Sync + 'static
{
    fn as_wire_str(&self) -> Cow<'_, str>;
    fn from_wire_str(s: &str) -> Result<Self, FsmError>;
}

impl<T> StateKey for T
where
    T: Clone + Eq + Hash + Ord + fmt::Debug + Serialize + DeserializeOwned + Send + Sync + 'static,
{
    fn as_wire_str(&self) -> Cow<'_, str> {
        match serde_json::to_value(self) {
            Ok(Value::String(s)) => Cow::Owned(s),
            Ok(other) => Cow::Owned(other.to_string()),
            Err(_) => Cow::Owned(format!("{:?}", self)),
        }
    }

    fn from_wire_str(s: &str) -> Result<Self, FsmError> {
        if let Ok(v) = serde_json::from_value(Value::String(s.to_owned())) {
            return Ok(v);
        }
        serde_json::from_str(s)
            .map_err(|e| FsmError::StateNotFound(format!("cannot decode state '{}': {}", s, e)))
    }
}

/// Context abstraction allowing either the built-in `ContextMap` or custom typed Rust structs.
pub trait FsmContext: Clone + Serialize + DeserializeOwned + Send + Sync + 'static {
    fn get_value(&self, key: &str) -> Option<Value>;
    fn apply_delta(&mut self, delta: &BTreeMap<String, Value>) -> Result<(), FsmError>;
    fn to_map(&self) -> Result<ContextMap, FsmError>;
    fn from_map(map: ContextMap) -> Result<Self, FsmError>;
}

impl FsmContext for ContextMap {
    fn get_value(&self, key: &str) -> Option<Value> {
        if let Some(v) = self.get(key) {
            return Some(v.clone());
        }
        // Support dot-separated nested path lookup (e.g. "user.tier")
        let mut parts = key.split('.');
        let first = parts.next()?;
        let mut cur = self.get(first)?;
        for seg in parts {
            cur = cur.get(seg)?;
        }
        Some(cur.clone())
    }

    fn apply_delta(&mut self, delta: &BTreeMap<String, Value>) -> Result<(), FsmError> {
        for (k, v) in delta {
            if v.is_null() {
                self.remove(k);
            } else {
                self.insert(k.clone(), v.clone());
            }
        }
        Ok(())
    }

    fn to_map(&self) -> Result<ContextMap, FsmError> {
        Ok(self.clone())
    }

    fn from_map(map: ContextMap) -> Result<Self, FsmError> {
        Ok(map)
    }
}

/// Exact non-negative rational number `num / den` (always reduced, `den > 0`).
///
/// Mirrors R6RS Scheme exact rationals (e.g., `7/10`, `1/3`) with zero floating-point drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Rational {
    pub num: u64,
    pub den: u64,
}

impl Rational {
    pub const ZERO: Self = Self { num: 0, den: 1 };
    pub const ONE: Self = Self { num: 1, den: 1 };

    pub fn new(num: u64, den: u64) -> Result<Self, FsmError> {
        if den == 0 {
            return Err(FsmError::InvalidArgument(
                "rational denominator must be > 0".into(),
            ));
        }
        Ok(Self::reduced(num, den))
    }

    pub fn reduced(num: u64, den: u64) -> Self {
        debug_assert!(den > 0);
        if num == 0 {
            return Self::ZERO;
        }
        let g = gcd_u64(num, den);
        Self {
            num: num / g,
            den: den / g,
        }
    }

    pub fn to_f64(self) -> f64 {
        (self.num as f64) / (self.den as f64)
    }

    pub fn is_zero(self) -> bool {
        self.num == 0
    }

    pub fn checked_add(self, rhs: Self) -> Option<Self> {
        let num = (self.num as u128)
            .checked_mul(rhs.den as u128)?
            .checked_add((rhs.num as u128).checked_mul(self.den as u128)?)?;
        let den = (self.den as u128).checked_mul(rhs.den as u128)?;
        reduce_u128(num, den)
    }

    pub fn checked_sub(self, rhs: Self) -> Option<Self> {
        let lhs_n = (self.num as u128).checked_mul(rhs.den as u128)?;
        let rhs_n = (rhs.num as u128).checked_mul(self.den as u128)?;
        let num = lhs_n.checked_sub(rhs_n)?;
        let den = (self.den as u128).checked_mul(rhs.den as u128)?;
        reduce_u128(num, den)
    }

    pub fn checked_mul(self, rhs: Self) -> Option<Self> {
        if self.num == 0 || rhs.num == 0 {
            return Some(Self::ZERO);
        }
        let g1 = gcd_u64(self.num, rhs.den);
        let g2 = gcd_u64(rhs.num, self.den);
        let num = ((self.num / g1) as u128).checked_mul((rhs.num / g2) as u128)?;
        let den = ((self.den / g2) as u128).checked_mul((rhs.den / g1) as u128)?;
        reduce_u128(num, den)
    }

    pub fn checked_div(self, rhs: Self) -> Option<Self> {
        if rhs.num == 0 {
            return None;
        }
        self.checked_mul(Self {
            num: rhs.den,
            den: rhs.num,
        })
    }

    pub fn checked_pow(self, mut exp: u32) -> Option<Self> {
        let mut base = self;
        let mut acc = Self::ONE;
        while exp > 0 {
            if exp & 1 == 1 {
                acc = acc.checked_mul(base)?;
            }
            exp >>= 1;
            if exp > 0 {
                base = base.checked_mul(base)?;
            }
        }
        Some(acc)
    }
}

impl PartialOrd for Rational {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Rational {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let lhs = (self.num as u128) * (other.den as u128);
        let rhs = (other.num as u128) * (self.den as u128);
        lhs.cmp(&rhs)
    }
}

impl fmt::Display for Rational {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.den == 1 {
            write!(f, "{}", self.num)
        } else {
            write!(f, "{}/{}", self.num, self.den)
        }
    }
}

fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a
}

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a
}

fn reduce_u128(num: u128, den: u128) -> Option<Rational> {
    if den == 0 {
        return None;
    }
    if num == 0 {
        return Some(Rational::ZERO);
    }
    let g = gcd_u128(num, den);
    let n = u64::try_from(num / g).ok()?;
    let d = u64::try_from(den / g).ok()?;
    Some(Rational { num: n, den: d })
}

/// Probability value in `[0, 1]`, represented either as an exact `Rational` or finite `f64`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Prob {
    Rational { num: u64, den: u64 },
    Float { value: f64 },
}

impl Prob {
    pub fn rational(num: u64, den: u64) -> Self {
        if den == 0 {
            Self::Rational { num, den: 0 }
        } else {
            let r = Rational::reduced(num, den);
            Self::Rational {
                num: r.num,
                den: r.den,
            }
        }
    }

    pub fn float(value: f64) -> Self {
        Self::Float { value }
    }

    pub fn zero() -> Self {
        Self::Rational { num: 0, den: 1 }
    }

    pub fn one() -> Self {
        Self::Rational { num: 1, den: 1 }
    }

    pub fn validate(&self) -> Result<(), String> {
        match *self {
            Self::Rational { num, den } => {
                if den == 0 {
                    Err("probability denominator must be > 0".into())
                } else if num > den {
                    Err(format!("probability {}/{} exceeds 1", num, den))
                } else {
                    Ok(())
                }
            }
            Self::Float { value } => {
                if !value.is_finite() || !(0.0..=1.0).contains(&value) {
                    Err(format!("probability {} must be finite in [0, 1]", value))
                } else {
                    Ok(())
                }
            }
        }
    }

    pub fn as_rational(&self) -> Option<Rational> {
        match *self {
            Self::Rational { num, den } if den > 0 => Some(Rational::reduced(num, den)),
            _ => None,
        }
    }

    pub fn to_f64(&self) -> f64 {
        match *self {
            Self::Rational { num, den } => (num as f64) / (den as f64),
            Self::Float { value } => value,
        }
    }

    pub fn complement(&self) -> Self {
        match *self {
            Self::Rational { num, den } if den > 0 && num <= den => Self::rational(den - num, den),
            other => Self::Float {
                value: (1.0 - other.to_f64()).clamp(0.0, 1.0),
            },
        }
    }
}

impl From<f64> for Prob {
    fn from(value: f64) -> Self {
        Self::Float { value }
    }
}

impl From<(u64, u64)> for Prob {
    fn from((num, den): (u64, u64)) -> Self {
        Self::rational(num, den)
    }
}

/// Non-negative weight used in categorical distributions and weighted stochastic branch groups.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Weight {
    Rational { num: u64, den: u64 },
    Float { value: f64 },
}

impl Weight {
    pub fn rational(num: u64, den: u64) -> Self {
        if den == 0 {
            Self::Rational { num, den: 0 }
        } else {
            let r = Rational::reduced(num, den);
            Self::Rational {
                num: r.num,
                den: r.den,
            }
        }
    }

    pub fn integer(n: u64) -> Self {
        Self::Rational { num: n, den: 1 }
    }

    pub fn float(value: f64) -> Self {
        Self::Float { value }
    }

    pub fn validate(&self) -> Result<(), String> {
        match *self {
            Self::Rational { den, .. } => {
                if den == 0 {
                    Err("weight denominator must be > 0".into())
                } else {
                    Ok(())
                }
            }
            Self::Float { value } => {
                if !value.is_finite() || value < 0.0 {
                    Err(format!("weight {} must be finite and >= 0", value))
                } else {
                    Ok(())
                }
            }
        }
    }

    pub fn as_rational(&self) -> Option<Rational> {
        match *self {
            Self::Rational { num, den } if den > 0 => Some(Rational::reduced(num, den)),
            _ => None,
        }
    }

    pub fn to_f64(&self) -> f64 {
        match *self {
            Self::Rational { num, den } => (num as f64) / (den as f64),
            Self::Float { value } => value,
        }
    }

    pub fn is_zero(&self) -> bool {
        match *self {
            Self::Rational { num, .. } => num == 0,
            Self::Float { value } => value == 0.0,
        }
    }
}

impl From<f64> for Weight {
    fn from(value: f64) -> Self {
        Self::Float { value }
    }
}

impl From<u64> for Weight {
    fn from(n: u64) -> Self {
        Self::integer(n)
    }
}

impl From<(u64, u64)> for Weight {
    fn from((num, den): (u64, u64)) -> Self {
        Self::rational(num, den)
    }
}

impl From<Prob> for Weight {
    fn from(p: Prob) -> Self {
        match p {
            Prob::Rational { num, den } => Self::Rational { num, den },
            Prob::Float { value } => Self::Float { value },
        }
    }
}

/// Exact probability accumulator that stays in exact `Rational` arithmetic whenever possible
/// and gracefully degrades to `f64` upon `i128` overflow or float input.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "precision", rename_all = "snake_case")]
pub enum ExactProb {
    Exact { num: u64, den: u64 },
    Approx { value: f64 },
}

impl ExactProb {
    pub const ZERO: Self = Self::Exact { num: 0, den: 1 };
    pub const ONE: Self = Self::Exact { num: 1, den: 1 };

    pub fn from_rational(r: Rational) -> Self {
        Self::Exact {
            num: r.num,
            den: r.den,
        }
    }

    pub fn from_prob(p: Prob) -> Self {
        match p {
            Prob::Rational { num, den } if den > 0 => {
                Self::from_rational(Rational::reduced(num, den))
            }
            other => Self::Approx {
                value: other.to_f64(),
            },
        }
    }

    pub fn is_exact(&self) -> bool {
        matches!(self, Self::Exact { .. })
    }

    pub fn to_f64(&self) -> f64 {
        match *self {
            Self::Exact { num, den } => (num as f64) / (den as f64),
            Self::Approx { value } => value,
        }
    }

    pub fn as_rational(&self) -> Option<Rational> {
        match *self {
            Self::Exact { num, den } => Some(Rational { num, den }),
            Self::Approx { .. } => None,
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn add(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::Exact { num: n1, den: d1 }, Self::Exact { num: n2, den: d2 }) => {
                match Rational::reduced(n1, d1).checked_add(Rational::reduced(n2, d2)) {
                    Some(r) => Self::from_rational(r),
                    None => Self::Approx {
                        value: self.to_f64() + rhs.to_f64(),
                    },
                }
            }
            _ => Self::Approx {
                value: self.to_f64() + rhs.to_f64(),
            },
        }
    }

    pub fn sub_clamped(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::Exact { num: n1, den: d1 }, Self::Exact { num: n2, den: d2 }) => {
                let r1 = Rational::reduced(n1, d1);
                let r2 = Rational::reduced(n2, d2);
                if r1 <= r2 {
                    Self::ZERO
                } else {
                    match r1.checked_sub(r2) {
                        Some(r) => Self::from_rational(r),
                        None => Self::Approx {
                            value: (self.to_f64() - rhs.to_f64()).max(0.0),
                        },
                    }
                }
            }
            _ => Self::Approx {
                value: (self.to_f64() - rhs.to_f64()).max(0.0),
            },
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn mul(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::Exact { num: n1, den: d1 }, Self::Exact { num: n2, den: d2 }) => {
                match Rational::reduced(n1, d1).checked_mul(Rational::reduced(n2, d2)) {
                    Some(r) => Self::from_rational(r),
                    None => Self::Approx {
                        value: self.to_f64() * rhs.to_f64(),
                    },
                }
            }
            _ => Self::Approx {
                value: self.to_f64() * rhs.to_f64(),
            },
        }
    }
}

/// Static value kind of a random variable, checked at `.build()` time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RvKind {
    Bool,
    Symbol,
    Int,
    Float,
}

/// Realized runtime value of a random variable.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum RvValue {
    Bool(bool),
    Symbol(String),
    Int(i64),
    Float(f64),
}

impl RvValue {
    pub fn kind(&self) -> RvKind {
        match self {
            Self::Bool(_) => RvKind::Bool,
            Self::Symbol(_) => RvKind::Symbol,
            Self::Int(_) => RvKind::Int,
            Self::Float(_) => RvKind::Float,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_symbol(&self) -> Option<&str> {
        match self {
            Self::Symbol(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(i) => Some(*i as f64),
            Self::Float(f) => Some(*f),
            _ => None,
        }
    }

    pub fn to_json_value(&self) -> Value {
        match self {
            Self::Bool(b) => Value::Bool(*b),
            Self::Symbol(s) => Value::String(s.clone()),
            Self::Int(i) => Value::Number((*i).into()),
            Self::Float(f) => serde_json::Number::from_f64(*f)
                .map(Value::Number)
                .unwrap_or(Value::Null),
        }
    }
}

impl From<bool> for RvValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<&str> for RvValue {
    fn from(v: &str) -> Self {
        Self::Symbol(v.to_owned())
    }
}

impl From<String> for RvValue {
    fn from(v: String) -> Self {
        Self::Symbol(v)
    }
}

impl From<i64> for RvValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<f64> for RvValue {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

/// Numeric literal used in RV comparison predicates.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RvNumber {
    Int(i64),
    Float(f64),
}

impl RvNumber {
    pub fn as_f64(self) -> f64 {
        match self {
            Self::Int(i) => i as f64,
            Self::Float(f) => f,
        }
    }
}

impl From<i64> for RvNumber {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<i32> for RvNumber {
    fn from(v: i32) -> Self {
        Self::Int(v as i64)
    }
}

impl From<f64> for RvNumber {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}
