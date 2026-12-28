//! Pure, budgeted expressions. No clock, provider, VM or host callbacks.
use super::*;
use std::cmp::Ordering;
use time::{format_description::well_known::Rfc3339, Date, Month, OffsetDateTime};
use OrchestrationValue as V;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Comparison {
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
}

impl Comparison {
    pub(super) fn accepts(self, order: Ordering) -> bool {
        match self {
            Self::Equal => order.is_eq(),
            Self::NotEqual => order.is_ne(),
            Self::Less => order.is_lt(),
            Self::LessOrEqual => order.is_le(),
            Self::Greater => order.is_gt(),
            Self::GreaterOrEqual => order.is_ge(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Arithmetic {
    Add,
    Subtract,
    Multiply,
    Divide,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum NumericExpr {
    Integer(i64),
    Number(f64),
    Path(String),
    Binary {
        op: Arithmetic,
        left: Box<Self>,
        right: Box<Self>,
    },
}

fn exact_float(v: &V) -> Option<f64> {
    match v {
        V::Integer(i) if (*i as f64) as i128 == i128::from(*i) => Some(*i as f64),
        V::Number(f) if f.is_finite() => Some(*f),
        _ => None,
    }
}

fn calculate(a: V, op: Arithmetic, b: V) -> Option<V> {
    use Arithmetic::*;
    if let (V::Integer(x), V::Integer(y)) = (&a, &b) {
        match op {
            Add => return x.checked_add(*y).map(V::Integer),
            Subtract => return x.checked_sub(*y).map(V::Integer),
            Multiply => return x.checked_mul(*y).map(V::Integer),
            Divide if x.checked_rem(*y)? == 0 => return x.checked_div(*y).map(V::Integer),
            Divide => {}
        }
    }
    let (x, y) = (exact_float(&a)?, exact_float(&b)?);
    let result = match op {
        Add => x + y,
        Subtract => x - y,
        Multiply => x * y,
        Divide => x / y,
    };
    result.is_finite().then_some(V::Number(result))
}

pub(super) fn charge(
    depth: usize,
    remaining: &mut usize,
    max_depth: usize,
) -> Result<(), DecisionError> {
    if depth > max_depth.min(128) || *remaining == 0 {
        return Err(DecisionError::PredicateBudgetExceeded);
    }
    *remaining -= 1;
    Ok(())
}

impl NumericExpr {
    pub(super) fn eval(
        &self,
        input: &V,
        depth: usize,
        remaining: &mut usize,
        limit: usize,
    ) -> Result<Option<V>, DecisionError> {
        charge(depth, remaining, limit)?;
        Ok(match self {
            Self::Integer(v) => Some(V::Integer(*v)),
            Self::Number(v) => v.is_finite().then_some(V::Number(*v)),
            Self::Path(path) => match value_at_path(input, path) {
                Some(V::Integer(i)) => Some(V::Integer(*i)),
                Some(V::Number(v)) if v.is_finite() => Some(V::Number(*v)),
                _ => None,
            },
            Self::Binary { op, left, right } => {
                let Some(a) = left.eval(input, depth + 1, remaining, limit)? else {
                    return Ok(None);
                };
                let Some(b) = right.eval(input, depth + 1, remaining, limit)? else {
                    return Ok(None);
                };
                calculate(a, *op, b)
            }
        })
    }

    pub(super) fn validate(
        &self,
        depth: usize,
        remaining: &mut usize,
    ) -> Result<(), DecisionError> {
        charge(depth, remaining, 128)?;
        match self {
            Self::Number(v) if !v.is_finite() => {
                return Err(DecisionError::InvalidInput(
                    "non-finite numeric literal".into(),
                ))
            }
            Self::Binary { left, right, .. } => {
                left.validate(depth + 1, remaining)?;
                right.validate(depth + 1, remaining)?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DateExpr {
    Literal(String),
    UnixMillis(i64),
    Path(String),
}

// Calendar dates use midnight UTC. Reject leap seconds and excess precision
// rather than allowing two distinct source instants to collapse to one.
fn parse_date(s: &str) -> Option<i128> {
    if !s.is_ascii() || s.len() > 35 {
        return None;
    }
    if s.len() == 10 && s.as_bytes()[4] == b'-' && s.as_bytes()[7] == b'-' {
        if !s.split('-').all(|p| p.bytes().all(|c| c.is_ascii_digit())) {
            return None;
        }
        let month = Month::try_from(s[5..7].parse::<u8>().ok()?).ok()?;
        let day =
            Date::from_calendar_date(s[..4].parse().ok()?, month, s[8..].parse().ok()?).ok()?;
        return Some(day.midnight().assume_utc().unix_timestamp_nanos());
    }
    if s.get(17..19)? == "60" || s.ends_with("-00:00") {
        return None;
    }
    if let Some((_, fraction)) = s.split_once('.') {
        if fraction.bytes().take_while(u8::is_ascii_digit).count() > 9 {
            return None;
        }
    }
    Some(
        OffsetDateTime::parse(s, &Rfc3339)
            .ok()?
            .unix_timestamp_nanos(),
    )
}

impl DateExpr {
    pub(super) fn constant(&self) -> Result<Option<i128>, DecisionError> {
        match self {
            Self::Path(_) => Ok(None),
            Self::UnixMillis(ms) => Ok(Some(i128::from(*ms) * 1_000_000)),
            Self::Literal(s) => parse_date(s)
                .map(Some)
                .ok_or_else(|| DecisionError::InvalidInput("invalid date literal".into())),
        }
    }
    pub(super) fn eval(
        &self,
        input: &V,
        depth: usize,
        remaining: &mut usize,
        limit: usize,
    ) -> Result<Option<i128>, DecisionError> {
        charge(depth, remaining, limit)?;
        match self {
            Self::Path(path) => Ok(match value_at_path(input, path) {
                Some(V::Integer(ms)) => Some(i128::from(*ms) * 1_000_000),
                Some(V::Text(s)) => parse_date(s),
                _ => None,
            }),
            _ => self.constant(),
        }
    }
}
