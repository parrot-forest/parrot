use crate::error::FsmError;
use crate::types::{ExactProb, Prob, Rational, RvKind, RvNumber, RvValue, VarId, Weight};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::f64::consts::PI;

/// Comparison operator for numeric / JSON / RV predicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    pub fn compare_f64(self, lhs: f64, rhs: f64) -> bool {
        match self {
            Self::Eq => (lhs - rhs).abs() <= f64::EPSILON,
            Self::Ne => (lhs - rhs).abs() > f64::EPSILON,
            Self::Lt => lhs < rhs,
            Self::Le => lhs <= rhs,
            Self::Gt => lhs > rhs,
            Self::Ge => lhs >= rhs,
        }
    }

    pub fn compare_i64(self, lhs: i64, rhs: i64) -> bool {
        match self {
            Self::Eq => lhs == rhs,
            Self::Ne => lhs != rhs,
            Self::Lt => lhs < rhs,
            Self::Le => lhs <= rhs,
            Self::Gt => lhs > rhs,
            Self::Ge => lhs >= rhs,
        }
    }
}

/// Condition on a parent random variable inside `DistributionSpec::Conditional`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RvBranchMatcher {
    Eq { value: RvValue },
    In { values: Vec<RvValue> },
    Cmp { cmp: CmpOp, threshold: RvNumber },
    Between { low: RvNumber, high: RvNumber },
}

impl RvBranchMatcher {
    pub fn matches(&self, val: &RvValue) -> bool {
        match self {
            Self::Eq { value } => rv_values_equal(val, value),
            Self::In { values } => values.iter().any(|v| rv_values_equal(val, v)),
            Self::Cmp { cmp, threshold } => match (val, threshold) {
                (RvValue::Int(a), RvNumber::Int(b)) => cmp.compare_i64(*a, *b),
                _ => val
                    .as_f64()
                    .map(|a| cmp.compare_f64(a, threshold.as_f64()))
                    .unwrap_or(false),
            },
            Self::Between { low, high } => val
                .as_f64()
                .map(|a| a >= low.as_f64() && a <= high.as_f64())
                .unwrap_or(false),
        }
    }
}

pub fn rv_values_equal(a: &RvValue, b: &RvValue) -> bool {
    match (a, b) {
        (RvValue::Bool(x), RvValue::Bool(y)) => x == y,
        (RvValue::Symbol(x), RvValue::Symbol(y)) => x == y,
        (RvValue::Int(x), RvValue::Int(y)) => x == y,
        (RvValue::Float(x), RvValue::Float(y)) => (x - y).abs() <= f64::EPSILON,
        (RvValue::Int(x), RvValue::Float(y)) | (RvValue::Float(y), RvValue::Int(x)) => {
            ((*x as f64) - y).abs() <= f64::EPSILON
        }
        _ => false,
    }
}

/// Declarative probability distribution specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DistributionSpec {
    Bernoulli {
        p: Prob,
    },
    Categorical {
        outcomes: Vec<(String, Weight)>,
    },
    DiscreteUniform {
        low: i64,
        high: i64,
    },
    Binomial {
        n: u32,
        p: Prob,
    },
    Geometric {
        p: Prob,
    },
    Poisson {
        lambda: f64,
    },
    Uniform {
        min: f64,
        max: f64,
    },
    Normal {
        mean: f64,
        stddev: f64,
    },
    Exponential {
        rate: f64,
    },
    Beta {
        alpha: f64,
        beta: f64,
    },
    Conditional {
        given: VarId,
        branches: Vec<(RvBranchMatcher, DistributionSpec)>,
        default: Box<DistributionSpec>,
    },
    Dynamic {
        evaluator: String,
        value_kind: RvKind,
        depends_on: Vec<VarId>,
    },
}

impl DistributionSpec {
    pub fn value_kind(&self) -> RvKind {
        match self {
            Self::Bernoulli { .. } => RvKind::Bool,
            Self::Categorical { .. } => RvKind::Symbol,
            Self::DiscreteUniform { .. }
            | Self::Binomial { .. }
            | Self::Geometric { .. }
            | Self::Poisson { .. } => RvKind::Int,
            Self::Uniform { .. }
            | Self::Normal { .. }
            | Self::Exponential { .. }
            | Self::Beta { .. } => RvKind::Float,
            Self::Conditional { default, .. } => default.value_kind(),
            Self::Dynamic { value_kind, .. } => *value_kind,
        }
    }

    pub fn collect_dependencies(&self, out: &mut Vec<VarId>) {
        match self {
            Self::Conditional {
                given,
                branches,
                default,
            } => {
                out.push(given.clone());
                for (_, dist) in branches {
                    dist.collect_dependencies(out);
                }
                default.collect_dependencies(out);
            }
            Self::Dynamic { depends_on, .. } => {
                out.extend(depends_on.iter().cloned());
            }
            _ => {}
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Bernoulli { p } => p.validate(),
            Self::Categorical { outcomes } => {
                if outcomes.is_empty() {
                    return Err("categorical distribution requires at least one outcome".into());
                }
                let mut total = 0.0f64;
                let mut seen = std::collections::BTreeSet::new();
                for (name, w) in outcomes {
                    if name.is_empty() {
                        return Err("categorical outcome label cannot be empty".into());
                    }
                    if !seen.insert(name.as_str()) {
                        return Err(format!("duplicate categorical outcome '{}'", name));
                    }
                    w.validate()?;
                    total += w.to_f64();
                }
                if total <= 0.0 || !total.is_finite() {
                    return Err("categorical outcome weights must sum to > 0".into());
                }
                Ok(())
            }
            Self::DiscreteUniform { low, high } => {
                if low > high {
                    Err(format!(
                        "discrete_uniform requires low ({}) <= high ({})",
                        low, high
                    ))
                } else {
                    Ok(())
                }
            }
            Self::Binomial { n: _, p } => p.validate(),
            Self::Geometric { p } => {
                p.validate()?;
                if p.to_f64() <= 0.0 {
                    Err("geometric distribution requires p > 0".into())
                } else {
                    Ok(())
                }
            }
            Self::Poisson { lambda } => {
                if !lambda.is_finite() || *lambda <= 0.0 {
                    Err(format!(
                        "poisson requires finite lambda > 0, got {}",
                        lambda
                    ))
                } else {
                    Ok(())
                }
            }
            Self::Uniform { min, max } => {
                if !min.is_finite() || !max.is_finite() || min >= max {
                    Err(format!(
                        "uniform requires finite min ({}) < max ({})",
                        min, max
                    ))
                } else {
                    Ok(())
                }
            }
            Self::Normal { mean, stddev } => {
                if !mean.is_finite() || !stddev.is_finite() || *stddev <= 0.0 {
                    Err(format!(
                        "normal requires finite mean and stddev > 0, got ({}, {})",
                        mean, stddev
                    ))
                } else {
                    Ok(())
                }
            }
            Self::Exponential { rate } => {
                if !rate.is_finite() || *rate <= 0.0 {
                    Err(format!(
                        "exponential requires finite rate > 0, got {}",
                        rate
                    ))
                } else {
                    Ok(())
                }
            }
            Self::Beta { alpha, beta } => {
                if !alpha.is_finite() || !beta.is_finite() || *alpha <= 0.0 || *beta <= 0.0 {
                    Err(format!(
                        "beta requires finite alpha > 0 and beta > 0, got ({}, {})",
                        alpha, beta
                    ))
                } else {
                    Ok(())
                }
            }
            Self::Conditional {
                given,
                branches,
                default,
            } => {
                if given.is_empty() {
                    return Err("conditional distribution requires non-empty `given` var".into());
                }
                default.validate()?;
                let expected_kind = default.value_kind();
                for (_, dist) in branches {
                    dist.validate()?;
                    if dist.value_kind() != expected_kind {
                        return Err(format!(
                            "conditional branch value kind {:?} mismatches default {:?}",
                            dist.value_kind(),
                            expected_kind
                        ));
                    }
                }
                Ok(())
            }
            Self::Dynamic { evaluator, .. } => {
                if evaluator.is_empty() {
                    Err("dynamic distribution requires non-empty evaluator name".into())
                } else {
                    Ok(())
                }
            }
        }
    }

    pub fn summary(&self) -> String {
        match self {
            Self::Bernoulli { p } => format!("Bernoulli({})", p.to_f64()),
            Self::Categorical { outcomes } => format!("Categorical({} outcomes)", outcomes.len()),
            Self::DiscreteUniform { low, high } => format!("DiscreteUniform({}..={})", low, high),
            Self::Binomial { n, p } => format!("Binomial(n={}, p={})", n, p.to_f64()),
            Self::Geometric { p } => format!("Geometric(p={})", p.to_f64()),
            Self::Poisson { lambda } => format!("Poisson(lambda={})", lambda),
            Self::Uniform { min, max } => format!("Uniform({}, {})", min, max),
            Self::Normal { mean, stddev } => format!("Normal(mean={}, stddev={})", mean, stddev),
            Self::Exponential { rate } => format!("Exponential(rate={})", rate),
            Self::Beta { alpha, beta } => format!("Beta(alpha={}, beta={})", alpha, beta),
            Self::Conditional { given, .. } => format!("Conditional(given={})", given),
            Self::Dynamic { evaluator, .. } => format!("Dynamic({})", evaluator),
        }
    }

    /// Resolve a `Conditional` specification to a concrete distribution using realized parent RVs.
    pub fn resolve_conditional<'a>(
        &'a self,
        realizations: &BTreeMap<VarId, RvValue>,
    ) -> Result<&'a DistributionSpec, FsmError> {
        match self {
            Self::Conditional {
                given,
                branches,
                default,
            } => {
                let parent_val = realizations.get(given).ok_or_else(|| {
                    FsmError::Internal(format!(
                        "conditional distribution missing realized parent RV '{}'",
                        given
                    ))
                })?;
                for (matcher, dist) in branches {
                    if matcher.matches(parent_val) {
                        return dist.resolve_conditional(realizations);
                    }
                }
                default.resolve_conditional(realizations)
            }
            other => Ok(other),
        }
    }

    /// Sample one value (and optional point probability mass) from a concrete distribution.
    pub fn sample_concrete(
        &self,
        rng: &mut dyn RngCore,
    ) -> Result<(RvValue, Option<f64>), FsmError> {
        match self {
            Self::Bernoulli { p } => {
                let prob = p.to_f64();
                let u = next_unit_f64(rng);
                let hit = u < prob;
                let mass = if hit { prob } else { 1.0 - prob };
                Ok((RvValue::Bool(hit), Some(mass)))
            }
            Self::Categorical { outcomes } => {
                let total: f64 = outcomes.iter().map(|(_, w)| w.to_f64()).sum();
                if total <= 0.0 || !total.is_finite() {
                    return Err(FsmError::DistributionFailed {
                        evaluator: "categorical".into(),
                        message: "total weight must be > 0".into(),
                    });
                }
                let target = next_unit_f64(rng) * total;
                let mut acc = 0.0;
                for (label, w) in outcomes {
                    let wf = w.to_f64();
                    acc += wf;
                    if target < acc {
                        return Ok((RvValue::Symbol(label.clone()), Some(wf / total)));
                    }
                }
                let (last_label, last_w) = outcomes.last().unwrap();
                Ok((
                    RvValue::Symbol(last_label.clone()),
                    Some(last_w.to_f64() / total),
                ))
            }
            Self::DiscreteUniform { low, high } => {
                let span = (*high as i128 - *low as i128 + 1) as u128;
                let offset = (next_u64(rng) as u128 % span) as i128;
                let val = (*low as i128 + offset) as i64;
                Ok((RvValue::Int(val), Some(1.0 / (span as f64))))
            }
            Self::Binomial { n, p } => {
                let prob = p.to_f64();
                let mut successes = 0u32;
                for _ in 0..*n {
                    if next_unit_f64(rng) < prob {
                        successes += 1;
                    }
                }
                let mass = binomial_pmf(*n, successes, prob);
                Ok((RvValue::Int(successes as i64), Some(mass)))
            }
            Self::Geometric { p } => {
                // Number of trials until first success (1, 2, ...)
                let prob = p.to_f64();
                if prob >= 1.0 {
                    return Ok((RvValue::Int(1), Some(1.0)));
                }
                let u = next_open01_f64(rng);
                let k = (u.ln() / (1.0 - prob).ln()).floor() as i64 + 1;
                let k = k.max(1);
                let mass = (1.0 - prob).powi((k - 1).min(i32::MAX as i64) as i32) * prob;
                Ok((RvValue::Int(k), Some(mass)))
            }
            Self::Poisson { lambda } => {
                // Knuth algorithm for small lambda, PTRS/normal-approx fallback for large lambda
                let k = sample_poisson(*lambda, rng);
                let mass = poisson_pmf(*lambda, k);
                Ok((RvValue::Int(k as i64), Some(mass)))
            }
            Self::Uniform { min, max } => {
                let u = next_unit_f64(rng);
                let val = min + u * (max - min);
                Ok((RvValue::Float(val), None))
            }
            Self::Normal { mean, stddev } => {
                let z = sample_standard_normal(rng);
                Ok((RvValue::Float(mean + stddev * z), None))
            }
            Self::Exponential { rate } => {
                let u = next_open01_f64(rng);
                let val = -u.ln() / rate;
                Ok((RvValue::Float(val), None))
            }
            Self::Beta { alpha, beta } => {
                let x = sample_gamma(*alpha, rng);
                let y = sample_gamma(*beta, rng);
                let val = if x + y == 0.0 { 0.5 } else { x / (x + y) };
                Ok((RvValue::Float(val), None))
            }
            Self::Conditional { .. } | Self::Dynamic { .. } => Err(FsmError::Internal(
                "conditional/dynamic distribution must be resolved before concrete sampling".into(),
            )),
        }
    }

    /// Enumerate exact discrete PMF if finite and bounded within `max_support`.
    pub fn enumerate_pmf(&self, max_support: usize) -> Result<Vec<(RvValue, ExactProb)>, FsmError> {
        match self {
            Self::Bernoulli { p } => {
                let p_true = ExactProb::from_prob(*p);
                let p_false = ExactProb::from_prob(p.complement());
                let mut out = Vec::with_capacity(2);
                if p_true.to_f64() > 0.0 {
                    out.push((RvValue::Bool(true), p_true));
                }
                if p_false.to_f64() > 0.0 {
                    out.push((RvValue::Bool(false), p_false));
                }
                Ok(out)
            }
            Self::Categorical { outcomes } => {
                if outcomes.len() > max_support {
                    return Err(FsmError::InferenceBudgetExceeded(format!(
                        "categorical support {} exceeds limit {}",
                        outcomes.len(),
                        max_support
                    )));
                }
                let all_rational = outcomes.iter().all(|(_, w)| w.as_rational().is_some());
                if all_rational {
                    let mut sum = Some(Rational::ZERO);
                    for (_, w) in outcomes {
                        sum = sum.and_then(|acc| acc.checked_add(w.as_rational().unwrap()));
                    }
                    if let Some(total) = sum.filter(|r| !r.is_zero()) {
                        let mut out = Vec::with_capacity(outcomes.len());
                        let mut exact_ok = true;
                        for (name, w) in outcomes {
                            if w.is_zero() {
                                continue;
                            }
                            if let Some(prob) = w.as_rational().unwrap().checked_div(total) {
                                out.push((
                                    RvValue::Symbol(name.clone()),
                                    ExactProb::from_rational(prob),
                                ));
                            } else {
                                exact_ok = false;
                                break;
                            }
                        }
                        if exact_ok {
                            return Ok(out);
                        }
                    }
                }
                let total: f64 = outcomes.iter().map(|(_, w)| w.to_f64()).sum();
                let mut out = Vec::with_capacity(outcomes.len());
                for (name, w) in outcomes {
                    let wf = w.to_f64();
                    if wf > 0.0 {
                        out.push((
                            RvValue::Symbol(name.clone()),
                            ExactProb::Approx { value: wf / total },
                        ));
                    }
                }
                Ok(out)
            }
            Self::DiscreteUniform { low, high } => {
                let span = (*high as i128 - *low as i128 + 1) as usize;
                if span > max_support {
                    return Err(FsmError::InferenceBudgetExceeded(format!(
                        "discrete_uniform support {} exceeds limit {}",
                        span, max_support
                    )));
                }
                let prob = ExactProb::from_rational(Rational::reduced(1, span as u64));
                Ok((*low..=*high).map(|v| (RvValue::Int(v), prob)).collect())
            }
            Self::Binomial { n, p } => {
                let support = (*n as usize) + 1;
                if support > max_support {
                    return Err(FsmError::InferenceBudgetExceeded(format!(
                        "binomial support {} exceeds limit {}",
                        support, max_support
                    )));
                }
                let mut out = Vec::with_capacity(support);
                if let Some(pr) = p.as_rational() {
                    let qr = Rational::reduced(pr.den - pr.num, pr.den);
                    let mut exact_all = true;
                    for k in 0..=*n {
                        if let Some(c) = n_choose_k(*n, k) {
                            let term = Rational::new(c, 1)
                                .ok()
                                .and_then(|cr| cr.checked_mul(pr.checked_pow(k)?))
                                .and_then(|t| t.checked_mul(qr.checked_pow(*n - k)?));
                            if let Some(prob) = term {
                                if !prob.is_zero() {
                                    out.push((
                                        RvValue::Int(k as i64),
                                        ExactProb::from_rational(prob),
                                    ));
                                }
                            } else {
                                exact_all = false;
                                break;
                            }
                        } else {
                            exact_all = false;
                            break;
                        }
                    }
                    if exact_all {
                        return Ok(out);
                    }
                    out.clear();
                }
                let pf = p.to_f64();
                for k in 0..=*n {
                    let mass = binomial_pmf(*n, k, pf);
                    if mass > 0.0 {
                        out.push((RvValue::Int(k as i64), ExactProb::Approx { value: mass }));
                    }
                }
                Ok(out)
            }
            _ => Err(FsmError::InferenceUnsupported(format!(
                "distribution {} is continuous or unbounded; use simulate() instead",
                self.summary()
            ))),
        }
    }
}

/// Fluent helper namespace for constructing `DistributionSpec`.
pub struct Distribution;

impl Distribution {
    pub fn bernoulli(p: impl Into<Prob>) -> DistributionSpec {
        DistributionSpec::Bernoulli { p: p.into() }
    }

    pub fn bernoulli_rational(num: u64, den: u64) -> DistributionSpec {
        DistributionSpec::Bernoulli {
            p: Prob::rational(num, den),
        }
    }

    pub fn categorical<I, K, W>(outcomes: I) -> DistributionSpec
    where
        I: IntoIterator<Item = (K, W)>,
        K: Into<String>,
        W: Into<Weight>,
    {
        DistributionSpec::Categorical {
            outcomes: outcomes
                .into_iter()
                .map(|(k, w)| (k.into(), w.into()))
                .collect(),
        }
    }

    pub fn categorical_rational<I, K>(outcomes: I) -> DistributionSpec
    where
        I: IntoIterator<Item = (K, (u64, u64))>,
        K: Into<String>,
    {
        DistributionSpec::Categorical {
            outcomes: outcomes
                .into_iter()
                .map(|(k, (n, d))| (k.into(), Weight::rational(n, d)))
                .collect(),
        }
    }

    pub fn discrete_uniform(low: i64, high: i64) -> DistributionSpec {
        DistributionSpec::DiscreteUniform { low, high }
    }

    pub fn binomial(n: u32, p: impl Into<Prob>) -> DistributionSpec {
        DistributionSpec::Binomial { n, p: p.into() }
    }

    pub fn geometric(p: impl Into<Prob>) -> DistributionSpec {
        DistributionSpec::Geometric { p: p.into() }
    }

    pub fn poisson(lambda: f64) -> DistributionSpec {
        DistributionSpec::Poisson { lambda }
    }

    pub fn uniform(min: f64, max: f64) -> DistributionSpec {
        DistributionSpec::Uniform { min, max }
    }

    pub fn normal(mean: f64, stddev: f64) -> DistributionSpec {
        DistributionSpec::Normal { mean, stddev }
    }

    pub fn exponential(rate: f64) -> DistributionSpec {
        DistributionSpec::Exponential { rate }
    }

    pub fn beta(alpha: f64, beta: f64) -> DistributionSpec {
        DistributionSpec::Beta { alpha, beta }
    }

    pub fn conditional(given: impl Into<VarId>) -> ConditionalDistBuilder {
        ConditionalDistBuilder {
            given: given.into(),
            branches: Vec::new(),
        }
    }

    pub fn dynamic(
        evaluator: impl Into<String>,
        value_kind: RvKind,
        depends_on: impl IntoIterator<Item = impl Into<VarId>>,
    ) -> DistributionSpec {
        DistributionSpec::Dynamic {
            evaluator: evaluator.into(),
            value_kind,
            depends_on: depends_on.into_iter().map(Into::into).collect(),
        }
    }
}

/// Fluent builder for `DistributionSpec::Conditional`.
pub struct ConditionalDistBuilder {
    given: VarId,
    branches: Vec<(RvBranchMatcher, DistributionSpec)>,
}

impl ConditionalDistBuilder {
    pub fn when_eq(mut self, value: impl Into<RvValue>, dist: DistributionSpec) -> Self {
        self.branches.push((
            RvBranchMatcher::Eq {
                value: value.into(),
            },
            dist,
        ));
        self
    }

    pub fn when_in<I, V>(mut self, values: I, dist: DistributionSpec) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<RvValue>,
    {
        self.branches.push((
            RvBranchMatcher::In {
                values: values.into_iter().map(Into::into).collect(),
            },
            dist,
        ));
        self
    }

    pub fn when_cmp(
        mut self,
        cmp: CmpOp,
        threshold: impl Into<RvNumber>,
        dist: DistributionSpec,
    ) -> Self {
        self.branches.push((
            RvBranchMatcher::Cmp {
                cmp,
                threshold: threshold.into(),
            },
            dist,
        ));
        self
    }

    pub fn otherwise(self, default: DistributionSpec) -> DistributionSpec {
        DistributionSpec::Conditional {
            given: self.given,
            branches: self.branches,
            default: Box::new(default),
        }
    }
}

// --- Pure deterministic math sampling helpers ---

#[inline]
pub(crate) fn next_u64(rng: &mut dyn RngCore) -> u64 {
    rng.next_u64()
}

/// Uniform float in `[0.0, 1.0)`.
#[inline]
pub(crate) fn next_unit_f64(rng: &mut dyn RngCore) -> f64 {
    let bits = rng.next_u64() >> 11;
    (bits as f64) * (1.0 / ((1u64 << 53) as f64))
}

/// Uniform float in `(0.0, 1.0]` avoiding `ln(0)`.
#[inline]
fn next_open01_f64(rng: &mut dyn RngCore) -> f64 {
    let u = next_unit_f64(rng);
    if u <= f64::MIN_POSITIVE {
        f64::MIN_POSITIVE
    } else {
        u
    }
}

fn sample_standard_normal(rng: &mut dyn RngCore) -> f64 {
    // Box-Muller transform
    let u1 = next_open01_f64(rng);
    let u2 = next_unit_f64(rng);
    (-2.0 * u1.ln()).sqrt() * (2.0 * PI * u2).cos()
}

/// Marsaglia-Tsang method for Gamma(shape, scale = 1).
fn sample_gamma(shape: f64, rng: &mut dyn RngCore) -> f64 {
    if shape < 1.0 {
        let u = next_open01_f64(rng);
        return sample_gamma(shape + 1.0, rng) * u.powf(1.0 / shape);
    }
    let d = shape - 1.0 / 3.0;
    let c = 1.0 / (9.0 * d).sqrt();
    loop {
        let x = sample_standard_normal(rng);
        let v_root = 1.0 + c * x;
        if v_root <= 0.0 {
            continue;
        }
        let v = v_root * v_root * v_root;
        let u = next_open01_f64(rng);
        let x2 = x * x;
        if u < 1.0 - 0.0331 * (x2 * x2) {
            return d * v;
        }
        if u.ln() < 0.5 * x2 + d * (1.0 - v + v.ln()) {
            return d * v;
        }
    }
}

fn sample_poisson(lambda: f64, rng: &mut dyn RngCore) -> u64 {
    if lambda < 30.0 {
        let l = (-lambda).exp();
        let mut k = 0u64;
        let mut p = 1.0f64;
        loop {
            k += 1;
            p *= next_unit_f64(rng);
            if p <= l {
                return k - 1;
            }
        }
    } else {
        // Step-wise sum of exponentials fallback or rejection
        let mut remaining = lambda;
        let mut total = 0u64;
        while remaining > 20.0 {
            total += sample_poisson(20.0, rng);
            remaining -= 20.0;
        }
        total + sample_poisson(remaining, rng)
    }
}

fn n_choose_k(n: u32, k: u32) -> Option<u64> {
    if k > n {
        return Some(0);
    }
    let k = k.min(n - k) as u128;
    let mut res = 1u128;
    for i in 1..=k {
        res = res.checked_mul(n as u128 - k + i)?;
        res /= i;
    }
    u64::try_from(res).ok()
}

fn binomial_pmf(n: u32, k: u32, p: f64) -> f64 {
    if k > n {
        return 0.0;
    }
    if p <= 0.0 {
        return if k == 0 { 1.0 } else { 0.0 };
    }
    if p >= 1.0 {
        return if k == n { 1.0 } else { 0.0 };
    }
    let ln_c = ln_gamma((n + 1) as f64) - ln_gamma((k + 1) as f64) - ln_gamma((n - k + 1) as f64);
    (ln_c + (k as f64) * p.ln() + ((n - k) as f64) * (1.0 - p).ln()).exp()
}

fn poisson_pmf(lambda: f64, k: u64) -> f64 {
    ((k as f64) * lambda.ln() - lambda - ln_gamma((k + 1) as f64)).exp()
}

/// Lanczos approximation for `ln(Gamma(z))`.
fn ln_gamma(z: f64) -> f64 {
    const COEFFS: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.5203681218851,
        -1259.1392167224028,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507343278686905,
        -0.13857109526572012,
        9.984_369_578_019_572e-6,
        1.5056327351493116e-7,
    ];
    let z = z - 1.0;
    let mut x = COEFFS[0];
    for (i, &c) in COEFFS.iter().enumerate().skip(1) {
        x += c / (z + i as f64);
    }
    let t = z + 7.5;
    0.5 * (2.0 * PI).ln() + (z + 0.5) * t.ln() - t + x.ln()
}
