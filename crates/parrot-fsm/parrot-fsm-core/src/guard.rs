use crate::distribution::CmpOp;
use crate::types::{RvKind, RvNumber, RvValue, VarId};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Unified guard expression AST combining deterministic predicates, random variable predicates,
/// and logical/quorum combinators (`And`, `Or`, `Not`, `Xor`, `Implies`, `AtLeast`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum GuardExpr {
    // --- Deterministic predicates ---
    Always,
    Never,
    CtxExists {
        key: String,
    },
    CtxEq {
        key: String,
        value: Value,
    },
    CtxCmp {
        key: String,
        cmp: CmpOp,
        value: Value,
    },
    CtxIn {
        key: String,
        values: Vec<Value>,
    },
    PayloadEq {
        key: String,
        value: Value,
    },
    PayloadCmp {
        key: String,
        cmp: CmpOp,
        value: Value,
    },
    Custom {
        name: String,
        #[serde(default)]
        params: BTreeMap<String, Value>,
    },

    // --- Random-variable predicates ---
    RvBool {
        var: VarId,
    },
    RvEq {
        var: VarId,
        value: RvValue,
    },
    RvIn {
        var: VarId,
        values: Vec<RvValue>,
    },
    RvCmp {
        var: VarId,
        cmp: CmpOp,
        threshold: RvNumber,
    },
    RvBetween {
        var: VarId,
        low: RvNumber,
        high: RvNumber,
        #[serde(default = "default_true")]
        inclusive_low: bool,
        #[serde(default = "default_true")]
        inclusive_high: bool,
    },
    RvCmpCtx {
        var: VarId,
        cmp: CmpOp,
        ctx_key: String,
    },
    RvCmpRv {
        left: VarId,
        cmp: CmpOp,
        right: VarId,
    },

    // --- Logical / quorum combinators ---
    And {
        exprs: Vec<GuardExpr>,
    },
    Or {
        exprs: Vec<GuardExpr>,
    },
    Not {
        expr: Box<GuardExpr>,
    },
    Xor {
        left: Box<GuardExpr>,
        right: Box<GuardExpr>,
    },
    Implies {
        premise: Box<GuardExpr>,
        conclusion: Box<GuardExpr>,
    },
    AtLeast {
        k: usize,
        exprs: Vec<GuardExpr>,
    },
}

fn default_true() -> bool {
    true
}

impl GuardExpr {
    pub fn and(self, other: GuardExpr) -> GuardExpr {
        match self {
            GuardExpr::And { mut exprs } => {
                exprs.push(other);
                GuardExpr::And { exprs }
            }
            lhs => GuardExpr::And {
                exprs: vec![lhs, other],
            },
        }
    }

    pub fn or(self, other: GuardExpr) -> GuardExpr {
        match self {
            GuardExpr::Or { mut exprs } => {
                exprs.push(other);
                GuardExpr::Or { exprs }
            }
            lhs => GuardExpr::Or {
                exprs: vec![lhs, other],
            },
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> GuardExpr {
        GuardExpr::Not {
            expr: Box::new(self),
        }
    }

    pub fn xor(self, other: GuardExpr) -> GuardExpr {
        GuardExpr::Xor {
            left: Box::new(self),
            right: Box::new(other),
        }
    }

    pub fn implies(self, conclusion: GuardExpr) -> GuardExpr {
        GuardExpr::Implies {
            premise: Box::new(self),
            conclusion: Box::new(conclusion),
        }
    }

    pub fn is_always(&self) -> bool {
        matches!(self, Self::Always)
    }

    pub fn references_any_rv(&self) -> bool {
        let mut vars = BTreeSet::new();
        self.collect_vars(&mut vars);
        !vars.is_empty()
    }

    pub fn collect_vars(&self, out: &mut BTreeSet<VarId>) {
        match self {
            Self::RvBool { var }
            | Self::RvEq { var, .. }
            | Self::RvIn { var, .. }
            | Self::RvCmp { var, .. }
            | Self::RvBetween { var, .. }
            | Self::RvCmpCtx { var, .. } => {
                out.insert(var.clone());
            }
            Self::RvCmpRv { left, right, .. } => {
                out.insert(left.clone());
                out.insert(right.clone());
            }
            Self::And { exprs } | Self::Or { exprs } | Self::AtLeast { exprs, .. } => {
                for e in exprs {
                    e.collect_vars(out);
                }
            }
            Self::Not { expr } => expr.collect_vars(out),
            Self::Xor { left, right } => {
                left.collect_vars(out);
                right.collect_vars(out);
            }
            Self::Implies {
                premise,
                conclusion,
            } => {
                premise.collect_vars(out);
                conclusion.collect_vars(out);
            }
            _ => {}
        }
    }

    pub fn collect_custom_evaluators(&self, out: &mut BTreeSet<String>) {
        match self {
            Self::Custom { name, .. } => {
                out.insert(name.clone());
            }
            Self::And { exprs } | Self::Or { exprs } | Self::AtLeast { exprs, .. } => {
                for e in exprs {
                    e.collect_custom_evaluators(out);
                }
            }
            Self::Not { expr } => expr.collect_custom_evaluators(out),
            Self::Xor { left, right } => {
                left.collect_custom_evaluators(out);
                right.collect_custom_evaluators(out);
            }
            Self::Implies {
                premise,
                conclusion,
            } => {
                premise.collect_custom_evaluators(out);
                conclusion.collect_custom_evaluators(out);
            }
            _ => {}
        }
    }

    pub fn depth(&self) -> usize {
        match self {
            Self::And { exprs } | Self::Or { exprs } | Self::AtLeast { exprs, .. } => {
                1 + exprs.iter().map(Self::depth).max().unwrap_or(0)
            }
            Self::Not { expr } => 1 + expr.depth(),
            Self::Xor { left, right } => 1 + left.depth().max(right.depth()),
            Self::Implies {
                premise,
                conclusion,
            } => 1 + premise.depth().max(conclusion.depth()),
            _ => 1,
        }
    }

    /// Static type and structural validation against declared random variable kinds.
    pub fn validate(&self, rv_kinds: &BTreeMap<VarId, RvKind>) -> Result<(), String> {
        match self {
            Self::RvBool { var } => match rv_kinds.get(var) {
                Some(RvKind::Bool) => Ok(()),
                Some(other) => Err(format!(
                    "RvBool requires Bool RV '{}', found {:?}",
                    var, other
                )),
                None => Err(format!("undeclared random variable '{}'", var)),
            },
            Self::RvEq { var, value } => match rv_kinds.get(var) {
                Some(kind) => check_kind_compatible(var, *kind, value.kind()),
                None => Err(format!("undeclared random variable '{}'", var)),
            },
            Self::RvIn { var, values } => match rv_kinds.get(var) {
                Some(kind) => {
                    for v in values {
                        check_kind_compatible(var, *kind, v.kind())?;
                    }
                    Ok(())
                }
                None => Err(format!("undeclared random variable '{}'", var)),
            },
            Self::RvCmp { var, .. } | Self::RvBetween { var, .. } | Self::RvCmpCtx { var, .. } => {
                match rv_kinds.get(var) {
                    Some(RvKind::Int | RvKind::Float) => Ok(()),
                    Some(other) => Err(format!(
                        "numeric comparison requires Int/Float RV '{}', found {:?}",
                        var, other
                    )),
                    None => Err(format!("undeclared random variable '{}'", var)),
                }
            }
            Self::RvCmpRv { left, right, .. } => {
                for var in [left, right] {
                    match rv_kinds.get(var) {
                        Some(RvKind::Int | RvKind::Float) => {}
                        Some(other) => {
                            return Err(format!(
                                "RvCmpRv requires Int/Float RV '{}', found {:?}",
                                var, other
                            ));
                        }
                        None => return Err(format!("undeclared random variable '{}'", var)),
                    }
                }
                Ok(())
            }
            Self::And { exprs } | Self::Or { exprs } => {
                for e in exprs {
                    e.validate(rv_kinds)?;
                }
                Ok(())
            }
            Self::Not { expr } => expr.validate(rv_kinds),
            Self::Xor { left, right } => {
                left.validate(rv_kinds)?;
                right.validate(rv_kinds)
            }
            Self::Implies {
                premise,
                conclusion,
            } => {
                premise.validate(rv_kinds)?;
                conclusion.validate(rv_kinds)
            }
            Self::AtLeast { k, exprs } => {
                if *k == 0 || *k > exprs.len() {
                    return Err(format!(
                        "AtLeast requires 1 <= k <= exprs.len(), got k={}, len={}",
                        k,
                        exprs.len()
                    ));
                }
                for e in exprs {
                    e.validate(rv_kinds)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

fn check_kind_compatible(var: &str, declared: RvKind, literal: RvKind) -> Result<(), String> {
    let ok = match (declared, literal) {
        (a, b) if a == b => true,
        (RvKind::Int, RvKind::Float) | (RvKind::Float, RvKind::Int) => true,
        _ => false,
    };
    if ok {
        Ok(())
    } else {
        Err(format!(
            "random variable '{}' has kind {:?}, incompatible with {:?}",
            var, declared, literal
        ))
    }
}

/// Fluent helper namespace for ergonomic guard construction.
pub struct Guard;

impl Guard {
    pub fn always() -> GuardExpr {
        GuardExpr::Always
    }

    pub fn never() -> GuardExpr {
        GuardExpr::Never
    }

    pub fn ctx_exists(key: impl Into<String>) -> GuardExpr {
        GuardExpr::CtxExists { key: key.into() }
    }

    pub fn ctx_eq(key: impl Into<String>, value: impl Into<Value>) -> GuardExpr {
        GuardExpr::CtxEq {
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn ctx_gt(key: impl Into<String>, value: impl Into<Value>) -> GuardExpr {
        GuardExpr::CtxCmp {
            key: key.into(),
            cmp: CmpOp::Gt,
            value: value.into(),
        }
    }

    pub fn ctx_ge(key: impl Into<String>, value: impl Into<Value>) -> GuardExpr {
        GuardExpr::CtxCmp {
            key: key.into(),
            cmp: CmpOp::Ge,
            value: value.into(),
        }
    }

    pub fn ctx_lt(key: impl Into<String>, value: impl Into<Value>) -> GuardExpr {
        GuardExpr::CtxCmp {
            key: key.into(),
            cmp: CmpOp::Lt,
            value: value.into(),
        }
    }

    pub fn ctx_le(key: impl Into<String>, value: impl Into<Value>) -> GuardExpr {
        GuardExpr::CtxCmp {
            key: key.into(),
            cmp: CmpOp::Le,
            value: value.into(),
        }
    }

    pub fn ctx_in<I, V>(key: impl Into<String>, values: I) -> GuardExpr
    where
        I: IntoIterator<Item = V>,
        V: Into<Value>,
    {
        GuardExpr::CtxIn {
            key: key.into(),
            values: values.into_iter().map(Into::into).collect(),
        }
    }

    pub fn payload_eq(key: impl Into<String>, value: impl Into<Value>) -> GuardExpr {
        GuardExpr::PayloadEq {
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn payload_cmp(key: impl Into<String>, cmp: CmpOp, value: impl Into<Value>) -> GuardExpr {
        GuardExpr::PayloadCmp {
            key: key.into(),
            cmp,
            value: value.into(),
        }
    }

    pub fn custom(name: impl Into<String>) -> GuardExpr {
        GuardExpr::Custom {
            name: name.into(),
            params: BTreeMap::new(),
        }
    }

    pub fn custom_with_params(
        name: impl Into<String>,
        params: BTreeMap<String, Value>,
    ) -> GuardExpr {
        GuardExpr::Custom {
            name: name.into(),
            params,
        }
    }

    pub fn rv_bool(var: impl Into<VarId>) -> GuardExpr {
        GuardExpr::RvBool { var: var.into() }
    }

    pub fn rv_eq(var: impl Into<VarId>, value: impl Into<RvValue>) -> GuardExpr {
        GuardExpr::RvEq {
            var: var.into(),
            value: value.into(),
        }
    }

    pub fn rv_in<I, V>(var: impl Into<VarId>, values: I) -> GuardExpr
    where
        I: IntoIterator<Item = V>,
        V: Into<RvValue>,
    {
        GuardExpr::RvIn {
            var: var.into(),
            values: values.into_iter().map(Into::into).collect(),
        }
    }

    pub fn rv_gt(var: impl Into<VarId>, threshold: impl Into<RvNumber>) -> GuardExpr {
        GuardExpr::RvCmp {
            var: var.into(),
            cmp: CmpOp::Gt,
            threshold: threshold.into(),
        }
    }

    pub fn rv_ge(var: impl Into<VarId>, threshold: impl Into<RvNumber>) -> GuardExpr {
        GuardExpr::RvCmp {
            var: var.into(),
            cmp: CmpOp::Ge,
            threshold: threshold.into(),
        }
    }

    pub fn rv_lt(var: impl Into<VarId>, threshold: impl Into<RvNumber>) -> GuardExpr {
        GuardExpr::RvCmp {
            var: var.into(),
            cmp: CmpOp::Lt,
            threshold: threshold.into(),
        }
    }

    pub fn rv_le(var: impl Into<VarId>, threshold: impl Into<RvNumber>) -> GuardExpr {
        GuardExpr::RvCmp {
            var: var.into(),
            cmp: CmpOp::Le,
            threshold: threshold.into(),
        }
    }

    pub fn rv_between(
        var: impl Into<VarId>,
        low: impl Into<RvNumber>,
        high: impl Into<RvNumber>,
    ) -> GuardExpr {
        GuardExpr::RvBetween {
            var: var.into(),
            low: low.into(),
            high: high.into(),
            inclusive_low: true,
            inclusive_high: true,
        }
    }

    pub fn rv_gt_ctx(var: impl Into<VarId>, ctx_key: impl Into<String>) -> GuardExpr {
        GuardExpr::RvCmpCtx {
            var: var.into(),
            cmp: CmpOp::Gt,
            ctx_key: ctx_key.into(),
        }
    }

    pub fn rv_ge_ctx(var: impl Into<VarId>, ctx_key: impl Into<String>) -> GuardExpr {
        GuardExpr::RvCmpCtx {
            var: var.into(),
            cmp: CmpOp::Ge,
            ctx_key: ctx_key.into(),
        }
    }

    pub fn rv_lt_ctx(var: impl Into<VarId>, ctx_key: impl Into<String>) -> GuardExpr {
        GuardExpr::RvCmpCtx {
            var: var.into(),
            cmp: CmpOp::Lt,
            ctx_key: ctx_key.into(),
        }
    }

    pub fn rv_le_ctx(var: impl Into<VarId>, ctx_key: impl Into<String>) -> GuardExpr {
        GuardExpr::RvCmpCtx {
            var: var.into(),
            cmp: CmpOp::Le,
            ctx_key: ctx_key.into(),
        }
    }

    pub fn rv_cmp_rv(left: impl Into<VarId>, cmp: CmpOp, right: impl Into<VarId>) -> GuardExpr {
        GuardExpr::RvCmpRv {
            left: left.into(),
            cmp,
            right: right.into(),
        }
    }

    pub fn and_all<I>(exprs: I) -> GuardExpr
    where
        I: IntoIterator<Item = GuardExpr>,
    {
        GuardExpr::And {
            exprs: exprs.into_iter().collect(),
        }
    }

    pub fn or_all<I>(exprs: I) -> GuardExpr
    where
        I: IntoIterator<Item = GuardExpr>,
    {
        GuardExpr::Or {
            exprs: exprs.into_iter().collect(),
        }
    }

    pub fn at_least<I>(k: usize, exprs: I) -> GuardExpr
    where
        I: IntoIterator<Item = GuardExpr>,
    {
        GuardExpr::AtLeast {
            k,
            exprs: exprs.into_iter().collect(),
        }
    }
}
