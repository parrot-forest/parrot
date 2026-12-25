use crate::codec::{
    datum_to_f64, datum_to_i64, datum_to_json, datum_to_prob, datum_to_rv_number,
    datum_to_rv_value, datum_to_symbol_or_string, datum_to_weight,
};
use parrot_fsm_core::prelude::*;
use parrot_scheme::{
    Datum, EngineSecurityPolicy, Limits, VmTemplate, VmTemplateConfig, parse_portable_sexpr,
};
use parrot_scheme_rust::Vm;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

static L1_DSL_TEMPLATE: OnceLock<Arc<VmTemplate>> = OnceLock::new();

fn l1_pure_template_vm() -> Result<Arc<VmTemplate>, parrot_scheme_rust::Error> {
    if let Some(t) = L1_DSL_TEMPLATE.get() {
        return Ok(t.clone());
    }
    let cfg = VmTemplateConfig::with_policy(EngineSecurityPolicy::restricted_pure());
    let tpl = Arc::new(VmTemplate::try_new(cfg)?);
    let _ = L1_DSL_TEMPLATE.set(tpl.clone());
    Ok(L1_DSL_TEMPLATE.get().cloned().unwrap_or(tpl))
}

fn eval_l1_datum_once(source: &str) -> Result<Datum, parrot_scheme_rust::Error> {
    let tpl = l1_pure_template_vm()?;
    let limits = Limits {
        instructions: 200_000,
        heap_bytes: 8 << 20,
        heap_objects: 40_000,
        source_bytes: 256 << 10,
        ..Default::default()
    };
    let mut vm = Vm::from_template(&tpl, limits)?;
    let eval = vm.eval(source)?;
    let last = eval.objects.last().ok_or_else(|| {
        parrot_scheme_rust::Error::new(
            parrot_scheme_rust::ErrorKind::Assertion,
            "L1 DSL must evaluate to a (fsm-definition ...) datum",
        )
    })?;
    vm.export_value(last)
}

fn eval_l1_datum_isolated(source: &str) -> Result<Datum, FsmError> {
    match eval_l1_datum_once(source) {
        Ok(d) => Ok(d),
        Err(e) if e.kind == parrot_scheme_rust::ErrorKind::State => {
            // Outer Scheme VM is active on this thread (e.g. `(fsm-load-file "foo.ss")` called
            // synchronously from Scheme): run the isolated L1 VM on a clean worker thread.
            std::thread::scope(|s| {
                s.spawn(|| eval_l1_datum_once(source))
                    .join()
                    .map_err(|_| FsmError::Internal("L1 DSL worker thread panicked".into()))?
                    .map_err(|err| {
                        FsmError::InvalidArgument(format!("L1 DSL eval failed: {:?}", err))
                    })
            })
        }
        Err(e) => Err(FsmError::InvalidArgument(format!(
            "L1 DSL eval failed: {:?}",
            e
        ))),
    }
}

/// Loader compiling L0 `.sexp` (zero eval) or L1 `.ss` (pure sandboxed DSL) into
/// a strongly validated `StateMachineDefinition<String>`.
pub struct SchemeFsmLoader;

impl SchemeFsmLoader {
    /// L0 DATA_ONLY loader: zero VM evaluation, exact rational & multi-RV support.
    pub fn load_l0_sexp(source: &str) -> Result<StateMachineDefinition<String>, FsmError> {
        let datum = parse_portable_sexpr(source)
            .map_err(|e| FsmError::InvalidArgument(format!("L0 sexp parse failed: {}", e)))?;
        parse_machine_datum(&datum)
    }

    /// L1 restricted_pure sandbox loader: supports `let`/`define`/helper lambdas to construct
    /// a `(fsm-definition ...)` datum with zero I/O, zero filesystem, and anti-macro-smuggling.
    pub fn load_l1_scheme(source: &str) -> Result<StateMachineDefinition<String>, FsmError> {
        let datum = eval_l1_datum_isolated(source)?;
        parse_machine_datum(&datum)
    }

    /// Parse a `(fsm-definition ...)` datum already resident in memory (used by `(fsm-define ...)`).
    pub fn parse_datum(datum: &Datum) -> Result<StateMachineDefinition<String>, FsmError> {
        parse_machine_datum(datum)
    }
}

pub fn parse_machine_datum(datum: &Datum) -> Result<StateMachineDefinition<String>, FsmError> {
    let items = as_proper_list(datum, "fsm-definition")?;
    if items.is_empty() || !is_sym(&items[0], "fsm-definition") {
        return Err(FsmError::InvalidArgument(
            "expected top-level form (fsm-definition ...)".into(),
        ));
    }

    let mut machine_id: Option<String> = None;
    let mut name: Option<String> = None;
    let mut description: Option<String> = None;
    let mut initial_state: Option<String> = None;
    let mut states: Vec<StateDefinition<String>> = Vec::new();
    let mut random_vars: Vec<RandomVarSpec> = Vec::new();
    let mut transitions: Vec<TransitionDefinition<String>> = Vec::new();
    let mut stochastic_groups: Vec<StochasticBranchGroup<String>> = Vec::new();
    let mut auto_t_seq = 0usize;
    let mut auto_g_seq = 0usize;

    for clause in &items[1..] {
        let parts = as_proper_list(clause, "fsm-definition clause")?;
        if parts.is_empty() {
            continue;
        }
        let head = datum_to_symbol_or_string(&parts[0])?;
        match head.as_str() {
            "id" => {
                require_len(parts, 2, "id")?;
                machine_id = Some(datum_to_symbol_or_string(&parts[1])?);
            }
            "name" => {
                require_len(parts, 2, "name")?;
                name = Some(datum_to_symbol_or_string(&parts[1])?);
            }
            "description" => {
                require_len(parts, 2, "description")?;
                description = Some(datum_to_symbol_or_string(&parts[1])?);
            }
            "initial" | "initial-state" => {
                require_len(parts, 2, "initial")?;
                initial_state = Some(datum_to_symbol_or_string(&parts[1])?);
            }
            "states" => {
                for st_d in &parts[1..] {
                    states.push(parse_state_datum(st_d)?);
                }
            }
            "random-vars" => {
                for rv_d in &parts[1..] {
                    random_vars.push(parse_rv_datum(rv_d)?);
                }
            }
            "transitions" => {
                for tr_d in &parts[1..] {
                    let t_parts = as_proper_list(tr_d, "transition entry")?;
                    if t_parts.is_empty() {
                        continue;
                    }
                    let kind = datum_to_symbol_or_string(&t_parts[0])?;
                    match kind.as_str() {
                        "transition" => {
                            auto_t_seq += 1;
                            transitions.push(parse_transition_datum(t_parts, auto_t_seq)?);
                        }
                        "probabilistic-transition" | "stochastic-transition" => {
                            auto_g_seq += 1;
                            stochastic_groups
                                .push(parse_stochastic_group_datum(t_parts, auto_g_seq)?);
                        }
                        other => {
                            return Err(FsmError::InvalidArgument(format!(
                                "unknown transition form '{}'",
                                other
                            )));
                        }
                    }
                }
            }
            other => {
                return Err(FsmError::InvalidArgument(format!(
                    "unknown fsm-definition clause '{}'",
                    other
                )));
            }
        }
    }

    let machine_id = machine_id.ok_or_else(|| {
        FsmError::InvalidArgument("(id ...) is required in fsm-definition".into())
    })?;
    let initial_state = initial_state
        .or_else(|| states.first().map(|s| s.state.clone()))
        .ok_or_else(|| {
            FsmError::InvalidArgument("(initial ...) is required in fsm-definition".into())
        })?;

    Ok(StateMachineDefinition {
        machine_id,
        name,
        description,
        initial_state,
        states,
        random_vars,
        transitions,
        stochastic_groups,
    })
}

fn parse_state_datum(datum: &Datum) -> Result<StateDefinition<String>, FsmError> {
    let parts = as_proper_list(datum, "state")?;
    if parts.len() < 2 || !is_sym(&parts[0], "state") {
        return Err(FsmError::InvalidArgument(
            "expected (state <name> ...)".into(),
        ));
    }
    let state = datum_to_symbol_or_string(&parts[1])?;
    let mut def = StateDefinition {
        state,
        final_state: false,
        entry_actions: Vec::new(),
        exit_actions: Vec::new(),
        during_actions: Vec::new(),
        timeout_ms: None,
        completion_delay_ms: None,
        description: None,
    };

    for opt in &parts[2..] {
        let p = as_proper_list(opt, "state option")?;
        if p.is_empty() {
            continue;
        }
        let k = datum_to_symbol_or_string(&p[0])?;
        match k.as_str() {
            "final" | "final-state" => {
                if p.len() == 1 {
                    def.final_state = true;
                } else {
                    def.final_state = matches!(p[1], Datum::Boolean(true));
                }
            }
            "on-entry" | "entry-actions" => {
                for a in &p[1..] {
                    def.entry_actions.push(datum_to_symbol_or_string(a)?);
                }
            }
            "on-exit" | "exit-actions" => {
                for a in &p[1..] {
                    def.exit_actions.push(datum_to_symbol_or_string(a)?);
                }
            }
            "on-during" | "during-actions" => {
                for a in &p[1..] {
                    def.during_actions.push(datum_to_symbol_or_string(a)?);
                }
            }
            "timeout-ms" => {
                require_len(p, 2, "timeout-ms")?;
                def.timeout_ms = Some(datum_to_i64(&p[1])? as u64);
            }
            "completion-delay-ms" => {
                require_len(p, 2, "completion-delay-ms")?;
                def.completion_delay_ms = Some(datum_to_i64(&p[1])? as u64);
            }
            "description" => {
                require_len(p, 2, "description")?;
                def.description = Some(datum_to_symbol_or_string(&p[1])?);
            }
            other => {
                return Err(FsmError::InvalidArgument(format!(
                    "unknown state option '{}'",
                    other
                )));
            }
        }
    }

    Ok(def)
}

fn parse_rv_datum(datum: &Datum) -> Result<RandomVarSpec, FsmError> {
    let parts = as_proper_list(datum, "rv")?;
    if parts.len() < 3 || !is_sym(&parts[0], "rv") {
        return Err(FsmError::InvalidArgument(
            "expected (rv <name> <distribution> [(bind-to-context <key>)])".into(),
        ));
    }
    let id = datum_to_symbol_or_string(&parts[1])?;
    let distribution = parse_distribution_datum(&parts[2])?;
    let mut bind_to_context = None;
    for extra in &parts[3..] {
        let ep = as_proper_list(extra, "rv option")?;
        if ep.len() == 2 && is_sym(&ep[0], "bind-to-context") {
            bind_to_context = Some(datum_to_symbol_or_string(&ep[1])?);
        }
    }
    Ok(RandomVarSpec {
        id,
        distribution,
        bind_to_context,
    })
}

pub fn parse_distribution_datum(datum: &Datum) -> Result<DistributionSpec, FsmError> {
    let parts = as_proper_list(datum, "distribution")?;
    if parts.is_empty() {
        return Err(FsmError::InvalidArgument("empty distribution form".into()));
    }
    let kind = datum_to_symbol_or_string(&parts[0])?;
    match kind.as_str() {
        "bernoulli" => {
            require_len(parts, 2, "bernoulli")?;
            Ok(DistributionSpec::Bernoulli {
                p: datum_to_prob(&parts[1])?,
            })
        }
        "categorical" => {
            let mut outcomes = Vec::new();
            for item in &parts[1..] {
                let pair = as_proper_list(item, "categorical outcome")?;
                require_len(pair, 2, "categorical outcome (label weight)")?;
                outcomes.push((
                    datum_to_symbol_or_string(&pair[0])?,
                    datum_to_weight(&pair[1])?,
                ));
            }
            Ok(DistributionSpec::Categorical { outcomes })
        }
        "discrete-uniform" => {
            require_len(parts, 3, "discrete-uniform")?;
            Ok(DistributionSpec::DiscreteUniform {
                low: datum_to_i64(&parts[1])?,
                high: datum_to_i64(&parts[2])?,
            })
        }
        "binomial" => {
            require_len(parts, 3, "binomial")?;
            Ok(DistributionSpec::Binomial {
                n: datum_to_i64(&parts[1])? as u32,
                p: datum_to_prob(&parts[2])?,
            })
        }
        "geometric" => {
            require_len(parts, 2, "geometric")?;
            Ok(DistributionSpec::Geometric {
                p: datum_to_prob(&parts[1])?,
            })
        }
        "poisson" => {
            require_len(parts, 2, "poisson")?;
            Ok(DistributionSpec::Poisson {
                lambda: datum_to_f64(&parts[1])?,
            })
        }
        "uniform" => {
            require_len(parts, 3, "uniform")?;
            Ok(DistributionSpec::Uniform {
                min: datum_to_f64(&parts[1])?,
                max: datum_to_f64(&parts[2])?,
            })
        }
        "normal" => {
            require_len(parts, 3, "normal")?;
            Ok(DistributionSpec::Normal {
                mean: datum_to_f64(&parts[1])?,
                stddev: datum_to_f64(&parts[2])?,
            })
        }
        "exponential" => {
            require_len(parts, 2, "exponential")?;
            Ok(DistributionSpec::Exponential {
                rate: datum_to_f64(&parts[1])?,
            })
        }
        "beta" => {
            require_len(parts, 3, "beta")?;
            Ok(DistributionSpec::Beta {
                alpha: datum_to_f64(&parts[1])?,
                beta: datum_to_f64(&parts[2])?,
            })
        }
        "conditional" => {
            if parts.len() < 3 {
                return Err(FsmError::InvalidArgument(
                    "conditional requires (conditional <given-var> ((eq v) dist) ... (else dist))"
                        .into(),
                ));
            }
            let given = datum_to_symbol_or_string(&parts[1])?;
            let mut branches = Vec::new();
            let mut default_dist: Option<DistributionSpec> = None;
            for br in &parts[2..] {
                let bp = as_proper_list(br, "conditional branch")?;
                require_len(bp, 2, "conditional branch")?;
                if is_sym(&bp[0], "else") {
                    default_dist = Some(parse_distribution_datum(&bp[1])?);
                } else {
                    let matcher = parse_rv_matcher(&bp[0])?;
                    let dist = parse_distribution_datum(&bp[1])?;
                    branches.push((matcher, dist));
                }
            }
            let default = default_dist.ok_or_else(|| {
                FsmError::InvalidArgument(
                    "conditional distribution requires an (else ...) branch".into(),
                )
            })?;
            Ok(DistributionSpec::Conditional {
                given,
                branches,
                default: Box::new(default),
            })
        }
        "dynamic" => {
            if parts.len() < 3 {
                return Err(FsmError::InvalidArgument(
                    "dynamic requires (dynamic <evaluator> <bool|symbol|int|float> [(deps ...)])"
                        .into(),
                ));
            }
            let evaluator = datum_to_symbol_or_string(&parts[1])?;
            let kind_str = datum_to_symbol_or_string(&parts[2])?;
            let value_kind = match kind_str.as_str() {
                "bool" => RvKind::Bool,
                "symbol" => RvKind::Symbol,
                "int" => RvKind::Int,
                "float" => RvKind::Float,
                other => {
                    return Err(FsmError::InvalidArgument(format!(
                        "unknown dynamic RV kind '{}'",
                        other
                    )));
                }
            };
            let mut depends_on = Vec::new();
            if parts.len() >= 4 {
                let deps = as_proper_list(&parts[3], "dynamic depends_on")?;
                for d in deps {
                    depends_on.push(datum_to_symbol_or_string(d)?);
                }
            }
            Ok(DistributionSpec::Dynamic {
                evaluator,
                value_kind,
                depends_on,
            })
        }
        other => Err(FsmError::InvalidArgument(format!(
            "unknown distribution '{}'",
            other
        ))),
    }
}

fn parse_rv_matcher(datum: &Datum) -> Result<RvBranchMatcher, FsmError> {
    let parts = as_proper_list(datum, "conditional matcher")?;
    if parts.is_empty() {
        return Err(FsmError::InvalidArgument(
            "empty conditional matcher".into(),
        ));
    }
    let op = datum_to_symbol_or_string(&parts[0])?;
    match op.as_str() {
        "eq" | "=" => {
            require_len(parts, 2, "eq matcher")?;
            Ok(RvBranchMatcher::Eq {
                value: datum_to_rv_value(&parts[1])?,
            })
        }
        "in" => {
            let mut vals = Vec::new();
            for v in &parts[1..] {
                vals.push(datum_to_rv_value(v)?);
            }
            Ok(RvBranchMatcher::In { values: vals })
        }
        ">" | ">=" | "<" | "<=" => {
            require_len(parts, 2, "cmp matcher")?;
            Ok(RvBranchMatcher::Cmp {
                cmp: parse_cmp_op(&op)?,
                threshold: datum_to_rv_number(&parts[1])?,
            })
        }
        "between" => {
            require_len(parts, 3, "between matcher")?;
            Ok(RvBranchMatcher::Between {
                low: datum_to_rv_number(&parts[1])?,
                high: datum_to_rv_number(&parts[2])?,
            })
        }
        other => Err(FsmError::InvalidArgument(format!(
            "unknown conditional matcher '{}'",
            other
        ))),
    }
}

fn parse_transition_datum(
    parts: &[Datum],
    seq: usize,
) -> Result<TransitionDefinition<String>, FsmError> {
    let mut id = format!("t-{}", seq);
    let mut from: Option<String> = None;
    let mut to: Option<String> = None;
    let mut trigger = Trigger::Auto;
    let mut priority = 0i32;
    let mut guard = GuardExpr::Always;
    let mut local_random_vars = Vec::new();
    let mut actions = Vec::new();
    let mut description = None;

    for clause in &parts[1..] {
        let p = as_proper_list(clause, "transition clause")?;
        if p.is_empty() {
            continue;
        }
        let k = datum_to_symbol_or_string(&p[0])?;
        match k.as_str() {
            "id" => {
                require_len(p, 2, "id")?;
                id = datum_to_symbol_or_string(&p[1])?;
            }
            "from" => {
                require_len(p, 2, "from")?;
                from = Some(datum_to_symbol_or_string(&p[1])?);
            }
            "to" => {
                require_len(p, 2, "to")?;
                to = Some(datum_to_symbol_or_string(&p[1])?);
            }
            "on" => {
                require_len(p, 2, "on")?;
                trigger = Trigger::Event(datum_to_symbol_or_string(&p[1])?);
            }
            "on-auto" => trigger = Trigger::Auto,
            "on-timeout" => trigger = Trigger::Timeout,
            "on-any" | "on-any-event" => trigger = Trigger::AnyEvent,
            "priority" => {
                require_len(p, 2, "priority")?;
                priority = datum_to_i64(&p[1])? as i32;
            }
            "guard" => {
                require_len(p, 2, "guard")?;
                guard = parse_guard_datum(&p[1])?;
            }
            "local-random-vars" => {
                for rv_d in &p[1..] {
                    local_random_vars.push(parse_rv_datum(rv_d)?);
                }
            }
            "actions" | "action" => {
                for a in &p[1..] {
                    actions.push(datum_to_symbol_or_string(a)?);
                }
            }
            "description" => {
                require_len(p, 2, "description")?;
                description = Some(datum_to_symbol_or_string(&p[1])?);
            }
            other => {
                return Err(FsmError::InvalidArgument(format!(
                    "unknown transition clause '{}'",
                    other
                )));
            }
        }
    }

    Ok(TransitionDefinition {
        id,
        from: from
            .ok_or_else(|| FsmError::InvalidArgument("transition missing (from ...)".into()))?,
        to: to.ok_or_else(|| FsmError::InvalidArgument("transition missing (to ...)".into()))?,
        trigger,
        priority,
        guard,
        local_random_vars,
        actions,
        description,
    })
}

fn parse_stochastic_group_datum(
    parts: &[Datum],
    seq: usize,
) -> Result<StochasticBranchGroup<String>, FsmError> {
    let mut id = format!("sg-{}", seq);
    let mut from: Option<String> = None;
    let mut trigger = Trigger::Auto;
    let mut priority = 0i32;
    let mut guard = GuardExpr::Always;
    let mut local_random_vars = Vec::new();
    let mut remainder = RemainderPolicy::Renormalize;
    let mut branches = Vec::new();
    let mut description = None;
    let mut b_seq = 0usize;

    for clause in &parts[1..] {
        let p = as_proper_list(clause, "probabilistic-transition clause")?;
        if p.is_empty() {
            continue;
        }
        let k = datum_to_symbol_or_string(&p[0])?;
        match k.as_str() {
            "id" => {
                require_len(p, 2, "id")?;
                id = datum_to_symbol_or_string(&p[1])?;
            }
            "from" => {
                require_len(p, 2, "from")?;
                from = Some(datum_to_symbol_or_string(&p[1])?);
            }
            "on" => {
                require_len(p, 2, "on")?;
                trigger = Trigger::Event(datum_to_symbol_or_string(&p[1])?);
            }
            "on-auto" => trigger = Trigger::Auto,
            "on-timeout" => trigger = Trigger::Timeout,
            "priority" => {
                require_len(p, 2, "priority")?;
                priority = datum_to_i64(&p[1])? as i32;
            }
            "guard" => {
                require_len(p, 2, "guard")?;
                guard = parse_guard_datum(&p[1])?;
            }
            "local-random-vars" => {
                for rv_d in &p[1..] {
                    local_random_vars.push(parse_rv_datum(rv_d)?);
                }
            }
            "remainder" => {
                require_len(p, 2, "remainder")?;
                remainder = parse_remainder_policy(&p[1])?;
            }
            "branch" => {
                b_seq += 1;
                branches.push(parse_branch_datum(p, b_seq)?);
            }
            "description" => {
                require_len(p, 2, "description")?;
                description = Some(datum_to_symbol_or_string(&p[1])?);
            }
            other => {
                return Err(FsmError::InvalidArgument(format!(
                    "unknown probabilistic-transition clause '{}'",
                    other
                )));
            }
        }
    }

    Ok(StochasticBranchGroup {
        id,
        from: from.ok_or_else(|| {
            FsmError::InvalidArgument("probabilistic-transition missing (from ...)".into())
        })?,
        trigger,
        priority,
        guard,
        local_random_vars,
        remainder,
        branches,
        description,
    })
}

fn parse_remainder_policy(datum: &Datum) -> Result<RemainderPolicy<String>, FsmError> {
    if let Ok(sym) = datum_to_symbol_or_string(datum) {
        return match sym.as_str() {
            "renormalize" => Ok(RemainderPolicy::Renormalize),
            "stay" => Ok(RemainderPolicy::Stay),
            "fail" => Ok(RemainderPolicy::Fail),
            other => Err(FsmError::InvalidArgument(format!(
                "unknown remainder policy '{}'",
                other
            ))),
        };
    }
    let parts = as_proper_list(datum, "remainder policy")?;
    if parts.len() == 2 && is_sym(&parts[0], "fallback") {
        return Ok(RemainderPolicy::Fallback(datum_to_symbol_or_string(
            &parts[1],
        )?));
    }
    Err(FsmError::InvalidArgument(format!(
        "invalid remainder policy: {:?}",
        datum
    )))
}

fn parse_branch_datum(parts: &[Datum], seq: usize) -> Result<StochasticBranch<String>, FsmError> {
    let mut id = format!("b-{}", seq);
    let mut to: Option<String> = None;
    let mut weight: Option<BranchWeight> = None;
    let mut guard = GuardExpr::Always;
    let mut actions = Vec::new();

    for clause in &parts[1..] {
        let p = as_proper_list(clause, "branch clause")?;
        if p.is_empty() {
            continue;
        }
        let k = datum_to_symbol_or_string(&p[0])?;
        match k.as_str() {
            "id" => {
                require_len(p, 2, "id")?;
                id = datum_to_symbol_or_string(&p[1])?;
            }
            "to" => {
                require_len(p, 2, "to")?;
                to = Some(datum_to_symbol_or_string(&p[1])?);
            }
            "prob" => {
                require_len(p, 2, "prob")?;
                weight = Some(BranchWeight::Prob(datum_to_prob(&p[1])?));
            }
            "weight" => {
                require_len(p, 2, "weight")?;
                weight = Some(BranchWeight::Weight(datum_to_weight(&p[1])?));
            }
            "dynamic" => {
                require_len(p, 2, "dynamic")?;
                weight = Some(BranchWeight::Dynamic {
                    evaluator: datum_to_symbol_or_string(&p[1])?,
                });
            }
            "guard" => {
                require_len(p, 2, "guard")?;
                guard = parse_guard_datum(&p[1])?;
            }
            "actions" | "action" => {
                for a in &p[1..] {
                    actions.push(datum_to_symbol_or_string(a)?);
                }
            }
            other => {
                return Err(FsmError::InvalidArgument(format!(
                    "unknown branch clause '{}'",
                    other
                )));
            }
        }
    }

    Ok(StochasticBranch {
        id,
        to: to.ok_or_else(|| FsmError::InvalidArgument("branch missing (to ...)".into()))?,
        weight: weight.ok_or_else(|| {
            FsmError::InvalidArgument("branch missing (prob ...)/(weight ...)/(dynamic ...)".into())
        })?,
        guard,
        actions,
    })
}

/// Parse an S-Expr guard (deterministic, RV predicate, or multi-RV logical combinator).
pub fn parse_guard_datum(datum: &Datum) -> Result<GuardExpr, FsmError> {
    if let Datum::Boolean(b) = datum {
        return Ok(if *b {
            GuardExpr::Always
        } else {
            GuardExpr::Never
        });
    }
    let parts = as_proper_list(datum, "guard")?;
    if parts.is_empty() {
        return Ok(GuardExpr::Always);
    }
    let op = datum_to_symbol_or_string(&parts[0])?;
    match op.as_str() {
        "always" => Ok(GuardExpr::Always),
        "never" => Ok(GuardExpr::Never),
        "and" => {
            let mut exprs = Vec::with_capacity(parts.len() - 1);
            for e in &parts[1..] {
                exprs.push(parse_guard_datum(e)?);
            }
            Ok(GuardExpr::And { exprs })
        }
        "or" => {
            let mut exprs = Vec::with_capacity(parts.len() - 1);
            for e in &parts[1..] {
                exprs.push(parse_guard_datum(e)?);
            }
            Ok(GuardExpr::Or { exprs })
        }
        "not" => {
            require_len(parts, 2, "not")?;
            Ok(GuardExpr::Not {
                expr: Box::new(parse_guard_datum(&parts[1])?),
            })
        }
        "xor" => {
            require_len(parts, 3, "xor")?;
            Ok(GuardExpr::Xor {
                left: Box::new(parse_guard_datum(&parts[1])?),
                right: Box::new(parse_guard_datum(&parts[2])?),
            })
        }
        "implies" => {
            require_len(parts, 3, "implies")?;
            Ok(GuardExpr::Implies {
                premise: Box::new(parse_guard_datum(&parts[1])?),
                conclusion: Box::new(parse_guard_datum(&parts[2])?),
            })
        }
        "at-least" => {
            if parts.len() < 3 {
                return Err(FsmError::InvalidArgument(
                    "at-least requires (at-least k expr1 ...)".into(),
                ));
            }
            let k = datum_to_i64(&parts[1])? as usize;
            let mut exprs = Vec::with_capacity(parts.len() - 2);
            for e in &parts[2..] {
                exprs.push(parse_guard_datum(e)?);
            }
            Ok(GuardExpr::AtLeast { k, exprs })
        }
        "ctx-exists?" => {
            require_len(parts, 2, "ctx-exists?")?;
            Ok(GuardExpr::CtxExists {
                key: datum_to_symbol_or_string(&parts[1])?,
            })
        }
        "ctx-in?" => {
            require_len(parts, 3, "ctx-in?")?;
            let key = datum_to_symbol_or_string(&parts[1])?;
            let vals = unwrap_list_items(&parts[2])?
                .iter()
                .map(datum_to_json)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(GuardExpr::CtxIn { key, values: vals })
        }
        "custom" => {
            if parts.len() < 2 {
                return Err(FsmError::InvalidArgument(
                    "custom requires evaluator name".into(),
                ));
            }
            let name = datum_to_symbol_or_string(&parts[1])?;
            let params = if parts.len() >= 3 {
                match datum_to_json(&parts[2])? {
                    serde_json::Value::Object(m) => m.into_iter().collect(),
                    _ => BTreeMap::new(),
                }
            } else {
                BTreeMap::new()
            };
            Ok(GuardExpr::Custom { name, params })
        }
        "rv?" => {
            require_len(parts, 2, "rv?")?;
            Ok(GuardExpr::RvBool {
                var: datum_to_symbol_or_string(&parts[1])?,
            })
        }
        "rv=" => {
            require_len(parts, 3, "rv=")?;
            Ok(GuardExpr::RvEq {
                var: datum_to_symbol_or_string(&parts[1])?,
                value: datum_to_rv_value(&parts[2])?,
            })
        }
        "rv-in" => {
            require_len(parts, 3, "rv-in")?;
            let var = datum_to_symbol_or_string(&parts[1])?;
            let vals = unwrap_list_items(&parts[2])?
                .iter()
                .map(datum_to_rv_value)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(GuardExpr::RvIn { var, values: vals })
        }
        "rv>" | "rv>=" | "rv<" | "rv<=" => {
            require_len(parts, 3, &op)?;
            let var = datum_to_symbol_or_string(&parts[1])?;
            let cmp = parse_cmp_op(&op[2..])?;
            // RHS may be `(ctx key)`, `(rv other)`, or a numeric literal!
            if let Ok(rhs_list) = as_proper_list(&parts[2], "rv rhs") {
                if rhs_list.len() == 2 && is_sym(&rhs_list[0], "ctx") {
                    return Ok(GuardExpr::RvCmpCtx {
                        var,
                        cmp,
                        ctx_key: datum_to_symbol_or_string(&rhs_list[1])?,
                    });
                }
                if rhs_list.len() == 2 && is_sym(&rhs_list[0], "rv") {
                    return Ok(GuardExpr::RvCmpRv {
                        left: var,
                        cmp,
                        right: datum_to_symbol_or_string(&rhs_list[1])?,
                    });
                }
            }
            Ok(GuardExpr::RvCmp {
                var,
                cmp,
                threshold: datum_to_rv_number(&parts[2])?,
            })
        }
        "rv-between" => {
            require_len(parts, 4, "rv-between")?;
            Ok(GuardExpr::RvBetween {
                var: datum_to_symbol_or_string(&parts[1])?,
                low: datum_to_rv_number(&parts[2])?,
                high: datum_to_rv_number(&parts[3])?,
                inclusive_low: true,
                inclusive_high: true,
            })
        }
        "=" | "!=" | ">" | ">=" | "<" | "<=" => {
            require_len(parts, 3, &op)?;
            let cmp = parse_cmp_op(&op)?;
            let lhs = as_proper_list(&parts[1], "comparison lhs")?;
            if lhs.len() != 2 {
                return Err(FsmError::InvalidArgument(
                    "comparison lhs must be (ctx key) or (payload key)".into(),
                ));
            }
            let scope = datum_to_symbol_or_string(&lhs[0])?;
            let key = datum_to_symbol_or_string(&lhs[1])?;
            let value = datum_to_json(&parts[2])?;
            match (scope.as_str(), cmp) {
                ("ctx", CmpOp::Eq) => Ok(GuardExpr::CtxEq { key, value }),
                ("ctx", c) => Ok(GuardExpr::CtxCmp { key, cmp: c, value }),
                ("payload", CmpOp::Eq) => Ok(GuardExpr::PayloadEq { key, value }),
                ("payload", c) => Ok(GuardExpr::PayloadCmp { key, cmp: c, value }),
                _ => Err(FsmError::InvalidArgument(format!(
                    "unsupported comparison scope '{}'",
                    scope
                ))),
            }
        }
        other => Err(FsmError::InvalidArgument(format!(
            "unknown guard operator '{}'",
            other
        ))),
    }
}

fn parse_cmp_op(s: &str) -> Result<CmpOp, FsmError> {
    match s {
        "=" | "==" => Ok(CmpOp::Eq),
        "!=" => Ok(CmpOp::Ne),
        "<" => Ok(CmpOp::Lt),
        "<=" => Ok(CmpOp::Le),
        ">" => Ok(CmpOp::Gt),
        ">=" => Ok(CmpOp::Ge),
        other => Err(FsmError::InvalidArgument(format!(
            "unknown comparison op '{}'",
            other
        ))),
    }
}

fn as_proper_list<'a>(datum: &'a Datum, ctx: &str) -> Result<&'a [Datum], FsmError> {
    match datum {
        Datum::List(items, None) => Ok(items.as_slice()),
        other => Err(FsmError::InvalidArgument(format!(
            "expected proper list for {}, got {:?}",
            ctx, other
        ))),
    }
}

fn unwrap_list_items<'a>(datum: &'a Datum) -> Result<&'a [Datum], FsmError> {
    if let Datum::List(items, None) = datum {
        if items.len() == 2 && is_sym(&items[0], "quote") {
            return as_proper_list(&items[1], "quoted list");
        }
        return Ok(items.as_slice());
    }
    Err(FsmError::InvalidArgument(format!(
        "expected list, got {:?}",
        datum
    )))
}

fn is_sym(datum: &Datum, expected: &str) -> bool {
    matches!(datum, Datum::Symbol(s) if s == expected)
}

fn require_len(items: &[Datum], len: usize, name: &str) -> Result<(), FsmError> {
    if items.len() != len {
        Err(FsmError::InvalidArgument(format!(
            "'{}' expects {} element(s), got {}",
            name,
            len,
            items.len()
        )))
    } else {
        Ok(())
    }
}
