use crate::codec::{context_map_to_datum, datum_to_f64, datum_to_json, rv_map_to_datum};
use crate::dsl::parse_distribution_datum;
use parrot_fsm_core::prelude::*;
use parrot_scheme::{
    Datum, EngineSecurityPolicy, Limits, VmTemplate, VmTemplateConfig, validate_portable_sexpr1,
};
use parrot_scheme_rust::Vm;
use serde_json::Value;
use std::sync::{Arc, OnceLock};

static L1_SPI_TEMPLATE: OnceLock<Arc<VmTemplate>> = OnceLock::new();

fn l1_spi_template() -> Result<Arc<VmTemplate>, parrot_scheme_rust::Error> {
    if let Some(t) = L1_SPI_TEMPLATE.get() {
        return Ok(t.clone());
    }
    let mut policy = EngineSecurityPolicy::restricted_pure();
    // Intermediate evaluation yields a `(lambda (ctx input rvs) ...)`; pure-data output is
    // strictly verified via `validate_portable_sexpr1` after `call_value`.
    policy.require_pure_data_result = false;
    let cfg = VmTemplateConfig::with_policy(policy);
    let tpl = Arc::new(VmTemplate::try_new(cfg)?);
    let _ = L1_SPI_TEMPLATE.set(tpl.clone());
    Ok(L1_SPI_TEMPLATE.get().cloned().unwrap_or(tpl))
}

fn default_spi_limits() -> Limits {
    Limits {
        instructions: 100_000,
        heap_bytes: 8 << 20,
        heap_objects: 32_000,
        source_bytes: 64 << 10,
        output_bytes: 4096,
        ..Default::default()
    }
}

fn eval_scheme_proc_once(
    proc_source: &str,
    ctx_datum: &Datum,
    input_datum: &Datum,
    rvs_datum: &Datum,
    limits: Limits,
) -> Result<Datum, parrot_scheme_rust::Error> {
    let tpl = l1_spi_template()?;
    let mut vm = Vm::from_template(&tpl, limits)?;
    let eval = vm.eval(proc_source)?;
    let proc_obj = eval
        .objects
        .last()
        .ok_or_else(|| {
            parrot_scheme_rust::Error::new(
                parrot_scheme_rust::ErrorKind::Assertion,
                "Scheme SPI source must evaluate to a procedure",
            )
        })?
        .clone();
    let arg_ctx = vm.import_value(ctx_datum, false)?;
    let arg_in = vm.import_value(input_datum, false)?;
    let arg_rvs = vm.import_value(rvs_datum, false)?;
    let call_res = vm.call_value(&proc_obj, &[arg_ctx, arg_in, arg_rvs])?;
    let ret = call_res.objects.first().ok_or_else(|| {
        parrot_scheme_rust::Error::new(
            parrot_scheme_rust::ErrorKind::Assertion,
            "Scheme SPI procedure returned zero values",
        )
    })?;
    let exported = vm.export_value(ret)?;
    validate_portable_sexpr1(&exported).map_err(|e| {
        parrot_scheme_rust::Error::new(
            parrot_scheme_rust::ErrorKind::Restriction,
            format!("Scheme SPI returned non-pure-data value: {}", e),
        )
    })?;
    Ok(exported)
}

fn eval_scheme_proc(
    proc_source: &str,
    ctx_datum: &Datum,
    input_datum: &Datum,
    rvs_datum: &Datum,
    limits: Limits,
) -> Result<Datum, String> {
    match eval_scheme_proc_once(
        proc_source,
        ctx_datum,
        input_datum,
        rvs_datum,
        limits.clone(),
    ) {
        Ok(d) => Ok(d),
        Err(e) if e.kind == parrot_scheme_rust::ErrorKind::State => {
            // Outer Scheme VM is active on this thread (e.g. synchronous `(fsm-fire ...)` or
            // `(fsm-simulate ...)` invoking a Scheme SPI callback): isolate on a clean worker thread.
            std::thread::scope(|s| {
                s.spawn(|| {
                    eval_scheme_proc_once(proc_source, ctx_datum, input_datum, rvs_datum, limits)
                })
                .join()
                .map_err(|_| "Scheme SPI worker thread panicked".to_owned())?
                .map_err(|err| format!("Scheme SPI error: {:?}", err))
            })
        }
        Err(e) => Err(format!("Scheme SPI error: {:?}", e)),
    }
}

/// Scheme-implemented `ConditionEvaluator` running inside an isolated L1 pure sandbox
/// (zero filesystem, zero I/O, zero FSM write primitives -> anti-reentrancy by construction).
///
/// Expected Scheme procedure: `(lambda (ctx input rvs) -> #t | #f | (list bool reason))`.
pub struct SchemeConditionEvaluator {
    proc_source: String,
    limits: Limits,
}

impl SchemeConditionEvaluator {
    pub fn new(proc_source: impl Into<String>) -> Self {
        Self {
            proc_source: proc_source.into(),
            limits: default_spi_limits(),
        }
    }

    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }
}

impl ConditionEvaluator<ContextMap> for SchemeConditionEvaluator {
    fn evaluate(&self, ctx: &EvalContext<'_, ContextMap>) -> Result<ConditionOutcome, String> {
        let ctx_d = context_map_to_datum(ctx.context);
        let in_d = context_map_to_datum(ctx.input);
        let rvs_d = rv_map_to_datum(ctx.realized_rvs);
        let out = eval_scheme_proc(
            &self.proc_source,
            &ctx_d,
            &in_d,
            &rvs_d,
            self.limits.clone(),
        )?;
        match out {
            Datum::Boolean(b) => Ok(ConditionOutcome::matched(b)),
            Datum::List(items, None) if items.len() == 2 => {
                let matched = matches!(items[0], Datum::Boolean(true));
                let reason = match &items[1] {
                    Datum::String(s) | Datum::Symbol(s) => Some(s.clone()),
                    _ => None,
                };
                Ok(ConditionOutcome { matched, reason })
            }
            other => Err(format!(
                "SchemeConditionEvaluator expected boolean or (bool reason), got {:?}",
                other
            )),
        }
    }
}

/// Scheme-implemented `ActionHandler` running in a sandboxed VM with zero FSM write primitives.
///
/// Expected Scheme procedure:
/// `(lambda (ctx input rvs) -> '((outputs . ("o1")) (context-delta . ((k . v)))))`
/// or `'((error . "reason"))` to fail-stop.
pub struct SchemeActionHandler {
    proc_source: String,
    limits: Limits,
}

impl SchemeActionHandler {
    pub fn new(proc_source: impl Into<String>) -> Self {
        Self {
            proc_source: proc_source.into(),
            limits: default_spi_limits(),
        }
    }

    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }
}

impl ActionHandler<ContextMap> for SchemeActionHandler {
    fn execute(&self, ctx: &mut ActionContext<'_, ContextMap>) -> Result<ActionOutput, String> {
        let ctx_d = context_map_to_datum(ctx.context);
        let in_d = context_map_to_datum(ctx.input);
        let rvs_d = rv_map_to_datum(ctx.realized_rvs);
        let out = eval_scheme_proc(
            &self.proc_source,
            &ctx_d,
            &in_d,
            &rvs_d,
            self.limits.clone(),
        )?;

        if matches!(out, Datum::Boolean(true))
            || matches!(&out, Datum::List(v, None) if v.is_empty())
        {
            return Ok(ActionOutput::ok());
        }
        let val = datum_to_json(&out).map_err(|e| e.to_string())?;
        let Some(obj) = val.as_object() else {
            return Ok(ActionOutput::ok().with_output(val.to_string()));
        };
        if let Some(err) = obj.get("error").and_then(Value::as_str) {
            return Err(err.to_owned());
        }
        let mut res = ActionOutput::ok();
        if let Some(arr) = obj.get("outputs").and_then(Value::as_array) {
            for item in arr {
                if let Some(s) = item.as_str() {
                    res.outputs.push(s.to_owned());
                } else {
                    res.outputs.push(item.to_string());
                }
            }
        }
        if let Some(delta) = obj
            .get("context-delta")
            .or_else(|| obj.get("contextDelta"))
            .and_then(Value::as_object)
        {
            for (k, v) in delta {
                res.context_delta.insert(k.clone(), v.clone());
            }
        }
        Ok(res)
    }
}

/// Scheme-implemented `DistributionEvaluator` running in an L1 pure sandbox.
///
/// Expected Scheme procedure:
/// - For `DistributionSpec::Dynamic`: `(lambda (ctx input rvs) -> '(categorical (a 3/5) (b 2/5)))`
/// - For `BranchWeight::Dynamic`: `(lambda (ctx input rvs) -> 0.75)` (non-negative number)
pub struct SchemeDistributionEvaluator {
    proc_source: String,
    limits: Limits,
}

impl SchemeDistributionEvaluator {
    pub fn new(proc_source: impl Into<String>) -> Self {
        Self {
            proc_source: proc_source.into(),
            limits: default_spi_limits(),
        }
    }

    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }
}

impl DistributionEvaluator<ContextMap> for SchemeDistributionEvaluator {
    fn distribution(&self, ctx: &EvalContext<'_, ContextMap>) -> Result<DistributionSpec, String> {
        let ctx_d = context_map_to_datum(ctx.context);
        let in_d = context_map_to_datum(ctx.input);
        let rvs_d = rv_map_to_datum(ctx.realized_rvs);
        let out = eval_scheme_proc(
            &self.proc_source,
            &ctx_d,
            &in_d,
            &rvs_d,
            self.limits.clone(),
        )?;
        parse_distribution_datum(&out).map_err(|e| e.to_string())
    }

    fn branch_weight(&self, ctx: &EvalContext<'_, ContextMap>) -> Result<f64, String> {
        let ctx_d = context_map_to_datum(ctx.context);
        let in_d = context_map_to_datum(ctx.input);
        let rvs_d = rv_map_to_datum(ctx.realized_rvs);
        let out = eval_scheme_proc(
            &self.proc_source,
            &ctx_d,
            &in_d,
            &rvs_d,
            self.limits.clone(),
        )?;
        let w = datum_to_f64(&out).map_err(|e| e.to_string())?;
        if w < 0.0 {
            return Err(format!(
                "Scheme dynamic branch weight must be >= 0, got {}",
                w
            ));
        }
        Ok(w)
    }
}
