use crate::{Datum, datum_bridge::render_portable_sexpr};
use parrot_scheme_rust::{
    EngineSecurityPolicy, ErrorKind, Limits, RunState, SecurityMode, Vm, VmTemplate,
    VmTemplateConfig,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

/// Configuration for the `/user/parrot-eval` remote restricted evaluation service.
#[derive(Clone)]
pub struct EvalServiceConfig {
    /// Security ceiling; individual requests can only clamp downward, never escalate.
    pub ceiling: EngineSecurityPolicy,
    /// Optional SHA-256 hex allowlist; when non-empty, only exact matching scripts may run.
    pub allowed_sha256: BTreeSet<[u8; 32]>,
    pub max_concurrent: usize,
    pub cache_capacity: usize,
    pub default_timeout: Duration,
}

impl Default for EvalServiceConfig {
    fn default() -> Self {
        Self {
            ceiling: EngineSecurityPolicy::restricted_pure(),
            allowed_sha256: BTreeSet::new(),
            max_concurrent: 32,
            cache_capacity: 256,
            default_timeout: Duration::from_secs(2),
        }
    }
}

/// Request accepted by `/user/parrot-eval`.
#[derive(Clone, Debug)]
pub struct EvalRequest {
    pub profile: Option<String>,
    pub program: String,
    pub args: Vec<Datum>,
    pub timeout_ms: Option<u64>,
    pub max_instructions: Option<u64>,
}

/// Structured response from `/user/parrot-eval` with HTTP-aligned status codes:
/// - `200`: succeeded (pure data result)
/// - `400`: invalid input / compile / runtime user error
/// - `403`: security policy / allowlist / profile escalation denied
/// - `408`: timeout / deadline exceeded
/// - `429`: concurrency or instruction/memory budget exhausted
#[derive(Clone, Debug)]
pub struct EvalResponse {
    pub status_code: u16,
    pub ok: bool,
    pub result: Option<Datum>,
    pub sexpr: Option<String>,
    pub error: Option<String>,
    pub instructions_used: u64,
    pub elapsed_us: u64,
}

impl EvalResponse {
    fn err(status_code: u16, msg: impl Into<String>, elapsed_us: u64) -> Self {
        Self {
            status_code,
            ok: false,
            result: None,
            sexpr: None,
            error: Some(msg.into()),
            instructions_used: 0,
            elapsed_us,
        }
    }
}

/// Remote restricted evaluation service (`/user/parrot-eval`) using shared `VmTemplate`,
/// bounded program cache, ceiling policy clamp, and optional SHA-256 allowlist.
pub struct ParrotEvalService {
    config: EvalServiceConfig,
    permits: Arc<Semaphore>,
    expr_template: Option<Arc<VmTemplate>>,
    pure_template: Option<Arc<VmTemplate>>,
    cache: crate::ProgramCache,
}

impl ParrotEvalService {
    pub fn new(config: EvalServiceConfig) -> crate::Result<Self> {
        Self::with_cache_budget(config, crate::program_cache::DEFAULT_CACHE_BYTES)
    }

    pub fn compiled_cache_usage(&self) -> crate::ProgramCacheUsage {
        self.cache.usage()
    }

    pub fn with_cache_budget(
        config: EvalServiceConfig,
        max_source_bytes: usize,
    ) -> crate::Result<Self> {
        let expr_template = if config.ceiling.mode != SecurityMode::DataOnly {
            let expr_policy =
                EngineSecurityPolicy::restricted_expr().clamp_within(&config.ceiling)?;
            Some(Arc::new(VmTemplate::try_new(
                VmTemplateConfig::with_policy(expr_policy),
            )?))
        } else {
            None
        };
        let pure_template = if !matches!(
            config.ceiling.mode,
            SecurityMode::DataOnly | SecurityMode::RestrictedExpr
        ) {
            let pure_policy =
                EngineSecurityPolicy::restricted_pure().clamp_within(&config.ceiling)?;
            Some(Arc::new(VmTemplate::try_new(
                VmTemplateConfig::with_policy(pure_policy),
            )?))
        } else {
            None
        };
        let permits = Arc::new(Semaphore::new(config.max_concurrent.max(1)));
        let cache = crate::ProgramCache::new(config.cache_capacity, max_source_bytes);
        Ok(Self {
            config,
            permits,
            expr_template,
            pure_template,
            cache,
        })
    }

    pub async fn evaluate(&self, req: EvalRequest) -> EvalResponse {
        let started = Instant::now();
        let timeout = req
            .timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(self.config.default_timeout)
            .min(self.config.default_timeout);
        let expired = || {
            EvalResponse::err(
                408,
                "eval timeout exceeded",
                started.elapsed().as_micros() as u64,
            )
        };
        let Some(deadline) = started.checked_add(timeout) else {
            return EvalResponse::err(400, "invalid eval timeout", 0);
        };
        if Instant::now() >= deadline {
            return expired();
        }
        let Ok(_permit) = self.permits.clone().try_acquire_owned() else {
            return EvalResponse::err(
                429,
                "eval service concurrency limit exceeded",
                started.elapsed().as_micros() as u64,
            );
        };

        // 1. Optional SHA-256 allowlist enforcement
        if !self.config.allowed_sha256.is_empty() {
            let digest: [u8; 32] = Sha256::digest(req.program.as_bytes()).into();
            if !self.config.allowed_sha256.contains(&digest) {
                return EvalResponse::err(
                    403,
                    "security:allowlist-denied: script digest not in allowlist",
                    started.elapsed().as_micros() as u64,
                );
            }
        }

        // 2. Profile selection with strict ceiling check (no privilege escalation)
        let requested_profile = req.profile.as_deref().unwrap_or("L1-COMPUTE");
        let template = match requested_profile {
            "L0" | "L0-DATA" | "DATA_ONLY" => {
                return EvalResponse::err(
                    403,
                    "security:profile-denied: L0 DATA_ONLY does not execute code",
                    started.elapsed().as_micros() as u64,
                );
            }
            "L1-EXPR" | "RESTRICTED_EXPR" => match &self.expr_template {
                Some(t) => t,
                None => {
                    return EvalResponse::err(
                        403,
                        "security:profile-denied: requested L1-EXPR exceeds ceiling",
                        started.elapsed().as_micros() as u64,
                    );
                }
            },
            "L1-COMPUTE" | "RESTRICTED_PURE" => match &self.pure_template {
                Some(t) => t,
                None => {
                    return EvalResponse::err(
                        403,
                        "security:profile-denied: requested L1-COMPUTE exceeds ceiling",
                        started.elapsed().as_micros() as u64,
                    );
                }
            },
            _ => {
                return EvalResponse::err(
                    403,
                    format!(
                        "security:profile-denied: unsupported or privileged profile {requested_profile}"
                    ),
                    started.elapsed().as_micros() as u64,
                );
            }
        };

        // 3. Validate all structured arguments (ZERO source string concatenation — injection-proof!)
        for arg in &req.args {
            if render_portable_sexpr(arg).is_err() {
                return EvalResponse::err(
                    400,
                    "invalid non-portable argument datum",
                    started.elapsed().as_micros() as u64,
                );
            }
        }

        if Instant::now() >= deadline {
            return expired();
        }
        let mut limits = template
            .security_policy()
            .apply_to_limits(&Limits::default());
        let compiled = match self.cache.compile(
            template,
            "parrot-eval.ss",
            &req.program,
            &[],
            limits.source_bytes,
        ) {
            Ok(c) => c,
            Err(err) => {
                return EvalResponse::err(
                    map_vm_error_status(&err),
                    err.message,
                    started.elapsed().as_micros() as u64,
                );
            }
        };

        // 5. Execute in fresh shared-template VM with clamped instruction & wall-clock limits
        if let Some(max_ins) = req.max_instructions {
            limits.instructions = limits.instructions.min(max_ins.max(1));
        }
        if Instant::now() >= deadline {
            return expired();
        }

        let mut vm = match Vm::from_template(template, limits) {
            Ok(v) => v,
            Err(err) => {
                return EvalResponse::err(
                    map_vm_error_status(&err),
                    err.message,
                    started.elapsed().as_micros() as u64,
                );
            }
        };
        // When structured `args` are provided, the program returns a procedure that we invoke via
        // `vm.call_value(&proc_root, &arg_roots)` — so allow the intermediate evaluation to yield
        // a procedure, then strictly verify pure-data output after `call_value`!
        let has_args = !req.args.is_empty();
        if has_args {
            let mut relaxed = template.security_policy().clone();
            relaxed.require_pure_data_result = false;
            if let Err(err) = vm.apply_security_policy(relaxed) {
                return EvalResponse::err(
                    map_vm_error_status(&err),
                    err.message,
                    started.elapsed().as_micros() as u64,
                );
            }
        }
        if let Err(err) = vm.start_compiled(&compiled) {
            // If policy was relaxed for structured args, compile/run via `start_named` under
            // the same clamped policy.
            if has_args {
                if let Err(err2) = vm.start_named("parrot-eval.ss", &req.program) {
                    return EvalResponse::err(
                        map_vm_error_status(&err2),
                        err2.message,
                        started.elapsed().as_micros() as u64,
                    );
                }
            } else {
                return EvalResponse::err(
                    map_vm_error_status(&err),
                    err.message,
                    started.elapsed().as_micros() as u64,
                );
            }
        }

        loop {
            if Instant::now() >= deadline {
                vm.cancel();
                let _ = vm.close_interaction();
                return EvalResponse::err(
                    408,
                    "eval timeout exceeded",
                    started.elapsed().as_micros() as u64,
                );
            }
            match vm.run_slice(2048) {
                Ok(RunState::Yielded) => tokio::task::yield_now().await,
                Ok(RunState::Waiting { .. }) => {
                    let _ = vm.close_interaction();
                    return EvalResponse::err(
                        403,
                        "security:host-denied: async host calls forbidden in /user/parrot-eval",
                        started.elapsed().as_micros() as u64,
                    );
                }
                Ok(RunState::Complete(eval)) => {
                    let final_eval = if has_args {
                        if eval.objects.len() != 1 {
                            let _ = vm.close_interaction();
                            return EvalResponse::err(
                                400,
                                "eval program with args must evaluate to a single procedure",
                                started.elapsed().as_micros() as u64,
                            );
                        }
                        let mut arg_roots = Vec::with_capacity(req.args.len());
                        for arg in &req.args {
                            match vm.import_value(arg, false) {
                                Ok(r) => arg_roots.push(r),
                                Err(err) => {
                                    let _ = vm.close_interaction();
                                    return EvalResponse::err(
                                        map_vm_error_status(&err),
                                        err.message,
                                        started.elapsed().as_micros() as u64,
                                    );
                                }
                            }
                        }
                        if Instant::now() >= deadline {
                            let _ = vm.close_interaction();
                            return expired();
                        }
                        match vm.call_value(&eval.objects[0], &arg_roots) {
                            Ok(call_eval) => call_eval,
                            Err(err) => {
                                let _ = vm.close_interaction();
                                return EvalResponse::err(
                                    map_vm_error_status(&err),
                                    err.message,
                                    started.elapsed().as_micros() as u64,
                                );
                            }
                        }
                    } else {
                        eval
                    };
                    if final_eval.objects.len() != 1 {
                        let _ = vm.close_interaction();
                        return EvalResponse::err(
                            400,
                            "eval program must produce a single pure-data value",
                            started.elapsed().as_micros() as u64,
                        );
                    }
                    let datum = match vm.export_value(&final_eval.objects[0]) {
                        Ok(d) => d,
                        Err(err) => {
                            let _ = vm.close_interaction();
                            return EvalResponse::err(
                                map_vm_error_status(&err),
                                err.message,
                                started.elapsed().as_micros() as u64,
                            );
                        }
                    };
                    let _ = vm.close_interaction();
                    let sexpr = match render_portable_sexpr(&datum) {
                        Ok(s) => s,
                        Err(_) => {
                            return EvalResponse::err(
                                403,
                                "security:non-data-result: output is not portable S-Expr 1.0",
                                started.elapsed().as_micros() as u64,
                            );
                        }
                    };
                    if Instant::now() >= deadline {
                        return expired();
                    }
                    return EvalResponse {
                        status_code: 200,
                        ok: true,
                        result: Some(datum),
                        sexpr: Some(sexpr),
                        error: None,
                        instructions_used: final_eval.statistics.instructions,
                        elapsed_us: started.elapsed().as_micros() as u64,
                    };
                }
                Err(err) => {
                    let _ = vm.close_interaction();
                    return EvalResponse::err(
                        map_vm_error_status(&err),
                        err.message,
                        started.elapsed().as_micros() as u64,
                    );
                }
            }
        }
    }
}

fn map_vm_error_status(err: &parrot_scheme_rust::Error) -> u16 {
    if err.kind == ErrorKind::Restriction || err.message.starts_with("security:") {
        403
    } else if err.kind == ErrorKind::Resource {
        429
    } else if err.kind == ErrorKind::HostTimeout {
        408
    } else {
        400
    }
}
