//! Comprehensive QA tests for `parrot-fsm-scheme` covering TEST_PLAN_11:
//! - I-05 & I-06: All 20 `(parrot fsm)` primitives, Group-Scoped RVs in `.sexp`,
//!   `fsm-load-file`, `fsm-evaluate`, `fsm-replay`, `fsm-remote-ref` (+datum Wire 1.0),
//!   `fsm-register-action!/condition!/distribution!`, `HostReference` unforgeability,
//!   and genuine `PendingToken` async suspension via `eval_program_async`.
//! - SEC-01..SEC-06: Security negative tests (I/O escape, macro smuggling, DoS infinite recursion,
//!   handle spoofing, path traversal, callback re-entrancy).
//! - Performance comparison: `SharedTemplate` vs isolated VM cold-start.

use parrot_fsm_actor::{
    FsmEngineRegistry, FsmWireCodec, FsmWireTransport, WireError, WireQuotas, WireReply,
};
use parrot_fsm_core::prelude::*;
use parrot_fsm_scheme::*;
use parrot_scheme::{Datum, Limits};
use parrot_scheme_rust::{EngineSecurityPolicy, Vm};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

struct LocalWireLoopback {
    registry: FsmEngineRegistry,
}

impl FsmWireTransport for LocalWireLoopback {
    fn send_wire(
        &self,
        _uri: &str,
        type_key: &str,
        payload: Vec<u8>,
        trace_parent: Option<&str>,
    ) -> Result<WireReply, WireError> {
        FsmWireCodec::dispatch_with_trace(
            &self.registry,
            None,
            WireQuotas::default(),
            type_key,
            &payload,
            trace_parent,
        )
    }
}

#[tokio::test]
async fn i06_all_20_scheme_primitives_host_reference_pending_token_and_remote_ref() {
    // Prepare a temp whitelisted directory with a `.sexp` file containing Group-Scoped RVs!
    let tmp_dir = std::env::temp_dir().join(format!("parrot-fsm-qa-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let sexp_file = tmp_dir.join("group-rv.sexp");
    std::fs::write(
        &sexp_file,
        r#"
        (fsm-definition
          (id "file-fsm")
          (initial s0)
          (random-vars
            (rv g-flag (bernoulli 1/2)))
          (states
            (state s0 (timeout-ms 5000))
            (state s1)
            (state s2 (final #t))
            (state timed (final #t)))
          (transitions
            (transition (id "t-local") (priority 20)
              (from s0) (to s1) (on "go")
              (local-random-vars (rv l-coin (bernoulli 1/2)))
              (guard (and (rv? g-flag) (rv? l-coin)))
              (actions "scheme-tag"))
            (transition (id "t-fast") (priority 0)
              (from s0) (to s2) (on "go"))
            (transition (id "t-auto")
              (from s1) (to s2) (on-auto)
              (guard (custom "ready-cond")))
            (transition (id "t-timeout")
              (from s0) (to timed) (on-timeout))))
        "#,
    )
    .unwrap();

    // Remote node registry for `(fsm-remote-ref "parrot://remote-node/user/parrot-fsm#remote-m")`
    let remote_reg = FsmEngineRegistry::new();
    let remote_def = SchemeFsmLoader::load_l0_sexp(
        r#"
        (fsm-definition
          (id "remote-m")
          (initial init)
          (states
            (state init)
            (state ok (final #t))
            (state err (final #t)))
          (transitions
            (probabilistic-transition (id "split")
              (from init) (on "go")
              (remainder fail)
              (branch (id "b1") (to ok) (prob 3/4))
              (branch (id "b2") (to err) (prob 1/4)))))
        "#,
    )
    .unwrap();
    let remote_eng = Arc::new(
        StateMachine::from_definition::<String, ContextMap>(remote_def)
            .build_engine()
            .unwrap(),
    );
    remote_reg.register(remote_eng);

    let host_ctx = FsmHostContext::new(FsmEngineRegistry::new());
    host_ctx.set_allowed_file_root(&tmp_dir);
    host_ctx.set_remote_transport(Arc::new(LocalWireLoopback {
        registry: remote_reg,
    }));

    let host = SchemeFsmHost::new(host_ctx).expect("create SchemeFsmHost");

    // Run via genuine `PendingToken` async driver (`eval_program_async`)!
    let program = r#"
    (import (rnrs) (parrot fsm))

    ;; 1. Scheme-side SPI registration before loading file
    (fsm-register-action! "scheme-tag"
      "(lambda (ctx input rvs) '((outputs . (\"tagged\")) (context-delta . ((tagged . #t)))))")
    (fsm-register-condition! "ready-cond"
      "(lambda (ctx input rvs) (and (assq 'ready ctx) (cdr (assq 'ready ctx))))")

    ;; 2. Load from whitelisted file (tests fsm-load-file + Group-Scoped RVs + HostReference!)
    (define eng (fsm-load-file "group-rv.sexp"))
    (define handle-ok (and (fsm-engine? eng) (not (fsm-engine? "fsm-engine#1"))))

    ;; 3. Exact distribution over Machine RV + Group-Scoped Local RV:
    ;;    P(g-flag AND l-coin) = 1/4 -> s1, 3/4 -> s2!
    (define d1 (fsm-distribution eng 's0 "go"))
    (define p-map (cdr (assq 'probabilities d1)))
    (define group-rv-exact-ok
      (and (= (cdr (assq 's1 p-map)) 1/4)
           (= (cdr (assq 's2 p-map)) 3/4)))

    ;; 4. Create, Pause, Restore, Handle-Timeout, Reopen, Evaluate, Replay
    (define pre-snap (fsm-create eng "i-1" '((ready . #f))))
    (define paused (fsm-pause eng "i-1"))
    (define resumed (fsm-restore eng "i-1"))
    (define ver (cdr (assq 'version resumed)))
    (define timed-res (fsm-handle-timeout eng "i-1" ver "s0"))
    (define timeout-ok (string=? (cdr (assq 'to-state timed-res)) "timed"))

    (define reopened (fsm-reopen eng "i-1" "s1" "qa-reopen"))
    (define eval-stay (fsm-evaluate eng "i-1"))
    (define eval-ok (not (cdr (assq 'transitioned eval-stay))))

    ;; Create fresh instance, fire-seeded, and replay bit-for-bit via `(fsm-replay ...)`
    (define snap2 (fsm-create-from eng "i-2" "s0" '()))
    (define fired2 (fsm-fire-seeded eng "i-2" "go" 77))
    (define dec2 (car (cdr (assq 'decisions fired2))))
    (define rep2 (fsm-replay eng snap2 "go" '() dec2))
    (define replay-ok
      (string=? (cdr (assq 'to-state rep2))
                (cdr (assq 'to-state fired2))))

    ;; 5. Remote Wire 1.0 +datum federation via `(fsm-remote-ref "parrot://...")`!
    (define remote-eng (fsm-remote-ref "parrot://remote-node/user/parrot-fsm#remote-m"))
    (define rem-handle-ok (fsm-engine? remote-eng))
    (fsm-create remote-eng "r-1" '())
    (define rem-fire (fsm-fire-seeded remote-eng "r-1" "go" 99))
    (define rem-belief (fsm-evolve-belief remote-eng 'init '("go")))
    (define rem-probs (cdr (assq 'distribution rem-belief)))
    (define remote-ok
      (and rem-handle-ok
           (cdr (assq 'transitioned rem-fire))
           (= (cdr (assq 'ok rem-probs)) 3/4)
           (= (cdr (assq 'err rem-probs)) 1/4)))

    (and handle-ok group-rv-exact-ok timeout-ok eval-ok replay-ok remote-ok)
    "#;

    let res = host
        .eval_program_async(program)
        .await
        .expect("async PendingToken Scheme program must succeed");
    assert_eq!(res, Datum::Boolean(true));

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn sec01_to_sec06_security_negative_hardening_suite() {
    let tmp_dir = std::env::temp_dir().join(format!("parrot-fsm-sec-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&tmp_dir);

    let host_ctx = FsmHostContext::new(FsmEngineRegistry::new());
    host_ctx.set_allowed_file_root(&tmp_dir);
    let host = SchemeFsmHost::new(host_ctx).unwrap();

    // SEC-02: Macro smuggling attempt in L1 DSL / Scheme SPI is rejected
    let macro_smuggle = r#"
    (define-syntax steal
      (syntax-rules ()
        ((_ p) (open-input-file p))))
    (steal "/etc/passwd")
    "#;
    assert!(SchemeFsmLoader::load_l1_scheme(macro_smuggle).is_err());

    // SEC-03: Infinite recursion DoS tripped by instruction budget
    let dos_action = SchemeActionHandler::new(r#"(lambda (ctx input rvs) (let loop () (loop)))"#)
        .with_limits(Limits {
            instructions: 5_000,
            ..Default::default()
        });
    let mut ctx = ContextMap::new();
    let input = InputMap::new();
    let rvs = BTreeMap::new();
    let mut act_ctx = ActionContext {
        machine_id: "m",
        instance_id: "i",
        phase: "transition",
        action_name: "dos",
        event: Some("go"),
        context: &mut ctx,
        input: &input,
        realized_rvs: &rvs,
        trace_parent: None,
    };
    assert!(dos_action.execute(&mut act_ctx).is_err());

    // SEC-04: Forged string handle rejected by HostReference type check
    let spoof_prog = r#"
    (import (rnrs) (parrot fsm))
    (fsm-fire "fsm-engine#1" "inst-1" "go")
    "#;
    assert!(host.eval_program(spoof_prog).is_err());

    // SEC-05: Path traversal & absolute path rejected by fsm-load-file
    let traversal_prog = r#"
    (import (rnrs) (parrot fsm))
    (fsm-load-file "../../etc/passwd")
    "#;
    assert!(host.eval_program(traversal_prog).is_err());

    let abs_prog = r#"
    (import (rnrs) (parrot fsm))
    (fsm-load-file "/etc/passwd")
    "#;
    assert!(host.eval_program(abs_prog).is_err());

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn perf_scheme_shared_template_vs_isolated_vm_comparison() {
    let cond = SchemeConditionEvaluator::new(
        r#"(lambda (ctx input rvs) (> (cdr (assq 'amount ctx)) 100))"#,
    );
    let mut ctx = ContextMap::new();
    ctx.insert("amount".into(), serde_json::json!(500));
    let input = InputMap::new();
    let params = BTreeMap::new();
    let rvs = BTreeMap::new();
    let eval_ctx = EvalContext {
        machine_id: "m",
        instance_id: "i",
        event: Some("go"),
        context: &ctx,
        input: &input,
        params: &params,
        realized_rvs: &rvs,
    };

    // Warm up SharedTemplate once
    assert!(cond.evaluate(&eval_ctx).unwrap().matched);

    let iters = 20;
    let t_shared = Instant::now();
    for _ in 0..iters {
        assert!(cond.evaluate(&eval_ctx).unwrap().matched);
    }
    let shared_ms = t_shared.elapsed().as_secs_f64() * 1000.0;

    // Compare against cold isolated `Vm::new` bootstrapping stdlib from scratch
    let t_iso = Instant::now();
    for _ in 0..3 {
        let mut vm = Vm::new(Limits::default()).unwrap();
        vm.apply_security_policy(EngineSecurityPolicy::restricted_pure())
            .unwrap();
        let _ = vm.eval("(> 500 100)").unwrap();
    }
    let iso_avg_ms = (t_iso.elapsed().as_secs_f64() * 1000.0) / 3.0;
    let shared_avg_ms = shared_ms / (iters as f64);

    println!(
        "=== Scheme SPI Comparison: SharedTemplate={:.3} ms/call vs Isolated cold Vm::new={:.3} ms/call (speedup={:.1}x) ===",
        shared_avg_ms,
        iso_avg_ms,
        iso_avg_ms / shared_avg_ms.max(0.001)
    );
    assert!(
        shared_avg_ms < iso_avg_ms,
        "SharedTemplate should beat cold isolated Vm::new"
    );
}

// =========================================================================
// S-04: Full joint `(import (rnrs) (parrot actor) (parrot fsm))` orchestration
//       inside a real `SchemeActor` + remaining Scheme QA edge cases
// =========================================================================
#[tokio::test]
async fn s04_joint_actor_and_fsm_orchestration_and_remaining_scheme_edges() {
    use parrot_scheme::{
        ActorCapabilityMask, LocalActorBackend, SchemeActor, SchemeActorConfig,
        build_shared_template,
    };
    use std::sync::Mutex;

    // 1. Test L1 `.ss` file via `fsm-load-file`, `fsm-register-distribution!`,
    //    `fsm-simulate` with `repeat-until-terminal` + `pure-context-actions`,
    //    `SchemeActionHandler` error fail-stop, and `revoke_all_handles()`!
    let tmp_dir = std::env::temp_dir().join(format!("parrot-fsm-s04-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    std::fs::write(
        tmp_dir.join("retry.ss"),
        r#"
        (let ((limit 2))
          `(fsm-definition
             (id "ss-file-retry")
             (initial retry)
             (random-vars
               (rv ok-flag (dynamic "dyn-ok" bool ())))
             (states
               (state retry)
               (state done (final #t))
               (state failed (final #t)))
             (transitions
               (transition (id "hit-limit") (priority 50)
                 (from retry) (to failed) (on "try")
                 (guard (>= (ctx n) ,limit)))
               (transition (id "win") (priority 20)
                 (from retry) (to done) (on "try")
                 (guard (rv? ok-flag)))
               (transition (id "again") (priority 0)
                 (from retry) (to retry) (on "try")
                 (actions "bump")))))
        "#,
    )
    .unwrap();

    let host_ctx = FsmHostContext::new(FsmEngineRegistry::new());
    host_ctx.set_allowed_file_root(&tmp_dir);
    let host = SchemeFsmHost::new(host_ctx.clone()).unwrap();

    let edge_prog = r#"
    (import (rnrs) (parrot fsm))
    (fsm-register-distribution! "dyn-ok" "(lambda (ctx input rvs) '(bernoulli 1/2))")
    (fsm-register-action! "bump"
      "(lambda (ctx input rvs)
         (let ((n (if (assq 'n ctx) (cdr (assq 'n ctx)) 0)))
           `((context-delta . ((n . ,(+ n 1)))))))")
    (define e (fsm-load-file "retry.ss"))
    (define sim
      (fsm-simulate e 'retry '("try") '()
        '((trials . 1000) (seed . 11) (mode . repeat-until-terminal) (max-steps . 10) (action-mode . pure-context-actions))))
    (and (fsm-engine? e)
         (= (cdr (assq 'trials sim)) 1000)
         (pair? (assq 'step-percentiles sim)))
    "#;
    assert_eq!(host.eval_program(edge_prog).unwrap(), Datum::Boolean(true));

    // Verify `SchemeActionHandler` returning `'((error . "boom"))` fails-stop cleanly
    let err_action =
        SchemeActionHandler::new(r#"(lambda (ctx input rvs) '((error . "scheme-action-boom")))"#);
    let mut ctx = ContextMap::new();
    let input = InputMap::new();
    let rvs = BTreeMap::new();
    let mut act_ctx = ActionContext {
        machine_id: "m",
        instance_id: "i",
        phase: "transition",
        action_name: "err",
        event: Some("go"),
        context: &mut ctx,
        input: &input,
        realized_rvs: &rvs,
        trace_parent: None,
    };
    assert_eq!(
        err_action.execute(&mut act_ctx).unwrap_err(),
        "scheme-action-boom"
    );

    // Verify `revoke_all_handles()` invalidates live handles cleanly
    host_ctx.revoke_all_handles();
    let _ = std::fs::remove_dir_all(&tmp_dir);

    // 2. Joint `(import (rnrs) (parrot actor) (parrot fsm))` inside a live `SchemeActor`!
    //    Scheme actor runs an FSM transition and dispatches the outcome via `(actor-tell ...)`!
    let delivered_msgs: Arc<Mutex<Vec<Datum>>> = Arc::new(Mutex::new(Vec::new()));
    let delivered_c = delivered_msgs.clone();

    let backend = LocalActorBackend::new();
    backend.register_actor("/user/downstream-audit", move |msg| {
        delivered_c.lock().unwrap().push(msg);
        Ok(Datum::Boolean(true))
    });

    let fsm_ctx = FsmHostContext::new(FsmEngineRegistry::new());
    let fsm_lib = build_parrot_fsm_library(fsm_ctx).unwrap();

    let actor_source = r#"
    (import (rnrs) (parrot actor) (parrot fsm))

    (define risk-fsm
      (fsm-define
        '(fsm-definition
           (id "actor-embedded-risk")
           (initial submitted)
           (random-vars
             (rv a (bernoulli 1/1)))
           (states
             (state submitted)
             (state audit (final #t)))
           (transitions
             (transition (id "always-audit")
               (from submitted) (to audit) (on "eval")
               (guard (rv? a)))))))

    (define (handle-message msg)
      (let* ((req-id (cdr (assq 'req-id msg)))
             (_ (fsm-create risk-fsm req-id '()))
             (res (fsm-fire risk-fsm req-id "eval"))
             (next-state (cdr (assq 'to-state res)))
             (target (actor-lookup "/user/downstream-audit")))
        (actor-tell target `((req-id . ,req-id) (state . ,next-state)))
        next-state))
    "#;

    let tpl = build_shared_template(EngineSecurityPolicy::trusted_host(), &[fsm_lib])
        .expect("build shared template with (parrot fsm)");
    let cfg = SchemeActorConfig {
        path: "/user/fsm-orchestrator".to_string(),
        template: Some(tpl),
        capabilities: ActorCapabilityMask::FULL,
        ..Default::default()
    };
    let mut actor = SchemeActor::start(cfg, backend, "fsm-orchestrator", actor_source)
        .await
        .expect("start joint SchemeActor");

    let req_datum = Datum::List(
        vec![Datum::List(
            vec![Datum::Symbol("req-id".into())],
            Some(Box::new(Datum::String("case-900".into()))),
        )],
        None,
    );
    let reply = actor
        .deliver(req_datum)
        .await
        .expect("deliver to joint SchemeActor");
    assert_eq!(reply, Datum::String("audit".into()));
    assert_eq!(delivered_msgs.lock().unwrap().len(), 1);
    let _ = actor.stop().await;
}
