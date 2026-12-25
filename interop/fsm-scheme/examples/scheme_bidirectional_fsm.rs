//! Bidirectional `parrot-fsm` <-> `parrot-scheme-rust` example:
//! 1. Rust loads an L0 `.sexp` probabilistic multi-RV FSM with Scheme SPI actions.
//! 2. Pure Scheme host `(import (rnrs) (parrot fsm))` defines, queries exact R6RS rational
//!    distributions, simulates, and drives both Scheme-defined and Rust-registered FSMs.
//!
//! Run with: `cargo run --offline --manifest-path interop/fsm-scheme/Cargo.toml --example scheme_bidirectional_fsm`

use parrot_fsm_actor::FsmEngineRegistry;
use parrot_fsm_scheme::*;

fn main() {
    let registry = FsmEngineRegistry::new();
    let host_ctx = FsmHostContext::new(registry);
    host_ctx.register_scheme_action(
        "audit-log",
        r#"(lambda (ctx input rvs)
             '((outputs . ("scheme-audited"))
               (context-delta . ((audited . #t)))))"#,
    );

    let host = SchemeFsmHost::new(host_ctx).expect("create SchemeFsmHost");
    let program = r#"
    (import (rnrs) (parrot fsm))

    (define engine
      (fsm-define
        '(fsm-definition
           (id "scheme-risk")
           (initial submitted)
           (random-vars
             (rv a (bernoulli 1/2))
             (rv b (bernoulli 1/3)))
           (states
             (state submitted)
             (state audit (final #t))
             (state ok (final #t)))
           (transitions
             (transition (id "escalate") (priority 10)
               (from submitted) (to audit) (on "check")
               (guard (and (rv? a) (rv? b)))
               (actions "audit-log"))
             (transition (id "pass") (priority 0)
               (from submitted) (to ok) (on "check"))))))

    (define dist (fsm-distribution engine 'submitted "check"))
    (fsm-create engine "case-1" '((user . "bob")))
    (define res (fsm-fire-seeded engine "case-1" "check" 123))
    (list dist res)
    "#;

    let out = host.eval_program(program).expect("run Scheme host program");
    println!("Scheme host output datum: {:?}", out);
}
