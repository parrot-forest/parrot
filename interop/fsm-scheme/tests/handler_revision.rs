use parrot_fsm_core::prelude::ManualClock;
use parrot_fsm_scheme::{FsmHostContext, SchemeFsmHost, SchemeFsmLoader};
use parrot_scheme::Datum;
use std::sync::Arc;

const MACHINE: &str = r#"(fsm-definition
    (id "revision")
    (initial waiting)
    (states (state waiting (timeout-ms 30)) (state done (final #t)))
    (transitions (transition (id "move") (from waiting) (to done)
      (on "go") (priority 1) (actions "tag"))))"#;

#[test]
fn checked_dsl_ranges() {
    SchemeFsmLoader::load_l0_sexp(MACHINE).unwrap();
    for (field, replacement) in [
        ("timeout-ms 30", "timeout-ms -1"),
        ("priority 1", "priority 2147483648"),
        ("priority 1", "priority -2147483649"),
    ] {
        assert!(SchemeFsmLoader::load_l0_sexp(&MACHINE.replace(field, replacement)).is_err());
    }
}

#[test]
fn binding_freezes_handler_revision_and_clock() {
    let context = FsmHostContext::default();
    context.register_scheme_action("tag", "(lambda (ctx input rvs) '())");
    let clock = Arc::new(ManualClock::new(400));
    assert!(context.bind_handler_revision(0, None).is_err());
    context
        .bind_handler_revision(7, Some(clock.clone()))
        .unwrap();
    let host = SchemeFsmHost::new(context.clone()).unwrap();
    let program = format!(
        r#"(import (rnrs) (parrot fsm))
        (define engine (fsm-define '{MACHINE}))
        (define snap (fsm-create engine "first" '()))
        (and (= (cdr (assq 'created-at-ms snap)) 400)
             (= (cdr (assq 'deadline-ms snap)) 430))"#
    );
    assert_eq!(host.eval_program(&program).unwrap(), Datum::Boolean(true));
    context.register_scheme_action("tag", "(lambda (ctx input rvs) '((outputs . (1))))");
    assert!(host.eval_program(&program).is_err());
    assert!(context.bind_handler_revision(7, None).is_err());
    context.bind_handler_revision(8, Some(clock)).unwrap();
    assert_eq!(host.eval_program(&program).unwrap(), Datum::Boolean(true));
}
