//! Example 07: Isomorphic L0 `.sexp` / L1 `.ss` / JSON Config DSL + `/user/parrot-eval`
//!
//! Demonstrates:
//! - Identical `content_sha256` across JSON, L0 `.sexp`, and L1 `.ss` computable config
//! - Remote restricted evaluation `/user/parrot-eval` with structured `call_value` args
//!   (immune to string interpolation / injection) and ceiling clamp (`200`/`403`/`429`).

use parrot_scheme::{
    ConfigLoader, Datum, EvalRequest, EvalServiceConfig, ParrotEvalService, Result, datum_i64,
};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let json = r#"{"service":"risk","workers":4,"strict":true,"regions":["us","eu"]}"#;
    let l0 = r#"((service . "risk") (workers . 4) (strict . #t) (regions . ("us" "eu")))"#;
    let l1 = r#"
        (import (rnrs base))
        (let ((cpus 2))
          `((service . "risk")
            (workers . ,(* cpus 2))
            (strict . #t)
            (regions . ("us" "eu"))))
    "#;

    let cj = ConfigLoader::load_json(json)?;
    let c0 = ConfigLoader::load_l0_sexp(l0)?;
    let c1 = ConfigLoader::load_l1_scheme(l1)?;
    assert_eq!(cj.content_sha256, c0.content_sha256);
    assert_eq!(c0.content_sha256, c1.content_sha256);
    println!(
        "[07_config_and_eval] JSON == L0 == L1 canonical JSON: {}",
        c1.value.canonical_json()
    );

    // Remote /user/parrot-eval with structured `call_value` arguments
    let svc = ParrotEvalService::new(EvalServiceConfig::default())?;
    let resp = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (lambda (x label) (list label (* x 3)))".into(),
            args: vec![datum_i64(14), Datum::String(") (exit 1) (".into())],
            timeout_ms: Some(500),
            max_instructions: None,
        })
        .await;
    assert_eq!(resp.status_code, 200);
    println!(
        "[07_config_and_eval] structured call_value (injection-safe): status={} sexpr={:?}",
        resp.status_code, resp.sexpr
    );

    let denied = svc
        .evaluate(EvalRequest {
            profile: Some("L3-TRUSTED".into()),
            program: "(+ 1 1)".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    println!(
        "[07_config_and_eval] escalation blocked: status={} err={:?}",
        denied.status_code, denied.error
    );
    Ok(())
}
