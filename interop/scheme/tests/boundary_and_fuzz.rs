use parrot_scheme::{
    AdmittedLibrarySet, CapabilityHandle, CapabilityPayload, CapabilityRegistry, ConfigLoader,
    Datum, EngineSecurityPolicy, Error, EvalRequest, EvalServiceConfig, FromDatum, HandleKind,
    HostOptions, LibraryMemberSpec, LocalActorBackend, MAX_DATUM_WIRE_BYTES, Number,
    ParrotEvalService, ProtocolProfile, Registry, Result, SchemeActor, SchemeActorConfig,
    SchemeComponentHost, SchemeComponentSpec, ToDatum, datum_i64, parse_portable_sexpr,
    render_portable_sexpr, validate_portable_sexpr1,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test]
async fn eval_service_structured_args_are_immune_to_code_injection() -> Result<()> {
    let svc = ParrotEvalService::new(EvalServiceConfig::default())?;
    let payload = ") (exit 1) (open-file-input-port \"/etc/passwd\") (";
    let resp = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (lambda (a b) (list a (+ b 1)))".into(),
            args: vec![Datum::String(payload.into()), datum_i64(41)],
            timeout_ms: Some(500),
            max_instructions: None,
        })
        .await;
    assert_eq!(resp.status_code, 200, "err: {:?}", resp.error);
    assert_eq!(
        resp.result,
        Some(Datum::List(
            vec![Datum::String(payload.into()), datum_i64(42)],
            None
        ))
    );
    Ok(())
}

#[tokio::test]
async fn eval_service_status_code_matrix_200_400_403_408_429() -> Result<()> {
    let svc = ParrotEvalService::new(EvalServiceConfig {
        max_concurrent: 1,
        default_timeout: Duration::from_millis(200),
        ..Default::default()
    })?;

    // 400: syntax error
    let bad_syntax = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (+ 1 ".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(bad_syntax.status_code, 400);

    // 403: L0 DATA_ONLY refuses evaluation
    let l0_denied = svc
        .evaluate(EvalRequest {
            profile: Some("L0".into()),
            program: "(+ 1 2)".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(l0_denied.status_code, 403);

    // 403: returning closure (non-data result)
    let non_data = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (lambda (x) x)".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(non_data.status_code, 403);

    // 403: ceiling clamped to L1-EXPR refuses L1-COMPUTE request
    let expr_only = ParrotEvalService::new(EvalServiceConfig {
        ceiling: EngineSecurityPolicy::restricted_expr(),
        ..Default::default()
    })?;
    let escalated = expr_only
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (+ 1 2)".into(),
            args: vec![],
            timeout_ms: None,
            max_instructions: None,
        })
        .await;
    assert_eq!(escalated.status_code, 403);

    // 429: instruction budget exceeded
    let budget_out = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (let loop ((i 0)) (loop (+ i 1)))".into(),
            args: vec![],
            timeout_ms: Some(500),
            max_instructions: Some(3_000),
        })
        .await;
    assert_eq!(budget_out.status_code, 429);

    // 408: wall-clock timeout exceeded before instruction limit
    let timed_out = svc
        .evaluate(EvalRequest {
            profile: Some("L1-COMPUTE".into()),
            program: "(import (rnrs base)) (let loop ((i 0)) (loop (+ i 1)))".into(),
            args: vec![],
            timeout_ms: Some(10),
            max_instructions: Some(100_000_000),
        })
        .await;
    assert!(
        timed_out.status_code == 408 || timed_out.status_code == 429,
        "expected 408 or 429, got {}",
        timed_out.status_code
    );
    Ok(())
}

#[test]
fn portable_sexpr1_boundary_limits_depth_size_and_floats() {
    // Reject trailing garbage
    assert!(matches!(
        parse_portable_sexpr("1 2"),
        Err(Error::InvalidValue)
    ));
    // Reject empty input
    assert!(matches!(
        parse_portable_sexpr("   "),
        Err(Error::InvalidValue)
    ));
    // Reject payload > MAX_DATUM_WIRE_BYTES
    let huge = format!("\"{}\"", "a".repeat(MAX_DATUM_WIRE_BYTES + 10));
    assert!(matches!(parse_portable_sexpr(&huge), Err(Error::Limit)));
    // Reject depth > 64
    let mut deep = Datum::Boolean(true);
    for _ in 0..66 {
        deep = Datum::List(vec![deep], None);
    }
    assert!(validate_portable_sexpr1(&deep).is_err());
    // Reject non-finite f64 (NaN, +Inf, -Inf)
    assert!(validate_portable_sexpr1(&Datum::Number(Number::Inexact(f64::NAN))).is_err());
    assert!(validate_portable_sexpr1(&Datum::Number(Number::Inexact(f64::INFINITY))).is_err());
    assert!(validate_portable_sexpr1(&Datum::Number(Number::Inexact(f64::NEG_INFINITY))).is_err());
    // Valid finite float round-trips cleanly
    let finite = Datum::Number(Number::Inexact(3.25));
    let txt = render_portable_sexpr(&finite).unwrap();
    assert_eq!(parse_portable_sexpr(&txt).unwrap(), finite);
}

#[tokio::test]
async fn protocol_profile_v1_vs_sexpr1_enforcement() -> Result<()> {
    let f_val = Datum::Number(Number::Inexact(2.5));

    // Default PortableV1 rejects inexact float
    let host_v1 = Registry::new().build();
    let ctx_v1 = host_v1.scope(&[], end())?;
    assert!(matches!(
        ctx_v1
            .run(
                "v1",
                "(import (rnrs) (parrot actor)) (request)",
                f_val.clone()
            )
            .await,
        Err(Error::InvalidValue)
    ));

    // PortableSExpr1 accepts finite float, symbols, vectors, dotted alists
    let host_sx = Registry::new().build_with_options(
        HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
    )?;
    let ctx_sx = host_sx.scope(&[], end())?;
    let out = ctx_sx
        .run(
            "sx",
            "(import (rnrs) (parrot actor)) (list 'ok (request) '#(1 2 3))",
            f_val.clone(),
        )
        .await?;
    assert_eq!(
        out,
        Datum::List(
            vec![
                Datum::Symbol("ok".into()),
                f_val,
                Datum::Vector(vec![datum_i64(1), datum_i64(2), datum_i64(3)])
            ],
            None
        )
    );
    Ok(())
}

#[test]
fn admitted_library_set_rejects_tampered_sha256_duplicates_and_unapproved_imports() {
    let good_src = "(library (alpha (1)) (export f) (import (rnrs)) (define (f x) x))";
    let good_hash: [u8; 32] = Sha256::digest(good_src.as_bytes()).into();

    // Tampered SHA-256 -> Error::Integrity
    assert!(matches!(
        AdmittedLibrarySet::admit(
            &[LibraryMemberSpec {
                name: "alpha",
                major: 1,
                exports: &["f"],
                source: good_src,
                expected_sha256: [0u8; 32],
            }],
            &[],
        ),
        Err(Error::Integrity)
    ));

    // Duplicate library -> Error::Duplicate
    assert!(matches!(
        AdmittedLibrarySet::admit(
            &[
                LibraryMemberSpec {
                    name: "alpha",
                    major: 1,
                    exports: &["f"],
                    source: good_src,
                    expected_sha256: good_hash,
                },
                LibraryMemberSpec {
                    name: "alpha",
                    major: 1,
                    exports: &["f"],
                    source: good_src,
                    expected_sha256: good_hash,
                },
            ],
            &[],
        ),
        Err(Error::Duplicate)
    ));

    // Unapproved external import -> Error::Denied
    let evil_src = "(library (beta (1)) (export g) (import (rnrs) (secret evil)) (define (g x) x))";
    assert!(matches!(
        AdmittedLibrarySet::admit(
            &[LibraryMemberSpec {
                name: "beta",
                major: 1,
                exports: &["g"],
                source: evil_src,
                expected_sha256: Sha256::digest(evil_src.as_bytes()).into(),
            }],
            &[],
        ),
        Err(Error::Denied)
    ));
}

#[tokio::test]
async fn opaque_actor_handle_cannot_be_forged_as_string_or_stolen_across_actors() -> Result<()> {
    let mut reg_a = CapabilityRegistry::default();
    let h_a = reg_a.register(
        HandleKind::Actor,
        CapabilityPayload::ActorPath("/user/a".into()),
    )?;
    let href_a = h_a.into_host_reference()?;
    assert_eq!(
        CapabilityHandle::from_host_reference(&href_a, HandleKind::Actor)?,
        h_a
    );
    // Unwrapping an ACTOR handle as TIMER must fail
    assert!(CapabilityHandle::from_host_reference(&href_a, HandleKind::Timer).is_err());

    // Inside Scheme, `(actor-self)` is an opaque HostReference, NOT a string
    let backend = LocalActorBackend::new();
    let mut actor = SchemeActor::start(
        SchemeActorConfig {
            path: "/user/opaque-test".into(),
            ..Default::default()
        },
        backend,
        "opaque.ss",
        r#"(import (rnrs) (parrot actor))
           (define (handle-message _)
             (let ((me (actor-self)))
               (list (actor-handle? me) (string? me) (actor-path me))))"#,
    )
    .await?;
    let res = actor.deliver(Datum::Boolean(true)).await?;
    assert_eq!(
        res,
        Datum::List(
            vec![
                Datum::Boolean(true),
                Datum::Boolean(false),
                Datum::String("/user/opaque-test".into()),
            ],
            None
        )
    );
    actor.stop().await;
    Ok(())
}

#[tokio::test]
async fn config_loader_and_component_host_edge_cases() {
    // Malformed JSON rejected
    assert!(ConfigLoader::load_json("{\"a\": }").is_err());
    assert!(ConfigLoader::load_json("{\"a\": 1} trailing").is_err());
    // Empty JSON array & object work
    let empty_obj = ConfigLoader::load_json("{}").unwrap();
    let empty_arr = ConfigLoader::load_json("[]").unwrap();
    assert_ne!(empty_obj.content_sha256, empty_arr.content_sha256);

    // Component host rejects bad SHA-256 and unknown security profile
    let (host, _) = SchemeComponentHost::new_local();
    let bad_sha = SchemeComponentSpec::new("bad", "(+ 1 1)").with_sha256([1u8; 32]);
    assert!(matches!(host.deploy(bad_sha).await, Err(Error::Integrity)));

    let mut bad_prof = SchemeComponentSpec::new("badp", "(+ 1 1)");
    bad_prof.security_profile = "super-root".into();
    assert!(matches!(
        host.deploy(bad_prof).await,
        Err(Error::InvalidValue)
    ));

    // Post-drain deploy rejected
    host.drain().await;
    assert!(matches!(
        host.deploy(SchemeComponentSpec::new("late", "(+ 1 1)"))
            .await,
        Err(Error::Revoked)
    ));
}

#[test]
fn codec_traits_roundtrip_and_negative_type_checks() -> Result<()> {
    assert!(bool::from_datum(&true.to_datum()?)?);
    assert_eq!(i32::from_datum(&(-42i32).to_datum()?)?, -42);
    assert_eq!(i64::from_datum(&9_999_999i64.to_datum()?)?, 9_999_999);
    assert!((f64::from_datum(&3.5f64.to_datum()?)? - 3.5).abs() < 1e-12);
    assert!(f64::NAN.to_datum().is_err());
    assert_eq!(String::from_datum(&"hi".to_datum()?)?, "hi");
    assert_eq!(
        Vec::<u8>::from_datum(&vec![1u8, 2, 3].to_datum()?)?,
        vec![1, 2, 3]
    );
    assert_eq!(Option::<i64>::from_datum(&Some(7i64).to_datum()?)?, Some(7));
    assert_eq!(Option::<i64>::from_datum(&None::<i64>.to_datum()?)?, None);
    assert_eq!(
        Vec::<i64>::from_datum(&vec![1i64, 2, 3].to_datum()?)?,
        vec![1, 2, 3]
    );

    let mut map = BTreeMap::new();
    map.insert("a".to_string(), 1i64);
    map.insert("b".to_string(), 2i64);
    assert!(matches!(map.to_datum()?, Datum::List(rows, None) if rows.len() == 2));

    // Negative type checks
    assert!(i64::from_datum(&Datum::String("not-int".into())).is_err());
    assert!(bool::from_datum(&datum_i64(1)).is_err());
    assert!(Vec::<u8>::from_datum(&Datum::String("not-bytes".into())).is_err());
    Ok(())
}
