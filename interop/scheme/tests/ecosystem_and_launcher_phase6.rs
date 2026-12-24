use parrot_scheme::{
    AdmittedLibrarySet, ConfigLoader, Datum, Error, HostOptions, LauncherConfig, LibraryMemberSpec,
    NativeFunction, NativeLibrary, Registry, Result, SchemeActorLauncher, SchemeComponentHost,
    SchemeComponentSpec, VmExecutionMode, datum_i64,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    process::Command as ProcessCommand,
    time::{Duration, Instant},
};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test]
async fn mode_b_multi_library_composition_with_domain_native_lib_and_multi_arg() -> Result<()> {
    // 1. Custom domain NativeLibrary (e.g. Merak / domain extension)
    let mut native_fns = BTreeMap::new();
    native_fns.insert(
        "domain-bonus".to_string(),
        NativeFunction::new(1, 1, |ctx, args| {
            let v: i64 = ctx.write(&args[0])?.parse().unwrap();
            Ok(vec![ctx.integer(v + 5)?])
        })?,
    );
    let domain_lib = NativeLibrary::new("domain ext", vec![1], native_fns)?;

    // 2. Two mutually composed R6RS libraries: (pricing (1)) imports (mathcore (1)) + (domain ext)
    let math_src = r#"(library (mathcore (1))
        (export add-mul)
        (import (rnrs))
        (define (add-mul a b c) (+ (* a b) c)))"#;
    let pricing_src = r#"(library (pricing (1))
        (export quote-total)
        (import (rnrs) (mathcore (1)) (domain ext))
        (define (quote-total qty price fee)
          (domain-bonus (add-mul qty price fee))))"#;

    let set = AdmittedLibrarySet::admit(
        &[
            LibraryMemberSpec {
                name: "mathcore",
                major: 1,
                exports: &["add-mul"],
                source: math_src,
                expected_sha256: Sha256::digest(math_src.as_bytes()).into(),
            },
            LibraryMemberSpec {
                name: "pricing",
                major: 1,
                exports: &["quote-total"],
                source: pricing_src,
                expected_sha256: Sha256::digest(pricing_src.as_bytes()).into(),
            },
        ],
        &[&["domain", "ext"]],
    )?;

    let ready = set
        .initialize(std::slice::from_ref(&domain_lib), end())
        .await?;
    assert_eq!(ready.library_count(), 2);
    assert_eq!(ready.admitted_native_count(), 1);

    let mut reg = Registry::new();
    reg.procedure_multi("pricing.quote/v1", &ready, "pricing", "quote-total", &[])?;
    let host = reg.build_with_options(HostOptions::default().with_native_library(domain_lib))?;
    let ctx = host.scope(&["pricing.quote/v1"], end())?;

    // (3 * 10 + 7) + bonus(5) = 42
    let out = ctx
        .invoke(
            "pricing.quote/v1",
            Datum::List(vec![datum_i64(3), datum_i64(10), datum_i64(7)], None),
        )
        .await?;
    assert_eq!(out, datum_i64(42));
    Ok(())
}

#[tokio::test]
async fn bytes_actor_bridges_heterogeneous_wasm_dylib_remote_payloads() -> Result<()> {
    let mut reg = Registry::new();
    reg.bytes_actor("wasm.echo/v1", |mut bytes| async move {
        bytes.reverse();
        Ok(bytes)
    })?;
    let host = reg.build();
    let ctx = host.scope(&["wasm.echo/v1"], end())?;
    let res = ctx
        .run(
            "call-bytes",
            r#"(import (rnrs) (parrot actor))
               (actor-ask "wasm.echo/v1" #vu8(1 2 3 4))"#,
            Datum::Boolean(false),
        )
        .await?;
    assert_eq!(res, Datum::Bytevector(vec![4, 3, 2, 1]));
    Ok(())
}

#[tokio::test]
async fn mode_a_declarative_component_host_deploy_upgrade_and_drain() -> Result<()> {
    let manifest_sexp = r#"
        ((name . "greeter")
         (path . "/user/greeter")
         (mode . "shared")
         (security . "trusted")
         (timeoutMs . 2000)
         (source . "(import (rnrs) (parrot actor)) (define (handle-message msg) (string-append \"v1:\" msg))"))
    "#;
    let loaded = ConfigLoader::load_l0_sexp(manifest_sexp)?;
    let spec_v1 = SchemeComponentSpec::from_loaded_config(&loaded)?;

    let (host, _backend) = SchemeComponentHost::new_local();
    let path = host.deploy(spec_v1).await?;
    assert_eq!(path, "/user/greeter");
    assert_eq!(host.ready_components().await, vec!["/user/greeter"]);

    let r1 = host
        .deliver("/user/greeter", Datum::String("alice".into()))
        .await?;
    assert_eq!(r1, Datum::String("v1:alice".into()));

    // Atomic blue-green upgrade to v2 with SHA-256 verification
    let v2_src =
        r#"(import (rnrs) (parrot actor)) (define (handle-message msg) (string-append "v2:" msg))"#;
    let spec_v2 = SchemeComponentSpec::new("greeter", v2_src)
        .with_sha256(Sha256::digest(v2_src.as_bytes()).into());
    host.deploy(spec_v2).await?;

    let r2 = host
        .deliver("/user/greeter", Datum::String("bob".into()))
        .await?;
    assert_eq!(r2, Datum::String("v2:bob".into()));

    // Graceful drain stops component and rejects new deliveries
    assert_eq!(host.drain().await, 1);
    assert!(matches!(
        host.deliver("/user/greeter", Datum::String("late".into()))
            .await,
        Err(Error::Revoked)
    ));
    Ok(())
}

#[tokio::test]
async fn zero_rust_launcher_and_cli_binary_end_to_end() -> Result<()> {
    // 1. In-process Rust+Scheme hybrid launcher
    let src = r#"
        (import (rnrs) (parrot actor))
        (define (handle-message msg)
          (+ (actor-ask "/user/rust-adder" msg) 1))
    "#;
    let launcher = SchemeActorLauncher::new(
        LauncherConfig::from_source("hybrid", src).with_mode(VmExecutionMode::Shared),
    );
    launcher.backend().register_actor("/user/rust-adder", |d| {
        if let Datum::Number(n) = d {
            let v = i64::try_from(n.as_integer().unwrap()).unwrap();
            Ok(datum_i64(v + 40))
        } else {
            Err(Error::InvalidValue)
        }
    });
    assert_eq!(launcher.run_once(datum_i64(1)).await?, datum_i64(42));

    // 2. Zero-Rust CLI binary `parrot-scheme-host --entry ... --deliver ...`
    let tmp_dir = std::env::temp_dir();
    let script_path = tmp_dir.join(format!("parrot_scheme_cli_{}.ss", std::process::id()));
    std::fs::write(
        &script_path,
        r#"(import (rnrs) (parrot actor)) (define (handle-message x) (* x 2))"#,
    )
    .expect("write temp scheme script");

    let bin = env!("CARGO_BIN_EXE_parrot-scheme-host");
    let output = ProcessCommand::new(bin)
        .args([
            "--entry",
            script_path.to_str().unwrap(),
            "--mode",
            "shared",
            "--deliver",
            "21",
        ])
        .output()
        .expect("run parrot-scheme-host");
    let _ = std::fs::remove_file(&script_path);
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "42");
    Ok(())
}
