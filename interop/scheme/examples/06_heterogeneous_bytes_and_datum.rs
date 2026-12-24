//! Example 06: Heterogeneous `bytes_actor` (Wasm / Dylib / Remote) + S-Expr 1.0 `+datum`
//!
//! Demonstrates bridging opaque binary actors via `Registry::bytes_actor`, enabling
//! `ProtocolProfile::PortableSExpr1` (f64, symbols, vectors, dotted alists), and round-tripping
//! the shared cross-language `golden-vectors.sexp`.

use parrot_scheme::{
    Datum, HostOptions, ProtocolProfile, Registry, Result, alist_get, parse_portable_sexpr,
    render_portable_sexpr,
};
use std::time::{Duration, Instant};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    // 1. Round-trip shared cross-language Parrot S-Expr 1.0 golden vectors
    let raw = std::fs::read_to_string("../golden-vectors.sexp")
        .expect("run from parrot/interop/scheme directory");
    let golden = parse_portable_sexpr(&raw)?;
    let spec = alist_get(&golden, "spec").cloned();
    let rendered = render_portable_sexpr(&golden)?;
    assert_eq!(parse_portable_sexpr(&rendered)?, golden);
    println!(
        "[06_bytes_and_datum] golden-vectors spec = {spec:?}, len = {} B",
        rendered.len()
    );

    // 2. Register heterogeneous Wasm/Dylib/Remote binary actor via `bytes_actor`
    let mut reg = Registry::new();
    reg.bytes_actor("wasm.checksum/v1", |bytes| async move {
        let xor = bytes.iter().fold(0u8, |acc, b| acc ^ b);
        Ok(vec![xor, bytes.len() as u8])
    })?;

    let host = reg.build_with_options(
        HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
    )?;
    let ctx = host.scope(
        &["wasm.checksum/v1"],
        Instant::now() + Duration::from_secs(5),
    )?;

    let out = ctx
        .run(
            "call-wasm",
            r#"(import (rnrs) (parrot actor))
               (let ((res (actor-ask "wasm.checksum/v1" #vu8(10 20 30))))
                 `((spec . parrot-sexpr-1.0)
                   (ratio . 3.14)
                   (checksum . ,res)))"#,
            Datum::Boolean(false),
        )
        .await?;
    println!(
        "[06_bytes_and_datum] PortableSExpr1 result = {}",
        render_portable_sexpr(&out)?
    );
    Ok(())
}
