//! Example 05: Mode B Closed Multi-Library Composition + Domain NativeLibraries
//!
//! Demonstrates composing multiple R6RS `.sls` libraries (`(mathcore (1))` + `(workflow (1))`)
//! together with two injected domain `NativeLibrary` modules simulating `(merak graph)` and
//! `(merak fsm)`, exposed as a multi-argument `Registry::procedure_multi` capability.

use parrot_scheme::{
    AdmittedLibrarySet, Datum, HostOptions, LibraryMemberSpec, NativeFunction, NativeLibrary,
    Registry, Result, datum_i64,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    // Simulated Rust domain library #1: (merak graph)
    let mut graph_fns = BTreeMap::new();
    graph_fns.insert(
        "graph-score".into(),
        NativeFunction::new(2, 2, |ctx, args| {
            let a: i64 = ctx.write(&args[0])?.parse().unwrap();
            let b: i64 = ctx.write(&args[1])?.parse().unwrap();
            Ok(vec![ctx.integer(a * 10 + b)?])
        })?,
    );
    let merak_graph = NativeLibrary::new("merak graph", vec![1], graph_fns)?;

    // Simulated Rust domain library #2: (merak fsm)
    let mut fsm_fns = BTreeMap::new();
    fsm_fns.insert(
        "fsm-transition".into(),
        NativeFunction::new(1, 1, |ctx, args| {
            let score: i64 = ctx.write(&args[0])?.parse().unwrap();
            let state = if score >= 50 { "APPROVED" } else { "REVIEW" };
            Ok(vec![ctx.import(&Datum::String(state.into()))?])
        })?,
    );
    let merak_fsm = NativeLibrary::new("merak fsm", vec![1], fsm_fns)?;

    let math_src = r#"(library (mathcore (1))
        (export clamp-score)
        (import (rnrs))
        (define (clamp-score x) (if (> x 100) 100 x)))"#;

    let wf_src = r#"(library (workflow (1))
        (export evaluate-order)
        (import (rnrs) (mathcore (1)) (merak graph) (merak fsm))
        (define (evaluate-order tier weight)
          (let ((s (clamp-score (graph-score tier weight))))
            (list (list "score" s)
                  (list "decision" (fsm-transition s))))))"#;

    let set = AdmittedLibrarySet::admit(
        &[
            LibraryMemberSpec {
                name: "mathcore",
                major: 1,
                exports: &["clamp-score"],
                source: math_src,
                expected_sha256: Sha256::digest(math_src.as_bytes()).into(),
            },
            LibraryMemberSpec {
                name: "workflow",
                major: 1,
                exports: &["evaluate-order"],
                source: wf_src,
                expected_sha256: Sha256::digest(wf_src.as_bytes()).into(),
            },
        ],
        &[&["merak", "graph"], &["merak", "fsm"]],
    )?;

    let deadline = Instant::now() + Duration::from_secs(10);
    let ready = set
        .initialize(&[merak_graph.clone(), merak_fsm.clone()], deadline)
        .await?;

    let mut reg = Registry::new();
    reg.procedure_multi(
        "workflow.eval/v1",
        &ready,
        "workflow",
        "evaluate-order",
        &[],
    )?;
    let host = reg.build_with_options(
        HostOptions::default()
            .with_native_library(merak_graph)
            .with_native_library(merak_fsm),
    )?;
    let ctx = host.scope(&["workflow.eval/v1"], deadline)?;

    let decision = ctx
        .invoke(
            "workflow.eval/v1",
            Datum::List(vec![datum_i64(6), datum_i64(5)], None),
        )
        .await?;
    println!("[05_mode_b_multi_library_domain] evaluate-order(6, 5) => {decision:?}");
    Ok(())
}
