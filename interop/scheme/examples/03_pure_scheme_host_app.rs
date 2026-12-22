//! Example 03: Pure Scheme Host App & Declarative Manifest via `SchemeActorLauncher`
//!
//! Launches `examples/scripts/pure-scheme-app.ss` and `examples/scripts/app-manifest.sexp`
//! with zero custom Rust actor structs.

use parrot_scheme::{LauncherConfig, Result, SchemeActorLauncher, VmExecutionMode};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    // 1. Launch from pure Scheme entry file
    let cfg = LauncherConfig::from_entry_file("examples/scripts/pure-scheme-app.ss")?
        .with_mode(VmExecutionMode::Shared);
    let launcher = SchemeActorLauncher::new(cfg);
    let out = launcher.run_once_sexpr("21").await?;
    println!("[03_pure_scheme_host_app] pure-scheme-app(21) => {out}");
    assert!(out.contains("42"));

    // 2. Launch from L0 .sexp manifest file
    let manifest_cfg = LauncherConfig::from_manifest_file("examples/scripts/app-manifest.sexp")?;
    let manifest_launcher = SchemeActorLauncher::new(manifest_cfg);
    let greeting = manifest_launcher.run_once_sexpr("\"Parrot\"").await?;
    println!("[03_pure_scheme_host_app] app-manifest(\"Parrot\") => {greeting}");
    assert_eq!(greeting, "\"hello, Parrot!\"");
    Ok(())
}
