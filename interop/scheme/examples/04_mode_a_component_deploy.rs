//! Example 04: Mode A Declarative Component Deployment, Atomic Upgrade & Graceful Drain
//!
//! Deploys Scheme service components from L0 `.sexp` and L1 `.ss` manifests into
//! `SchemeComponentHost`, performs SHA-256 verified blue-green hot replacement, and drains.

use parrot_scheme::{ConfigLoader, Datum, Result, SchemeComponentHost, SchemeComponentSpec};
use sha2::{Digest, Sha256};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let l0_manifest = r#"
        ((name . "router")
         (path . "/user/router")
         (mode . "shared")
         (security . "trusted")
         (timeoutMs . 2000)
         (source . "(import (rnrs) (parrot actor))
                    (define (handle-message region)
                      (if (string=? region \"eu\") \"cluster-eu-v1\" \"cluster-us-v1\"))"))
    "#;
    let loaded = ConfigLoader::load_l0_sexp(l0_manifest)?;
    let spec_v1 = SchemeComponentSpec::from_loaded_config(&loaded)?;

    let (host, _backend) = SchemeComponentHost::new_local();
    host.deploy(spec_v1).await?;
    println!(
        "[04_mode_a] ready components = {:?}",
        host.ready_components().await
    );

    let r1 = host
        .deliver("/user/router", Datum::String("eu".into()))
        .await?;
    println!("[04_mode_a] v1 route(eu) = {r1:?}");
    assert_eq!(r1, Datum::String("cluster-eu-v1".into()));

    // Blue-green atomic upgrade to v2 with SHA-256 integrity verification
    let v2_source = r#"(import (rnrs) (parrot actor))
                       (define (handle-message region)
                         (if (string=? region "eu") "cluster-eu-v2" "cluster-us-v2"))"#;
    let spec_v2 = SchemeComponentSpec::new("router", v2_source)
        .with_sha256(Sha256::digest(v2_source.as_bytes()).into());
    host.deploy(spec_v2).await?;

    let r2 = host
        .deliver("/user/router", Datum::String("eu".into()))
        .await?;
    println!("[04_mode_a] v2 route(eu) = {r2:?}");
    assert_eq!(r2, Datum::String("cluster-eu-v2".into()));

    let drained = host.drain().await;
    println!("[04_mode_a] drained {drained} component(s) cleanly");
    Ok(())
}
