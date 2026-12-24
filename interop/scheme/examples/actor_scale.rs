use parrot_scheme::{
    Datum, HostOptions, LocalActorBackend, Registry, SchemeActor, SchemeActorConfig,
    VmExecutionMode, datum_i64, default_shared_template,
};
use std::{
    process::Command,
    time::{Duration, Instant},
};

fn current_rss_kib() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let scale_actors: usize = std::env::var("SCALE_ACTORS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);

    // 1. Ephemeral request throughput: Isolated vs Shared+CompiledCache
    let script = r#"(import (rnrs) (parrot actor)) (+ (request) 1)"#;
    let deadline = Instant::now() + Duration::from_secs(60);

    let host_iso = Registry::new()
        .build_with_options(HostOptions::isolated())
        .unwrap();
    let ctx_iso = host_iso.scope(&[], deadline).unwrap();
    let iso_iters = 20;
    let t_iso = Instant::now();
    for i in 0..iso_iters {
        let out = ctx_iso.run("inc", script, datum_i64(i)).await.unwrap();
        assert_eq!(out, datum_i64(i + 1));
    }
    let iso_elapsed = t_iso.elapsed();
    let iso_per_req = iso_elapsed / iso_iters as u32;

    let host_shr = Registry::new().build();
    let ctx_shr = host_shr.scope(&[], deadline).unwrap();
    // Warm up compiled cache once
    assert_eq!(
        ctx_shr.run("inc", script, datum_i64(0)).await.unwrap(),
        datum_i64(1)
    );
    let shr_iters = 2_000;
    let t_shr = Instant::now();
    for i in 0..shr_iters {
        let out = ctx_shr.run("inc", script, datum_i64(i)).await.unwrap();
        assert_eq!(out, datum_i64(i + 1));
    }
    let shr_elapsed = t_shr.elapsed();
    let shr_per_req = shr_elapsed / shr_iters as u32;
    let speedup = iso_per_req.as_secs_f64() / shr_per_req.as_secs_f64().max(1e-9);
    let shr_ops_sec = shr_iters as f64 / shr_elapsed.as_secs_f64();

    println!("=== Ephemeral Request Benchmark (Parrot Bridge) ===");
    println!("Isolated : {:?}/req ({} iters)", iso_per_req, iso_iters);
    println!(
        "Shared   : {:?}/req ({} iters, {:.0} req/s, {:.1}x speedup, cache={:?})",
        shr_per_req,
        shr_iters,
        shr_ops_sec,
        speedup,
        host_shr.compiled_cache_stats()
    );

    // 2. Resident stateful SchemeActor density benchmark (Shared VmTemplate)
    let template = default_shared_template().unwrap();
    let backend = LocalActorBackend::new();
    let rss_before = current_rss_kib().unwrap_or(0);

    let t_spawn = Instant::now();
    let mut actors = Vec::with_capacity(scale_actors);
    for i in 0..scale_actors {
        let cfg = SchemeActorConfig {
            path: format!("/user/actor-{i}"),
            mode: VmExecutionMode::Shared,
            template: Some(template.clone()),
            ..Default::default()
        };
        let actor = SchemeActor::new_uninitialized(cfg, backend.clone()).unwrap();
        actors.push(actor);
    }
    let spawn_elapsed = t_spawn.elapsed();
    let rss_after = current_rss_kib().unwrap_or(0);
    let rss_delta_kib = rss_after.saturating_sub(rss_before);
    let kib_per_actor = rss_delta_kib as f64 / scale_actors.max(1) as f64;

    println!("\n=== Resident SchemeActor Density Benchmark (Shared Mode) ===");
    println!(
        "Live actors : {} created in {:?} ({:.2} µs/actor)",
        actors.len(),
        spawn_elapsed,
        spawn_elapsed.as_secs_f64() * 1e6 / actors.len() as f64
    );
    println!(
        "RSS before  : {} KiB | RSS after: {} KiB | Delta: {} KiB ({:.2} KiB/actor)",
        rss_before, rss_after, rss_delta_kib, kib_per_actor
    );

    // Spot-check first and last actors are fully functional & isolated
    let actor_src = r#"(import (rnrs) (parrot actor)) (define (handle-message x) (+ x 100))"#;
    let r0 = actors[0]
        .handle_command(parrot_scheme::Command::Execute {
            generation: 1,
            name: "init".into(),
            source: actor_src.into(),
        })
        .await;
    assert_eq!(r0.status, parrot_scheme::Status::Succeeded);
    assert_eq!(
        actors[0].deliver(datum_i64(5)).await.unwrap(),
        datum_i64(105)
    );

    let last = actors.len() - 1;
    let rn = actors[last]
        .handle_command(parrot_scheme::Command::Execute {
            generation: 1,
            name: "init".into(),
            source: actor_src.into(),
        })
        .await;
    assert_eq!(rn.status, parrot_scheme::Status::Succeeded);
    assert_eq!(
        actors[last].deliver(datum_i64(7)).await.unwrap(),
        datum_i64(107)
    );
    let _ = Datum::Boolean(true);
}
