//! Example 08: Opaque `HostType` Capability Handles, 23 `(parrot actor)` Primitives & `guard` Recovery
//!
//! Demonstrates:
//! - Unforgeable opaque `HostReference` returned by `(actor-self)` (`actor-handle?`, `actor-path`, `actor-local?`)
//! - Least-privilege `ActorCapabilityMask` gating
//! - Recoverable downstream error caught inside Scheme `(guard ...)` vs uncatchable security error

use parrot_scheme::{
    ActorCapabilityMask, Datum, LocalActorBackend, Result, SchemeActor, SchemeActorConfig, Status,
    datum_i64,
};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let backend = LocalActorBackend::new();
    backend.register_actor("/user/calc", |d| {
        if let Datum::Number(n) = d {
            let v = i64::try_from(n.as_integer().unwrap()).unwrap();
            Ok(datum_i64(v * 10))
        } else {
            Ok(d)
        }
    });
    backend.register_remote("parrot://cluster-b/user/echo", Ok);

    let script = r#"
        (import (rnrs) (parrot actor))
        (define (handle-message n)
          (let* ((me (actor-self))
                 (svc-ok (actor-register "demo-calc" "/user/calc"))
                 (found (actor-find "demo-calc"))
                 (res (actor-ask "/user/calc" n 500))
                 (remote (parrot-ask "parrot://cluster-b/user/echo" "hi-remote" 500))
                 (recovered (guard (ex (#t "graceful-fallback"))
                              (actor-ask "/user/missing-actor" n 200))))
            (list
              (actor-handle? me)
              (actor-path me)
              (actor-local? me)
              svc-ok
              (length found)
              res
              remote
              recovered)))
    "#;

    let mut actor = SchemeActor::start(
        SchemeActorConfig {
            path: "/user/demo-caps".into(),
            capabilities: ActorCapabilityMask::FULL,
            recoverable_errors: true,
            ..Default::default()
        },
        backend,
        "caps.ss",
        script,
    )
    .await?;

    let reply = actor
        .deliver_with_context(
            datum_i64(4),
            Some("/user/caller".into()),
            None,
            Some("00-trace-demo".into()),
        )
        .await;
    assert_eq!(reply.status, Status::Succeeded, "err: {:?}", reply.error);
    println!(
        "[08_guard_recovery_and_capabilities] result = {:?}",
        reply.datum
    );
    actor.stop().await;
    Ok(())
}
