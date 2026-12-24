//! Example 01: Scheme as a Real Parrot Thread Actor Handler (`ParrotSchemeActor`)
//!
//! Spawns a stateful R6RS Scheme Actor directly inside a real Parrot `ThreadActorSystem`
//! via `system.spawn_typed`, demonstrating `actor-started!`, `handle-message`, `actor-reply`,
//! `actor-stopped!`, `Command` generation fencing, and safe `Failure` snapshots.

use parrot::prelude::*;
use parrot_scheme::{
    Command, Datum, DatumRequest, LocalActorBackend, ParrotSchemeActor, Result, SchemeActorConfig,
    Status, datum_i64,
};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let backend = LocalActorBackend::new();
    backend.register_actor("/user/audit", |msg| {
        println!("[audit] {msg:?}");
        Ok(Datum::Boolean(true))
    });

    let script = r#"
        (import (rnrs) (parrot actor))
        (define count 0)
        (define (actor-started!)
          (set! count 100)
          (actor-tell "/user/audit" "counter-online"))
        (define (handle-message msg)
          (cond
            ((string=? msg "inc")
             (set! count (+ count 1))
             (actor-reply count))
            ((string=? msg "get")
             count)
            (else
             (assertion-violation 'counter "unsupported command"))))
        (define (actor-stopped!)
          (actor-tell "/user/audit" "counter-offline"))
    "#;

    let scheme_actor = ParrotSchemeActor::start(
        SchemeActorConfig {
            path: "/user/counter".into(),
            ..Default::default()
        },
        backend,
        "counter.ss",
        script,
    )
    .await?;

    let system = start_thread(Default::default()).unwrap();
    let actor_ref = system
        .spawn_typed::<_, DatumRequest>(scheme_actor, "/user/counter")
        .await
        .unwrap();

    let v1 = actor_ref
        .ask(DatumRequest::new(Datum::String("inc".into())))
        .await
        .unwrap()?;
    let v2 = actor_ref
        .ask(DatumRequest::new(Datum::String("inc".into())))
        .await
        .unwrap()?;
    let cur = actor_ref
        .ask(DatumRequest::new(Datum::String("get".into())))
        .await
        .unwrap()?;
    println!("[01_scheme_as_actor_handler] inc -> {v1:?}, inc -> {v2:?}, get -> {cur:?}");
    assert_eq!(cur, datum_i64(102));

    // Demonstrate Command protocol + graceful Stop on a Command-typed ParrotSchemeActor
    let cmd_actor = ParrotSchemeActor::start(
        SchemeActorConfig {
            path: "/user/cmd-actor".into(),
            ..Default::default()
        },
        LocalActorBackend::new(),
        "cmd.ss",
        "(import (rnrs) (parrot actor)) (define (handle-message x) x)",
    )
    .await?;
    let cmd_ref = system
        .spawn_typed::<_, Command>(cmd_actor, "/user/cmd-actor")
        .await
        .unwrap();
    let stopped = cmd_ref.ask(Command::Stop { generation: 1 }).await.unwrap();
    assert_eq!(stopped.status, Status::Stopped);

    cmd_ref.stop().await.unwrap();
    actor_ref.stop().await.unwrap();
    close_thread(&system).await.unwrap();
    Ok(())
}
