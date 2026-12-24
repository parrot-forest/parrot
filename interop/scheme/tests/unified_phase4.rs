use parrot_scheme::{
    ActorCapabilityMask, CapabilityHandle, CapabilityPayload, CapabilityRegistry, Command, Datum,
    Error, HandleKind, HostOptions, LocalActorBackend, Number, Registry, Result, SchemeActor,
    SchemeActorConfig, Status, VmExecutionMode,
};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn int(i: i64) -> Datum {
    Datum::Number(Number::integer(i))
}

#[tokio::test]
async fn shared_mode_is_default_with_compiled_cache_and_isolated_parity() -> Result<()> {
    let script = r#"(import (rnrs) (parrot actor)) (+ (request) 10)"#;

    let reg_shared = Registry::new();
    let host_shared = reg_shared.build();
    assert_eq!(host_shared.vm_mode(), VmExecutionMode::Shared);

    let ctx = host_shared.scope(&[], end())?;
    assert_eq!(ctx.run("add10", script, int(32)).await?, int(42));
    assert_eq!(ctx.run("add10", script, int(100)).await?, int(110));
    let stats = host_shared.compiled_cache_stats();
    assert_eq!(stats.misses, 1);
    assert_eq!(stats.hits, 1);

    let reg_iso = Registry::new();
    let host_iso = reg_iso.build_with_options(HostOptions::isolated())?;
    assert_eq!(host_iso.vm_mode(), VmExecutionMode::Isolated);
    let ctx_iso = host_iso.scope(&[], end())?;
    assert_eq!(ctx_iso.run("add10", script, int(32)).await?, int(42));
    Ok(())
}

#[tokio::test]
async fn resident_scheme_actor_lifecycle_state_and_commands() -> Result<()> {
    let events = Arc::new(Mutex::new(Vec::<String>::new()));
    let backend = LocalActorBackend::new();
    let ev = events.clone();
    backend.register_actor("/user/audit", move |msg| {
        ev.lock().unwrap().push(format!("{msg:?}"));
        Ok(Datum::Boolean(true))
    });

    let script = r#"
        (import (rnrs) (parrot actor))
        (define counter 0)
        (define (actor-started!)
          (set! counter 10)
          (actor-tell "/user/audit" "started"))
        (define (handle-message msg)
          (cond
            ((string=? msg "inc")
             (set! counter (+ counter 1))
             (actor-reply counter))
            ((string=? msg "get")
             counter)
            (else
             (assertion-violation 'counter "unknown message"))))
        (define (actor-stopped!)
          (actor-tell "/user/audit" "stopped"))
    "#;

    let mut actor = SchemeActor::start(
        SchemeActorConfig {
            path: "/user/counter".into(),
            ..Default::default()
        },
        backend,
        "counter.ss",
        script,
    )
    .await?;

    assert_eq!(
        actor.deliver(Datum::String("inc".into())).await?,
        int(11)
    );
    assert_eq!(
        actor.deliver(Datum::String("inc".into())).await?,
        int(12)
    );
    assert_eq!(
        actor.deliver(Datum::String("get".into())).await?,
        int(12)
    );

    // Command protocol + stale generation + Failure snapshot safety.
    let bad = actor
        .handle_command(Command::Deliver {
            generation: 1,
            message: Datum::String("boom".into()),
            sender: Some("/user/caller".into()),
            reply_to: None,
            trace_id: Some("trace-1".into()),
        })
        .await;
    assert_eq!(bad.status, Status::Failed);
    let failure = bad.error.expect("safe failure snapshot");
    assert!(failure.message.contains("unknown message"));

    let stale = actor
        .handle_command(Command::Deliver {
            generation: 1,
            message: Datum::String("get".into()),
            sender: None,
            reply_to: None,
            trace_id: None,
        })
        .await;
    assert_eq!(stale.status, Status::Stale);

    let stopped = actor.stop().await;
    assert_eq!(stopped.status, Status::Stopped);
    assert!(actor.is_stopped());

    let log = events.lock().unwrap();
    assert_eq!(log.len(), 2);
    assert!(log[0].contains("started"));
    assert!(log[1].contains("stopped"));
    Ok(())
}

#[tokio::test]
async fn all_23_parrot_actor_primitives_and_guard_error_recovery() -> Result<()> {
    let backend = LocalActorBackend::new();
    backend.register_actor("/user/worker", |msg| {
        if let Datum::Number(n) = msg {
            let v = i64::try_from(n.as_integer().unwrap()).unwrap();
            Ok(Datum::Number(Number::integer(v * 2)))
        } else {
            Ok(msg)
        }
    });
    backend.register_remote("parrot://node-b/user/remote-calc", |msg| {
        if let Datum::Number(n) = msg {
            let v = i64::try_from(n.as_integer().unwrap()).unwrap();
            Ok(Datum::Number(Number::integer(v + 100)))
        } else {
            Ok(msg)
        }
    });

    let script = r#"
        (import (rnrs) (parrot actor))
        (define (handle-message msg)
          (let* ((me (actor-self))
                 (snd (message-sender))
                 (rto (message-reply-to))
                 (trc (trace-context))
                 (caps (actor-capabilities))
                 (found-worker (actor-lookup "/user/worker"))
                 (ask-res (actor-ask found-worker 21 500))
                 (tell-ok (actor-tell found-worker "ping"))
                 (fwd-ok (actor-forward found-worker "fwd"))
                 (child (actor-spawn "ephemeral" "(+ 1 1)"))
                 (watch-ok (actor-watch child))
                 (stop-ok (actor-stop child))
                 (t1 (schedule-once 5 "/user/worker" "tick1"))
                 (t2 (schedule-periodic 5 10 "/user/worker" "tick2"))
                 (cancel-ok (schedule-cancel t2))
                 (reg-ok (receptionist-register "calc-svc" found-worker))
                 (svcs (receptionist-find "calc-svc"))
                 (rem-ref (parrot-lookup "parrot://node-b/user/remote-calc"))
                 (rem-tell (parrot-tell rem-ref 1))
                 (rem-ask (parrot-ask rem-ref 7 500))
                 (rem-del (parrot-deliver "parrot://node-b/user/remote-calc" #vu8(1 2 3) "application/vnd.parrot.wire+datum"))
                 ;; Recoverable error caught by Scheme guard!
                 (caught (guard (ex (#t "recovered"))
                           (actor-ask "/user/does-not-exist" 1))))
            (list
              (and (actor-handle? me)
                   (not (string? me))
                   (string=? (actor-path me) "/user/orchestrator")
                   (actor-local? me))
              snd
              rto
              trc
              (> caps 0)
              ask-res
              tell-ok
              fwd-ok
              watch-ok
              stop-ok
              (string? t1)
              cancel-ok
              reg-ok
              (length svcs)
              rem-tell
              rem-ask
              rem-del
              caught
              msg)))
    "#;

    let mut actor = SchemeActor::start(
        SchemeActorConfig {
            path: "/user/orchestrator".into(),
            recoverable_errors: true,
            ..Default::default()
        },
        backend.clone(),
        "orchestrator.ss",
        script,
    )
    .await?;

    let reply = actor
        .deliver_with_context(
            Datum::String("hello".into()),
            Some("/user/client".into()),
            Some("/user/reply-box".into()),
            Some("00-abc-def-01".into()),
        )
        .await;
    assert_eq!(reply.status, Status::Succeeded, "err: {:?}", reply.error);
    let expected = Datum::List(
        vec![
            Datum::Boolean(true),
            Datum::String("/user/client".into()),
            Datum::String("/user/reply-box".into()),
            Datum::String("00-abc-def-01".into()),
            Datum::Boolean(true),
            int(42),
            Datum::Boolean(true),
            Datum::Boolean(true),
            Datum::Boolean(true),
            Datum::Boolean(true),
            Datum::Boolean(true),
            Datum::Boolean(true),
            Datum::Boolean(true),
            int(1),
            Datum::Boolean(true),
            int(107),
            Datum::Boolean(true),
            Datum::String("recovered".into()),
            Datum::String("hello".into()),
        ],
        None,
    );
    assert_eq!(reply.datum, Some(expected));
    assert_eq!(backend.delivered_messages().len(), 1);
    actor.stop().await;
    Ok(())
}

#[tokio::test]
async fn host_bridge_recoverable_errors_and_capability_gating() -> Result<()> {
    let mut reg = Registry::new();
    reg.function("demo.ok/v1", |_| Ok(int(7)))?;
    let host = reg.build_with_options(
        HostOptions::default()
            .with_recoverable_errors(true)
            .with_capabilities(ActorCapabilityMask::DEFAULT_BRIDGE),
    )?;
    let ctx = host.scope(&["demo.ok/v1"], end())?;

    // Calling a denied operation is caught by Scheme (guard ...) when recoverable_errors=true.
    let res = ctx
        .run(
            "guard-demo",
            r#"(import (rnrs) (parrot component))
               (guard (ex (#t "fallback"))
                 (component-call "demo.missing/v1" 1))"#,
            Datum::Boolean(false),
        )
        .await?;
    assert_eq!(res, Datum::String("fallback".into()));

    // Calling an unauthorized capability (parrot-lookup without PARROT_REMOTE) fails with security error.
    let cap_err = ctx
        .run(
            "cap-denied",
            r#"(import (rnrs) (parrot actor))
               (parrot-lookup "parrot://node/user/a")"#,
            Datum::Boolean(false),
        )
        .await;
    assert!(matches!(cap_err, Err(Error::Scheme(e)) if e.message.contains("security:capability-denied")));
    Ok(())
}

#[test]
fn capability_registry_validates_owner_kind_generation_and_retirement() {
    let mut reg1 = CapabilityRegistry::default();
    let mut reg2 = CapabilityRegistry::default();

    let h = reg1
        .register(
            HandleKind::Actor,
            CapabilityPayload::ActorPath("/user/a".into()),
        )
        .unwrap();
    let token = h.encode();
    let decoded = CapabilityHandle::decode(&token).unwrap();
    assert_eq!(decoded, h);

    // Valid resolution
    assert!(matches!(
        reg1.resolve(decoded, HandleKind::Actor),
        Ok(CapabilityPayload::ActorPath(p)) if p == "/user/a"
    ));
    // Wrong kind rejected
    assert!(matches!(
        reg1.resolve(decoded, HandleKind::Timer),
        Err(Error::InvalidValue)
    ));
    // Cross-actor / foreign owner rejected
    assert!(matches!(
        reg2.resolve(decoded, HandleKind::Actor),
        Err(Error::Denied)
    ));
    // Forged string rejected
    assert!(matches!(
        CapabilityHandle::decode("cap:actor:bad"),
        Err(Error::InvalidValue)
    ));
    // Retirement invalidates all handles and bumps generation
    let prev_gen = reg1.generation();
    assert_eq!(reg1.retire_all(), 1);
    assert_eq!(reg1.generation(), prev_gen + 1);
    assert!(matches!(
        reg1.resolve(decoded, HandleKind::Actor),
        Err(Error::Revoked)
    ));
    let _ = reg2.retire_all();
}
