use parrot::prelude::*;
use parrot_scheme::{
    Command, Datum, DatumRequest, FromDatum, HasSchema, LocalActorBackend, ParrotSchemeActor,
    ParrotSystemBackend, Result, Schema, SchemeActorConfig, Status, ToDatum, datum_i64,
};

#[derive(Clone, Debug)]
pub struct MultiplyBy(i64);
impl Message for MultiplyBy {
    type Result = i64;
}
impl FromDatum for MultiplyBy {
    fn from_datum(datum: &Datum) -> Result<Self> {
        Ok(Self(i64::from_datum(datum)?))
    }
}
impl ToDatum for MultiplyBy {
    fn to_datum(&self) -> Result<Datum> {
        self.0.to_datum()
    }
}
impl HasSchema for MultiplyBy {
    fn schema() -> Schema {
        Schema::I64
    }
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(MultiplyBy))]
struct RustMultiplier(i64);

impl TypedReceive<MultiplyBy> for RustMultiplier {
    fn receive_typed(&mut self, MultiplyBy(v): MultiplyBy) -> BoxedFuture<'_, ActorResult<i64>> {
        let factor = self.0;
        Box::pin(async move { Ok(v * factor) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_thread_system_hosts_stateful_scheme_actor_under_concurrent_asks() -> Result<()> {
    let backend = LocalActorBackend::new();
    let script = r#"
        (import (rnrs) (parrot actor))
        (define total 0)
        (define (handle-message delta)
          (set! total (+ total delta))
          total)
    "#;
    let actor = ParrotSchemeActor::start(
        SchemeActorConfig {
            path: "/user/sum".into(),
            ..Default::default()
        },
        backend,
        "sum.ss",
        script,
    )
    .await?;

    let system = start_thread(Default::default()).unwrap();
    let actor_ref = system
        .spawn_typed::<_, DatumRequest>(actor, "/user/sum")
        .await
        .unwrap();

    // Fire 50 concurrent asks (each adding 1..=50)
    let mut futs = Vec::new();
    for i in 1..=50 {
        let r = actor_ref.clone();
        futs.push(tokio::spawn(async move {
            r.ask(DatumRequest::new(datum_i64(i))).await.unwrap()
        }));
    }
    for f in futs {
        let res = f.await.unwrap()?;
        assert!(matches!(res, Datum::Number(_)));
    }

    // Final sum must equal 50*51/2 = 1275 + 0
    let final_val = actor_ref
        .ask(DatumRequest::new(datum_i64(0)))
        .await
        .unwrap()?;
    assert_eq!(final_val, datum_i64(1275));

    actor_ref.stop().await.unwrap();
    close_thread(&system).await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_thread_system_rust_scheme_rust_bidirectional_loop() -> Result<()> {
    let system = start_thread(Default::default()).unwrap();
    let rust_actor = system
        .spawn_typed::<_, MultiplyBy>(RustMultiplier(3), "/user/mul3")
        .await
        .unwrap();

    let backend = ParrotSystemBackend::new();
    backend.bind_typed_actor("/user/mul3", rust_actor.clone());

    let scheme_src = r#"
        (import (rnrs) (parrot actor))
        (define (handle-message x)
          (let ((tripled (actor-ask "/user/mul3" x 1000)))
            (+ tripled 2)))
    "#;
    let scheme_actor = ParrotSchemeActor::start(
        SchemeActorConfig {
            path: "/user/pipeline".into(),
            ..Default::default()
        },
        backend,
        "pipeline.ss",
        scheme_src,
    )
    .await?;
    let pipe_ref = system
        .spawn_typed::<_, DatumRequest>(scheme_actor, "/user/pipeline")
        .await
        .unwrap();

    // (10 * 3) + 2 = 32
    let ans = pipe_ref
        .ask(DatumRequest::new(datum_i64(10)).with_trace_id("trace-real-thread"))
        .await
        .unwrap()?;
    assert_eq!(ans, datum_i64(32));

    // Also test Command protocol & failure isolation on a Command-typed real Thread actor
    let cmd_actor = ParrotSchemeActor::start(
        SchemeActorConfig {
            path: "/user/cmd-pipeline".into(),
            ..Default::default()
        },
        LocalActorBackend::new(),
        "cmd-pipe.ss",
        "(import (rnrs) (parrot actor)) (define (handle-message x) x)",
    )
    .await?;
    let cmd_ref = system
        .spawn_typed::<_, Command>(cmd_actor, "/user/cmd-pipeline")
        .await
        .unwrap();
    let bad = cmd_ref
        .ask(Command::Execute {
            generation: 1,
            name: "bad.ss".into(),
            source: "(assertion-violation 'test \"safe-boom\")".into(),
        })
        .await
        .unwrap();
    assert_eq!(bad.status, Status::Failed);
    assert!(bad.error.unwrap().message.contains("safe-boom"));

    // Stale generation rejected
    let stale = cmd_ref
        .ask(Command::Execute {
            generation: 1,
            name: "stale.ss".into(),
            source: "(+ 1 1)".into(),
        })
        .await
        .unwrap();
    assert_eq!(stale.status, Status::Stale);

    // Stop cleanly
    let stop = cmd_ref.ask(Command::Stop { generation: 2 }).await.unwrap();
    assert_eq!(stop.status, Status::Stopped);

    cmd_ref.stop().await.unwrap();
    pipe_ref.stop().await.unwrap();
    rust_actor.stop().await.unwrap();
    close_thread(&system).await.unwrap();
    Ok(())
}

#[test]
fn real_actix_system_hosts_parrot_scheme_actor_and_rust_actor() {
    actix::System::new().block_on(async {
        let system = std::sync::Arc::new(
            parrot::actix::ActixActorSystem::with_settings(Default::default())
                .await
                .unwrap(),
        );
        let rust_actor = system
            .spawn_typed::<_, MultiplyBy>(RustMultiplier(5), "/user/actix-mul5")
            .await
            .unwrap();

        let backend = ParrotSystemBackend::new();
        backend.bind_typed_actor("/user/actix-mul5", rust_actor.clone());

        let scheme_actor = ParrotSchemeActor::start(
            SchemeActorConfig {
                path: "/user/actix-scheme".into(),
                ..Default::default()
            },
            backend,
            "actix.ss",
            r#"(import (rnrs) (parrot actor)) (define (handle-message x) (+ (actor-ask "/user/actix-mul5" x 1000) 7))"#,
        )
        .await
        .unwrap();

        let scheme_ref = system
            .spawn_typed::<_, DatumRequest>(scheme_actor, "/user/actix-scheme")
            .await
            .unwrap();

        // (7 * 5) + 7 = 42
        let ans = scheme_ref
            .ask(DatumRequest::new(datum_i64(7)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ans, datum_i64(42));

        scheme_ref.stop().await.unwrap();
        rust_actor.stop().await.unwrap();
        system.as_ref().clone().shutdown().await.unwrap();
    });
}
