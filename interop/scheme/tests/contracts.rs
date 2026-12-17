use parrot::thread::ThreadActorSystem;
use parrot_api::{
    Message, ParrotTypedActor, TypedReceive,
    types::{ActorResult, BoxedFuture},
};
use parrot_scheme::{Datum, Error, Number, Registry, Result};
use std::time::{Duration, Instant};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn num(v: i64) -> Datum {
    Datum::Number(Number::integer(v))
}
fn int(v: Datum) -> Result<i64> {
    let Datum::Number(n) = v else {
        return Err(Error::InvalidValue);
    };
    n.as_integer()?.try_into().map_err(|_| Error::InvalidValue)
}

#[tokio::test]
async fn ordinary_rust_and_nested_scheme() -> Result<()> {
    let mut reg = Registry::new();
    reg.function("text.len/v1", |v| {
        let Datum::String(s) = v else {
            return Err(Error::InvalidValue);
        };
        Ok(num(s.chars().count() as i64))
    })?;
    reg.service_with(
        "text.double/v1",
        &["text.len/v1"],
        |ctx, value| async move {
            ctx.restrict(&["text.len/v1"])?
                .run(
                    "inner",
                    r#"(import (rnrs) (parrot actor) (parrot component))
               (* 2 (component-call "text.len/v1" (request)))"#,
                    value,
                )
                .await
        },
    )?;
    let host = reg.build();
    let scope = host.scope(&["text.double/v1", "text.len/v1"], end())?;
    let value = scope
        .run(
            "outer",
            r#"(import (rnrs) (parrot actor) (parrot component))
           (+ 1 (component-call "text.double/v1" (request)))"#,
            Datum::String("A中".into()),
        )
        .await?;
    assert_eq!(int(value)?, 5);
    Ok(())
}

#[tokio::test]
async fn allowlist_mode_and_version_checks_precede_dispatch() -> Result<()> {
    let mut reg = Registry::new();
    assert!(matches!(reg.function("bad", Ok), Err(Error::InvalidKey)));
    reg.function("a.b/v1", |_| panic!("unauthorized dispatch"))?;
    assert!(matches!(reg.function("a.b/v1", Ok), Err(Error::Duplicate)));
    let host = reg.build();
    assert!(matches!(host.scope(&["a.b/v2"], end()), Err(Error::Denied)));
    let allowed = host.scope(&["a.b/v1"], end())?;
    let empty = allowed.restrict(&[])?;
    assert!(matches!(empty.restrict(&["a.b/v1"]), Err(Error::Denied)));
    let denied = empty
        .run(
            "empty",
            r#"(import (rnrs) (parrot component))
        (component-call "a.b/v1" 42)"#,
            num(0),
        )
        .await;
    assert!(matches!(denied, Err(Error::Denied)));
    let mismatch = allowed
        .run(
            "wrong",
            r#"(import (rnrs) (parrot actor))
        (actor-tell "a.b/v1" 42)"#,
            num(0),
        )
        .await;
    assert!(matches!(mismatch, Err(Error::Denied)));
    Ok(())
}

#[tokio::test]
async fn cycles_are_bounded() -> Result<()> {
    let mut reg = Registry::new();
    const LOOP: &str = r#"(import (rnrs) (parrot component)) (component-call "loop.call/v1" 1)"#;
    reg.service("loop.call/v1", |ctx, v| async move {
        ctx.run("inner", LOOP, v).await
    })?;
    let host = reg.build();
    let outcome = host
        .scope(&["loop.call/v1"], end())?
        .run("outer", LOOP, num(0))
        .await;
    assert!(matches!(outcome, Err(Error::Cycle)));
    Ok(())
}

#[tokio::test]
async fn revoked_inflight_work_and_stale_context() -> Result<()> {
    let (signal, mut started) = tokio::sync::mpsc::channel(1);
    let mut reg = Registry::new();
    reg.service("io.wait/v1", move |_, _| {
        signal.try_send(()).unwrap();
        std::future::pending()
    })?;
    let host = reg.build();
    let ctx = host.scope(&["io.wait/v1"], end())?;
    let call = ctx.run(
        "wait",
        r#"(import (rnrs) (parrot component)) (component-call "io.wait/v1" 1)"#,
        num(0),
    );
    let (result, ()) = tokio::join!(call, async {
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .unwrap()
            .unwrap();
        host.close();
    });
    assert!(matches!(result, Err(Error::OutcomeUnknown)));
    assert!(matches!(ctx.remaining(), Err(Error::Revoked)));
    Ok(())
}

#[tokio::test]
async fn bounded_values_and_expired_deadlines() -> Result<()> {
    let host = Registry::new().build();
    assert!(matches!(
        host.scope(&[], Instant::now()),
        Err(Error::Deadline)
    ));
    let ctx = host.scope(&[], end())?;
    let identity = "(import (rnrs) (parrot actor)) (request)";
    assert!(matches!(
        ctx.run("bytes", identity, Datum::Bytevector(vec![0; 65537]))
            .await,
        Err(Error::Limit)
    ));
    assert!(matches!(
        ctx.run("bad", identity, Datum::Symbol("x".into())).await,
        Err(Error::InvalidValue)
    ));
    assert!(matches!(
        ctx.run("bad", "(import (rnrs)) (/ 1 2)", num(0)).await,
        Err(Error::InvalidValue)
    ));
    assert_eq!(int(ctx.run("ok", identity, num(-7)).await?)?, -7);
    Ok(())
}

pub struct Add(i64);
impl Message for Add {
    type Result = i64;
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Add))]
struct Counter {
    sum: i64,
}
impl TypedReceive<Add> for Counter {
    fn receive_typed<'a>(&'a mut self, Add(n): Add) -> BoxedFuture<'a, ActorResult<i64>> {
        Box::pin(async move {
            self.sum += n;
            Ok(self.sum)
        })
    }
}

#[tokio::test]
async fn tell_then_ask_real_actor() -> Result<()> {
    let system = ThreadActorSystem::try_shared(Default::default()).unwrap();
    let address = system
        .spawn_typed::<_, Add>(Counter { sum: 0 }, "/interop/count")
        .await
        .unwrap();
    let mut reg = Registry::new();
    reg.tell("counter.add/v1", address.clone(), |x| int(x).map(Add))?;
    reg.ask(
        "counter.sum/v1",
        address.clone(),
        |x| int(x).map(Add),
        |sum| Ok(num(sum)),
    )?;
    let host = reg.build();
    let ctx = host.scope(&["counter.add/v1", "counter.sum/v1"], end())?;
    let result = ctx
        .run(
            "counter",
            r#"(import (rnrs) (parrot actor))
      (if (actor-tell "counter.add/v1" 2) (actor-ask "counter.sum/v1" 3) 0)"#,
            num(0),
        )
        .await;
    host.close();
    address.stop().await.unwrap();
    system.shutdown_internal().await.unwrap();
    assert_eq!(int(result?)?, 5);
    Ok(())
}
