use parrot::thread::ThreadActorSystem;
use parrot_api::{
    Message, ParrotTypedActor, TypedReceive,
    typed_channel::TypedActorRef,
    types::{ActorResult, BoxedFuture},
};
use parrot_scheme::{Binding, Contract, Datum, Entry, Error, Number, Ownership, Registry, Result};
use sha2::{Digest, Sha256};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

fn end() -> Instant {
    Instant::now() + Duration::from_secs(8)
}
fn number(n: i64) -> Datum {
    Datum::Number(Number::integer(n))
}
fn integer(d: Datum) -> Result<i64> {
    let Datum::Number(n) = d else {
        return Err(Error::InvalidValue);
    };
    n.as_integer()?.try_into().map_err(|_| Error::InvalidValue)
}
fn admit(source: &str) -> Result<Entry> {
    Entry::admit("weather", source, Sha256::digest(source.as_bytes()).into())
}
pub struct Add(i64);
impl Message for Add {
    type Result = i64;
}
#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Add))]
struct Counter(i64);
impl TypedReceive<Add> for Counter {
    fn receive_typed(&mut self, Add(n): Add) -> BoxedFuture<'_, ActorResult<i64>> {
        Box::pin(async move {
            self.0 += n;
            Ok(self.0)
        })
    }
}

const MAIN: &str = r#"(import (rnrs) (parrot actor) (parrot component))
(let* ((f (component-call "to-f" (request)))
       (second (component-call "async" (request)))
       (admitted (actor-tell "add" f))
       (sum (actor-ask "read" 0)))
  (list f second admitted sum))"#;
const GRANTS: &[(&str, &str)] = &[
    ("to-f", "units.to-f/v1"),
    ("async", "units.async/v1"),
    ("add", "sum.add/v1"),
    ("read", "sum.read/v1"),
];
fn convert(d: Datum) -> Result<Datum> {
    integer(d)?
        .checked_mul(9)
        .map(|n| number(n / 5 + 320))
        .ok_or(Error::InvalidValue)
}
async fn exercise(actor: TypedActorRef<Counter, Add>) -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let mut reg = Registry::new();
    reg.function("units.to-f/v1", move |d| {
        seen.fetch_add(1, Ordering::SeqCst);
        convert(d)
    })?;
    reg.service("units.async/v1", |_, d| async move {
        tokio::task::yield_now().await;
        convert(d)
    })?;
    reg.tell("sum.add/v1", actor.clone(), |d| integer(d).map(Add))?;
    reg.ask(
        "sum.read/v1",
        actor.clone(),
        |d| integer(d).map(Add),
        |v| Ok(number(v)),
    )?;
    let root = admit(MAIN)?;
    let result = root
        .launch(
            Ownership::borrowed(),
            async { Ok(reg) },
            "weather",
            GRANTS,
            number(250),
            end(),
        )
        .await?;
    assert_eq!(
        result,
        Datum::List(
            vec![number(770), number(770), Datum::Boolean(true), number(770)],
            None
        )
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let failure = root
        .launch(
            Ownership::borrowed(),
            async { Err(Error::InvalidModule) },
            "weather",
            GRANTS,
            number(250),
            end(),
        )
        .await;
    assert!(matches!(failure, Err(Error::InvalidModule)));
    assert_eq!(actor.ask(Add(0)).await.unwrap(), 770);
    actor.stop().await.unwrap();
    Ok(())
}

#[tokio::test]
async fn borrowed_thread_and_owned_failure_paths() -> Result<()> {
    let system = ThreadActorSystem::try_shared(Default::default()).unwrap();
    let actor = system
        .spawn_typed::<_, Add>(Counter(0), "/weather")
        .await
        .unwrap();
    exercise(actor).await?;
    assert!(!system.is_shutting_down());
    system.shutdown_internal().await.unwrap();
    for fail in [true, false] {
        let system = ThreadActorSystem::try_shared(Default::default()).unwrap();
        let owner = system.clone();
        let cleanup = Ownership::owned(async move {
            owner
                .shutdown_internal()
                .await
                .map_err(|_| Error::OutcomeUnknown)
        });
        let entry = admit("(import (rnrs) (parrot actor)) (request)")?;
        let result = entry
            .launch(
                cleanup,
                async {
                    if fail {
                        Err(Error::InvalidModule)
                    } else {
                        Ok(Registry::new())
                    }
                },
                "weather",
                &[],
                number(250),
                end(),
            )
            .await;
        assert_eq!(result.is_err(), fail);
        assert!(system.is_shutting_down());
    }
    Ok(())
}

#[test]
fn same_grants_and_results_on_actix() {
    actix::System::new().block_on(async {
        let system = Arc::new(
            parrot::actix::ActixActorSystem::with_settings(Default::default())
                .await
                .unwrap(),
        );
        let actor = system
            .spawn_typed::<_, Add>(Counter(0), "/weather")
            .await
            .unwrap();
        exercise(actor).await.unwrap();
        system.as_ref().clone().shutdown().await.unwrap();
    });
}

#[tokio::test]
async fn owner_retires_on_cancellation_and_preserves_both_failures() -> Result<()> {
    let root = admit(MAIN)?;
    assert!(matches!(
        Entry::admit("bad", MAIN, [0; 32]),
        Err(Error::Integrity)
    ));
    let (done, rx) = tokio::sync::oneshot::channel();
    let owned = Ownership::owned(async move {
        done.send(()).unwrap();
        Ok(())
    });
    drop(root.launch(
        owned,
        std::future::pending(),
        "tenant",
        GRANTS,
        number(250),
        end(),
    ));
    tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .unwrap()
        .unwrap();
    let err = root
        .launch(
            Ownership::owned(async { Err(Error::Busy) }),
            async { Err(Error::InvalidKey) },
            "tenant",
            GRANTS,
            number(250),
            end(),
        )
        .await
        .unwrap_err();
    let Error::Cleanup {
        primary: Some(primary),
        cleanup,
    } = err
    else {
        panic!("missing cleanup failure")
    };
    assert!(matches!(*primary, Error::InvalidKey));
    assert!(matches!(*cleanup, Error::Busy));
    let err = root
        .launch(
            Ownership::borrowed(),
            async { panic!("expired setup ran") },
            "tenant",
            GRANTS,
            number(250),
            Instant::now(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Deadline));
    Ok(())
}

#[tokio::test]
async fn async_service_progress_and_blocking_panic_are_isolated() -> Result<()> {
    let entered = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    let mut reg = Registry::new();
    let signal = entered.clone();
    let release = resume.clone();
    reg.service("units.async/v1", move |_, value| {
        let release = release.clone();
        signal.notify_one();
        async move {
            release.notified().await;
            convert(value)
        }
    })?;
    reg.blocking_function("units.fail/v1", |_| panic!("native worker failed"))?;
    reg.function("units.fast/v1", convert)?;
    let host = reg.build();
    let ctx = host.scope(&["units.async/v1", "units.fail/v1", "units.fast/v1"], end())?;
    let (slow, ()) = tokio::join!(ctx.invoke("units.async/v1", number(250)), async {
        entered.notified().await;
        assert!(matches!(
            ctx.invoke("units.fail/v1", number(250)).await,
            Err(Error::OutcomeUnknown)
        ));
        assert_eq!(
            ctx.invoke("units.fast/v1", number(250)).await.unwrap(),
            number(770)
        );
        resume.notify_one();
    });
    assert_eq!(slow?, number(770));
    host.drain(end()).await?;
    assert_eq!(host.usage().calls, 0);
    Ok(())
}

#[tokio::test]
async fn acknowledged_refusal_and_timed_out_write_remain_distinct() -> Result<()> {
    struct Decision(Arc<AtomicUsize>);
    impl parrot_api::typed::ParrotTypedDispatch for Decision {
        type Msg = Add;
        type Reply = i64;
        fn dispatch(&mut self, Add(value): Add) -> BoxedFuture<'_, ActorResult<i64>> {
            Box::pin(async move {
                if value < 0 {
                    return Ok(-1);
                }
                self.0.fetch_add(1, Ordering::SeqCst);
                std::future::pending().await
            })
        }
    }
    impl parrot_api::typed::ParrotMsgVariant<Decision> for Add {
        fn inject(message: Add) -> Add {
            message
        }
        fn extract(reply: i64) -> ActorResult<i64> {
            Ok(reply)
        }
    }
    let system = ThreadActorSystem::try_shared(Default::default()).unwrap();
    let writes = Arc::new(AtomicUsize::new(0));
    let actor = system
        .spawn_typed::<_, Add>(Decision(writes.clone()), "/decision")
        .await
        .unwrap();
    let mut registry = Registry::new();
    registry.ask(
        "decision.apply/v1",
        actor.clone(),
        |d| integer(d).map(Add),
        |n| Ok(Datum::Boolean(n >= 0)),
    )?;
    let host = registry.build();
    let source = r#"(import (rnrs) (parrot actor)) (actor-ask "decision.apply/v1" (request))"#;
    let ctx = host.scope(&["decision.apply/v1"], end())?;
    assert_eq!(
        ctx.run("refusal", source, number(-1)).await?,
        Datum::Boolean(false)
    );
    assert_eq!(writes.load(Ordering::SeqCst), 0);
    let short = ctx.until(Instant::now() + Duration::from_millis(600))?;
    let result = short.run("write", source, number(1)).await;
    assert!(matches!(
        result,
        Err(Error::OutcomeUnknown)
            | Err(Error::Request(parrot_api::address::RequestFailure {
                outcome: parrot_api::address::ExecutionOutcome::Unknown,
                ..
            }))
    ));
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    host.drain(end()).await?;
    assert_eq!((host.usage().calls, host.usage().vms), (0, 0));
    actor.stop().await.unwrap();
    system.shutdown_internal().await.unwrap();
    Ok(())
}

#[tokio::test]
async fn detached_blocking_worker_keeps_its_quota_and_drain_lease() -> Result<()> {
    let (entered, mut ready) = tokio::sync::mpsc::channel(1);
    let (resume, wait) = std::sync::mpsc::channel();
    let wait = std::sync::Mutex::new(wait);
    let mut registry = Registry::new();
    registry.blocking_function(
        Binding::new(
            "units.slow/v1",
            Contract {
                max_concurrent: 1,
                ..Default::default()
            },
        ),
        move |value| {
            entered.try_send(()).unwrap();
            wait.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            convert(value)
        },
    )?;
    registry.function("units.fast/v1", convert)?;
    let host = registry.build();
    let ctx = host.scope(&["units.slow/v1", "units.fast/v1"], end())?;
    {
        let job = ctx.invoke("units.slow/v1", number(250));
        tokio::pin!(job);
        tokio::select! {
            _ = ready.recv() => (),
            value = &mut job => panic!("worker escaped gate: {value:?}"),
        }
    }
    assert_eq!(ctx.invoke("units.fast/v1", number(250)).await?, number(770));
    assert!(matches!(
        ctx.invoke("units.slow/v1", number(250)).await,
        Err(Error::Busy)
    ));
    assert!(matches!(
        host.drain(Instant::now()).await,
        Err(Error::Deadline)
    ));
    resume.send(()).unwrap();
    host.drain(end()).await?;
    assert_eq!(host.usage().calls, 0);
    Ok(())
}
