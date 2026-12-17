use parrot::thread::{
    ThreadActorConfig, ThreadActorSystem, ThreadContext, config::BackpressureStrategy,
};
use parrot_api::{
    Message,
    actor::{Actor, ActorState, EmptyConfig},
    address::ActorRef,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use parrot_scheme::{Datum, Error, Number, Registry, Result};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;

struct Item(i64);
impl Message for Item {
    type Result = ();
}
#[derive(Default)]
struct Gate {
    entered: Notify,
    resume: Notify,
    seen: Mutex<Vec<i64>>,
}
struct Receiver(Arc<Gate>);
impl Actor for Receiver {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let Item(n) = *msg.downcast::<Item>().unwrap();
            if n == 0 {
                self.0.entered.notify_one();
                self.0.resume.notified().await;
            } else {
                self.0.seen.lock().unwrap().push(n);
            }
            Ok(Box::new(()) as BoxedMessage)
        })
    }
}
const SOURCE: &str = r#"(import (rnrs) (parrot actor)) (actor-tell "write" (request))"#;
fn num(n: i64) -> Datum {
    Datum::Number(Number::integer(n))
}
fn item(d: Datum) -> Result<Item> {
    let Datum::Number(n) = d else {
        return Err(Error::InvalidValue);
    };
    Ok(Item(
        n.as_integer()?
            .try_into()
            .map_err(|_| Error::InvalidValue)?,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_rejected_evicted_and_stopped_are_distinct() -> Result<()> {
    use BackpressureStrategy::{DropNewest, DropOldest, Error as Reject};
    let system = ThreadActorSystem::try_shared(Default::default()).unwrap();
    for (i, strategy) in [Reject, DropNewest, DropOldest].into_iter().enumerate() {
        let gate = Arc::new(Gate::default());
        let actor = Arc::new(
            system
                .spawn_at(
                    Receiver(gate.clone()),
                    &format!("/gate-{i}"),
                    None,
                    ThreadActorConfig {
                        mailbox_capacity: Some(1),
                        backpressure_strategy: Some(strategy),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
        );
        let mut reg = Registry::new();
        reg.dynamic_tell("log.write/v1", actor.clone(), item)?;
        let host = reg.build();
        let deadline = Instant::now() + Duration::from_secs(6);
        let grant = host.issue("default", &[("write", "log.write/v1")], deadline)?;
        let ctx = host.authorize(&grant)?;
        assert_eq!(ctx.run("hold", SOURCE, num(0)).await?, Datum::Boolean(true));
        tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
            .await
            .unwrap();
        assert_eq!(
            ctx.run("first", SOURCE, num(1)).await?,
            Datum::Boolean(true)
        );
        let second = ctx.run("second", SOURCE, num(2)).await;
        let replace = i == 2;
        if replace {
            assert_eq!(second?, Datum::Boolean(true));
        } else {
            assert!(matches!(second, Err(Error::Actor(_))));
        }
        assert_eq!(actor.mailbox_evictions(), Some(u64::from(replace)));
        assert!(gate.seen.lock().unwrap().is_empty());
        gate.resume.notify_one();
        tokio::time::timeout_at(deadline.into(), async {
            while gate.seen.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        actor.stop().await.unwrap();
        assert!(matches!(
            ctx.run("stopped", SOURCE, num(3)).await,
            Err(Error::Actor(_))
        ));
        assert_eq!(
            *gate.seen.lock().unwrap(),
            vec![if replace { 2 } else { 1 }]
        );
        host.drain(deadline).await?;
    }
    system.shutdown_internal().await.unwrap();
    Ok(())
}
