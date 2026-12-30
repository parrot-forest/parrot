// SPDX-License-Identifier: AGPL-3.0-only
use parrot::thread::ThreadActorSystem;
use parrot_api::{
    actor::{Actor, ActorState},
    context::ActorContext,
    engine::{AsyncEngineRuntime, SpawnOptions},
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use parrot_scheme::{
    ActorCapabilityMask as Mask, ActorCommand::*, ActorControls, ActorHostBackend, Datum, Error,
    ParrotSystemBackend,
};
use std::{any::Any, sync::Arc, time::Duration};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
struct Sink(UnboundedSender<&'static str>);
impl Actor for Sink {
    type Config = Box<dyn Any + Send>;
    type Context = dyn ActorContext;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let event = if msg.is::<parrot_remote::codec_registry::DatumEnvelope>() {
                "tick"
            } else if msg.is::<parrot::thread::system::Terminated>()
                || msg.is::<parrot_api::context::ActorTerminated>()
            {
                "stopped"
            } else {
                "other"
            };
            let _ = self.0.send(event);
            Ok(Box::new(()) as BoxedMessage)
        })
    }
}
async fn sink(
    engine: &ThreadActorSystem,
    path: &str,
) -> (BoxedActorRef, UnboundedReceiver<&'static str>) {
    let (tx, rx) = unbounded_channel();
    let actor = AsyncEngineRuntime::spawn(
        engine,
        Box::new(Sink(tx)),
        Box::new(()),
        SpawnOptions::at(path.to_string()),
    )
    .await
    .unwrap();
    (actor, rx)
}
async fn receive(rx: &mut UnboundedReceiver<&'static str>) -> &'static str {
    tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_references_deliver_cancel_watch_and_isolate_replacements() {
    let engine = ThreadActorSystem::shared(Default::default());
    let (actor, mut messages) = sink(&engine, "/user/target").await;
    let (watcher, mut notifications) = sink(&engine, "/user/observer").await;
    let mut controls = ActorControls::new("/owner", 1).unwrap();
    controls.set_watcher(watcher).unwrap();
    controls
        .grant(
            "recipient",
            actor,
            Mask::SCHEDULE.union(Mask::WATCH).union(Mask::SPAWN_STOP),
        )
        .unwrap();
    let controls = Arc::new(controls);
    let backend = ParrotSystemBackend::new();
    backend.set_control_host(Some(controls.clone()));
    let mut vm = parrot_scheme::SchemeActor::start(
        parrot_scheme::SchemeActorConfig {
            path: "/owner".into(),
            ..Default::default()
        },
        backend.clone(),
        "control.ss",
        r#"(import (rnrs) (parrot actor))
            (define (handle-message body) (schedule-once 15 "recipient" body))"#,
    )
    .await
    .unwrap();
    let started = std::time::Instant::now();
    assert!(matches!(
        vm.deliver(Datum::Boolean(true)).await,
        Ok(Datum::String(_))
    ));
    assert_eq!(receive(&mut messages).await, "tick");
    assert!(started.elapsed() >= Duration::from_millis(15));
    tokio::time::timeout(Duration::from_secs(2), async {
        while controls.pending_timers() != 0 {
            tokio::task::yield_now().await
        }
    })
    .await
    .unwrap();
    vm.stop().await;
    let call = |cmd| backend.handle_command("/owner", cmd);
    let once = |ms| ScheduleOnce {
        target: "recipient".into(),
        delay: Duration::from_millis(ms),
        body: Datum::Boolean(true),
    };
    assert!(matches!(
        backend.handle_command("/wrong", once(0)).await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        call(Stop {
            target: "other".into()
        })
        .await,
        Err(Error::Denied)
    ));
    let Datum::String(id) = call(once(60000)).await.unwrap() else {
        panic!()
    };
    assert!(matches!(call(once(0)).await, Err(Error::Busy)));
    assert!(messages.try_recv().is_err());
    assert!(matches!(
        call(ScheduleCancel {
            timer_id: id.clone()
        })
        .await,
        Ok(Datum::Boolean(true))
    ));
    assert!(matches!(
        call(ScheduleCancel { timer_id: id }).await,
        Ok(Datum::Boolean(false))
    ));
    assert_eq!(controls.pending_timers(), 0);
    let periodic = |ms| SchedulePeriodic {
        target: "recipient".into(),
        initial_delay: Duration::ZERO,
        interval: Duration::from_millis(ms),
        body: Datum::Boolean(true),
    };
    assert!(matches!(call(periodic(0)).await, Err(Error::InvalidValue)));
    let Datum::String(timer_id) = call(periodic(15)).await.unwrap() else {
        panic!()
    };
    assert_eq!(receive(&mut messages).await, "tick");
    assert_eq!(receive(&mut messages).await, "tick");
    call(ScheduleCancel { timer_id }).await.unwrap();
    assert_eq!(controls.pending_timers(), 0);
    call(Watch {
        target: "recipient".into(),
    })
    .await
    .unwrap();
    call(once(250)).await.unwrap();
    call(Stop {
        target: "recipient".into(),
    })
    .await
    .unwrap();
    assert_eq!(receive(&mut notifications).await, "stopped");
    let (replacement, mut new_messages) = sink(&engine, "/user/target").await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while controls.pending_timers() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(new_messages.try_recv().is_err());
    call(once(60000)).await.unwrap();
    controls.shutdown().await;
    assert_eq!(controls.pending_timers(), 0);
    assert!(matches!(call(once(1)).await, Err(Error::Revoked)));
    assert!(replacement.is_alive().await);
    AsyncEngineRuntime::shutdown(engine.as_ref()).await.unwrap();
}
