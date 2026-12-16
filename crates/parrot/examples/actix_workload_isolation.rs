// SPDX-License-Identifier: AGPL-3.0-only
//! Keep latency-sensitive requests on a separate Actix worker pool.
//! cargo run --locked -p parrot-actor --example actix_workload_isolation
//! The gate stands in for a non-preemptible call. It is released on error too.
use anyhow::{Context, Result, ensure};
use parrot::actix::{ActixActor, ActixActorSystem, ActixContext};
use parrot_api::{
    actor::{ActixEngineExt, Actor, ActorState, EmptyConfig},
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use std::{
    sync::mpsc,
    thread::{self, ThreadId},
    time::Duration,
};
use tokio::sync::oneshot;

struct Worker;
struct Slow {
    started: oneshot::Sender<ThreadId>,
    release: mpsc::Receiver<()>,
}

impl ActixEngineExt for Worker {}
impl Actor for Worker {
    type Config = EmptyConfig;
    type Context = ActixContext<ActixActor<Self>>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let owner = thread::current().id();
            if let Some(value) = msg.downcast_ref::<u64>() {
                return Ok(Box::new((owner, *value)) as BoxedMessage);
            }
            let slow = *msg
                .downcast::<Slow>()
                .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
            slow.started.send(owner).map_err(|_| ActorError::Stopped)?;
            slow.release
                .recv_timeout(Duration::from_secs(15))
                .map_err(|_| ActorError::Stopped)?;
            Ok(Box::new(owner) as BoxedMessage)
        })
    }
}

async fn demonstrate() -> Result<()> {
    let compute = ActixActorSystem::with_arbiter_count(1).await?;
    let service = match ActixActorSystem::with_arbiter_count(1).await {
        Ok(system) => system,
        Err(error) => {
            compute.shutdown().await?;
            return Err(error.into());
        }
    };
    let result: Result<()> = async {
        let job = compute.spawn_root_typed(Worker, EmptyConfig).await?;
        let ping = service.spawn_root_typed(Worker, EmptyConfig).await?;
        let (started, entered) = oneshot::channel();
        let (release, gate) = mpsc::channel();
        let (work, check) = tokio::join!(
            job.send_with_timeout(
                Box::new(Slow {
                    started,
                    release: gate
                }),
                Some(Duration::from_secs(20))
            ),
            async move {
                let busy = tokio::time::timeout(Duration::from_secs(5), entered).await??;
                let reply = ping.send(Box::new(42_u64)).await?;
                let (owner, value) = *reply
                    .downcast::<(ThreadId, u64)>()
                    .ok()
                    .context("wrong echo type")?;
                ensure!(
                    value == 42 && owner != busy,
                    "probe did not run independently"
                );
                release.send(())?;
                Ok::<_, anyhow::Error>((busy, owner))
            }
        );
        let (busy, owner) = check?;
        ensure!(
            work?.downcast_ref::<ThreadId>() == Some(&busy),
            "missing compute completion"
        );
        println!("compute={busy:?} service={owner:?} echo=42 before_release=true");
        Ok(())
    }
    .await;
    let (service_exit, compute_exit) = tokio::join!(service.shutdown(), compute.shutdown());
    service_exit?;
    compute_exit?;
    result
}

#[actix::main]
async fn main() -> Result<()> {
    demonstrate().await
}

#[cfg(test)]
#[actix::test]
async fn short_request_finishes_before_the_busy_worker_is_released() {
    demonstrate().await.unwrap();
}
