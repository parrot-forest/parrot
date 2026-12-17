// SPDX-License-Identifier: AGPL-3.0-only
//! Run through scripts/check_native_cost.py. A full mailbox is kept behind a
//! closed gate until after the measured request has registered its waiter.
use parrot::prelude::*;
use parrot::thread::{ThreadActorSystem, ThreadActorSystemConfig};
use parrot_api::{
    address::{ActorRef, ActorRefExt},
    typed_channel::TypedActorRef,
};
use std::{
    io::{BufWriter, Write},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;

const WARM: usize = 10_000;
const RUNS: usize = 100_000;

#[derive(Default)]
struct Stats {
    entered: Notify,
    release: Notify,
    calls: AtomicUsize,
}
pub enum Work {
    Hold,
    Echo(Vec<u8>),
}
impl Message for Work {
    type Result = Vec<u8>;
}

impl Stats {
    async fn process(&self, work: Work) -> Vec<u8> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        match work {
            Work::Hold => {
                self.entered.notify_one();
                self.release.notified().await;
                Vec::new()
            }
            Work::Echo(data) => data,
        }
    }
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Work))]
struct Original(Arc<Stats>);
impl TypedReceive<Work> for Original {
    fn receive_typed(&mut self, work: Work) -> BoxedFuture<'_, ActorResult<Vec<u8>>> {
        Box::pin(async move { Ok(self.0.process(work).await) })
    }
}

#[cfg(feature = "actor-macros")]
enum Command {
    Run(Work),
}
#[cfg(feature = "actor-macros")]
struct Modern(Arc<Stats>);
#[cfg(feature = "actor-macros")]
#[actor(message=Command,state=())]
impl Modern {
    fn pre_start(&self) -> ActorResult<()> {
        Ok(())
    }
    #[ask(Command::Run(work))]
    async fn run(&self, work: Work) -> Vec<u8> {
        self.0.process(work).await
    }
}

enum Client {
    Typed(TypedActorRef<Original, Work>),
    Compat(TypedActorRef<Original, Work>),
    Bridge(Box<dyn ActorRef>),
    #[cfg(feature = "actor-macros")]
    Method(ModernRef),
}
impl Client {
    async fn ask(&self, work: Work) -> Vec<u8> {
        match self {
            Self::Typed(r) => r.ask(work).await,
            Self::Compat(r) => parrot_api::typed::TypedAskRef::ask(r, work).await,
            Self::Bridge(r) => r.ask(work).await,
            #[cfg(feature = "actor-macros")]
            Self::Method(r) => r.run(work).await,
        }
        .unwrap()
    }
    async fn stop(self) {
        match self {
            Self::Typed(r) | Self::Compat(r) => r.stop().await,
            Self::Bridge(r) => r.stop().await,
            #[cfg(feature = "actor-macros")]
            Self::Method(r) => r.0.stop().await,
        }
        .unwrap();
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Case {
    Empty,
    Payload,
    Full,
    Cancel,
}

async fn roundtrip(client: &Client, stats: &Stats, case: Case, data: &[u8]) {
    let request = || Work::Echo(data.to_vec());
    if matches!(case, Case::Empty | Case::Payload) {
        assert_eq!(client.ask(request()).await, data);
        return;
    }
    let mut held = std::pin::pin!(client.ask(Work::Hold));
    assert!(futures::poll!(&mut held).is_pending());
    stats.entered.notified().await;
    let mut queued = std::pin::pin!(client.ask(Work::Echo(vec![1])));
    assert!(futures::poll!(&mut queued).is_pending());
    if case == Case::Cancel {
        let mut cancelled = std::pin::pin!(client.ask(Work::Echo(vec![2])));
        assert!(futures::poll!(&mut cancelled).is_pending());
        // Drop the registered capacity waiter before allowing any dequeue.
    }
    let mut pending = std::pin::pin!(client.ask(request()));
    assert!(futures::poll!(&mut pending).is_pending());
    stats.release.notify_one();
    assert!(held.await.is_empty());
    assert_eq!(queued.await, [1]);
    assert_eq!(pending.await, data);
}

async fn measure(path: &Path, entry: &str, name: &str) {
    let case = match name {
        "empty" => Case::Empty,
        "kib" => Case::Payload,
        "full" => Case::Full,
        "cancel" => Case::Cancel,
        _ => panic!("invalid workload"),
    };
    let sys = ThreadActorSystem::try_shared(ThreadActorSystemConfig {
        default_mailbox_capacity: 1,
        shared_pool_size: 1,
        ..Default::default()
    })
    .unwrap();
    let state = Arc::new(Stats::default());
    let client = match entry {
        "typed" | "bridge" | "compat" => {
            let r = sys
                .spawn_typed::<_, Work>(Original(state.clone()), "/echo")
                .await
                .unwrap();
            if entry == "typed" {
                Client::Typed(r)
            } else if entry == "compat" {
                Client::Compat(r)
            } else {
                Client::Bridge(r.into_dyn())
            }
        }
        #[cfg(feature = "actor-macros")]
        "method" => Client::Method(ModernRef(
            sys.spawn_typed::<_, ModernRequest>(
                ModernManaged::from(Modern(state.clone())),
                "/echo",
            )
            .await
            .unwrap(),
        )),
        _ => panic!("invalid entry"),
    };
    let data = vec![0x57; if case == Case::Payload { 1024 } else { 0 }];
    let mut samples = Vec::with_capacity(RUNS);
    for _ in 0..WARM {
        roundtrip(&client, &state, case, &data).await;
    }
    let started = Instant::now();
    for _ in 0..RUNS {
        let t = Instant::now();
        roundtrip(&client, &state, case, &data).await;
        samples.push(t.elapsed().as_nanos());
    }
    let elapsed = started.elapsed().as_nanos();
    client.stop().await;
    let calls = state.calls.load(Ordering::Relaxed);
    let per = if matches!(case, Case::Full | Case::Cancel) {
        3
    } else {
        1
    };
    assert_eq!(calls, (WARM + RUNS) * per);
    assert_eq!(sys.actor_count(), 0);
    sys.shutdown_internal().await.unwrap();
    let mut out = BufWriter::new(std::fs::File::create_new(path).unwrap());
    for sample in samples {
        writeln!(out, "{sample}").unwrap();
    }
    out.flush().unwrap();
    println!(
        "FLOW_COST {}",
        serde_json::json!({"entry":entry,"workload":name,
        "macro":cfg!(feature="actor-macros"),"warm":WARM,"runs":RUNS,
        "calls":calls,"elapsed_ns":elapsed})
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    if args.len() == 1 || args.iter().any(|s| s == "--test" || s == "--bench") {
        println!("Use scripts/check_native_cost.py for paired measurements.");
        return;
    }
    assert_eq!(args.len(), 4, "expected output path, entry and workload");
    tokio::time::timeout(
        Duration::from_secs(120),
        measure(Path::new(&args[1]), &args[2], &args[3]),
    )
    .await
    .unwrap();
}
