#![cfg(feature = "actor-macros")]
use parrot::prelude::*;
use parrot_api::{
    actor::{Actor, EmptyConfig},
    address::{ActorRef, ActorRefExt},
    supervisor::{BasicDecisionFn, OneForOneStrategy, SupervisionDecision},
    types::BoxedMessage,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

type Routes = Arc<[[AtomicUsize; 4]; 4]>;
#[derive(Clone)]
struct Peer(usize, Routes);

pub enum Hop {
    Visit(usize),
    Forward(Arc<dyn ActorRef>, bool),
}
impl Message for Hop {
    type Result = usize;
}

impl Peer {
    async fn run(&self, msg: Hop) -> ActorResult<usize> {
        match msg {
            Hop::Visit(sender) => {
                self.1[sender][self.0].fetch_add(1, Ordering::SeqCst);
                Ok(self.0)
            }
            Hop::Forward(target, method) => {
                let call = Hop::Visit(self.0);
                if method {
                    let answer = target.ask(ModernRequest(Command::Route(call))).await?;
                    let ModernResponse::Route(value) = answer else {
                        panic!("wrong reply")
                    };
                    Ok(value)
                } else {
                    target.ask(call).await
                }
            }
        }
    }
}

enum Command {
    Route(Hop),
    Crash,
}
struct Modern(Peer);
#[actor(message=Command,state=())]
impl Modern {
    fn pre_start(&self) -> ActorResult<()> {
        Ok(())
    }
    #[ask(Command::Route(msg))]
    async fn route(&self, msg: Hop) -> usize {
        self.0.run(msg).await.unwrap()
    }
    #[ask(Command::Crash)]
    fn crash(&self) {
        panic!("intentional supervised restart")
    }
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Hop))]
struct Derived(Peer);
impl TypedReceive<Hop> for Derived {
    fn receive_typed(&mut self, msg: Hop) -> BoxedFuture<'_, ActorResult<usize>> {
        Box::pin(self.0.run(msg))
    }
}

struct Manual(Peer);
impl parrot_api::ParrotTypedDispatch for Manual {
    type Msg = Hop;
    type Reply = usize;
    fn dispatch(&mut self, msg: Hop) -> BoxedFuture<'_, ActorResult<usize>> {
        Box::pin(self.0.run(msg))
    }
}
impl parrot_api::ParrotMsgVariant<Manual> for Hop {
    fn inject(h: Hop) -> Hop {
        h
    }
    fn extract(n: usize) -> ActorResult<usize> {
        Ok(n)
    }
}

macro_rules! dynamic {
    ($module:ident,$engine:ident,$label:tt) => {
        mod $module {
            use super::*;
            use parrot::$engine as __parrot_engine;
            #[derive(parrot_api::ParrotActor)]
            #[ParrotActor(engine = $label, config = "EmptyConfig", async_handler = true)]
            pub struct Dynamic(pub(super) Peer);
            impl Dynamic {
                async fn handle_message(
                    &mut self,
                    msg: BoxedMessage,
                    _: &mut <Self as Actor>::Context,
                ) -> ActorResult<BoxedMessage> {
                    let Ok(hop) = msg.downcast::<Hop>() else {
                        panic!("invalid hop")
                    };
                    Ok(Box::new(self.0.run(*hop).await?))
                }
            }
        }
    };
}
dynamic!(threads, thread, "thread");
dynamic!(actix_peer, actix, "actix");

impl actix_peer::Dynamic {
    fn handle_message_engine(
        &mut self,
        _: BoxedMessage,
        _: &mut <Self as Actor>::Context,
        _: parrot_api::actor::EngineContextHandle,
    ) -> Option<ActorResult<BoxedMessage>> {
        panic!("unexpected sync dispatch")
    }
}

macro_rules! shared {
    (threads,$target:ident) => {
        Arc::new($target)
    };
    (actix_peer,$target:ident) => {
        $target.into()
    };
}

async fn exercise(
    client: ModernRef,
    others: [Arc<dyn ActorRef>; 3],
    routes: Routes,
    starts: Arc<AtomicUsize>,
) {
    let all: [Arc<dyn ActorRef>; 4] = [
        client.0.clone().into_dyn().into(),
        others[0].clone(),
        others[1].clone(),
        others[2].clone(),
    ];
    for pass in 1..=2 {
        if pass == 2 {
            assert!(client.crash().await.is_err());
        }
        for (from, sender) in all.iter().enumerate() {
            for (to, target) in all.iter().enumerate() {
                if from == to {
                    continue;
                }
                let hop = Hop::Forward(target.clone(), to == 0);
                let output = if from == 0 {
                    client.route(hop).await.unwrap()
                } else {
                    sender.ask(hop).await.unwrap()
                };
                assert_eq!(output, to);
                assert_eq!(routes[from][to].load(Ordering::SeqCst), pass);
            }
        }
    }
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    client.0.stop().await.unwrap();
    assert!(client.route(Hop::Visit(2)).await.is_err());
    for (i, peer) in others.iter().enumerate() {
        assert_eq!(peer.ask(Hop::Visit(0)).await.unwrap(), i + 1);
        peer.stop().await.unwrap();
    }
    let matrix = routes
        .each_ref()
        .map(|row| row.each_ref().map(|n| n.load(Ordering::SeqCst)));
    assert_eq!(
        matrix,
        [[0, 3, 3, 3], [2, 0, 2, 2], [2, 2, 0, 2], [2, 2, 2, 0]]
    );
    println!("FLOW_PATHS {matrix:?}");
}

macro_rules! run {
    ($sys:ident,$module:ident,$spawn:ident) => {{
        let routes = Routes::default();
        let starts = Arc::new(AtomicUsize::new(0));
        let (r, s) = (routes.clone(), starts.clone());
        let strategy = OneForOneStrategy {
            max_restarts: 1,
            within: Duration::from_secs(10),
            decider: BasicDecisionFn::new(|_| SupervisionDecision::Restart),
        };
        let modern = $sys
            .spawn_typed_factory_with_strategy::<_, ModernRequest, _>(
                move || {
                    s.fetch_add(1, Ordering::SeqCst);
                    ModernManaged::from(Modern(Peer(0, r.clone())))
                },
                "/modern",
                strategy,
            )
            .await
            .unwrap();
        let derived = $sys
            .spawn_typed::<_, Hop>(Derived(Peer(1, routes.clone())), "/derived")
            .await
            .unwrap();
        let manual = $sys
            .spawn_typed::<_, Hop>(Manual(Peer(2, routes.clone())), "/manual")
            .await
            .unwrap();
        let dynamic = $sys
            .$spawn($module::Dynamic(Peer(3, routes.clone())), EmptyConfig)
            .await
            .unwrap();
        let work = exercise(
            ModernRef(modern),
            [
                derived.into_dyn().into(),
                manual.into_dyn().into(),
                shared!($module, dynamic),
            ],
            routes,
            starts,
        );
        tokio::time::timeout(Duration::from_secs(15), work)
            .await
            .unwrap();
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thread_all_directions() {
    let sys = start_thread(Default::default()).unwrap();
    run!(sys, threads, spawn_root_typed_thread);
    close_thread(&sys).await.unwrap();
}

#[actix::test]
async fn actix_all_directions() {
    let sys = Arc::new(
        parrot::actix::ActixActorSystem::with_arbiter_count(2)
            .await
            .unwrap(),
    );
    run!(sys, actix_peer, spawn_root_typed);
    sys.as_ref().clone().shutdown().await.unwrap();
}
