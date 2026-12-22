//! One process using the method, derived, hand-written and dynamic API tracks.
//!
//! Run with `cargo run -p parrot-actor --features actor-macros --example api_showcase`.

#[cfg(not(feature = "actor-macros"))]
fn main() {
    eprintln!("api_showcase requires --features actor-macros");
}

#[cfg(feature = "actor-macros")]
mod enabled {
    use parrot::stable::{
        ActorRef, ActorResult, BoxedFuture, Message, ParrotMsgVariant, ParrotTypedActor,
        ParrotTypedDispatch, RequestDeadline, ThreadActorSystem, TypedContext, TypedReceive,
        WaitPolicy,
    };
    use parrot::{actor, api::types::BoxedMessage};

    enum Command {
        Add(u64),
        Read,
    }

    struct MethodCounter;

    #[actor(message = Command, state = u64)]
    impl MethodCounter {
        async fn pre_start(&self, #[context] context: &TypedContext) -> ActorResult<u64> {
            let _ = context.path();
            Ok(0)
        }

        #[tell(Command::Add(amount))]
        fn add(&self, amount: u64, state: &mut u64) {
            *state += amount;
        }

        #[ask(Command::Read)]
        fn read(&self, state: &u64) -> u64 {
            *state
        }
    }

    pub struct Ping(pub u64);
    impl Message for Ping {
        type Result = u64;
    }

    #[derive(ParrotTypedActor)]
    #[ParrotTypedActor(msgs(Ping))]
    pub struct DerivedCounter(pub u64);

    impl TypedReceive<Ping> for DerivedCounter {
        fn receive_typed(&mut self, message: Ping) -> BoxedFuture<'_, ActorResult<u64>> {
            self.0 += message.0;
            Box::pin(async move { Ok(self.0) })
        }
    }

    struct ManualPing(u64);
    impl Message for ManualPing {
        type Result = u64;
    }
    enum ManualMessage {
        Ping(ManualPing),
    }
    enum ManualReply {
        Ping(u64),
    }
    struct ManualCounter(u64);

    impl ParrotTypedDispatch for ManualCounter {
        type Msg = ManualMessage;
        type Reply = ManualReply;

        fn dispatch(&mut self, message: Self::Msg) -> BoxedFuture<'_, ActorResult<Self::Reply>> {
            match message {
                ManualMessage::Ping(ManualPing(amount)) => {
                    self.0 += amount;
                    let value = self.0;
                    Box::pin(async move { Ok(ManualReply::Ping(value)) })
                }
            }
        }
    }
    impl ParrotMsgVariant<ManualCounter> for ManualPing {
        fn inject(message: Self) -> ManualMessage {
            ManualMessage::Ping(message)
        }

        fn extract(reply: ManualReply) -> ActorResult<u64> {
            match reply {
                ManualReply::Ping(value) => Ok(value),
            }
        }
    }

    async fn dynamic_read(reference: &dyn ActorRef) -> ActorResult<u64> {
        let reply = reference
            .send(Box::new(MethodCounterRequest(Command::Read)) as BoxedMessage)
            .await?;
        let response = reply.downcast::<MethodCounterResponse>().map_err(|_| {
            parrot::api::errors::ActorError::MessageHandlingError(
                "showcase dynamic response type mismatch".into(),
            )
        })?;
        match *response {
            MethodCounterResponse::Read(value) => Ok(value),
            _ => Err(parrot::api::errors::ActorError::MessageHandlingError(
                "showcase dynamic response variant mismatch".into(),
            )),
        }
    }

    #[actix::main]
    async fn run() -> Result<(), Box<dyn std::error::Error>> {
        let system = ThreadActorSystem::shared(Default::default());

        let method = MethodCounterRef::from(
            system
                .spawn_typed::<_, MethodCounterRequest>(
                    MethodCounterManaged::from(MethodCounter),
                    "/showcase/method",
                )
                .await?,
        );
        method.add(2).await?;
        method.add(3).await?;
        assert_eq!(method.read().await?, 5);

        let requests = MethodCounterRequests::new(
            method.clone(),
            RequestDeadline::after(std::time::Duration::from_secs(2)).into(),
        );
        assert_eq!(requests.read().await?, 5);
        let dynamic = method.0.clone().into_dyn();
        assert_eq!(dynamic_read(&*dynamic).await?, 5);

        let derived = system
            .spawn_typed::<_, Ping>(DerivedCounter(0), "/showcase/derived")
            .await?;
        assert_eq!(derived.ask(Ping(5)).await?, 5);

        let manual = system
            .spawn_typed::<_, ManualPing>(ManualCounter(0), "/showcase/manual")
            .await?;
        assert_eq!(manual.ask(ManualPing(7)).await?, 7);
        assert_eq!(
            manual
                .ask_with_policy(
                    ManualPing(1),
                    WaitPolicy::Within(std::time::Duration::from_secs(1))
                )
                .await?,
            8
        );

        // A tell reports mailbox admission. Stop and cleanup are separate.
        method.0.tell(MethodCounterRequest(Command::Add(1))).await?;
        method.stop().await?;
        derived.stop().await?;
        manual.stop().await?;
        system.shutdown_internal().await?;
        println!("api_showcase method=6 derived=5 manual=8 dynamic=5");
        Ok(())
    }

    pub fn main() {
        if let Err(error) = run() {
            eprintln!("api_showcase failed: {error}");
            std::process::exit(1);
        }
    }
}

#[cfg(feature = "actor-macros")]
fn main() {
    enabled::main();
}
