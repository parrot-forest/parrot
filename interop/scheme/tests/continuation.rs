use parrot::prelude::*;
use parrot_scheme::{Context, Datum, Error, Registry, Result};
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

const RESUME: &str = "checkout.resume/v1";
const SOURCE: &str = r#"(import (rnrs) (parrot actor))
    (actor-ask "checkout.resume/v1" (request))"#;

#[derive(Clone)]
pub enum Command {
    Begin,
    Resume {
        id: u64,
        generation: u64,
        revision: u64,
    },
}
impl Message for Command {
    type Result = bool;
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Command))]
struct Checkout {
    scope: Arc<OnceLock<Context>>,
    expected: Option<u64>,
    revision: u64,
}

impl TypedReceive<Command> for Checkout {
    fn receive_typed(&mut self, msg: Command) -> BoxedFuture<'_, ActorResult<bool>> {
        Box::pin(async move {
            match msg {
                Command::Begin => {
                    let owner = self.scope.get().unwrap().from_owner(RESUME).unwrap();
                    let answer = owner.run("turn", SOURCE, Datum::Boolean(true)).await;
                    if !matches!(answer, Err(Error::Cycle)) {
                        return Ok(false);
                    }
                    self.expected = Some(42);
                    Ok(true)
                }
                Command::Resume {
                    id,
                    generation,
                    revision,
                } => {
                    let valid =
                        generation == 7 && self.revision == revision && self.expected == Some(id);
                    if valid {
                        self.expected.take();
                        self.revision += 1;
                    }
                    Ok(valid)
                }
            }
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn self_ask_refused_then_separate_turn_accepts_one_current_continuation() -> Result<()> {
    let scope = Arc::new(OnceLock::new());
    let system = start_thread(Default::default()).unwrap();
    let actor = system
        .spawn_typed::<_, Command>(
            Checkout {
                scope: scope.clone(),
                expected: None,
                revision: 0,
            },
            "/checkout",
        )
        .await
        .unwrap();
    let mut reg = Registry::new();
    reg.ask(
        RESUME,
        actor.clone(),
        |_| panic!("cycle reached decoder"),
        |v| Ok(Datum::Boolean(v)),
    )?;
    let host = reg.build();
    assert!(
        scope
            .set(host.scope(&[RESUME], Instant::now() + Duration::from_secs(10))?)
            .is_ok()
    );
    assert!(actor.ask(Command::Begin).await.unwrap());
    assert_eq!(host.metrics().cycles, 1);
    for (id, generation, revision, expected) in [
        (41, 7, 0, false),
        (42, 6, 0, false),
        (42, 7, 1, false),
        (42, 7, 0, true),
        (42, 7, 0, false),
    ] {
        assert_eq!(
            actor
                .ask(Command::Resume {
                    id,
                    generation,
                    revision
                })
                .await
                .unwrap(),
            expected
        );
    }
    actor.stop().await.unwrap();
    close_thread(&system).await.unwrap();
    host.drain(Instant::now() + Duration::from_secs(1)).await
}
