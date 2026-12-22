#![cfg(feature = "actor-macros")]

use parrot::{
    actor,
    api::{typed_context::TypedContext, types::ActorResult},
};
use std::sync::{Arc, Mutex};

enum Command {
    Add(u64),
    Credit(u64),
    Read,
    Describe { state: String, ctx: u64 },
    Divide(u64),
}
#[derive(Default, Clone)]
struct Counter(Arc<Mutex<Vec<String>>>);

#[actor(message = Command, state = u64)]
impl Counter {
    async fn pre_start(&self, ctx: &TypedContext) -> ActorResult<u64> {
        self.0.lock().unwrap().push(ctx.path().into());
        Ok(0)
    }
    #[tell(Command::Add(amount))]
    fn add(&self, amount: u64, state: &mut u64) {
        *state += amount;
    }
    #[ask(Command::Credit(amount))]
    fn credit(&self, amount: u64, state: &mut u64) -> u64 {
        *state += amount;
        *state
    }
    #[ask(Command::Read)]
    fn read(&self, state: &u64) -> u64 {
        *state
    }
    #[ask(Command::Describe {state,ctx})]
    async fn describe(
        &self,
        state: String,
        ctx: u64,
        #[state] total: &u64,
        #[context] current: &TypedContext,
    ) -> String {
        format!("{}:{state}:{ctx}:{total}", current.path())
    }
    #[ask(Command::Divide(divisor))]
    fn divide(&self, divisor: u64, state: &u64) -> Result<u64, &'static str> {
        state.checked_div(divisor).ok_or("zero")
    }
    fn before_stop(&self, state: &mut u64) -> ActorResult<()> {
        self.0.lock().unwrap().push(state.to_string());
        Ok(())
    }
}

async fn exercise(client: CounterRef, actor: Counter) {
    let path = client.path().to_owned();
    assert!(client.is_alive());
    client.add(2).await.unwrap();
    assert_eq!(client.read().await.unwrap(), 2);
    client.add(3).await.unwrap();
    assert_eq!(client.divide(0).await.unwrap(), Err("zero"));
    assert_eq!(client.read().await.unwrap(), 5);
    assert_eq!(
        client.describe("ok".into(), 7).await.unwrap(),
        format!("{path}:ok:7:5")
    );
    client.stop().await.unwrap();
    assert!(client.read().await.is_err());
    assert_eq!(*actor.0.lock().unwrap(), [path, "5".to_string()]);
}

async fn verify_replacement(old: CounterRef, fresh: CounterRef) {
    assert_eq!(old.0.path(), fresh.0.path());
    assert_eq!(fresh.credit(7).await.unwrap(), 7);
    assert!(old.add(10).await.is_err());
    assert!(old.credit(30).await.is_err());
    old.stop().await.unwrap();
    assert_eq!(fresh.read().await.unwrap(), 7);
    fresh.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn methods_thread() {
    let system = parrot::thread::ThreadActorSystem::try_shared(Default::default()).unwrap();
    let actor = Counter::default();
    let raw = system
        .spawn_typed::<_, CounterRequest>(CounterManaged::from(actor.clone()), "/counter")
        .await
        .unwrap();
    let old = CounterRef::from(raw);
    exercise(old.clone(), actor).await;
    let fresh = system
        .spawn_typed::<_, CounterRequest>(CounterManaged::from(Counter::default()), "/counter")
        .await
        .unwrap();
    verify_replacement(old, CounterRef::from(fresh)).await;
    system.shutdown_internal().await.unwrap();
}

#[actix::test]
async fn methods_actix() {
    let system = Arc::new(
        parrot::actix::ActixActorSystem::with_arbiter_count(1)
            .await
            .unwrap(),
    );
    let actor = Counter::default();
    let raw = system
        .spawn_typed::<_, CounterRequest>(CounterManaged::from(actor.clone()), "/counter")
        .await
        .unwrap();
    let old = CounterRef::from(raw);
    exercise(old.clone(), actor).await;
    let fresh = system
        .spawn_typed::<_, CounterRequest>(CounterManaged::from(Counter::default()), "/counter")
        .await
        .unwrap();
    verify_replacement(old, CounterRef::from(fresh)).await;
    system.as_ref().clone().shutdown().await.unwrap();
}
