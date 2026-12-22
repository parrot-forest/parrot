#![cfg(feature = "actor-macros")]

use parrot::prelude::*;
use parrot_api::{
    errors::ActorError,
    supervisor::{BasicDecisionFn, OneForOneStrategy, SupervisionDecision},
};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};

#[derive(Default)]
struct Events {
    starts: AtomicUsize,
    contexts: Mutex<Vec<TypedContext>>,
    hooks: AtomicUsize,
    writes: AtomicUsize,
    init: Notify,
    entered: Notify,
    resume: Notify,
}
struct Worker(Arc<Events>, bool);
enum Command {
    Credit(u64),
    Read,
    Crash,
}
#[actor(message=Command,state=u64)]
impl Worker {
    async fn pre_start(&self, ctx: &TypedContext) -> ActorResult<u64> {
        self.0.contexts.lock().unwrap().push(ctx.clone());
        let generation = self.0.starts.fetch_add(1, Ordering::SeqCst);
        if self.1 {
            return Err(ActorError::InitializationError("declined".into()));
        }
        if generation == 0 {
            self.0.init.notified().await;
        }
        Ok(0)
    }
    #[ask(Command::Credit(amount))]
    async fn credit(&self, amount: u64, state: &mut u64) -> u64 {
        *state += amount;
        self.0.writes.fetch_add(1, Ordering::SeqCst);
        self.0.entered.notify_one();
        self.0.resume.notified().await;
        *state
    }
    #[ask(Command::Read)]
    fn read(&self, state: &u64) -> u64 {
        *state
    }
    #[ask(Command::Crash)]
    fn crash(&self) {
        panic!("supervised failure")
    }
    fn before_stop(&self) -> ActorResult<()> {
        self.0.hooks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
fn policy() -> OneForOneStrategy {
    OneForOneStrategy {
        max_restarts: 1,
        within: Duration::from_secs(10),
        decider: BasicDecisionFn::new(|_| SupervisionDecision::Restart),
    }
}
async fn check(reference: WorkerRef, events: &Events) {
    let initial = first_start(&reference.0).unwrap();
    assert_eq!(initial.state(), StartupState::Accepted);
    let requests = WorkerRequests::new(
        reference.clone(),
        WaitPolicy::Within(Duration::from_millis(200)),
    );
    assert_eq!(requests.client().path(), reference.path());
    assert_eq!(
        requests.policy(),
        WaitPolicy::Within(Duration::from_millis(200))
    );
    let mut credit = requests.credit(3);
    assert!(futures::poll!(&mut credit).is_pending());
    assert_eq!(events.writes.load(Ordering::SeqCst), 0);
    events.init.notify_one();
    events.entered.notified().await;
    assert_eq!(initial.state(), StartupState::Ready);
    let failure = credit.await.unwrap_err();
    assert_eq!(failure.kind, FailureKind::Timeout);
    assert_eq!(failure.outcome, ExecutionOutcome::Unknown);
    events.resume.notify_one();
    assert_eq!(reference.read().await.unwrap(), 3);
    assert_eq!(events.writes.load(Ordering::SeqCst), 1);
    assert!(reference.crash().await.is_err());
    assert_eq!(reference.read().await.unwrap(), 0);
    assert_eq!(events.starts.load(Ordering::SeqCst), 2);
    let stale = events.contexts.lock().unwrap()[0].clone();
    stale.stop();
    assert_eq!(reference.read().await.unwrap(), 0);
    reference.stop().await.unwrap();
    assert!(matches!(
        reference.0.wait_retirement_until(Instant::now()).await,
        RetirementStatus::Retired(Ok(()))
    ));
    assert_eq!(events.hooks.load(Ordering::SeqCst), 1);
    assert_eq!(initial.state(), StartupState::Ready);
}
macro_rules! exercise {
    ($system:ident) => {{
        let observed = Arc::new(Events::default());
        let make = observed.clone();
        let raw = $system
            .spawn_typed_factory_with_strategy::<_, WorkerRequest, _>(
                move || WorkerManaged::from(Worker(make.clone(), false)),
                "/worker",
                policy(),
            )
            .await
            .unwrap();
        check(WorkerRef(raw), &observed).await;
        let events = Arc::new(Events::default());
        events.init.notify_one();
        let fresh = $system
            .spawn_typed::<_, WorkerRequest>(
                WorkerManaged::from(Worker(events.clone(), false)),
                "/worker",
            )
            .await
            .unwrap();
        let client = WorkerRef(fresh);
        observed.contexts.lock().unwrap()[1].stop();
        assert_eq!(client.read().await.unwrap(), 0);
        client.0.stop().await.unwrap();
        assert_eq!(events.hooks.load(Ordering::SeqCst), 1);
    }};
}
macro_rules! decline {
    ($system:ident) => {{
        let declined = Arc::new(Events::default());
        let raw = $system
            .spawn_typed::<_, WorkerRequest>(
                WorkerManaged::from(Worker(declined.clone(), true)),
                "/declined",
            )
            .await
            .unwrap();
        let receipt = first_start(&raw).unwrap();
        assert_eq!(
            receipt
                .wait_until(Instant::now() + Duration::from_secs(3))
                .await,
            Ok(StartupState::Failed)
        );
        let client = WorkerRef(raw);
        assert!(client.read().await.is_err());
        assert!(matches!(
            client
                .0
                .wait_retirement_until(Instant::now() + Duration::from_secs(3))
                .await,
            RetirementStatus::Retired(Ok(()))
        ));
        let stopped = client.0.stop().await.unwrap_err();
        assert!(stopped.to_string().contains("declined"), "{stopped:?}");
        assert_eq!(declined.hooks.load(Ordering::SeqCst), 0);
        assert_eq!(declined.writes.load(Ordering::SeqCst), 0);
    }};
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn method_thread_generation() {
    let system = start_thread(Default::default()).unwrap();
    tokio::time::timeout(Duration::from_secs(12), async {
        exercise!(system);
    })
    .await
    .unwrap();
    close_thread(&system).await.unwrap();
    let rejected = start_thread(Default::default()).unwrap();
    decline!(rejected);
    close_thread(&rejected).await.unwrap();
}
#[actix::test]
async fn method_actix_generation() {
    let system = Arc::new(
        parrot::actix::ActixActorSystem::with_arbiter_count(1)
            .await
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(12), async {
        exercise!(system);
    })
    .await
    .unwrap();
    system.as_ref().clone().shutdown().await.unwrap();
    let rejected = Arc::new(
        parrot::actix::ActixActorSystem::with_arbiter_count(1)
            .await
            .unwrap(),
    );
    decline!(rejected);
    rejected.as_ref().clone().shutdown().await.unwrap();
}
