use parrot::thread::{ThreadActorSystem, ThreadActorSystemConfig};
use parrot_api::{
    MessageDerive, ParrotTypedActor, TypedReceive,
    address::{ActorRefExt, RetirementStatus},
    errors::ActorError,
    typed::TypedLifecycle,
    types::{ActorResult, BoxedFuture},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Semaphore, time::timeout};

const LIMIT: Duration = Duration::from_secs(5);

struct Gates {
    init: Semaphore,
    entered: Semaphore,
    proceed: Semaphore,
    finished: Semaphore,
    effects: AtomicUsize,
    stopped: AtomicUsize,
}

impl Gates {
    fn new(init: usize) -> Arc<Self> {
        Arc::new(Self {
            init: Semaphore::new(init),
            entered: Semaphore::new(0),
            proceed: Semaphore::new(0),
            finished: Semaphore::new(0),
            effects: AtomicUsize::new(0),
            stopped: AtomicUsize::new(0),
        })
    }
}

async fn passed(gate: &Semaphore) {
    timeout(LIMIT, gate.acquire())
        .await
        .expect("gate deadline")
        .unwrap()
        .forget();
}

#[derive(MessageDerive)]
#[message(result = "usize")]
pub struct Change;

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Change), lifecycle)]
struct Worker(Arc<Gates>);

impl TypedLifecycle for Worker {
    fn init(&mut self) -> BoxedFuture<'_, ActorResult<()>> {
        Box::pin(async move {
            passed(&self.0.init).await;
            Ok(())
        })
    }
    fn before_stop(&mut self) -> BoxedFuture<'_, ActorResult<()>> {
        self.0.stopped.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

impl TypedReceive<Change> for Worker {
    fn receive_typed(&mut self, _: Change) -> BoxedFuture<'_, ActorResult<usize>> {
        Box::pin(async move {
            self.0.entered.add_permits(1);
            passed(&self.0.proceed).await;
            let result = self.0.effects.fetch_add(1, Ordering::SeqCst) + 1;
            self.0.finished.add_permits(1);
            Ok(result)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_before_init_and_tell_before_completion() {
    let sys = ThreadActorSystem::try_shared(Default::default()).unwrap();
    let gates = Gates::new(0);
    let r = timeout(
        Duration::from_secs(2),
        sys.spawn_typed::<_, Change>(Worker(gates.clone()), "/init"),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(r.is_alive());
    assert_eq!(gates.init.available_permits(), 0);
    drop(r.tell(Change));
    timeout(Duration::from_secs(2), r.tell(Change))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gates.entered.available_permits(), 0);
    gates.init.add_permits(1);
    passed(&gates.entered).await;
    assert_eq!(gates.effects.load(Ordering::SeqCst), 0);
    gates.proceed.add_permits(2);
    passed(&gates.finished).await;
    let count = r.ask_with_timeout(Change, LIMIT).await.unwrap();
    assert_eq!(count, 2);
    r.stop().await.unwrap();
    assert_eq!(gates.stopped.load(Ordering::SeqCst), 1);
    assert!(matches!(
        r.retirement_status(),
        RetirementStatus::Retired(Ok(()))
    ));
    sys.shutdown_internal().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_actor_default_wait_changes_on_dynamic_bridge() {
    let sys = ThreadActorSystem::try_shared(ThreadActorSystemConfig {
        default_ask_timeout: Duration::from_millis(80),
        ..Default::default()
    })
    .unwrap();
    let gates = Gates::new(1);
    let r = sys
        .spawn_typed::<_, Change>(Worker(gates.clone()), "/timeouts")
        .await
        .unwrap();
    let dynamic = r.clone().into_dyn();
    let t = tokio::spawn({
        let handle = r.clone();
        async move { handle.ask(Change).await }
    });
    passed(&gates.entered).await;
    let result = timeout(LIMIT, t).await.unwrap().unwrap();
    assert!(matches!(
        result,
        Err(ActorError::Timeout | ActorError::TimeoutDetail(_))
    ));
    gates.proceed.add_permits(1);
    passed(&gates.finished).await;
    assert_eq!(gates.effects.load(Ordering::SeqCst), 1);
    let mut response = ActorRefExt::ask(&*dynamic, Change);
    tokio::select! {
        _ = passed(&gates.entered) => (),
        early = &mut response => panic!("unexpected reply {early:?}"),
    }
    assert!(
        timeout(Duration::from_millis(240), &mut response)
            .await
            .is_err()
    );
    gates.proceed.add_permits(1);
    assert_eq!(timeout(LIMIT, response).await.unwrap().unwrap(), 2);
    r.stop().await.unwrap();
    sys.shutdown_internal().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_path_does_not_retarget_retired_local_reference() {
    let sys = ThreadActorSystem::try_shared(Default::default()).unwrap();
    let old = Gates::new(1);
    let first = sys
        .spawn_typed::<_, Change>(Worker(old.clone()), "/name")
        .await
        .unwrap();
    old.proceed.add_permits(1);
    assert_eq!(first.ask_with_timeout(Change, LIMIT).await.unwrap(), 1);
    first.stop().await.unwrap();
    let new = Gates::new(1);
    let second = sys
        .spawn_typed::<_, Change>(Worker(new.clone()), "/name")
        .await
        .unwrap();
    new.proceed.add_permits(1);
    assert_eq!(first.path(), second.path());
    assert!(first.tell(Change).await.is_err());
    assert_eq!(second.ask_with_timeout(Change, LIMIT).await.unwrap(), 1);
    assert!(matches!(
        first.retirement_status(),
        RetirementStatus::Retired(Ok(()))
    ));
    second.stop().await.unwrap();
    sys.shutdown_internal().await.unwrap();
}

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Change))]
struct WithoutFlag(Arc<AtomicUsize>);

impl TypedLifecycle for WithoutFlag {
    fn init(&mut self) -> BoxedFuture<'_, ActorResult<()>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
    fn before_stop(&mut self) -> BoxedFuture<'_, ActorResult<()>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

impl TypedReceive<Change> for WithoutFlag {
    fn receive_typed(&mut self, _: Change) -> BoxedFuture<'_, ActorResult<usize>> {
        Box::pin(async move { Ok(self.0.load(Ordering::SeqCst)) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lifecycle_trait_without_macro_flag_is_inactive() {
    let sys = ThreadActorSystem::try_shared(Default::default()).unwrap();
    let observed = Arc::new(AtomicUsize::new(0));
    let r = sys
        .spawn_typed::<_, Change>(WithoutFlag(observed.clone()), "/flags")
        .await
        .unwrap();
    assert_eq!(r.ask_with_timeout(Change, LIMIT).await.unwrap(), 0);
    r.stop().await.unwrap();
    sys.shutdown_internal().await.unwrap();
    assert_eq!(observed.load(Ordering::SeqCst), 0);
}
