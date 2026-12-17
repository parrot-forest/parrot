use parrot::prelude::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{Instant, timeout},
};

#[derive(MessageDerive)]
#[message(result = "()")]
pub struct Tick;

#[derive(ManagedTypedActor)]
#[ParrotTypedActor(msgs(Tick), lifecycle)]
struct Slow {
    entered: Arc<Notify>,
    proceed: Arc<Notify>,
    calls: Arc<AtomicUsize>,
    fail: bool,
    panic_in_init: bool,
    hooks: Arc<[AtomicUsize; 3]>,
}
impl Drop for Slow {
    fn drop(&mut self) {
        self.hooks[2].fetch_add(1, Ordering::SeqCst);
    }
}
impl parrot::api::typed::TypedLifecycle for Slow {
    fn init(&mut self) -> BoxedFuture<'_, ActorResult<()>> {
        Box::pin(async move {
            self.hooks[0].fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.proceed.notified().await;
            assert!(!self.panic_in_init, "initialization panic");
            if self.fail {
                return Err(parrot::api::errors::ActorError::InternalError(
                    "initialization".into(),
                ));
            }
            Ok(())
        })
    }
    fn before_stop(&mut self) -> BoxedFuture<'_, ActorResult<()>> {
        self.hooks[1].fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}
impl TypedReceive<Tick> for Slow {
    fn receive_typed(&mut self, _: Tick) -> BoxedFuture<'_, ActorResult<()>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

macro_rules! verify {
    ($system:ident) => {{
        let mut previous: Option<(StartupReceipt, StartupState)> = None;
        for (expected, panic_in_init) in [
            (StartupState::Stopped, false),
            (StartupState::Ready, false),
            (StartupState::Failed, false),
            (StartupState::Failed, true),
        ] {
            let hooks: Arc<[AtomicUsize; 3]> = Arc::default();
            let entered = Arc::new(Notify::new());
            let proceed = Arc::new(Notify::new());
            let calls = Arc::new(AtomicUsize::new(0));
            let actor = Slow {
                entered: entered.clone(),
                proceed: proceed.clone(),
                calls: calls.clone(),
                fail: expected == StartupState::Failed,
                panic_in_init,
                hooks: hooks.clone(),
            };
            let addr = $system
                .spawn_typed::<_, Tick>(actor, "/ready")
                .await
                .unwrap();
            entered.notified().await;
            let receipt = first_start(&addr).unwrap();
            assert_eq!(receipt.path(), addr.path());
            assert!(receipt.same_creation(&first_start(&addr.clone()).unwrap()));
            if let Some((old, outcome)) = previous.take() {
                assert!(!receipt.same_creation(&old));
                assert_eq!(old.state(), outcome);
            }
            assert_eq!(receipt.state(), StartupState::Accepted);
            addr.tell(Tick).await.unwrap();
            assert_eq!(
                receipt.wait_until(Instant::now()).await,
                Err(StartupTimeout)
            );
            {
                let mut wait =
                    Box::pin(receipt.wait_until(Instant::now() + Duration::from_secs(2)));
                std::future::poll_fn(|cx| {
                    assert!(wait.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
            }
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            let deadline = Instant::now() + Duration::from_secs(3);
            let (a, b, ()) = tokio::join!(
                receipt.wait_until(deadline),
                receipt.wait_until(deadline),
                async {
                    if expected == StartupState::Stopped {
                        addr.stop().await.unwrap();
                    } else {
                        proceed.notify_one();
                    }
                }
            );
            assert_eq!(a, Ok(expected));
            assert_eq!(b, Ok(expected));
            if expected == StartupState::Ready {
                addr.ask(Tick).await.unwrap();
                addr.stop().await.unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
            } else {
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                if expected == StartupState::Failed {
                    let _ = addr.stop().await;
                }
            }
            assert_eq!(receipt.state(), expected);
            assert_eq!(hooks[0].load(Ordering::SeqCst), 1);
            assert_eq!(
                hooks[1].load(Ordering::SeqCst),
                usize::from(expected == StartupState::Ready)
            );
            assert_eq!(hooks[2].load(Ordering::SeqCst), 1);
            previous = Some((receipt, expected));
        }
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thread_readiness() {
    let system = start_thread(Default::default()).unwrap();
    timeout(Duration::from_secs(15), async { verify!(system) })
        .await
        .unwrap();
    close_thread(&system).await.unwrap();
}

#[actix::test]
async fn actix_readiness() {
    let system = Arc::new(
        parrot::actix::ActixActorSystem::with_arbiter_count(1)
            .await
            .unwrap(),
    );
    timeout(Duration::from_secs(15), async { verify!(system) })
        .await
        .unwrap();
    system.as_ref().clone().shutdown().await.unwrap();
}
