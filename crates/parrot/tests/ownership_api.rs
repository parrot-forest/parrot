use parrot::prelude::*;
use std::sync::Arc;

trait Downstream {
    fn close_thread(&self) -> u32;
}
impl Downstream for ThreadActorSystem {
    fn close_thread(&self) -> u32 {
        17
    }
}

#[tokio::test]
async fn native_constructor_and_downstream_extension_stay_independent() {
    let sys = start_thread(Default::default()).unwrap();
    assert_eq!(sys.close_thread(), 17);
    let (a, b) = tokio::join!(close_thread(&sys), sys.shutdown_internal());
    a.unwrap();
    b.unwrap();
    close_thread(&sys).await.unwrap();
}

#[tokio::test]
async fn explicit_facade_is_empty_and_replacement_preserves_identity() {
    let facade = empty_facade(Default::default()).await.unwrap();
    assert!(facade.get_thread_system("default").is_err());
    let old = start_thread(Default::default()).unwrap();
    let new = start_thread(Default::default()).unwrap();
    for engine in [&old, &new] {
        facade
            .register_thread_system("svc".into(), engine.clone(), true)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(
            &facade.get_thread_system("svc").unwrap(),
            engine
        ));
    }
    let (a, b) = tokio::join!(close_facade(&facade), facade.shutdown_runtime());
    a.unwrap();
    b.unwrap();
    close_thread(&old).await.unwrap();
    close_thread(&new).await.unwrap();
}

#[tokio::test]
async fn managed_facade_has_a_default_and_one_shutdown() {
    let facade = start_managed(Default::default()).await.unwrap();
    let engine = facade.get_thread_system("default").unwrap();
    let stops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let addr = engine
        .spawn_typed::<_, Probe>(Owner(stops.clone()), "/owned")
        .await
        .unwrap();
    addr.ask(Probe).await.unwrap();
    let (a, b) = tokio::join!(close_facade(&facade), close_facade(&facade));
    a.unwrap();
    b.unwrap();
    close_thread(&engine).await.unwrap();
    assert_eq!(stops.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[derive(MessageDerive)]
#[message(result = "()")]
pub struct Probe;

#[derive(ParrotTypedActor)]
#[ParrotTypedActor(msgs(Probe), lifecycle)]
struct Owner(Arc<std::sync::atomic::AtomicUsize>);
impl TypedReceive<Probe> for Owner {
    fn receive_typed(&mut self, _: Probe) -> BoxedFuture<'_, ActorResult<()>> {
        Box::pin(async { Ok(()) })
    }
}
impl parrot::api::typed::TypedLifecycle for Owner {
    fn before_stop(&mut self) -> BoxedFuture<'_, ActorResult<()>> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}
