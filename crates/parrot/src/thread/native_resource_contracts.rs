// SPDX-License-Identifier: AGPL-3.0-only
use super::{ThreadActorSystem, ThreadActorSystemConfig};
use parrot_api::{
    address::{FailureKind, RetirementStatus, WaitPolicy},
    message::Message,
    typed::{ParrotMsgVariant, ParrotTypedDispatch},
    types::{ActorResult, BoxedFuture},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::oneshot;

struct Query(u64, Option<oneshot::Sender<()>>, Arc<()>);
impl Message for Query {
    type Result = u64;
}
struct Owner(Arc<()>);
impl ParrotTypedDispatch for Owner {
    type Msg = Query;
    type Reply = u64;
    fn dispatch(&mut self, msg: Query) -> BoxedFuture<'_, ActorResult<u64>> {
        Box::pin(async move {
            let Query(id, entered, token) = msg;
            assert!(Arc::ptr_eq(&token, &self.0));
            if let Some(entered) = entered {
                entered.send(()).unwrap();
                tokio::task::yield_now().await;
            }
            Ok(id)
        })
    }
}
impl ParrotMsgVariant<Owner> for Query {
    fn inject(message: Query) -> Query {
        message
    }
    fn extract(reply: u64) -> ActorResult<u64> {
        Ok(reply)
    }
}

fn snapshot(sys: &ThreadActorSystem, owners: &Arc<()>, callbacks: &Arc<()>) -> [usize; 10] {
    [
        sys.actor_count(),
        sys.runtime_handle().metrics().num_alive_tasks(),
        sys.retirement_runtime().metrics().num_alive_tasks(),
        sys.typed_slots.available_permits(),
        sys.cleanup_slots.available_permits(),
        sys.factory_slots.available_permits(),
        sys.instance_admission.available_permits(),
        sys.factory_admission.available_permits(),
        Arc::strong_count(owners) - 1,
        Arc::strong_count(callbacks) - 1,
    ]
}

#[tokio::test]
async fn native_request_resource_recovery() {
    // The retirement runtime is process-wide. Other tests can both add tasks and
    // finish them between snapshots, so sample it in a dedicated test process.
    const CHILD: &str = "PARROT_NATIVE_RESOURCE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        crate::exact_child::run(
            "thread::native_resource_contracts::native_request_resource_recovery",
            CHILD,
            "1".as_ref(),
            Duration::from_secs(310),
        )
        .await;
        return;
    }
    tokio::time::timeout(Duration::from_secs(300), async {
        let sys = ThreadActorSystem::try_shared(ThreadActorSystemConfig {
            default_mailbox_capacity: 1,
            shared_pool_size: 2,
            ..Default::default()
        })
        .unwrap();
        let owners = Arc::new(());
        let callbacks = Arc::new(());
        let get = || snapshot(&sys, &owners, &callbacks);
        let quiet = Duration::from_millis(250);
        tokio::time::sleep(quiet).await;
        let baseline = get();
        assert_eq!(baseline, [0, 3, 0, 2, 2, 2, 1024, 1024, 0, 0]);
        println!("FLOW_QUIET baseline {baseline:?}");
        for generation in 0..10_000_u64 {
            let actor = sys
                .spawn_typed::<_, Query>(Owner(owners.clone()), "/native-cost")
                .await
                .unwrap();
            for index in 0..10 {
                let id = generation * 10 + index;
                let (tx, rx) = oneshot::channel();
                let token = callbacks.clone();
                let result = actor
                    .ask_cancellable(
                        Query(id, Some(tx), owners.clone()),
                        WaitPolicy::Inherit,
                        async move {
                            rx.await.unwrap();
                            drop(token);
                        },
                    )
                    .await;
                assert_eq!(result.unwrap_err().kind, FailureKind::Cancelled);
                assert_eq!(Arc::strong_count(&callbacks), 1);
                let next = id + 100_000;
                assert_eq!(
                    actor.ask(Query(next, None, owners.clone())).await.unwrap(),
                    next
                );
            }
            if generation % 1000 == 0 {
                println!("FLOW_ACTIVE {generation} {:?}", get());
            }
            actor.stop().await.unwrap();
            assert!(matches!(
                actor.retirement_status(),
                RetirementStatus::Retired(Ok(()))
            ));
            drop(actor);
            if (generation + 1) % 1000 == 0 {
                tokio::time::sleep(quiet).await;
                let end = get();
                println!("FLOW_QUIET {} {end:?}", generation + 1);
                assert_eq!(baseline, end);
            }
        }
        sys.shutdown_internal().await.unwrap();
    })
    .await
    .unwrap();
}
