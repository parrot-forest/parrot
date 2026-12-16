use parrot_api::{
    errors::ActorError,
    runtime::{
        ActorRuntime, LoadBalancingStrategy, RuntimeConfig, SchedulerConfig, TokioActorRuntime,
    },
};
use std::{sync::Arc, thread, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{oneshot, Notify},
};

const WAIT: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_queues_retire_all_inputs_and_wake_every_shutdown_waiter() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct CountDrop(Arc<[AtomicUsize]>, usize);
    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0[self.1].fetch_add(1, Ordering::SeqCst);
        }
    }
    const QUEUED: usize = 256;
    for strategy in [
        LoadBalancingStrategy::RoundRobin,
        LoadBalancingStrategy::Random,
        LoadBalancingStrategy::LeastLoaded,
    ] {
        let runtime = TokioActorRuntime::start(RuntimeConfig {
            worker_threads: Some(2),
            io_threads: Some(2),
            scheduler_config: SchedulerConfig {
                load_balancing: strategy,
                task_queue_capacity: 1,
                ..Default::default()
            },
        })
        .await
        .unwrap();
        tokio::time::timeout(WAIT, async {
            let (release_actor, actor) = oneshot::channel::<usize>();
            let (release_io, io) = oneshot::channel::<usize>();
            let mut active = runtime.spawn(async move { actor.await.unwrap() });
            let mut active_io = runtime.spawn_io(async move { io.await.unwrap() });
            assert!(futures::poll!(&mut active).is_pending());
            assert!(futures::poll!(&mut active_io).is_pending());
            while runtime.metrics().active_actors != 2 {
                tokio::task::yield_now().await;
            }
            let drops: Arc<[AtomicUsize]> = (0..QUEUED).map(|_| AtomicUsize::new(0)).collect();
            let polled = Arc::new(AtomicUsize::new(0));
            let mut queued = Vec::new();
            for i in 0..QUEUED {
                let input = CountDrop(drops.clone(), i);
                let seen = polled.clone();
                let task = async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                    drop(input);
                };
                let mut submission = if i % 2 == 0 {
                    runtime.spawn(task)
                } else {
                    runtime.spawn_io(task)
                };
                assert!(futures::poll!(&mut submission).is_pending());
                queued.push(submission);
            }
            assert_eq!(runtime.metrics().pending_messages, QUEUED);
            let mut waiters = Vec::new();
            for i in 0..64 {
                let mut shutdown = runtime.clone().shutdown();
                assert!(futures::poll!(&mut shutdown).is_pending());
                if i % 3 != 0 {
                    waiters.push(tokio::spawn(shutdown));
                }
            }
            // Neither active permit is available to rescue a missed queue wake.
            for result in futures::future::join_all(queued).await {
                assert!(matches!(result, Err(ActorError::Stopped)));
            }
            assert_eq!(polled.load(Ordering::SeqCst), 0);
            assert!(drops.iter().all(|n| n.load(Ordering::SeqCst) == 1));
            assert_eq!(runtime.metrics().pending_messages, 0);
            release_actor.send(41).unwrap();
            assert_eq!(active.await.unwrap(), 41);
            assert_eq!(runtime.metrics().active_actors, 1);
            assert!(waiters.iter().all(|waiter| !waiter.is_finished()));
            release_io.send(42).unwrap();
            assert_eq!(active_io.await.unwrap(), 42);
            for waiter in waiters {
                waiter.await.unwrap().unwrap();
            }
            assert_eq!(runtime.metrics().active_actors, 0);
            runtime.clone().shutdown().await.unwrap();
        })
        .await
        .expect("dual-queue shutdown failed to retire all owners");
    }
}

#[tokio::test]
async fn actor_can_await_independent_io_with_capacity_one_and_real_tcp() {
    for strategy in [
        LoadBalancingStrategy::RoundRobin,
        LoadBalancingStrategy::Random,
        LoadBalancingStrategy::LeastLoaded,
    ] {
        let runtime = TokioActorRuntime::start(RuntimeConfig {
            worker_threads: Some(1),
            io_threads: Some(2),
            scheduler_config: SchedulerConfig {
                task_queue_capacity: 1,
                load_balancing: strategy,
                ..Default::default()
            },
        })
        .await
        .unwrap();
        let io = runtime.clone();
        let actor = runtime.spawn(async move {
            let actor_worker = thread::current().id();
            assert_eq!(tokio::runtime::Handle::current().metrics().num_workers(), 1);
            let io_worker = io
                .spawn_io(async move {
                    assert_eq!(tokio::runtime::Handle::current().metrics().num_workers(), 2);
                    // Create readiness resources inside the I/O runtime, not on the host.
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let address = listener.local_addr().unwrap();
                    let server = async {
                        let (mut stream, _) = listener.accept().await.unwrap();
                        let mut bytes = [0; 4];
                        stream.read_exact(&mut bytes).await.unwrap();
                        assert_eq!(&bytes, b"ping");
                        stream.write_all(b"pong").await.unwrap();
                    };
                    let client = async {
                        let mut stream = TcpStream::connect(address).await.unwrap();
                        stream.write_all(b"ping").await.unwrap();
                        let mut bytes = [0; 4];
                        stream.read_exact(&mut bytes).await.unwrap();
                        assert_eq!(&bytes, b"pong");
                    };
                    tokio::join!(server, client);
                    thread::current().id()
                })
                .await
                .unwrap();
            assert_ne!(actor_worker, io_worker);
            (actor_worker, io_worker)
        });
        let (actor, io) = tokio::time::timeout(WAIT, actor)
            .await
            .expect("actor waiting for I/O deadlocked on its own execution permit")
            .unwrap();
        assert_ne!(actor, thread::current().id());
        assert_ne!(io, thread::current().id());
        runtime.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn io_only_configuration_preserves_owned_actor_executor() {
    let host = thread::current().id();
    let runtime = TokioActorRuntime::start(RuntimeConfig {
        io_threads: Some(1),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_ne!(
        runtime
            .spawn(async { thread::current().id() })
            .await
            .unwrap(),
        host
    );
    assert_ne!(
        runtime
            .spawn_io(async { thread::current().id() })
            .await
            .unwrap(),
        host
    );
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn unconfigured_io_uses_normal_executor_and_lifecycle() {
    let host = thread::current().id();
    let runtime = TokioActorRuntime::start(RuntimeConfig::default())
        .await
        .unwrap();
    assert_eq!(
        runtime
            .spawn_io(async { thread::current().id() })
            .await
            .unwrap(),
        host
    );
    runtime.clone().shutdown().await.unwrap();
    assert!(matches!(
        runtime
            .spawn_io(async { panic!("rejected input was polled") })
            .await,
        Err(ActorError::Stopped)
    ));
}

#[tokio::test]
async fn io_capacity_and_cancelled_shutdown_preserve_pending_work_contract() {
    let runtime = TokioActorRuntime::start(RuntimeConfig {
        io_threads: Some(1),
        scheduler_config: SchedulerConfig {
            task_queue_capacity: 1,
            ..Default::default()
        },
        ..Default::default()
    })
    .await
    .unwrap();
    let (entered, observed) = oneshot::channel();
    let release = Arc::new(Notify::new());
    let held = release.clone();
    let mut active = Box::pin(runtime.spawn_io(async move {
        entered.send(()).unwrap();
        held.notified().await;
    }));
    assert!(futures::poll!(&mut active).is_pending());
    tokio::time::timeout(WAIT, observed).await.unwrap().unwrap();
    let mut queued = Box::pin(runtime.spawn_io(async {
        panic!("queued I/O was executed after shutdown");
    }));
    assert!(futures::poll!(&mut queued).is_pending());
    assert_eq!(runtime.metrics().active_actors, 1);
    assert_eq!(runtime.metrics().pending_messages, 1);
    let mut shutdown = Box::pin(runtime.clone().shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    drop(shutdown);
    assert!(matches!(
        runtime.spawn_io(async { 1 }).await,
        Err(ActorError::Stopped)
    ));
    assert!(matches!(
        tokio::time::timeout(WAIT, queued)
            .await
            .expect("queued I/O must be rejected while the I/O permit is occupied"),
        Err(ActorError::Stopped)
    ));
    assert_eq!(runtime.metrics().active_actors, 1);
    assert_eq!(runtime.metrics().pending_messages, 0);
    release.notify_one();
    tokio::time::timeout(WAIT, active).await.unwrap().unwrap();
    tokio::time::timeout(WAIT, runtime.clone().shutdown())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(runtime.metrics().active_actors, 0);
    assert_eq!(runtime.metrics().pending_messages, 0);
}

#[tokio::test]
async fn shutdown_breaks_cross_lane_wait_for_queued_input_disposal() {
    for strategy in [
        LoadBalancingStrategy::RoundRobin,
        LoadBalancingStrategy::Random,
        LoadBalancingStrategy::LeastLoaded,
    ] {
        let runtime = TokioActorRuntime::start(RuntimeConfig {
            worker_threads: Some(2),
            io_threads: Some(1),
            scheduler_config: SchedulerConfig {
                load_balancing: strategy,
                task_queue_capacity: 1,
                ..Default::default()
            },
        })
        .await
        .unwrap();
        let (queued_actor_input, actor_disposed) = oneshot::channel::<()>();
        let (queued_io_input, io_disposed) = oneshot::channel::<()>();
        let (actor_started, actor_ready) = oneshot::channel();
        let (io_started, io_ready) = oneshot::channel();
        let actor = runtime.spawn(async move {
            actor_started.send(()).unwrap();
            io_disposed.await.expect_err("queued I/O was executed");
            41
        });
        let io = runtime.spawn_io(async move {
            io_started.send(()).unwrap();
            actor_disposed.await.expect_err("queued actor was executed");
            42
        });
        tokio::pin!(actor, io);
        assert!(futures::poll!(&mut actor).is_pending());
        assert!(futures::poll!(&mut io).is_pending());
        tokio::time::timeout(WAIT, async {
            actor_ready.await.unwrap();
            io_ready.await.unwrap();
        })
        .await
        .unwrap();
        let queued_actor = runtime.spawn(async move { queued_actor_input.send(()).unwrap() });
        let queued_io = runtime.spawn_io(async move { queued_io_input.send(()).unwrap() });
        tokio::pin!(queued_actor, queued_io);
        assert!(futures::poll!(&mut queued_actor).is_pending());
        assert!(futures::poll!(&mut queued_io).is_pending());
        assert_eq!(runtime.metrics().pending_messages, 2);
        let (closed, actor_result, io_result, rejected_actor, rejected_io) =
            tokio::time::timeout(WAIT, async {
                tokio::join!(
                    runtime.clone().shutdown(),
                    actor,
                    io,
                    queued_actor,
                    queued_io
                )
            })
            .await
            .expect("shutdown must wake both capacity queues to let active work finish");
        closed.unwrap();
        assert_eq!((actor_result.unwrap(), io_result.unwrap()), (41, 42));
        assert!(matches!(rejected_actor, Err(ActorError::Stopped)));
        assert!(matches!(rejected_io, Err(ActorError::Stopped)));
        assert_eq!(runtime.metrics().active_actors, 0);
        assert_eq!(runtime.metrics().pending_messages, 0);
    }
}
