use super::*;
use parrot_orchestration_core::NodeOutcome;
use parrot_orchestration_parrot_adapter::{
    ActorRuntimeError, ActorRuntimePhase, ActorRuntimeRegistry,
};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(3);

#[tokio::test]
async fn deployment_profile_actor_owns_mailbox_and_retires_probes() {
    use parrot_orchestration_parrot_adapter::DedicatedActorConfig;
    let registry = ActorRuntimeRegistry::default();
    let mut config: DedicatedActorConfig = serde_json::from_value(serde_json::json!({
        "profile":"actor-dedicated","runtime_id":"dedicated","actor_runtime_mode":"dedicated",
        "mailbox_capacity":32,"max_actor_concurrency":2
    }))
    .unwrap();
    let handle = config.start(&registry, "tenant", "app").unwrap();
    assert_eq!(handle.system().config().default_mailbox_capacity, 32);
    assert_eq!(handle.health().limit, 2);
    assert_eq!(handle.probe().response("/readyz"), (200, "ok"));
    assert!(config.start(&registry, "tenant", "app").is_err());
    let actor = handle
        .system()
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let (mut node, ctx) = stream_fixture();
    node.execution = handle.profile();
    let bound = handle
        .bind("tenant", "app", &node.kind, &actor.path())
        .unwrap();
    assert!(
        matches!(bound.execute(&node,ctx.clone()).await.unwrap(), NodeOutcome::Completed {output,..} if output==ctx.input)
    );
    registry.shutdown("dedicated", LIMIT).await.unwrap();
    assert_eq!(handle.probe().response("/readyz").0, 503);
    assert_eq!(handle.probe().response("/livez").0, 503);
    config.actor_runtime_mode = "shared".into();
    assert!(config.start(&registry, "tenant", "app").is_err());
    config.actor_runtime_mode = "dedicated".into();
    for bad in [0, usize::MAX] {
        config.mailbox_capacity = bad;
        assert!(config.start(&registry, "tenant", "app").is_err());
    }
    assert!(registry.resolve("dedicated").is_err());
}

#[tokio::test]
async fn scoped_bindings_reject_wrong_owners_profiles_and_retired_generations() {
    let registry = ActorRuntimeRegistry::default();
    let shared = ThreadActorSystem::shared(Default::default());
    let runtime = registry
        .register_shared("thread", shared.clone(), 1)
        .unwrap();
    for id in ["thread", "renamed"] {
        assert!(matches!(
            registry.register_shared(id, shared.clone(), 1),
            Err(ActorRuntimeError::Duplicate)
        ));
    }
    assert!(matches!(
        registry.dedicated("thread", "tenant", "app", Default::default(), 1),
        Err(ActorRuntimeError::Duplicate)
    ));
    assert!(matches!(
        registry.dedicated("bad", "tenant", "app", Default::default(), 0),
        Err(ActorRuntimeError::Invalid)
    ));
    let dedicated = registry
        .dedicated("private", "tenant", "app", Default::default(), 2)
        .unwrap();
    let actor = dedicated
        .system()
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let (mut node, context) = stream_fixture();
    for (tenant, app) in [("other", "app"), ("tenant", "other")] {
        assert!(matches!(
            dedicated.bind(tenant, app, &node.kind, &actor.path()),
            Err(ActorRuntimeError::Denied)
        ));
    }
    let bound = dedicated
        .bind("tenant", "app", &node.kind, &actor.path())
        .unwrap();
    for profile in [
        runtime.profile(),
        ExecutionProfile::ParrotActor {
            runtime_id: "private".into(),
        },
        ExecutionProfile::DedicatedActorRuntime {
            runtime_id: "other".into(),
        },
    ] {
        node.execution = profile;
        assert!(matches!(
            bound.execute(&node, context.clone()).await,
            Err(NodeError::NonRetryable(_))
        ));
    }
    node.execution = dedicated.profile();
    for field in 0..4 {
        let mut c = context.clone();
        let mut n = node.clone();
        match field {
            0 => c.tenant_id = "other".into(),
            1 => c.application_id = "other".into(),
            2 => c.node_id = "other".into(),
            _ => n.kind = "other".into(),
        }
        assert!(matches!(
            bound.execute(&n, c.clone()).await,
            Err(NodeError::NonRetryable(_))
        ));
        assert!(bound.recover_attempt(&n, &c).await.is_err());
        assert!(bound.resolution_proof(&n, &c, "op").await.is_err());
    }
    let cancel = CancellationHandle::new();
    cancel.cancel();
    assert!(matches!(
        bound
            .execute_with_cancel(&node, context.clone(), &cancel)
            .await,
        Err(NodeError::Cancelled)
    ));
    assert!(
        matches!(bound.execute(&node,context.clone()).await, Ok(NodeOutcome::Completed{output,..}) if output == context.input)
    );
    registry.shutdown("private", LIMIT).await.unwrap();
    assert!(dedicated.system().is_shutting_down());
    assert_eq!(dedicated.health().phase, ActorRuntimePhase::Closed);
    let next = registry
        .dedicated("private", "tenant", "app", Default::default(), 2)
        .unwrap();
    assert!(!Arc::ptr_eq(next.system(), dedicated.system()));
    assert!(matches!(
        bound.execute(&node, context.clone()).await,
        Err(NodeError::NonRetryable(_))
    ));
    assert!(bound.recover_attempt(&node, &context).await.is_err());
    assert!(bound.resolution_proof(&node, &context, "op").await.is_err());
    registry.shutdown("private", LIMIT).await.unwrap();
    registry.shutdown("thread", LIMIT).await.unwrap();
    assert!(!shared.is_shutting_down());
    shared.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn managed_stream_and_tell_preserve_delivery_semantics() {
    let registry = ActorRuntimeRegistry::default();
    let dedicated = registry
        .dedicated("private", "tenant", "app", Default::default(), 1)
        .unwrap();
    let stream = dedicated
        .system()
        .spawn_root_typed_thread(StreamActor, EmptyConfig)
        .await
        .unwrap();
    let tell = dedicated
        .system()
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let (mut n, c) = stream_fixture();
    n.execution = dedicated.profile();
    let sink = Arc::new(RecordingStreamSink::default());
    let bound = dedicated
        .bind("tenant", "app", &n.kind, &stream.path())
        .unwrap()
        .with_stream()
        .with_stream_sink(sink.clone());
    assert!(matches!(
        bound.execute(&n, c.clone()).await,
        Ok(NodeOutcome::Completed { .. })
    ));
    assert_eq!(sink.chunks.lock().unwrap().len(), 2);
    assert_eq!(sink.closed.load(Ordering::SeqCst), 1);
    let bound = dedicated
        .bind("tenant", "app", &n.kind, &tell.path())
        .unwrap()
        .with_tell()
        .with_delivery_receipt(Arc::new(UnknownReceiptProvider));
    assert!(
        matches!(bound.execute(&n,c).await,Ok(NodeOutcome::Unknown{operation_id,..}) if operation_id=="run:run:step")
    );
    registry.shutdown("private", LIMIT).await.unwrap();
}

#[tokio::test]
async fn bounded_drain_closes_admission_and_keeps_shared_system_alive() {
    for expire in [false, true] {
        let registry = ActorRuntimeRegistry::default();
        let system = ThreadActorSystem::shared(Default::default());
        let handle = registry
            .register_shared("thread", system.clone(), 1)
            .unwrap();
        let (admitted, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let (cancelled, mut cancellations) = tokio::sync::mpsc::unbounded_channel();
        let released = Arc::new(tokio::sync::Notify::new());
        let actor = system
            .spawn_root_typed_thread(
                HeldAsk {
                    admitted,
                    cancelled,
                    released: released.clone(),
                },
                EmptyConfig,
            )
            .await
            .unwrap();
        let (mut n, c) = stream_fixture();
        n.timeout_ms = None;
        let executor = Arc::new(
            handle
                .bind("tenant", "app", &n.kind, &actor.path())
                .unwrap(),
        );
        let pending = tokio::spawn({
            let (node, ctx, executor) = (n.clone(), c.clone(), executor.clone());
            async move { executor.execute(&node, ctx).await }
        });
        let operation = timeout(LIMIT, requests.recv()).await.unwrap().unwrap();
        assert_eq!(registry.health("thread").unwrap().in_flight, 1);
        assert!(matches!(
            executor.execute(&n, c.clone()).await,
            Err(NodeError::Failed(_))
        ));
        let other = registry
            .dedicated("other", "tenant", "app", Default::default(), 1)
            .unwrap();
        let echo = other
            .system()
            .spawn_root_typed_thread(EchoActor, EmptyConfig)
            .await
            .unwrap();
        let mut other_node = n.clone();
        other_node.execution = other.profile();
        assert!(matches!(
            other
                .bind("tenant", "app", &n.kind, &echo.path())
                .unwrap()
                .execute(&other_node, c.clone())
                .await,
            Ok(NodeOutcome::Completed { .. })
        ));
        registry.shutdown("other", LIMIT).await.unwrap();
        let grace = if expire { Duration::ZERO } else { LIMIT };
        // Drop the first waiter after it has begun the drain.
        {
            let first = handle.close(grace);
            tokio::pin!(first);
            assert!(futures::poll!(&mut first).is_pending());
        }
        assert_eq!(handle.health().phase, ActorRuntimePhase::Draining);
        assert!(matches!(
            executor.execute(&n, c).await,
            Err(NodeError::NonRetryable(_))
        ));
        if !expire {
            released.notify_one();
        }
        let (a, b) = timeout(LIMIT, async {
            tokio::join!(handle.close(LIMIT), registry.shutdown("thread", LIMIT))
        })
        .await
        .unwrap();
        a.unwrap();
        b.unwrap();
        let outcome = timeout(LIMIT, pending).await.unwrap().unwrap().unwrap();
        if expire {
            assert!(
                matches!(outcome,NodeOutcome::Unknown{operation_id,..} if operation_id==operation)
            );
            released.notify_one();
            assert_eq!(
                timeout(LIMIT, cancellations.recv()).await.unwrap(),
                Some(operation)
            );
        } else {
            assert!(matches!(outcome, NodeOutcome::Completed { .. }));
        }
        assert_eq!(handle.health().in_flight, 0);
        assert!(!system.is_shutting_down());
        assert!(requests.try_recv().is_err());
        assert!(cancellations.try_recv().is_err());
        system.shutdown_internal().await.unwrap();
    }
}
