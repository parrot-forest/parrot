//! The target, durable store and recovery client have independent lifetimes.
use super::*;
use parrot_orchestration_parrot_adapter::ActorStreamRecoveryError;
use parrot_orchestration_runtime::{
    CheckpointStatus, CheckpointStore, DurableError, RunContextOverrides, RuntimeError,
};
type Client = DurableServiceClient<TcpDurableServiceTransport>;

#[test]
fn handoff_future_size() {
    let store = client("127.0.0.1:1".into());
    let outer = std::mem::size_of_val(&handoff("business-dispatch"));
    println!(
        "role={} dispatch={} recover={} outer={outer}",
        std::mem::size_of_val(&run("dispatch")),
        std::mem::size_of_val(&dispatch(store.clone(), "partial-cancel")),
        std::mem::size_of_val(&recover(store, "partial-cancel"))
    );
    // Detect embedding the full scheduler back into this nested RPC worker.
    assert!(outer <= 16 * 1024, "handoff future grew to {outer} bytes");
}

pub(super) fn client(endpoint: String) -> Arc<Client> {
    Arc::new(Client::new(
        Arc::new(TcpDurableServiceTransport::new(endpoint)),
        scope(),
    ))
}

fn address() -> String {
    format!("parrot://{TARGET_ID}/target")
}

pub(super) fn tell(store: Arc<Client>) -> ActorTellJournal {
    ActorTellJournal::new(
        store,
        "tenant-a",
        "actor-federation",
        "remote-runtime",
        &address(),
    )
    .unwrap()
}

async fn dispatch(store: Arc<Client>, run: &str) {
    let dir = tempfile::tempdir().unwrap();
    let endpoint = std::env::var("PARROT_ACTOR_ENDPOINT").unwrap();
    let source = source_for(10, endpoint.parse().unwrap(), dir.path()).await;
    let remote = source.remote_ref(&address()).unwrap();
    let sink = Arc::new(Consumer::default());
    let is_tell = matches!(run, "lost-reply" | "tell-timeout");
    let adapter = if is_tell {
        let adapter = ActorNodeAdapter::remote_tell(remote)
            .with_durable_tell(tell(store.clone()))
            .unwrap();
        if run == "tell-timeout" {
            adapter
                .with_timeout(Duration::from_millis(1000))
                .with_cancel_delivery_receipt()
                .with_cleanup_timeout(Duration::from_millis(500))
        } else {
            adapter
        }
    } else {
        let target = sink.clone();
        ActorNodeAdapter::new(Box::new(remote))
            .with_durable_stream(
                ActorStreamJournal::new(store.clone()),
                "primary",
                move |_| target.clone(),
            )
            .unwrap()
    };
    let engine = runtime(Arc::new(adapter));
    let result = engine
        .run_with_cancel_and_budget_context_and_checkpoint(
            run,
            OrchestrationValue::text("order"),
            &CancellationHandle::new(),
            false,
            parrot_orchestration_core::BudgetSnapshot::new(20, 60_000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            store.clone(),
        )
        .await;
    assert!(
        matches!(&result, Err(RuntimeError::Unknown { .. })),
        "{result:?}"
    );
    let cp = store
        .load(run)
        .await
        .unwrap()
        .expect("missing Unknown checkpoint");
    let ctx = &cp.active_nodes[0].context;
    let expected = format!("{}:{}", ctx.run_id, ctx.step_id);
    assert!(
        matches!(&result,Err(RuntimeError::Unknown{operation_id,..}) if operation_id==&expected),
        "{result:?}"
    );
    assert_eq!(sink.chunks.lock().unwrap().len(), usize::from(!is_tell));
    if run == "tell-timeout" {
        assert!(!tell(store.clone())
            .withdraw_unclaimed(&node(), ctx)
            .await
            .unwrap());
        println!("TIMED_OUT {expected}");
    }
    assert!(!engine.has_ready_receipt(&cp).await.unwrap());
    println!("STALE_VERSION {}", cp.checkpoint_version);
    source.shutdown().await.unwrap();
}

async fn fail_delivery(store: Arc<Client>, run: &str) {
    struct Full;
    #[async_trait]
    impl StreamSink for Full {
        async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
            assert_eq!(chunk.sequence, 1);
            assert!(chunk.is_final);
            assert_eq!(chunk.content, OrchestrationValue::text("charged"));
            Err(StreamSinkError::Retryable("full".into()))
        }
    }

    assert_eq!(run, "partial-success");
    let cp = store.load(run).await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::Unknown { .. }));
    let ctx = &cp.active_nodes[0].context;
    let recovery = Arc::new(
        ActorStreamRecovery::new(address(), ActorStreamJournal::new(store.clone()), "primary")
            .unwrap(),
    );
    let engine = runtime(recovery.clone());
    let raw = std::env::var("PARROT_ACTOR_BUSINESS_PROOF").unwrap();
    let (id, receipt): (ActorStreamId, ActorStreamReceipt) = serde_json::from_str(&raw).unwrap();
    assert_eq!(recovery.invocation(&node(), ctx).await.unwrap(), id);
    recovery.reconcile(&node(), ctx, &receipt).await.unwrap();
    let lost = Arc::new(Consumer {
        lose_close: true,
        ..Default::default()
    });
    let sinks: [(Arc<dyn StreamSink>, &str); 2] = [
        (Arc::new(Full), "full"),
        (lost.clone(), "lost consumer close"),
    ];
    for (sink, expected) in sinks {
        let error = recovery
            .replay_stream(&node(), ctx, 1, |_| sink)
            .await
            .unwrap_err();
        assert!(
            matches!(error, ActorStreamRecoveryError::Sink(
            StreamSinkError::Retryable(ref reason)) if reason == expected),
            "{error:?}"
        );
        assert!(!engine.has_ready_receipt(&cp).await.unwrap());
        assert_eq!(store.load(run).await.unwrap().unwrap(), cp);
    }
    let chunks = lost.chunks.lock().unwrap();
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].sequence, 1);
    assert!(chunks[0].is_final);
    println!("UNACKNOWLEDGED 1");
}

async fn recover(store: Arc<Client>, run: &str) {
    let cp = store.load(run).await.unwrap().unwrap();
    assert!(matches!(cp.status, CheckpointStatus::Unknown { .. }));
    let ctx = &cp.active_nodes[0].context;
    let mut altered = ctx.clone();
    altered.tenant_id.push('x');
    let raw = std::env::var("PARROT_ACTOR_BUSINESS_PROOF").unwrap();
    let engine = if matches!(run, "lost-reply" | "tell-timeout") {
        let recovery = Arc::new(tell(store.clone()));
        let engine = runtime(recovery.clone());
        let (key, receipt): (String, ActorTellReceipt) = serde_json::from_str(&raw).unwrap();
        assert_eq!(recovery.ledger_key(&node(), ctx).unwrap(), key);
        assert!(recovery
            .reconcile(&node(), &altered, &receipt)
            .await
            .is_err());
        assert!(!engine.has_ready_receipt(&cp).await.unwrap());
        for _ in 0..2 {
            recovery.reconcile(&node(), ctx, &receipt).await.unwrap();
        }
        engine
    } else {
        let recovery = Arc::new(
            ActorStreamRecovery::new(address(), ActorStreamJournal::new(store.clone()), "primary")
                .unwrap(),
        );
        let engine = runtime(recovery.clone());
        let (id, receipt): (ActorStreamId, ActorStreamReceipt) =
            serde_json::from_str(&raw).unwrap();
        assert_eq!(recovery.invocation(&node(), ctx).await.unwrap(), id);
        assert!(recovery
            .reconcile(&node(), &altered, &receipt)
            .await
            .is_err());
        assert!(!engine.has_ready_receipt(&cp).await.unwrap());
        for _ in 0..2 {
            recovery.reconcile(&node(), ctx, &receipt).await.unwrap();
        }
        let sink = Arc::new(Consumer::default());
        if run == "partial-success" {
            assert!(!engine.has_ready_receipt(&cp).await.unwrap());
            for _ in 0..2 {
                recovery
                    .replay_stream(&node(), ctx, 1, |_| sink.clone())
                    .await
                    .unwrap();
            }
            let chunks = sink.chunks.lock().unwrap();
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].sequence, 1);
            assert!(chunks[0].is_final);
            assert_eq!(chunks[0].content, OrchestrationValue::text("charged"));
        } else {
            assert!(recovery
                .replay_stream(&node(), ctx, 1, |_| sink.clone())
                .await
                .is_err());
            assert!(sink.chunks.lock().unwrap().is_empty());
        }
        engine
    };
    assert!(engine.has_ready_receipt(&cp).await.unwrap());
    let result = engine
        .resume_ready_checkpoint(cp, &CancellationHandle::new(), false, store, None)
        .await;
    assert!(
        matches!(
            (run, &result),
            (
                "lost-reply" | "tell-timeout" | "partial-success",
                Ok(Some(_))
            )
        ) || matches!((run,&result),
        ("partial-failed",Err(RuntimeError::NodeFailed{message,..})) if message=="declined")
            || matches!(
                (run, &result),
                ("partial-cancel", Err(RuntimeError::Cancelled(_)))
            ),
        "{result:?}"
    );
}

async fn verify(store: Arc<Client>, run: &str) {
    let old: u64 = std::env::var("PARROT_ACTOR_STALE_VERSION")
        .unwrap()
        .parse()
        .unwrap();
    let current = store.load(run).await.unwrap().unwrap();
    assert!(current.checkpoint_version > old);
    assert!(matches!(
        (run, &current.status),
        (
            "lost-reply" | "tell-timeout" | "partial-success",
            CheckpointStatus::Completed
        ) | ("partial-failed", CheckpointStatus::Failed { .. })
            | ("partial-cancel", CheckpointStatus::Cancelled)
    ));
    let mut stale = current.clone();
    stale.checkpoint_version = old + 1;
    stale.completed = false;
    stale.status = CheckpointStatus::InProgress;
    let rejected = store.compare_and_set(run, old, stale).await;
    assert!(
        matches!(rejected, Err(DurableError::Conflict | DurableError::Fenced)),
        "{rejected:?}"
    );
    assert_eq!(store.load(run).await.unwrap().unwrap(), current);
    println!("FINAL_VERSION {}", current.checkpoint_version);
}

pub(super) async fn run(role: &str) {
    let store = client(std::env::var("PARROT_ACTOR_STORE").unwrap());
    let run = std::env::var("PARROT_ACTOR_BUSINESS_RUN").unwrap();
    match role {
        "dispatch" => dispatch(store, &run).await,
        "fail-delivery" => fail_delivery(store, &run).await,
        "recover" => recover(store, &run).await,
        "verify" => verify(store, &run).await,
        _ => panic!("unexpected business role"),
    }
}
