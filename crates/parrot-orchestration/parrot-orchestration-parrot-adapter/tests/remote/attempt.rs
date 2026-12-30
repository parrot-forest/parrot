use super::*;
use parrot_orchestration_core::NodeOutcome;
use parrot_orchestration_parrot_adapter::{
    ActorAttemptCommand as Command, ActorAttemptPolicy, ActorAttemptReply as Reply,
    ActorAttemptResult, ActorAttemptServer, ActorAttemptStatus as Status, ActorRuntimeRegistry,
};
use std::num::NonZeroUsize;

#[derive(Clone)]
pub(super) struct Endpoint {
    server: ActorAttemptServer,
    started: Arc<Notify>,
    stopped: Arc<Notify>,
    cancels: Arc<AtomicUsize>,
    replies: Arc<AtomicUsize>,
}

impl Endpoint {
    fn new() -> Self {
        Self {
            server: ActorAttemptServer::new(
                "tenant",
                "remote-test",
                NonZeroUsize::new(16).unwrap(),
                Duration::from_secs(5),
            ),
            started: Default::default(),
            stopped: Default::default(),
            cancels: Default::default(),
            replies: Default::default(),
        }
    }

    pub(super) async fn respond(&self, message: BoxedMessage) -> ActorResult<BoxedMessage> {
        let command = *message.downcast::<Command>().expect("no v1 fallback");
        let control = matches!(command, Command::Cancel(_));
        if control {
            self.cancels.fetch_add(1, Ordering::SeqCst);
        }
        // The test gateway has one caller. Production hosts supply the
        // authenticated principal for each command after checking its scope.
        let reply = self
            .server
            .handle("test-caller", command, |req, cancel| async move {
                if req.step_id == "ask-step" {
                    return ActorAttemptResult::Completed(ActorNodeResponse { output: req.input });
                }
                self.started.notify_one();
                cancel.cancelled().await;
                self.stopped.notify_one();
                ActorAttemptResult::Stopped {
                    effects: req.step_id == "effects",
                }
            })
            .await;
        if control {
            assert!(matches!(reply, Reply::Status(_, Status::Requested)));
        }
        if matches!(reply, Reply::Status(_, Status::Stopped { .. })) {
            self.replies.fetch_add(1, Ordering::SeqCst);
        }
        Ok(Box::new(reply))
    }
}

fn policy() -> ActorAttemptPolicy {
    ActorAttemptPolicy::new(Duration::from_secs(1)).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mtls_attempts_acknowledge_ask_tell_and_confirm_remote_stop() {
    let pki = Pki::new();
    let from = "attempt-source.test";
    let to = "attempt-target.test";
    let config = |name: &str| {
        RemoteConfig::tcp(name, Some("127.0.0.1:0".parse().unwrap()))
            .with_mtls(pki.node(name), Vec::<String>::new())
    };
    let endpoint = Endpoint::new();
    let mut service = Service::new(Default::default(), Default::default());
    let source = RemoteActorSystem::new(config(from), Arc::new(service.clone())).unwrap();
    service.attempts = Some(endpoint.clone());
    let target = RemoteActorSystem::new(config(to), Arc::new(service)).unwrap();
    source.start().await.unwrap();
    target.start().await.unwrap();
    source
        .connect(&NodeAddr::tcp(to, target.local_addr().unwrap()))
        .await
        .unwrap();
    let systems = ActorRuntimeRegistry::default();
    let handle = systems
        .dedicated(
            "remote-runtime",
            "tenant",
            "remote-test",
            Default::default(),
            1,
        )
        .unwrap();
    handle
        .system()
        .set_remote_gateway(Arc::new(Gateway(source.gateway())));
    let path = format!("parrot://{to}/target");
    let bind = || {
        handle
            .bind("tenant", "remote-test", "actor.remote", &path)
            .unwrap()
    };
    let mut spec = node();
    spec.execution = handle.profile();
    for tell in [false, true] {
        let mut ctx = context();
        ctx.step_id = "ask-step".into();
        ctx.input = OrchestrationValue::Bytes(vec![255, 0, 17]);
        let expected = if tell {
            OrchestrationValue::Null
        } else {
            ctx.input.clone()
        };
        let adapter =
            if tell { bind().with_tell() } else { bind() }.with_confirmed_cancellation(policy());
        let result = adapter.execute(&spec, ctx).await.unwrap();
        assert!(matches!(result, NodeOutcome::Completed{output,..} if output==expected));
    }
    for (step, abort) in [("step", false), ("effects", false), ("dropped", true)] {
        let token = CancellationHandle::new();
        let job = tokio::spawn({
            let token = token.clone();
            let adapter = bind().with_confirmed_cancellation(policy()).with_tell();
            let spec = spec.clone();
            let mut ctx = context();
            ctx.step_id = step.into();
            async move { adapter.execute_with_cancel(&spec, ctx, &token).await }
        });
        tokio::time::timeout(Duration::from_secs(2), endpoint.started.notified())
            .await
            .unwrap();
        if abort {
            job.abort();
            assert!(job.await.unwrap_err().is_cancelled());
        } else {
            token.cancel();
            let result = tokio::time::timeout(Duration::from_secs(2), job)
                .await
                .unwrap()
                .unwrap();
            if step == "effects" {
                assert!(
                    matches!(result,Ok(NodeOutcome::Unknown{ref operation_id,..}) if operation_id=="run:effects"),
                    "{result:?}"
                );
            } else {
                assert!(matches!(result, Err(NodeError::Cancelled)), "{result:?}");
            }
        }
        tokio::time::timeout(Duration::from_secs(2), endpoint.stopped.notified())
            .await
            .unwrap();
    }
    assert_eq!(endpoint.cancels.load(Ordering::SeqCst), 3);
    assert!(endpoint.replies.load(Ordering::SeqCst) >= 2);
    systems
        .shutdown("remote-runtime", Duration::from_secs(1))
        .await
        .unwrap();
    source.shutdown().await.unwrap();
    target.shutdown().await.unwrap();
}
