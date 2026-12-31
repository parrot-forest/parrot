use super::*;
use parrot_orchestration_core::NodeOutcome;
use parrot_orchestration_parrot_adapter::{ActorStreamEndpoint, ActorStreamWindow};
use parrot_remote::ConnectionRequest;
use std::num::NonZeroUsize;
use tokio::time::timeout;

#[derive(Clone)]
pub(super) struct Handler {
    peer: String,
    endpoint: ActorStreamEndpoint,
    opened: Arc<AtomicUsize>,
    polls: Arc<AtomicUsize>,
}

impl Handler {
    fn attach(service: &mut Service, peer: &str, window: ActorStreamWindow) -> Self {
        service.streams =
            ActorStreamServer::new(NonZeroUsize::new(4).unwrap(), Duration::from_secs(5));
        let handler = Self {
            peer: peer.to_owned(),
            endpoint: ActorStreamEndpoint::new(service.streams.clone(), window),
            opened: service.calls.clone(),
            polls: service.polls.clone(),
        };
        service.window = Some(handler.clone());
        handler
    }

    pub(super) async fn respond(&self, message: BoxedMessage) -> ActorResult<BoxedMessage> {
        let request = message
            .downcast::<ConnectionRequest>()
            .map_err(|_| ActorError::MessageHandlingError("expected direct connection".into()))?;
        let polls = self.polls.clone();
        let opened = self.opened.clone();
        self.endpoint
            .handle(
                *request,
                |peer, path, id, _| {
                    peer == self.peer
                        && path.ends_with("/target")
                        && id.tenant_id == "tenant"
                        && id.application_id == "remote-test"
                },
                move |request| {
                    opened.fetch_add(1, Ordering::SeqCst);
                    futures::stream::iter((0..3).map(move |i| {
                        polls.fetch_add(1, Ordering::SeqCst);
                        if i == 2 {
                            ActorStreamItem::Complete(request.input.clone())
                        } else {
                            ActorStreamItem::Chunk(OrchestrationValue::Integer(i))
                        }
                    }))
                },
            )
            .await
    }
}

async fn wait_for(mut condition: impl FnMut() -> bool) {
    timeout(Duration::from_secs(1), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stream made no progress");
}

async fn drained(service: &Service) {
    timeout(Duration::from_secs(1), async {
        while service.streams.active().await != 0
            || service.window.as_ref().unwrap().endpoint.pending().await != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("session or grant leaked");
}

fn adapter(
    remote: &parrot_remote::RemoteActorRef,
    window: &ActorStreamWindow,
    capacity: usize,
) -> (
    ActorNodeAdapter,
    tokio::sync::mpsc::Receiver<parrot_orchestration_parrot_adapter::StreamChunk>,
) {
    let (sink, rx) = ChannelStreamSink::channel(NonZeroUsize::new(capacity).unwrap());
    (
        ActorNodeAdapter::new(Box::new(remote.clone()))
            .with_incremental_stream(move |_| sink.clone())
            .with_stream_window(window.clone()),
        rx,
    )
}

#[tokio::test]
async fn stream_window_mtls_backpressure_cancel_disconnect_and_renegotiate() {
    let pki = Pki::new();
    let caller = "window-source.test";
    let receiver = "window-target.test";
    let config = |id: &str| {
        RemoteConfig::tcp(id, Some("127.0.0.1:0".parse().unwrap()))
            .with_mtls(pki.node(id), Vec::<String>::new())
    };
    let source = RemoteActorSystem::new(
        config(caller),
        Arc::new(Service::new(Default::default(), Default::default())),
    )
    .unwrap();
    let mut service = Service::new(Default::default(), Default::default());
    let handler = Handler::attach(
        &mut service,
        caller,
        ActorStreamWindow::new(2, 256, 256).unwrap(),
    );
    let target = RemoteActorSystem::new(config(receiver), Arc::new(service.clone())).unwrap();
    source.start().await.unwrap();
    target.start().await.unwrap();
    let addr = NodeAddr::tcp(receiver, target.local_addr().unwrap());
    source.connect(&addr).await.unwrap();
    let remote = source
        .remote_ref("parrot://window-target.test/target")
        .unwrap();
    let window = ActorStreamWindow::new(4, 1024, 512).unwrap();
    let (first, _blocked) = adapter(&remote, &window, 1);
    let token = CancellationHandle::new();
    let signal = token.clone();
    let running =
        tokio::spawn(async move { first.execute_with_cancel(&node(), context(), &signal).await });
    wait_for(|| handler.polls.load(Ordering::SeqCst) == 2).await;
    let (second, mut rx) = adapter(&remote, &window, 3);
    let waiting = tokio::spawn(async move { second.execute(&node(), context()).await });
    timeout(Duration::from_secs(1), async {
        while handler.endpoint.pending().await != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(timeout(Duration::from_millis(60), rx.recv()).await.is_err());
    assert_eq!(handler.opened.load(Ordering::SeqCst), 1);
    token.cancel();
    assert!(matches!(running.await.unwrap(), Err(NodeError::Cancelled)));
    assert!(matches!(
        waiting.await.unwrap().unwrap(),
        NodeOutcome::Completed { .. }
    ));
    for seq in 0..3 {
        assert_eq!(rx.recv().await.unwrap().sequence, seq);
    }
    drained(&service).await;
    let (third, _blocked) = adapter(&remote, &window, 1);
    let stalled = tokio::spawn(async move { third.execute(&node(), context()).await });
    wait_for(|| handler.polls.load(Ordering::SeqCst) == 7).await;
    source.reload_mtls(&pki.node(caller)).await.unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(1), stalled)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        NodeOutcome::Unknown { .. }
    ));
    drained(&service).await;
    source.connect(&addr).await.unwrap();
    let (retry, _rx) = adapter(&remote, &window, 3);
    assert!(matches!(
        retry.execute(&node(), context()).await.unwrap(),
        NodeOutcome::Completed { .. }
    ));
    assert_eq!(handler.opened.load(Ordering::SeqCst), 4);
    drained(&service).await;
    source.shutdown().await.unwrap();
    target.shutdown().await.unwrap();
}

#[tokio::test]
async fn stream_window_missing_capability_wrong_tenant_and_oversize_fail_closed() {
    let mut service = Service::new(Default::default(), Default::default());
    let handler = Handler::attach(
        &mut service,
        "window-a",
        ActorStreamWindow::new(3, 512, 128).unwrap(),
    );
    let source = RemoteActorSystem::new(
        RemoteConfig::mem("window-a"),
        Arc::new(Service::new(Default::default(), Default::default())),
    )
    .unwrap();
    let target =
        RemoteActorSystem::new(RemoteConfig::mem("window-b"), Arc::new(service.clone())).unwrap();
    source.start().await.unwrap();
    target.start().await.unwrap();
    source.connect_mem_pair(&target).await.unwrap();
    let remote = source.remote_ref("parrot://window-b/target").unwrap();
    let reverse = target.remote_ref("parrot://window-a/target").unwrap();
    let window = ActorStreamWindow::new(1, 512, 512).unwrap();
    for (reference, tenant) in [(&remote, "denied"), (&reverse, "tenant")] {
        let mut ctx = context();
        ctx.tenant_id = tenant.into();
        let result = ActorNodeAdapter::new(Box::new(reference.clone()))
            .with_incremental_stream(|_| panic!("invalid grant created sink"))
            .with_stream_window(window.clone())
            .execute(&node(), ctx)
            .await;
        assert!(
            matches!(result, Err(NodeError::NonRetryable(_))),
            "{result:?}"
        );
    }
    assert_eq!(handler.opened.load(Ordering::SeqCst), 0);
    let (run, mut rx) = adapter(&remote, &window, 3);
    let mut ctx = context();
    ctx.input = OrchestrationValue::Bytes(vec![0; 512]);
    let result = run.execute(&node(), ctx).await;
    assert!(
        matches!(result, Ok(NodeOutcome::Unknown { .. })),
        "{result:?}"
    );
    assert_eq!(rx.recv().await.unwrap().sequence, 0);
    assert_eq!(rx.recv().await.unwrap().sequence, 1);
    assert!(rx.recv().await.is_none());
    drained(&service).await;
    source.shutdown().await.unwrap();
    target.shutdown().await.unwrap();
}
