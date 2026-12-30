use super::*;
use parrot_orchestration_core::NodeOutcome;
use parrot_orchestration_parrot_adapter::ActorAttemptPolicy;
use std::any::Any;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Direct,
    Unsupported,
    Lost,
    Mismatch,
    Pending,
    Completed,
    Partial,
    Slow,
}

#[derive(Clone)]
struct Peer {
    server: Server,
    mode: Mode,
    starts: Arc<AtomicUsize>,
    cancels: Arc<AtomicUsize>,
    token: CancellationHandle,
}
impl Peer {
    fn new(mode: Mode) -> Self {
        Self {
            server: server(2),
            mode,
            starts: Default::default(),
            cancels: Default::default(),
            token: CancellationHandle::new(),
        }
    }
    fn adapter(&self) -> ActorNodeAdapter {
        ActorNodeAdapter::new(Box::new(self.clone())).with_confirmed_cancellation(
            ActorAttemptPolicy::new(Duration::from_millis(100)).unwrap(),
        )
    }
}
impl std::fmt::Debug for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.mode.fmt(f)
    }
}
impl ActorRef for Peer {
    fn send<'a>(&'a self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let cmd = *msg.downcast::<Command>().expect("unexpected v1 fallback");
            if self.mode == Mode::Unsupported {
                return Err(ActorError::Stopped);
            }
            if matches!(&cmd, Start(..)) {
                self.starts.fetch_add(1, Ordering::SeqCst);
            }
            if matches!(&cmd, Cancel(_)) {
                self.cancels.fetch_add(1, Ordering::SeqCst);
            }
            if let Cancel(t) | Lookup(t) = &cmd {
                let status = match self.mode {
                    Mode::Direct => None,
                    Mode::Lost => return Err(ActorError::Timeout),
                    Mode::Mismatch => {
                        let mut other = t.clone();
                        other.id.attempt += 1;
                        Some(Status(other, NotStarted))
                    }
                    Mode::Pending => Some(Status(t.clone(), Requested)),
                    Mode::Completed => Some(Status(t.clone(), AlreadyCompleted)),
                    Mode::Partial => Some(Status(t.clone(), Stopped { effects: true })),
                    Mode::Slow => std::future::pending().await,
                    Mode::Unsupported => unreachable!(),
                };
                if let Some(status) = status {
                    return Ok(Box::new(status) as BoxedMessage);
                }
            }
            let reply = self
                .server
                .handle("caller", cmd, |_, child| async move {
                    self.token.cancel();
                    child.cancelled().await;
                    ResultOfAttempt::Stopped { effects: false }
                })
                .await;
            Ok(Box::new(reply) as BoxedMessage)
        })
    }
    fn send_with_timeout<'a>(
        &'a self,
        msg: BoxedMessage,
        _: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send(msg)
    }
    fn deliver<'a>(&'a self, _: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        panic!("unexpected v1 delivery")
    }
    fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
        Box::pin(async { Ok(()) })
    }
    fn path(&self) -> String {
        "/attempt".into()
    }
    fn is_alive<'a>(&'a self) -> BoxedFuture<'a, bool> {
        Box::pin(async { true })
    }
    fn clone_boxed(&self) -> parrot_api::types::BoxedActorRef {
        Box::new(self.clone())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[tokio::test]
async fn local_execution_can_confirm_its_own_stop() {
    let peer = Peer::new(Mode::Direct);
    let (node, ctx) = stream_fixture();
    let result = peer
        .adapter()
        .execute_with_cancel(&node, ctx, &peer.token)
        .await;
    assert_eq!(peer.cancels.load(Ordering::SeqCst), 1);
    assert!(matches!(result, Err(NodeError::Cancelled)), "{result:?}");
}

#[tokio::test]
async fn ambiguous_cancel_preserves_original_operation() {
    for mode in [
        Mode::Lost,
        Mode::Mismatch,
        Mode::Pending,
        Mode::Completed,
        Mode::Partial,
        Mode::Slow,
    ] {
        let peer = Peer::new(mode);
        let (node, ctx) = stream_fixture();
        let result = tokio::time::timeout(
            Duration::from_millis(800),
            peer.adapter()
                .with_tell()
                .execute_with_cancel(&node, ctx, &peer.token),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            matches!(&result,NodeOutcome::Unknown{operation_id,..} if operation_id=="run:run:step"),
            "{mode:?} {result:?}"
        );
        assert_eq!(peer.cancels.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn incompatible_bindings_and_v1_only_targets_never_start() {
    let peer = Peer::new(Mode::Direct);
    let (mut node, ctx) = stream_fixture();
    for adapter in [
        peer.adapter().with_stream(),
        peer.adapter()
            .with_delivery_receipt(Arc::new(UnknownReceiptProvider)),
    ] {
        assert!(matches!(
            adapter.execute(&node, ctx.clone()).await,
            Err(NodeError::NonRetryable(_))
        ));
    }
    let legacy = Peer::new(Mode::Unsupported);
    assert!(matches!(
        legacy.adapter().execute(&node, ctx.clone()).await,
        Err(NodeError::NonRetryable(_))
    ));
    assert_eq!(legacy.starts.load(Ordering::SeqCst), 0);
    node.timeout_ms = None;
    assert!(matches!(
        peer.adapter().execute(&node, ctx).await,
        Err(NodeError::NonRetryable(_))
    ));
    assert_eq!(peer.starts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn cancelled_on_prepare_never_sends_start() {
    let peer = Peer::new(Mode::Direct);
    let token = peer.token.clone();
    let policy = ActorAttemptPolicy::new(Duration::from_millis(100))
        .unwrap()
        .on_prepared(move |_| token.cancel());
    let (node, ctx) = stream_fixture();
    let result = peer
        .adapter()
        .with_confirmed_cancellation(policy)
        .execute_with_cancel(&node, ctx, &peer.token)
        .await;
    assert!(matches!(result, Err(NodeError::Cancelled)));
    assert_eq!(peer.starts.load(Ordering::SeqCst), 0);
    assert_eq!(peer.cancels.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cleanup_holds_shared_capacity_until_timeout_and_then_releases_it() {
    let peer = Peer::new(Mode::Slow);
    let policy = ActorAttemptPolicy::new(Duration::from_millis(150))
        .unwrap()
        .with_max_inflight(NonZeroUsize::MIN)
        .unwrap();
    let first = peer.adapter().with_confirmed_cancellation(policy.clone());
    let (node, ctx) = stream_fixture();
    let mut job = Box::pin(first.execute_with_cancel(&node, ctx.clone(), &peer.token));
    assert!(futures::poll!(job.as_mut()).is_pending());
    assert!(peer.token.is_cancelled());
    drop(job);
    let next = Peer::new(Mode::Direct);
    let adapter = next.adapter().with_confirmed_cancellation(policy);
    assert!(matches!(
        adapter.execute(&node, ctx.clone()).await,
        Err(NodeError::Failed(_))
    ));
    assert_eq!(next.starts.load(Ordering::SeqCst), 0);
    let result = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let result = adapter
                .execute_with_cancel(&node, ctx.clone(), &next.token)
                .await;
            if !matches!(result, Err(NodeError::Failed(_))) {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(NodeError::Cancelled)), "{result:?}");
    assert_eq!(peer.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(next.starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn lookup_validates_reply_scope_and_does_not_start_work() {
    let peer = Peer::new(Mode::Direct);
    let ticket = reserve(&peer.server, &request()).await;
    let policy = ActorAttemptPolicy::new(Duration::from_millis(50)).unwrap();
    assert_eq!(policy.lookup(&peer, &ticket).await, Queued);
    assert_eq!(
        policy.lookup(&Peer::new(Mode::Mismatch), &ticket).await,
        Unknown
    );
    assert_eq!(
        policy.lookup(&Peer::new(Mode::Slow), &ticket).await,
        Unknown
    );
    assert_eq!(peer.starts.load(Ordering::SeqCst), 0);
    assert_eq!(peer.cancels.load(Ordering::SeqCst), 0);
    assert!(ActorAttemptPolicy::new(Duration::ZERO).is_err());
    assert!(ActorAttemptPolicy::new(Duration::from_secs(31)).is_err());
    assert!(policy.with_max_inflight(NonZeroUsize::MAX).is_err());
}
