use async_trait::async_trait;
#[cfg(feature = "postgres")]
#[path = "remote_stream/postgres.rs"]
mod postgres;
use parrot::thread::{ThreadActorSystem, ThreadContext};
use parrot_agent_core::{AgentValue, ContentPart};
use parrot_agent_provider_api::*;
use parrot_agent_providers::*;
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    address::ActorRef,
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use std::{
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, Notify},
    time::{sleep, timeout},
};

#[derive(Default)]
struct State {
    finish: Notify,
    calls: AtomicUsize,
    sent: AtomicUsize,
    drops: AtomicUsize,
    lose_terminal: AtomicUsize,
}
struct Probe(Arc<State>, ProviderCapabilities);
struct Guard(Arc<State>);
impl Drop for Guard {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, SeqCst);
    }
}
#[async_trait]
impl Provider for Probe {
    fn id(&self) -> &str {
        "model"
    }
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.1
    }
    async fn complete(&self, _: ModelRequest) -> Result<ModelResponse, ProviderError> {
        panic!("unexpected aggregate call")
    }
    async fn stream_into(
        &self,
        r: ModelRequest,
        tx: mpsc::Sender<ProviderEvent>,
    ) -> Result<(), ProviderError> {
        let _guard = Guard(self.0.clone());
        self.0.calls.fetch_add(1, SeqCst);
        let mode = r.request_id.as_str();
        if mode == "silent" {
            std::future::pending::<()>().await;
        }
        for i in 0..if mode == "many" { 500 } else { 1 } {
            tx.send(ProviderEvent::Delta {
                request_id: r.request_id.clone(),
                content: ContentPart::Text {
                    text: i.to_string(),
                },
            })
            .await
            .unwrap();
            self.0.sent.fetch_add(1, SeqCst);
        }
        if mode == "pause" {
            self.0.finish.notified().await;
        }
        let usage = Usage {
            output_tokens: 3,
            estimated_cost_micros: 7,
            ..Default::default()
        };
        tx.send(ProviderEvent::Usage(usage.clone())).await.unwrap();
        let mut response = MockProvider::response(&r, "end", "model");
        if mode != "regress" {
            response.usage = usage;
        }
        if mode == "wrong" {
            response.request_id = "other".into();
        }
        if mode == "empty" {
            return Ok(());
        }
        tx.send(ProviderEvent::Completed(response)).await.unwrap();
        if mode == "extra" {
            tx.send(ProviderEvent::Usage(Usage::default()))
                .await
                .unwrap();
        }
        if mode == "error" {
            return Err(ProviderError::NotDispatched("late".into()));
        }
        Ok(())
    }
}
struct Worker(ProviderStreamServer);
impl Actor for Worker {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let cmd = *msg.downcast::<ProviderStreamCommand>().unwrap();
            let reply = self.0.handle("one", cmd, |req| req.model == "mock");
            Ok(Box::new(reply) as BoxedMessage)
        })
    }
}
fn request(id: &str) -> ModelRequest {
    let mut r = text_request(id, "hi");
    r.metadata
        .insert("parrot.tenant_id".into(), AgentValue::Text("one".into()));
    r
}
struct Rig {
    sys: Arc<ThreadActorSystem>,
    server: ProviderStreamServer,
    state: Arc<State>,
    client: RemoteProvider,
}
async fn rig() -> Rig {
    let sys = ThreadActorSystem::shared(Default::default());
    let state = Arc::new(State::default());
    let capabilities = MockProvider::new("model").capabilities().clone();
    let server = ProviderStreamServer::new(
        Arc::new(Probe(state.clone(), capabilities.clone())),
        NonZeroUsize::MIN,
        Duration::from_secs(12),
    );
    let actor = sys
        .spawn_root_typed_thread(Worker(server.clone()), EmptyConfig)
        .await
        .unwrap()
        .clone_boxed();
    Rig {
        sys,
        server,
        state,
        client: RemoteProvider {
            id: "model".into(),
            actor,
            capabilities,
            timeout: Duration::from_secs(6),
        },
    }
}
async fn released(server: &ProviderStreamServer) {
    timeout(Duration::from_secs(2), async {
        while server.active() != 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

async fn incremental(client: RemoteProvider, state: Arc<State>) {
    let reg = ProviderRegistry::default();
    reg.register(Arc::new(client)).unwrap();
    let router = ProviderRouter::new(reg, RoutePolicy::default());
    let (tx, mut rx) = mpsc::channel(1);
    let (result, _) = tokio::join!(router.stream_into(request("pause"), tx), async {
        assert!(matches!(
            timeout(Duration::from_secs(3), rx.recv()).await.unwrap(),
            Some(ProviderEvent::Delta { .. })
        ));
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        state.finish.notify_one();
        assert!(matches!(rx.recv().await, Some(ProviderEvent::Usage(_))));
        assert!(matches!(rx.recv().await, Some(ProviderEvent::Completed(_))));
        assert!(rx.recv().await.is_none());
    });
    result.unwrap();
    assert_eq!(state.calls.load(SeqCst), 1);
    assert_eq!(router.usage().calls, 1);
    assert_eq!(router.usage().output_tokens, 3);
    assert_eq!(router.usage().cost_micros, 7);
}

#[tokio::test]
async fn thread_first_delta_and_cumulative_billing() {
    let rig = rig().await;
    incremental(rig.client, rig.state).await;
    released(&rig.server).await;
    rig.sys.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn blocked_consumer_bounds_producer_and_close_drops_future() {
    let rig = rig().await;
    let (tx, mut rx) = mpsc::channel(1);
    let (result, _) = tokio::join!(rig.client.stream_into(request("many"), tx), async {
        assert!(rx.recv().await.is_some());
        sleep(Duration::from_millis(75)).await;
        assert!(rig.state.sent.load(SeqCst) <= 6);
        assert!(matches!(
            rig.client.stream(request("another")).await,
            Err(ProviderError::NotDispatched(_))
        ));
        drop(rx);
    });
    assert!(matches!(result, Err(ProviderError::OutcomeUnknown { .. })));
    released(&rig.server).await;
    timeout(Duration::from_secs(2), async {
        while rig.state.drops.load(SeqCst) != 1 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(rig.state.calls.load(SeqCst), 1);
    rig.sys.shutdown_internal().await.unwrap();
}
#[tokio::test]
async fn rejects_bad_or_missing_terminal_and_never_reopens() {
    let rig = rig().await;
    for id in ["empty", "extra", "wrong", "regress", "error"] {
        let (tx, mut rx) = mpsc::channel(8);
        let result = rig.client.stream_into(request(id), tx).await;
        assert_eq!(
            result,
            Err(ProviderError::OutcomeUnknown {
                provider_id: "model".into(),
                request_id: id.into()
            })
        );
        assert!(matches!(rx.recv().await, Some(ProviderEvent::Delta { .. })));
        while let Some(e) = rx.recv().await {
            assert!(!matches!(e, ProviderEvent::Completed(_)));
        }
        released(&rig.server).await;
    }
    assert_eq!(rig.state.calls.load(SeqCst), 5);
    rig.sys.shutdown_internal().await.unwrap();
}
#[tokio::test]
async fn tenant_and_deadline_admission_and_cancel_on_drop() {
    let mut rig = rig().await;
    let mut denied = request("no-access");
    denied.model = "unapproved".into();
    assert!(matches!(
        rig.client.stream(denied).await,
        Err(ProviderError::OutcomeUnknown { .. })
    ));
    let mut other = request("other");
    other
        .metadata
        .insert("parrot.tenant_id".into(), AgentValue::Text("two".into()));
    assert!(matches!(
        rig.client.stream(other).await,
        Err(ProviderError::OutcomeUnknown { .. })
    ));
    assert!(matches!(
        rig.client.stream(text_request("missing", "hi")).await,
        Err(ProviderError::InvalidRequest(_))
    ));
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    assert_eq!(
        rig.client.stream_into(request("silent"), tx).await,
        Err(ProviderError::Cancelled)
    );
    assert_eq!(rig.state.calls.load(SeqCst), 0);
    {
        let (tx, mut rx) = mpsc::channel(1);
        let mut fut = rig.client.stream_into(request("pause"), tx);
        tokio::select! {_=&mut fut=>panic!(),first=rx.recv()=>assert!(first.is_some())}
    }
    released(&rig.server).await;
    rig.client.timeout = Duration::from_millis(100);
    assert!(matches!(
        rig.client.stream(request("silent")).await,
        Err(ProviderError::OutcomeUnknown { .. })
    ));
    released(&rig.server).await;
    assert_eq!(rig.state.calls.load(SeqCst), 2);
    rig.sys.shutdown_internal().await.unwrap();
}

struct Lossy(BoxedActorRef, Arc<State>);
impl std::fmt::Debug for Lossy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Lossy")
    }
}
impl ActorRef for Lossy {
    fn send<'a>(&'a self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        self.send_with_timeout(msg, None)
    }
    fn send_with_timeout<'a>(
        &'a self,
        msg: BoxedMessage,
        limit: Option<Duration>,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let reply = self.0.send_with_timeout(msg, limit).await?;
            let lose = reply
                .downcast_ref::<ProviderStreamReply>()
                .and_then(ProviderStreamReply::event_sequence)
                == Some(2);
            #[cfg(feature = "postgres")]
            let lose = lose || reply.downcast_ref::<DurableStreamReply>().is_some();
            if lose
                && self
                    .1
                    .lose_terminal
                    .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            {
                return Err(parrot_api::errors::ActorError::MessageHandlingError(
                    "lost after successful reply".into(),
                ));
            }
            Ok(reply)
        })
    }
    fn deliver<'a>(&'a self, msg: BoxedMessage) -> BoxedFuture<'a, ActorResult<()>> {
        self.0.deliver(msg)
    }
    fn stop<'a>(&'a self) -> BoxedFuture<'a, ActorResult<()>> {
        self.0.stop()
    }
    fn is_alive<'a>(&'a self) -> BoxedFuture<'a, bool> {
        self.0.is_alive()
    }
    fn path(&self) -> String {
        self.0.path()
    }
    fn clone_boxed(&self) -> BoxedActorRef {
        Box::new(Self(self.0.clone_boxed(), self.1.clone()))
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[tokio::test]
async fn terminal_reply_replay_never_dispatches_a_second_inference() {
    let mut rig = rig().await;
    rig.client.actor = Box::new(Lossy(rig.client.actor, rig.state.clone()));
    rig.state.lose_terminal.store(1, SeqCst);
    let events = rig.client.stream(request("retry")).await.unwrap();
    assert_eq!(rig.state.lose_terminal.load(SeqCst), 0);
    assert_eq!(events.len(), 3);
    assert!(matches!(events.last(), Some(ProviderEvent::Completed(_))));
    released(&rig.server).await;
    rig.state.lose_terminal.store(2, SeqCst);
    assert_eq!(
        rig.client.stream(request("unknown")).await,
        Err(ProviderError::OutcomeUnknown {
            provider_id: "model".into(),
            request_id: "unknown".into()
        })
    );
    assert_eq!(rig.state.lose_terminal.load(SeqCst), 0);
    assert_eq!(rig.state.calls.load(SeqCst), 2);
    released(&rig.server).await;
    rig.sys.shutdown_internal().await.unwrap();
}

#[cfg(feature = "remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_remote_ref_streams_before_terminal() {
    use parrot_remote::{LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig};
    struct Lookup(BoxedActorRef);
    #[async_trait]
    impl LocalLookup for Lookup {
        async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
            (path == "/model").then(|| self.0.clone_boxed())
        }
    }
    let mut rig = rig().await;
    let node = |name: &str| {
        RemoteActorSystem::new(
            RemoteConfig::tcp(name, Some("127.0.0.1:0".parse().unwrap()))
                .with_insecure_development(),
            Arc::new(Lookup(rig.client.actor.clone_boxed())),
        )
        .unwrap()
    };
    let source = node("stream-source");
    let target = node("stream-target");
    source.start().await.unwrap();
    target.start().await.unwrap();
    source
        .connect(&NodeAddr::tcp(
            "stream-target",
            target.local_addr().unwrap(),
        ))
        .await
        .unwrap();
    rig.client.actor = source
        .remote_ref("parrot://stream-target/model")
        .unwrap()
        .clone_boxed();
    incremental(rig.client, rig.state).await;
    released(&rig.server).await;
    source.shutdown().await.unwrap();
    target.shutdown().await.unwrap();
    rig.sys.shutdown_internal().await.unwrap();
}
