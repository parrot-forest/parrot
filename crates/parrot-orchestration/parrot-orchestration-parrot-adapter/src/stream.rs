//! Demand-driven streaming over regular Parrot actor messages.
//!
//! One pull grants one frame. The actor owns business idempotency and authorization.
//! This in-memory session table never reopens a producer on a missing continuation.
use super::*;
use futures::{Stream, StreamExt};
use parrot_orchestration_core::ValueLimits;
use std::num::NonZeroUsize;
use tokio::sync::{mpsc, oneshot, Mutex};

#[cfg(feature = "remote")]
pub(super) mod credit;
pub(super) mod journal;

#[derive(Clone, Eq, PartialEq)]
struct SessionScope {
    generation: [u8; 16],
    endpoint: [u8; 16],
    path: String,
    frame_bytes: u32,
    #[cfg(feature = "remote")]
    grant: ActorStreamGrant,
    #[cfg(feature = "remote")]
    expires_ms: u64,
}

struct SessionLink {
    scope: SessionScope,
    closed: parrot_api::types::BoxedFuture<'static, ()>,
}

/// The invocation nonce fences late frames and cancellations from another attempt.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ActorStreamId {
    pub tenant_id: String,
    pub application_id: String,
    pub operation_id: String,
    pub attempt: u32,
    pub nonce: [u8; 16],
}

impl ActorStreamId {
    /// Capture the invocation before passing the command to the stream server.
    /// Business handlers use this identity to persist a stream receipt.
    pub fn from_command(command: &ActorStreamCommand) -> Self {
        match command {
            ActorStreamCommand::Open { nonce, request } => Self::new(request, *nonce),
            ActorStreamCommand::Next { id, .. } | ActorStreamCommand::Cancel { id } => id.clone(),
        }
    }

    fn new(request: &ActorNodeRequest, nonce: [u8; 16]) -> Self {
        Self {
            tenant_id: request.tenant_id.clone(),
            application_id: request.application_id.clone(),
            operation_id: request.operation_id.clone(),
            attempt: request.attempt,
            nonce,
        }
    }
}

/// The target actor routes Open and Next via ask. Cancel is a one-way message.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_orchestration::ActorStreamCommand#v1")
)]
pub enum ActorStreamCommand {
    Open {
        nonce: [u8; 16],
        request: Box<ActorNodeRequest>,
    },
    Next {
        id: ActorStreamId,
        sequence: u64,
    },
    Cancel {
        id: ActorStreamId,
    },
}

impl parrot_api::Message for ActorStreamCommand {
    type Result = ActorStreamFrame;
}

#[derive(Clone, Debug, PartialEq)]
pub enum ActorStreamItem {
    Chunk(OrchestrationValue),
    /// The producer must explicitly identify its summary. Bare EOF is uncertain.
    Complete(OrchestrationValue),
    Unknown(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum FrameBody {
    Chunk(RemoteValue),
    Complete(RemoteValue),
    Unknown(String),
    Busy,
}

/// Only the answer to a matching pull may be forwarded to the sink.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_orchestration::ActorStreamFrame#v1")
)]
pub struct ActorStreamFrame {
    id: ActorStreamId,
    sequence: u64,
    body: FrameBody,
}

impl parrot_api::Message for ActorStreamFrame {
    type Result = ();
}

struct Demand {
    sequence: u64,
    reply: oneshot::Sender<FrameBody>,
}

struct Session {
    scope: Option<SessionScope>,
    pulls: mpsc::Sender<Demand>,
    credit: Arc<tokio::sync::Semaphore>,
    cancel: CancellationHandle,
}

type Sessions = BTreeMap<ActorStreamId, Session>;

/// Share one table across the target's actor handlers. Capacity limits the
/// combined number of open sessions. Each session admits one outstanding
/// pull, including the time spent generating and committing its frame.
#[derive(Clone)]
pub struct ActorStreamServer {
    value_limits: Option<ValueLimits>,
    sessions: Arc<Mutex<Sessions>>,
    capacity: NonZeroUsize,
    max_lifetime: Duration,
    journal: Option<ActorStreamJournal>,
}

impl ActorStreamServer {
    pub fn new(capacity: NonZeroUsize, max_lifetime: Duration) -> Self {
        Self {
            value_limits: None,
            sessions: Arc::new(Mutex::new(BTreeMap::new())),
            capacity,
            max_lifetime,
            journal: None,
        }
    }

    /// Validate chunks and summaries before journaling or publishing.
    /// The limit measures tagged Core values, independent of Wire framing.
    pub fn with_value_limits(mut self, limits: ValueLimits) -> Self {
        self.value_limits = Some(limits);
        self
    }

    /// Reserve the invocation before opening the producer and persist every
    /// frame before handing it to the transport.
    pub fn with_journal(mut self, journal: ActorStreamJournal) -> Self {
        self.journal = Some(journal);
        self
    }

    pub async fn active(&self) -> usize {
        self.sessions.lock().await.len()
    }

    /// The host must authorize each command before dispatch. The factory runs
    /// only for an admitted Open and must return a lazy, cancellation-safe stream.
    pub async fn handle<S>(
        &self,
        command: ActorStreamCommand,
        open: impl FnOnce(ActorNodeRequest) -> S + Send + 'static,
    ) -> ActorStreamFrame
    where
        S: Stream<Item = ActorStreamItem> + Send + 'static,
    {
        self.handle_scoped(command, open, None).await
    }

    async fn handle_scoped<S>(
        &self,
        command: ActorStreamCommand,
        open: impl FnOnce(ActorNodeRequest) -> S + Send + 'static,
        link: Option<SessionLink>,
    ) -> ActorStreamFrame
    where
        S: Stream<Item = ActorStreamItem> + Send + 'static,
    {
        let scope = link.as_ref().map(|link| link.scope.clone());
        let (id, sequence, request) = match command {
            ActorStreamCommand::Open { nonce, request } => {
                let limit = CallDeadline::for_request(&request, self.max_lifetime);
                (
                    ActorStreamId::new(&request, nonce),
                    0,
                    Some((request, limit)),
                )
            }
            ActorStreamCommand::Next { id, sequence } => (id, sequence, None),
            ActorStreamCommand::Cancel { id } => {
                if let Some(session) = self
                    .sessions
                    .lock()
                    .await
                    .get(&id)
                    .filter(|s| s.scope == scope)
                {
                    session.cancel.cancel();
                }
                return ActorStreamFrame {
                    id,
                    sequence: 0,
                    body: FrameBody::Unknown("stream cancelled".into()),
                };
            }
        };
        let frame = |body| ActorStreamFrame {
            id: id.clone(),
            sequence,
            body,
        };
        let (reply, receipt) = oneshot::channel();
        let _credit;
        {
            let mut sessions = self.sessions.lock().await;
            if let Some((mut request, limit)) = request {
                let expires = limit.unix_ms.unwrap_or_default();
                if limit.expired()
                    || request.operation_id != format!("{}:{}", request.run_id, request.step_id)
                    || id.tenant_id.is_empty()
                    || id.application_id.is_empty()
                    || sessions.contains_key(&id)
                {
                    return frame(FrameBody::Unknown(
                        "expired, invalid or duplicate stream open".into(),
                    ));
                }
                if sessions.len() >= self.capacity.get() {
                    return frame(FrameBody::Busy);
                }
                let (pulls, mut inbox) = mpsc::channel::<Demand>(1);
                let cancel = CancellationHandle::new();
                sessions.insert(
                    id.clone(),
                    Session {
                        scope: scope.clone(),
                        pulls,
                        credit: Arc::new(tokio::sync::Semaphore::new(1)),
                        cancel: cancel.clone(),
                    },
                );
                let owner = Arc::downgrade(&self.sessions);
                let key = id.clone();
                let journal = self.journal.clone();
                let value_limits = match scope.as_ref() {
                    Some(scope) => {
                        let mut limits = self.value_limits.unwrap_or_default();
                        limits.max_encoded_bytes =
                            limits.max_encoded_bytes.min(scope.frame_bytes as usize);
                        Some(limits)
                    }
                    None => self.value_limits,
                };
                request.deadline_unix_ms = Some(expires);
                tokio::spawn(async move {
                    let stopped = || cancel.is_cancelled() || limit.expired();
                    let run = async {
                        let Some(mut first) = inbox.recv().await else {
                            return;
                        };
                        if let Some(storage) = &journal {
                            let reservation = tokio::select! {
                                biased;
                                _ = first.reply.closed() => return,
                                result = storage.begin(&key, expires) => result,
                            };
                            if reservation.is_err() {
                                let _ = first.reply.send(FrameBody::Unknown(
                                    "stream reservation unconfirmed".into(),
                                ));
                                return;
                            }
                        }
                        // A committed reservation can have a delayed acknowledgement.
                        if first.reply.is_closed() || stopped() {
                            return;
                        }
                        let mut producer = Box::pin(open(*request));
                        let mut expected = 0u64;
                        let mut pulls = futures::stream::iter([first])
                            .chain(futures::stream::poll_fn(|cx| inbox.poll_recv(cx)));
                        while let Some(mut demand) = pulls.next().await {
                            if stopped() {
                                break;
                            }
                            if demand.sequence != expected {
                                let _ = demand
                                    .reply
                                    .send(FrameBody::Unknown("out-of-order pull".into()));
                                continue;
                            }
                            let item = tokio::select! {
                                biased;
                                _ = demand.reply.closed() => break,
                                item = producer.next() => item,
                            };
                            if stopped() {
                                break;
                            }
                            if let Some(
                                item @ (ActorStreamItem::Chunk(value)
                                | ActorStreamItem::Complete(value)),
                            ) = &item
                            {
                                if value_limits
                                    .is_some_and(|limits| value.validate(limits).is_err())
                                {
                                    let _ = demand.reply.send(FrameBody::Unknown(
                                        "stream value exceeds policy".into(),
                                    ));
                                    break;
                                }
                                if stopped() || demand.reply.is_closed() {
                                    break;
                                }
                                if let Some(storage) = &journal {
                                    if storage
                                        .append(
                                            &key,
                                            expected,
                                            value.clone(),
                                            matches!(item, ActorStreamItem::Complete(_)),
                                        )
                                        .await
                                        .is_err()
                                    {
                                        let _ = demand.reply.send(FrameBody::Unknown(
                                            "stream frame commit unconfirmed".into(),
                                        ));
                                        break;
                                    }
                                }
                            } else if let Some(ActorStreamItem::Unknown(reason)) = &item {
                                if value_limits
                                    .is_some_and(|limits| reason.len() > limits.max_encoded_bytes)
                                {
                                    let _ = demand.reply.send(FrameBody::Unknown(
                                        "stream diagnostic exceeds policy".into(),
                                    ));
                                    break;
                                }
                            }
                            let body = match item {
                                Some(ActorStreamItem::Chunk(value)) => {
                                    FrameBody::Chunk((&value).into())
                                }
                                Some(ActorStreamItem::Complete(value)) => {
                                    FrameBody::Complete((&value).into())
                                }
                                Some(ActorStreamItem::Unknown(reason)) => {
                                    FrameBody::Unknown(reason)
                                }
                                None => {
                                    FrameBody::Unknown("producer ended without a summary".into())
                                }
                            };
                            let terminal = !matches!(body, FrameBody::Chunk(_));
                            if stopped() || demand.reply.send(body).is_err() || terminal {
                                break;
                            }
                            let Some(next) = expected.checked_add(1) else {
                                break;
                            };
                            expected = next;
                        }
                    };
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {},
                        _ = async {
                            match link {
                                Some(link) => link.closed.await,
                                None => std::future::pending().await,
                            }
                        } => {},
                        _ = limit.wait(futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(run))) => {},
                    }
                    if let Some(sessions) = owner.upgrade() {
                        sessions.lock().await.remove(&key);
                    }
                });
            }
            let Some(session) = sessions.get(&id).filter(|s| s.scope == scope) else {
                return frame(FrameBody::Unknown("missing stream session".into()));
            };
            // A queue slot becomes available as soon as the worker receives
            // the request. Hold the separate credit through receipt delivery.
            let Ok(credit) = session.credit.clone().try_acquire_owned() else {
                return frame(FrameBody::Unknown("concurrent stream pull".into()));
            };
            _credit = credit;
            if session.cancel.is_cancelled() {
                return frame(FrameBody::Unknown("stream cancelled".into()));
            }
            if session.pulls.try_send(Demand { sequence, reply }).is_err() {
                return frame(FrameBody::Unknown(
                    "concurrent pull or closed stream".into(),
                ));
            }
        }
        frame(
            receipt
                .await
                .unwrap_or_else(|_| FrameBody::Unknown("stream interrupted".into())),
        )
    }
}

pub(super) type SinkFactory = dyn Fn(&ActorStreamId) -> Arc<dyn StreamSink> + Send + Sync;

/// Bounded per-request receiver. A final chunk carries the summary. A channel
/// ending without it is incomplete. Persist chunks in a custom sink when
/// durable acknowledgement rather than channel admission is required.
pub struct ChannelStreamSink {
    sender: Mutex<Option<mpsc::Sender<StreamChunk>>>,
}

impl ChannelStreamSink {
    pub fn channel(capacity: NonZeroUsize) -> (Arc<Self>, mpsc::Receiver<StreamChunk>) {
        let (sender, receiver) = mpsc::channel(capacity.get());
        (
            Arc::new(Self {
                sender: Mutex::new(Some(sender)),
            }),
            receiver,
        )
    }
}

#[async_trait]
impl StreamSink for ChannelStreamSink {
    async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
        let sender = self
            .sender
            .lock()
            .await
            .clone()
            .ok_or_else(|| StreamSinkError::Rejected("stream closed".into()))?;
        sender
            .send(chunk)
            .await
            .map_err(|_| StreamSinkError::Rejected("stream receiver dropped".into()))
    }
    async fn close(&self) -> Result<(), StreamSinkError> {
        self.sender.lock().await.take();
        Ok(())
    }
    async fn cancel(&self, _: &str) {
        self.sender.lock().await.take();
    }
}

struct Cleanup {
    #[cfg(feature = "remote")]
    negotiated: Option<Arc<credit::Negotiated>>,
    actor: BoxedActorRef,
    sink: Arc<dyn StreamSink>,
    id: ActorStreamId,
}

impl Cleanup {
    async fn cancel(self) {
        let cancel = async {
            #[cfg(feature = "remote")]
            if let Some(binding) = self.negotiated {
                binding.cancel().await;
                return;
            }
            let _ = self
                .actor
                .deliver(Box::new(ActorStreamCommand::Cancel { id: self.id }))
                .await;
        };
        let cleanup =
            futures::future::join(cancel, self.sink.cancel("incremental stream interrupted"));
        let _ = tokio::time::timeout(Duration::from_millis(50), cleanup).await;
    }
}

struct Guard(Option<Cleanup>);

impl Drop for Guard {
    fn drop(&mut self) {
        if let (Some(cleanup), Ok(handle)) = (self.0.take(), tokio::runtime::Handle::try_current())
        {
            handle.spawn(cleanup.cancel());
        }
    }
}

fn stream_output(summary: OrchestrationValue, last: i64) -> OrchestrationValue {
    OrchestrationValue::Map(BTreeMap::from([
        ("summary".into(), summary),
        ("last_sequence".into(), OrchestrationValue::Integer(last)),
    ]))
}

struct CheckedSink {
    inner: Arc<dyn StreamSink>,
    limits: ValueLimits,
}

#[async_trait]
impl StreamSink for CheckedSink {
    async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError> {
        chunk
            .content
            .validate(self.limits)
            .map_err(|error| StreamSinkError::Rejected(error.to_string()))?;
        self.inner.send(chunk).await
    }

    async fn close(&self) -> Result<(), StreamSinkError> {
        self.inner.close().await
    }

    async fn cancel(&self, reason: &str) {
        self.inner.cancel(reason).await;
    }
}

impl ActorNodeAdapter {
    /// Check each incremental data value and final summary, including replay.
    pub fn with_stream_value_limits(mut self, limits: ValueLimits) -> Self {
        self.stream_value_limits = Some(limits);
        self
    }

    fn checked_stream_sink(&self, inner: Arc<dyn StreamSink>) -> Arc<dyn StreamSink> {
        match self.stream_value_limits {
            Some(limits) => Arc::new(CheckedSink { inner, limits }),
            None => inner,
        }
    }

    /// Require negotiated ASK budgets on Open and each Next. The original
    /// deadline includes time blocked by the sink. This option requires an
    /// incremental stream and a RemoteActorRef. No legacy pull is attempted.
    #[cfg(feature = "remote")]
    pub fn require_stream_hop_budget(mut self) -> Self {
        self.stream_hop_budget = true;
        self
    }

    fn pull_stream(
        &self,
        command: ActorStreamCommand,
        left: Duration,
    ) -> parrot_api::types::BoxedFuture<
        '_,
        parrot_api::types::ActorResult<parrot_api::types::BoxedMessage>,
    > {
        #[cfg(feature = "remote")]
        if self.stream_hop_budget {
            let Some(remote) = self
                .actor
                .as_any()
                .downcast_ref::<parrot_remote::RemoteActorRef>()
            else {
                return Box::pin(async {
                    Err(ActorError::InternalError(
                        "remote stream binding changed".into(),
                    ))
                });
            };
            return remote.ask_with_hop_budget(Box::new(command), left);
        }
        self.actor.send_with_timeout(Box::new(command), Some(left))
    }

    /// Select credit-one streaming and a separate sink for each invocation.
    /// The target must support ActorStreamCommand. No aggregate fallback.
    pub fn with_incremental_stream(
        mut self,
        factory: impl Fn(&ActorStreamId) -> Arc<dyn StreamSink> + Send + Sync + 'static,
    ) -> Self {
        self.mode = ActorCallMode::Stream;
        self.tell_journal = None;
        self.durable = None;
        self.stream_sink = None;
        self.incremental = Some(Arc::new(factory));
        self
    }

    pub(super) async fn run_stream(
        &self,
        request: ActorNodeRequest,
        factory: &SinkFactory,
        cancellation: &CancellationHandle,
        nonce: [u8; 16],
        limit: CallDeadline,
        #[cfg(feature = "remote")] negotiated: Option<Arc<credit::Negotiated>>,
    ) -> Result<NodeOutcome, NodeError> {
        let id = ActorStreamId::new(&request, nonce);
        let unknown = |reason: String| {
            Ok(NodeOutcome::Unknown {
                operation_id: id.operation_id.clone(),
                reason,
            })
        };
        if limit.expired() {
            return unknown("stream deadline elapsed before opening sink".into());
        }
        if cancellation.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        let mut sink = self.checked_stream_sink(factory(&id));
        #[cfg(feature = "remote")]
        if let Some(binding) = &negotiated {
            sink = Arc::new(CheckedSink {
                inner: sink,
                limits: ValueLimits {
                    max_encoded_bytes: binding.frame_bytes() as usize,
                    ..Default::default()
                },
            });
        }
        if let Some(subscription) = &self.durable {
            sink = subscription
                .subscribe(&id, sink)
                .map_err(|e| NodeError::NonRetryable(e.to_string()))?;
        }
        let mut guard = Guard(Some(Cleanup {
            #[cfg(feature = "remote")]
            negotiated: negotiated.clone(),
            actor: self.actor.clone_boxed(),
            sink: sink.clone(),
            id: id.clone(),
        }));
        let run = async {
            let mut sequence = 0u64;
            let mut command = ActorStreamCommand::Open {
                nonce,
                request: Box::new(request),
            };
            loop {
                if cancellation.is_cancelled() {
                    return Err(NodeError::Cancelled);
                }
                let left = limit.remaining().unwrap_or_default();
                if left.is_zero() {
                    return unknown("stream deadline elapsed".into());
                }
                #[cfg(feature = "remote")]
                let _permits = match &negotiated {
                    Some(binding) => match binding.reserve().await {
                        Ok(permits) => Some(permits),
                        Err(e) => return unknown(e.to_string()),
                    },
                    None => None,
                };
                let left = limit.remaining().unwrap_or_default();
                if left.is_zero() {
                    return unknown("stream credit deadline elapsed".into());
                }
                let pull = async {
                    #[cfg(feature = "remote")]
                    if let Some(binding) = &negotiated {
                        return binding.pull(command, left).await;
                    }
                    self.pull_stream(command, left).await
                };
                let reply = match pull.await {
                    Ok(reply) => reply,
                    Err(error)
                        if sequence == 0
                            && matches!(
                                classify_actor_error(&error),
                                ActorFailureCode::MailboxFull | ActorFailureCode::MailboxClosed
                            ) =>
                    {
                        return Err(map_actor_error(error))
                    }
                    Err(error) => {
                        return unknown(format!("stream exchange failed at {sequence}: {error}"))
                    }
                };
                let Ok(frame) = reply.downcast::<ActorStreamFrame>() else {
                    return unknown("unexpected stream response".into());
                };
                if frame.id != id || frame.sequence != sequence {
                    return unknown("stream identity or sequence mismatch".into());
                }
                let (content, is_final) = match frame.body {
                    FrameBody::Chunk(value) => (OrchestrationValue::from(value), false),
                    FrameBody::Complete(value) => (OrchestrationValue::from(value), true),
                    FrameBody::Unknown(reason) => return unknown(reason),
                    FrameBody::Busy if sequence == 0 => {
                        return Err(NodeError::Failed("actor stream at capacity".into()))
                    }
                    FrameBody::Busy => return unknown("stream admission lost".into()),
                };
                let summary = is_final.then(|| content.clone());
                let chunk = StreamChunk {
                    request_id: id.operation_id.clone(),
                    sequence,
                    content,
                    is_final,
                };
                if cancellation.is_cancelled() {
                    return Err(NodeError::Cancelled);
                }
                if limit.expired() {
                    return unknown("stream deadline elapsed before delivery".into());
                }
                if let Err(error) = sink.send(chunk).await {
                    return unknown(format!("stream sink failed at {sequence}: {error}"));
                }
                if let Some(summary) = summary {
                    if cancellation.is_cancelled() {
                        return Err(NodeError::Cancelled);
                    }
                    if limit.expired() {
                        return unknown("stream deadline elapsed before close".into());
                    }
                    if let Err(error) = sink.close().await {
                        return unknown(format!("stream close failed: {error}"));
                    }
                    let Ok(last) = i64::try_from(sequence) else {
                        return unknown("stream sequence overflow".into());
                    };
                    let output = stream_output(summary, last);
                    return Ok(NodeOutcome::Completed {
                        output,
                        state_patch: None,
                    });
                }
                let Some(next) = sequence.checked_add(1) else {
                    return unknown("stream sequence overflow".into());
                };
                sequence = next;
                command = ActorStreamCommand::Next {
                    id: id.clone(),
                    sequence,
                };
            }
        };
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(NodeError::Cancelled),
            _ = async {
                #[cfg(feature = "remote")]
                if let Some(binding) = &negotiated {
                    return binding.closed().await;
                }
                std::future::pending::<()>().await
            } => unknown("stream connection closed".into()),
            result = limit.wait(run) => result.unwrap_or_else(|| unknown("stream delivery or backpressure timed out".into())),
        };
        if !matches!(result, Ok(NodeOutcome::Completed { .. })) {
            if let Some(cleanup) = guard.0.take() {
                cleanup.cancel().await;
            }
        } else {
            guard.0.take();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(nonce: u8) -> ActorStreamCommand {
        ActorStreamCommand::Open {
            nonce: [nonce; 16],
            request: Box::new(ActorNodeRequest {
                application_id: "app".into(),
                tenant_id: "tenant".into(),
                flow_version: 1,
                run_id: "run".into(),
                node_id: "node".into(),
                step_id: "step".into(),
                attempt: 1,
                operation_id: "run:step".into(),
                idempotency_key: "tenant:app:run:step".into(),
                trace_id: "trace".into(),
                span_id: "span".into(),
                parent_span_id: None,
                deadline_unix_ms: Some(now_unix_ms() + 5000),
                metadata: Default::default(),
                capabilities: Default::default(),
                budget: Default::default(),
                input: OrchestrationValue::Null,
            }),
        }
    }

    async fn control(server: &ActorStreamServer, command: ActorStreamCommand) -> ActorStreamFrame {
        server
            .handle(command, |_| -> futures::stream::Empty<ActorStreamItem> {
                panic!("a pull must not reopen a producer")
            })
            .await
    }

    async fn drained(server: &ActorStreamServer) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while server.active().await != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("leaked stream");
    }

    #[tokio::test]
    async fn stream_credit_consumer_rejects_oversize_without_forwarding_to_channel() {
        let (inner, mut rx) = ChannelStreamSink::channel(NonZeroUsize::MIN);
        let sink = CheckedSink {
            inner,
            limits: ValueLimits {
                max_encoded_bytes: serde_json::to_vec(&OrchestrationValue::Null).unwrap().len(),
                ..Default::default()
            },
        };
        let mut frame = StreamChunk {
            request_id: "run:step".into(),
            sequence: 0,
            content: OrchestrationValue::Bytes(vec![42; 64]),
            is_final: false,
        };
        assert!(matches!(
            sink.send(frame.clone()).await,
            Err(StreamSinkError::Rejected(_))
        ));
        assert!(rx.try_recv().is_err());
        frame.content = OrchestrationValue::Null;
        frame.is_final = true;
        sink.send(frame).await.unwrap();
        assert!(rx.try_recv().unwrap().is_final);
        sink.close().await.unwrap();
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn stream_credit_covers_active_production_and_does_not_block_cancel() {
        for cancel in [false, true] {
            let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(5));
            let command = open(1);
            let id = ActorStreamId::from_command(&command);
            let (entered, started) = oneshot::channel();
            let (resume, gate) = oneshot::channel();
            let handler = server.clone();
            let first = tokio::spawn(async move {
                handler
                    .handle(command, move |_| {
                        futures::stream::once(async move {
                            entered.send(()).unwrap();
                            gate.await.unwrap();
                            ActorStreamItem::Chunk(OrchestrationValue::Integer(1))
                        })
                        .chain(futures::stream::iter([
                            ActorStreamItem::Complete(OrchestrationValue::Null),
                        ]))
                    })
                    .await
            });
            started.await.unwrap();
            let next = ActorStreamCommand::Next {
                id: id.clone(),
                sequence: 1,
            };
            let refused =
                tokio::time::timeout(Duration::from_millis(100), control(&server, next.clone()))
                    .await
                    .unwrap();
            assert!(
                matches!(refused.body, FrameBody::Unknown(reason) if reason == "concurrent stream pull")
            );
            if cancel {
                control(&server, ActorStreamCommand::Cancel { id }).await;
                assert!(matches!(first.await.unwrap().body, FrameBody::Unknown(_)));
                assert!(resume.send(()).is_err());
            } else {
                resume.send(()).unwrap();
                assert!(matches!(first.await.unwrap().body, FrameBody::Chunk(_)));
                assert!(matches!(
                    control(&server, next).await.body,
                    FrameBody::Complete(_)
                ));
            }
            drained(&server).await;
        }
    }

    #[tokio::test]
    async fn scoped_pulls_reject_skips_duplicates_wrong_tenant_and_stale_cancellation() {
        let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(3));
        let first = server
            .handle(open(1), |_| {
                futures::stream::iter([
                    ActorStreamItem::Chunk(OrchestrationValue::Integer(1)),
                    ActorStreamItem::Complete(OrchestrationValue::Integer(2)),
                ])
            })
            .await;
        assert!(matches!(
            first.body,
            FrameBody::Chunk(RemoteValue::Integer(1))
        ));
        let id = first.id;
        assert!(matches!(
            control(&server, open(1)).await.body,
            FrameBody::Unknown(_)
        ));
        assert!(matches!(
            control(&server, open(2)).await.body,
            FrameBody::Busy
        ));
        let mut foreign = id.clone();
        foreign.tenant_id = "other".into();
        let mut stale = id.clone();
        stale.nonce = [9; 16];
        for wrong in [foreign, stale] {
            control(&server, ActorStreamCommand::Cancel { id: wrong.clone() }).await;
            assert!(matches!(
                control(
                    &server,
                    ActorStreamCommand::Next {
                        id: wrong,
                        sequence: 1
                    }
                )
                .await
                .body,
                FrameBody::Unknown(_)
            ));
        }
        for sequence in [0, 2] {
            assert!(matches!(
                control(
                    &server,
                    ActorStreamCommand::Next {
                        id: id.clone(),
                        sequence
                    }
                )
                .await
                .body,
                FrameBody::Unknown(_)
            ));
        }
        let last = control(
            &server,
            ActorStreamCommand::Next {
                id: id.clone(),
                sequence: 1,
            },
        )
        .await;
        assert_eq!(last.sequence, 1);
        assert!(matches!(
            last.body,
            FrameBody::Complete(RemoteValue::Integer(2))
        ));
        drained(&server).await;
        assert!(matches!(
            control(&server, ActorStreamCommand::Next { id, sequence: 1 })
                .await
                .body,
            FrameBody::Unknown(_)
        ));
    }

    #[tokio::test]
    async fn end_without_summary_and_expired_streams_fail_closed() {
        let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_millis(80));
        let reply = server.handle(open(1), |_| futures::stream::empty()).await;
        assert!(matches!(reply.body, FrameBody::Unknown(_)));
        drained(&server).await;
        let stalled = server.handle(open(2), |_| futures::stream::pending());
        let reply = tokio::time::timeout(Duration::from_secs(1), stalled)
            .await
            .unwrap();
        assert!(matches!(reply.body, FrameBody::Unknown(_)));
        drained(&server).await;
        let first = server
            .handle(open(3), |_| {
                futures::stream::iter([ActorStreamItem::Chunk(OrchestrationValue::Null)])
            })
            .await;
        assert!(matches!(first.body, FrameBody::Chunk(_)));
        drained(&server).await;
    }

    #[tokio::test]
    async fn dropped_local_request_releases_a_blocked_producer() {
        let server = ActorStreamServer::new(NonZeroUsize::MIN, Duration::from_secs(5));
        let handler = server.clone();
        let (tx, rx) = oneshot::channel();
        let operation = tokio::spawn(async move {
            handler
                .handle(open(1), move |_| {
                    tx.send(()).unwrap();
                    futures::stream::pending()
                })
                .await
        });
        rx.await.unwrap();
        operation.abort();
        assert!(operation.await.unwrap_err().is_cancelled());
        drained(&server).await;
    }
}
