//! Pull windows are local to a transport generation and direction. No
//! transport identity supplied in a serialized message is authoritative.
use super::*;
use parrot_api::types::{ActorResult, BoxedMessage};
use parrot_remote::{BoundActorRef, ConnectionRequest};
use std::sync::{Mutex as SyncMutex, Weak};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

type Token = [u8; 16];

fn fresh() -> Token {
    *parrot_api::message::MessageId::new_v4().as_bytes()
}

fn invalid() -> ActorError {
    ActorError::MessageHandlingError("invalid stream grant or authorization".into())
}

/// Maximum concurrent pulls, total encoded Core value bytes and per-value
/// bytes for one negotiated connection direction. Does not replace transport
/// frame limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ActorStreamGrant {
    /// Number of data pulls that may be in flight.
    pub frames: u32,
    /// Total encoded value bytes that may be reserved at once.
    pub bytes: u32,
    /// Maximum encoded value bytes reserved by one pull.
    pub frame_bytes: u32,
}

impl ActorStreamGrant {
    fn valid(self) -> bool {
        self.frames > 0
            && self.frame_bytes > 0
            && self.frame_bytes <= self.bytes
            && (self.frames as usize) <= Semaphore::MAX_PERMITS
            && (self.bytes as usize) <= Semaphore::MAX_PERMITS
    }

    fn intersect(self, other: Self) -> Self {
        Self {
            frames: self.frames.min(other.frames),
            bytes: self.bytes.min(other.bytes),
            frame_bytes: self.frame_bytes.min(other.frame_bytes),
        }
    }
}

struct Pool {
    limits: ActorStreamGrant,
    frames: Semaphore,
    bytes: Semaphore,
}

type Permit<'a> = (SemaphorePermit<'a>, SemaphorePermit<'a>);

impl Pool {
    async fn reserve(&self, bytes: u32) -> ActorResult<Permit<'_>> {
        if bytes == 0 || bytes > self.limits.frame_bytes {
            return Err(invalid());
        }
        let frame = self.frames.acquire().await.map_err(|_| invalid())?;
        let bytes = self
            .bytes
            .acquire_many(bytes)
            .await
            .map_err(|_| invalid())?;
        Ok((frame, bytes))
    }
}

#[derive(Clone, Copy, Ord, PartialOrd, Eq, PartialEq)]
enum Direction {
    Produce,
    Receive,
    Peer(Token),
}

type Pools = BTreeMap<(Token, Direction), Weak<Pool>>;

/// Clone one window across all endpoints or clients sharing the same
/// connection budget. Each physical link and direction gets its own pool.
/// Local and per-connection flow-control policy for remote incremental streams.
#[derive(Clone)]
pub struct ActorStreamWindow {
    limits: ActorStreamGrant,
    pools: Arc<SyncMutex<Pools>>,
}

impl ActorStreamWindow {
    /// Create a bounded window. All values are non-zero and the frame limit
    /// cannot exceed the aggregate byte limit.
    pub fn new(frames: u32, bytes: u32, frame_bytes: u32) -> ActorResult<Self> {
        let limits = ActorStreamGrant {
            frames,
            bytes,
            frame_bytes,
        };
        if !limits.valid() {
            return Err(ActorError::InternalError("invalid stream window".into()));
        }
        Ok(Self {
            limits,
            pools: Default::default(),
        })
    }

    /// Return the local offer used during the next connection negotiation.
    pub fn limits(&self) -> ActorStreamGrant {
        self.limits
    }

    fn pool(
        &self,
        generation: Token,
        direction: Direction,
        limits: ActorStreamGrant,
    ) -> ActorResult<Arc<Pool>> {
        let mut pools = self.pools.lock().map_err(|_| invalid())?;
        if let Some(pool) = pools.get(&(generation, direction)).and_then(Weak::upgrade) {
            return if pool.limits == limits {
                Ok(pool)
            } else {
                Err(invalid())
            };
        }
        pools.retain(|_, pool| pool.strong_count() != 0);
        let pool = Arc::new(Pool {
            limits,
            frames: Semaphore::new(limits.frames as usize),
            bytes: Semaphore::new(limits.bytes as usize),
        });
        pools.insert((generation, direction), Arc::downgrade(&pool));
        Ok(pool)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Ticket {
    id: ActorStreamId,
    endpoint: Token,
    expires_ms: u64,
    grant: ActorStreamGrant,
}

#[derive(Clone, Debug, Serialize, Deserialize, parrot_api_derive::RemoteMessage)]
#[remote(key = "bin:parrot_orchestration::StreamPull#v1")]
enum Pull {
    Probe {
        challenge: ActorStreamId,
        expires_ms: u64,
        offer: ActorStreamGrant,
    },
    Command(Ticket, ActorStreamCommand),
}

impl parrot_api::Message for Pull {
    type Result = Answer;
}

#[derive(Clone, Debug, Serialize, Deserialize, parrot_api_derive::RemoteMessage)]
#[remote(key = "bin:parrot_orchestration::StreamAnswer#v1")]
enum Answer {
    Grant { challenge: Token, ticket: Ticket },
    Frame(ActorStreamFrame),
    Busy,
}

impl parrot_api::Message for Answer {
    type Result = ();
}

struct Pending {
    scope: SessionScope,
    ticket: Ticket,
    started: Instant,
    lifetime: Duration,
    _release: oneshot::Sender<()>,
}

type Reservations = Arc<Mutex<BTreeMap<Token, Pending>>>;

/// Share one endpoint between concurrent handlers of a service. Recreate
/// on restart. The server capacity also bounds unopened reservations.
/// Authenticated endpoint that negotiates grants before opening producers.
#[derive(Clone)]
pub struct ActorStreamEndpoint {
    server: ActorStreamServer,
    window: ActorStreamWindow,
    incarnation: Token,
    pending: Reservations,
}

impl ActorStreamEndpoint {
    /// Bind a stream server to a connection-scoped grant table.
    pub fn new(server: ActorStreamServer, window: ActorStreamWindow) -> Self {
        Self {
            server,
            window,
            incarnation: fresh(),
            pending: Default::default(),
        }
    }

    /// Number of issued tickets awaiting Open. Active producers are counted
    /// separately by ActorStreamServer::active.
    pub async fn pending(&self) -> usize {
        self.pending.lock().await.len()
    }

    /// Dispatch only ConnectionRequest messages. Authorize the authenticated
    /// peer, actual service path and invocation on every exchange. Inspect
    /// the full business request on Open, before invoking the producer.
    pub async fn handle<S>(
        &self,
        request: ConnectionRequest,
        authorize: impl FnOnce(&str, &str, &ActorStreamId, Option<&ActorNodeRequest>) -> bool + Send,
        open: impl FnOnce(ActorNodeRequest) -> S + Send + 'static,
    ) -> ActorResult<BoxedMessage>
    where
        S: Stream<Item = ActorStreamItem> + Send + 'static,
    {
        let pull = request
            .message()
            .downcast_ref::<Pull>()
            .ok_or_else(invalid)?;
        let (id, business) = match pull {
            Pull::Probe { challenge, .. } => (challenge, None),
            Pull::Command(ticket, command) => (
                &ticket.id,
                match command {
                    ActorStreamCommand::Open { request, .. } => Some(request.as_ref()),
                    _ => None,
                },
            ),
        };
        if request.is_closed()
            || id.nonce == [0; 16]
            || id.attempt == 0
            || [&id.tenant_id, &id.application_id, &id.operation_id]
                .iter()
                .any(|s| s.trim().is_empty() || s.len() > 2049 || s.chars().any(char::is_control))
            || !authorize(request.peer(), request.path(), id, business)
        {
            return Err(invalid());
        }
        let generation = request.generation();
        let path = request.path().to_owned();
        let closed = request.closed();
        tokio::pin!(closed);
        let finished = request.closed();
        let message = *request
            .into_message()
            .downcast::<Pull>()
            .map_err(|_| invalid())?;
        let scope = |ticket: &Ticket| SessionScope {
            generation,
            endpoint: self.incarnation,
            path,
            frame_bytes: ticket.grant.frame_bytes,
            grant: ticket.grant,
            expires_ms: ticket.expires_ms,
        };
        match message {
            Pull::Probe {
                mut challenge,
                expires_ms,
                offer,
            } => {
                let lifetime = self.server.max_lifetime.min(Duration::from_millis(
                    expires_ms.saturating_sub(now_unix_ms()),
                ));
                if lifetime.is_zero() || !offer.valid() {
                    return Err(invalid());
                }
                let mut pending = self.pending.lock().await;
                if pending.len() >= self.server.capacity.get() {
                    return Ok(Box::new(Answer::Busy));
                }
                let nonce = fresh();
                let echo = std::mem::replace(&mut challenge.nonce, nonce);
                let grant = offer.intersect(self.window.limits);
                let ticket = Ticket {
                    id: challenge,
                    endpoint: self.incarnation,
                    expires_ms,
                    grant,
                };
                let (release, released) = oneshot::channel();
                let started = Instant::now();
                pending.insert(
                    nonce,
                    Pending {
                        scope: scope(&ticket),
                        ticket: ticket.clone(),
                        started,
                        lifetime,
                        _release: release,
                    },
                );
                let owner = Arc::downgrade(&self.pending);
                tokio::spawn(async move {
                    tokio::select! {
                        _ = released => return,
                        _ = finished => {},
                        _ = tokio::time::sleep(lifetime.saturating_sub(started.elapsed())) => {},
                    }
                    if let Some(owner) = owner.upgrade() {
                        owner.lock().await.remove(&nonce);
                    }
                });
                Ok(Box::new(Answer::Grant {
                    challenge: echo,
                    ticket,
                }))
            }
            Pull::Command(ticket, command) => {
                if ticket.endpoint != self.incarnation
                    || ticket.id != ActorStreamId::from_command(&command)
                    || !ticket.grant.valid()
                    || ticket.grant.intersect(self.window.limits) != ticket.grant
                {
                    return Err(invalid());
                }
                let cancel = matches!(command, ActorStreamCommand::Cancel { .. });
                if !cancel && ticket.expires_ms <= now_unix_ms() {
                    return Err(invalid());
                }
                let scope = scope(&ticket);
                let pool = self
                    .window
                    .pool(generation, Direction::Produce, self.window.limits)?;
                let _permit = if cancel {
                    None
                } else {
                    Some(tokio::select! {
                        biased;
                        _ = closed => return Err(invalid()),
                        result = tokio::time::timeout(Duration::from_millis(ticket.expires_ms.saturating_sub(now_unix_ms())),pool.reserve(ticket.grant.frame_bytes)) => result.map_err(|_|invalid())??,
                    })
                };
                if !matches!(command, ActorStreamCommand::Next { .. }) {
                    let mut pending = self.pending.lock().await;
                    if let Some(slot) = pending.get(&ticket.id.nonce) {
                        if slot.scope != scope
                            || slot.ticket != ticket
                            || (!cancel && slot.started.elapsed() >= slot.lifetime)
                        {
                            return Err(invalid());
                        }
                        pending.remove(&ticket.id.nonce);
                    } else if !cancel {
                        return Err(invalid());
                    }
                }
                if let ActorStreamCommand::Open { request, .. } = &command {
                    if request.deadline_unix_ms != Some(ticket.expires_ms)
                        || request.idempotency_key
                            != format!(
                                "{}:{}:{}",
                                ticket.id.tenant_id,
                                ticket.id.application_id,
                                ticket.id.operation_id
                            )
                    {
                        return Err(invalid());
                    }
                }
                let link = SessionLink {
                    scope,
                    closed: Box::pin(finished),
                };
                let frame = self.server.handle_scoped(command, open, Some(link)).await;
                Ok(Box::new(Answer::Frame(frame)))
            }
        }
    }
}

pub(crate) struct Negotiated {
    link: BoundActorRef,
    ticket: Ticket,
    local: Arc<Pool>,
    remote: Arc<Pool>,
    unopened: AtomicBool,
}

impl Negotiated {
    pub(crate) fn nonce(&self) -> Token {
        self.ticket.id.nonce
    }
    pub(super) fn frame_bytes(&self) -> u32 {
        self.ticket.grant.frame_bytes
    }
    pub(super) async fn reserve(&self) -> ActorResult<(Permit<'_>, Permit<'_>)> {
        let bytes = self.frame_bytes();
        Ok((
            self.local.reserve(bytes).await?,
            self.remote.reserve(bytes).await?,
        ))
    }
    pub(super) async fn closed(&self) {
        self.link.closed().await
    }
    pub(super) async fn pull(
        &self,
        command: ActorStreamCommand,
        left: Duration,
    ) -> ActorResult<BoxedMessage> {
        self.unopened.store(false, Ordering::Release);
        let answer = self
            .link
            .ask(Box::new(Pull::Command(self.ticket.clone(), command)), left)
            .await?;
        match *answer.downcast::<Answer>().map_err(|_| invalid())? {
            Answer::Frame(frame) => Ok(Box::new(frame)),
            _ => Err(invalid()),
        }
    }
    pub(super) async fn cancel(&self) {
        self.unopened.store(false, Ordering::Release);
        cancel_ticket(&self.link, self.ticket.clone()).await;
    }
}

async fn cancel_ticket(link: &BoundActorRef, ticket: Ticket) {
    let command = ActorStreamCommand::Cancel {
        id: ticket.id.clone(),
    };
    let _ = link
        .ask(
            Box::new(Pull::Command(ticket, command)),
            Duration::from_millis(50),
        )
        .await;
}

impl Drop for Negotiated {
    fn drop(&mut self) {
        if self.unopened.load(Ordering::Acquire) {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let link = self.link.clone();
                let ticket = self.ticket.clone();
                runtime.spawn(async move { cancel_ticket(&link, ticket).await });
            }
        }
    }
}

impl ActorNodeAdapter {
    /// Require direct, authenticated stream_pull.v1 with per-hop deadlines.
    /// Clone the window to share the receive budget across adapters.
    pub fn with_stream_window(mut self, window: ActorStreamWindow) -> Self {
        self.receive_window = Some(window);
        self.require_stream_hop_budget()
    }

    pub(crate) async fn negotiate_stream(
        &self,
        window: &ActorStreamWindow,
        ctx: &NodeContext,
        operation_id: &str,
        limit: CallDeadline,
    ) -> Result<Arc<Negotiated>, NodeError> {
        let unsupported =
            || NodeError::NonRetryable("authenticated stream_pull.v1 unavailable".into());
        let link = self
            .actor
            .as_any()
            .downcast_ref::<parrot_remote::RemoteActorRef>()
            .ok_or_else(unsupported)?
            .bind_connection()
            .map_err(|_| unsupported())?;
        let mut challenge = ActorStreamId {
            tenant_id: ctx.tenant_id.clone(),
            application_id: ctx.application_id.clone(),
            operation_id: operation_id.to_owned(),
            attempt: ctx.attempt,
            nonce: fresh(),
        };
        let expires_ms = limit.unix_ms.ok_or_else(unsupported)?;
        let mut offer = window.limits;
        if let Some(limits) = self.stream_value_limits {
            offer.frame_bytes = offer
                .frame_bytes
                .min(u32::try_from(limits.max_encoded_bytes).unwrap_or(u32::MAX));
        }
        if !offer.valid() {
            return Err(unsupported());
        }
        let probe = Pull::Probe {
            challenge: challenge.clone(),
            expires_ms,
            offer,
        };
        let answer = link
            .ask(Box::new(probe), limit.remaining().unwrap_or_default())
            .await
            .map_err(|_| unsupported())?;
        let ticket = match *answer.downcast::<Answer>().map_err(|_| unsupported())? {
            Answer::Grant {
                challenge: echo,
                ticket,
            } if echo == challenge.nonce => ticket,
            Answer::Busy => {
                return Err(NodeError::Failed(
                    "actor stream negotiations at capacity".into(),
                ))
            }
            _ => return Err(unsupported()),
        };
        challenge.nonce = ticket.id.nonce;
        if ticket.id != challenge
            || ticket.id.nonce == [0; 16]
            || ticket.endpoint == [0; 16]
            || ticket.expires_ms != expires_ms
            || !ticket.grant.valid()
            || ticket.grant.intersect(offer) != ticket.grant
            || link.is_closed()
        {
            return Err(unsupported());
        }
        let generation = link.generation();
        let local = window
            .pool(generation, Direction::Receive, window.limits)
            .map_err(|_| unsupported())?;
        let remote = window
            .pool(
                generation,
                Direction::Peer(ticket.endpoint),
                ActorStreamGrant {
                    frame_bytes: ticket.grant.bytes,
                    ..ticket.grant
                },
            )
            .map_err(|_| unsupported())?;
        Ok(Arc::new(Negotiated {
            link,
            ticket,
            local,
            remote,
            unopened: AtomicBool::new(true),
        }))
    }
}
