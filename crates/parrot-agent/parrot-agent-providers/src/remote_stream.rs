//! Incremental provider transport over ordinary Parrot asks. A poll never waits
//! for the model, so cancellation can be handled by the same actor mailbox.
use super::*;
use parrot_agent_core::AgentValue;
use parrot_api::{message::MessageId, types::BoxedActorRef};
use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;
use tokio::sync::mpsc;

#[cfg(feature = "postgres")]
pub(super) mod durable;

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Debug)]
struct Id {
    tenant: String,
    provider: String,
    request: String,
    nonce: [u8; 16],
}

#[derive(Clone, Serialize, Deserialize, Debug)]
enum Action {
    Open { request: Vec<u8>, lifetime_ms: u64 },
    Next,
    Close,
}

/// Route to ProviderStreamServer::handle with the authenticated tenant.
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_agent::ProviderStreamCommand#v1")
)]
pub struct ProviderStreamCommand {
    id: Id,
    sequence: u64,
    action: Action,
}

impl parrot_api::Message for ProviderStreamCommand {
    type Result = ProviderStreamReply;
}

#[derive(Clone, Serialize, Deserialize)]
enum Body {
    Ready,
    Pending,
    Event(Vec<u8>),
    Busy,
    Unknown,
}

/// Opaque, versioned response to a single pull. Transport codecs carry
/// byte arrays because AgentValue uses tagged serialization.
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_agent::ProviderStreamReply#v1")
)]
pub struct ProviderStreamReply {
    id: Id,
    sequence: u64,
    body: Body,
}
impl parrot_api::Message for ProviderStreamReply {
    type Result = ();
}

impl ProviderStreamReply {
    /// For delivery telemetry. Pending polls do not count toward progress.
    pub fn event_sequence(&self) -> Option<u64> {
        matches!(self.body, Body::Event(_)).then_some(self.sequence)
    }
}

fn tenant(request: &ModelRequest) -> Option<&str> {
    match request.metadata.get("parrot.tenant_id") {
        Some(AgentValue::Text(s)) if valid_id(s) => Some(s),
        _ => None,
    }
}
fn valid_id(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 512 && !s.chars().any(char::is_control)
}

struct Session {
    producer: tokio::task::AbortHandle,
    output: mpsc::Receiver<Body>,
    previous: Option<(u64, Body)>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.producer.abort();
    }
}

impl Session {
    fn pull(&mut self, seq: u64) -> Body {
        match &self.previous {
            Some((last, event)) if seq == *last => return event.clone(),
            Some((last, _)) if last.checked_add(1) != Some(seq) => return Body::Unknown,
            None if seq != 0 => return Body::Unknown,
            _ => {}
        }
        match self.output.try_recv() {
            Ok(frame) => {
                self.previous = Some((seq, frame.clone()));
                frame
            }
            Err(mpsc::error::TryRecvError::Empty) => Body::Pending,
            Err(mpsc::error::TryRecvError::Disconnected) => Body::Unknown,
        }
    }
}

/// Shared by all handlers for a provider. A session retains only the last
/// reply for retries. A lost session cannot start another inference on Next.
#[derive(Clone)]
pub struct ProviderStreamServer {
    provider: SharedProvider,
    sessions: Arc<Mutex<HashMap<Id, Session>>>,
    capacity: NonZeroUsize,
    max_lifetime: Duration,
}
impl ProviderStreamServer {
    pub fn new(provider: SharedProvider, capacity: NonZeroUsize, max_lifetime: Duration) -> Self {
        Self {
            provider,
            capacity,
            max_lifetime,
            sessions: Default::default(),
        }
    }

    pub fn active(&self) -> usize {
        self.sessions.lock().unwrap().len()
    }

    /// Authenticate and authorize access to this actor on every command. The
    /// callback checks model, tool and media permissions before starting work.
    pub fn handle(
        &self,
        authenticated_tenant: &str,
        command: ProviderStreamCommand,
        authorize: impl FnOnce(&ModelRequest) -> bool,
    ) -> ProviderStreamReply {
        let ProviderStreamCommand {
            id,
            sequence,
            action,
        } = command;
        let body = if id.tenant != authenticated_tenant
            || id.provider != self.provider.id()
            || !valid_id(&id.tenant)
            || !valid_id(&id.provider)
            || !valid_id(&id.request)
        {
            Body::Unknown
        } else {
            match action {
                Action::Open {
                    request,
                    lifetime_ms,
                } if sequence == 0 && lifetime_ms > 0 && request.len() <= gateway::MAX_BYTES => {
                    self.open(
                        &id,
                        &request,
                        Duration::from_millis(lifetime_ms).min(self.max_lifetime),
                        authorize,
                    )
                }
                Action::Next => self
                    .sessions
                    .lock()
                    .unwrap()
                    .get_mut(&id)
                    .map_or(Body::Unknown, |s| s.pull(sequence)),
                Action::Close => {
                    self.sessions.lock().unwrap().remove(&id);
                    Body::Ready
                }
                _ => Body::Unknown,
            }
        };
        ProviderStreamReply { id, sequence, body }
    }

    fn open(
        &self,
        id: &Id,
        raw: &[u8],
        lifetime: Duration,
        authorize: impl FnOnce(&ModelRequest) -> bool,
    ) -> Body {
        let Ok(request) = serde_json::from_slice::<ModelRequest>(raw) else {
            return Body::Unknown;
        };
        let caps = self.provider.capabilities();
        if lifetime.is_zero()
            || tenant(&request) != Some(&id.tenant)
            || request.request_id != id.request
            || !caps.streaming
            || !caps.supports_parts(&request.messages)
            || (!request.tools.is_empty() && !caps.tool_calling)
            || (request.output_schema.is_some() && !caps.structured_output)
            || request
                .messages
                .iter()
                .any(|m| m.validate(Default::default()).is_err())
            || !authorize(&request)
        {
            return Body::Unknown;
        }
        let mut sessions = self.sessions.lock().unwrap();
        if sessions
            .keys()
            .any(|k| k.tenant == id.tenant && k.request == id.request)
        {
            return Body::Unknown;
        }
        if sessions.len() >= self.capacity.get() {
            return Body::Busy;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return Body::Busy;
        };
        let (tx, output) = mpsc::channel(1);
        let provider = self.provider.clone();
        let weak = Arc::downgrade(&self.sessions);
        let key = id.clone();
        let producer = runtime
            .spawn(async move {
                let deadline = tokio::time::sleep(lifetime);
                tokio::pin!(deadline);
                tokio::select! {
                    biased;
                    _=&mut deadline=>{}
                    _=produce(provider,request,tx)=>{deadline.await;}
                }
                if let Some(table) = weak.upgrade() {
                    table.lock().unwrap().remove(&key);
                }
            })
            .abort_handle();
        sessions.insert(
            id.clone(),
            Session {
                producer,
                output,
                previous: None,
            },
        );
        Body::Ready
    }
}

// Drive the SPI in this task, including adapters that return immediately
// after queueing their terminal frame. Hold Completed until a clean exit.
async fn produce(provider: SharedProvider, request: ModelRequest, output: mpsc::Sender<Body>) {
    let request_id = request.request_id.clone();
    let (tx, mut rx) = mpsc::channel(1);
    let mut delivery = provider.stream_into(request, tx);
    let mut status = None;
    let mut terminal = None;
    let mut remaining = gateway::MAX_BYTES;
    let mut used = Usage::default();
    loop {
        let event = tokio::select! {
            result=&mut delivery,if status.is_none()=>{
                status=Some(result);
                rx.close();
                continue;
            }
            event=rx.recv()=>match event{Some(e)=>e,None=>break}
        };
        if terminal.is_some()
            || gateway::validate_event(&event, provider.id(), &request_id, &mut used).is_err()
        {
            return;
        }
        let Ok(bytes) = serde_json::to_vec(&event) else {
            return;
        };
        let Some(left) = remaining.checked_sub(bytes.len()) else {
            return;
        };
        remaining = left;
        if matches!(event, ProviderEvent::Completed(_)) {
            terminal = Some(bytes);
        } else if output.send(Body::Event(bytes)).await.is_err() {
            return;
        }
    }
    let result = match status {
        Some(s) => s,
        None => delivery.await,
    };
    if let (Ok(()), Some(bytes)) = (result, terminal) {
        let _ = output.send(Body::Event(bytes)).await;
    }
}

struct Close {
    id: Id,
    actor: BoxedActorRef,
}
impl Drop for Close {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let cmd = ProviderStreamCommand {
                id: self.id.clone(),
                sequence: 0,
                action: Action::Close,
            };
            let actor = self.actor.clone_boxed();
            runtime.spawn(async move {
                let _ = timeout(Duration::from_millis(250), actor.deliver(Box::new(cmd))).await;
            });
        }
    }
}

impl RemoteProvider {
    async fn exchange(&self, id: &Id, sequence: u64, action: Action) -> Option<Body> {
        let cmd = ProviderStreamCommand {
            id: id.clone(),
            sequence,
            action,
        };
        let reply = self
            .actor
            .send_with_timeout(Box::new(cmd), Some(self.timeout))
            .await
            .ok()?;
        let Ok(reply) = reply.downcast::<ProviderStreamReply>() else {
            return Some(Body::Unknown);
        };
        if reply.id != *id || reply.sequence != sequence {
            return Some(Body::Unknown);
        }
        Some(reply.body)
    }
}

pub(super) async fn receive(
    provider: &RemoteProvider,
    request: ModelRequest,
    tx: mpsc::Sender<ProviderEvent>,
) -> Result<(), ProviderError> {
    let caps = &provider.capabilities;
    if !caps.streaming
        || !caps.supports_parts(&request.messages)
        || (!request.tools.is_empty() && !caps.tool_calling)
        || (request.output_schema.is_some() && !caps.structured_output)
    {
        return Err(ProviderError::UnsupportedCapability("actor stream".into()));
    }
    let invalid = || {
        ProviderError::InvalidRequest(
            "invalid actor stream request or missing parrot.tenant_id".into(),
        )
    };
    if !valid_id(&provider.id)
        || !valid_id(&request.request_id)
        || request.temperature.is_some_and(|t| !t.is_finite())
        || request
            .messages
            .iter()
            .any(|m| m.validate(Default::default()).is_err())
    {
        return Err(invalid());
    }
    let id = Id {
        tenant: tenant(&request).ok_or_else(invalid)?.into(),
        provider: provider.id.clone(),
        request: request.request_id.clone(),
        nonce: *MessageId::new_v4().as_bytes(),
    };
    let bytes = serde_json::to_vec(&request).map_err(|_| invalid())?;
    if bytes.len() > gateway::MAX_BYTES {
        return Err(invalid());
    }
    let lifetime_ms = u64::try_from(provider.timeout.as_millis()).map_err(|_| invalid())?;
    if lifetime_ms == 0 {
        return Err(ProviderError::NotDispatched("zero timeout".into()));
    }
    let unknown = || ProviderError::OutcomeUnknown {
        provider_id: id.provider.clone(),
        request_id: id.request.clone(),
    };
    let stream = async {
        let _close = Close {
            id: id.clone(),
            actor: provider.actor.clone_boxed(),
        };
        match provider
            .exchange(
                &id,
                0,
                Action::Open {
                    request: bytes,
                    lifetime_ms,
                },
            )
            .await
        {
            Some(Body::Ready) => {}
            Some(Body::Busy) => {
                return Err(ProviderError::NotDispatched("actor stream capacity".into()))
            }
            _ => return Err(unknown()),
        }
        let mut sequence = 0;
        let mut used = Usage::default();
        let mut remaining = gateway::MAX_BYTES;
        loop {
            let permit = tx.reserve().await.map_err(|_| unknown())?;
            let mut retried = false;
            let bytes = loop {
                match provider.exchange(&id, sequence, Action::Next).await {
                    Some(Body::Pending) => sleep(Duration::from_millis(5)).await,
                    Some(Body::Event(bytes)) => break bytes,
                    None if !retried => {
                        retried = true;
                    }
                    _ => return Err(unknown()),
                }
            };
            remaining = remaining.checked_sub(bytes.len()).ok_or_else(unknown)?;
            let event: ProviderEvent = serde_json::from_slice(&bytes).map_err(|_| unknown())?;
            gateway::validate_event(&event, &id.provider, &id.request, &mut used)
                .map_err(|_| unknown())?;
            let done = matches!(event, ProviderEvent::Completed(_));
            permit.send(event);
            if done {
                return Ok(());
            }
            sequence += 1;
        }
    };
    if tx.is_closed() {
        return Err(ProviderError::Cancelled);
    }
    tokio::select! {
        biased;
        _=tx.closed()=>Err(unknown()),
        result=timeout(provider.timeout,stream)=>result.unwrap_or_else(|_|Err(unknown())),
    }
}
