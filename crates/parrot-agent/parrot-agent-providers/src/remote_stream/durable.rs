//! Explicit business acknowledgement. Dropping a reader detaches it; only
//! cancel stops the model. Resume never opens a new inference.
use super::*;
use sha2::{Digest, Sha256};
mod server;
pub use server::{
    PostgresProviderStreamServer, ProviderStreamArchive, StreamArchiveError, StreamArchiveReport,
    PROVIDER_STREAM_SCHEMA,
};

#[derive(Clone, Serialize, Deserialize)]
enum Command {
    Attach {
        create: bool,
        request: Vec<u8>,
        lifetime_ms: u64,
    },
    Read,
    Ack([u8; 32]),
    Cancel,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_agent::DurableStreamCommand#v1")
)]
pub struct DurableStreamCommand {
    id: Id,
    sequence: u64,
    action: Command,
}
impl parrot_api::Message for DurableStreamCommand {
    type Result = DurableStreamReply;
}

#[derive(Clone, Serialize, Deserialize)]
enum Response {
    Attached(u64),
    Event(Vec<u8>, [u8; 32]),
    Pending,
    Done,
    Confirmed,
    Busy,
    Unknown,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_agent::DurableStreamReply#v1")
)]
pub struct DurableStreamReply {
    id: Id,
    sequence: u64,
    body: Response,
}
impl parrot_api::Message for DurableStreamReply {
    type Result = ();
}

/// Single-consumer cursor. A new authenticated attachment fences this reader.
pub struct DurableProviderReader {
    actor: BoxedActorRef,
    id: Id,
    timeout: Duration,
    sequence: u64,
    pending: Option<[u8; 32]>,
}

impl RemoteProvider {
    /// Create once. Duplicate admission is ambiguous and never invokes the model.
    pub async fn open_durable_stream(
        &self,
        request: &ModelRequest,
    ) -> Result<DurableProviderReader, ProviderError> {
        self.attach_stream(request, true).await
    }

    /// Reattach to the same provider, tenant, principal and exact original request.
    pub async fn resume_durable_stream(
        &self,
        request: &ModelRequest,
    ) -> Result<DurableProviderReader, ProviderError> {
        self.attach_stream(request, false).await
    }

    async fn attach_stream(
        &self,
        request: &ModelRequest,
        create: bool,
    ) -> Result<DurableProviderReader, ProviderError> {
        let invalid = || ProviderError::InvalidRequest("invalid durable stream request".into());
        let bytes = serde_json::to_vec(request).map_err(|_| invalid())?;
        let lifetime_ms = u64::try_from(self.timeout.as_millis()).map_err(|_| invalid())?;
        if !valid_id(&self.id)
            || !valid_id(&request.request_id)
            || request.temperature.is_some_and(|n| !n.is_finite())
            || bytes.len() > gateway::MAX_BYTES
            || lifetime_ms == 0
        {
            return Err(invalid());
        }
        let mut reader = DurableProviderReader {
            actor: self.actor.clone_boxed(),
            id: Id {
                tenant: tenant(request).ok_or_else(invalid)?.into(),
                provider: self.id.clone(),
                request: request.request_id.clone(),
                nonce: *MessageId::new_v4().as_bytes(),
            },
            timeout: self.timeout,
            sequence: 0,
            pending: None,
        };
        match reader
            .ask(Command::Attach {
                create,
                request: bytes,
                lifetime_ms,
            })
            .await?
        {
            Response::Attached(sequence) => {
                reader.sequence = sequence;
                Ok(reader)
            }
            Response::Busy if create => Err(ProviderError::NotDispatched(
                "durable stream capacity".into(),
            )),
            _ => Err(reader.unknown()),
        }
    }
}

impl DurableProviderReader {
    fn unknown(&self) -> ProviderError {
        ProviderError::OutcomeUnknown {
            provider_id: self.id.provider.clone(),
            request_id: self.id.request.clone(),
        }
    }
    async fn ask(&self, action: Command) -> Result<Response, ProviderError> {
        let cmd = DurableStreamCommand {
            id: self.id.clone(),
            sequence: self.sequence,
            action,
        };
        let reply = timeout(
            self.timeout,
            self.actor
                .send_with_timeout(Box::new(cmd), Some(self.timeout)),
        )
        .await
        .map_err(|_| self.unknown())?
        .map_err(|_| self.unknown())?
        .downcast::<DurableStreamReply>()
        .map_err(|_| self.unknown())?;
        if reply.id != self.id || reply.sequence != self.sequence {
            return Err(self.unknown());
        }
        Ok(reply.body)
    }
    /// Read (or re-read) the first unconfirmed event. None means a terminal
    /// frame was durably acknowledged. Poll timeout keeps the original ID.
    pub async fn next(&mut self) -> Result<Option<(u64, ProviderEvent)>, ProviderError> {
        let limit = self.timeout;
        let read = async {
            loop {
                match self.ask(Command::Read).await? {
                    Response::Pending => sleep(Duration::from_millis(10)).await,
                    Response::Done => return Ok(None),
                    Response::Event(bytes, digest) => {
                        if bytes.len() > gateway::MAX_BYTES
                            || self.pending.is_some_and(|old| old != digest)
                            || frame_digest(&self.id, self.sequence, &bytes) != digest
                        {
                            return Err(self.unknown());
                        }
                        let event = serde_json::from_slice(&bytes).map_err(|_| self.unknown())?;
                        gateway::validate_event(
                            &event,
                            &self.id.provider,
                            &self.id.request,
                            &mut Usage::default(),
                        )
                        .map_err(|_| self.unknown())?;
                        self.pending = Some(digest);
                        return Ok(Some((self.sequence, event)));
                    }
                    _ => return Err(self.unknown()),
                }
            }
        };
        timeout(limit, read)
            .await
            .unwrap_or_else(|_| Err(self.unknown()))
    }
    /// Call after application commit. Retry the same acknowledgement if
    /// delivery of the reply is ambiguous.
    pub async fn ack(&mut self, sequence: u64) -> Result<(), ProviderError> {
        let digest = self
            .pending
            .filter(|_| sequence == self.sequence)
            .ok_or_else(|| {
                ProviderError::InvalidRequest("ack requires the current frame".into())
            })?;
        if !matches!(self.ask(Command::Ack(digest)).await?, Response::Confirmed) {
            return Err(self.unknown());
        }
        self.pending = None;
        self.sequence = self.sequence.checked_add(1).ok_or_else(|| self.unknown())?;
        Ok(())
    }
    /// Stop further delivery. This does not prove that billing was cancelled.
    pub async fn cancel(&self) -> Result<(), ProviderError> {
        if matches!(self.ask(Command::Cancel).await?, Response::Confirmed) {
            Ok(())
        } else {
            Err(self.unknown())
        }
    }
}

fn frame_digest(id: &Id, sequence: u64, bytes: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"parrot.provider.frame.v1");
    for s in [&id.tenant, &id.provider, &id.request] {
        digest.update((s.len() as u64).to_be_bytes());
        digest.update(s.as_bytes());
    }
    digest.update(sequence.to_be_bytes());
    digest.update(bytes);
    digest.finalize().into()
}
