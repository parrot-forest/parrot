//! Versioned, opt-in cancellation for independent Ask and Tell handlers.
//! The server is shared across concurrent control and execution handlers.
//! Authentication and application authorization precede every call to handle.
use super::*;
use std::{future::Future, num::NonZeroUsize, sync::Mutex};
use tokio::time::Instant;

mod client;
pub use client::ActorAttemptPolicy;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorAttemptId {
    pub tenant_id: String,
    pub application_id: String,
    pub run_id: String,
    pub step_id: String,
    pub node_id: String,
    pub flow_version: u64,
    pub attempt: u32,
    pub nonce: [u8; 16],
    request_digest: [u8; 32],
    pub deadline_unix_ms: u64,
}

impl ActorAttemptId {
    pub fn for_request(request: &ActorNodeRequest) -> Result<Self, ActorAdapterError> {
        Ok(Self {
            tenant_id: request.tenant_id.clone(),
            application_id: request.application_id.clone(),
            run_id: request.run_id.clone(),
            step_id: request.step_id.clone(),
            node_id: request.node_id.clone(),
            flow_version: request.flow_version,
            attempt: request.attempt,
            nonce: fresh(),
            request_digest: request_digest(request)
                .ok_or_else(|| ActorAdapterError::Request("invalid attempt payload".into()))?,
            deadline_unix_ms: request.deadline_unix_ms.unwrap_or_default(),
        })
    }

    fn valid(&self) -> bool {
        self.attempt > 0
            && self.nonce != [0; 16]
            && [
                &self.tenant_id,
                &self.application_id,
                &self.run_id,
                &self.step_id,
                &self.node_id,
            ]
            .iter()
            .all(|s| !s.trim().is_empty() && s.len() <= 1024 && !s.chars().any(char::is_control))
    }

    fn matches(&self, r: &ActorNodeRequest) -> bool {
        self.tenant_id == r.tenant_id
            && self.application_id == r.application_id
            && self.run_id == r.run_id
            && self.step_id == r.step_id
            && self.node_id == r.node_id
            && self.flow_version == r.flow_version
            && self.attempt == r.attempt
            && Some(self.deadline_unix_ms) == r.deadline_unix_ms
            && r.operation_id == format!("{}:{}", self.run_id, self.step_id)
            && r.idempotency_key
                == format!(
                    "{}:{}:{}",
                    self.tenant_id, self.application_id, r.operation_id
                )
            && request_digest(r) == Some(self.request_digest)
    }
}

// Bind every field of the original request before the payload is dispatched.
// Validation also rejects non-finite numbers that JSON would flatten to null.
fn request_digest(r: &ActorNodeRequest) -> Option<[u8; 32]> {
    use sha2::{Digest, Sha256};
    r.input.validate(Default::default()).ok()?;
    for item in r.metadata.values() {
        item.validate(Default::default()).ok()?;
    }
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &("actor-attempt-v2", r)).ok()?;
    Some(hash.finalize().into())
}

fn fresh() -> [u8; 16] {
    *parrot_api::message::MessageId::new_v4().as_bytes()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorAttemptTicket {
    pub id: ActorAttemptId,
    reservation: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActorAttemptStatus {
    Queued,
    Running,
    NotStarted,
    Requested,
    Stopped { effects: bool },
    AlreadyCompleted,
    Unknown,
}

/// The handler must account for any external effects before asserting Stopped.
pub enum ActorAttemptResult {
    Completed(ActorNodeResponse),
    Stopped { effects: bool },
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_orchestration::ActorAttemptCommand#v2")
)]
pub enum ActorAttemptCommand {
    Prepare(ActorAttemptId),
    Start(ActorAttemptTicket, Box<ActorNodeRequest>),
    Cancel(ActorAttemptTicket),
    Lookup(ActorAttemptTicket),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_orchestration::ActorAttemptReply#v2")
)]
pub enum ActorAttemptReply {
    Prepared(ActorAttemptTicket),
    Rejected,
    Busy,
    Status(ActorAttemptTicket, ActorAttemptStatus),
    Completed(ActorAttemptTicket, ActorNodeResponse),
}

impl parrot_api::Message for ActorAttemptCommand {
    type Result = ActorAttemptReply;
}
impl parrot_api::Message for ActorAttemptReply {
    type Result = ();
}

struct Slot {
    ticket: ActorAttemptTicket,
    caller: String,
    created: Instant,
    lifetime: Duration,
    status: ActorAttemptStatus,
    cancel: CancellationHandle,
}

impl Slot {
    fn expired(&self) -> bool {
        self.created.elapsed() >= self.lifetime || now_unix_ms() >= self.ticket.id.deadline_unix_ms
    }
    fn active(&self) -> bool {
        matches!(
            self.status,
            ActorAttemptStatus::Running | ActorAttemptStatus::Requested
        )
    }
}

/// Per-tenant, per-application attempt state. A restart invalidates all tickets.
/// Use a durable business ledger to resolve unknown external effects.
#[derive(Clone)]
pub struct ActorAttemptServer {
    tenant: String,
    application: String,
    capacity: NonZeroUsize,
    lifetime: Duration,
    slots: Arc<Mutex<BTreeMap<[u8; 16], Slot>>>,
}

impl ActorAttemptServer {
    pub fn new(
        tenant: &str,
        application: &str,
        capacity: NonZeroUsize,
        lifetime: Duration,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            application: application.into(),
            capacity,
            lifetime,
            slots: Default::default(),
        }
    }

    fn prepare(&self, caller: &str, id: ActorAttemptId) -> ActorAttemptReply {
        use ActorAttemptReply::*;
        if id.tenant_id != self.tenant || id.application_id != self.application || !id.valid() {
            return Rejected;
        }
        let Ok(mut slots) = self.slots.lock() else {
            return Rejected;
        };
        let created = Instant::now();
        let lifetime = Duration::from_millis(id.deadline_unix_ms.saturating_sub(now_unix_ms()));
        if lifetime.is_zero() || lifetime > self.lifetime {
            return Rejected;
        }
        // Defer the table scan until admission actually needs a free slot.
        if slots.len() >= self.capacity.get() {
            slots.retain(|_, s| s.active() || !s.expired());
        }
        if let Some(slot) = slots.get(&id.nonce) {
            return if slot.caller == caller && slot.ticket.id == id && !slot.expired() {
                Prepared(slot.ticket.clone())
            } else {
                Rejected
            };
        }
        if slots.len() >= self.capacity.get() {
            return Busy;
        }
        let ticket = ActorAttemptTicket {
            id,
            reservation: fresh(),
        };
        slots.insert(
            ticket.id.nonce,
            Slot {
                ticket: ticket.clone(),
                caller: caller.to_owned(),
                created,
                lifetime,
                status: ActorAttemptStatus::Queued,
                cancel: CancellationHandle::new(),
            },
        );
        Prepared(ticket)
    }

    /// Pass the authenticated caller identity from the host, never from the
    /// command. The host must authorize the operation before dispatch. Control
    /// calls must be serviced independently of a blocked execution mailbox.
    pub async fn handle<F, Fut>(
        &self,
        caller: &str,
        command: ActorAttemptCommand,
        execute: F,
    ) -> ActorAttemptReply
    where
        F: FnOnce(ActorNodeRequest, CancellationHandle) -> Fut,
        Fut: Future<Output = ActorAttemptResult>,
    {
        use ActorAttemptCommand::*;
        use ActorAttemptReply::*;
        use ActorAttemptStatus::*;
        if caller.trim().is_empty() || caller.len() > 1024 || caller.chars().any(char::is_control) {
            return Rejected;
        }
        let (ticket, request, cancel) = match command {
            Prepare(id) => return self.prepare(caller, id),
            Start(ticket, request) => {
                if !ticket.id.matches(&request) {
                    return Rejected;
                }
                (ticket, Some(request), false)
            }
            Cancel(ticket) => (ticket, None, true),
            Lookup(ticket) => (ticket, None, false),
        };
        let (request, cancellation, remaining) = {
            let Ok(mut slots) = self.slots.lock() else {
                return Rejected;
            };
            let Some(slot) = slots.get_mut(&ticket.id.nonce) else {
                return Status(ticket, Unknown);
            };
            if slot.caller != caller || slot.ticket != ticket {
                return Rejected;
            }
            if slot.expired() {
                let signal = slot.active().then(|| slot.cancel.clone());
                drop(slots);
                if let Some(signal) = signal {
                    signal.cancel();
                }
                return Status(ticket, Unknown);
            }
            if cancel {
                match slot.status {
                    Queued => slot.status = NotStarted,
                    Running => {
                        slot.status = Requested;
                        let signal = slot.cancel.clone();
                        drop(slots);
                        signal.cancel();
                        return Status(ticket, Requested);
                    }
                    _ => {}
                }
            }
            let Some(request) = request else {
                return Status(ticket, slot.status);
            };
            if slot.status != Queued {
                return Status(ticket, slot.status);
            }
            let remaining = slot.lifetime.saturating_sub(slot.created.elapsed());
            slot.status = Running;
            (request, slot.cancel.clone(), remaining)
        };
        let mut guard = Execution {
            server: self,
            ticket: &ticket,
            finished: false,
        };
        let limit = CallDeadline::for_request(&request, remaining);
        let result = limit
            .wait(async { execute(*request, cancellation).await })
            .await;
        let (status, output) = match result {
            Some(ActorAttemptResult::Completed(reply)) => (AlreadyCompleted, Some(reply)),
            Some(ActorAttemptResult::Stopped { effects }) => (Stopped { effects }, None),
            _ => (Unknown, None),
        };
        let status = guard.finish(status);
        drop(guard);
        match (status, output) {
            (AlreadyCompleted, Some(reply)) => Completed(ticket, reply),
            _ => Status(ticket, status),
        }
    }
}

// A dropped ingress future cannot prove that the business handler stopped.
struct Execution<'a> {
    server: &'a ActorAttemptServer,
    ticket: &'a ActorAttemptTicket,
    finished: bool,
}

impl Execution<'_> {
    fn finish(&mut self, status: ActorAttemptStatus) -> ActorAttemptStatus {
        self.finished = true;
        let Ok(mut slots) = self.server.slots.lock() else {
            return ActorAttemptStatus::Unknown;
        };
        let Some(slot) = slots.get_mut(&self.ticket.id.nonce) else {
            return ActorAttemptStatus::Unknown;
        };
        if &slot.ticket != self.ticket || !slot.active() {
            return ActorAttemptStatus::Unknown;
        }
        slot.status = if slot.expired() {
            ActorAttemptStatus::Unknown
        } else {
            status
        };
        let status = slot.status;
        if status == ActorAttemptStatus::Unknown {
            let signal = slot.cancel.clone();
            drop(slots);
            signal.cancel()
        }
        status
    }
}

impl Drop for Execution<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(ActorAttemptStatus::Unknown);
        }
    }
}
