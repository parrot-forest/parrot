//! VM-neutral company Durable Service contract and client adapter.
//!
//! The orchestration runtime talks to traits from `parrot-orchestration-runtime`.
//! This module defines the service boundary that a company-owned durable
//! service can expose without depending on Actor, Scheme or a particular SQL
//! driver.  The request envelope carries a stable namespace and operation id.
//! The service must execute `Commit` as one transaction and preserve the same
//! CAS, fencing, idempotency, outbox and timer semantics as the native stores.

use async_trait::async_trait;
use parrot_orchestration_core::OrchestrationEvent;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DispatchInspection, DurableCommitRequest, DurableError,
    DurableNamespace, EventCursor, EventPage, EventStore, IdempotencyLease, IdempotencyStore,
    Lease, LeaseStore, OutboxRecord, OutboxStore, RunCheckpoint, RunResult, TimerClaim,
    TimerRecord, TimerStore,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

#[cfg(feature = "service-mtls")]
pub mod mtls;
mod subscription;
pub use subscription::{FeedAccess, FeedOperation, FeedReply, FeedService};

/// Major version of the service protocol.  Unknown versions must fail closed.
pub const DURABLE_SERVICE_PROTOCOL_VERSION: u16 = 1;
/// Maximum encoded request or response accepted by the reference transport.
pub const DURABLE_SERVICE_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Admission limits for the reference TCP service.
///
/// The company service may use a different transport, but it must enforce the
/// same two boundaries. A client that opens a connection and never completes a
/// frame must not consume an unbounded server task or connection slot.
#[derive(Clone, Debug)]
pub struct DurableServiceServerConfig {
    pub max_connections: usize,
    pub request_timeout: Duration,
}

impl Default for DurableServiceServerConfig {
    fn default() -> Self {
        Self {
            max_connections: 1_024,
            request_timeout: Duration::from_secs(30),
        }
    }
}

impl DurableServiceServerConfig {
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections.max(1);
        self
    }

    pub fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.request_timeout = request_timeout.max(Duration::from_millis(1));
        self
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DurableServiceRequest {
    pub version: u16,
    pub request_id: String,
    pub namespace: DurableNamespace,
    pub operation: DurableServiceOperation,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DurableServiceResponse {
    pub version: u16,
    pub request_id: String,
    pub result: Result<DurableServiceValue, DurableServiceError>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum DurableServiceOperation {
    Commit(DurableCommitRequest),
    CheckpointLoad {
        run_id: String,
    },
    /// Persist the admission tenant for a run.  This is separate from the
    /// checkpoint payload so a restarted control plane can enforce tenant
    /// isolation before it accepts a command.
    CheckpointBindTenant {
        run_id: String,
        tenant_id: String,
    },
    /// Recover the admission tenant associated with a run.
    CheckpointTenant {
        run_id: String,
    },
    CheckpointSave {
        checkpoint: RunCheckpoint,
    },
    CheckpointCompareAndSet {
        run_id: String,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    },
    CheckpointCompareAndSetFenced {
        run_id: String,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    },
    EventAppend {
        event: OrchestrationEvent,
    },
    EventRead {
        run_id: String,
    },
    EventAppendBatch {
        events: Vec<OrchestrationEvent>,
    },
    EventAppendBatchIf {
        run_id: String,
        expected_sequence: u64,
        events: Vec<OrchestrationEvent>,
    },
    EventReadFrom {
        run_id: String,
        cursor: Option<EventCursor>,
        limit: usize,
    },
    OutboxEnqueue {
        record: OutboxRecord,
    },
    OutboxPending {
        tenant_id: String,
        limit: usize,
    },
    OutboxAck {
        outbox_id: String,
        #[serde(default)]
        tenant_id: String,
    },
    OutboxNack {
        outbox_id: String,
        #[serde(default)]
        tenant_id: String,
    },
    IdempotencyGet {
        key: String,
    },
    IdempotencyPut {
        key: String,
        result: RunResult,
    },
    IdempotencyClaimLease {
        key: String,
    },
    IdempotencyPutLease {
        lease: IdempotencyLease,
        result: RunResult,
    },
    IdempotencyRenewLease {
        lease: IdempotencyLease,
        ttl_ms: u64,
    },
    IdempotencyReleaseLease {
        lease: IdempotencyLease,
    },
    IdempotencyClaim {
        key: String,
    },
    IdempotencyRelease {
        key: String,
    },
    LeaseAcquire {
        key: String,
        owner: String,
        now_unix_ms: u64,
        ttl_ms: u64,
    },
    LeaseRenew {
        key: String,
        owner: String,
        fencing_token: u64,
        now_unix_ms: u64,
        ttl_ms: u64,
    },
    LeaseRelease {
        key: String,
        owner: String,
    },
    RunLeaseAcquire {
        run_id: String,
        owner: String,
        ttl_ms: u64,
    },
    LeaseReleaseFenced {
        lease: Lease,
    },
    TimerSchedule {
        timer: TimerRecord,
    },
    TimerDue {
        now_unix_ms: u64,
    },
    TimerClaimDue {
        now_unix_ms: u64,
        owner: String,
        ttl_ms: u64,
    },
    TimerAck {
        claim: TimerClaim,
    },
    TimerNack {
        claim: TimerClaim,
        retry_at_unix_ms: u64,
    },
    /// Served only by an authenticated, consumer-specific feed handler.
    Feed(FeedOperation),
    InspectDispatch {
        run_id: String,
        revision: u64,
        fence: u64,
    },
    /// An older service must reject this operation, never silently drop the window.
    CommitWithin {
        request: DurableCommitRequest,
        validity: std::ops::Range<u64>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum DurableServiceValue {
    Unit,
    Checkpoint(Box<Option<RunCheckpoint>>),
    Tenant(Option<String>),
    Events(Vec<OrchestrationEvent>),
    EventPage(EventPage),
    OutboxRecords(Vec<OutboxRecord>),
    RunResult(Box<Option<RunResult>>),
    IdempotencyLease(Option<IdempotencyLease>),
    Lease(Lease),
    TimerRecords(Vec<TimerRecord>),
    TimerClaims(Vec<TimerClaim>),
    Bool(bool),
    Feed(Box<FeedReply>),
    Dispatch(DispatchInspection),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurableServiceError {
    Store(String),
    Conflict,
    Fenced,
    Unknown {
        operation_id: String,
        reason: String,
    },
}

impl From<DurableError> for DurableServiceError {
    fn from(error: DurableError) -> Self {
        match error {
            DurableError::Store(message) => Self::Store(message),
            DurableError::Conflict => Self::Conflict,
            DurableError::Fenced => Self::Fenced,
            DurableError::Unknown {
                operation_id,
                reason,
            } => Self::Unknown {
                operation_id,
                reason,
            },
        }
    }
}

impl From<DurableServiceError> for DurableError {
    fn from(error: DurableServiceError) -> Self {
        match error {
            DurableServiceError::Store(message) => Self::Store(message),
            DurableServiceError::Conflict => Self::Conflict,
            DurableServiceError::Fenced => Self::Fenced,
            DurableServiceError::Unknown {
                operation_id,
                reason,
            } => Self::Unknown {
                operation_id,
                reason,
            },
        }
    }
}

#[async_trait]
pub trait DurableServiceTransport: Send + Sync {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError>;
}

/// Runtime durable-store adapter backed by a company service transport.
#[derive(Clone)]
pub struct DurableServiceClient<T> {
    transport: Arc<T>,
    namespace: DurableNamespace,
    inspect_dispatch: bool,
}

impl<T> DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    pub fn new(transport: Arc<T>, namespace: DurableNamespace) -> Self {
        Self {
            transport,
            namespace,
            inspect_dispatch: false,
        }
    }

    /// Opt in after upgrading the service to support InspectDispatch.
    pub fn with_dispatch_inspection(mut self) -> Self {
        self.inspect_dispatch = true;
        self
    }

    pub fn namespace(&self) -> &DurableNamespace {
        &self.namespace
    }

    async fn request(
        &self,
        operation: DurableServiceOperation,
    ) -> Result<(String, DurableServiceValue), DurableError> {
        // PIDs and process-local counters repeat across hosts and restarts.
        // This identifies one transport attempt, never the business effect.
        let request_id = format!("durable-client-{}", uuid::Uuid::new_v4());
        let expected = request_id.clone();
        let response = self
            .transport
            .call(DurableServiceRequest {
                version: DURABLE_SERVICE_PROTOCOL_VERSION,
                request_id,
                namespace: self.namespace.clone(),
                operation,
            })
            .await?;
        if response.version != DURABLE_SERVICE_PROTOCOL_VERSION {
            return Err(DurableError::Unknown {
                operation_id: expected,
                reason: "durable service protocol version mismatch".into(),
            });
        }
        if response.request_id != expected {
            return Err(DurableError::Unknown {
                operation_id: expected,
                reason: "durable service response id mismatch".into(),
            });
        }
        response
            .result
            .map(|value| (expected, value))
            .map_err(Into::into)
    }

    fn wrong_value(operation_id: String, expected: &'static str) -> DurableError {
        DurableError::Unknown {
            operation_id,
            reason: format!("durable service returned unexpected {expected} response"),
        }
    }

    fn live_lease(lease: &Lease, key: &str, owner: &str) -> bool {
        !owner.trim().is_empty()
            && !key.trim().is_empty()
            && lease.key == key
            && lease.owner == owner
            && lease.fencing_token > 0
            && lease.expires_unix_ms > crate::now_unix_ms()
    }

    fn live_idempotency(lease: &IdempotencyLease, key: &str) -> bool {
        !key.trim().is_empty()
            && lease.key == key
            && !lease.token.trim().is_empty()
            && lease.expires_unix_ms > crate::now_unix_ms()
    }

    fn valid_history(&self, run: &str, events: &[OrchestrationEvent]) -> bool {
        let mut seen = std::collections::HashSet::with_capacity(events.len());
        !run.trim().is_empty()
            && (self.namespace.run_id.is_empty() || self.namespace.run_id == run)
            && events.iter().all(|event| {
                event.run_id == run
                    && !event.event_id.trim().is_empty()
                    && seen.insert(&event.event_id)
            })
    }

    fn valid_page(
        &self,
        run: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
        page: &EventPage,
    ) -> bool {
        if cursor.is_some_and(|c| c.run_id != run)
            || page.events.len() > limit
            || !self.valid_history(run, &page.events)
        {
            return false;
        }
        let Some(end) = cursor
            .map_or(0, |c| c.offset)
            .checked_add(page.events.len())
        else {
            return false;
        };
        // Only a zero-sized probe may return a non-advancing continuation.
        page.next.as_ref().is_none_or(|next| {
            next.run_id == run && next.offset == end && (limit == 0 || !page.events.is_empty())
        })
    }

    fn valid_timer_batch(&self, claims: &[TimerClaim], owner: &str, cutoff: u64) -> bool {
        let mut timers = std::collections::HashSet::with_capacity(claims.len());
        let mut receipts = std::collections::HashSet::with_capacity(claims.len());
        let mut earliest = u64::MAX;
        for claim in claims {
            let timer = &claim.timer;
            if owner.trim().is_empty()
                || claim.owner != owner
                || claim.claim_id.trim().is_empty()
                || claim.fencing_token == 0
                || timer.run_id.trim().is_empty()
                || timer.timer_id.trim().is_empty()
                || (!self.namespace.run_id.is_empty() && timer.run_id != self.namespace.run_id)
                || timer.due_unix_ms > cutoff
                || !timers.insert(&timer.timer_id)
                || !receipts.insert(&claim.claim_id)
            {
                return false;
            }
            earliest = earliest.min(claim.expires_unix_ms);
        }
        // No member of the batch may expire while its siblings are validated.
        earliest > crate::now_unix_ms()
    }
}

#[async_trait]
impl<T> AtomicDurableStore for DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        self.commit_with_validity(request, None).await
    }

    async fn commit_with_validity(
        &self,
        request: DurableCommitRequest,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        let op = match validity {
            Some(validity) => DurableServiceOperation::CommitWithin { request, validity },
            None => DurableServiceOperation::Commit(request),
        };
        match self.request(op).await? {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "commit")),
        }
    }
}

#[async_trait]
impl<T> CheckpointStore for DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    async fn inspect_dispatch(
        &self,
        scope: &DurableNamespace,
        revision: u64,
        fence: u64,
    ) -> Result<DispatchInspection, DurableError> {
        if !self.inspect_dispatch {
            return Ok(DispatchInspection::default());
        }
        self.namespace.check_run_scope(scope)?;
        match self
            .request(DurableServiceOperation::InspectDispatch {
                run_id: scope.run_id.clone(),
                revision,
                fence,
            })
            .await?
        {
            (_, DurableServiceValue::Dispatch(value)) => Ok(value),
            (id, _) => Err(Self::wrong_value(id, "dispatch inspection")),
        }
    }

    fn atomic_store(&self) -> Option<&dyn parrot_orchestration_runtime::RuntimeAtomicStore> {
        Some(self)
    }
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        match self
            .request(DurableServiceOperation::CheckpointLoad {
                run_id: run_id.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::Checkpoint(checkpoint))
                if checkpoint.as_ref().as_ref().is_none_or(|value| {
                    self.namespace.check_checkpoint_scope(run_id, value).is_ok()
                }) =>
            {
                Ok(*checkpoint)
            }
            (id, _) => Err(Self::wrong_value(id, "checkpoint load")),
        }
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::CheckpointBindTenant {
                run_id: run_id.to_owned(),
                tenant_id: tenant_id.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "checkpoint tenant binding")),
        }
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        match self
            .request(DurableServiceOperation::CheckpointTenant {
                run_id: run_id.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::Tenant(tenant))
                if tenant
                    .as_ref()
                    .is_none_or(|id| id == &self.namespace.tenant_id) =>
            {
                Ok(tenant)
            }
            (id, _) => Err(Self::wrong_value(id, "checkpoint tenant lookup")),
        }
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::CheckpointSave { checkpoint })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "checkpoint save")),
        }
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::CheckpointCompareAndSet {
                run_id: run_id.to_owned(),
                expected_version,
                checkpoint,
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "checkpoint compare-and-set")),
        }
    }

    async fn compare_and_set_fenced(
        &self,
        run_id: &str,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::CheckpointCompareAndSetFenced {
                run_id: run_id.to_owned(),
                expected_version,
                fencing_token,
                checkpoint,
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "checkpoint fenced compare-and-set")),
        }
    }
}

impl<T: DurableServiceTransport + 'static> parrot_orchestration_runtime::AtomicEventStore
    for DurableServiceClient<T>
{
}

#[async_trait]
impl<T> EventStore for DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::EventAppend { event })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "event append")),
        }
    }

    async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        match self
            .request(DurableServiceOperation::EventRead {
                run_id: run_id.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::Events(events)) if self.valid_history(run_id, &events) => {
                Ok(events)
            }
            (id, _) => Err(Self::wrong_value(id, "event read")),
        }
    }

    async fn append_batch(&self, events: Vec<OrchestrationEvent>) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::EventAppendBatch { events })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "event batch append")),
        }
    }

    async fn append_batch_if(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::EventAppendBatchIf {
                run_id: run_id.to_owned(),
                expected_sequence,
                events,
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "event conditional batch append")),
        }
    }

    async fn read_from(
        &self,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
    ) -> Result<EventPage, DurableError> {
        match self
            .request(DurableServiceOperation::EventReadFrom {
                run_id: run_id.to_owned(),
                cursor: cursor.cloned(),
                limit,
            })
            .await?
        {
            (_, DurableServiceValue::EventPage(page))
                if self.valid_page(run_id, cursor, limit, &page) =>
            {
                Ok(page)
            }
            (id, _) => Err(Self::wrong_value(id, "event page")),
        }
    }
}

#[async_trait]
impl<T> OutboxStore for DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::OutboxEnqueue { record })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "outbox enqueue")),
        }
    }

    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError> {
        match self
            .request(DurableServiceOperation::OutboxPending {
                tenant_id: tenant_id.to_owned(),
                limit,
            })
            .await?
        {
            (_, DurableServiceValue::OutboxRecords(records))
                if self.namespace.tenant_id == tenant_id
                    && OutboxRecord::validate_pending(&records, tenant_id, limit).is_ok() =>
            {
                Ok(records)
            }
            (id, _) => Err(Self::wrong_value(id, "outbox pending")),
        }
    }

    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::OutboxAck {
                outbox_id: outbox_id.to_owned(),
                tenant_id: self.namespace.tenant_id.clone(),
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "outbox ack")),
        }
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::OutboxNack {
                outbox_id: outbox_id.to_owned(),
                tenant_id: self.namespace.tenant_id.clone(),
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "outbox nack")),
        }
    }
}

#[async_trait]
impl<T> IdempotencyStore for DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyGet {
                key: key.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::RunResult(result)) => Ok(*result),
            (id, _) => Err(Self::wrong_value(id, "idempotency get")),
        }
    }

    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyPut { key, result })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "idempotency put")),
        }
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyClaimLease {
                key: key.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::IdempotencyLease(None)) => Ok(None),
            (_, DurableServiceValue::IdempotencyLease(Some(lease)))
                if Self::live_idempotency(&lease, key) =>
            {
                Ok(Some(lease))
            }
            (id, _) => Err(Self::wrong_value(id, "idempotency claim lease")),
        }
    }

    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyPutLease {
                lease: lease.clone(),
                result,
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "idempotency put lease")),
        }
    }

    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyRenewLease {
                lease: lease.clone(),
                ttl_ms,
            })
            .await?
        {
            (_, DurableServiceValue::IdempotencyLease(Some(next)))
                if Self::live_idempotency(&next, &lease.key) && next.token == lease.token =>
            {
                Ok(next)
            }
            (_, DurableServiceValue::IdempotencyLease(None)) => Err(DurableError::Fenced),
            (id, _) => Err(Self::wrong_value(id, "idempotency renew lease")),
        }
    }

    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyReleaseLease {
                lease: lease.clone(),
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "idempotency release lease")),
        }
    }

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyClaim {
                key: key.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::Bool(value)) => Ok(value),
            (id, _) => Err(Self::wrong_value(id, "idempotency claim")),
        }
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::IdempotencyRelease {
                key: key.to_owned(),
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "idempotency release")),
        }
    }
}

#[async_trait]
impl<T> LeaseStore for DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    async fn acquire_run_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        match self
            .request(DurableServiceOperation::RunLeaseAcquire {
                run_id: run_id.to_owned(),
                owner: owner.to_owned(),
                ttl_ms,
            })
            .await?
        {
            (_, DurableServiceValue::Lease(lease))
                if !run_id.trim().is_empty()
                    && (self.namespace.run_id.is_empty() || self.namespace.run_id == run_id)
                    && Self::live_lease(
                        &lease,
                        &format!("{}{run_id}", crate::RUN_LEASE_PREFIX),
                        owner,
                    ) =>
            {
                Ok(lease)
            }
            (id, _) => Err(Self::wrong_value(id, "run lease acquire")),
        }
    }

    async fn release_fenced(&self, lease: &Lease) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::LeaseReleaseFenced {
                lease: lease.clone(),
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "fenced lease release")),
        }
    }

    async fn acquire(
        &self,
        key: String,
        owner: String,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        match self
            .request(DurableServiceOperation::LeaseAcquire {
                key: key.clone(),
                owner: owner.clone(),
                now_unix_ms,
                ttl_ms,
            })
            .await?
        {
            (_, DurableServiceValue::Lease(lease))
                if !key.starts_with(crate::RUN_LEASE_PREFIX)
                    && Self::live_lease(&lease, &key, &owner) =>
            {
                Ok(lease)
            }
            (id, _) => Err(Self::wrong_value(id, "lease acquire")),
        }
    }

    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        match self
            .request(DurableServiceOperation::LeaseRenew {
                key: key.to_owned(),
                owner: owner.to_owned(),
                fencing_token,
                now_unix_ms,
                ttl_ms,
            })
            .await?
        {
            (_, DurableServiceValue::Lease(lease))
                if Self::live_lease(&lease, key, owner) && lease.fencing_token == fencing_token =>
            {
                Ok(lease)
            }
            (id, _) => Err(Self::wrong_value(id, "lease renew")),
        }
    }
}

#[async_trait]
impl<T> TimerStore for DurableServiceClient<T>
where
    T: DurableServiceTransport + 'static,
{
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::TimerSchedule { timer })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "timer schedule")),
        }
    }

    #[allow(deprecated)]
    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError> {
        match self
            .request(DurableServiceOperation::TimerDue { now_unix_ms })
            .await?
        {
            (_, DurableServiceValue::TimerRecords(timers)) => Ok(timers),
            (id, _) => Err(Self::wrong_value(id, "timer due")),
        }
    }

    async fn claim_due(
        &self,
        now_unix_ms: u64,
        owner: String,
        ttl_ms: u64,
    ) -> Result<Vec<TimerClaim>, DurableError> {
        match self
            .request(DurableServiceOperation::TimerClaimDue {
                now_unix_ms,
                owner: owner.clone(),
                ttl_ms,
            })
            .await?
        {
            (_, DurableServiceValue::TimerClaims(claims))
                if self.valid_timer_batch(&claims, &owner, now_unix_ms) =>
            {
                Ok(claims)
            }
            (id, _) => Err(Self::wrong_value(id, "timer claim")),
        }
    }

    async fn ack(&self, claim: &TimerClaim) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::TimerAck {
                claim: claim.clone(),
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "timer ack")),
        }
    }

    async fn nack(&self, claim: &TimerClaim, retry_at_unix_ms: u64) -> Result<(), DurableError> {
        match self
            .request(DurableServiceOperation::TimerNack {
                claim: claim.clone(),
                retry_at_unix_ms,
            })
            .await?
        {
            (_, DurableServiceValue::Unit) => Ok(()),
            (id, _) => Err(Self::wrong_value(id, "timer nack")),
        }
    }
}

#[async_trait]
pub trait DurableServiceHandler: Send + Sync {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse;
}

/// Adapter that exposes one fully-featured runtime durable store as a service.
/// A company service can replace this with a router that selects a store by
/// application/runtime/tenant namespace while keeping the wire contract.
pub struct StoreBackedDurableService<S> {
    store: Arc<S>,
    namespace: DurableNamespace,
}

impl<S> StoreBackedDurableService<S> {
    pub fn new(store: Arc<S>, namespace: DurableNamespace) -> Self {
        Self { store, namespace }
    }

    fn check_namespace(&self, namespace: &DurableNamespace) -> Result<(), DurableError> {
        if namespace.application_id != self.namespace.application_id
            || namespace.runtime_id != self.namespace.runtime_id
            || namespace.tenant_id != self.namespace.tenant_id
            || (!self.namespace.run_id.is_empty()
                && !namespace.run_id.is_empty()
                && namespace.run_id != self.namespace.run_id)
        {
            return Err(DurableError::Conflict);
        }
        if namespace.application_id.is_empty()
            || namespace.runtime_id.is_empty()
            || namespace.tenant_id.is_empty()
        {
            return Err(DurableError::Store(
                "durable service namespace is incomplete".into(),
            ));
        }
        Ok(())
    }

    /// Checks operation-level identity before any backend method can run.
    /// This keeps a fixed-run service from being used as a confused deputy
    /// for another run or tenant.
    fn validate_operation(
        &self,
        namespace: &DurableNamespace,
        operation: &DurableServiceOperation,
    ) -> Result<(), DurableError> {
        let expected_run = if !namespace.run_id.is_empty() {
            Some(namespace.run_id.as_str())
        } else if !self.namespace.run_id.is_empty() {
            Some(self.namespace.run_id.as_str())
        } else {
            None
        };
        let check_run = |run_id: &str| -> Result<(), DurableError> {
            if run_id.trim().is_empty() {
                return Err(DurableError::Store(
                    "durable service run_id is empty".into(),
                ));
            }
            if expected_run.is_some_and(|expected| expected != run_id) {
                return Err(DurableError::Conflict);
            }
            Ok(())
        };
        let check_tenant = |tenant: &str| {
            if tenant.is_empty() {
                Err(DurableError::Store(
                    "durable service tenant_id is empty".into(),
                ))
            } else if tenant != namespace.tenant_id {
                Err(DurableError::Conflict)
            } else {
                Ok(())
            }
        };
        let check_key = |key: &str, label: &str| {
            if key.trim().is_empty() {
                Err(DurableError::Store(format!(
                    "durable service {label} must not be empty"
                )))
            } else {
                Ok(())
            }
        };
        match operation {
            DurableServiceOperation::Commit(request)
            | DurableServiceOperation::CommitWithin { request, .. } => {
                check_run(&request.checkpoint.run_id)?;
                namespace
                    .check_checkpoint_scope(&request.checkpoint.run_id, &request.checkpoint)?;
                for event in &request.events {
                    check_run(&event.run_id)?;
                    if event.run_id != request.checkpoint.run_id {
                        return Err(DurableError::Conflict);
                    }
                }
                for effect in &request.effects {
                    check_tenant(&effect.tenant_id)?;
                    check_key(&effect.outbox_id, "outbox_id")?;
                    check_key(&effect.operation_id, "operation_id")?;
                }
            }
            DurableServiceOperation::CheckpointLoad { run_id }
            | DurableServiceOperation::InspectDispatch { run_id, .. }
            | DurableServiceOperation::CheckpointTenant { run_id }
            | DurableServiceOperation::EventRead { run_id } => check_run(run_id)?,
            DurableServiceOperation::CheckpointCompareAndSet {
                run_id, checkpoint, ..
            }
            | DurableServiceOperation::CheckpointCompareAndSetFenced {
                run_id, checkpoint, ..
            } => {
                check_run(run_id)?;
                namespace.check_checkpoint_scope(run_id, checkpoint)?;
            }
            DurableServiceOperation::EventAppendBatchIf { run_id, events, .. } => {
                check_run(run_id)?;
                if events.iter().any(|event| &event.run_id != run_id) {
                    return Err(DurableError::Conflict);
                }
            }
            DurableServiceOperation::EventReadFrom { run_id, cursor, .. } => {
                check_run(run_id)?;
                if cursor
                    .as_ref()
                    .is_some_and(|cursor| &cursor.run_id != run_id)
                {
                    return Err(DurableError::Conflict);
                }
            }
            DurableServiceOperation::CheckpointSave { checkpoint } => {
                check_run(&checkpoint.run_id)?;
                namespace.check_checkpoint_scope(&checkpoint.run_id, checkpoint)?;
            }
            DurableServiceOperation::CheckpointBindTenant { run_id, tenant_id } => {
                check_run(run_id)?;
                check_tenant(tenant_id)?;
            }
            DurableServiceOperation::EventAppend { event } => check_run(&event.run_id)?,
            DurableServiceOperation::EventAppendBatch { events } => {
                for event in events {
                    check_run(&event.run_id)?;
                }
                if let Some(first) = events.first() {
                    if events.iter().any(|event| event.run_id != first.run_id) {
                        return Err(DurableError::Conflict);
                    }
                }
            }
            DurableServiceOperation::OutboxEnqueue { record } => {
                check_tenant(&record.tenant_id)?;
                check_key(&record.outbox_id, "outbox_id")?;
                check_key(&record.operation_id, "operation_id")?;
            }
            DurableServiceOperation::OutboxPending { tenant_id, .. } => {
                check_tenant(tenant_id)?;
            }
            DurableServiceOperation::OutboxAck {
                outbox_id,
                tenant_id,
            }
            | DurableServiceOperation::OutboxNack {
                outbox_id,
                tenant_id,
            } => {
                check_key(outbox_id, "outbox_id")?;
                check_tenant(tenant_id)?;
            }
            DurableServiceOperation::IdempotencyGet { key }
            | DurableServiceOperation::IdempotencyPut { key, .. }
            | DurableServiceOperation::IdempotencyClaimLease { key }
            | DurableServiceOperation::IdempotencyClaim { key }
            | DurableServiceOperation::IdempotencyRelease { key } => {
                check_key(key, "idempotency key")?;
            }
            DurableServiceOperation::IdempotencyPutLease { lease, .. }
            | DurableServiceOperation::IdempotencyRenewLease { lease, .. }
            | DurableServiceOperation::IdempotencyReleaseLease { lease } => {
                check_key(&lease.key, "idempotency key")?;
            }
            DurableServiceOperation::RunLeaseAcquire { run_id, owner, .. } => {
                check_run(run_id)?;
                check_key(owner, "lease owner")?;
            }
            DurableServiceOperation::LeaseReleaseFenced {
                lease: Lease { key, owner, .. },
            }
            | DurableServiceOperation::LeaseAcquire { key, owner, .. }
            | DurableServiceOperation::LeaseRenew { key, owner, .. }
            | DurableServiceOperation::LeaseRelease { key, owner } => {
                check_key(key, "lease key")?;
                check_key(owner, "lease owner")?;
                if let Some(run_id) = key.strip_prefix(crate::RUN_LEASE_PREFIX) {
                    check_run(run_id)?;
                    if matches!(operation, DurableServiceOperation::LeaseAcquire { .. }) {
                        return Err(DurableError::Conflict);
                    }
                }
            }
            DurableServiceOperation::TimerSchedule { timer } => {
                check_run(&timer.run_id)?;
            }
            DurableServiceOperation::TimerClaimDue { owner, .. } => {
                check_key(owner, "timer owner")?;
            }
            DurableServiceOperation::TimerAck { claim }
            | DurableServiceOperation::TimerNack { claim, .. } => {
                check_run(&claim.timer.run_id)?;
                check_key(&claim.owner, "timer owner")?;
                check_key(&claim.claim_id, "timer claim id")?;
            }
            DurableServiceOperation::TimerDue { .. } => {}
            DurableServiceOperation::Feed(_) => return Err(DurableError::Conflict),
        }
        Ok(())
    }
}

#[async_trait]
impl<S> DurableServiceHandler for StoreBackedDurableService<S>
where
    S: AtomicDurableStore
        + CheckpointStore
        + parrot_orchestration_runtime::AtomicEventStore
        + OutboxStore
        + IdempotencyStore
        + LeaseStore
        + TimerStore
        + 'static,
{
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        let request_id = request.request_id.clone();
        let result = async {
            if request.request_id.trim().is_empty() {
                return Err(DurableError::Store(
                    "durable service request_id must not be empty".into(),
                ));
            }
            if request.version != DURABLE_SERVICE_PROTOCOL_VERSION {
                return Err(DurableError::Store(
                    "durable service protocol version mismatch".into(),
                ));
            }
            self.check_namespace(&request.namespace)?;
            self.validate_operation(&request.namespace, &request.operation)?;
            let operation = request.operation;
            match operation {
                DurableServiceOperation::Feed(_) => Err(DurableError::Conflict),
                DurableServiceOperation::InspectDispatch {
                    run_id,
                    revision,
                    fence,
                } => {
                    let mut scope = request.namespace;
                    scope.run_id = run_id;
                    let value = self.store.inspect_dispatch(&scope, revision, fence).await?;
                    Ok(DurableServiceValue::Dispatch(value))
                }
                DurableServiceOperation::Commit(request) => {
                    self.store.commit(request).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::CommitWithin { request, validity } => {
                    self.store
                        .commit_with_validity(request, Some(validity))
                        .await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::CheckpointLoad { run_id } => {
                    let value = self.store.load(&run_id).await?;
                    if let Some(checkpoint) = &value {
                        request
                            .namespace
                            .check_checkpoint_scope(&run_id, checkpoint)?;
                    }
                    Ok(DurableServiceValue::Checkpoint(Box::new(value)))
                }
                DurableServiceOperation::CheckpointBindTenant { run_id, tenant_id } => {
                    self.store.bind_run_tenant(&run_id, &tenant_id).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::CheckpointTenant { run_id } => {
                    let owner = self.store.run_tenant(&run_id).await?;
                    if owner
                        .as_ref()
                        .is_some_and(|id| id != &request.namespace.tenant_id)
                    {
                        return Err(DurableError::Conflict);
                    }
                    Ok(DurableServiceValue::Tenant(owner))
                }
                DurableServiceOperation::CheckpointSave { checkpoint } => {
                    self.store.save(checkpoint).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::CheckpointCompareAndSet {
                    run_id,
                    expected_version,
                    checkpoint,
                } => {
                    self.store
                        .compare_and_set(&run_id, expected_version, checkpoint)
                        .await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::CheckpointCompareAndSetFenced {
                    run_id,
                    expected_version,
                    fencing_token,
                    checkpoint,
                } => {
                    self.store
                        .compare_and_set_fenced(
                            &run_id,
                            expected_version,
                            fencing_token,
                            checkpoint,
                        )
                        .await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::EventAppend { event } => {
                    self.store.append(event).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::EventRead { run_id } => {
                    Ok(DurableServiceValue::Events(self.store.read(&run_id).await?))
                }
                DurableServiceOperation::EventAppendBatch { events } => {
                    self.store.append_batch(events).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::EventAppendBatchIf {
                    run_id,
                    expected_sequence,
                    events,
                } => {
                    self.store
                        .append_batch_if(&run_id, expected_sequence, events)
                        .await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::EventReadFrom {
                    run_id,
                    cursor,
                    limit,
                } => Ok(DurableServiceValue::EventPage(
                    self.store
                        .read_from(&run_id, cursor.as_ref(), limit)
                        .await?,
                )),
                DurableServiceOperation::OutboxEnqueue { record } => {
                    self.store.enqueue(record).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::OutboxPending { tenant_id, limit } => {
                    Ok(DurableServiceValue::OutboxRecords(
                        self.store.pending(&tenant_id, limit).await?,
                    ))
                }
                DurableServiceOperation::OutboxAck {
                    outbox_id,
                    tenant_id,
                } => {
                    self.store.ack_for_tenant(&tenant_id, &outbox_id).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::OutboxNack {
                    outbox_id,
                    tenant_id,
                } => {
                    self.store.nack_for_tenant(&tenant_id, &outbox_id).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::IdempotencyGet { key } => Ok(
                    DurableServiceValue::RunResult(Box::new(self.store.get(&key).await?)),
                ),
                DurableServiceOperation::IdempotencyPut { key, result } => {
                    self.store.put(key, result).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::IdempotencyClaimLease { key } => Ok(
                    DurableServiceValue::IdempotencyLease(self.store.claim_lease(&key).await?),
                ),
                DurableServiceOperation::IdempotencyPutLease { lease, result } => {
                    self.store.put_lease(&lease, result).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::IdempotencyRenewLease { lease, ttl_ms } => {
                    Ok(DurableServiceValue::IdempotencyLease(Some(
                        self.store.renew_lease(&lease, ttl_ms).await?,
                    )))
                }
                DurableServiceOperation::IdempotencyReleaseLease { lease } => {
                    self.store.release_lease(&lease).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::IdempotencyClaim { key } => {
                    Ok(DurableServiceValue::Bool(self.store.claim(&key).await?))
                }
                DurableServiceOperation::IdempotencyRelease { key } => {
                    IdempotencyStore::release(&*self.store, &key).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::RunLeaseAcquire {
                    run_id,
                    owner,
                    ttl_ms,
                } => Ok(DurableServiceValue::Lease(
                    self.store
                        .acquire_run_lease(&run_id, &owner, ttl_ms)
                        .await?,
                )),
                DurableServiceOperation::LeaseReleaseFenced { lease } => {
                    self.store.release_fenced(&lease).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::LeaseAcquire {
                    key,
                    owner,
                    now_unix_ms,
                    ttl_ms,
                } => Ok(DurableServiceValue::Lease(
                    self.store.acquire(key, owner, now_unix_ms, ttl_ms).await?,
                )),
                DurableServiceOperation::LeaseRenew {
                    key,
                    owner,
                    fencing_token,
                    now_unix_ms,
                    ttl_ms,
                } => Ok(DurableServiceValue::Lease(
                    self.store
                        .renew(&key, &owner, fencing_token, now_unix_ms, ttl_ms)
                        .await?,
                )),
                DurableServiceOperation::LeaseRelease { .. } => Err(DurableError::Fenced),
                DurableServiceOperation::TimerSchedule { timer } => {
                    self.store.schedule(timer).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::TimerDue { now_unix_ms } => {
                    #[allow(deprecated)]
                    let timers = self.store.due(now_unix_ms).await?;
                    Ok(DurableServiceValue::TimerRecords(timers))
                }
                DurableServiceOperation::TimerClaimDue {
                    now_unix_ms,
                    owner,
                    ttl_ms,
                } => Ok(DurableServiceValue::TimerClaims(
                    self.store.claim_due(now_unix_ms, owner, ttl_ms).await?,
                )),
                DurableServiceOperation::TimerAck { claim } => {
                    TimerStore::ack(&*self.store, &claim).await?;
                    Ok(DurableServiceValue::Unit)
                }
                DurableServiceOperation::TimerNack {
                    claim,
                    retry_at_unix_ms,
                } => {
                    TimerStore::nack(&*self.store, &claim, retry_at_unix_ms).await?;
                    Ok(DurableServiceValue::Unit)
                }
            }
        }
        .await;
        DurableServiceResponse {
            version: DURABLE_SERVICE_PROTOCOL_VERSION,
            request_id,
            result: result.map_err(Into::into),
        }
    }
}

/// Length-delimited JSON transport for development and external conformance
/// fixtures. Production deployments can implement the same transport trait
/// over the company's authenticated RPC stack.
#[derive(Clone)]
pub struct TcpDurableServiceTransport {
    endpoint: String,
    timeout: Duration,
}

impl TcpDurableServiceTransport {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            timeout: Duration::from_secs(10),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

#[async_trait]
impl DurableServiceTransport for TcpDurableServiceTransport {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let request_id = request.request_id.clone();
        let operation_id = request_id.clone();
        let endpoint = self.endpoint.clone();
        let timeout = self.timeout;
        tokio::time::timeout(timeout, async move {
            let mut stream =
                TcpStream::connect(endpoint)
                    .await
                    .map_err(|error| DurableError::Unknown {
                        operation_id: operation_id.clone(),
                        reason: format!("durable service connect: {error}"),
                    })?;
            let bytes = serde_json::to_vec(&request)
                .map_err(|error| DurableError::Store(format!("durable service encode: {error}")))?;
            write_frame(&mut stream, &bytes)
                .await
                .map_err(|error| DurableError::Unknown {
                    operation_id: operation_id.clone(),
                    reason: format!("durable service transport: {error}"),
                })?;
            let response =
                read_frame(&mut stream)
                    .await
                    .map_err(|error| DurableError::Unknown {
                        operation_id: operation_id.clone(),
                        reason: format!("durable service transport: {error}"),
                    })?;
            serde_json::from_slice(&response).map_err(|error| DurableError::Unknown {
                operation_id,
                reason: format!("durable service decode: {error}"),
            })
        })
        .await
        .map_err(|_| DurableError::Unknown {
            operation_id: request_id,
            reason: "durable service request timeout".into(),
        })?
    }
}

/// Serves the reference protocol. Each connection contains one request and
/// one response, which makes retries after a process restart explicit and
/// prevents a half-closed stream from being mistaken for completion.
pub async fn serve_tcp<H>(listener: TcpListener, handler: Arc<H>) -> std::io::Result<()>
where
    H: DurableServiceHandler + 'static,
{
    serve_tcp_with_config(listener, handler, DurableServiceServerConfig::default()).await
}

/// Serves the reference protocol with bounded connection admission and a
/// deadline for completing one request and response.
pub async fn serve_tcp_with_config<H>(
    listener: TcpListener,
    handler: Arc<H>,
    config: DurableServiceServerConfig,
) -> std::io::Result<()>
where
    H: DurableServiceHandler + 'static,
{
    let slots = Arc::new(Semaphore::new(config.max_connections.max(1)));
    loop {
        let (mut stream, _) = listener.accept().await?;
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            let _ = stream.shutdown().await;
            continue;
        };
        let handler = Arc::clone(&handler);
        let request_timeout = config.request_timeout;
        tokio::spawn(async move {
            let _slot = slot;
            let _ = serve_connection_with_config(stream, handler, request_timeout).await;
        });
    }
}

async fn serve_connection_with_config<H>(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    handler: Arc<H>,
    request_timeout: Duration,
) -> std::io::Result<()>
where
    H: DurableServiceHandler + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let deadline = Instant::now() + request_timeout;
    let remaining = || deadline.saturating_duration_since(Instant::now());
    let request = tokio::time::timeout(remaining(), read_frame(&mut reader))
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "durable service request timeout",
            )
        })??;
    let request: DurableServiceRequest = serde_json::from_slice(&request)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    let response = tokio::time::timeout(remaining(), handler.handle(request))
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "durable service handler timeout",
            )
        })?;
    let bytes = serde_json::to_vec(&response)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    tokio::time::timeout(remaining(), write_frame(&mut writer, &bytes))
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "durable service response timeout",
            )
        })??;
    Ok(())
}

async fn read_frame<R>(reader: &mut R) -> std::io::Result<Vec<u8>>
where
    R: AsyncRead + Unpin,
{
    let length = usize::try_from(reader.read_u32().await?).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "durable service frame length is not representable",
        )
    })?;
    if length > DURABLE_SERVICE_MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "durable service frame exceeds configured limit",
        ));
    }
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn write_frame<W>(writer: &mut W, bytes: &[u8]) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if bytes.len() > DURABLE_SERVICE_MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "durable service frame exceeds configured limit",
        ));
    }
    let length = u32::try_from(bytes.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "durable service frame length is not representable",
        )
    })?;
    writer.write_u32(length).await?;
    writer.write_all(bytes).await?;
    writer.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FileDurableServiceStore;
    use parrot_orchestration_core::OrchestrationValue;

    fn service(root: &std::path::Path) -> StoreBackedDurableService<FileDurableServiceStore> {
        let namespace = DurableNamespace::new("app", "runtime", "tenant-a", "run-a");
        StoreBackedDurableService::new(
            Arc::new(FileDurableServiceStore::new_scoped(root, &namespace)),
            namespace,
        )
    }

    fn request(operation: DurableServiceOperation) -> DurableServiceRequest {
        DurableServiceRequest {
            version: DURABLE_SERVICE_PROTOCOL_VERSION,
            request_id: "request-1".into(),
            namespace: DurableNamespace::new("app", "runtime", "tenant-a", "run-a"),
            operation,
        }
    }

    #[tokio::test]
    async fn stale_receipts_keep_the_current_attempt_id_across_clients() {
        #[derive(Default)]
        struct Replay(std::sync::Mutex<Vec<String>>);
        #[async_trait]
        impl DurableServiceTransport for Replay {
            async fn call(
                &self,
                request: DurableServiceRequest,
            ) -> Result<DurableServiceResponse, DurableError> {
                let mut ids = self.0.lock().unwrap();
                ids.push(request.request_id);
                Ok(DurableServiceResponse {
                    version: request.version,
                    request_id: ids[0].clone(),
                    result: Ok(DurableServiceValue::Unit),
                })
            }
        }
        let wire = Arc::new(Replay::default());
        let ns = DurableNamespace::new("app", "runtime", "tenant", "run");
        let attempt = || DurableServiceClient::new(wire.clone(), ns.clone());
        let op = DurableServiceOperation::EventAppendBatch { events: vec![] };
        let (first, _) = attempt().request(op.clone()).await.unwrap();
        let Err(DurableError::Unknown { operation_id, .. }) = attempt().request(op).await else {
            panic!("stale receipt accepted");
        };
        assert_ne!(first, operation_id);
        assert_eq!(
            *wire.0.lock().unwrap(),
            [first.clone(), operation_id.clone()]
        );
        for id in [first, operation_id] {
            let uuid = uuid::Uuid::parse_str(id.strip_prefix("durable-client-").unwrap()).unwrap();
            assert_eq!(uuid.get_version_num(), 4);
        }
    }

    #[tokio::test]
    async fn unsupported_run_fencing_never_falls_back_to_a_work_lease() {
        let root = tempfile::tempdir().unwrap();
        let server = service(root.path());
        let op = DurableServiceOperation::RunLeaseAcquire {
            run_id: "run-a".into(),
            owner: "worker".into(),
            ttl_ms: 30_000,
        };
        assert!(matches!(
            server.handle(request(op)).await.result,
            Err(DurableServiceError::Store(_))
        ));
        for op in [
            DurableServiceOperation::RunLeaseAcquire {
                run_id: "run-b".into(),
                owner: "worker".into(),
                ttl_ms: 30_000,
            },
            DurableServiceOperation::LeaseAcquire {
                key: format!("{}run-a", crate::RUN_LEASE_PREFIX),
                owner: "worker".into(),
                now_unix_ms: 0,
                ttl_ms: 1,
            },
            DurableServiceOperation::LeaseRenew {
                key: format!("{}run-b", crate::RUN_LEASE_PREFIX),
                owner: "worker".into(),
                fencing_token: 1,
                now_unix_ms: 0,
                ttl_ms: 1,
            },
            DurableServiceOperation::LeaseReleaseFenced {
                lease: Lease {
                    key: format!("{}run-b", crate::RUN_LEASE_PREFIX),
                    owner: "worker".into(),
                    fencing_token: 1,
                    expires_unix_ms: 1,
                },
            },
        ] {
            assert!(matches!(
                server.handle(request(op)).await.result,
                Err(DurableServiceError::Conflict)
            ));
        }
    }

    #[tokio::test]
    async fn work_lease_service_restart_rejects_legacy_and_stale_releases() {
        let root = tempfile::tempdir().unwrap();
        let claim = || {
            request(DurableServiceOperation::LeaseAcquire {
                key: "task".into(),
                owner: "worker".into(),
                now_unix_ms: u64::MAX,
                ttl_ms: 30_000,
            })
        };
        let release = |lease| request(DurableServiceOperation::LeaseReleaseFenced { lease });
        let server = service(root.path());
        let DurableServiceValue::Lease(old) = server.handle(claim()).await.result.unwrap() else {
            panic!()
        };
        server.handle(release(old.clone())).await.result.unwrap();
        drop(server);
        let server = service(root.path());
        let DurableServiceValue::Lease(next) = server.handle(claim()).await.result.unwrap() else {
            panic!()
        };
        assert!(next.fencing_token > old.fencing_token);
        let legacy = request(DurableServiceOperation::LeaseRelease {
            key: old.key.clone(),
            owner: old.owner.clone(),
        });
        for req in [legacy, release(old)] {
            assert!(matches!(
                server.handle(req).await.result,
                Err(DurableServiceError::Fenced)
            ));
        }
        assert!(matches!(
            server.handle(claim()).await.result,
            Err(DurableServiceError::Conflict)
        ));
        server.handle(release(next)).await.result.unwrap();
    }

    #[tokio::test]
    async fn untrusted_replies_keep_the_original_request_id() {
        for fault in [
            "version",
            "identity",
            "type",
            "decode",
            "truncated",
            "timeout",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let transport = TcpDurableServiceTransport::new(endpoint);
            let transport = if fault == "timeout" {
                transport.with_timeout(Duration::from_secs(1))
            } else {
                transport
            };
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let bytes = read_frame(&mut stream).await.unwrap();
                let req: DurableServiceRequest = serde_json::from_slice(&bytes).unwrap();
                let mut response = DurableServiceResponse {
                    version: DURABLE_SERVICE_PROTOCOL_VERSION,
                    request_id: req.request_id.clone(),
                    result: Ok(DurableServiceValue::Unit),
                };
                match fault {
                    "decode" => write_frame(&mut stream, b"{").await.unwrap(),
                    "truncated" => stream.write_u32(20).await.unwrap(),
                    "timeout" => tokio::time::sleep(Duration::from_millis(1200)).await,
                    _ => {
                        match fault {
                            "version" => response.version += 1,
                            "identity" => response.request_id.push_str("-other"),
                            "type" => response.result = Ok(DurableServiceValue::Bool(true)),
                            _ => unreachable!(),
                        }
                        write_frame(&mut stream, &serde_json::to_vec(&response).unwrap())
                            .await
                            .unwrap();
                    }
                }
                req.request_id
            });
            let client = DurableServiceClient::new(
                Arc::new(transport),
                DurableNamespace::new("app", "runtime", "tenant-a", "run-a"),
            );
            let result = client.bind_run_tenant("run-a", "tenant-a").await;
            let id = tokio::time::timeout(Duration::from_secs(3), server)
                .await
                .unwrap()
                .unwrap();
            let Err(DurableError::Unknown {
                operation_id,
                reason,
            }) = result
            else {
                panic!("unexpected outcome for {fault}: {result:?}");
            };
            assert_eq!(operation_id, id, "{fault}");
            if fault == "timeout" {
                assert!(reason.contains("timeout"));
            }
        }
    }

    #[test]
    fn service_wire_errors_round_trip_without_reclassification() {
        for error in [
            DurableServiceError::Store("invalid key".into()),
            DurableServiceError::Conflict,
            DurableServiceError::Fenced,
            DurableServiceError::Unknown {
                operation_id: "op".into(),
                reason: "ack lost".into(),
            },
        ] {
            let encoded = serde_json::to_vec(&error).unwrap();
            let decoded: DurableServiceError = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(
                DurableServiceError::from(DurableError::from(decoded)),
                error
            );
        }
    }

    #[tokio::test]
    async fn outbox_settlement_checks_the_stored_tenant_not_only_the_envelope() {
        let root = tempfile::tempdir().unwrap();
        let server = service(root.path());
        let row = OutboxRecord {
            outbox_id: "other-row".into(),
            tenant_id: "tenant-b".into(),
            operation_id: "order".into(),
            payload: OrchestrationValue::Null,
            attempts: 0,
            delivered: false,
        };
        server.store.enqueue(row.clone()).await.unwrap();
        for op in [
            DurableServiceOperation::OutboxNack {
                outbox_id: row.outbox_id.clone(),
                tenant_id: "tenant-a".into(),
            },
            DurableServiceOperation::OutboxAck {
                outbox_id: row.outbox_id.clone(),
                tenant_id: "tenant-a".into(),
            },
        ] {
            assert!(matches!(
                server.handle(request(op)).await.result,
                Err(DurableServiceError::Conflict)
            ));
            assert_eq!(
                server.store.pending("tenant-b", 1).await.unwrap(),
                std::slice::from_ref(&row)
            );
        }
    }

    #[tokio::test]
    async fn operation_run_and_request_identity_are_admitted_before_dispatch() {
        let root = tempfile::tempdir().unwrap();
        let service = service(root.path());
        let mismatched = service
            .handle(request(DurableServiceOperation::EventRead {
                run_id: "run-b".into(),
            }))
            .await;
        assert!(matches!(
            mismatched.result,
            Err(DurableServiceError::Conflict)
        ));

        let mut empty_request = request(DurableServiceOperation::TimerDue { now_unix_ms: 1 });
        empty_request.request_id.clear();
        let rejected = service.handle(empty_request).await;
        assert!(matches!(
            rejected.result,
            Err(DurableServiceError::Store(message)) if message.contains("request_id")
        ));
    }

    #[tokio::test]
    async fn operation_tenant_and_batch_run_consistency_are_enforced() {
        let root = tempfile::tempdir().unwrap();
        let service = service(root.path());
        let outbox = service
            .handle(request(DurableServiceOperation::OutboxEnqueue {
                record: OutboxRecord {
                    outbox_id: "outbox".into(),
                    tenant_id: "tenant-b".into(),
                    operation_id: "operation".into(),
                    payload: OrchestrationValue::Null,
                    attempts: 0,
                    delivered: false,
                },
            }))
            .await;
        assert!(matches!(outbox.result, Err(DurableServiceError::Conflict)));

        for operation in [
            DurableServiceOperation::OutboxAck {
                outbox_id: "outbox".into(),
                tenant_id: "tenant-b".into(),
            },
            DurableServiceOperation::OutboxNack {
                outbox_id: "outbox".into(),
                tenant_id: "tenant-b".into(),
            },
        ] {
            let response = service.handle(request(operation)).await;
            assert!(matches!(
                response.result,
                Err(DurableServiceError::Conflict)
            ));
        }

        let event_a = OrchestrationEvent {
            event_id: "a".into(),
            run_id: "run-a".into(),
            step_id: None,
            node_id: None,
            kind: parrot_orchestration_core::EventKind::NodeStarted,
            payload: None,
        };
        let mut event_b = event_a.clone();
        event_b.event_id = "b".into();
        event_b.run_id = "run-b".into();
        for operation in [
            DurableServiceOperation::EventAppendBatchIf {
                run_id: "run-a".into(),
                expected_sequence: 0,
                events: vec![event_a.clone(), event_b.clone()],
            },
            DurableServiceOperation::EventReadFrom {
                run_id: "run-a".into(),
                cursor: Some(EventCursor {
                    run_id: "run-b".into(),
                    offset: 0,
                }),
                limit: 1,
            },
        ] {
            assert!(matches!(
                service.validate_operation(&service.namespace, &operation),
                Err(DurableError::Conflict)
            ));
        }
        let batch = service
            .handle(request(DurableServiceOperation::EventAppendBatch {
                events: vec![event_a, event_b],
            }))
            .await;
        assert!(matches!(batch.result, Err(DurableServiceError::Conflict)));
    }

    #[tokio::test]
    async fn checkpoint_scope_is_checked_on_both_sides_of_the_service() {
        use parrot_orchestration_runtime::{RunAdmission, RunContextOverrides};
        let root = tempfile::tempdir().unwrap();
        let server = service(root.path());
        let legacy: RunCheckpoint = serde_json::from_value(serde_json::json!({
            "run_id": "run-a", "flow_id": "flow", "flow_version": 1,
            "steps": 0, "completed": false,
            "state": parrot_orchestration_core::RunState::new(OrchestrationValue::Null)
        }))
        .unwrap();
        let mut bad = legacy.clone();
        bad.events.push(OrchestrationEvent {
            event_id: "other".into(),
            run_id: "run-b".into(),
            step_id: None,
            node_id: None,
            kind: parrot_orchestration_core::EventKind::NodeStarted,
            payload: None,
        });
        let mut foreign = legacy.clone();
        foreign.admission = Some(
            serde_json::from_value::<RunAdmission>(serde_json::json!({
                "budget": parrot_orchestration_core::BudgetSnapshot::default(),
                "context": RunContextOverrides {tenant_id: "tenant-b".into(), ..Default::default()}
            }))
            .unwrap(),
        );
        for checkpoint in [foreign, bad.clone()] {
            let commit = DurableCommitRequest {
                checkpoint: checkpoint.clone(),
                expected_checkpoint_version: 0,
                expected_event_sequence: 0,
                fencing_token: 0,
                events: vec![],
                effects: vec![],
            };
            for op in [
                DurableServiceOperation::CheckpointSave {
                    checkpoint: checkpoint.clone(),
                },
                DurableServiceOperation::CheckpointCompareAndSet {
                    run_id: "run-a".into(),
                    expected_version: 0,
                    checkpoint: checkpoint.clone(),
                },
                DurableServiceOperation::CheckpointCompareAndSetFenced {
                    run_id: "run-a".into(),
                    expected_version: 0,
                    fencing_token: 1,
                    checkpoint: checkpoint.clone(),
                },
                DurableServiceOperation::Commit(commit.clone()),
                DurableServiceOperation::CommitWithin {
                    request: commit,
                    validity: 0..u64::MAX,
                },
            ] {
                assert_eq!(
                    server.handle(request(op)).await.result,
                    Err(DurableServiceError::Conflict)
                );
            }
        }
        assert!(server.store.load("run-a").await.unwrap().is_none());
        let save = request(DurableServiceOperation::CheckpointSave { checkpoint: legacy });
        let ns = save.namespace.clone();
        assert!(server.handle(save).await.result.is_ok());
        assert!(server.store.load("run-a").await.unwrap().is_some());

        struct WrongScope(RunCheckpoint);
        #[async_trait]
        impl DurableServiceTransport for WrongScope {
            async fn call(
                &self,
                req: DurableServiceRequest,
            ) -> Result<DurableServiceResponse, DurableError> {
                Ok(DurableServiceResponse {
                    request_id: req.request_id,
                    version: req.version,
                    result: Ok(match req.operation {
                        DurableServiceOperation::CheckpointLoad { .. } => {
                            DurableServiceValue::Checkpoint(Box::new(Some(self.0.clone())))
                        }
                        DurableServiceOperation::CheckpointTenant { .. } => {
                            DurableServiceValue::Tenant(Some("tenant-b".into()))
                        }
                        _ => unreachable!(),
                    }),
                })
            }
        }
        let client = DurableServiceClient::new(Arc::new(WrongScope(bad)), ns);
        assert!(matches!(
            client.load("run-a").await,
            Err(DurableError::Unknown { .. })
        ));
        assert!(matches!(
            client.run_tenant("run-a").await,
            Err(DurableError::Unknown { .. })
        ));
    }

    #[tokio::test]
    async fn checkpoint_tenant_binding_is_persisted_and_admitted_by_run_and_namespace() {
        let root = tempfile::tempdir().unwrap();
        let service = service(root.path());

        let bound = service
            .handle(request(DurableServiceOperation::CheckpointBindTenant {
                run_id: "run-a".into(),
                tenant_id: "tenant-a".into(),
            }))
            .await;
        assert!(matches!(bound.result, Ok(DurableServiceValue::Unit)));

        let lookup = service
            .handle(request(DurableServiceOperation::CheckpointTenant {
                run_id: "run-a".into(),
            }))
            .await;
        assert!(matches!(
            lookup.result,
            Ok(DurableServiceValue::Tenant(Some(ref tenant))) if tenant == "tenant-a"
        ));

        let conflicting_tenant = service
            .handle(request(DurableServiceOperation::CheckpointBindTenant {
                run_id: "run-a".into(),
                tenant_id: "tenant-b".into(),
            }))
            .await;
        assert!(matches!(
            conflicting_tenant.result,
            Err(DurableServiceError::Conflict)
        ));

        let conflicting_run = service
            .handle(request(DurableServiceOperation::CheckpointTenant {
                run_id: "run-b".into(),
            }))
            .await;
        assert!(matches!(
            conflicting_run.result,
            Err(DurableServiceError::Conflict)
        ));
    }

    #[tokio::test]
    async fn service_frame_rejects_oversized_length_before_allocation() {
        let (mut writer, mut reader) = tokio::io::duplex(16);
        writer
            .write_u32(u32::try_from(DURABLE_SERVICE_MAX_FRAME_BYTES + 1).unwrap())
            .await
            .unwrap();
        let error = read_frame(&mut reader).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn service_server_times_out_a_stalled_request_frame() {
        let root = tempfile::tempdir().unwrap();
        let handler = Arc::new(service(root.path()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            serve_connection_with_config(stream, handler, Duration::from_millis(25)).await
        });

        let mut client = TcpStream::connect(endpoint).await.unwrap();
        client.write_u32(7).await.unwrap();
        let mut byte = [0_u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(1), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read, 0, "server must close an incomplete request");
        let error = server.await.unwrap().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    }

    #[test]
    fn service_server_config_clamps_invalid_limits() {
        let config = DurableServiceServerConfig::default()
            .with_max_connections(0)
            .with_request_timeout(Duration::ZERO);
        assert_eq!(config.max_connections, 1);
        assert!(config.request_timeout >= Duration::from_millis(1));
    }
}
