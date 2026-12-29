//! Durable reservations for connection-owned MCP traffic. Use one trusted
//! namespace per logical session, independent of ephemeral HTTP/stdio IDs.
use async_trait::async_trait;
use parrot_agent_core::{UsageBudget, UsageTotals};
use parrot_agent_mcp::{
    JsonRpcStdioTransport, McpError, McpNotification, McpPeerHandler, McpRequest, McpResponse,
    McpSessionGuard, McpSessionMeter, McpSessionRates, McpTransport, StreamableHttpTransport,
};
use parrot_orchestration_core::{
    EventKind, OrchestrationEvent, OrchestrationValue as Value, RunState,
};
use parrot_orchestration_runtime::{
    CheckpointStatus, CheckpointStore, DurableCommitRequest, DurableError, DurableNamespace,
    EventCursor, RunCheckpoint, RuntimeAtomicStore,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    ffi::OsStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

const FORMAT: &str = "mcp-session-ledger";

/// Host-issued identity. The namespace's run_id is a stable logical session ID.
#[derive(Clone)]
pub struct McpAccount {
    pub scope: DurableNamespace,
    pub principal: String,
    pub route: String,
    pub tariff_version: String,
    pub budget: UsageBudget,
    pub rates: McpSessionRates,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum McpAccountStatus {
    /// All remaining quota is reserved until close or verified reconciliation.
    Reserved,
    Settled,
    Exhausted,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct McpAccountRecord {
    pub binding: [u8; 32],
    pub operation_id: String,
    pub generation: u64,
    pub revision: u64,
    pub status: McpAccountStatus,
    /// Cumulative totals. While reserved, this is only a lower bound.
    pub totals: UsageTotals,
    pub receipt_id: Option<String>,
}

impl McpAccountRecord {
    /// Identity of the reservation, independent of cumulative meter updates.
    pub fn lookup_id(&self) -> Result<String, DurableError> {
        let key = encode(&(
            "parrot.mcp-lookup.v1",
            self.binding,
            &self.operation_id,
            self.generation,
        ))?;
        Ok(format!("{:x}", Sha256::digest(key)))
    }
}

/// Returned only after the authority has fenced the old connection and
/// authenticated the original billing receipt. No bearer material is persisted.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpSettlement {
    pub operation_id: String,
    pub binding: [u8; 32],
    pub generation: u64,
    pub receipt_id: String,
    pub cumulative: UsageTotals,
    pub exhausted: bool,
}

#[async_trait]
pub trait McpSettlementAuthority: Send + Sync {
    /// Read-only. Return None if the old owner may still issue calls or charges.
    async fn confirmed(
        &self,
        record: &McpAccountRecord,
    ) -> Result<Option<McpSettlement>, DurableError>;

    /// Expiring authorities must carry the authenticated UTC millisecond window
    /// to the atomic store. Existing authorities attest permanent ledger entries.
    async fn confirmed_with_validity(
        &self,
        record: &McpAccountRecord,
    ) -> Result<Option<(McpSettlement, Option<std::ops::Range<u64>>)>, DurableError> {
        Ok(self.confirmed(record).await?.map(|receipt| (receipt, None)))
    }
}

fn invalid() -> DurableError {
    DurableError::Store("invalid MCP usage record or binding".into())
}
fn unknown(operation_id: &str) -> DurableError {
    DurableError::Unknown {
        operation_id: operation_id.into(),
        reason: "unconfirmed MCP session settlement".into(),
    }
}

fn valid(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 256 && !s.chars().any(char::is_control)
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, DurableError> {
    serde_json::to_vec(value).map_err(|_| invalid())
}

fn monotone(old: UsageTotals, new: UsageTotals) -> bool {
    old.calls <= new.calls
        && old.input_tokens <= new.input_tokens
        && old.output_tokens <= new.output_tokens
        && old.bytes <= new.bytes
        && old.cost_micros <= new.cost_micros
}

pub struct McpSessionLedger<S> {
    store: Arc<S>,
    account: McpAccount,
    key: String,
    binding: [u8; 32],
}

impl<S: RuntimeAtomicStore + CheckpointStore + 'static> McpSessionLedger<S> {
    pub fn new(store: Arc<S>, account: McpAccount) -> Result<Self, DurableError> {
        let scope = &account.scope;
        if [
            &scope.application_id,
            &scope.runtime_id,
            &scope.tenant_id,
            &scope.run_id,
            &account.principal,
            &account.route,
            &account.tariff_version,
        ]
        .iter()
        .any(|s| !valid(s))
        {
            return Err(invalid());
        }
        let key = format!("mcp-usage-v1-{:x}", Sha256::digest(encode(scope)?));
        let binding = Sha256::digest(encode(&(
            FORMAT,
            1,
            scope,
            &account.principal,
            &account.route,
            &account.tariff_version,
            account.budget,
            account.rates.per_call_micros,
            account.rates.per_byte_micros,
        ))?)
        .into();
        Ok(Self {
            store,
            account,
            key,
            binding,
        })
    }

    fn validate(&self, record: &McpAccountRecord) -> Result<(), DurableError> {
        if record.binding != self.binding
            || record.generation == 0
            || record.generation > record.revision
            || Uuid::parse_str(&record.operation_id).is_err()
            || record
                .receipt_id
                .as_ref()
                .is_some_and(|s| !valid(s) || record.status == McpAccountStatus::Reserved)
            || (record.revision == record.generation && record.status != McpAccountStatus::Reserved)
        {
            return Err(invalid());
        }
        UsageTotals::default()
            .accumulate(self.account.budget, record.totals)
            .map_err(|_| invalid())
    }

    fn snapshot(
        &self,
        record: &McpAccountRecord,
    ) -> Result<(RunCheckpoint, OrchestrationEvent), DurableError> {
        self.validate(record)?;
        let bytes = encode(record)?;
        let hash = Sha256::digest(&bytes);
        let checkpoint = RunCheckpoint {
            admission: None,
            run_id: self.key.clone(),
            flow_id: FORMAT.into(),
            flow_version: 1,
            state: RunState {
                version: record.revision,
                ..RunState::new(Value::Bytes(bytes))
            },
            checkpoint_version: record.revision,
            fencing_token: record.generation,
            output: Some(Value::Bytes(hash.to_vec())),
            steps: 0,
            completed: false,
            input: None,
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: vec![],
            events: vec![],
            active_nodes: vec![],
            status: CheckpointStatus::InProgress,
        };
        let event = OrchestrationEvent {
            event_id: format!("mcp-usage-{hash:x}"),
            run_id: self.key.clone(),
            step_id: Some(record.operation_id.clone()),
            node_id: None,
            kind: if record.status == McpAccountStatus::Reserved {
                EventKind::CommandClaimed
            } else {
                EventKind::CommandSettled
            },
            payload: Some(checkpoint.state.value.clone()),
        };
        Ok((checkpoint, event))
    }

    pub async fn inspect(&self) -> Result<Option<McpAccountRecord>, DurableError> {
        let Some(cp) = self.store.load(&self.key).await? else {
            let first = self.store.read_from(&self.key, None, 1).await?;
            if !first.events.is_empty() || first.next.is_some() {
                return Err(invalid());
            }
            return Ok(None);
        };
        let Value::Bytes(bytes) = &cp.state.value else {
            return Err(invalid());
        };
        let record: McpAccountRecord = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        let (expected, event) = self.snapshot(&record)?;
        if cp != expected {
            return Err(invalid());
        }
        let cursor = EventCursor {
            run_id: self.key.clone(),
            offset: usize::try_from(record.revision - 1).map_err(|_| invalid())?,
        };
        // An old, valid checkpoint can match a prefix while hiding the next
        // reservation. A racing commit may require the caller to re-inspect.
        let page = self.store.read_from(&self.key, Some(&cursor), 2).await?;
        if page.events != [event] || page.next.is_some() {
            return Err(invalid());
        }
        Ok(Some(record))
    }

    async fn commit(&self, record: &McpAccountRecord) -> Result<(), DurableError> {
        self.commit_with_validity(record, None).await
    }

    async fn commit_with_validity(
        &self,
        record: &McpAccountRecord,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        let (checkpoint, event) = self.snapshot(record)?;
        let expected = record.revision - 1;
        let request = DurableCommitRequest {
            checkpoint,
            expected_checkpoint_version: expected,
            expected_event_sequence: expected,
            events: vec![event],
            effects: vec![],
            fencing_token: record.generation,
        };
        match self.store.commit_with_validity(request, validity).await {
            Ok(()) => Ok(()),
            Err(error) => match self.inspect().await {
                Ok(Some(actual)) if &actual == record => Ok(()),
                Ok(_) if matches!(error, DurableError::Conflict | DurableError::Fenced) => {
                    Err(error)
                }
                _ => Err(unknown(&record.operation_id)),
            },
        }
    }

    async fn claim(&self, expected: u64) -> Result<McpAccountRecord, DurableError> {
        let current = self.inspect().await?;
        if current.as_ref().map_or(0, |r| r.revision) != expected {
            return Err(DurableError::Conflict);
        }
        let totals = match current {
            None => UsageTotals::default(),
            Some(record) => match record.status {
                McpAccountStatus::Reserved => return Err(unknown(&record.operation_id)),
                McpAccountStatus::Exhausted => return Err(DurableError::Fenced),
                McpAccountStatus::Settled => record.totals,
            },
        };
        let generation = expected.checked_add(1).ok_or_else(invalid)?;
        let record = McpAccountRecord {
            binding: self.binding,
            operation_id: Uuid::new_v4().to_string(),
            generation,
            revision: generation,
            status: McpAccountStatus::Reserved,
            totals,
            receipt_id: None,
        };
        self.commit(&record).await?;
        Ok(record)
    }

    fn meter(&self, base: UsageTotals) -> McpSessionMeter {
        let cap = self.account.budget;
        McpSessionMeter::new(
            UsageBudget {
                max_calls: cap.max_calls - base.calls,
                max_bytes: cap.max_bytes - base.bytes,
                max_input_tokens: cap.max_input_tokens - base.input_tokens,
                max_output_tokens: cap.max_output_tokens - base.output_tokens,
                max_cost_micros: cap.max_cost_micros - base.cost_micros,
            },
            self.account.rates,
        )
    }

    /// The account route is the configured endpoint. Supply fresh credentials
    /// for the same authenticated principal after each settlement.
    pub async fn open_http(
        self: &Arc<Self>,
        expected: u64,
        token: Option<String>,
        handler: Option<Arc<dyn McpPeerHandler>>,
    ) -> Result<LedgerTransport<S>, DurableError> {
        self.http_session(expected, token, handler, false).await
    }

    /// Supply an opaque billing identity on every HTTP exchange with an
    /// authenticated gateway, including initialization and session close.
    /// Even a clean close returns OutcomeUnknown until the host reconciles
    /// the original operation through an independent settlement authority.
    pub async fn open_billing_http(
        self: &Arc<Self>,
        expected: u64,
        token: String,
        handler: Option<Arc<dyn McpPeerHandler>>,
    ) -> Result<LedgerTransport<S>, DurableError> {
        if self.account.route.contains('?') {
            return Err(invalid());
        }
        self.http_session(expected, Some(token), handler, true)
            .await
    }

    async fn http_session(
        self: &Arc<Self>,
        expected: u64,
        token: Option<String>,
        handler: Option<Arc<dyn McpPeerHandler>>,
        billing: bool,
    ) -> Result<LedgerTransport<S>, DurableError> {
        let mut http =
            StreamableHttpTransport::new(&self.account.route, token).map_err(|_| invalid())?;
        if let Some(handler) = handler {
            http = http.with_handler(handler);
        }
        let record = self.claim(expected).await?;
        if billing {
            http = http
                .with_receipt_id(record.lookup_id()?)
                .map_err(|_| unknown(&record.operation_id))?;
        }
        let meter = self.meter(record.totals);
        let owner = LedgerOwner::new(self.clone(), record);
        let http = http
            .with_session_guard(owner.clone())
            .with_session_meter(meter.clone());
        Ok(LedgerTransport::new(
            owner,
            meter,
            Box::new(http),
            if billing {
                Connection::BillingHttp
            } else {
                Connection::Http
            },
        ))
    }

    /// The host binds the executable and its arguments to the account route.
    pub async fn open_stdio(
        self: &Arc<Self>,
        expected: u64,
        program: impl AsRef<OsStr>,
        args: &[&str],
        handler: Option<Arc<dyn McpPeerHandler>>,
    ) -> Result<LedgerTransport<S>, DurableError> {
        let record = self.claim(expected).await?;
        let meter = self.meter(record.totals);
        let operation = record.operation_id.clone();
        let owner = LedgerOwner::new(self.clone(), record);
        let transport = JsonRpcStdioTransport::spawn_guarded(
            program,
            args,
            handler,
            meter.clone(),
            owner.clone(),
        )
        .await
        .map_err(|_| unknown(&operation))?;
        Ok(LedgerTransport::new(
            owner,
            meter,
            Box::new(transport),
            Connection::Stdio,
        ))
    }

    /// Repeated resolution of the same terminal operation is read-only.
    /// An unverifiable result keeps the entire reservation outstanding.
    pub async fn reconcile(
        &self,
        operation: &str,
        authority: &dyn McpSettlementAuthority,
    ) -> Result<McpAccountRecord, DurableError> {
        let mut record = self.inspect().await?.ok_or_else(invalid)?;
        if record.operation_id != operation {
            return Err(DurableError::Fenced);
        }
        if record.status != McpAccountStatus::Reserved {
            return Ok(record);
        }
        let (receipt, validity) = authority
            .confirmed_with_validity(&record)
            .await?
            .ok_or_else(|| unknown(operation))?;
        if receipt.operation_id != record.operation_id
            || receipt.binding != record.binding
            || receipt.generation != record.generation
            || !monotone(record.totals, receipt.cumulative)
        {
            return Err(invalid());
        }
        record.totals = receipt.cumulative;
        record.status = if receipt.exhausted {
            McpAccountStatus::Exhausted
        } else {
            McpAccountStatus::Settled
        };
        record.receipt_id = Some(receipt.receipt_id);
        record.revision = record.revision.checked_add(1).ok_or_else(invalid)?;
        self.commit_with_validity(&record, validity).await?;
        Ok(record)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Connection {
    Stdio,
    Http,
    BillingHttp,
}

/// Use with McpSession. Explicit close waits for requests and freezes the
/// meter. Dropping the transport intentionally leaves a reservation behind.
pub struct LedgerTransport<S> {
    owner: Arc<LedgerOwner<S>>,
    inner: Box<dyn McpTransport>,
    meter: McpSessionMeter,
    closed: RwLock<bool>,
    connection: Connection,
}

struct LedgerOwner<S> {
    ledger: Arc<McpSessionLedger<S>>,
    base: UsageTotals,
    current: Mutex<McpAccountRecord>,
    uncertain: AtomicBool,
}

impl<S> LedgerOwner<S> {
    fn new(ledger: Arc<McpSessionLedger<S>>, record: McpAccountRecord) -> Arc<Self> {
        Arc::new(Self {
            ledger,
            base: record.totals,
            current: Mutex::new(record),
            uncertain: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl<S: RuntimeAtomicStore + CheckpointStore + 'static> McpSessionGuard for LedgerOwner<S> {
    async fn check(&self) -> Result<(), McpError> {
        let current = self.current.lock().await;
        if self.uncertain.load(Ordering::Acquire)
            || !matches!(self.ledger.inspect().await, Ok(Some(record)) if record == *current)
            || self.uncertain.load(Ordering::Acquire)
        {
            self.uncertain.store(true, Ordering::Release);
            return Err(McpError::OutcomeUnknown);
        }
        Ok(())
    }
}

struct Attempt<'a> {
    uncertain: &'a AtomicBool,
    done: bool,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.uncertain.store(true, Ordering::Release);
        }
    }
}

impl<S: RuntimeAtomicStore + CheckpointStore + 'static> LedgerTransport<S> {
    fn new(
        owner: Arc<LedgerOwner<S>>,
        meter: McpSessionMeter,
        inner: Box<dyn McpTransport>,
        connection: Connection,
    ) -> Self {
        Self {
            owner,
            inner,
            meter,
            closed: RwLock::new(false),
            connection,
        }
    }

    async fn flush(&self, finish: bool) -> Result<(), McpError> {
        let mut current = self.owner.current.lock().await;
        let mut next = current.clone();
        let mut totals = self.owner.base;
        totals
            .accumulate(self.owner.ledger.account.budget, self.meter.totals())
            .map_err(|_| McpError::OutcomeUnknown)?;
        next.totals = totals;
        if finish {
            next.status = if self.meter.failure().is_some() {
                McpAccountStatus::Exhausted
            } else {
                McpAccountStatus::Settled
            };
        }
        if next == *current {
            if self
                .owner
                .ledger
                .inspect()
                .await
                .map_err(|_| McpError::OutcomeUnknown)?
                .as_ref()
                != Some(&next)
            {
                return Err(McpError::OutcomeUnknown);
            }
            return Ok(());
        }
        next.revision = next
            .revision
            .checked_add(1)
            .ok_or(McpError::OutcomeUnknown)?;
        self.owner
            .ledger
            .commit(&next)
            .await
            .map_err(|_| McpError::OutcomeUnknown)?;
        *current = next;
        Ok(())
    }

    async fn run<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, McpError>>,
    ) -> Result<T, McpError> {
        let closed = self.closed.read().await;
        if *closed {
            return Err(McpError::NotInitialized);
        }
        self.owner.check().await?;
        let mut attempt = Attempt {
            uncertain: &self.owner.uncertain,
            done: false,
        };
        let result = work.await;
        self.flush(false).await?;
        attempt.done = !matches!(
            result,
            Err(McpError::OutcomeUnknown | McpError::Disconnected)
        );
        result
    }
}

#[async_trait]
impl<S: RuntimeAtomicStore + CheckpointStore + 'static> McpTransport for LedgerTransport<S> {
    async fn request(&self, request: McpRequest) -> Result<McpResponse, McpError> {
        self.run(self.inner.request(request)).await
    }
    async fn notify(&self, notification: McpNotification) -> Result<(), McpError> {
        self.run(self.inner.notify(notification)).await
    }
    async fn reconnect(&self) -> Result<(), McpError> {
        self.run(self.inner.reconnect()).await
    }
    async fn close(&self) -> Result<(), McpError> {
        let mut closed = self.closed.write().await;
        if *closed {
            return if self.owner.current.lock().await.status == McpAccountStatus::Reserved {
                Err(McpError::OutcomeUnknown)
            } else {
                Ok(())
            };
        }
        *closed = true;
        // HTTP close can send DELETE. A stale or uncertain owner must not
        // touch a remote session. Always reap a locally owned stdio child.
        let result = if self.connection == Connection::Stdio || self.owner.check().await.is_ok() {
            self.inner.close().await
        } else {
            Err(McpError::OutcomeUnknown)
        };
        self.meter.seal();
        let settled = self.connection != Connection::BillingHttp
            && result.is_ok()
            && !self.owner.uncertain.load(Ordering::Acquire);
        self.flush(settled).await?;
        if settled {
            Ok(())
        } else {
            Err(McpError::OutcomeUnknown)
        }
    }
}
