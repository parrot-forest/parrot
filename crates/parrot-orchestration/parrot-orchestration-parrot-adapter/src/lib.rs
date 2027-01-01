//! Optional Parrot Actor Runtime integration for orchestration nodes.

use async_trait::async_trait;
use parrot_api::address::ActorRef;
use parrot_api::errors::ActorError;
use parrot_api::types::BoxedActorRef;
use parrot_orchestration_core::{
    MediaReference, MediaValue, NodeContext, NodeFailure, NodeOutcome, NodeSpec, OrchestrationValue,
};
use parrot_orchestration_runtime::{CancellationHandle, NodeError, NodeExecutor, ResourceCost};
use parrot_orchestration_runtime::{ResolutionProof, RuntimeError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

mod attempt;
pub use attempt::{
    ActorAttemptCommand, ActorAttemptId, ActorAttemptPolicy, ActorAttemptReply, ActorAttemptResult,
    ActorAttemptServer, ActorAttemptStatus, ActorAttemptTicket,
};
mod deadline;
mod managed;
use deadline::CallDeadline;
mod profile;
mod trace;
pub use managed::{
    ActorRuntimeError, ActorRuntimeHandle, ActorRuntimeHealth, ActorRuntimePhase,
    ActorRuntimeRegistry, ManagedActorNode,
};
pub use profile::DedicatedActorConfig;
pub use trace::trace_execution;
mod stream;
#[cfg(feature = "remote")]
pub use stream::credit::{ActorStreamEndpoint, ActorStreamGrant, ActorStreamWindow};
mod tell;
pub use stream::journal::{
    ActorStreamJournal, ActorStreamManifest, ActorStreamOutcome, ActorStreamProgress,
    ActorStreamReceipt, ActorStreamRecovery, ActorStreamRecoveryError, ActorStreamRetention,
    JournaledStreamSink,
};
pub use stream::{
    ActorStreamCommand, ActorStreamFrame, ActorStreamId, ActorStreamItem, ActorStreamServer,
    ChannelStreamSink,
};
pub use tell::{ActorTellClaim, ActorTellJournal, ActorTellOutcome, ActorTellReceipt};

#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_orchestration::ActorNodeRequest#v1")
)]
pub struct ActorNodeRequest {
    pub application_id: String,
    pub flow_version: u64,
    pub run_id: String,
    pub node_id: String,
    pub step_id: String,
    pub attempt: u32,
    /// Stable operation identity for this node invocation. It intentionally
    /// excludes `attempt` so a retry can be reconciled instead of duplicating
    /// an admitted side effect.
    pub operation_id: String,
    /// Tenant and application scoped idempotency key for actor-side dedupe.
    pub idempotency_key: String,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub tenant_id: String,
    pub deadline_unix_ms: Option<u64>,
    pub metadata: parrot_orchestration_core::Metadata,
    pub capabilities: parrot_orchestration_core::CapabilitySet,
    pub budget: parrot_orchestration_core::BudgetSnapshot,
    pub input: OrchestrationValue,
}

// Bincode's serde adapter deliberately rejects serde's internally-tagged
// enums. OrchestrationValue keeps that JSON shape for the public contract, so
// remote Actor messages use this explicit binary-safe projection instead of
// changing the core representation or treating JSON as authoritative Datum.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum RemoteValue {
    Null,
    Bool(bool),
    Integer(i64),
    Number(f64),
    Text(String),
    Bytes(Vec<u8>),
    Media(RemoteMediaValue),
    List(Vec<Self>),
    Map(BTreeMap<String, Self>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct RemoteMediaValue {
    media_type: String,
    uri: Option<String>,
    bytes: Option<Vec<u8>>,
    reference: Option<RemoteMediaReference>,
    metadata: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct RemoteMediaReference {
    namespace: String,
    key: String,
}

impl From<&OrchestrationValue> for RemoteValue {
    fn from(value: &OrchestrationValue) -> Self {
        match value {
            OrchestrationValue::Null => Self::Null,
            OrchestrationValue::Bool(value) => Self::Bool(*value),
            OrchestrationValue::Integer(value) => Self::Integer(*value),
            OrchestrationValue::Number(value) => Self::Number(*value),
            OrchestrationValue::Text(value) => Self::Text(value.clone()),
            OrchestrationValue::Bytes(value) => Self::Bytes(value.clone()),
            OrchestrationValue::Media(value) => Self::Media(RemoteMediaValue {
                media_type: value.media_type.clone(),
                uri: value.uri.clone(),
                bytes: value.bytes.clone(),
                reference: value
                    .reference
                    .as_ref()
                    .map(|reference| RemoteMediaReference {
                        namespace: reference.namespace.clone(),
                        key: reference.key.clone(),
                    }),
                metadata: value.metadata.clone(),
            }),
            OrchestrationValue::List(values) => {
                Self::List(values.iter().map(RemoteValue::from).collect())
            }
            OrchestrationValue::Map(values) => Self::Map(
                values
                    .iter()
                    .map(|(key, value)| (key.clone(), RemoteValue::from(value)))
                    .collect(),
            ),
        }
    }
}

impl From<RemoteValue> for OrchestrationValue {
    fn from(value: RemoteValue) -> Self {
        match value {
            RemoteValue::Null => Self::Null,
            RemoteValue::Bool(value) => Self::Bool(value),
            RemoteValue::Integer(value) => Self::Integer(value),
            RemoteValue::Number(value) => Self::Number(value),
            RemoteValue::Text(value) => Self::Text(value),
            RemoteValue::Bytes(value) => Self::Bytes(value),
            RemoteValue::Media(value) => Self::Media(MediaValue {
                media_type: value.media_type,
                uri: value.uri,
                bytes: value.bytes,
                reference: value.reference.map(|reference| MediaReference {
                    namespace: reference.namespace,
                    key: reference.key,
                }),
                metadata: value.metadata,
            }),
            RemoteValue::List(values) => Self::List(values.into_iter().map(Into::into).collect()),
            RemoteValue::Map(values) => Self::Map(
                values
                    .into_iter()
                    .map(|(key, value)| (key, value.into()))
                    .collect(),
            ),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct ActorNodeRequestWire {
    application_id: String,
    flow_version: u64,
    run_id: String,
    node_id: String,
    step_id: String,
    attempt: u32,
    #[serde(default)]
    operation_id: String,
    #[serde(default)]
    idempotency_key: String,
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    tenant_id: String,
    deadline_unix_ms: Option<u64>,
    metadata: BTreeMap<String, RemoteValue>,
    capabilities: parrot_orchestration_core::CapabilitySet,
    budget: parrot_orchestration_core::BudgetSnapshot,
    input: RemoteValue,
}

impl From<&ActorNodeRequest> for ActorNodeRequestWire {
    fn from(request: &ActorNodeRequest) -> Self {
        Self {
            application_id: request.application_id.clone(),
            flow_version: request.flow_version,
            run_id: request.run_id.clone(),
            node_id: request.node_id.clone(),
            step_id: request.step_id.clone(),
            attempt: request.attempt,
            operation_id: request.operation_id.clone(),
            idempotency_key: request.idempotency_key.clone(),
            trace_id: request.trace_id.clone(),
            span_id: request.span_id.clone(),
            parent_span_id: request.parent_span_id.clone(),
            tenant_id: request.tenant_id.clone(),
            deadline_unix_ms: request.deadline_unix_ms,
            metadata: request
                .metadata
                .iter()
                .map(|(key, value)| (key.clone(), RemoteValue::from(value)))
                .collect(),
            capabilities: request.capabilities.clone(),
            budget: request.budget.clone(),
            input: RemoteValue::from(&request.input),
        }
    }
}

impl From<ActorNodeRequestWire> for ActorNodeRequest {
    fn from(request: ActorNodeRequestWire) -> Self {
        Self {
            application_id: request.application_id,
            flow_version: request.flow_version,
            run_id: request.run_id,
            node_id: request.node_id,
            step_id: request.step_id,
            attempt: request.attempt,
            operation_id: request.operation_id,
            idempotency_key: request.idempotency_key,
            trace_id: request.trace_id,
            span_id: request.span_id,
            parent_span_id: request.parent_span_id,
            tenant_id: request.tenant_id,
            deadline_unix_ms: request.deadline_unix_ms,
            metadata: request
                .metadata
                .into_iter()
                .map(|(key, value)| (key, value.into()))
                .collect(),
            capabilities: request.capabilities,
            budget: request.budget,
            input: request.input.into(),
        }
    }
}

impl Serialize for ActorNodeRequest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        ActorNodeRequestWire::from(self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ActorNodeRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        ActorNodeRequestWire::deserialize(deserializer).map(Into::into)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_orchestration::ActorNodeResponse#v1")
)]
pub struct ActorNodeResponse {
    #[serde(with = "reply_value")]
    pub output: OrchestrationValue,
}

impl parrot_api::Message for ActorNodeResponse {
    type Result = ();
}

mod reply_value {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        value: &OrchestrationValue,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            value.serialize(serializer)
        } else {
            RemoteValue::from(value).serialize(serializer)
        }
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<OrchestrationValue, D::Error> {
        if deserializer.is_human_readable() {
            OrchestrationValue::deserialize(deserializer)
        } else {
            RemoteValue::deserialize(deserializer).map(Into::into)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActorNodeStreamResponse {
    pub chunks: Vec<OrchestrationValue>,
    pub final_output: Option<OrchestrationValue>,
}

/// Backpressure-aware sink for stream node output.
///
/// Actor replies are still carried by the Parrot message contract. When a
/// stream response is received, the adapter forwards each chunk through this
/// sink in order and awaits every call before accepting the next chunk. This
/// keeps the orchestration boundary independent from a particular transport
/// while allowing hosts to connect a bounded channel, websocket, or durable
/// stream writer. A sink must treat `cancel` as terminal for the operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StreamChunk {
    pub request_id: String,
    pub sequence: u64,
    pub content: OrchestrationValue,
    pub is_final: bool,
}

#[async_trait]
pub trait StreamSink: Send + Sync {
    async fn send(&self, chunk: StreamChunk) -> Result<(), StreamSinkError>;

    async fn close(&self) -> Result<(), StreamSinkError> {
        Ok(())
    }

    async fn cancel(&self, _reason: &str) {}
}

#[derive(Debug, thiserror::Error)]
pub enum StreamSinkError {
    #[error("stream sink rejected output: {0}")]
    Rejected(String),
    #[error("stream sink failed transiently: {0}")]
    Retryable(String),
}

/// Optional cooperative cancellation command. Actors that support remote
/// cancellation can handle this message and stop the admitted operation. A
/// caller cancellation still returns immediately even when the remote actor
/// does not implement the command, preserving the explicit Unknown boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "remote",
    derive(parrot_api_derive::RemoteMessage),
    remote(key = "bin:parrot_orchestration::ActorCancelRequest#v1")
)]
pub struct ActorCancelRequest {
    pub operation_id: String,
    pub reason: String,
}

impl parrot_api::Message for ActorNodeRequest {
    type Result = ActorNodeResponse;
}

impl parrot_api::Message for ActorCancelRequest {
    type Result = ();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryReceiptStatus {
    Accepted,
    Completed,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryReceipt {
    pub operation_id: String,
    pub status: DeliveryReceiptStatus,
    pub detail: Option<String>,
}

/// A host-provided tell completion path. The core ActorRef `deliver` contract
/// only confirms mailbox admission. Remote adapters can implement this trait
/// with a protocol receipt that confirms handler completion. A missing or
/// timed-out receipt must be returned as `Unknown`, never guessed as success.
#[async_trait]
pub trait DeliveryReceiptProvider: Send + Sync {
    async fn deliver_with_receipt(
        &self,
        actor: &dyn ActorRef,
        request: ActorNodeRequest,
        timeout: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError>;
}

/// Completion-receipt provider for the repository's remote wire actor.
///
/// This is deliberately feature-gated because the generic actor adapter must
/// remain usable without pulling the remote transport into every embedding
/// application. `RemoteActorRef::deliver_with_ack` only returns success after
/// the peer handler has emitted the negotiated completion receipt. A timeout
/// or connection loss is therefore surfaced as an uncertain delivery and is
/// never converted into a successful tell.
#[cfg(feature = "remote")]
pub struct RemoteDeliveryReceiptProvider {
    remote: parrot_remote::RemoteActorRef,
}

#[cfg(feature = "remote")]
impl RemoteDeliveryReceiptProvider {
    pub fn new(remote: parrot_remote::RemoteActorRef) -> Self {
        Self { remote }
    }

    pub fn remote(&self) -> &parrot_remote::RemoteActorRef {
        &self.remote
    }
}

#[cfg(feature = "remote")]
#[async_trait]
impl DeliveryReceiptProvider for RemoteDeliveryReceiptProvider {
    async fn deliver_with_receipt(
        &self,
        actor: &dyn ActorRef,
        request: ActorNodeRequest,
        timeout: Option<Duration>,
    ) -> Result<DeliveryReceipt, ActorAdapterError> {
        if actor.path() != self.remote.path() {
            return Err(ActorAdapterError::Request(
                "remote receipt provider was used with a different actor path".into(),
            ));
        }
        let timeout = timeout.unwrap_or(Duration::from_secs(30));
        if timeout.is_zero() {
            return Err(ActorAdapterError::Timeout);
        }
        let operation_id = request.operation_id.clone();
        match self
            .remote
            .deliver_with_ack(Box::new(request), timeout)
            .await
        {
            Ok(()) => Ok(DeliveryReceipt {
                operation_id,
                status: DeliveryReceiptStatus::Completed,
                detail: Some("remote completion receipt received".into()),
            }),
            Err(ActorError::Timeout | ActorError::TimeoutDetail(_)) => {
                Err(ActorAdapterError::Timeout)
            }
            Err(error) => match classify_actor_error(&error) {
                ActorFailureCode::MailboxFull => {
                    Err(ActorAdapterError::MailboxFull(error.to_string()))
                }
                ActorFailureCode::MailboxClosed => {
                    Err(ActorAdapterError::MailboxClosed(error.to_string()))
                }
                ActorFailureCode::Timeout => Err(ActorAdapterError::Timeout),
                ActorFailureCode::Unknown => Err(ActorAdapterError::Unknown(error.to_string())),
                ActorFailureCode::Request => Err(ActorAdapterError::Request(error.to_string())),
            },
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ActorAdapterError {
    #[error("actor request failed: {0}")]
    Request(String),
    #[error("actor mailbox is full or applying backpressure: {0}")]
    MailboxFull(String),
    #[error("actor mailbox is closed: {0}")]
    MailboxClosed(String),
    #[error("actor request timed out")]
    Timeout,
    #[error("actor request completion is unknown: {0}")]
    Unknown(String),
    #[error("actor request was cancelled")]
    Cancelled,
    #[error("actor response type mismatch")]
    ResponseType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorCallMode {
    Ask,
    Tell,
    Stream,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorFailureCode {
    MailboxFull,
    MailboxClosed,
    Timeout,
    Unknown,
    Request,
}

fn is_ambiguous_actor_error(error: &ActorError) -> bool {
    match error {
        ActorError::InternalError(message) => {
            let message = message.to_ascii_lowercase();
            message.contains("remote connection lost")
                || message.contains("connection lost")
                || message.contains("remote link") && message.contains("unavailable")
        }
        ActorError::Other(error) => {
            let message = error.to_string().to_ascii_lowercase();
            message.contains("connection lost") || message.contains("remote link")
        }
        _ => false,
    }
}

#[derive(Clone)]
enum ReceiptSource {
    Explicit(Arc<dyn DeliveryReceiptProvider>),
    #[cfg(feature = "remote")]
    Remote(Arc<RemoteDeliveryReceiptProvider>),
}

impl ReceiptSource {
    fn provider(&self) -> &dyn DeliveryReceiptProvider {
        match self {
            Self::Explicit(provider) => provider.as_ref(),
            #[cfg(feature = "remote")]
            Self::Remote(provider) => provider.as_ref(),
        }
    }
}

pub struct ActorNodeAdapter {
    #[cfg(feature = "remote")]
    receive_window: Option<ActorStreamWindow>,
    stream_value_limits: Option<parrot_orchestration_core::ValueLimits>,
    #[cfg(feature = "remote")]
    stream_hop_budget: bool,
    attempt_policy: Option<ActorAttemptPolicy>,
    actor: BoxedActorRef,
    timeout: Option<Duration>,
    cleanup_timeout: Duration,
    #[cfg(feature = "remote")]
    confirm_cancel: bool,
    mode: ActorCallMode,
    receipt_provider: Option<ReceiptSource>,
    stream_sink: Option<Arc<dyn StreamSink>>,
    incremental: Option<Arc<stream::SinkFactory>>,
    durable: Option<stream::journal::Subscription>,
    tell_journal: Option<ActorTellJournal>,
}

impl Clone for ActorNodeAdapter {
    fn clone(&self) -> Self {
        Self {
            #[cfg(feature = "remote")]
            receive_window: self.receive_window.clone(),
            stream_value_limits: self.stream_value_limits,
            #[cfg(feature = "remote")]
            stream_hop_budget: self.stream_hop_budget,
            attempt_policy: self.attempt_policy.clone(),
            actor: self.actor.clone_boxed(),
            timeout: self.timeout,
            cleanup_timeout: self.cleanup_timeout,
            #[cfg(feature = "remote")]
            confirm_cancel: self.confirm_cancel,
            mode: self.mode,
            receipt_provider: self.receipt_provider.clone(),
            stream_sink: self.stream_sink.clone(),
            incremental: self.incremental.clone(),
            durable: self.durable.clone(),
            tell_journal: self.tell_journal.clone(),
        }
    }
}

impl ActorNodeAdapter {
    pub fn new(actor: BoxedActorRef) -> Self {
        Self {
            #[cfg(feature = "remote")]
            receive_window: None,
            stream_value_limits: None,
            #[cfg(feature = "remote")]
            stream_hop_budget: false,
            attempt_policy: None,
            actor,
            timeout: None,
            cleanup_timeout: Duration::from_millis(50),
            #[cfg(feature = "remote")]
            confirm_cancel: false,
            mode: ActorCallMode::Ask,
            receipt_provider: None,
            stream_sink: None,
            incremental: None,
            durable: None,
            tell_journal: None,
        }
    }

    /// Cap the whole exchange, including admission, receipt and stream delivery.
    /// The shorter of this cap, the node timeout, the absolute parent deadline
    /// and the remaining parent budget wins. An all-zero default snapshot
    /// supports legacy standalone callers. A configured zero limit expires
    /// immediately. After a timeout, reconcile the original operation ID.
    ///
    /// ```rust
    /// use parrot_orchestration_core::{BudgetSnapshot, NodeContext, NodeOutcome, NodeSpec};
    /// use parrot_orchestration_parrot_adapter::ActorNodeAdapter;
    /// use parrot_orchestration_runtime::{NodeError, NodeExecutor};
    /// use std::time::Duration;
    ///
    /// async fn invoke(adapter: ActorNodeAdapter, node: &NodeSpec, ctx: NodeContext)
    ///     -> Result<NodeOutcome, NodeError>
    /// {
    ///     adapter.with_timeout(Duration::from_secs(1)).execute(node, ctx).await
    /// }
    ///
    /// // A context carrying this snapshot allows at most another 10 ms.
    /// let mut budget = BudgetSnapshot::new(5, 100);
    /// budget.consumed_wall_time_ms = 90;
    /// assert_eq!(budget.max_wall_time_ms - budget.consumed_wall_time_ms, 10);
    /// ```
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Bound cooperative cancellation and journal withdrawal after the
    /// original deadline. Defaults to 50 ms. This never permits more business
    /// work or establishes the outcome of the original operation.
    pub fn with_cleanup_timeout(mut self, timeout: Duration) -> Self {
        self.cleanup_timeout = timeout;
        self
    }

    /// Remote Tell only. The target must accept ActorCancelRequest via send.
    /// Allow a bounded completion exchange before shutting down the caller.
    /// A missing cancellation reply leaves the original outcome unknown.
    #[cfg(feature = "remote")]
    pub fn with_cancel_delivery_receipt(mut self) -> Self {
        self.confirm_cancel = true;
        self
    }

    pub fn call_mode(&self) -> ActorCallMode {
        self.mode
    }

    pub fn with_tell(mut self) -> Self {
        self.durable = None;
        self.incremental = None;
        self.mode = ActorCallMode::Tell;
        self
    }

    pub fn with_stream(mut self) -> Self {
        self.tell_journal = None;
        self.durable = None;
        self.incremental = None;
        self.mode = ActorCallMode::Stream;
        self
    }

    pub fn with_delivery_receipt(mut self, provider: Arc<dyn DeliveryReceiptProvider>) -> Self {
        self.receipt_provider = Some(ReceiptSource::Explicit(provider));
        self
    }

    #[cfg(feature = "remote")]
    fn with_remote_receipt(mut self, remote: parrot_remote::RemoteActorRef) -> Self {
        self.receipt_provider = Some(ReceiptSource::Remote(Arc::new(
            RemoteDeliveryReceiptProvider::new(remote),
        )));
        self
    }

    /// Attaches a host-owned sink for `with_stream()` responses. The sink is
    /// awaited for every chunk, so a bounded implementation naturally applies
    /// backpressure to the adapter. Without a sink, stream output retains the
    /// existing aggregate `List`/`final_output` behavior.
    pub fn with_stream_sink(mut self, sink: Arc<dyn StreamSink>) -> Self {
        self.durable = None;
        self.incremental = None;
        self.stream_sink = Some(sink);
        self
    }

    /// Builds a tell adapter backed by the repository remote wire actor. The
    /// completion receipt is required, so an accepted mailbox delivery is not
    /// reported as a completed orchestration node.
    #[cfg(feature = "remote")]
    pub fn remote_tell(remote: parrot_remote::RemoteActorRef) -> Self {
        Self::new(Box::new(remote.clone()))
            .with_tell()
            .with_remote_receipt(remote)
    }
}

pub fn classify_actor_error(error: &ActorError) -> ActorFailureCode {
    // Only classify the engine's documented admission error as transient.
    // Application handler text is otherwise terminal and must not silently
    // turn into a workflow retry because it happens to mention "full".
    if matches!(
        error,
        ActorError::MessageHandlingError(message)
            if message.eq_ignore_ascii_case("Actix mailbox is full")
                || message.eq_ignore_ascii_case("mailbox is full")
                || message.eq_ignore_ascii_case("mailbox capacity exhausted")
    ) {
        return ActorFailureCode::MailboxFull;
    }
    match error {
        ActorError::Timeout | ActorError::TimeoutDetail(_) => ActorFailureCode::Timeout,
        error if is_ambiguous_actor_error(error) => ActorFailureCode::Unknown,
        ActorError::Stopped => ActorFailureCode::MailboxClosed,
        ActorError::ActorNotFound(_)
        | ActorError::MessageHandlingError(_)
        | ActorError::Panic(_)
        | ActorError::InitializationError(_)
        | ActorError::InternalError(_)
        | ActorError::ProcessMessageError(_)
        | ActorError::ReplyChannelError(_)
        | ActorError::Other(_) => ActorFailureCode::Request,
    }
}

fn map_actor_error(error: ActorError) -> NodeError {
    let raw = error.to_string();
    match classify_actor_error(&error) {
        ActorFailureCode::MailboxFull => {
            NodeError::Failed(ActorAdapterError::MailboxFull(raw).to_string())
        }
        ActorFailureCode::Timeout => NodeError::Failed(ActorAdapterError::Timeout.to_string()),
        ActorFailureCode::Unknown => {
            NodeError::Failed(ActorAdapterError::Unknown(error.to_string()).to_string())
        }
        ActorFailureCode::MailboxClosed => {
            NodeError::NonRetryable(ActorAdapterError::MailboxClosed(raw).to_string())
        }
        ActorFailureCode::Request => {
            NodeError::NonRetryable(ActorAdapterError::Request(raw).to_string())
        }
    }
}

fn classify_tell_delivery(
    operation_id: String,
    result: Result<(), ActorError>,
) -> Result<Option<NodeOutcome>, NodeError> {
    match result {
        Ok(()) => Ok(None),
        Err(ActorError::Timeout) => Ok(Some(NodeOutcome::Unknown {
            operation_id,
            reason: "actor tell delivery timed out".into(),
        })),
        Err(ActorError::TimeoutDetail(reason)) => Ok(Some(NodeOutcome::Unknown {
            operation_id,
            reason: format!("actor tell delivery timed out: {reason}"),
        })),
        Err(error) if is_ambiguous_actor_error(&error) => Ok(Some(NodeOutcome::Unknown {
            operation_id,
            reason: error.to_string(),
        })),
        Err(error) => Err(map_actor_error(error)),
    }
}

// The runtime can drop an admitted call before its own timeout/cancellation
// path runs. Transfer ownership of just the bounded cancellation delivery.
struct PendingExchange<'a> {
    adapter: &'a ActorNodeAdapter,
    operation_id: Option<String>,
    offered: Option<tell::Binding>,
    replied: &'a AtomicBool,
}

impl PendingExchange<'_> {
    fn cancel(&mut self, reason: &'static str) -> Option<tokio::task::JoinHandle<()>> {
        let operation_id = self.operation_id.take()?;
        let notify = !self.replied.load(Ordering::Relaxed);
        if !notify && self.adapter.mode != ActorCallMode::Stream {
            return None;
        }
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let adapter = self.adapter.clone();
        let offered = self.offered.take();
        Some(runtime.spawn(async move {
            let withdraw = async {
                if let (Some(journal), Some(binding)) = (&adapter.tell_journal, offered) {
                    let _ =
                        tokio::time::timeout(adapter.cleanup_timeout, journal.withdraw(binding))
                            .await;
                }
            };
            tokio::join!(
                withdraw,
                adapter.cancel_operation(notify.then_some(operation_id), reason)
            );
        }))
    }
}

impl Drop for PendingExchange<'_> {
    fn drop(&mut self) {
        drop(self.cancel("actor exchange interrupted"));
    }
}

#[async_trait]
impl NodeExecutor for ActorNodeAdapter {
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        if let Some(journal) = &self.tell_journal {
            return journal.resolution_proof(node, ctx, operation).await;
        }
        let Some(subscription) = &self.durable else {
            return Ok(ResolutionProof::External);
        };
        ActorStreamRecovery {
            actor: self.actor.path(),
            subscription: subscription.clone(),
        }
        .resolution_proof(node, ctx, operation)
        .await
    }

    async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
    ) -> Result<Option<NodeOutcome>, RuntimeError> {
        if let Some(journal) = &self.tell_journal {
            return journal.recover_attempt(node, ctx).await;
        }
        let Some(subscription) = &self.durable else {
            return Ok(None);
        };
        ActorStreamRecovery {
            actor: self.actor.path(),
            subscription: subscription.clone(),
        }
        .recover_attempt(node, ctx)
        .await
    }

    fn reservation(&self, _node: &NodeSpec, _context: &NodeContext) -> ResourceCost {
        ResourceCost {
            external_calls: 1,
            ..Default::default()
        }
    }

    fn interrupted_operation_id(&self, _node: &NodeSpec, context: &NodeContext) -> Option<String> {
        Some(format!("{}:{}", context.run_id, context.step_id))
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_inner(
            node,
            context,
            &AtomicBool::new(false),
            &CancellationHandle::new(),
        )
        .await
    }

    async fn execute_with_cancel(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        if cancellation.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        use parrot_orchestration_runtime::observation::{observe, Outcome};
        // Keep the full exchange out of both the observer and dispatcher
        // futures on a nested, inline runtime worker.
        observe(
            "orchestration.actor",
            Box::pin(self.execute_inner(node, context, &AtomicBool::new(false), cancellation)),
            |r| match r {
                Ok(outcome) => Outcome::node(outcome),
                Err(NodeError::Cancelled) => Outcome::Cancelled,
                Err(_) => Outcome::Failed,
            },
        )
        .await
    }
}

impl ActorNodeAdapter {
    // The cleanup budget is separate from admission. A stalled sink must
    // never prevent the actor from receiving cooperative cancellation.
    async fn cancel_operation(&self, operation_id: Option<String>, reason: &str) {
        let notify = async {
            if let Some(operation_id) = operation_id {
                let cancel = Box::new(ActorCancelRequest {
                    operation_id,
                    reason: reason.into(),
                });
                // A one-way send can still be queued when the source shuts
                // down. A remote Tell already requires TELL_COMPLETION.
                #[cfg(feature = "remote")]
                if let (true, ActorCallMode::Tell, Some(ReceiptSource::Remote(provider))) =
                    (self.confirm_cancel, self.mode, &self.receipt_provider)
                {
                    let _ = provider
                        .remote()
                        .deliver_with_ack(cancel, self.cleanup_timeout)
                        .await;
                    return;
                }
                let _ = self.actor.deliver(cancel).await;
            }
        };
        let cancel_sink = async {
            if self.mode == ActorCallMode::Stream {
                if let Some(sink) = &self.stream_sink {
                    sink.cancel(reason).await;
                }
            }
        };
        let _ = tokio::time::timeout(
            self.cleanup_timeout,
            futures::future::join(notify, cancel_sink),
        )
        .await;
    }

    async fn execute_inner(
        &self,
        node: &NodeSpec,
        context: NodeContext,
        replied: &AtomicBool,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let limit = CallDeadline::new(self, node, &context);
        if self.stream_value_limits.is_some() && self.incremental.is_none() {
            return Err(NodeError::NonRetryable(
                "stream value limits require incremental delivery".into(),
            ));
        }
        #[cfg(feature = "remote")]
        if self.stream_hop_budget
            && (self.mode != ActorCallMode::Stream
                || self.incremental.is_none()
                || !self.actor.as_any().is::<parrot_remote::RemoteActorRef>())
        {
            return Err(NodeError::NonRetryable(
                "stream hop budget requires a remote incremental stream".into(),
            ));
        }
        if self.attempt_policy.is_some()
            && (self.mode == ActorCallMode::Stream
                || self.tell_journal.is_some()
                || matches!(self.receipt_provider, Some(ReceiptSource::Explicit(_))))
        {
            return Err(NodeError::NonRetryable(
                "attempt v2 requires standalone ask or tell".into(),
            ));
        }
        let deadline_unix_ms = limit.unix_ms;
        let operation_id = format!("{}:{}", context.run_id, context.step_id);
        let idempotency_key = format!(
            "{}:{}:{}",
            context.tenant_id, context.application_id, operation_id
        );
        if limit.expired() {
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "actor request deadline expired before mailbox admission".into(),
            });
        }
        #[cfg(feature = "remote")]
        let negotiated = match &self.receive_window {
            Some(window) => {
                let probe = self.negotiate_stream(window, &context, &operation_id, limit);
                Some(tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(NodeError::Cancelled),
                    result = limit.wait(Box::pin(probe)) => result.ok_or_else(||NodeError::Failed("stream negotiation timed out".into()))??,
                })
            }
            None => None,
        };
        let nonce = self.incremental.as_ref().map(|_| {
            #[cfg(feature = "remote")]
            if let Some(binding) = &negotiated {
                return binding.nonce();
            }
            *parrot_api::message::MessageId::new_v4().as_bytes()
        });
        if let Some(subscription) = &self.durable {
            let uncertain = || {
                Ok(NodeOutcome::Unknown {
                    operation_id: operation_id.clone(),
                    reason: "actor stream admission or consumption unconfirmed".into(),
                })
            };
            let deadline = deadline_unix_ms.unwrap_or_default();
            let path = self.actor.path();
            let nonce =
                nonce.ok_or_else(|| NodeError::NonRetryable("missing stream binding".into()))?;
            let outcome = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(NodeError::Cancelled),
                outcome = limit.wait(
                    Box::pin(subscription.admit(&path,node,&context,nonce,deadline))) => outcome,
            };
            match outcome {
                Some(Ok(None)) if !cancellation.is_cancelled() => (),
                Some(Ok(Some(ResolutionProof::Ready(output)))) => {
                    return Ok(NodeOutcome::Completed {
                        output,
                        state_patch: None,
                    })
                }
                Some(Ok(Some(ResolutionProof::Stopped { cause, .. }))) => {
                    return Ok(match cause {
                        parrot_orchestration_runtime::ResolutionStop::Cancelled => {
                            NodeOutcome::Cancelled
                        }
                        parrot_orchestration_runtime::ResolutionStop::Failed(code) => {
                            NodeOutcome::Failed(NodeFailure {
                                message: code.clone(),
                                code,
                                retryable: false,
                            })
                        }
                    })
                }
                _ => return uncertain(),
            }
        }
        let intent = self
            .tell_journal
            .as_ref()
            .map(|journal| journal.intent(node, &context))
            .transpose()
            .map_err(|_| NodeError::NonRetryable("invalid durable tell scope".into()))?;
        let mut request = ActorNodeRequest {
            application_id: context.application_id,
            flow_version: context.flow_version,
            run_id: context.run_id,
            node_id: node.id.clone(),
            step_id: context.step_id,
            attempt: context.attempt,
            operation_id: operation_id.clone(),
            idempotency_key,
            trace_id: context.trace.trace_id,
            span_id: context.trace.span_id,
            parent_span_id: context.trace.parent_span_id,
            tenant_id: context.tenant_id,
            deadline_unix_ms,
            metadata: context.metadata,
            capabilities: context.capabilities,
            budget: context.budget,
            input: context.input,
        };
        if let Some(policy) = &self.attempt_policy {
            return Box::pin(self.run_attempt(policy, request, limit, cancellation)).await;
        }
        if let (Some(factory), Some(nonce)) = (&self.incremental, nonce) {
            return self
                .run_stream(
                    request,
                    factory.as_ref(),
                    cancellation,
                    nonce,
                    limit,
                    #[cfg(feature = "remote")]
                    negotiated,
                )
                .await;
        }
        let mut offered = None;
        if let (Some(journal), Some(intent)) = (&self.tell_journal, intent) {
            let left = limit.remaining().unwrap_or_default();
            if left.is_zero() {
                return Ok(tell::unknown(&operation_id));
            }
            let result = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Ok(tell::unknown(&operation_id)),
                result = tokio::time::timeout(left,journal.offer(&mut request,intent)) => result,
            };
            match result {
                Ok(Ok(tell::Admission::Dispatch(binding))) => offered = Some(binding),
                Ok(Ok(tell::Admission::Replay(outcome))) if !limit.expired() => return Ok(outcome),
                _ => return Ok(tell::unknown(&operation_id)),
            }
            if limit.expired() || cancellation.is_cancelled() {
                if let Some(binding) = offered.take() {
                    let _ =
                        tokio::time::timeout(self.cleanup_timeout, journal.withdraw(binding)).await;
                }
                return Ok(tell::unknown(&operation_id));
            }
        }
        let mut ask_timed_out = false;
        let mut pending = PendingExchange {
            adapter: self,
            operation_id: Some(operation_id.clone()),
            offered,
            replied,
        };
        let exchange = self.exchange(request, limit, replied, &mut ask_timed_out, cancellation);
        // One deadline includes the receipt provider and all sink writes,
        // including close. Acknowledgement may have been lost on timeout.
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                if let Some(delivery) = pending.cancel("orchestration cancellation") {
                    let _ = delivery.await;
                }
                if self.tell_journal.is_some() {
                    return Ok(tell::unknown(&operation_id));
                }
                return Err(NodeError::Cancelled);
            }
            result = limit.wait(exchange) => result,
        };
        // Both the mailbox timer and the adapter deadline can win. Cleanup
        // runs outside the timed future so expiry cannot interrupt it.
        if result.is_none() || ask_timed_out || matches!(result, Some(Err(NodeError::Cancelled))) {
            if let Some(delivery) = pending.cancel("actor exchange timed out") {
                let _ = delivery.await;
            }
        }
        pending.operation_id = None;
        if let Some(journal) = &self.tell_journal {
            // A handler return, including a transport error after execution,
            // cannot decide the business outcome.
            if let Some(binding) = pending.offered.take() {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => (),
                    receipt = limit.wait(journal.decision(&binding)) => {
                        if let Some(Some(outcome)) = receipt { return Ok(outcome); }
                    }
                }
            }
            return Ok(tell::unknown(&operation_id));
        }
        result.unwrap_or_else(|| {
            Ok(NodeOutcome::Unknown {
                operation_id,
                reason: match self.mode {
                    ActorCallMode::Stream => {
                        "actor stream exchange timed out during delivery or backpressure"
                    }
                    ActorCallMode::Tell => {
                        "actor tell exchange timed out before completion receipt"
                    }
                    ActorCallMode::Ask => "actor ask exchange timed out after possible admission",
                }
                .into(),
            })
        })
    }

    async fn exchange(
        &self,
        request: ActorNodeRequest,
        limit: CallDeadline,
        replied: &AtomicBool,
        ask_timed_out: &mut bool,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        let operation_id = request.operation_id.clone();
        let timeout = limit.remaining();
        if timeout.is_some_and(|left| left.is_zero()) {
            return Ok(NodeOutcome::Unknown {
                operation_id,
                reason: "actor request deadline expired before dispatch".into(),
            });
        }
        if self.mode == ActorCallMode::Tell {
            if let Some(provider) = &self.receipt_provider {
                let receipt = match provider
                    .provider()
                    .deliver_with_receipt(self.actor.as_ref(), request, timeout)
                    .await
                {
                    Ok(receipt) => receipt,
                    Err(ActorAdapterError::Timeout) => {
                        *ask_timed_out = true;
                        return Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason: "actor tell delivery receipt timed out; completion is unknown"
                                .into(),
                        });
                    }
                    Err(ActorAdapterError::Unknown(reason)) => {
                        return Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason,
                        });
                    }
                    Err(error @ ActorAdapterError::MailboxFull(_)) => {
                        return Err(NodeError::Failed(error.to_string()))
                    }
                    Err(error) => return Err(NodeError::NonRetryable(error.to_string())),
                };
                if receipt.operation_id != operation_id {
                    return Ok(NodeOutcome::Unknown {
                        operation_id,
                        reason: "actor delivery receipt operation id mismatch".into(),
                    });
                }
                return match receipt.status {
                    DeliveryReceiptStatus::Unknown => Ok(NodeOutcome::Unknown {
                        operation_id,
                        reason: receipt
                            .detail
                            .unwrap_or_else(|| "actor tell delivery receipt is unknown".into()),
                    }),
                    DeliveryReceiptStatus::Accepted => Ok(NodeOutcome::Unknown {
                        operation_id,
                        reason: receipt.detail.unwrap_or_else(|| {
                            "actor tell delivery was accepted but handler completion is unknown"
                                .into()
                        }),
                    }),
                    DeliveryReceiptStatus::Completed => Ok(NodeOutcome::Completed {
                        output: OrchestrationValue::Null,
                        state_patch: None,
                    }),
                };
            }
            let delivery = self.actor.deliver(Box::new(request));
            let delivery_result = if let Some(timeout) = timeout {
                match tokio::time::timeout(timeout, delivery).await {
                    Ok(result) => result,
                    Err(_) => {
                        *ask_timed_out = true;
                        return Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason: "actor tell delivery outcome is unknown after timeout".into(),
                        });
                    }
                }
            } else {
                delivery.await
            };
            *ask_timed_out = matches!(
                delivery_result,
                Err(ActorError::Timeout | ActorError::TimeoutDetail(_))
            );
            if let Some(outcome) = classify_tell_delivery(operation_id.clone(), delivery_result)? {
                return Ok(outcome);
            }
            return Ok(NodeOutcome::Completed {
                output: OrchestrationValue::Null,
                state_patch: None,
            });
        }
        let reply = match self
            .actor
            .send_with_timeout(Box::new(request), timeout)
            .await
        {
            Ok(reply) => reply,
            Err(ActorError::Timeout | ActorError::TimeoutDetail(_)) => {
                *ask_timed_out = true;
                return Ok(NodeOutcome::Unknown {
                    operation_id,
                    reason: "actor ask/stream exchange timed out after admission became ambiguous"
                        .into(),
                });
            }
            Err(error) if is_ambiguous_actor_error(&error) => {
                return Ok(NodeOutcome::Unknown {
                    operation_id,
                    reason: error.to_string(),
                });
            }
            Err(error) => return Err(map_actor_error(error)),
        };
        // A completed actor has no pending work to cancel while the host drains output.
        replied.store(true, Ordering::Relaxed);
        if self.mode == ActorCallMode::Stream {
            let response = reply.downcast::<ActorNodeStreamResponse>().map_err(|_| {
                NodeError::NonRetryable(ActorAdapterError::ResponseType.to_string())
            })?;
            let ActorNodeStreamResponse {
                chunks,
                final_output,
            } = *response;
            if let Some(sink) = &self.stream_sink {
                let check_delivery = || {
                    if cancellation.is_cancelled() {
                        return Err(NodeError::Cancelled);
                    }
                    if limit.expired() {
                        return Ok(Some(NodeOutcome::Unknown {
                            operation_id: operation_id.clone(),
                            reason: "actor stream delivery timed out".into(),
                        }));
                    }
                    Ok(None)
                };
                for (sequence, chunk) in chunks.iter().enumerate() {
                    if let Some(outcome) = check_delivery()? {
                        return Ok(outcome);
                    }
                    if let Err(error) = sink
                        .send(StreamChunk {
                            request_id: operation_id.clone(),
                            sequence: sequence as u64,
                            content: chunk.clone(),
                            is_final: false,
                        })
                        .await
                    {
                        sink.cancel("stream sink rejected output").await;
                        return Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason: format!("actor stream sink rejected output: {error}"),
                        });
                    }
                }
                if let Some(final_output) = &final_output {
                    if let Some(outcome) = check_delivery()? {
                        return Ok(outcome);
                    }
                    if let Err(error) = sink
                        .send(StreamChunk {
                            request_id: operation_id.clone(),
                            sequence: chunks.len() as u64,
                            content: final_output.clone(),
                            is_final: true,
                        })
                        .await
                    {
                        sink.cancel("stream sink rejected final output").await;
                        return Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason: format!("actor stream sink rejected final output: {error}"),
                        });
                    }
                }
                if let Some(outcome) = check_delivery()? {
                    return Ok(outcome);
                }
                if let Err(error) = sink.close().await {
                    sink.cancel("stream sink failed during finish").await;
                    return Ok(NodeOutcome::Unknown {
                        operation_id,
                        reason: format!("actor stream sink close failed: {error}"),
                    });
                }
            }
            let output = final_output.unwrap_or(OrchestrationValue::List(chunks));
            return Ok(NodeOutcome::Completed {
                output,
                state_patch: None,
            });
        }
        let response = reply
            .downcast::<ActorNodeResponse>()
            .map_err(|_| NodeError::NonRetryable(ActorAdapterError::ResponseType.to_string()))?;
        Ok(NodeOutcome::Completed {
            output: response.output,
            state_patch: None,
        })
    }
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub struct ActorNodeBinding {
    pub runtime_id: String,
    pub actor: Arc<ActorNodeAdapter>,
}

impl ActorNodeBinding {
    pub fn new(runtime_id: impl Into<String>, actor: Arc<ActorNodeAdapter>) -> Self {
        Self {
            runtime_id: runtime_id.into(),
            actor,
        }
    }
}

/// A small helper actor response adapter for hosts that need to convert a
/// domain rejection into a structured orchestration failure.
pub fn failed_outcome(code: impl Into<String>, message: impl Into<String>) -> NodeOutcome {
    NodeOutcome::Failed(NodeFailure {
        code: code.into(),
        message: message.into(),
        retryable: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "remote")]
    #[test]
    fn remote_message_codecs_are_registered() {
        let registry = parrot_remote::codec_registry::CodecRegistry::global();
        assert!(registry
            .get("bin:parrot_orchestration::ActorNodeRequest#v1")
            .is_some());
        assert!(registry
            .get("bin:parrot_orchestration::ActorCancelRequest#v1")
            .is_some());
    }

    #[test]
    fn application_handler_failure_is_not_retryable() {
        let error = map_actor_error(ActorError::MessageHandlingError(
            "application handler failed: mailbox full business state".into(),
        ));
        assert!(matches!(error, NodeError::NonRetryable(_)));
    }

    #[test]
    fn only_documented_mailbox_admission_error_is_retryable() {
        let error = map_actor_error(ActorError::MessageHandlingError(
            "Actix mailbox is full".into(),
        ));
        assert!(matches!(error, NodeError::Failed(message) if message.contains("mailbox is full")));
        assert_eq!(
            classify_actor_error(&ActorError::MessageHandlingError("mailbox is full".into())),
            ActorFailureCode::MailboxFull
        );
    }

    #[test]
    fn business_timeout_text_is_not_retryable() {
        let error = map_actor_error(ActorError::MessageHandlingError(
            "handler timeout while validating business input".into(),
        ));
        assert!(matches!(error, NodeError::NonRetryable(_)));
    }

    #[test]
    fn concrete_actor_timeout_is_retryable() {
        let error = map_actor_error(ActorError::TimeoutDetail("deadline elapsed".into()));
        assert!(
            matches!(error, NodeError::Failed(message) if message == "actor request timed out")
        );
    }

    #[test]
    fn stopped_actor_is_not_retryable() {
        let error = map_actor_error(ActorError::Stopped);
        assert!(
            matches!(error, NodeError::NonRetryable(message) if message.contains("mailbox is closed"))
        );
    }

    #[test]
    fn ambiguous_tell_delivery_becomes_unknown() {
        let outcome = classify_tell_delivery(
            "run:step".into(),
            Err(ActorError::InternalError("remote connection lost".into())),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            Some(NodeOutcome::Unknown {
                operation_id,
                reason
            }) if operation_id == "run:step" && reason.contains("remote connection lost")
        ));
    }

    #[test]
    fn tell_timeout_becomes_unknown_after_possible_admission() {
        let outcome = classify_tell_delivery(
            "run:step".into(),
            Err(ActorError::TimeoutDetail("handler deadline elapsed".into())),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            Some(NodeOutcome::Unknown {
                operation_id,
                reason
            }) if operation_id == "run:step" && reason.contains("handler deadline elapsed")
        ));
    }
}
