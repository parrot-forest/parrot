//! Canonical Scheme adapter for orchestration.
//!
//! The VM and datum implementation live in `interop/scheme` and
//! `parrot-scheme-rust`. This crate only maps orchestration node context to a
//! trusted canonical `parrot_scheme::Context` and back. JSON is never used as
//! the authoritative Scheme value representation.

use async_trait::async_trait;
use parrot_orchestration_core::{
    MediaReference, MediaValue, NodeContext, NodeOutcome, NodeSpec, OrchestrationValue, ValueLimits,
};
use parrot_orchestration_runtime::{CancellationHandle, NodeError, NodeExecutor};
use parrot_scheme::{
    ActorHostBackend, CapabilityHandle, CapabilityRegistry, Command, Datum, HandleKind,
    SchemeActor, SharedTemplate, Status,
};
use parrot_scheme_rust::{Error as VmError, ErrorKind, Number};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use parrot_orchestration_scheme_api::wire;
pub use parrot_scheme::{
    CapabilityPayload, HostOptions, Registry as SchemeCapabilityRegistry, SchemeActorConfig,
    VmExecutionMode,
};
pub use parrot_scheme_rust::{HostReference, PendingToken, VmTemplate};

mod continuation_admission;
mod control;
mod graph;
mod receipts;
pub use receipts::{ReceiptBoundSchemeNode, SchemeReceiptSource};
#[cfg(feature = "native")]
pub mod native;
mod schema;
mod subscription;
pub use continuation_admission::{
    commit_continuation, replay_stored_continuation, SchemeContinuationAdmission,
};
pub use control::{SchemeControl, SchemeOperation};
pub use graph::SchemeGraphHost;
pub use schema::SchemeSchema;
pub use subscription::{SchemeEventSubscription, SubscriptionOperation};
mod durable_continuation;
#[cfg(feature = "durable-service")]
pub use durable_continuation::service::{SchemeContinuationService, SchemeDispatchReceipt};
pub use durable_continuation::DurableSchemeContinuationStore;

#[derive(Debug, thiserror::Error)]
pub enum SchemeAdapterError {
    #[error("scheme datum conversion failed: {0}")]
    Conversion(String),
    #[error("scheme execution failed: {0}")]
    Execution(String),
    #[error("scheme execution has an unknown outcome: {0}")]
    Unknown(String),
    #[error("scheme execution exceeded its deadline")]
    Deadline,
    #[error("scheme execution was cancelled")]
    Cancelled,
    #[error("scheme host reference has the wrong capability kind")]
    WrongCapability,
}

fn classify_scheme_error(error: parrot_scheme::Error) -> SchemeAdapterError {
    match error {
        parrot_scheme::Error::OutcomeUnknown => {
            SchemeAdapterError::Unknown("canonical Scheme host reported outcome_unknown".into())
        }
        parrot_scheme::Error::Deadline => SchemeAdapterError::Deadline,
        parrot_scheme::Error::Scheme(error)
            if matches!(error.kind, ErrorKind::Cancelled | ErrorKind::Interrupted) =>
        {
            SchemeAdapterError::Cancelled
        }
        parrot_scheme::Error::Scheme(error) if error.kind == ErrorKind::HostTimeout => {
            SchemeAdapterError::Deadline
        }
        parrot_scheme::Error::Revoked => {
            SchemeAdapterError::Execution("canonical Scheme host was revoked".into())
        }
        error => SchemeAdapterError::Execution(error.to_string()),
    }
}

/// Native uses orchestration values. PortableDatum explicitly transports
/// Scheme data including exact rationals as canonical +datum bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SchemeProjection {
    #[default]
    Native,
    PortableDatum,
}

impl SchemeProjection {
    fn input(self, value: &OrchestrationValue) -> Result<Datum, SchemeAdapterError> {
        match self {
            Self::Native => to_datum(value),
            Self::PortableDatum => decode_portable_datum(value),
        }
    }

    fn output(self, value: &Datum) -> Result<OrchestrationValue, SchemeAdapterError> {
        match self {
            Self::Native => from_datum(value),
            Self::PortableDatum => encode_portable_datum(value),
        }
    }
}

/// A node backed by a procedure evaluated by the resident canonical Scheme
/// host. `source` receives one datum and must return one datum.
pub struct SchemeNode {
    context: parrot_scheme::Context,
    source: Arc<str>,
    source_name: Arc<str>,
    input_projection: SchemeProjection,
    output_projection: SchemeProjection,
}

impl SchemeNode {
    /// Select the input and output projections independently.
    pub fn with_projection(mut self, input: SchemeProjection, output: SchemeProjection) -> Self {
        self.input_projection = input;
        self.output_projection = output;
        self
    }

    pub fn new(
        context: parrot_scheme::Context,
        source_name: impl Into<String>,
        source: impl Into<String>,
    ) -> Self {
        Self {
            context,
            source_name: Arc::from(source_name.into()),
            source: Arc::from(source.into()),
            input_projection: SchemeProjection::Native,
            output_projection: SchemeProjection::Native,
        }
    }

    pub fn context(&self) -> &parrot_scheme::Context {
        &self.context
    }
}

// Dropping a VM cannot roll back an already admitted host call. Bind the
// same reconciliation key before dispatch and on any unconfirmed reply.
fn scheme_operation_id(context: &NodeContext) -> String {
    format!("{}:{}", context.run_id, context.step_id)
}

#[async_trait]
impl NodeExecutor for SchemeNode {
    fn interrupted_operation_id(&self, _: &NodeSpec, context: &NodeContext) -> Option<String> {
        Some(scheme_operation_id(context))
    }

    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(_node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        if cancellation.is_cancelled() {
            return Err(NodeError::Cancelled);
        }
        let operation_id = scheme_operation_id(&context);
        let input = self
            .input_projection
            .input(&context.input)
            .map_err(|error| NodeError::NonRetryable(error.to_string()))?;
        let scheme = self.context.clone();
        let name = self.source_name.clone();
        let source = self.source.clone();
        let call = async move {
            let scheme = if let Some(deadline) = context.deadline_unix_ms {
                let now = now_unix_ms();
                let remaining = Duration::from_millis(deadline.saturating_sub(now));
                scheme
                    .until(std::time::Instant::now() + remaining)
                    .map_err(classify_scheme_error)?
            } else {
                scheme
            };
            scheme
                .run(&name, &source, input)
                .await
                .map_err(classify_scheme_error)
        };
        use parrot_orchestration_runtime::observation::{observe, Outcome};
        let call = observe("orchestration.scheme", call, |result| match result {
            Ok(_) => Outcome::Completed,
            Err(SchemeAdapterError::Deadline | SchemeAdapterError::Unknown(_)) => Outcome::Unknown,
            Err(SchemeAdapterError::Cancelled) => Outcome::Cancelled,
            Err(_) => Outcome::Failed,
        });
        let output =
            match futures::future::select(Box::pin(cancellation.cancelled()), Box::pin(call)).await
            {
                futures::future::Either::Right((result, _)) => match result {
                    Ok(output) => output,
                    Err(SchemeAdapterError::Unknown(reason)) => {
                        return Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason,
                        });
                    }
                    Err(SchemeAdapterError::Deadline) => {
                        return Ok(NodeOutcome::Unknown {
                            operation_id,
                            reason: "canonical Scheme execution deadline expired".into(),
                        });
                    }
                    Err(SchemeAdapterError::Cancelled) => return Err(NodeError::Cancelled),
                    Err(error) => return Err(NodeError::NonRetryable(error.to_string())),
                },
                futures::future::Either::Left((_, _)) => return Err(NodeError::Cancelled),
            };
        let output = self
            .output_projection
            .output(&output)
            .map_err(|error| NodeError::NonRetryable(error.to_string()))?;
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
}

/// A node backed by a resident canonical `parrot_scheme::SchemeActor`.
///
/// Only admitted deliveries advance the actor's generation. Interruption of
/// an active VM retires that interaction while the owner still holds the lock.
pub struct ResidentSchemeNode {
    actor: Arc<tokio::sync::Mutex<SchemeActor>>,
    next_generation: Arc<AtomicU64>,
    input_projection: SchemeProjection,
    output_projection: SchemeProjection,
}

/// A resident Scheme node with an explicit VM restart boundary.
///
/// Restarting creates a fresh canonical `SchemeActor` from the original
/// `SchemeActorConfig` and script.  It never retries an in-flight generation,
/// so a delivery that crossed the old VM boundary remains `Unknown` until the
/// application reconciles it.  This is the local restart primitive used by a
/// durable host or a process supervisor.  Cross-process continuation records
/// still belong to the host's Durable implementation.
pub struct RestartableSchemeNode {
    config: SchemeActorConfig,
    backend: Arc<dyn ActorHostBackend>,
    script_name: Arc<str>,
    script_source: Arc<str>,
    actor: Arc<tokio::sync::Mutex<Option<SchemeActor>>>,
    next_generation: Arc<AtomicU64>,
    input_projection: SchemeProjection,
    output_projection: SchemeProjection,
}

impl RestartableSchemeNode {
    /// Select the input and output projections independently.
    pub fn with_projection(mut self, input: SchemeProjection, output: SchemeProjection) -> Self {
        self.input_projection = input;
        self.output_projection = output;
        self
    }

    pub async fn start(
        config: SchemeActorConfig,
        backend: Arc<dyn ActorHostBackend>,
        script_name: impl Into<String>,
        script_source: impl Into<String>,
    ) -> Result<Self, SchemeAdapterError> {
        let script_name = Arc::<str>::from(script_name.into());
        let script_source = Arc::<str>::from(script_source.into());
        let actor = SchemeActor::start(
            config.clone(),
            backend.clone(),
            &script_name,
            &script_source,
        )
        .await
        .map_err(classify_scheme_error)?;
        Ok(Self {
            config,
            backend,
            script_name,
            script_source,
            actor: Arc::new(tokio::sync::Mutex::new(Some(actor))),
            next_generation: Arc::new(AtomicU64::new(1)),
            input_projection: SchemeProjection::Native,
            output_projection: SchemeProjection::Native,
        })
    }

    pub async fn restart(&self) -> Result<(), SchemeAdapterError> {
        let mut slot = self.actor.lock().await;
        if let Some(mut actor) = slot.take() {
            let reply = actor.stop().await;
            if reply.status == Status::Failed {
                return Err(SchemeAdapterError::Execution(
                    reply
                        .error
                        .map(|error| error.to_string())
                        .unwrap_or_else(|| "SchemeActor stop failed".into()),
                ));
            }
        }
        let actor = SchemeActor::start(
            self.config.clone(),
            self.backend.clone(),
            &self.script_name,
            &self.script_source,
        )
        .await
        .map_err(classify_scheme_error)?;
        *slot = Some(actor);
        Ok(())
    }

    pub async fn stop(&self) -> Result<(), SchemeAdapterError> {
        let mut slot = self.actor.lock().await;
        let Some(mut actor) = slot.take() else {
            return Ok(());
        };
        let reply = actor.stop().await;
        if reply.status == Status::Failed {
            return Err(SchemeAdapterError::Execution(
                reply
                    .error
                    .map(|error| error.to_string())
                    .unwrap_or_else(|| "SchemeActor stop failed".into()),
            ));
        }
        Ok(())
    }

    pub async fn is_running(&self) -> bool {
        self.actor
            .lock()
            .await
            .as_ref()
            .is_some_and(|actor| !actor.is_stopped())
    }
}

#[async_trait]
impl NodeExecutor for RestartableSchemeNode {
    fn interrupted_operation_id(&self, _: &NodeSpec, context: &NodeContext) -> Option<String> {
        Some(scheme_operation_id(context))
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        deliver_resident(
            ResidentTarget::Restartable(&self.actor),
            &self.next_generation,
            &self.input_projection,
            &self.output_projection,
            context,
            cancellation,
        )
        .await
    }
}

impl ResidentSchemeNode {
    /// Select the input and output projections independently.
    pub fn with_projection(mut self, input: SchemeProjection, output: SchemeProjection) -> Self {
        self.input_projection = input;
        self.output_projection = output;
        self
    }

    pub fn new(actor: SchemeActor) -> Self {
        Self {
            actor: Arc::new(tokio::sync::Mutex::new(actor)),
            next_generation: Arc::new(AtomicU64::new(1)),
            input_projection: SchemeProjection::Native,
            output_projection: SchemeProjection::Native,
        }
    }

    pub fn from_shared_actor(actor: Arc<tokio::sync::Mutex<SchemeActor>>) -> Self {
        Self {
            actor,
            next_generation: Arc::new(AtomicU64::new(1)),
            input_projection: SchemeProjection::Native,
            output_projection: SchemeProjection::Native,
        }
    }

    pub fn actor(&self) -> &Arc<tokio::sync::Mutex<SchemeActor>> {
        &self.actor
    }
}

#[async_trait]
impl NodeExecutor for ResidentSchemeNode {
    fn interrupted_operation_id(&self, _: &NodeSpec, context: &NodeContext) -> Option<String> {
        Some(scheme_operation_id(context))
    }

    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        self.execute_with_cancel(node, context, &CancellationHandle::new())
            .await
    }

    async fn execute_with_cancel(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
        cancellation: &CancellationHandle,
    ) -> Result<NodeOutcome, NodeError> {
        deliver_resident(
            ResidentTarget::Fixed(&self.actor),
            &self.next_generation,
            &self.input_projection,
            &self.output_projection,
            context,
            cancellation,
        )
        .await
    }
}

enum ResidentTarget<'a> {
    Fixed(&'a tokio::sync::Mutex<SchemeActor>),
    Restartable(&'a tokio::sync::Mutex<Option<SchemeActor>>),
}

async fn deliver_resident(
    target: ResidentTarget<'_>,
    next_generation: &AtomicU64,
    input_projection: &SchemeProjection,
    output_projection: &SchemeProjection,
    context: NodeContext,
    cancellation: &CancellationHandle,
) -> Result<NodeOutcome, NodeError> {
    use parrot_orchestration_runtime::observation::{observe, Outcome};
    observe(
        "orchestration.scheme.resident",
        deliver_resident_inner(
            target,
            next_generation,
            input_projection,
            output_projection,
            context,
            cancellation,
        ),
        |result| match result {
            Ok(outcome) => Outcome::node(outcome),
            Err(NodeError::Cancelled) => Outcome::Cancelled,
            Err(_) => Outcome::Failed,
        },
    )
    .await
}

async fn deliver_resident_inner(
    target: ResidentTarget<'_>,
    next_generation: &AtomicU64,
    input_projection: &SchemeProjection,
    output_projection: &SchemeProjection,
    context: NodeContext,
    cancellation: &CancellationHandle,
) -> Result<NodeOutcome, NodeError> {
    let deadline = context.deadline_unix_ms;
    let expired = || deadline.is_some_and(|end| now_unix_ms() >= end);
    // A generation fences VM delivery. It must not change the business
    // reconciliation key across attempts or a resident restart.
    let unknown = |reason| NodeOutcome::Unknown {
        operation_id: scheme_operation_id(&context),
        reason,
    };
    if cancellation.is_cancelled() {
        return Err(NodeError::Cancelled);
    }
    if expired() {
        return Ok(unknown(
            "SchemeActor deadline expired before admission".into(),
        ));
    }
    let message = input_projection
        .input(&context.input)
        .map_err(|error| NodeError::NonRetryable(error.to_string()))?;
    let deadline_elapsed = async {
        match deadline {
            Some(end) => {
                tokio::time::sleep(Duration::from_millis(end.saturating_sub(now_unix_ms()))).await
            }
            None => std::future::pending::<()>().await,
        }
    };
    // Dropping a queued lock future has no effect on the actor. Once admitted,
    // the VM owner handles interruption synchronously, before releasing the lock.
    let result = {
        let delivery = async {
            let mut fixed;
            let mut restartable;
            let actor = match target {
                ResidentTarget::Fixed(lock) => {
                    fixed = lock.lock().await;
                    &mut *fixed
                }
                ResidentTarget::Restartable(lock) => {
                    restartable = lock.lock().await;
                    let Some(actor) = restartable.as_mut() else {
                        return Ok(None);
                    };
                    actor
                }
            };
            if cancellation.is_cancelled() {
                return Err(NodeError::Cancelled);
            }
            if expired() || actor.is_stopped() {
                return Ok(None);
            }
            let generation = next_generation.load(Ordering::Relaxed).max(
                actor
                    .generation()
                    .checked_add(1)
                    .ok_or_else(generation_exhausted)?,
            );
            next_generation.store(
                generation.checked_add(1).ok_or_else(generation_exhausted)?,
                Ordering::Relaxed,
            );
            Ok(Some(
                actor
                    .handle_command(Command::Deliver {
                        generation,
                        message,
                        sender: Some(context.run_id.clone()),
                        reply_to: Some(context.step_id.clone()),
                        trace_id: Some(context.trace.trace_id.clone()),
                    })
                    .await,
            ))
        };
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(NodeError::Cancelled),
            _ = deadline_elapsed => None,
            result = delivery => result?,
        }
    };
    if expired() {
        return Ok(unknown("SchemeActor execution deadline expired".into()));
    }
    let Some(reply) = result else {
        return Ok(unknown(
            "SchemeActor stopped or deadline expired; reconcile before restart".into(),
        ));
    };
    match reply.status {
        Status::Succeeded => {
            let output = reply
                .datum
                .as_ref()
                .map(|value| output_projection.output(value))
                .transpose()
                .map_err(|error| NodeError::NonRetryable(error.to_string()))?
                .unwrap_or(OrchestrationValue::Null);
            Ok(NodeOutcome::Completed {
                output,
                state_patch: None,
            })
        }
        Status::Cancelled => Err(NodeError::Cancelled),
        Status::Stopped | Status::Busy | Status::Waiting => Ok(unknown(format!(
            "SchemeActor returned {:?}; explicit restart/reconcile required",
            reply.status
        ))),
        Status::Failed => {
            let Some(error) = reply.error else {
                return Err(NodeError::NonRetryable(
                    "SchemeActor failed without a structured error".into(),
                ));
            };
            match error.kind {
                ErrorKind::Cancelled | ErrorKind::Interrupted => Err(NodeError::Cancelled),
                ErrorKind::HostTimeout => Ok(unknown(error.to_string())),
                _ => Err(NodeError::NonRetryable(error.to_string())),
            }
        }
        status => Err(NodeError::NonRetryable(format!(
            "SchemeActor returned {status:?}"
        ))),
    }
}

fn generation_exhausted() -> NodeError {
    NodeError::NonRetryable("SchemeActor generation exhausted".into())
}

/// Explicit conversion between orchestration values and canonical Scheme
/// data. Maps are represented as tagged `(map (key value) ...)` data and media
/// values as `(media (type ...) (uri ...) (bytes ...) (metadata ...))` so no
/// information is silently collapsed into a JSON string.
pub fn to_datum(value: &OrchestrationValue) -> Result<Datum, SchemeAdapterError> {
    validate_native(value)?;
    to_datum_inner(value)
}

fn validate_native(value: &OrchestrationValue) -> Result<(), SchemeAdapterError> {
    value
        .validate(ValueLimits::default())
        .map_err(|e| SchemeAdapterError::Conversion(e.to_string()))
}

fn to_datum_inner(value: &OrchestrationValue) -> Result<Datum, SchemeAdapterError> {
    Ok(match value {
        OrchestrationValue::Null => Datum::Symbol("null".into()),
        OrchestrationValue::Bool(value) => Datum::Boolean(*value),
        OrchestrationValue::Integer(value) => Datum::Number(Number::integer(*value)),
        OrchestrationValue::Number(value) if value.is_finite() => {
            Datum::Number(Number::Inexact(*value))
        }
        OrchestrationValue::Number(_) => {
            return Err(SchemeAdapterError::Conversion("non-finite number".into()))
        }
        OrchestrationValue::Text(value) => Datum::String(value.clone()),
        OrchestrationValue::Bytes(value) => Datum::Bytevector(value.clone()),
        OrchestrationValue::List(values) => Datum::List(
            values
                .iter()
                .map(to_datum_inner)
                .collect::<Result<Vec<_>, _>>()?,
            None,
        ),
        OrchestrationValue::Map(values) => {
            let mut items = vec![Datum::Symbol("map".into())];
            for (key, value) in values {
                items.push(Datum::List(
                    vec![Datum::String(key.clone()), to_datum_inner(value)?],
                    None,
                ));
            }
            Datum::List(items, None)
        }
        OrchestrationValue::Media(media) => media_to_datum(media)?,
    })
}

fn media_to_datum(media: &MediaValue) -> Result<Datum, SchemeAdapterError> {
    let mut fields = vec![
        Datum::Symbol("media".into()),
        Datum::List(
            vec![
                Datum::Symbol("type".into()),
                Datum::String(media.media_type.clone()),
            ],
            None,
        ),
    ];
    if let Some(uri) = &media.uri {
        fields.push(Datum::List(
            vec![Datum::Symbol("uri".into()), Datum::String(uri.clone())],
            None,
        ));
    }
    if let Some(bytes) = &media.bytes {
        fields.push(Datum::List(
            vec![
                Datum::Symbol("bytes".into()),
                Datum::Bytevector(bytes.clone()),
            ],
            None,
        ));
    }
    if let Some(reference) = &media.reference {
        fields.push(Datum::List(
            vec![
                Datum::Symbol("reference".into()),
                Datum::List(
                    vec![
                        Datum::String(reference.namespace.clone()),
                        Datum::String(reference.key.clone()),
                    ],
                    None,
                ),
            ],
            None,
        ));
    }
    fields.push(Datum::List(
        vec![
            Datum::Symbol("metadata".into()),
            Datum::List(
                media
                    .metadata
                    .iter()
                    .map(|(key, value)| {
                        Datum::List(
                            vec![Datum::String(key.clone()), Datum::String(value.clone())],
                            None,
                        )
                    })
                    .collect(),
                None,
            ),
        ],
        None,
    ));
    Ok(Datum::List(fields, None))
}

/// Opt in to the canonical +datum wire representation for a field whose
/// schema requires Scheme data, including exact rationals and large integers.
pub fn encode_portable_datum(value: &Datum) -> Result<OrchestrationValue, SchemeAdapterError> {
    let text = parrot_scheme::render_portable_sexpr(value)
        .map_err(|error| SchemeAdapterError::Conversion(error.to_string()))?;
    let encoded = OrchestrationValue::Bytes(text.into_bytes());
    // The portable reader has its own number-bit and syntax limits.
    if decode_portable_datum(&encoded)? != *value {
        return Err(SchemeAdapterError::Conversion(
            "lossy +datum projection".into(),
        ));
    }
    Ok(encoded)
}

/// Decode only explicitly declared +datum bytes, without evaluating code.
pub fn decode_portable_datum(value: &OrchestrationValue) -> Result<Datum, SchemeAdapterError> {
    let OrchestrationValue::Bytes(bytes) = value else {
        return Err(SchemeAdapterError::Conversion(
            "expected +datum bytes".into(),
        ));
    };
    let text = std::str::from_utf8(bytes)
        .map_err(|error| SchemeAdapterError::Conversion(error.to_string()))?;
    parrot_scheme::parse_portable_sexpr(text)
        .map_err(|error| SchemeAdapterError::Conversion(error.to_string()))
}

/// Render a pure datum with the same canonical reader/writer used by nodes.
pub fn encode_wire_datum(
    header: wire::SchemeHeader,
    value: &Datum,
) -> Result<Vec<u8>, SchemeAdapterError> {
    let OrchestrationValue::Bytes(payload) = encode_portable_datum(value)? else {
        return Err(SchemeAdapterError::Conversion(
            "expected +datum bytes".into(),
        ));
    };
    wire::SchemeWireEnvelope::new(header, payload)
        .and_then(|message| message.encode())
        .map_err(|error| SchemeAdapterError::Conversion(error.to_string()))
}

/// Verify framing and deployment version, then read one canonical datum.
/// The caller must authorize the returned metadata before dispatch.
pub fn decode_wire_datum(
    frame: &[u8],
    expected_flow: u64,
) -> Result<(wire::SchemeHeader, Datum), SchemeAdapterError> {
    let message = wire::SchemeWireEnvelope::decode(frame, expected_flow)
        .map_err(|error| SchemeAdapterError::Conversion(error.to_string()))?;
    let payload = OrchestrationValue::Bytes(message.payload);
    let datum = decode_portable_datum(&payload)?;
    if encode_portable_datum(&datum)? != payload {
        return Err(SchemeAdapterError::Conversion(
            "non-canonical +datum payload".into(),
        ));
    }
    Ok((message.header, datum))
}

/// Project to native orchestration values without approximating exact numbers.
/// Symbols and strings share a map key namespace. Repeated names are ambiguous.
pub fn from_datum(value: &Datum) -> Result<OrchestrationValue, SchemeAdapterError> {
    let limits = ValueLimits::default();
    let mut remaining = limits.max_nodes;
    let projected = from_datum_inner(value, limits.max_depth, &mut remaining)?;
    validate_native(&projected)?;
    Ok(projected)
}

fn from_datum_inner(
    value: &Datum,
    depth: usize,
    remaining: &mut usize,
) -> Result<OrchestrationValue, SchemeAdapterError> {
    // Bound descent before allocating the native tree. Map tags and media
    // fields describe one native value, not additional orchestration nodes.
    *remaining = remaining
        .checked_sub(1)
        .ok_or_else(|| SchemeAdapterError::Conversion("native node limit".into()))?;
    let mut child = |item: &Datum| {
        let next = depth
            .checked_sub(1)
            .ok_or_else(|| SchemeAdapterError::Conversion("native depth limit".into()))?;
        from_datum_inner(item, next, remaining)
    };
    match value {
        Datum::Boolean(value) => Ok(OrchestrationValue::Bool(*value)),
        Datum::Number(Number::Exact(value)) if value.is_integer() => i64::try_from(value.numer())
            .map(OrchestrationValue::Integer)
            .map_err(|_| SchemeAdapterError::Conversion("integer outside i64".into())),
        Datum::Number(Number::Inexact(value)) if value.is_finite() => {
            Ok(OrchestrationValue::Number(*value))
        }
        Datum::Number(Number::Inexact(_)) => {
            Err(SchemeAdapterError::Conversion("non-finite number".into()))
        }
        Datum::Number(_) => Err(SchemeAdapterError::Conversion(
            "number requires an explicit Scheme datum projection".into(),
        )),
        Datum::String(value) => Ok(OrchestrationValue::Text(value.clone())),
        Datum::Bytevector(value) => Ok(OrchestrationValue::Bytes(value.clone())),
        Datum::Symbol(value) if value == "null" => Ok(OrchestrationValue::Null),
        Datum::List(values, None) if values.first() == Some(&Datum::Symbol("map".into())) => {
            let mut map = BTreeMap::new();
            for pair in &values[1..] {
                let Datum::List(pair, None) = pair else {
                    return Err(SchemeAdapterError::Conversion("invalid map pair".into()));
                };
                if pair.len() != 2 {
                    return Err(SchemeAdapterError::Conversion(
                        "invalid map pair length".into(),
                    ));
                }
                let (Datum::String(key) | Datum::Symbol(key)) = &pair[0] else {
                    return Err(SchemeAdapterError::Conversion(
                        "map key must be text".into(),
                    ));
                };
                let std::collections::btree_map::Entry::Vacant(entry) = map.entry(key.clone())
                else {
                    return Err(SchemeAdapterError::Conversion("duplicate map key".into()));
                };
                entry.insert(child(&pair[1])?);
            }
            Ok(OrchestrationValue::Map(map))
        }
        Datum::List(values, None) if values.first() == Some(&Datum::Symbol("media".into())) => {
            let mut media_type = None;
            let mut uri = None;
            let mut bytes = None;
            let mut reference = None;
            let mut metadata = BTreeMap::new();
            let mut fields = std::collections::BTreeSet::new();
            for field in &values[1..] {
                let Datum::List(pair, None) = field else {
                    return Err(SchemeAdapterError::Conversion("invalid media field".into()));
                };
                if pair.len() != 2 {
                    return Err(SchemeAdapterError::Conversion(
                        "invalid media field length".into(),
                    ));
                }
                let Datum::Symbol(name) = &pair[0] else {
                    return Err(SchemeAdapterError::Conversion(
                        "media field name must be a symbol".into(),
                    ));
                };
                if !fields.insert(name.as_str()) {
                    return Err(SchemeAdapterError::Conversion(
                        "duplicate media field".into(),
                    ));
                }
                match name.as_str() {
                    "type" => {
                        if let Datum::String(value) = &pair[1] {
                            media_type = Some(value.clone());
                        } else {
                            return Err(SchemeAdapterError::Conversion(
                                "media type must be text".into(),
                            ));
                        }
                    }
                    "uri" => {
                        if let Datum::String(value) = &pair[1] {
                            uri = Some(value.clone());
                        } else {
                            return Err(SchemeAdapterError::Conversion(
                                "media uri must be text".into(),
                            ));
                        }
                    }
                    "bytes" => {
                        if let Datum::Bytevector(value) = &pair[1] {
                            bytes = Some(value.clone());
                        } else {
                            return Err(SchemeAdapterError::Conversion(
                                "media bytes must be a bytevector".into(),
                            ));
                        }
                    }
                    "reference" => {
                        let Datum::List(values, None) = &pair[1] else {
                            return Err(SchemeAdapterError::Conversion(
                                "media reference must be a list".into(),
                            ));
                        };
                        if values.len() != 2 {
                            return Err(SchemeAdapterError::Conversion(
                                "media reference needs namespace and key".into(),
                            ));
                        }
                        let Datum::String(namespace) = &values[0] else {
                            return Err(SchemeAdapterError::Conversion(
                                "media reference namespace must be text".into(),
                            ));
                        };
                        let Datum::String(key) = &values[1] else {
                            return Err(SchemeAdapterError::Conversion(
                                "media reference key must be text".into(),
                            ));
                        };
                        reference = Some(MediaReference {
                            namespace: namespace.clone(),
                            key: key.clone(),
                        });
                    }
                    "metadata" => {
                        let Datum::List(entries, None) = &pair[1] else {
                            return Err(SchemeAdapterError::Conversion(
                                "media metadata must be a list".into(),
                            ));
                        };
                        for entry in entries {
                            let Datum::List(entry, None) = entry else {
                                return Err(SchemeAdapterError::Conversion(
                                    "invalid media metadata".into(),
                                ));
                            };
                            if entry.len() != 2 {
                                return Err(SchemeAdapterError::Conversion(
                                    "invalid media metadata pair".into(),
                                ));
                            }
                            let Datum::String(key) = &entry[0] else {
                                return Err(SchemeAdapterError::Conversion(
                                    "media metadata key must be text".into(),
                                ));
                            };
                            let Datum::String(value) = &entry[1] else {
                                return Err(SchemeAdapterError::Conversion(
                                    "media metadata value must be text".into(),
                                ));
                            };
                            if metadata.insert(key.clone(), value.clone()).is_some() {
                                return Err(SchemeAdapterError::Conversion(
                                    "duplicate media metadata key".into(),
                                ));
                            }
                        }
                    }
                    _ => return Err(SchemeAdapterError::Conversion("unknown media field".into())),
                }
            }
            if [uri.is_some(), bytes.is_some(), reference.is_some()]
                .into_iter()
                .filter(|present| *present)
                .count()
                != 1
            {
                return Err(SchemeAdapterError::Conversion(
                    "media needs exactly one source or reference".into(),
                ));
            }
            Ok(OrchestrationValue::Media(MediaValue {
                media_type: media_type
                    .ok_or_else(|| SchemeAdapterError::Conversion("media type missing".into()))?,
                uri,
                bytes,
                reference,
                metadata,
            }))
        }
        Datum::List(values, None) => Ok(OrchestrationValue::List(
            values.iter().map(child).collect::<Result<_, _>>()?,
        )),
        _ => Err(SchemeAdapterError::Conversion(
            "unsupported Scheme datum".into(),
        )),
    }
}

/// Keep canonical capability types available at the orchestration boundary.
pub fn capability_reference(
    registry: &CapabilityRegistry,
    handle: CapabilityHandle,
    expected_kind: HandleKind,
) -> Result<HostReference, SchemeAdapterError> {
    registry
        .resolve(handle, expected_kind)
        .map_err(|_| SchemeAdapterError::WrongCapability)?;
    handle
        .into_host_reference()
        .map_err(|_| SchemeAdapterError::WrongCapability)
}

/// Resolve a canonical opaque host reference back through the capability
/// registry. Pointer identity and generation checks stay in `parrot_scheme`,
/// so callers cannot forge an actor or timer capability by constructing text.
pub fn capability_from_reference(
    registry: &CapabilityRegistry,
    reference: &HostReference,
    expected_kind: HandleKind,
) -> Result<CapabilityHandle, SchemeAdapterError> {
    let handle = CapabilityHandle::from_host_reference(reference, expected_kind)
        .map_err(|_| SchemeAdapterError::WrongCapability)?;
    registry
        .resolve(handle, expected_kind)
        .map_err(|_| SchemeAdapterError::WrongCapability)?;
    Ok(handle)
}

/// Complete a VM-owned asynchronous continuation with one orchestration value.
/// The token remains authoritative for completion count, generation and result
/// contract. A late completion is reported as `false` by `PendingToken`.
pub fn complete_pending(
    token: &PendingToken,
    value: &OrchestrationValue,
) -> Result<bool, SchemeAdapterError> {
    complete_pending_with_projection(token, value, SchemeProjection::Native)
}

/// The result schema selects the projection. Never infer it from byte content.
pub fn complete_pending_with_projection(
    token: &PendingToken,
    value: &OrchestrationValue,
    projection: SchemeProjection,
) -> Result<bool, SchemeAdapterError> {
    let datum = projection.input(value)?;
    token
        .succeed(vec![datum])
        .map_err(|error| SchemeAdapterError::Execution(error.to_string()))
}

/// Fail a VM-owned continuation while preserving the VM's structured error
/// kind. This is the only adapter helper needed by an external worker callback
/// to return an error without entering the VM thread itself.
pub fn fail_pending(token: &PendingToken, message: impl Into<String>) -> bool {
    token.fail(VmError::new(ErrorKind::Host, message.into()))
}

/// Stable VM-neutral state persisted for a Scheme host continuation.
///
/// `PendingToken` itself deliberately never crosses this boundary. It contains
/// VM, fiber and generation identity and is therefore only valid in the
/// resident VM that created it. A host persists this record before admitting an
/// external operation, then resolves it with a version CAS. A new VM can load a
/// terminal record and replay its explicit projection into a newly-created
/// token. The projection is an orchestration value, not an authoritative Scheme
/// datum.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeContinuationRecord {
    pub protocol_version: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<SchemeContinuationAdmission>,
    pub continuation_id: String,
    pub application_id: String,
    pub tenant_id: String,
    pub run_id: String,
    pub node_id: String,
    pub step_id: String,
    pub generation: u64,
    pub operation_id: String,
    pub procedure: String,
    pub payload_digest: String,
    pub deadline_unix_ms: Option<u64>,
    pub version: u64,
    pub state: SchemeContinuationState,
    pub updated_at_unix_ms: u64,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SchemeContinuationState {
    Pending,
    Completed {
        output: OrchestrationValue,
    },
    Failed {
        code: String,
        message: String,
        retryable: bool,
    },
    Cancelled,
    Unknown {
        reason: String,
        retryable: bool,
    },
}

impl SchemeContinuationRecord {
    pub const PROTOCOL_VERSION: u16 = 1;

    pub fn validate(&self) -> Result<(), SchemeContinuationError> {
        self.validate_admission()?;
        for (name, value) in [
            ("continuation_id", &self.continuation_id),
            ("application_id", &self.application_id),
            ("tenant_id", &self.tenant_id),
            ("run_id", &self.run_id),
            ("node_id", &self.node_id),
            ("step_id", &self.step_id),
            ("operation_id", &self.operation_id),
            ("procedure", &self.procedure),
            ("payload_digest", &self.payload_digest),
        ] {
            if value.trim().is_empty() {
                return Err(SchemeContinuationError::Invalid(format!(
                    "{name} must not be empty"
                )));
            }
        }
        // Legacy files with an exhausted revision remain readable for
        // inspection. They cannot be resolved or published into a VM.
        if self.version == 0
            || (self.admission.is_some() && self.version != self.state.record_version())
        {
            return Err(SchemeContinuationError::Invalid(
                "continuation version does not match its state".into(),
            ));
        }
        if self.generation == 0 {
            return Err(SchemeContinuationError::Invalid(
                "continuation generation must be non-zero".into(),
            ));
        }
        Ok(())
    }

    pub fn pending(request: SchemeContinuationRequest) -> Result<Self, SchemeContinuationError> {
        let record = Self {
            protocol_version: Self::PROTOCOL_VERSION,
            admission: None,
            continuation_id: request.continuation_id,
            application_id: request.application_id,
            tenant_id: request.tenant_id,
            run_id: request.run_id,
            node_id: request.node_id,
            step_id: request.step_id,
            generation: request.generation,
            operation_id: request.operation_id,
            procedure: request.procedure,
            payload_digest: request.payload_digest,
            deadline_unix_ms: request.deadline_unix_ms,
            version: 1,
            state: SchemeContinuationState::Pending,
            updated_at_unix_ms: now_unix_ms(),
        };
        record.validate()?;
        Ok(record)
    }

    fn resolved(&self, state: SchemeContinuationState) -> Result<Self, SchemeContinuationError> {
        if self.version != 1 || !matches!(self.state, SchemeContinuationState::Pending) {
            return Err(SchemeContinuationError::Invalid(
                "expected a pending continuation at revision 1".into(),
            ));
        }
        let mut next = self.clone();
        next.version = 2;
        next.state = state;
        next.updated_at_unix_ms = now_unix_ms();
        next.validate()?;
        Ok(next)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemeContinuationRequest {
    pub continuation_id: String,
    pub application_id: String,
    pub tenant_id: String,
    pub run_id: String,
    pub node_id: String,
    pub step_id: String,
    pub generation: u64,
    pub operation_id: String,
    pub procedure: String,
    pub payload_digest: String,
    pub deadline_unix_ms: Option<u64>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SchemeContinuationError {
    #[error("continuation is invalid: {0}")]
    Invalid(String),
    #[error("continuation was not found: {0}")]
    NotFound(String),
    #[error("continuation already exists: {0}")]
    AlreadyExists(String),
    #[error("continuation version conflict for {id}: expected {expected}, actual {actual}")]
    Conflict {
        id: String,
        expected: u64,
        actual: u64,
    },
    #[error("continuation store failed: {0}")]
    Store(String),
    #[error("continuation request fenced: {0}")]
    Fenced(String),
    #[error("business outcome unknown for operation {operation_id}: {reason}")]
    OutcomeUnknown {
        operation_id: String,
        reason: String,
    },
    #[error("continuation outcome unknown for {id} (request {request_id}): {reason}")]
    Unknown {
        id: String,
        request_id: String,
        reason: String,
    },
}

#[async_trait]
pub trait SchemeContinuationStore: Send + Sync {
    async fn load(
        &self,
        continuation_id: &str,
    ) -> Result<Option<SchemeContinuationRecord>, SchemeContinuationError>;
    async fn create(&self, record: SchemeContinuationRecord)
        -> Result<(), SchemeContinuationError>;
    async fn resolve(
        &self,
        continuation_id: &str,
        expected_version: u64,
        state: SchemeContinuationState,
    ) -> Result<SchemeContinuationRecord, SchemeContinuationError>;
}

#[derive(Clone, Default)]
pub struct InMemorySchemeContinuationStore {
    records: Arc<std::sync::RwLock<BTreeMap<String, SchemeContinuationRecord>>>,
}

#[async_trait]
impl SchemeContinuationStore for InMemorySchemeContinuationStore {
    async fn load(
        &self,
        continuation_id: &str,
    ) -> Result<Option<SchemeContinuationRecord>, SchemeContinuationError> {
        self.records
            .read()
            .map_err(|_| SchemeContinuationError::Store("continuation lock poisoned".into()))
            .map(|records| records.get(continuation_id).cloned())
    }

    async fn create(
        &self,
        record: SchemeContinuationRecord,
    ) -> Result<(), SchemeContinuationError> {
        record.validate_create()?;
        let mut records = self
            .records
            .write()
            .map_err(|_| SchemeContinuationError::Store("continuation lock poisoned".into()))?;
        if records.contains_key(&record.continuation_id) {
            return Err(SchemeContinuationError::AlreadyExists(
                record.continuation_id,
            ));
        }
        records.insert(record.continuation_id.clone(), record);
        Ok(())
    }

    async fn resolve(
        &self,
        continuation_id: &str,
        expected_version: u64,
        state: SchemeContinuationState,
    ) -> Result<SchemeContinuationRecord, SchemeContinuationError> {
        if matches!(&state, SchemeContinuationState::Pending) {
            return Err(SchemeContinuationError::Invalid(
                "continuation resolution must be terminal".into(),
            ));
        }
        let mut records = self
            .records
            .write()
            .map_err(|_| SchemeContinuationError::Store("continuation lock poisoned".into()))?;
        let current = records
            .get(continuation_id)
            .cloned()
            .ok_or_else(|| SchemeContinuationError::NotFound(continuation_id.into()))?;
        if current.version != expected_version {
            return Err(SchemeContinuationError::Conflict {
                id: continuation_id.into(),
                expected: expected_version,
                actual: current.version,
            });
        }
        if !matches!(current.state, SchemeContinuationState::Pending) {
            return Err(SchemeContinuationError::Conflict {
                id: continuation_id.into(),
                expected: expected_version,
                actual: current.version,
            });
        }
        let next = current.resolved(state)?;
        records.insert(continuation_id.into(), next.clone());
        Ok(next)
    }
}

/// File-backed continuation store for single-host multi-process recovery.
/// Records use a namespace-hashed directory, stable advisory locks, synced
/// temporary files and atomic rename. Cross-host deployments must provide the
/// same CAS contract through the orchestration Durable Service.
#[derive(Clone)]
pub struct FileSchemeContinuationStore {
    root: Arc<PathBuf>,
    stale_lock_after: Duration,
    #[cfg(test)]
    before_publish: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    sync_parent: fn(&Path) -> std::io::Result<()>,
}

impl FileSchemeContinuationStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::new_in_namespace(root, "default")
    }

    pub fn new_in_namespace(root: impl Into<PathBuf>, namespace: &str) -> Self {
        Self {
            root: Arc::new(
                root.into()
                    .join("scheme-continuations")
                    .join(hash_id(namespace)),
            ),
            stale_lock_after: Duration::from_secs(30),
            #[cfg(test)]
            before_publish: None,
            #[cfg(test)]
            sync_parent: sync_directory,
        }
    }

    pub fn with_stale_lock_after(mut self, duration: Duration) -> Self {
        self.stale_lock_after = duration;
        self
    }

    fn path_for(&self, id: &str) -> PathBuf {
        self.root.join(format!("{}.json", hash_id(id)))
    }

    fn read(&self, id: &str) -> Result<Option<SchemeContinuationRecord>, SchemeContinuationError> {
        let path = self.path_for(id);
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(SchemeContinuationError::Store(error.to_string())),
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
        let record: SchemeContinuationRecord = serde_json::from_slice(&bytes)
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
        record.validate()?;
        if record.continuation_id != id {
            return Err(SchemeContinuationError::Invalid(
                "continuation record does not match lookup key".into(),
            ));
        }
        Ok(Some(record))
    }

    fn write(
        &self,
        record: &SchemeContinuationRecord,
        owner: &FileContinuationLock,
    ) -> Result<(), SchemeContinuationError> {
        fs::create_dir_all(self.root.as_ref())
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
        let path = self.path_for(&record.continuation_id);
        let bytes = serde_json::to_vec(record)
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
        if serde_json::from_slice::<SchemeContinuationRecord>(&bytes)
            .as_ref()
            .ok()
            != Some(record)
        {
            return Err(SchemeContinuationError::Invalid(
                "lossy continuation projection".into(),
            ));
        }
        let temporary = self.root.join(format!(
            ".{}.{}.tmp",
            hash_id(&record.continuation_id),
            uuid::Uuid::new_v4()
        ));
        let mut file = File::create_new(&temporary)
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
        let result = (|| {
            file.write_all(&bytes)
                .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
            file.sync_all()
                .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
            drop(file);
            #[cfg(test)]
            if let Some(hook) = &self.before_publish {
                hook();
            }
            // Sync can outlast the parent budget. Expiry must still allow
            // cancellation or recording an uncertain business outcome.
            if !owner.is_current()
                || (record.admission.is_some()
                    && matches!(
                        record.state,
                        SchemeContinuationState::Pending
                            | SchemeContinuationState::Completed { .. }
                    )
                    && record
                        .deadline_unix_ms
                        .is_none_or(|deadline| now_unix_ms() >= deadline))
            {
                return Err(SchemeContinuationError::Fenced(
                    record.continuation_id.clone(),
                ));
            }
            fs::rename(&temporary, &path)
                .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
            #[cfg(test)]
            let sync_directory = self.sync_parent;
            sync_directory(&self.root).map_err(|error| SchemeContinuationError::OutcomeUnknown {
                operation_id: record.operation_id.clone(),
                reason: format!("continuation directory sync after publication: {error}"),
            })
        })();
        let _ = fs::remove_file(temporary);
        result
    }

    async fn acquire(&self, id: &str) -> Result<FileContinuationLock, SchemeContinuationError> {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return self.lock(id);
        };
        let store = self.clone();
        let id = id.to_owned();
        // Dropping a blocking JoinHandle does not stop a queued or running
        // waiter. Closing the receiver also cancels retries in the worker.
        let (tx, rx) = tokio::sync::oneshot::channel();
        runtime.spawn_blocking(move || {
            let result = store.lock_while(&id, || !tx.is_closed());
            let _ = tx.send(result);
        });
        rx.await
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?
    }

    fn lock(&self, id: &str) -> Result<FileContinuationLock, SchemeContinuationError> {
        self.lock_while(id, || true)
    }

    fn lock_while(
        &self,
        id: &str,
        waiting: impl Fn() -> bool,
    ) -> Result<FileContinuationLock, SchemeContinuationError> {
        let check_waiter = || {
            if waiting() {
                Ok(())
            } else {
                Err(SchemeContinuationError::Fenced(id.into()))
            }
        };
        check_waiter()?;
        let path = self.path_for(id).with_extension("lock");
        fs::create_dir_all(self.root.as_ref())
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
        // Never rename or remove this inode. Serialize the stale probe,
        // reclamation, publication and owner cleanup across local processes.
        let guard = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.with_extension("guard"))
            .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
        let mut locked = false;
        for _ in 0..500 {
            check_waiter()?;
            if !locked {
                match guard.try_lock() {
                    Ok(()) => locked = true,
                    Err(std::fs::TryLockError::WouldBlock) => {
                        thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                    Err(std::fs::TryLockError::Error(error)) => {
                        return Err(SchemeContinuationError::Store(error.to_string()));
                    }
                }
            }
            check_waiter()?;
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(mut file) => {
                    let token = uuid::Uuid::new_v4().to_string();
                    let record = ContinuationLockRecord {
                        owner_pid: std::process::id(),
                        token: token.clone(),
                        created_unix_ms: now_unix_ms(),
                    };
                    let bytes = serde_json::to_vec(&record)
                        .map_err(|error| SchemeContinuationError::Store(error.to_string()))?;
                    if let Err(error) = file.write_all(&bytes).and_then(|_| file.sync_all()) {
                        drop(file);
                        let _ = fs::remove_file(&path);
                        return Err(SchemeContinuationError::Store(error.to_string()));
                    }
                    return Ok(FileContinuationLock {
                        path,
                        token,
                        _guard: guard,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let stale = fs::read(&path)
                        .ok()
                        .and_then(|bytes| {
                            serde_json::from_slice::<ContinuationLockRecord>(&bytes).ok()
                        })
                        .map(|record| {
                            continuation_lock_is_stale(
                                &record,
                                now_unix_ms(),
                                self.stale_lock_after,
                            )
                        })
                        .unwrap_or_else(|| {
                            fs::metadata(&path)
                                .and_then(|metadata| metadata.modified())
                                .ok()
                                .and_then(|modified| modified.elapsed().ok())
                                .is_some_and(|age| age > self.stale_lock_after)
                        });
                    if stale {
                        // Claim the stale path with an atomic rename before
                        // removing it. A direct remove can race a replacement
                        // owner that created a fresh lock after the stale
                        // probe and delete that owner's lock.
                        let reclaim = path.with_extension(format!(
                            "lock.reclaim-{}-{}",
                            std::process::id(),
                            CONTINUATION_LOCK_NONCE.fetch_add(1, Ordering::Relaxed)
                        ));
                        check_waiter()?;
                        match fs::rename(&path, &reclaim) {
                            Ok(()) => {
                                let _ = fs::remove_file(reclaim);
                                continue;
                            }
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                                continue;
                            }
                            Err(_) => {}
                        }
                    } else {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
                Err(error) => return Err(SchemeContinuationError::Store(error.to_string())),
            }
        }
        Err(SchemeContinuationError::Store(
            "timed out waiting for continuation lock".into(),
        ))
    }
}

struct FileContinuationLock {
    path: PathBuf,
    token: String,
    _guard: File,
}

static CONTINUATION_LOCK_NONCE: AtomicU64 = AtomicU64::new(0);

impl FileContinuationLock {
    fn is_current(&self) -> bool {
        fs::read(&self.path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<ContinuationLockRecord>(&bytes).ok())
            .is_some_and(|record| {
                record.token == self.token && record.owner_pid == std::process::id()
            })
    }
}

impl Drop for FileContinuationLock {
    fn drop(&mut self) {
        if self.is_current() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct ContinuationLockRecord {
    owner_pid: u32,
    token: String,
    created_unix_ms: u64,
}

fn process_exists(pid: u32) -> bool {
    if pid == std::process::id() {
        return true;
    }
    #[cfg(unix)]
    {
        // kill(pid, 0) probes existence without sending a signal. EPERM still
        // means that the process exists but is not inspectable by this user.
        let result = unsafe { libc::kill(pid as libc::pid_t, 0) };
        result == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

fn continuation_lock_is_stale(
    record: &ContinuationLockRecord,
    now_unix_ms: u64,
    stale_after: Duration,
) -> bool {
    if process_exists(record.owner_pid) {
        return false;
    }
    record
        .created_unix_ms
        .saturating_add(stale_after.as_millis() as u64)
        <= now_unix_ms
}

#[async_trait]
impl SchemeContinuationStore for FileSchemeContinuationStore {
    async fn load(
        &self,
        continuation_id: &str,
    ) -> Result<Option<SchemeContinuationRecord>, SchemeContinuationError> {
        self.read(continuation_id)
    }

    async fn create(
        &self,
        record: SchemeContinuationRecord,
    ) -> Result<(), SchemeContinuationError> {
        let owner = self.acquire(&record.continuation_id).await?;
        record.validate_create()?;
        if self.read(&record.continuation_id)?.is_some() {
            return Err(SchemeContinuationError::AlreadyExists(
                record.continuation_id,
            ));
        }
        self.write(&record, &owner)
    }

    async fn resolve(
        &self,
        continuation_id: &str,
        expected_version: u64,
        state: SchemeContinuationState,
    ) -> Result<SchemeContinuationRecord, SchemeContinuationError> {
        if matches!(&state, SchemeContinuationState::Pending) {
            return Err(SchemeContinuationError::Invalid(
                "continuation resolution must be terminal".into(),
            ));
        }
        let owner = self.acquire(continuation_id).await?;
        let current = self
            .read(continuation_id)?
            .ok_or_else(|| SchemeContinuationError::NotFound(continuation_id.into()))?;
        if current.version != expected_version
            || !matches!(current.state, SchemeContinuationState::Pending)
        {
            return Err(SchemeContinuationError::Conflict {
                id: continuation_id.into(),
                expected: expected_version,
                actual: current.version,
            });
        }
        let next = current.resolved(state)?;
        self.write(&next, &owner)?;
        Ok(next)
    }
}

/// Persist a terminal state before publishing it to a resident token. If the
/// token belongs to an old VM and rejects the late completion, the durable
/// record remains authoritative and can be replayed into a fresh token.
pub async fn resolve_pending_with_store(
    store: &dyn SchemeContinuationStore,
    record: &SchemeContinuationRecord,
    token: &PendingToken,
    state: SchemeContinuationState,
) -> Result<bool, SchemeContinuationError> {
    let resolved = commit_continuation(store, record, state).await?;
    continuation_admission::publish_checked(&resolved, token)
}

/// Replay a persisted terminal projection into a token created by a restarted
/// VM. Pending records are intentionally left untouched.
pub fn replay_continuation(
    record: &SchemeContinuationRecord,
    token: &PendingToken,
) -> Result<bool, SchemeAdapterError> {
    if record.admission.is_some() {
        return Err(SchemeAdapterError::Conversion(
            "bound continuation requires replay_stored_continuation".into(),
        ));
    }
    record
        .validate()
        .map_err(|error| SchemeAdapterError::Conversion(error.to_string()))?;
    publish_continuation(record, token)
}

fn publish_continuation(
    record: &SchemeContinuationRecord,
    token: &PendingToken,
) -> Result<bool, SchemeAdapterError> {
    if record.version != record.state.record_version() {
        return Err(SchemeAdapterError::Conversion(
            "continuation version does not match its state".into(),
        ));
    }
    match &record.state {
        SchemeContinuationState::Pending => Ok(false),
        SchemeContinuationState::Completed { output } => {
            complete_pending_with_projection(token, output, record.projection())
        }
        SchemeContinuationState::Failed { message, .. } => Ok(fail_pending(token, message.clone())),
        SchemeContinuationState::Cancelled => Ok(token.fail(VmError::new(
            ErrorKind::Cancelled,
            "Scheme continuation cancelled",
        ))),
        SchemeContinuationState::Unknown { reason, .. } => Ok(fail_pending(token, reason.clone())),
    }
}

fn hash_id(value: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(value.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[allow(dead_code)]
fn _canonical_types_are_linked(
    _template: Option<SharedTemplate>,
    _actor: Option<SchemeActor>,
    _kind: HandleKind,
) {
}

#[cfg(test)]
mod tests {
    use super::*;
    use parrot_orchestration_core::{
        BudgetSnapshot, CapabilitySet, Metadata, RunState, TraceContext,
    };
    use parrot_scheme::CapabilityPayload;
    use std::time::Instant;

    fn node_spec() -> NodeSpec {
        NodeSpec {
            id: "scheme".into(),
            kind: "scheme.node".into(),
            version: "1".into(),
            input_schema: parrot_orchestration_core::SchemaDescriptor::any("input").unwrap(),
            output_schema: parrot_orchestration_core::SchemaDescriptor::any("output").unwrap(),
            config: OrchestrationValue::Null,
            execution: parrot_orchestration_core::ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        }
    }

    fn node_context() -> NodeContext {
        NodeContext {
            application_id: "app".into(),
            runtime_id: "runtime".into(),
            flow_version: 1,
            tenant_id: "tenant".into(),
            run_id: "run".into(),
            node_id: "scheme".into(),
            step_id: "step".into(),
            attempt: 1,
            input: OrchestrationValue::text("hello"),
            state: RunState::new(OrchestrationValue::text("state")),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(5, 1_000),
            trace: TraceContext::default(),
            deadline_unix_ms: None,
        }
    }

    #[tokio::test]
    async fn receipt_lookup_timeout_keeps_identity_and_drops_the_read() {
        struct Stalled(Arc<AtomicU64>);
        struct ReadGuard(Arc<AtomicU64>);
        impl Drop for ReadGuard {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        #[async_trait]
        impl SchemeReceiptSource for Stalled {
            async fn lookup(
                &self,
                _: &NodeSpec,
                _: &NodeContext,
                _: &str,
            ) -> Result<Option<OrchestrationValue>, parrot_orchestration_runtime::RuntimeError>
            {
                let _guard = ReadGuard(self.0.clone());
                std::future::pending().await
            }
        }
        let host = parrot_scheme::Registry::new().build();
        let scope = host
            .scope(&[], Instant::now() + Duration::from_secs(1))
            .unwrap();
        let dropped = Arc::new(AtomicU64::new(0));
        let mut node = SchemeNode::new(scope, "unused.ss", "(import (rnrs)) 1")
            .with_receipts(Arc::new(Stalled(dropped.clone())));
        for (limit, count) in [(Duration::ZERO, 0), (Duration::from_millis(10), 1)] {
            node = node.with_lookup_timeout(limit);
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                node.recover_attempt(&node_spec(), &node_context()),
            )
            .await
            .unwrap();
            assert!(
                matches!(result, Err(parrot_orchestration_runtime::RuntimeError::Unknown { operation_id,.. }) if operation_id=="run:step")
            );
            assert_eq!(dropped.load(Ordering::SeqCst), count);
        }
    }

    #[tokio::test]
    async fn receipt_lookup_rejects_late_success_without_polling_again() {
        struct Late;
        #[async_trait]
        impl SchemeReceiptSource for Late {
            async fn lookup(
                &self,
                _: &NodeSpec,
                _: &NodeContext,
                _: &str,
            ) -> Result<Option<OrchestrationValue>, parrot_orchestration_runtime::RuntimeError>
            {
                std::thread::sleep(Duration::from_millis(10));
                Ok(Some(OrchestrationValue::Integer(8)))
            }
        }
        let host = parrot_scheme::Registry::new().build();
        let scope = host
            .scope(&[], Instant::now() + Duration::from_secs(1))
            .unwrap();
        let node = SchemeNode::new(scope, "unused.ss", "(import (rnrs)) 1")
            .with_receipts(Arc::new(Late))
            .with_lookup_timeout(Duration::from_millis(2));
        assert!(
            matches!(node.confirm_resolution(&node_spec(), &node_context(), "run:step",
            &OrchestrationValue::Integer(8)).await,
            Err(parrot_orchestration_runtime::RuntimeError::Unknown { operation_id,.. }) if operation_id=="run:step")
        );
    }

    #[tokio::test]
    async fn receipt_recovery_checks_identity_and_reconfirms_the_output() {
        use parrot_orchestration_runtime::{ResolutionProof, RuntimeError};
        struct Source(AtomicU64);
        #[async_trait]
        impl SchemeReceiptSource for Source {
            async fn lookup(
                &self,
                _: &NodeSpec,
                ctx: &NodeContext,
                operation: &str,
            ) -> Result<Option<OrchestrationValue>, RuntimeError> {
                assert_eq!(operation, "run:step");
                assert_eq!(ctx.tenant_id, "tenant");
                Ok(match self.0.fetch_add(1, Ordering::SeqCst) {
                    0 | 4 => None,
                    1 | 2 => Some(OrchestrationValue::Integer(8)),
                    _ => Some(OrchestrationValue::Integer(9)),
                })
            }
        }
        let host = parrot_scheme::Registry::new().build();
        let scope = host
            .scope(&[], Instant::now() + Duration::from_secs(1))
            .unwrap();
        let source = Arc::new(Source(AtomicU64::new(0)));
        let node =
            SchemeNode::new(scope, "unused.ss", "(import (rnrs)) 0").with_receipts(source.clone());
        let spec = node_spec();
        let mut ctx = node_context();
        let op = node.interrupted_operation_id(&spec, &ctx).unwrap();
        assert!(node
            .resolution_proof(&spec, &ctx, "run:other")
            .await
            .is_err());
        ctx.attempt = 0;
        assert!(node.recover_attempt(&spec, &ctx).await.is_err());
        ctx.attempt = 1;
        ctx.node_id = "other".into();
        assert!(node.recover_attempt(&spec, &ctx).await.is_err());
        ctx.node_id = spec.id.clone();
        assert_eq!(source.0.load(Ordering::SeqCst), 0);
        assert!(node.recover_attempt(&spec, &ctx).await.unwrap().is_none());
        let first = OrchestrationValue::Integer(8);
        assert_eq!(
            node.resolution_proof(&spec, &ctx, &op).await.unwrap(),
            ResolutionProof::Ready(first.clone())
        );
        node.confirm_resolution(&spec, &ctx, &op, &first)
            .await
            .unwrap();
        for _ in 0..2 {
            assert!(
                matches!(node.confirm_resolution(&spec, &ctx, &op, &first).await,
                Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == op)
            );
        }
        assert!(matches!(
            node.recover_attempt(&spec, &ctx).await.unwrap(),
            Some(NodeOutcome::Completed {
                output: OrchestrationValue::Integer(9),
                state_patch: None
            })
        ));
    }

    #[test]
    fn structured_scheme_errors_keep_unknown_deadline_and_cancelled_categories() {
        assert!(matches!(
            classify_scheme_error(parrot_scheme::Error::OutcomeUnknown),
            SchemeAdapterError::Unknown(_)
        ));
        assert!(matches!(
            classify_scheme_error(parrot_scheme::Error::Deadline),
            SchemeAdapterError::Deadline
        ));
        assert!(matches!(
            classify_scheme_error(parrot_scheme::Error::Scheme(VmError::new(
                ErrorKind::Cancelled,
                "cancelled"
            ))),
            SchemeAdapterError::Cancelled
        ));
        assert!(matches!(
            classify_scheme_error(parrot_scheme::Error::Revoked),
            SchemeAdapterError::Execution(_)
        ));
    }

    #[tokio::test]
    async fn scheme_node_maps_context_deadline_to_unknown() {
        let host = parrot_scheme::Registry::new().build();
        let context = host
            .scope(&[], Instant::now() + Duration::from_secs(1))
            .unwrap();
        let node = SchemeNode::new(context, "deadline.ss", "(import (rnrs)) 1");
        let mut node_context = node_context();
        node_context.deadline_unix_ms = Some(now_unix_ms().saturating_sub(1));

        let outcome = node.execute(&node_spec(), node_context).await.unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, reason }
                if operation_id == "run:step"
                    && reason.contains("deadline")
        ));
    }

    #[tokio::test]
    async fn scheme_node_maps_host_shutdown_to_unknown() {
        let mut registry = parrot_scheme::Registry::new();
        registry
            .service("wait.service/v1", |_, _| async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(Datum::Boolean(true))
            })
            .unwrap();
        let host = registry.build();
        let context = host
            .scope(
                &["wait.service/v1"],
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        let node = SchemeNode::new(
            context,
            "unknown.ss",
            "(import (rnrs) (parrot component)) (component-call \"wait.service/v1\" 0)",
        );
        let task = tokio::spawn(async move { node.execute(&node_spec(), node_context()).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        host.close();

        let outcome = task.await.unwrap().unwrap();
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, .. } if operation_id == "run:step"
        ));
    }

    #[tokio::test]
    async fn scheme_node_maps_cancellation_to_cancelled_error() {
        let mut registry = parrot_scheme::Registry::new();
        registry
            .service("wait.service/v1", |_, _| async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(Datum::Boolean(true))
            })
            .unwrap();
        let host = registry.build();
        let context = host
            .scope(
                &["wait.service/v1"],
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        let node = SchemeNode::new(
            context,
            "cancel.ss",
            "(import (rnrs) (parrot component)) (component-call \"wait.service/v1\" 0)",
        );
        let cancellation = CancellationHandle::new();
        let task = tokio::spawn({
            let cancellation = cancellation.clone();
            async move {
                node.execute_with_cancel(&node_spec(), node_context(), &cancellation)
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancellation.cancel();

        let error = task.await.unwrap().unwrap_err();
        assert!(matches!(error, NodeError::Cancelled));
    }

    #[test]
    fn tagged_conversion_preserves_media_and_maps() {
        let value = OrchestrationValue::Map(BTreeMap::from([(
            "media".into(),
            OrchestrationValue::Media(MediaValue {
                media_type: "image/png".into(),
                uri: None,
                bytes: Some(vec![1, 2, 3]),
                reference: None,
                metadata: BTreeMap::from([("alt".into(), "icon".into())]),
            }),
        )]));
        let round_trip = from_datum(&to_datum(&value).unwrap()).unwrap();
        assert_eq!(round_trip, value);
    }

    #[test]
    fn tagged_conversion_preserves_media_reference() {
        let value = OrchestrationValue::Media(MediaValue {
            media_type: "image/png".into(),
            uri: None,
            bytes: None,
            reference: Some(MediaReference {
                namespace: "tenant-a".into(),
                key: "sha256:abc".into(),
            }),
            metadata: BTreeMap::new(),
        });
        assert_eq!(from_datum(&to_datum(&value).unwrap()).unwrap(), value);
    }

    #[test]
    fn host_reference_requires_live_owner_and_expected_kind() {
        let mut registry = CapabilityRegistry::new(4);
        let handle = registry
            .register(
                HandleKind::Actor,
                CapabilityPayload::ActorPath("/user/orders".into()),
            )
            .unwrap();
        let reference = capability_reference(&registry, handle, HandleKind::Actor).unwrap();
        assert_eq!(
            capability_from_reference(&registry, &reference, HandleKind::Actor).unwrap(),
            handle
        );
        assert!(matches!(
            capability_from_reference(&registry, &reference, HandleKind::Timer),
            Err(SchemeAdapterError::WrongCapability)
        ));
        registry.revoke(handle).unwrap();
        assert!(matches!(
            capability_from_reference(&registry, &reference, HandleKind::Actor),
            Err(SchemeAdapterError::WrongCapability)
        ));
    }

    #[tokio::test]
    async fn resident_queue_deadline_does_not_wait_for_cancel_lock() {
        let (actor, _backend) = SchemeActor::start_local(
            Default::default(),
            "queue.ss",
            "(import (rnrs) (parrot actor)) (define (handle-message msg) msg)",
        )
        .await
        .unwrap();
        let node = ResidentSchemeNode::new(actor);
        let held = node.actor().lock().await;
        let spec = node_spec();
        let mut ctx = node_context();
        ctx.deadline_unix_ms = Some(now_unix_ms() + 30);
        let result = tokio::time::timeout(Duration::from_secs(1), node.execute(&spec, ctx))
            .await
            .expect("deadline waited for a busy actor")
            .unwrap();
        assert!(matches!(result, NodeOutcome::Unknown { .. }));
        drop(held);
        assert!(matches!(
            node.execute(&spec, node_context()).await,
            Ok(NodeOutcome::Completed { .. })
        ));
    }

    const COUNTER: &str = "(import (rnrs) (parrot actor))
        (define n 0)
        (define (handle-message msg)
          (set! n (+ n 1))
          (if (equal? msg \"hold\") (let loop () (loop)) n))";

    async fn counter_node() -> RestartableSchemeNode {
        RestartableSchemeNode::start(
            SchemeActorConfig {
                slice: 64,
                ..Default::default()
            },
            parrot_scheme::LocalActorBackend::new(),
            "counter.ss",
            COUNTER,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn shared_resident_uses_actor_generation_and_never_wraps() {
        let (actor, _backend) = SchemeActor::start_local(Default::default(), "shared.ss", COUNTER)
            .await
            .unwrap();
        let first = ResidentSchemeNode::new(actor);
        let second = ResidentSchemeNode::from_shared_actor(first.actor().clone());
        let spec = node_spec();
        for (expected, node) in [(1, &first), (2, &second), (3, &first)] {
            assert!(matches!(
                node.execute(&spec, node_context()).await,
                Ok(NodeOutcome::Completed { output: OrchestrationValue::Integer(n), .. })
                    if n == expected
            ));
        }
        first.next_generation.store(u64::MAX, Ordering::Relaxed);
        assert!(matches!(first.execute(&spec, node_context()).await,
                         Err(NodeError::NonRetryable(message)) if message.contains("generation")));
        assert_eq!(first.actor().lock().await.generation(), 3);
        assert!(matches!(
            second.execute(&spec, node_context()).await,
            Ok(NodeOutcome::Completed {
                output: OrchestrationValue::Integer(4),
                ..
            })
        ));
    }

    #[tokio::test]
    async fn restartable_queue_cancellation_does_not_deliver_or_cancel_another_generation() {
        let node = counter_node().await;
        let spec = node_spec();
        let cancel = CancellationHandle::new();
        let held = node.actor.lock().await;
        let mut waiting = node.execute_with_cancel(&spec, node_context(), &cancel);
        assert!(futures::poll!(&mut waiting).is_pending());
        cancel.cancel();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), waiting).await,
            Ok(Err(NodeError::Cancelled))
        ));
        drop(held);
        assert!(matches!(
            node.execute_with_cancel(&spec, node_context(), &cancel)
                .await,
            Err(NodeError::Cancelled)
        ));
        assert!(matches!(
            node.execute(&spec, node_context()).await,
            Ok(NodeOutcome::Completed {
                output: OrchestrationValue::Integer(1),
                ..
            })
        ));
    }

    #[tokio::test]
    async fn restartable_interrupted_delivery_retires_vm_until_explicit_restart() {
        let node = counter_node().await;
        let spec = node_spec();
        for mode in ["drop", "cancel", "deadline"] {
            let mut ctx = node_context();
            ctx.input = OrchestrationValue::text("hold");
            if mode == "deadline" {
                ctx.deadline_unix_ms = Some(now_unix_ms() + 50);
            }
            let cancel = CancellationHandle::new();
            let mut pending = node.execute_with_cancel(&spec, ctx, &cancel);
            assert!(futures::poll!(&mut pending).is_pending());
            assert!(node.actor.try_lock().is_err());
            match mode {
                "drop" => drop(pending),
                "cancel" => {
                    cancel.cancel();
                    assert!(matches!(
                        tokio::time::timeout(Duration::from_secs(1), pending).await,
                        Ok(Err(NodeError::Cancelled))
                    ));
                }
                _ => assert!(matches!(
                    tokio::time::timeout(Duration::from_secs(1), pending).await,
                    Ok(Ok(NodeOutcome::Unknown { .. }))
                )),
            }
            assert!(!node.is_running().await, "{mode} kept a partial VM alive");
            assert!(matches!(
                node.execute(&spec, node_context()).await,
                Ok(NodeOutcome::Unknown { .. })
            ));
            node.restart().await.unwrap();
            assert!(matches!(
                node.execute(&spec, node_context()).await,
                Ok(NodeOutcome::Completed {
                    output: OrchestrationValue::Integer(1),
                    ..
                })
            ));
        }
    }

    #[tokio::test]
    async fn resident_scheme_actor_is_a_real_node_executor() {
        let (actor, _backend) = SchemeActor::start_local(
            Default::default(),
            "resident.ss",
            "(import (rnrs) (parrot actor)) (define (handle-message msg) msg)",
        )
        .await
        .expect("resident Scheme actor");
        let node = ResidentSchemeNode::new(actor);
        let spec = node_spec();
        let context = node_context();
        let outcome = node
            .execute(&spec, context)
            .await
            .expect("resident actor execution");
        assert!(matches!(
            outcome,
            NodeOutcome::Completed {
                output: OrchestrationValue::Text(ref value),
                ..
            } if value == "hello"
        ));
    }

    #[tokio::test]
    async fn resident_scheme_actor_honors_parent_deadline_as_unknown() {
        let (actor, _backend) = SchemeActor::start_local(
            Default::default(),
            "resident-deadline.ss",
            "(import (rnrs) (parrot actor)) (define (handle-message msg) msg)",
        )
        .await
        .expect("resident Scheme actor");
        let node = ResidentSchemeNode::new(actor);
        let mut context = node_context();
        context.deadline_unix_ms = Some(now_unix_ms().saturating_sub(1));
        let outcome = node
            .execute(&node_spec(), context)
            .await
            .expect("deadline should become an Unknown checkpoint");
        assert!(matches!(
            outcome,
            NodeOutcome::Unknown { operation_id, reason }
                if operation_id == "run:step" && reason.contains("deadline")
        ));
    }

    #[tokio::test]
    async fn resident_unknown_identity_survives_restart_and_generation_changes() {
        let node = counter_node().await;
        let spec = node_spec();
        for attempt in 1..=2 {
            let mut ctx = node_context();
            ctx.attempt = attempt;
            ctx.input = OrchestrationValue::text("hold");
            ctx.deadline_unix_ms = Some(now_unix_ms() + 50);
            let interrupted = node.execute(&spec, ctx).await.unwrap();
            assert!(!node.is_running().await);
            let stopped = node.execute(&spec, node_context()).await.unwrap();
            for outcome in [interrupted, stopped] {
                assert!(
                    matches!(outcome, NodeOutcome::Unknown { ref operation_id, .. }
                    if operation_id == "run:step"),
                    "{outcome:?}"
                );
            }
            node.restart().await.unwrap();
        }
    }

    #[tokio::test]
    async fn restartable_scheme_actor_rebuilds_vm_without_replaying_old_generation() {
        let backend = parrot_scheme::LocalActorBackend::new();
        let node = RestartableSchemeNode::start(
            Default::default(),
            backend,
            "restartable.ss",
            "(import (rnrs) (parrot actor)) (define (handle-message msg) msg)",
        )
        .await
        .expect("restartable Scheme actor");
        assert!(node.is_running().await);
        node.stop().await.expect("stop old VM");
        assert!(!node.is_running().await);

        let stopped = node
            .execute(&node_spec(), node_context())
            .await
            .expect("stopped actor is an Unknown checkpoint");
        assert!(matches!(stopped, NodeOutcome::Unknown { .. }));

        node.restart().await.expect("restart VM");
        let outcome = node
            .execute(&node_spec(), node_context())
            .await
            .expect("new VM execution");
        assert!(matches!(
            outcome,
            NodeOutcome::Completed {
                output: OrchestrationValue::Text(ref value),
                ..
            } if value == "hello"
        ));
    }

    #[tokio::test]
    async fn continuation_store_uses_version_cas_and_recovers_terminal_projection() {
        let store = InMemorySchemeContinuationStore::default();
        let record = SchemeContinuationRecord::pending(SchemeContinuationRequest {
            continuation_id: "continuation-1".into(),
            application_id: "app".into(),
            tenant_id: "tenant".into(),
            run_id: "run".into(),
            node_id: "node".into(),
            step_id: "step".into(),
            generation: 7,
            operation_id: "run:step:7".into(),
            procedure: "lookup".into(),
            payload_digest: "payload-digest".into(),
            deadline_unix_ms: None,
        })
        .unwrap();
        store.create(record.clone()).await.unwrap();
        assert!(matches!(
            store
                .resolve(
                    &record.continuation_id,
                    record.version,
                    SchemeContinuationState::Pending,
                )
                .await,
            Err(SchemeContinuationError::Invalid(_))
        ));
        let resolved = store
            .resolve(
                &record.continuation_id,
                record.version,
                SchemeContinuationState::Completed {
                    output: OrchestrationValue::text("done"),
                },
            )
            .await
            .unwrap();
        assert_eq!(resolved.version, 2);
        assert!(matches!(
            store
                .resolve(
                    &record.continuation_id,
                    record.version,
                    SchemeContinuationState::Cancelled,
                )
                .await,
            Err(SchemeContinuationError::Conflict { .. })
        ));
        assert_eq!(
            store.load(&record.continuation_id).await.unwrap().unwrap(),
            resolved
        );
    }

    #[tokio::test]
    async fn file_continuation_store_recovers_and_rejects_terminal_regression() {
        let root = std::env::temp_dir().join(format!(
            "parrot-scheme-continuation-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let store = FileSchemeContinuationStore::new_in_namespace(&root, "tenant");
        let record = SchemeContinuationRecord::pending(SchemeContinuationRequest {
            continuation_id: "continuation-file".into(),
            application_id: "app".into(),
            tenant_id: "tenant".into(),
            run_id: "run".into(),
            node_id: "node".into(),
            step_id: "step".into(),
            generation: 1,
            operation_id: "run:step:1".into(),
            procedure: "lookup".into(),
            payload_digest: "digest".into(),
            deadline_unix_ms: None,
        })
        .unwrap();
        store.create(record.clone()).await.unwrap();
        let resolved = store
            .resolve(
                &record.continuation_id,
                1,
                SchemeContinuationState::Unknown {
                    reason: "worker disconnected".into(),
                    retryable: true,
                },
            )
            .await
            .unwrap();
        let reopened = FileSchemeContinuationStore::new_in_namespace(&root, "tenant");
        fs::copy(
            reopened.path_for(&record.continuation_id),
            reopened.path_for("wrong-key"),
        )
        .unwrap();
        assert!(matches!(
            reopened.load("wrong-key").await,
            Err(SchemeContinuationError::Invalid(_))
        ));
        let mut exhausted = record.clone();
        exhausted.continuation_id = "exhausted".into();
        exhausted.version = u64::MAX;
        assert!(matches!(
            reopened.create(exhausted.clone()).await,
            Err(SchemeContinuationError::Invalid(_))
        ));
        // Inject a legacy record directly to exercise overflow recovery.
        reopened
            .write(&exhausted, &reopened.lock("exhausted").unwrap())
            .unwrap();
        assert!(matches!(
            reopened
                .resolve("exhausted", u64::MAX, SchemeContinuationState::Cancelled)
                .await,
            Err(SchemeContinuationError::Invalid(_))
        ));
        assert_eq!(reopened.load("exhausted").await.unwrap(), Some(exhausted));
        assert_eq!(
            reopened.load(&record.continuation_id).await.unwrap(),
            Some(resolved.clone())
        );
        assert!(matches!(
            reopened
                .resolve(
                    &record.continuation_id,
                    resolved.version,
                    SchemeContinuationState::Completed {
                        output: OrchestrationValue::Null,
                    },
                )
                .await,
            Err(SchemeContinuationError::Conflict { .. })
        ));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn continuation_lock_probe_preserves_live_owner_and_reclaims_dead_owner() {
        let live = ContinuationLockRecord {
            owner_pid: std::process::id(),
            token: "live".into(),
            created_unix_ms: 0,
        };
        assert!(!continuation_lock_is_stale(
            &live,
            u64::MAX,
            Duration::from_millis(1),
        ));

        let dead = ContinuationLockRecord {
            owner_pid: std::process::id().saturating_add(1_000_000),
            token: "dead".into(),
            created_unix_ms: 10,
        };
        assert!(continuation_lock_is_stale(
            &dead,
            20,
            Duration::from_millis(5),
        ));
        assert!(!continuation_lock_is_stale(
            &dead,
            12,
            Duration::from_millis(5),
        ));
    }

    #[test]
    fn continuation_lock_drop_does_not_remove_a_replacement_owner() {
        let root = std::env::temp_dir().join(format!(
            "parrot-scheme-lock-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        fs::create_dir_all(&root).unwrap();
        let path = root.join("continuation.lock");
        fs::write(
            &path,
            serde_json::to_vec(&ContinuationLockRecord {
                owner_pid: std::process::id(),
                token: "replacement".into(),
                created_unix_ms: now_unix_ms(),
            })
            .unwrap(),
        )
        .unwrap();
        let guard = FileContinuationLock {
            path: path.clone(),
            token: "old-owner".into(),
            _guard: File::open(&path).unwrap(),
        };
        drop(guard);
        assert!(path.exists());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn stale_continuation_lock_is_reclaimed_by_atomic_rename() {
        let root = std::env::temp_dir().join(format!(
            "parrot-scheme-stale-lock-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let store = FileSchemeContinuationStore::new_in_namespace(&root, "tenant")
            .with_stale_lock_after(Duration::from_millis(1));
        let path = store.path_for("stale").with_extension("lock");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            serde_json::to_vec(&ContinuationLockRecord {
                owner_pid: std::process::id().saturating_add(1_000_000),
                token: "dead-owner".into(),
                created_unix_ms: now_unix_ms().saturating_sub(100),
            })
            .unwrap(),
        )
        .unwrap();
        let guard = store.lock("stale").expect("stale lock should be reclaimed");
        let current: ContinuationLockRecord =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_ne!(current.token, "dead-owner");
        drop(guard);
        assert!(!path.exists());
        let _ = fs::remove_dir_all(root);
    }
}
