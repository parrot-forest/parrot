//! Legacy v1 transport and host. Only for migrating existing callers.

#![allow(deprecated)]

use async_trait::async_trait;
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, NodeContext, NodeOutcome, NodeSpec, OrchestrationEvent,
    OrchestrationValue, TraceContext,
};
use parrot_orchestration_runtime::{
    CancellationHandle, EventBus, InlineRuntime, NodeError, NodeExecutor, RunContextOverrides,
    RuntimeError,
};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub const SCHEME_PROTOCOL_VERSION: u16 = 1;

/// Opaque migration envelope for legacy transports. New code must use
/// `parrot-orchestration-scheme-adapter` with canonical `parrot_scheme::Datum`.
#[deprecated(note = "use parrot_scheme::Datum through parrot-orchestration-scheme-adapter")]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemeDatum {
    pub encoding: String,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SchemeMessageKind {
    Invoke,
    Run,
    Cancel,
    Observe,
    Event,
}

/// Stable transport envelope. The payload remains an opaque Scheme datum so
/// the VM can evolve its representation without changing the Rust ABI.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeWireEnvelope {
    pub protocol_version: u16,
    pub request_id: String,
    pub kind: SchemeMessageKind,
    pub application_id: String,
    pub tenant_id: String,
    pub run_id: Option<String>,
    pub node_id: Option<String>,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    pub capabilities: CapabilitySet,
    pub budget: BudgetSnapshot,
    pub payload: SchemeDatum,
}

impl SchemeWireEnvelope {
    pub fn validate(&self) -> Result<(), SchemeApiError> {
        if self.protocol_version != SCHEME_PROTOCOL_VERSION {
            return Err(SchemeApiError::ProtocolVersion {
                expected: SCHEME_PROTOCOL_VERSION,
                received: self.protocol_version,
            });
        }
        if self.request_id.trim().is_empty()
            || self.application_id.trim().is_empty()
            || self.tenant_id.trim().is_empty()
        {
            return Err(SchemeApiError::Rejected(
                "wire request_id, application_id and tenant_id must not be empty".into(),
            ));
        }
        if self.budget.max_steps == 0
            || self.budget.max_wall_time_ms == 0
            || self.budget.consumed_steps > self.budget.max_steps
            || self.budget.consumed_wall_time_ms > self.budget.max_wall_time_ms
        {
            return Err(SchemeApiError::BudgetInvalid(
                "wire budget must be non-zero and within its limits".into(),
            ));
        }
        self.payload.validate()
    }

    pub fn encode(&self) -> Result<Vec<u8>, SchemeApiError> {
        self.validate()?;
        serde_json::to_vec(self).map_err(|error| SchemeApiError::Decode(error.to_string()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SchemeApiError> {
        let envelope: Self = serde_json::from_slice(bytes)
            .map_err(|error| SchemeApiError::Decode(error.to_string()))?;
        envelope.validate()?;
        Ok(envelope)
    }
}

impl SchemeDatum {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            encoding: "parrot-scheme-datum-v1".into(),
            bytes,
        }
    }

    pub fn validate(&self) -> Result<(), SchemeApiError> {
        if self.encoding.trim().is_empty() {
            return Err(SchemeApiError::Decode(
                "scheme datum encoding must not be empty".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeCall {
    pub call_id: String,
    pub procedure: String,
    pub context: NodeContext,
    pub flow_version: u64,
    pub input_datum: SchemeDatum,
    pub deadline_unix_ms: Option<u64>,
    pub capability: String,
    pub capabilities: parrot_orchestration_core::CapabilitySet,
    pub budget: parrot_orchestration_core::BudgetSnapshot,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeReply {
    pub call_id: String,
    pub output: Option<OrchestrationValue>,
    pub output_datum: Option<SchemeDatum>,
    pub error: Option<SchemeError>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SchemeError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SchemeHostEvent {
    Orchestration(OrchestrationEvent),
    CallStarted {
        call_id: String,
    },
    CallCompleted {
        call_id: String,
    },
    CallCancelled {
        call_id: String,
    },
    RunStarted {
        run_id: String,
        flow_version: u64,
    },
    RunCompleted {
        run_id: String,
        output: OrchestrationValue,
    },
    RunFailed {
        run_id: String,
        error: SchemeError,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum SchemeApiError {
    #[error("scheme procedure rejected call: {0}")]
    Rejected(String),
    #[error("scheme wire decode failed: {0}")]
    Decode(String),
    #[error("scheme call cancelled")]
    Cancelled,
    #[error("scheme call deadline exceeded")]
    DeadlineExceeded,
    #[error("scheme protocol version mismatch: expected {expected}, received {received}")]
    ProtocolVersion { expected: u16, received: u16 },
    #[error("scheme reply call id does not match request")]
    CallIdMismatch,
    #[error("scheme run id is already registered: {0}")]
    RunExists(String),
    #[error("scheme run is already active: {0}")]
    RunActive(String),
    #[error("scheme run id is not registered: {0}")]
    RunNotFound(String),
    #[error("scheme flow version mismatch: expected {expected}, received {received}")]
    VersionMismatch { expected: u64, received: u64 },
    #[error("scheme capability denied: {0}")]
    CapabilityDenied(String),
    #[error("scheme budget is invalid: {0}")]
    BudgetInvalid(String),
    #[error("scheme procedure is not registered: {0}")]
    ProcedureNotFound(String),
    #[error("orchestration runtime failed: {0}")]
    Runtime(String),
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SchemeRunRequest {
    pub application_id: String,
    pub tenant_id: String,
    pub run_id: String,
    pub input: SchemeDatum,
    pub flow_version: u64,
    pub trace: TraceContext,
    pub deadline_unix_ms: Option<u64>,
    pub capabilities: CapabilitySet,
    pub budget: BudgetSnapshot,
}

#[async_trait]
pub trait SchemeProcedure: Send + Sync {
    async fn call(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError>;
}

#[async_trait]
pub trait SchemeHost: Send + Sync {
    async fn invoke(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError>;
    async fn cancel(&self, call_id: &str) -> Result<(), SchemeApiError>;
    async fn publish(&self, event: SchemeHostEvent) -> Result<(), SchemeApiError>;

    async fn run(&self, _request: SchemeRunRequest) -> Result<SchemeReply, SchemeApiError> {
        Err(SchemeApiError::Rejected(
            "run execution is not implemented by this host".into(),
        ))
    }

    async fn create_run(
        &self,
        _application_id: &str,
        _run_id: &str,
        _input: SchemeDatum,
    ) -> Result<(), SchemeApiError> {
        Err(SchemeApiError::Rejected(
            "run creation is not implemented by this host".into(),
        ))
    }

    async fn observe_run(&self, _run_id: &str) -> Result<Vec<SchemeHostEvent>, SchemeApiError> {
        Err(SchemeApiError::Rejected(
            "run observation is not implemented by this host".into(),
        ))
    }
}

#[derive(Clone)]
struct SchemeRunEntry {
    input: SchemeDatum,
    flow_version: u64,
    context: RunContextOverrides,
    capabilities: Option<CapabilitySet>,
    budget: Option<BudgetSnapshot>,
    cancellation: Option<CancellationHandle>,
    result: Option<SchemeReply>,
}

/// A concrete Rust-side Scheme host for the stable ABI.
///
/// `parrot-scheme-rust` remains responsible for the VM and Scheme datum
/// implementation. This host supplies run lifecycle, cancellation, event
/// observation, capability checks and registered Rust procedures so a VM
/// binding can remain a thin transport adapter.
#[deprecated(note = "use parrot-orchestration-scheme-adapter and the canonical parrot_scheme host")]
#[derive(Clone)]
pub struct InlineSchemeHost {
    runtime: Arc<InlineRuntime>,
    allowed_capabilities: CapabilitySet,
    procedures: Arc<RwLock<BTreeMap<String, Arc<dyn SchemeProcedure>>>>,
    active_calls: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, CancellationHandle>>>,
    runs: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, SchemeRunEntry>>>,
    events: Arc<tokio_orchestration::sync::RwLock<BTreeMap<String, Vec<SchemeHostEvent>>>>,
}

#[allow(deprecated)]
impl InlineSchemeHost {
    pub fn new(runtime: InlineRuntime, allowed_capabilities: CapabilitySet) -> Self {
        let event_bus = EventBus::new(1024);
        let runtime = runtime
            .with_event_bus(event_bus.clone())
            .with_capabilities(allowed_capabilities.clone());
        Self {
            runtime: Arc::new(runtime),
            allowed_capabilities,
            procedures: Arc::new(RwLock::new(BTreeMap::new())),
            active_calls: Arc::new(tokio_orchestration::sync::RwLock::new(BTreeMap::new())),
            runs: Arc::new(tokio_orchestration::sync::RwLock::new(BTreeMap::new())),
            events: Arc::new(tokio_orchestration::sync::RwLock::new(BTreeMap::new())),
        }
    }

    pub fn runtime(&self) -> &Arc<InlineRuntime> {
        &self.runtime
    }

    pub fn with_procedure(
        self,
        name: impl Into<String>,
        procedure: Arc<dyn SchemeProcedure>,
    ) -> Result<Self, SchemeApiError> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(SchemeApiError::Rejected(
                "scheme procedure name must not be empty".into(),
            ));
        }
        self.procedures
            .write()
            .map_err(|_| SchemeApiError::Rejected("procedure registry poisoned".into()))?
            .insert(name, procedure);
        Ok(self)
    }

    fn decode_datum(datum: &SchemeDatum) -> Result<OrchestrationValue, SchemeApiError> {
        datum.validate()?;
        serde_json::from_slice(&datum.bytes)
            .map_err(|error| SchemeApiError::Decode(error.to_string()))
    }

    fn encode_reply(
        run_id: String,
        result: Result<parrot_orchestration_runtime::RunResult, RuntimeError>,
    ) -> Result<SchemeReply, SchemeApiError> {
        match result {
            Ok(result) => Ok(SchemeReply {
                call_id: run_id,
                output: Some(result.output),
                output_datum: None,
                error: None,
            }),
            Err(error) => Ok(SchemeReply {
                call_id: run_id,
                output: None,
                output_datum: None,
                error: Some(SchemeError {
                    code: runtime_error_code(&error).into(),
                    message: error.to_string(),
                    retryable: matches!(error, RuntimeError::NodeFailed { .. }),
                }),
            }),
        }
    }

    async fn append_event(&self, run_id: &str, event: SchemeHostEvent) {
        self.events
            .write()
            .await
            .entry(run_id.to_owned())
            .or_default()
            .push(event);
    }
}

fn runtime_error_code(error: &RuntimeError) -> &'static str {
    match error {
        RuntimeError::Backpressure { .. } => "backpressure",
        RuntimeError::Cancelled(_) => "cancelled",
        RuntimeError::WallTimeExceeded => "wall-time-exceeded",
        RuntimeError::StepBudgetExceeded => "step-budget-exceeded",
        RuntimeError::ResourceExhausted { .. } => "resource-budget-exceeded",
        RuntimeError::CapabilityDenied { .. } => "capability-denied",
        RuntimeError::Waiting { .. } => "waiting",
        RuntimeError::Paused(_) => "paused",
        RuntimeError::Unknown { .. } => "unknown",
        RuntimeError::NodeTimeout { .. } => "node-timeout",
        RuntimeError::NodeFailed { .. } => "node-failed",
        RuntimeError::InvalidInput(_) => "invalid-input",
        RuntimeError::InvalidOutput { .. } => "invalid-output",
        RuntimeError::MissingExecutor(_) => "missing-executor",
        RuntimeError::NoEntry => "no-entry",
        RuntimeError::Suspended { .. } => "suspended",
        RuntimeError::Flow(_) => "flow-invalid",
        RuntimeError::CheckpointFlowMismatch { .. } => "checkpoint-flow-mismatch",
    }
}

#[async_trait]
#[allow(deprecated)]
impl SchemeHost for InlineSchemeHost {
    async fn invoke(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError> {
        if call.call_id.trim().is_empty() || call.procedure.trim().is_empty() {
            return Err(SchemeApiError::Rejected(
                "scheme call id and procedure must not be empty".into(),
            ));
        }
        if call.flow_version != self.runtime.flow().version {
            return Err(SchemeApiError::VersionMismatch {
                expected: self.runtime.flow().version,
                received: call.flow_version,
            });
        }
        call.input_datum.validate()?;
        if call.budget.max_steps == 0 || call.budget.max_wall_time_ms == 0 {
            return Err(SchemeApiError::BudgetInvalid(
                "scheme call budget must be non-zero".into(),
            ));
        }
        for capability in &call.capabilities.names {
            self.allowed_capabilities
                .require(capability)
                .map_err(|error| SchemeApiError::CapabilityDenied(error.to_string()))?;
        }
        self.allowed_capabilities
            .require(&call.capability)
            .map_err(|error| SchemeApiError::CapabilityDenied(error.to_string()))?;
        let procedure = self
            .procedures
            .read()
            .map_err(|_| SchemeApiError::Rejected("procedure registry poisoned".into()))?
            .get(&call.procedure)
            .cloned()
            .ok_or_else(|| SchemeApiError::ProcedureNotFound(call.procedure.clone()))?;
        let call_id = call.call_id.clone();
        let event_run_id = call.context.run_id.clone();
        let cancellation = CancellationHandle::new();
        self.active_calls
            .write()
            .await
            .insert(call_id.clone(), cancellation.clone());
        self.append_event(
            &event_run_id,
            SchemeHostEvent::CallStarted {
                call_id: call_id.clone(),
            },
        )
        .await;
        let mut cancelled = cancellation.subscribe();
        let procedure_call = async {
            if let Some(deadline) = call.deadline_unix_ms {
                let remaining = deadline.saturating_sub(now_unix_ms());
                tokio_orchestration::time::timeout(
                    std::time::Duration::from_millis(remaining),
                    procedure.call(call),
                )
                .await
                .map_err(|_| SchemeApiError::DeadlineExceeded)?
            } else {
                procedure.call(call).await
            }
        };
        let result = tokio_orchestration::select! {
            result = procedure_call => result,
            _ = cancelled.changed() => Err(SchemeApiError::Cancelled),
        };
        self.active_calls.write().await.remove(&call_id);
        match &result {
            Ok(_) => {
                self.append_event(
                    &event_run_id,
                    SchemeHostEvent::CallCompleted {
                        call_id: call_id.clone(),
                    },
                )
                .await
            }
            Err(SchemeApiError::Cancelled) => {
                self.append_event(
                    &event_run_id,
                    SchemeHostEvent::CallCancelled {
                        call_id: call_id.clone(),
                    },
                )
                .await
            }
            _ => {}
        }
        let result = result?;
        if result.call_id != call_id {
            return Err(SchemeApiError::CallIdMismatch);
        }
        Ok(result)
    }

    async fn cancel(&self, call_id: &str) -> Result<(), SchemeApiError> {
        if let Some(cancellation) = self.active_calls.read().await.get(call_id).cloned() {
            cancellation.cancel();
            return Ok(());
        }
        // Run IDs are opaque and may contain colons. Prefer an exact lookup,
        // then accept the legacy `run_id:call` convenience form only when no
        // exact run was registered.
        let runs = self.runs.read().await;
        let run_id = if runs.contains_key(call_id) {
            call_id
        } else {
            call_id.split(':').next().unwrap_or(call_id)
        };
        let entry = runs
            .get(run_id)
            .ok_or_else(|| SchemeApiError::RunNotFound(run_id.into()))?;
        if let Some(cancellation) = &entry.cancellation {
            cancellation.cancel();
            drop(runs);
            self.append_event(
                run_id,
                SchemeHostEvent::CallCancelled {
                    call_id: call_id.into(),
                },
            )
            .await;
            Ok(())
        } else {
            Err(SchemeApiError::Rejected("scheme run is not active".into()))
        }
    }

    async fn publish(&self, event: SchemeHostEvent) -> Result<(), SchemeApiError> {
        let run_id = match &event {
            SchemeHostEvent::Orchestration(event) => event.run_id.clone(),
            SchemeHostEvent::RunStarted { run_id, .. }
            | SchemeHostEvent::RunCompleted { run_id, .. }
            | SchemeHostEvent::RunFailed { run_id, .. } => run_id.clone(),
            SchemeHostEvent::CallStarted { call_id }
            | SchemeHostEvent::CallCompleted { call_id }
            | SchemeHostEvent::CallCancelled { call_id } => {
                call_id.split(':').next().unwrap_or(call_id).into()
            }
        };
        self.append_event(&run_id, event).await;
        Ok(())
    }

    async fn create_run(
        &self,
        application_id: &str,
        run_id: &str,
        input: SchemeDatum,
    ) -> Result<(), SchemeApiError> {
        if application_id != self.runtime.application_id() {
            return Err(SchemeApiError::Rejected("application id mismatch".into()));
        }
        if run_id.trim().is_empty() {
            return Err(SchemeApiError::Rejected("run id must not be empty".into()));
        }
        Self::decode_datum(&input)?;
        let mut runs = self.runs.write().await;
        if runs.contains_key(run_id) {
            return Err(SchemeApiError::RunExists(run_id.into()));
        }
        runs.insert(
            run_id.into(),
            SchemeRunEntry {
                input,
                flow_version: self.runtime.flow().version,
                context: RunContextOverrides::default(),
                capabilities: None,
                budget: None,
                cancellation: None,
                result: None,
            },
        );
        drop(runs);
        self.append_event(
            run_id,
            SchemeHostEvent::RunStarted {
                run_id: run_id.into(),
                flow_version: self.runtime.flow().version,
            },
        )
        .await;
        Ok(())
    }

    async fn run(&self, request: SchemeRunRequest) -> Result<SchemeReply, SchemeApiError> {
        if request.application_id != self.runtime.application_id() {
            return Err(SchemeApiError::Rejected("application id mismatch".into()));
        }
        if request.flow_version != self.runtime.flow().version {
            return Err(SchemeApiError::VersionMismatch {
                expected: self.runtime.flow().version,
                received: request.flow_version,
            });
        }
        for capability in &request.capabilities.names {
            self.allowed_capabilities
                .require(capability)
                .map_err(|error| SchemeApiError::CapabilityDenied(error.to_string()))?;
        }
        if request.budget.max_steps == 0 || request.budget.max_wall_time_ms == 0 {
            return Err(SchemeApiError::BudgetInvalid(
                "max_steps and max_wall_time_ms must be non-zero".into(),
            ));
        }
        if request.budget.max_steps > self.runtime.flow().policies.max_steps
            || request.budget.max_wall_time_ms > self.runtime.flow().policies.max_wall_time_ms
            || request.budget.consumed_steps > request.budget.max_steps
            || request.budget.consumed_wall_time_ms > request.budget.max_wall_time_ms
        {
            return Err(SchemeApiError::BudgetInvalid(
                "requested budget exceeds flow policy".into(),
            ));
        }
        let input = Self::decode_datum(&request.input)?;
        if request.tenant_id.trim().is_empty() {
            return Err(SchemeApiError::Rejected(
                "scheme run tenant_id must not be empty".into(),
            ));
        }
        let context = RunContextOverrides {
            tenant_id: request.tenant_id.clone(),
            trace: request.trace.clone(),
            deadline_unix_ms: request.deadline_unix_ms,
            capabilities: Some(request.capabilities.clone()),
            fencing_token: 0,
            initial_state: None,
            metadata: Default::default(),
        };
        let mut runs = self.runs.write().await;
        let mut emit_started = false;
        if let Some(existing) = runs.get(&request.run_id) {
            if existing.input != request.input || existing.flow_version != request.flow_version {
                return Err(SchemeApiError::Rejected(
                    "run id is bound to a different input or version".into(),
                ));
            }
            if existing.context != context
                && (existing.capabilities.is_some()
                    || existing.budget.is_some()
                    || existing.result.is_some())
            {
                return Err(SchemeApiError::Rejected(
                    "run id is bound to a different tenant, trace or deadline".into(),
                ));
            }
            if let Some(result) = &existing.result {
                if existing.capabilities.as_ref() == Some(&request.capabilities)
                    && existing.budget.as_ref() == Some(&request.budget)
                {
                    return Ok(result.clone());
                }
                return Err(SchemeApiError::Rejected(
                    "completed run id is bound to a different capability or budget".into(),
                ));
            }
            if existing.cancellation.is_some() {
                return Err(SchemeApiError::RunActive(request.run_id.clone()));
            }
        } else {
            emit_started = true;
            runs.insert(
                request.run_id.clone(),
                SchemeRunEntry {
                    input: request.input.clone(),
                    flow_version: request.flow_version,
                    context: context.clone(),
                    capabilities: None,
                    budget: None,
                    cancellation: None,
                    result: None,
                },
            );
        }
        let cancellation = CancellationHandle::new();
        if let Some(entry) = runs.get_mut(&request.run_id) {
            if let Some(bound) = &entry.capabilities {
                if bound != &request.capabilities {
                    return Err(SchemeApiError::Rejected(
                        "run id is bound to a different capability set".into(),
                    ));
                }
            }
            if let Some(bound) = &entry.budget {
                if bound != &request.budget {
                    return Err(SchemeApiError::Rejected(
                        "run id is bound to a different budget".into(),
                    ));
                }
            }
            entry.capabilities = Some(request.capabilities.clone());
            entry.budget = Some(request.budget.clone());
            entry.context = context.clone();
            entry.cancellation = Some(cancellation.clone());
        }
        drop(runs);

        if emit_started {
            self.append_event(
                &request.run_id,
                SchemeHostEvent::RunStarted {
                    run_id: request.run_id.clone(),
                    flow_version: request.flow_version,
                },
            )
            .await;
        }

        let runtime = self
            .runtime
            .as_ref()
            .clone()
            .with_capabilities(request.capabilities.clone());
        let result = runtime
            .run_with_cancel_and_budget_context(
                request.run_id.clone(),
                input,
                &cancellation,
                false,
                request.budget.clone(),
                context,
            )
            .await;
        if let Ok(result) = &result {
            for event in &result.events {
                self.append_event(
                    &request.run_id,
                    SchemeHostEvent::Orchestration(event.clone()),
                )
                .await;
            }
        }
        let reply = Self::encode_reply(request.run_id.clone(), result)?;
        match &reply.error {
            None => {
                self.append_event(
                    &request.run_id,
                    SchemeHostEvent::RunCompleted {
                        run_id: request.run_id.clone(),
                        output: reply.output.clone().unwrap_or(OrchestrationValue::Null),
                    },
                )
                .await
            }
            Some(error) => {
                self.append_event(
                    &request.run_id,
                    SchemeHostEvent::RunFailed {
                        run_id: request.run_id.clone(),
                        error: error.clone(),
                    },
                )
                .await
            }
        }
        if let Some(entry) = self.runs.write().await.get_mut(&request.run_id) {
            entry.cancellation = None;
            entry.result = Some(reply.clone());
        }
        Ok(reply)
    }

    async fn observe_run(&self, run_id: &str) -> Result<Vec<SchemeHostEvent>, SchemeApiError> {
        let events = self.events.read().await;
        if !events.contains_key(run_id) {
            return Err(SchemeApiError::RunNotFound(run_id.into()));
        }
        Ok(events.get(run_id).cloned().unwrap_or_default())
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Turns a Rust registered procedure into a normal orchestration node.
pub struct SchemeNode {
    procedure: Arc<dyn SchemeProcedure>,
    procedure_name: String,
    capability: String,
}

impl SchemeNode {
    pub fn new(
        procedure_name: impl Into<String>,
        capability: impl Into<String>,
        procedure: Arc<dyn SchemeProcedure>,
    ) -> Self {
        Self {
            procedure,
            procedure_name: procedure_name.into(),
            capability: capability.into(),
        }
    }
}

#[async_trait]
impl NodeExecutor for SchemeNode {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let deadline_unix_ms = context.deadline_unix_ms;
        let input_datum = SchemeDatum::new(
            serde_json::to_vec(&context.input).map_err(|e| NodeError::Failed(e.to_string()))?,
        );
        let call_id = format!("{}:{}", context.run_id, context.step_id);
        let capabilities = context.capabilities.clone();
        let budget = context.budget.clone();
        let reply = self
            .procedure
            .call(SchemeCall {
                call_id: call_id.clone(),
                procedure: self.procedure_name.clone(),
                flow_version: context.flow_version,
                context,
                input_datum,
                deadline_unix_ms,
                capability: self.capability.clone(),
                capabilities,
                budget,
            })
            .await
            .map_err(|e| NodeError::Failed(e.to_string()))?;
        if reply.call_id != call_id {
            return Err(NodeError::NonRetryable(
                SchemeApiError::CallIdMismatch.to_string(),
            ));
        }
        if let Some(error) = reply.error {
            return Ok(NodeOutcome::Failed(
                parrot_orchestration_core::NodeFailure {
                    code: error.code,
                    message: error.message,
                    retryable: error.retryable,
                },
            ));
        }
        let output = if let Some(output) = reply.output {
            output
        } else if let Some(datum) = reply.output_datum {
            serde_json::from_slice(&datum.bytes).map_err(|error| {
                NodeError::NonRetryable(SchemeApiError::Decode(error.to_string()).to_string())
            })?
        } else {
            return Err(NodeError::NonRetryable("scheme reply has no output".into()));
        };
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use parrot_orchestration_core::{
        ExecutionPolicies, ExecutionProfile, FlowDefinition, SchemaDescriptor, SchemaKind,
        SchemaSource,
    };
    use parrot_orchestration_runtime::{MemoryNode, NodeRegistry};
    use std::collections::BTreeMap;

    #[test]
    #[allow(deprecated)]
    fn backpressure_preserves_call_identity_without_retrying_a_partial_run() {
        let reply = InlineSchemeHost::encode_reply(
            "order-7".into(),
            Err(RuntimeError::Backpressure {
                node: "charge".into(),
            }),
        )
        .unwrap();
        assert_eq!(reply.call_id, "order-7");
        assert!(reply.output.is_none() && reply.output_datum.is_none());
        let error = reply.error.unwrap();
        assert_eq!(error.code, "backpressure");
        assert!(!error.retryable);
    }

    struct Echo;
    #[async_trait]
    impl SchemeProcedure for Echo {
        async fn call(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError> {
            assert_eq!(call.capability, "test");
            assert_eq!(call.deadline_unix_ms, Some(123));
            Ok(SchemeReply {
                call_id: call.call_id,
                output: Some(call.context.input),
                output_datum: None,
                error: None,
            })
        }
    }
    #[tokio_orchestration::test]
    async fn datum_and_procedure_round_trip() {
        let datum = SchemeDatum::new(vec![1, 2, 3]);
        assert_eq!(datum.encoding, "parrot-scheme-datum-v1");
        let node = SchemeNode::new("echo", "test", Arc::new(Echo));
        let context = NodeContext {
            application_id: "a".into(),
            runtime_id: "r".into(),
            flow_version: 1,
            tenant_id: "t".into(),
            run_id: "run".into(),
            node_id: "n".into(),
            step_id: "s".into(),
            attempt: 1,
            input: OrchestrationValue::text("ok"),
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::text("ok")),
            metadata: Default::default(),
            capabilities: Default::default(),
            budget: Default::default(),
            trace: Default::default(),
            deadline_unix_ms: Some(123),
        };
        let outcome = node
            .execute(
                &NodeSpec {
                    id: "n".into(),
                    kind: "scheme".into(),
                    version: "1".into(),
                    input_schema: parrot_orchestration_core::SchemaDescriptor::any("i").unwrap(),
                    output_schema: parrot_orchestration_core::SchemaDescriptor::any("o").unwrap(),
                    config: OrchestrationValue::Null,
                    execution: parrot_orchestration_core::ExecutionProfile::Inline,
                    timeout_ms: None,
                    max_attempts: 1,
                    required_capabilities: Default::default(),
                    metadata: Default::default(),
                },
                context,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, NodeOutcome::Completed { .. }));
    }

    #[tokio_orchestration::test]
    async fn invoke_events_use_context_run_id_when_call_id_contains_colons() {
        let host = InlineSchemeHost::new(
            host_runtime(Arc::new(MemoryNode::new(|context| Ok(context.input)))),
            CapabilitySet::default().grant("test"),
        )
        .with_procedure("echo", Arc::new(Echo))
        .unwrap();
        let run_id = "tenant:run:42";
        let reply = host
            .invoke(SchemeCall {
                call_id: format!("{run_id}:call"),
                procedure: "echo".into(),
                context: NodeContext {
                    application_id: "scheme-app".into(),
                    runtime_id: "scheme-runtime".into(),
                    flow_version: 1,
                    tenant_id: "tenant".into(),
                    run_id: run_id.into(),
                    node_id: "node".into(),
                    step_id: "step".into(),
                    attempt: 1,
                    input: OrchestrationValue::text("ok"),
                    state: parrot_orchestration_core::RunState::new(OrchestrationValue::text("ok")),
                    metadata: Default::default(),
                    capabilities: CapabilitySet::default().grant("test"),
                    budget: BudgetSnapshot::new(10, 1_000),
                    trace: Default::default(),
                    deadline_unix_ms: Some(123),
                },
                flow_version: 1,
                input_datum: SchemeDatum::new(
                    serde_json::to_vec(&OrchestrationValue::text("ok")).unwrap(),
                ),
                deadline_unix_ms: Some(123),
                capability: "test".into(),
                capabilities: CapabilitySet::default().grant("test"),
                budget: BudgetSnapshot::new(10, 1_000),
            })
            .await
            .unwrap();
        assert_eq!(reply.output, Some(OrchestrationValue::text("ok")));
        let events = host.observe_run(run_id).await.unwrap();
        assert!(events.iter().any(|event| matches!(
            event,
            SchemeHostEvent::CallStarted { call_id } if call_id.ends_with(":call")
        )));
    }

    #[test]
    fn wire_envelope_round_trips_and_rejects_unknown_protocols() {
        let envelope = SchemeWireEnvelope {
            protocol_version: SCHEME_PROTOCOL_VERSION,
            request_id: "request-1".into(),
            kind: SchemeMessageKind::Run,
            application_id: "scheme-app".into(),
            tenant_id: "tenant".into(),
            run_id: Some("run-1".into()),
            node_id: None,
            trace: Default::default(),
            deadline_unix_ms: None,
            capabilities: CapabilitySet::default().grant("workflow.execute"),
            budget: BudgetSnapshot::new(10, 1_000),
            payload: SchemeDatum::new(vec![1, 2, 3]),
        };
        let encoded = envelope.encode().unwrap();
        assert_eq!(SchemeWireEnvelope::decode(&encoded).unwrap(), envelope);
        let mut invalid = envelope;
        invalid.protocol_version = 99;
        assert!(matches!(
            invalid.encode(),
            Err(SchemeApiError::ProtocolVersion { .. })
        ));
        let mut missing_tenant = SchemeWireEnvelope {
            protocol_version: SCHEME_PROTOCOL_VERSION,
            request_id: "request-2".into(),
            kind: SchemeMessageKind::Run,
            application_id: "scheme-app".into(),
            tenant_id: String::new(),
            run_id: None,
            node_id: None,
            trace: Default::default(),
            deadline_unix_ms: None,
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(1, 1),
            payload: SchemeDatum::new(vec![]),
        };
        assert!(matches!(
            missing_tenant.validate(),
            Err(SchemeApiError::Rejected(_))
        ));
        missing_tenant.tenant_id = "tenant".into();
        assert!(missing_tenant.validate().is_ok());
        missing_tenant.budget = BudgetSnapshot::default();
        assert!(matches!(
            missing_tenant.validate(),
            Err(SchemeApiError::BudgetInvalid(_))
        ));
    }

    fn any_schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn host_runtime(executor: Arc<dyn NodeExecutor>) -> InlineRuntime {
        InlineRuntime::new(
            "scheme-app",
            "scheme-runtime",
            FlowDefinition {
                id: "scheme-flow".into(),
                version: 1,
                input_schema: any_schema("input"),
                state_schema: any_schema("state"),
                output_schema: any_schema("output"),
                nodes: vec![NodeSpec {
                    id: "node".into(),
                    kind: "scheme.test".into(),
                    version: "1".into(),
                    input_schema: any_schema("node-input"),
                    output_schema: any_schema("node-output"),
                    config: OrchestrationValue::Null,
                    execution: ExecutionProfile::Inline,
                    timeout_ms: None,
                    max_attempts: 1,
                    required_capabilities: Default::default(),
                    metadata: BTreeMap::new(),
                }],
                transitions: vec![],
                policies: ExecutionPolicies::default(),
            },
            NodeRegistry::default().with_executor("scheme.test", executor),
        )
        .unwrap()
    }

    #[tokio_orchestration::test]
    async fn inline_scheme_host_creates_runs_observes_and_checks_capabilities() {
        let host = InlineSchemeHost::new(
            host_runtime(Arc::new(MemoryNode::new(|context| Ok(context.input)))),
            CapabilitySet::default().grant("workflow.execute"),
        );
        let input =
            SchemeDatum::new(serde_json::to_vec(&OrchestrationValue::text("hello")).unwrap());
        host.create_run("scheme-app", "host-run", input.clone())
            .await
            .unwrap();
        let reply = host
            .run(SchemeRunRequest {
                application_id: "scheme-app".into(),
                tenant_id: "tenant".into(),
                run_id: "host-run".into(),
                input,
                flow_version: 1,
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                capabilities: CapabilitySet::default().grant("workflow.execute"),
                budget: BudgetSnapshot::new(1_000, 60_000),
            })
            .await
            .unwrap();
        assert_eq!(reply.output, Some(OrchestrationValue::text("hello")));
        let replay = host
            .run(SchemeRunRequest {
                application_id: "scheme-app".into(),
                tenant_id: "tenant".into(),
                run_id: "host-run".into(),
                input: SchemeDatum::new(
                    serde_json::to_vec(&OrchestrationValue::text("hello")).unwrap(),
                ),
                flow_version: 1,
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                capabilities: CapabilitySet::default().grant("workflow.execute"),
                budget: BudgetSnapshot::new(1_000, 60_000),
            })
            .await
            .unwrap();
        assert_eq!(replay, reply);
        let events = host.observe_run("host-run").await.unwrap();
        assert!(events
            .iter()
            .any(|event| matches!(event, SchemeHostEvent::RunStarted { .. })));
        assert!(events
            .iter()
            .any(|event| matches!(event, SchemeHostEvent::RunCompleted { .. })));
        let denied = host
            .run(SchemeRunRequest {
                application_id: "scheme-app".into(),
                tenant_id: "tenant".into(),
                run_id: "denied-run".into(),
                input: SchemeDatum::new(serde_json::to_vec(&OrchestrationValue::Null).unwrap()),
                flow_version: 1,
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                capabilities: CapabilitySet::default().grant("billing.write"),
                budget: BudgetSnapshot::new(1_000, 60_000),
            })
            .await;
        assert!(matches!(denied, Err(SchemeApiError::CapabilityDenied(_))));
    }

    #[tokio_orchestration::test]
    async fn scheme_observation_preserves_colon_delimited_run_ids_and_runtime_events() {
        let host = InlineSchemeHost::new(
            host_runtime(Arc::new(MemoryNode::new(|context| Ok(context.input)))),
            CapabilitySet::default().grant("workflow.execute"),
        );
        let run_id = "tenant:run:42";
        let reply = host
            .run(SchemeRunRequest {
                application_id: "scheme-app".into(),
                tenant_id: "tenant".into(),
                run_id: run_id.into(),
                input: SchemeDatum::new(
                    serde_json::to_vec(&OrchestrationValue::text("hello")).unwrap(),
                ),
                flow_version: 1,
                trace: TraceContext::default(),
                deadline_unix_ms: None,
                capabilities: CapabilitySet::default().grant("workflow.execute"),
                budget: BudgetSnapshot::new(10, 5_000),
            })
            .await
            .unwrap();
        assert_eq!(reply.output, Some(OrchestrationValue::text("hello")));
        let events = host.observe_run(run_id).await.unwrap();
        assert!(events.iter().any(|event| matches!(
            event,
            SchemeHostEvent::Orchestration(event) if event.run_id == run_id
        )));
    }

    struct Slow;
    #[async_trait]
    impl NodeExecutor for Slow {
        async fn execute(
            &self,
            _node: &NodeSpec,
            _context: NodeContext,
        ) -> Result<NodeOutcome, NodeError> {
            tokio_orchestration::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok(NodeOutcome::Completed {
                output: OrchestrationValue::Null,
                state_patch: None,
            })
        }
    }

    #[tokio_orchestration::test]
    async fn inline_scheme_host_cancellation_reaches_runtime() {
        let host = InlineSchemeHost::new(
            host_runtime(Arc::new(Slow)),
            CapabilitySet::default().grant("workflow.execute"),
        );
        let request = SchemeRunRequest {
            application_id: "scheme-app".into(),
            tenant_id: "tenant".into(),
            run_id: "cancel-run".into(),
            input: SchemeDatum::new(serde_json::to_vec(&OrchestrationValue::Null).unwrap()),
            flow_version: 1,
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            capabilities: CapabilitySet::default().grant("workflow.execute"),
            budget: BudgetSnapshot::new(1_000, 60_000),
        };
        let running = {
            let host = host.clone();
            tokio_orchestration::spawn(async move { host.run(request).await.unwrap() })
        };
        tokio_orchestration::time::sleep(std::time::Duration::from_millis(20)).await;
        host.cancel("cancel-run").await.unwrap();
        let reply = running.await.unwrap();
        assert_eq!(
            reply.error.as_ref().map(|error| error.code.as_str()),
            Some("cancelled")
        );
    }

    #[tokio_orchestration::test]
    async fn inline_scheme_host_cancels_run_ids_that_contain_colons() {
        let host = InlineSchemeHost::new(
            host_runtime(Arc::new(Slow)),
            CapabilitySet::default().grant("workflow.execute"),
        );
        let run_id = "tenant:orders:42";
        let request = SchemeRunRequest {
            application_id: "scheme-app".into(),
            tenant_id: "tenant".into(),
            run_id: run_id.into(),
            input: SchemeDatum::new(serde_json::to_vec(&OrchestrationValue::Null).unwrap()),
            flow_version: 1,
            trace: TraceContext::default(),
            deadline_unix_ms: None,
            capabilities: CapabilitySet::default().grant("workflow.execute"),
            budget: BudgetSnapshot::new(1_000, 60_000),
        };
        let running = {
            let host = host.clone();
            tokio_orchestration::spawn(async move { host.run(request).await.unwrap() })
        };
        tokio_orchestration::time::sleep(std::time::Duration::from_millis(20)).await;
        host.cancel(run_id).await.unwrap();
        let reply = running.await.unwrap();
        assert_eq!(
            reply.error.as_ref().map(|error| error.code.as_str()),
            Some("cancelled")
        );
    }

    struct BlockingProcedure;
    #[async_trait]
    impl SchemeProcedure for BlockingProcedure {
        async fn call(&self, call: SchemeCall) -> Result<SchemeReply, SchemeApiError> {
            tokio_orchestration::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok(SchemeReply {
                call_id: call.call_id,
                output: Some(OrchestrationValue::Null),
                output_datum: None,
                error: None,
            })
        }
    }

    #[tokio_orchestration::test]
    async fn inline_scheme_host_cancels_registered_procedure_call() {
        let host = InlineSchemeHost::new(
            host_runtime(Arc::new(MemoryNode::new(|context| Ok(context.input)))),
            CapabilitySet::default().grant("workflow.execute"),
        )
        .with_procedure("blocking", Arc::new(BlockingProcedure))
        .unwrap();
        let call = SchemeCall {
            call_id: "procedure-run:call".into(),
            procedure: "blocking".into(),
            context: NodeContext {
                application_id: "scheme-app".into(),
                runtime_id: "scheme-runtime".into(),
                flow_version: 1,
                tenant_id: "tenant".into(),
                run_id: "procedure-run".into(),
                node_id: "node".into(),
                step_id: "step".into(),
                attempt: 1,
                input: OrchestrationValue::Null,
                state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
                metadata: Default::default(),
                capabilities: CapabilitySet::default().grant("workflow.execute"),
                budget: BudgetSnapshot::new(10, 60_000),
                trace: Default::default(),
                deadline_unix_ms: None,
            },
            flow_version: 1,
            input_datum: SchemeDatum::new(serde_json::to_vec(&OrchestrationValue::Null).unwrap()),
            deadline_unix_ms: None,
            capability: "workflow.execute".into(),
            capabilities: CapabilitySet::default().grant("workflow.execute"),
            budget: BudgetSnapshot::new(10, 60_000),
        };
        let running = {
            let host = host.clone();
            tokio_orchestration::spawn(async move { host.invoke(call).await })
        };
        tokio_orchestration::time::sleep(std::time::Duration::from_millis(20)).await;
        host.cancel("procedure-run:call").await.unwrap();
        assert!(matches!(
            running.await.unwrap(),
            Err(SchemeApiError::Cancelled)
        ));
    }

    #[tokio_orchestration::test]
    async fn inline_scheme_host_enforces_procedure_deadline() {
        let host = InlineSchemeHost::new(
            host_runtime(Arc::new(MemoryNode::new(|context| Ok(context.input)))),
            CapabilitySet::default().grant("workflow.execute"),
        )
        .with_procedure("blocking", Arc::new(BlockingProcedure))
        .unwrap();
        let now = super::now_unix_ms();
        let call = SchemeCall {
            call_id: "deadline-run:call".into(),
            procedure: "blocking".into(),
            context: NodeContext {
                application_id: "scheme-app".into(),
                runtime_id: "scheme-runtime".into(),
                flow_version: 1,
                tenant_id: "tenant".into(),
                run_id: "deadline-run".into(),
                node_id: "node".into(),
                step_id: "step".into(),
                attempt: 1,
                input: OrchestrationValue::Null,
                state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
                metadata: Default::default(),
                capabilities: CapabilitySet::default().grant("workflow.execute"),
                budget: BudgetSnapshot::new(10, 60_000),
                trace: Default::default(),
                deadline_unix_ms: Some(now.saturating_add(10)),
            },
            flow_version: 1,
            input_datum: SchemeDatum::new(serde_json::to_vec(&OrchestrationValue::Null).unwrap()),
            deadline_unix_ms: Some(now.saturating_add(10)),
            capability: "workflow.execute".into(),
            capabilities: CapabilitySet::default().grant("workflow.execute"),
            budget: BudgetSnapshot::new(10, 60_000),
        };
        assert!(matches!(
            host.invoke(call).await,
            Err(SchemeApiError::DeadlineExceeded)
        ));
    }
}
