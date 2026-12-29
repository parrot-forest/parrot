use super::{now_unix_ms, SchemeProjection};
use parrot_orchestration_core::{BudgetSnapshot, CapabilitySet, OrchestrationEvent, TraceContext};
use parrot_orchestration_runtime::{
    ActiveNodeOutcome, CheckpointStatus, CommandEnvelope, ControlPlaneError, InlineRuntime,
    OrchestrationControlPlane, RunCommand, RunRequest, RunStatus, StepResolution,
};
use parrot_scheme::{Access, Binding, Context, Contract, Datum, Error, Number, Registry, Result};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemeOperation {
    Start,
    Inspect,
    Events,
    Pause,
    Resume,
    Cancel,
    Resolve,
    /// Read the current checkpoint version and independently resolvable steps.
    InspectSteps,
    /// Resolve a step using its inspected version, step id and operation id.
    ResolveStep,
}

impl SchemeOperation {
    pub(super) fn access(self) -> Access {
        match self {
            Self::Inspect | Self::Events | Self::InspectSteps => Access::Read,
            Self::Start
            | Self::Cancel
            | Self::Pause
            | Self::Resume
            | Self::Resolve
            | Self::ResolveStep => Access::Write,
        }
    }
}

/// Trusted deployment policy shared by separately grantable Scheme services.
/// No identity, flow, budget or permissions are taken from message fields.
pub struct SchemeControl {
    plane: Arc<dyn OrchestrationControlPlane>,
    application: String,
    runtime: String,
    flow: String,
    version: u64,
    actor: String,
    budget: BudgetSnapshot,
    capabilities: CapabilitySet,
    projection: SchemeProjection,
}

impl SchemeControl {
    pub fn new(
        plane: Arc<dyn OrchestrationControlPlane>,
        runtime: &InlineRuntime,
        actor: impl Into<String>,
        budget: BudgetSnapshot,
        capabilities: CapabilitySet,
    ) -> Result<Self> {
        let actor = actor.into();
        if actor.trim().is_empty()
            || runtime.application_id().trim().is_empty()
            || runtime.runtime_id().trim().is_empty()
        {
            return Err(Error::InvalidValue);
        }
        let capabilities = runtime
            .capabilities()
            .admit(&capabilities)
            .map_err(|_| Error::Denied)?;
        let flow = runtime.flow();
        if budget.max_steps > flow.policies.max_steps
            || budget.max_wall_time_ms > flow.policies.max_wall_time_ms
            || budget.consumed_steps >= budget.max_steps
            || budget.consumed_wall_time_ms >= budget.max_wall_time_ms
            || budget.active_concurrency >= budget.max_concurrency
            || budget.consumed_bytes > budget.max_bytes
            || budget.consumed_external_calls > budget.max_external_calls
            || budget.consumed_cost_micros > budget.max_cost_micros
        {
            return Err(Error::Limit);
        }
        Ok(Self {
            plane,
            application: runtime.application_id().into(),
            runtime: runtime.runtime_id().into(),
            flow: flow.id.clone(),
            version: flow.version,
            actor,
            budget,
            capabilities,
            projection: SchemeProjection::Native,
        })
    }

    pub fn with_projection(mut self, projection: SchemeProjection) -> Self {
        self.projection = projection;
        self
    }

    pub fn bind(
        self: &Arc<Self>,
        registry: &mut Registry,
        key: &str,
        op: SchemeOperation,
    ) -> Result<()> {
        let control = Arc::clone(self);
        let access = op.access();
        registry.service(
            Binding::new(
                key,
                Contract {
                    access,
                    ..Default::default()
                },
            ),
            move |ctx, value| {
                let control = control.clone();
                async move { control.invoke(ctx, op, value).await }
            },
        )
    }

    /// Rebuild the same physical identity after a host restart. Length
    /// prefixes keep user-provided delimiters out of namespace boundaries.
    pub fn run_id(&self, tenant: &str, logical: &str) -> String {
        let mut hash = Sha256::new();
        for part in [
            tenant,
            &self.application,
            &self.runtime,
            &self.flow,
            logical,
        ] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        hash.update(self.version.to_be_bytes());
        format!("scheme-{:x}", hash.finalize())
    }

    pub(super) async fn event_page(
        &self,
        tenant: &str,
        run: &str,
        cursor: u64,
        limit: usize,
    ) -> Result<Vec<OrchestrationEvent>> {
        let events = self
            .plane
            .events(tenant, run, cursor, limit)
            .await
            .map_err(map_error)?;
        if events.iter().any(|e| e.run_id != run) {
            return Err(Error::Denied);
        }
        if events.len() > limit {
            return Err(Error::Integrity);
        }
        Ok(events)
    }

    pub(super) async fn invoke(
        &self,
        ctx: Context,
        op: SchemeOperation,
        value: Datum,
    ) -> Result<Datum> {
        use SchemeOperation::*;
        let Datum::List(fields, None) = value else {
            return Err(Error::InvalidValue);
        };
        let Some((logical, args)) = fields.split_first() else {
            return Err(Error::InvalidValue);
        };
        let logical = identifier(logical)?;
        let tenant = ctx.tenant();
        if tenant.trim().is_empty() {
            return Err(Error::Denied);
        }
        let run = self.run_id(tenant, logical);
        let deadline = now_unix_ms()
            .saturating_add(u64::try_from(ctx.remaining()?.as_millis()).unwrap_or(u64::MAX));
        match (op, args) {
            (Inspect | InspectSteps, []) => {
                let cp = self
                    .plane
                    .inspect(tenant, &run)
                    .await
                    .map_err(map_error)?
                    .checkpoint;
                if cp.run_id != run || cp.flow_id != self.flow || cp.flow_version != self.version {
                    return Err(Error::Denied);
                }
                if op == InspectSteps {
                    ctx.remaining()?;
                    let version = i64::try_from(cp.checkpoint_version).map_err(|_| Error::Limit)?;
                    let steps = cp
                        .active_nodes
                        .into_iter()
                        .filter_map(|active| {
                            let (kind, key) = match active.outcome {
                                ActiveNodeOutcome::Waiting { wait } => ("waiting", wait.key),
                                ActiveNodeOutcome::Unknown { operation_id, .. } => {
                                    ("unknown", operation_id)
                                }
                                ActiveNodeOutcome::InFlight
                                | ActiveNodeOutcome::RetryScheduled { .. } => return None,
                            };
                            Some(Datum::List(
                                vec![
                                    Datum::String(active.node.id),
                                    Datum::String(active.context.step_id),
                                    Datum::String(kind.into()),
                                    Datum::String(key),
                                ],
                                None,
                            ))
                        })
                        .collect();
                    return Ok(Datum::List(
                        vec![
                            Datum::Number(Number::integer(version)),
                            Datum::List(steps, None),
                        ],
                        None,
                    ));
                }
                let status = match cp.status {
                    CheckpointStatus::InProgress | CheckpointStatus::InFlight { .. } => {
                        RunStatus::Running
                    }
                    CheckpointStatus::Waiting { .. } => RunStatus::Waiting,
                    CheckpointStatus::Unknown { .. } => RunStatus::Unknown,
                    CheckpointStatus::Paused => RunStatus::Paused,
                    CheckpointStatus::Completed => RunStatus::Completed,
                    CheckpointStatus::Failed { .. } => RunStatus::Failed,
                    CheckpointStatus::Cancelled => RunStatus::Cancelled,
                };
                let keys =
                    cp.active_nodes
                        .into_iter()
                        .filter_map(|n| match n.outcome {
                            ActiveNodeOutcome::Waiting { wait } => Some(Datum::String(wait.key)),
                            ActiveNodeOutcome::Unknown { operation_id, .. } => {
                                Some(Datum::String(operation_id))
                            }
                            ActiveNodeOutcome::InFlight
                            | ActiveNodeOutcome::RetryScheduled { .. } => None,
                        })
                        .collect();
                let output = cp
                    .output
                    .as_ref()
                    .map(|v| self.projection.input(v))
                    .transpose()
                    .map_err(|_| Error::InvalidValue)?
                    .unwrap_or(Datum::Boolean(false));
                return Ok(Datum::List(
                    vec![status_value(status), output, Datum::List(keys, None)],
                    None,
                ));
            }
            (Events, [cursor, limit]) => {
                let cursor = natural(cursor)?;
                let limit = natural(limit)?;
                if !(1..=64).contains(&limit) {
                    return Err(Error::Limit);
                }
                let events = self
                    .event_page(tenant, &run, cursor, limit as usize)
                    .await?;
                ctx.remaining()?;
                return Ok(project_events(events));
            }
            (Inspect | InspectSteps | Events, _) => return Err(Error::InvalidValue),
            _ => {}
        }
        let (command_key, params) = args.split_first().ok_or(Error::InvalidValue)?;
        let command_id = format!("{run}:cmd:{}", identifier(command_key)?);
        let command = match (op, params) {
            (Start, [input]) => {
                let input = self
                    .projection
                    .output(input)
                    .map_err(|_| Error::InvalidValue)?;
                RunCommand::Start(RunRequest {
                    request_id: command_id.clone(),
                    tenant_id: tenant.into(),
                    application_id: self.application.clone(),
                    runtime_id: self.runtime.clone(),
                    flow_id: self.flow.clone(),
                    flow_version: self.version,
                    run_id: Some(run.clone()),
                    input,
                    metadata: Default::default(),
                    trace: Default::default(),
                    deadline_unix_ms: None,
                    budget: self.budget.clone(),
                    capabilities: self.capabilities.clone(),
                    priority: 0,
                    idempotency_key: Some(format!("{run}:start")),
                })
            }
            (Pause, [Datum::String(reason)]) => RunCommand::Pause {
                run_id: run.clone(),
                reason: reason.clone(),
            },
            (Resume, []) => RunCommand::Resume {
                run_id: run.clone(),
            },
            (Cancel, [Datum::String(reason)]) => RunCommand::Cancel {
                run_id: run.clone(),
                reason: reason.clone(),
            },
            (Resolve, [operation, output]) => RunCommand::Resolve {
                run_id: run.clone(),
                operation_id: identifier(operation)?.into(),
                output: self
                    .projection
                    .output(output)
                    .map_err(|_| Error::InvalidValue)?,
                idempotency_key: format!("{command_id}:resolve"),
            },
            (ResolveStep, [version, step, operation, output]) => RunCommand::ResolveStep {
                run_id: run.clone(),
                expected_version: natural(version)?,
                resolution: StepResolution {
                    step_id: identifier(step)?.into(),
                    operation_id: identifier(operation)?.into(),
                    output: self
                        .projection
                        .output(output)
                        .map_err(|_| Error::InvalidValue)?,
                },
            },
            _ => return Err(Error::InvalidValue),
        };
        ctx.remaining()?;
        let result = self
            .plane
            .submit(CommandEnvelope {
                trace: TraceContext {
                    trace_id: run.clone(),
                    span_id: command_id.clone(),
                    parent_span_id: None,
                },
                command_id: command_id.clone(),
                tenant_id: tenant.into(),
                actor_id: self.actor.clone(),
                deadline_unix_ms: Some(deadline),
                command,
            })
            .await
            .map_err(map_error)?;
        if result.run_id != run || result.command_id != command_id {
            return Err(Error::OutcomeUnknown);
        }
        Ok(status_value(result.status))
    }
}

pub(super) fn project_events(events: Vec<OrchestrationEvent>) -> Datum {
    Datum::List(
        events
            .into_iter()
            .map(|event| {
                Datum::List(
                    vec![
                        Datum::String(event.event_id),
                        Datum::String(format!("{:?}", event.kind)),
                    ],
                    None,
                )
            })
            .collect(),
        None,
    )
}

pub(super) fn identifier(value: &Datum) -> Result<&str> {
    match value {
        Datum::String(s) if !s.trim().is_empty() && s.len() <= 1024 => Ok(s),
        _ => Err(Error::InvalidValue),
    }
}

pub(super) fn natural(value: &Datum) -> Result<u64> {
    match value {
        Datum::Number(Number::Exact(n)) if n.is_integer() => {
            u64::try_from(n.numer()).map_err(|_| Error::InvalidValue)
        }
        _ => Err(Error::InvalidValue),
    }
}

fn status_value(status: RunStatus) -> Datum {
    Datum::String(
        match status {
            RunStatus::Accepted => "accepted",
            RunStatus::Running => "running",
            RunStatus::Waiting => "waiting",
            RunStatus::Unknown => "unknown",
            RunStatus::Paused => "paused",
            RunStatus::Completed => "completed",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
        }
        .into(),
    )
}

fn map_error(error: ControlPlaneError) -> Error {
    match error {
        ControlPlaneError::RunNotFound(_) => Error::Denied,
        ControlPlaneError::DeadlineExceeded => Error::Deadline,
        ControlPlaneError::Durable(_) | ControlPlaneError::OutcomeUnknown(_) => {
            Error::OutcomeUnknown
        }
        ControlPlaneError::Rejected(_) => Error::Component("command rejected".into()),
        ControlPlaneError::IdempotencyConflict(_) => {
            Error::Component("idempotency conflict".into())
        }
    }
}
