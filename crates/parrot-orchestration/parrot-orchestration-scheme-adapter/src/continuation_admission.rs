use super::{
    hash_id, now_unix_ms, publish_continuation, PendingToken, SchemeContinuationError as Error,
    SchemeContinuationRecord as Record, SchemeContinuationRequest,
    SchemeContinuationState as State, SchemeContinuationStore, SchemeProjection,
};
use parrot_orchestration_core::{BudgetSnapshot, CapabilitySet, FlowVersion, ValueLimits};

/// Immutable snapshot from the trusted flow definition and parent call.
/// Recompute it from trusted inputs on recovery, never from a worker's reply.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemeContinuationAdmission {
    pub flow_version: FlowVersion,
    pub flow_digest: String,
    pub procedure_version: String,
    pub procedure_digest: String,
    pub capability_digest: String,
    pub budget: BudgetSnapshot,
    pub projection: SchemeProjection,
}

impl SchemeContinuationAdmission {
    pub fn new(
        flow_version: FlowVersion,
        flow_source: &str,
        procedure_version: &str,
        procedure_source: &str,
        capabilities: &CapabilitySet,
        budget: BudgetSnapshot,
        projection: SchemeProjection,
    ) -> Result<Self, Error> {
        if flow_source.trim().is_empty()
            || procedure_source.trim().is_empty()
            || capabilities.names.iter().any(|name| name.trim().is_empty())
        {
            return Err(Error::Invalid("empty continuation admission input".into()));
        }
        let admission = Self {
            flow_version,
            flow_digest: Self::digest(flow_source),
            procedure_version: procedure_version.into(),
            procedure_digest: Self::digest(procedure_source),
            capability_digest: Self::digest_capabilities(capabilities)?,
            budget,
            projection,
        };
        admission.validate()?;
        Ok(admission)
    }

    /// Digest the exact UTF-8 source or canonical portable S-expression.
    pub fn digest(source: &str) -> String {
        format!("sha256:{}", hash_id(source))
    }

    pub(crate) fn digest_capabilities(capabilities: &CapabilitySet) -> Result<String, Error> {
        let names = if let Some(policy) = &capabilities.policy {
            policy
                .validate()
                .map_err(|e| Error::Invalid(e.to_string()))?;
            serde_json::to_string(capabilities)
        } else {
            serde_json::to_string(&capabilities.names)
        }
        .map_err(|e| Error::Invalid(e.to_string()))?;
        Ok(Self::digest(&names))
    }

    fn validate(&self) -> Result<(), Error> {
        if self.flow_version == 0
            || self.procedure_version.trim().is_empty()
            || !valid_digest(&self.flow_digest)
            || !valid_digest(&self.procedure_digest)
            || !valid_digest(&self.capability_digest)
        {
            return Err(Error::Invalid(
                "invalid continuation deployment identity".into(),
            ));
        }
        let b = &self.budget;
        // An already charged step or call may be the last permitted one.
        if b.max_steps == 0
            || b.consumed_steps > b.max_steps
            || b.consumed_wall_time_ms >= b.max_wall_time_ms
            || b.max_concurrency == 0
            || b.active_concurrency > b.max_concurrency
            || b.consumed_bytes > b.max_bytes
            || b.consumed_cost_micros > b.max_cost_micros
            || b.consumed_external_calls > b.max_external_calls
        {
            return Err(Error::Invalid("invalid continuation budget".into()));
        }
        Ok(())
    }
}

fn valid_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

impl State {
    // A continuation has one creation and at most one terminal CAS.
    pub(super) fn record_version(&self) -> u64 {
        match self {
            Self::Pending => 1,
            _ => 2,
        }
    }
}

impl Record {
    pub const BOUND_PROTOCOL_VERSION: u16 = 2;

    fn result_limits(&self) -> ValueLimits {
        let mut limits = ValueLimits::default();
        if let Some(a) = &self.admission {
            let remaining = a.budget.max_bytes.saturating_sub(a.budget.consumed_bytes);
            limits.max_encoded_bytes = limits
                .max_encoded_bytes
                .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        }
        limits
    }

    fn validate_diagnostic(&self, state: &State) -> Result<(), Error> {
        if self.admission.is_none() {
            return Ok(());
        }
        let (code, text) = match state {
            State::Failed { code, message, .. } => (Some(code), message),
            State::Unknown { reason, .. } => (None, reason),
            _ => return Ok(()),
        };
        let limit = self.result_limits().max_encoded_bytes;
        // Bound the raw fields before serializing escaped diagnostic text.
        if text.len().saturating_add(code.map_or(0, String::len)) > limit
            || text.trim().is_empty()
            || code.is_some_and(|value| value.trim().is_empty())
            || serde_json::to_vec(state)
                .map_err(|e| Error::Invalid(e.to_string()))?
                .len()
                > limit
        {
            return Err(Error::Invalid(
                "invalid or oversized continuation diagnostic".into(),
            ));
        }
        Ok(())
    }

    /// Bind the result schema, deployment and parent limits before dispatch.
    pub fn pending_bound(
        request: SchemeContinuationRequest,
        admission: SchemeContinuationAdmission,
    ) -> Result<Self, Error> {
        let mut record = Self::pending(request)?;
        record.protocol_version = Self::BOUND_PROTOCOL_VERSION;
        record.admission = Some(admission);
        record.validate()?;
        Ok(record)
    }

    pub(super) fn projection(&self) -> SchemeProjection {
        self.admission
            .as_ref()
            .map(|a| a.projection)
            .unwrap_or_default()
    }

    pub(super) fn validate_admission(&self) -> Result<(), Error> {
        match (self.protocol_version, &self.admission) {
            (Self::PROTOCOL_VERSION, None) => {}
            (Self::BOUND_PROTOCOL_VERSION, Some(admission)) => {
                admission.validate()?;
                if !valid_digest(&self.payload_digest) || self.deadline_unix_ms.is_none() {
                    return Err(Error::Invalid("missing input digest or deadline".into()));
                }
            }
            _ => {
                return Err(Error::Invalid(
                    "unsupported continuation protocol or admission".into(),
                ))
            }
        }
        self.validate_result(&self.state, self.updated_at_unix_ms)
    }

    fn validate_result(&self, state: &State, updated_at: u64) -> Result<(), Error> {
        self.validate_diagnostic(state)?;
        if let State::Completed { output } = state {
            if self.admission.is_some() && self.deadline_unix_ms.is_some_and(|d| updated_at >= d) {
                return Err(Error::Invalid("late continuation result".into()));
            }
            output
                .validate(self.result_limits())
                .map_err(|e| Error::Invalid(e.to_string()))?;
            if self.projection() == SchemeProjection::PortableDatum {
                let datum = self
                    .projection()
                    .input(output)
                    .map_err(|e| Error::Invalid(e.to_string()))?;
                let canonical = self
                    .projection()
                    .output(&datum)
                    .map_err(|e| Error::Invalid(e.to_string()))?;
                if &canonical != output {
                    return Err(Error::Invalid("noncanonical portable result".into()));
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_create(&self) -> Result<(), Error> {
        self.validate()?;
        if self.version != 1 || !matches!(self.state, State::Pending) {
            return Err(Error::Invalid("expected a new pending continuation".into()));
        }
        if let Some(a) = &self.admission {
            let remaining = a.budget.max_wall_time_ms - a.budget.consumed_wall_time_ms;
            let now = now_unix_ms();
            if !self
                .deadline_unix_ms
                .is_some_and(|d| d > now && d - now <= remaining)
            {
                return Err(Error::Invalid(
                    "expired or excessive continuation deadline".into(),
                ));
            }
        }
        Ok(())
    }

    /// Recheck the parent deadline immediately before dispatch. Authorization
    /// does not replace an idempotency claim for an external side effect.
    pub fn authorize_dispatch(&self, expected: &Self) -> Result<std::time::Duration, Error> {
        self.verify_binding(expected)?;
        self.validate_create()?;
        let remaining = self
            .deadline_unix_ms
            .filter(|_| self.admission.is_some())
            .and_then(|deadline| deadline.checked_sub(now_unix_ms()))
            .filter(|ms| *ms > 0)
            .ok_or_else(|| Error::Invalid("expected a live bound continuation".into()))?;
        Ok(std::time::Duration::from_millis(remaining))
    }

    /// The immutable request must come from a trusted checkpoint. Only the
    /// version, state and last-write time change across the terminal CAS.
    pub fn verify_binding(&self, expected: &Self) -> Result<(), Error> {
        expected.validate()?;
        self.validate()?;
        let mut normalized = expected.clone();
        normalized.updated_at_unix_ms = self.updated_at_unix_ms;
        normalized.version = self.state.record_version();
        normalized.state = self.state.clone();
        if expected.version != 1 || !matches!(expected.state, State::Pending) || &normalized != self
        {
            return Err(Error::Invalid("continuation identity mismatch".into()));
        }
        Ok(())
    }
}

async fn load_checked(
    store: &dyn SchemeContinuationStore,
    expected: &Record,
) -> Result<Record, Error> {
    expected.validate()?;
    let record = store
        .load(&expected.continuation_id)
        .await?
        .ok_or_else(|| Error::NotFound(expected.continuation_id.clone()))?;
    record.verify_binding(expected)?;
    Ok(record)
}

/// A worker may persist a terminal result without holding a VM token. A lost
/// acknowledgement must be reconciled by reading the journal before retry.
pub async fn commit_continuation(
    store: &dyn SchemeContinuationStore,
    pending: &Record,
    state: State,
) -> Result<Record, Error> {
    let current = load_checked(store, pending).await?;
    if current.version != pending.version {
        return Err(Error::Conflict {
            id: pending.continuation_id.clone(),
            expected: pending.version,
            actual: current.version,
        });
    }
    if &current != pending || matches!(state, State::Pending) {
        return Err(Error::Invalid(
            "expected the original pending record and terminal result".into(),
        ));
    }
    // A third-party store may persist before returning its record to us.
    current.validate_result(&state, now_unix_ms())?;
    let resolved = store
        .resolve(&pending.continuation_id, pending.version, state.clone())
        .await?;
    resolved.verify_binding(pending)?;
    if resolved.state != state {
        return Err(Error::Invalid(
            "unexpected committed continuation state".into(),
        ));
    }
    Ok(resolved)
}

/// Bind a new VM's waiting point to a trusted request, then replay only the
/// durable winner. A completed result remains readable after its deadline.
pub async fn replay_stored_continuation(
    store: &dyn SchemeContinuationStore,
    expected: &Record,
    token: &PendingToken,
) -> Result<bool, Error> {
    let record = load_checked(store, expected).await?;
    publish_checked(&record, token)
}

pub(super) fn publish_checked(record: &Record, token: &PendingToken) -> Result<bool, Error> {
    // A business Unknown requires host reconciliation. Do not turn it into
    // a retryable VM failure or allow Scheme to repeat the side effect.
    if let (Some(_), State::Unknown { reason, .. }) = (&record.admission, &record.state) {
        return Err(Error::OutcomeUnknown {
            operation_id: record.operation_id.clone(),
            reason: reason.clone(),
        });
    }
    publish_continuation(record, token).map_err(|e| Error::Store(e.to_string()))
}

#[cfg(test)]
mod tests;
