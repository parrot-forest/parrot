//! Run-local coordination of a checkpoint, its event suffix and application outbox.
use super::*;
use std::sync::atomic::AtomicUsize;

/// Pure projection of a committed event into delivery intents. Implementations
/// must use deterministic identities and must not send anything themselves.
pub trait OutboxProjection: Send + Sync {
    fn project(
        &self,
        tenant: &str,
        event: &OrchestrationEvent,
    ) -> Result<Vec<OutboxRecord>, RuntimeError>;
}

impl InlineRuntime {
    /// Reconstruct the configured delivery intents without dispatching them.
    /// Callers must first validate the tenant and the committed event source.
    pub fn project_outbox_event(
        &self,
        tenant: &str,
        event: &OrchestrationEvent,
    ) -> Result<Vec<OutboxRecord>, RuntimeError> {
        let Some(projection) = &self.outbox_projection else {
            return Ok(Vec::new());
        };
        checked_projection(projection.as_ref(), tenant, event)
    }

    pub fn with_outbox_projection(mut self, projection: Arc<dyn OutboxProjection>) -> Self {
        self.outbox_projection = Some(projection);
        self
    }
}

fn checked_projection(
    projection: &dyn OutboxProjection,
    tenant: &str,
    event: &OrchestrationEvent,
) -> Result<Vec<OutboxRecord>, RuntimeError> {
    let records = projection.project(tenant, event)?;
    if records.iter().any(|intent| {
        tenant.trim().is_empty()
            || intent.tenant_id != tenant
            || intent.outbox_id.trim().is_empty()
            || intent.operation_id.trim().is_empty()
            || intent.delivered
            || intent.attempts != 0
    }) {
        return Err(RuntimeError::InvalidInput(
            "invalid runtime outbox intent".into(),
        ));
    }
    Ok(records)
}

pub(super) struct RunEvents {
    pub values: Vec<OrchestrationEvent>,
    pub atomic: bool,
}

impl std::ops::Deref for RunEvents {
    type Target = [OrchestrationEvent];
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

/// Shared only by the sequential checkpoint writes for one execution.
pub(super) struct CheckpointWriter {
    pub(super) store: Arc<dyn CheckpointStore>,
    cursor: AtomicUsize,
    original_len: usize,
    omitted: usize,
    bus: Option<EventBus>,
    projection: Option<Arc<dyn OutboxProjection>>,
}

impl CheckpointWriter {
    pub async fn new(
        runtime: &InlineRuntime,
        store: Arc<dyn CheckpointStore>,
        initial: Option<&RunCheckpoint>,
    ) -> Result<Self, RuntimeError> {
        let original_len = initial.map_or(0, |cp| cp.events.len());
        let mut cursor = original_len;
        let mut omitted = 0;
        if let (Some(atomic), Some(cp)) = (store.atomic_store(), initial) {
            if let Some(total) = store.verified_history_len(cp).map_err(error)? {
                omitted = total
                    .checked_sub(original_len)
                    .ok_or_else(|| error(DurableError::Conflict))?;
            } else {
                let log = atomic.read(&cp.run_id).await.map_err(error)?;
                if !cp.events.starts_with(&log) {
                    return Err(error(DurableError::Conflict));
                }
                cursor = log.len();
                if cursor < original_len {
                    let stored = store
                        .load(&cp.run_id)
                        .await
                        .map_err(error)?
                        .ok_or_else(|| error(DurableError::Conflict))?;
                    if stored.checkpoint_version != cp.checkpoint_version
                        || stored.events != cp.events
                    {
                        return Err(error(DurableError::Conflict));
                    }
                }
            }
        }
        Ok(Self {
            store,
            cursor: AtomicUsize::new(cursor),
            original_len,
            omitted,
            bus: runtime.event_bus.clone(),
            projection: runtime.outbox_projection.clone(),
        })
    }

    pub async fn persist(
        &self,
        checkpoint: RunCheckpoint,
        expected: u64,
    ) -> Result<(), RuntimeError> {
        observation::observe(
            "orchestration.checkpoint",
            self.persist_inner(checkpoint, expected),
            observation::Outcome::runtime,
        )
        .await
    }

    async fn persist_inner(
        &self,
        checkpoint: RunCheckpoint,
        expected: u64,
    ) -> Result<(), RuntimeError> {
        let token = checkpoint.fencing_token;
        let run = checkpoint.run_id.clone();
        let Some(atomic) = self.store.atomic_store() else {
            return self
                .store
                .compare_and_set_fenced(&run, expected, token, checkpoint)
                .await
                .map_err(write_error);
        };
        let offset = self.cursor.load(Ordering::Relaxed);
        let end = checkpoint.events.len();
        // Backfill old history in the transaction without reissuing intents or bus notifications.
        let suffix = checkpoint
            .events
            .get(offset.max(self.original_len)..)
            .ok_or_else(|| error(DurableError::Conflict))?;
        let mut effects = Vec::new();
        if let Some(projector) = &self.projection {
            let tenant = checkpoint
                .admission
                .as_ref()
                .map(|a| a.context.tenant_id.as_str())
                .unwrap_or_default();
            for event in suffix {
                effects.extend(checked_projection(projector.as_ref(), tenant, event)?);
            }
        }
        let events = checkpoint.events[offset..].to_vec();
        let publish = self.bus.as_ref().map(|_| suffix.to_vec());
        atomic
            .commit(DurableCommitRequest {
                checkpoint,
                expected_checkpoint_version: expected,
                expected_event_sequence: offset
                    .checked_add(self.omitted)
                    .ok_or_else(|| error(DurableError::Conflict))?
                    as u64,
                events,
                effects,
                fencing_token: token,
            })
            .await
            .map_err(write_error)?;
        self.cursor.store(end, Ordering::Relaxed);
        if let (Some(bus), Some(committed)) = (&self.bus, publish) {
            for event in committed {
                bus.publish(event);
            }
        }
        Ok(())
    }
}

fn write_error(err: DurableError) -> RuntimeError {
    if matches!(err, DurableError::Conflict) {
        if let Some(m) = metrics::Metrics::current() {
            m.checkpoint_conflict();
        }
    }
    error(err)
}

fn error(err: DurableError) -> RuntimeError {
    match err {
        DurableError::Unknown {
            operation_id,
            reason,
        } => RuntimeError::Unknown {
            node: "durable-checkpoint".into(),
            operation_id,
            reason,
        },
        other => RuntimeError::NodeFailed {
            node: "durable-checkpoint".into(),
            message: other.to_string(),
        },
    }
}
