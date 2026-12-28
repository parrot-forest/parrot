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
    pub fn with_outbox_projection(mut self, projection: Arc<dyn OutboxProjection>) -> Self {
        self.outbox_projection = Some(projection);
        self
    }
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
    store: Arc<dyn CheckpointStore>,
    cursor: AtomicUsize,
    bus: Option<EventBus>,
    projection: Option<Arc<dyn OutboxProjection>>,
}

impl CheckpointWriter {
    pub fn new(runtime: &InlineRuntime, store: Arc<dyn CheckpointStore>, cursor: usize) -> Self {
        Self {
            store,
            cursor: AtomicUsize::new(cursor),
            bus: runtime.event_bus.clone(),
            projection: runtime.outbox_projection.clone(),
        }
    }

    pub async fn persist(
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
                .map_err(error);
        };
        let offset = self.cursor.load(Ordering::Relaxed);
        let end = checkpoint.events.len();
        let suffix = checkpoint
            .events
            .get(offset..)
            .ok_or_else(|| error(DurableError::Conflict))?;
        let mut effects = Vec::new();
        if let Some(projector) = &self.projection {
            let tenant = checkpoint
                .admission
                .as_ref()
                .map(|a| a.context.tenant_id.as_str())
                .unwrap_or_default();
            for event in suffix {
                for intent in projector.project(tenant, event)? {
                    if tenant.trim().is_empty()
                        || intent.tenant_id != tenant
                        || intent.outbox_id.trim().is_empty()
                        || intent.operation_id.trim().is_empty()
                        || intent.delivered
                        || intent.attempts != 0
                    {
                        return Err(RuntimeError::InvalidInput(
                            "invalid runtime outbox intent".into(),
                        ));
                    }
                    effects.push(intent);
                }
            }
        }
        let events = suffix.to_vec();
        let publish = self.bus.as_ref().map(|_| events.clone());
        atomic
            .commit(DurableCommitRequest {
                checkpoint,
                expected_checkpoint_version: expected,
                expected_event_sequence: offset as u64,
                events,
                effects,
                fencing_token: token,
            })
            .await
            .map_err(error)?;
        self.cursor.store(end, Ordering::Relaxed);
        if let (Some(bus), Some(committed)) = (&self.bus, publish) {
            for event in committed {
                bus.publish(event);
            }
        }
        Ok(())
    }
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
