use super::{
    hash_id, SchemeContinuationError as Error, SchemeContinuationRecord as Record,
    SchemeContinuationState as State, SchemeContinuationStore,
};
use async_trait::async_trait;
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_runtime::{
    AtomicEventStore, DurableError, DurableNamespace, EventWritePolicy,
};
use std::sync::Arc;

#[cfg(feature = "durable-service")]
pub mod service;

/// A bounded two-event journal per continuation. The underlying event store
/// must permit dedicated streams in the application's runtime and tenant.
/// Bind the service client to the tenant with no fixed run, and this adapter
/// to the actual business run. Never put VM handles in the journal.
#[derive(Clone)]
pub struct DurableSchemeContinuationStore {
    events: Arc<dyn AtomicEventStore>,
    scope: DurableNamespace,
}

impl DurableSchemeContinuationStore {
    pub fn new(events: Arc<dyn AtomicEventStore>, scope: DurableNamespace) -> Result<Self, Error> {
        if [
            &scope.application_id,
            &scope.runtime_id,
            &scope.tenant_id,
            &scope.run_id,
        ]
        .iter()
        .any(|s| s.trim().is_empty())
        {
            return Err(Error::Invalid("continuation scope is incomplete".into()));
        }
        Ok(Self { events, scope })
    }

    fn stream(&self, id: &str) -> Result<String, Error> {
        if id.trim().is_empty() {
            return Err(Error::Invalid("empty continuation id".into()));
        }
        let key =
            serde_json::to_string(&(&self.scope, id)).map_err(|e| Error::Invalid(e.to_string()))?;
        Ok(format!("scheme-continuation:v1:{}", hash_id(&key)))
    }

    fn validate(&self, id: &str, record: &Record) -> Result<(), Error> {
        record.validate()?;
        if record.continuation_id != id
            || record.application_id != self.scope.application_id
            || record.tenant_id != self.scope.tenant_id
            || record.run_id != self.scope.run_id
        {
            return Err(Error::Invalid("continuation identity mismatch".into()));
        }
        Ok(())
    }

    async fn append(&self, record: &Record) -> Result<(), Error> {
        self.append_with_policy(record, None).await
    }

    async fn write_batch(
        &self,
        stream: &str,
        sequence: u64,
        events: Vec<OrchestrationEvent>,
        policy: Option<EventWritePolicy<'_>>,
    ) -> Result<(), DurableError> {
        if let Some(policy) = policy {
            self.events
                .append_batch_if_authorized(stream, sequence, events, &policy)
                .await
        } else {
            self.events.append_batch_if(stream, sequence, events).await
        }
    }

    async fn append_with_policy(
        &self,
        record: &Record,
        policy: Option<EventWritePolicy<'_>>,
    ) -> Result<(), Error> {
        let id = &record.continuation_id;
        let stream = self.stream(id)?;
        let payload = serde_json::to_string(record).map_err(|e| Error::Invalid(e.to_string()))?;
        // Reject lossy projections (notably non-finite numbers) before CAS.
        if serde_json::from_str::<Record>(&payload).as_ref().ok() != Some(record) {
            return Err(Error::Invalid("lossy continuation projection".into()));
        }
        let event = OrchestrationEvent {
            // Different attempts must contend even for identical terminal values.
            event_id: uuid::Uuid::new_v4().to_string(),
            run_id: stream.clone(),
            step_id: Some(record.step_id.clone()),
            node_id: Some(record.node_id.clone()),
            kind: if record.version == 1 {
                EventKind::NodeSuspended
            } else {
                EventKind::ExternalEventAccepted
            },
            payload: Some(OrchestrationValue::Text(payload)),
        };
        let expected = record.version - 1;
        match self
            .write_batch(&stream, expected, vec![event], policy)
            .await
        {
            Ok(()) => Ok(()),
            Err(DurableError::Conflict) => match self.load(id).await? {
                Some(_) if expected == 0 => Err(Error::AlreadyExists(id.clone())),
                Some(existing) => Err(Error::Conflict {
                    id: id.clone(),
                    expected,
                    actual: existing.version,
                }),
                None => Err(Error::Store("CAS rejected without a visible record".into())),
            },
            Err(error) => Err(map_error(id, error)),
        }
    }
}

fn map_error(id: &str, error: DurableError) -> Error {
    match error {
        DurableError::Fenced => Error::Fenced(id.into()),
        DurableError::Unknown {
            operation_id,
            reason,
        } => Error::Unknown {
            id: id.into(),
            request_id: operation_id,
            reason,
        },
        other => Error::Store(other.to_string()),
    }
}

impl DurableSchemeContinuationStore {
    fn decode_history(
        &self,
        id: &str,
        page: &parrot_orchestration_runtime::EventPage,
    ) -> Result<Option<Record>, Error> {
        let stream = self.stream(id)?;
        if page.next.is_some() || page.events.len() > 2 {
            return Err(Error::Invalid(
                "unexpected continuation history length".into(),
            ));
        }
        let mut previous: Option<Record> = None;
        let mut previous_id = None;
        for event in &page.events {
            let Some(OrchestrationValue::Text(payload)) = &event.payload else {
                return Err(Error::Invalid("missing continuation projection".into()));
            };
            let record: Record =
                serde_json::from_str(payload).map_err(|e| Error::Invalid(e.to_string()))?;
            self.validate(id, &record)?;
            let invalid = || Error::Invalid("invalid continuation history".into());
            let event_id = uuid::Uuid::parse_str(&event.event_id).map_err(|_| invalid())?;
            if event.run_id != stream
                || event.node_id.as_ref() != Some(&record.node_id)
                || event.step_id.as_ref() != Some(&record.step_id)
                || previous_id == Some(event_id)
            {
                return Err(invalid());
            }
            if let Some(mut pending) = previous {
                pending.state = record.state.clone();
                pending.version = 2;
                pending.updated_at_unix_ms = record.updated_at_unix_ms;
                if event.kind != EventKind::ExternalEventAccepted
                    || matches!(record.state, State::Pending)
                    || pending != record
                {
                    return Err(invalid());
                }
            } else if event.kind != EventKind::NodeSuspended
                || record.version != 1
                || !matches!(record.state, State::Pending)
            {
                return Err(invalid());
            }
            previous_id = Some(event_id);
            previous = Some(record);
        }
        Ok(previous)
    }
}

#[async_trait]
impl SchemeContinuationStore for DurableSchemeContinuationStore {
    async fn load(&self, id: &str) -> Result<Option<Record>, Error> {
        let stream = self.stream(id)?;
        let page = self
            .events
            .read_from(&stream, None, 2)
            .await
            .map_err(|e| map_error(id, e))?;
        self.decode_history(id, &page)
    }

    async fn create(&self, record: Record) -> Result<(), Error> {
        self.validate(&record.continuation_id, &record)?;
        record.validate_create()?;
        self.append(&record).await
    }

    async fn resolve(&self, id: &str, expected: u64, state: State) -> Result<Record, Error> {
        if matches!(state, State::Pending) {
            return Err(Error::Invalid(
                "continuation resolution must be terminal".into(),
            ));
        }
        let current = self
            .load(id)
            .await?
            .ok_or_else(|| Error::NotFound(id.into()))?;
        if current.version != expected || !matches!(current.state, State::Pending) {
            return Err(Error::Conflict {
                id: id.into(),
                expected,
                actual: current.version,
            });
        }
        let next = current.resolved(state)?;
        self.append(&next).await?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SchemeContinuationRequest;
    use parrot_orchestration_runtime::{EventStore, MemoryEventStore};

    fn pending() -> Record {
        Record::pending(SchemeContinuationRequest {
            application_id: "app".into(),
            tenant_id: "tenant".into(),
            run_id: "run".into(),
            continuation_id: "id".into(),
            node_id: "node".into(),
            step_id: "step".into(),
            generation: 1,
            operation_id: "op".into(),
            procedure: "lookup".into(),
            payload_digest: "digest".into(),
            deadline_unix_ms: None,
        })
        .unwrap()
    }

    #[tokio::test]
    async fn rejects_wrong_scope_and_lossy_values_before_commit() {
        let events = Arc::new(MemoryEventStore::default());
        let scope = DurableNamespace::new("app", "runtime", "tenant", "run");
        let store = DurableSchemeContinuationStore::new(events.clone(), scope.clone()).unwrap();
        let mut other_scope = scope;
        other_scope.tenant_id = "other".into();
        let other = DurableSchemeContinuationStore::new(events, other_scope).unwrap();
        assert!(matches!(
            other.create(pending()).await,
            Err(Error::Invalid(_))
        ));
        let mut forged = pending();
        forged.state = State::Cancelled;
        assert!(matches!(store.create(forged).await, Err(Error::Invalid(_))));
        store.create(pending()).await.unwrap();
        assert_eq!(other.load("id").await.unwrap(), None);
        let lossy = State::Completed {
            output: OrchestrationValue::Number(f64::NAN),
        };
        assert!(matches!(
            store.resolve("id", 1, lossy).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(
            store.load("id").await.unwrap().unwrap().state,
            State::Pending
        );
    }

    #[tokio::test]
    async fn recovery_history_rejects_repeated_event_identity() {
        let events = Arc::new(MemoryEventStore::default());
        let scope = DurableNamespace::new("app", "runtime", "tenant", "run");
        let store = DurableSchemeContinuationStore::new(events.clone(), scope).unwrap();
        store.create(pending()).await.unwrap();
        let end = store.resolve("id", 1, State::Cancelled).await.unwrap();
        let stream = store.stream("id").unwrap();
        let mut page = events.read_from(&stream, None, 2).await.unwrap();
        assert_eq!(store.decode_history("id", &page).unwrap(), Some(end));
        let first = uuid::Uuid::parse_str(&page.events[0].event_id).unwrap();
        for duplicate in [first.to_string(), first.simple().to_string()] {
            page.events[1].event_id = duplicate;
            assert!(matches!(
                store.decode_history("id", &page),
                Err(Error::Invalid(_))
            ));
        }
    }

    #[tokio::test]
    async fn rejects_modified_operation_and_extra_history() {
        let events = Arc::new(MemoryEventStore::default());
        let scope = DurableNamespace::new("app", "runtime", "tenant", "run");
        let store = DurableSchemeContinuationStore::new(events.clone(), scope).unwrap();
        let record = pending();
        store.create(record.clone()).await.unwrap();
        let mut changed = record.resolved(State::Cancelled).unwrap();
        changed.operation_id = "unrelated".into();
        // Inject corruption below the public state machine.
        store.append(&changed).await.unwrap();
        assert!(matches!(store.load("id").await, Err(Error::Invalid(_))));
        let stream = store.stream("id").unwrap();
        let mut extra = events.read(&stream).await.unwrap().pop().unwrap();
        extra.event_id = uuid::Uuid::new_v4().to_string();
        events.append(extra).await.unwrap();
        assert!(
            matches!(store.load("id").await, Err(Error::Invalid(message)) if message.contains("length"))
        );
    }
}
