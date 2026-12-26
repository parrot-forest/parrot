use super::{DurableSchemeContinuationStore, Error, Record, State};
use async_trait::async_trait;
use parrot_orchestration_durable::service::{
    DurableServiceError as ServiceError, DurableServiceHandler, DurableServiceOperation as Op,
    DurableServiceRequest, DurableServiceResponse, DurableServiceValue as Value,
    DURABLE_SERVICE_PROTOCOL_VERSION,
};
use parrot_orchestration_runtime::DurableNamespace;

/// Dedicated route for one authorized operation. Authentication and selection
/// of the trusted pending record belong to the deployment's RPC router.
/// Do not expose an unrestricted event store on the same credentials.
pub struct SchemeContinuationService {
    journal: DurableSchemeContinuationStore,
    expected: Record,
    namespace: DurableNamespace,
    stream: String,
}

impl SchemeContinuationService {
    pub fn new(journal: DurableSchemeContinuationStore, expected: Record) -> Result<Self, Error> {
        journal.validate(&expected.continuation_id, &expected)?;
        if expected.admission.is_none()
            || expected.version != 1
            || !matches!(expected.state, State::Pending)
        {
            return Err(Error::Invalid(
                "service requires a bound pending request".into(),
            ));
        }
        let stream = journal.stream(&expected.continuation_id)?;
        let mut namespace = journal.scope.clone();
        namespace.run_id.clear();
        Ok(Self {
            journal,
            expected,
            namespace,
            stream,
        })
    }

    async fn dispatch(&self, request: DurableServiceRequest) -> Result<Value, ServiceError> {
        if request.version != DURABLE_SERVICE_PROTOCOL_VERSION
            || request.request_id.trim().is_empty()
            || request.namespace != self.namespace
        {
            return Err(ServiceError::Fenced);
        }
        let append = match request.operation {
            Op::EventReadFrom {
                run_id,
                cursor: None,
                limit: 2,
            } if run_id == self.stream => None,
            Op::EventAppendBatchIf {
                run_id,
                expected_sequence,
                events,
            } if run_id == self.stream && expected_sequence <= 1 && events.len() == 1 => {
                Some((expected_sequence, events))
            }
            _ => return Err(ServiceError::Fenced),
        };
        let id = &self.expected.continuation_id;
        let mut page = self.journal.events.read_from(&self.stream, None, 2).await?;
        let check = |record: &Record| {
            record
                .verify_binding(&self.expected)
                .map_err(|_| ServiceError::Fenced)
        };
        let decode = |page: &_| {
            self.journal
                .decode_history(id, page)
                .map_err(|_| ServiceError::Fenced)
        };
        if let Some(current) = decode(&page)? {
            check(&current)?;
        }
        let Some((sequence, events)) = append else {
            return Ok(Value::EventPage(page));
        };
        if page.events.len() as u64 != sequence {
            return Err(ServiceError::Conflict);
        }
        // Validate the proposed history with the same decoder used for recovery.
        // Only the backend CAS can decide between concurrent terminal writes.
        page.events.extend_from_slice(&events);
        let proposed = decode(&page)?.ok_or(ServiceError::Fenced)?;
        check(&proposed)?;
        if sequence == 0 {
            proposed
                .validate_create()
                .map_err(|_| ServiceError::Fenced)?;
        } else if matches!(proposed.state, State::Completed { .. })
            && proposed
                .deadline_unix_ms
                .is_some_and(|deadline| crate::now_unix_ms() >= deadline)
        {
            return Err(ServiceError::Fenced);
        }
        self.journal
            .events
            .append_batch_if(&self.stream, sequence, events)
            .await?;
        Ok(Value::Unit)
    }
}

#[async_trait]
impl DurableServiceHandler for SchemeContinuationService {
    async fn handle(&self, request: DurableServiceRequest) -> DurableServiceResponse {
        DurableServiceResponse {
            version: DURABLE_SERVICE_PROTOCOL_VERSION,
            request_id: request.request_id.clone(),
            result: self.dispatch(request).await,
        }
    }
}
