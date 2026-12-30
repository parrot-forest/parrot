use super::{DurableSchemeContinuationStore, Error, Record, State};
use async_trait::async_trait;
use parrot_orchestration_core::CapabilitySet;
use parrot_orchestration_durable::service::{
    DurableServiceError as ServiceError, DurableServiceHandler, DurableServiceOperation as Op,
    DurableServiceRequest, DurableServiceResponse, DurableServiceValue as Value,
    DURABLE_SERVICE_PROTOCOL_VERSION,
};
use parrot_orchestration_runtime::{
    CapabilityAuthority, DurableNamespace, EventWritePolicy, PolicyScope,
};
use std::{sync::Arc, time::Duration};

mod route;

/// A trusted ledger's immutable request and result. Authenticate the ledger
/// independently and reject ambiguous matches before returning a receipt.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemeDispatchReceipt {
    pub scope: DurableNamespace,
    pub pending: Record,
    pub outcome: State,
}

struct LivePolicy {
    authority: Arc<dyn CapabilityAuthority>,
    transactional: bool,
    capabilities: CapabilitySet,
    revision: u64,
    scope: PolicyScope,
}

/// Dedicated route for one authorized operation. Authentication and selection
/// of the trusted pending record belong to the deployment's RPC router.
/// Do not expose an unrestricted event store on the same credentials.
pub struct SchemeContinuationService {
    journal: DurableSchemeContinuationStore,
    expected: Record,
    namespace: DurableNamespace,
    stream: String,
    live: Option<LivePolicy>,
}

impl SchemeContinuationService {
    fn check_authority(
        journal: &DurableSchemeContinuationStore,
        authority: &dyn CapabilityAuthority,
    ) -> Result<bool, ServiceError> {
        let domain = journal.events.event_policy_domain();
        if domain != authority.event_policy_domain()
            || domain.is_some() != authority.requires_atomic_event_policy()
        {
            return Err(ServiceError::Fenced);
        }
        Ok(domain.is_some())
    }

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
            live: None,
        })
    }

    /// Enable live admission for the exact capability snapshot from the
    /// parent checkpoint. The host authenticates the route's caller separately.
    /// The resource is the procedure name. Operations are read, create,
    /// resolve and cancel under the capability "scheme.continuation".
    /// Trusted host callbacks additionally require dispatch or reconcile.
    /// A transactional authority requires an atomic journal with the same
    /// process-local policy domain. For PostgreSQL, use the journal's
    /// `capability_authority()` or a clone of its pool. A freshly connected
    /// pool, even to the same server, has a different identity.
    pub fn with_live_authority(
        mut self,
        authority: Arc<dyn CapabilityAuthority>,
        revision: u64,
        capabilities: CapabilitySet,
    ) -> Result<Self, Error> {
        let scope = PolicyScope::new(
            &self.namespace.application_id,
            &self.namespace.runtime_id,
            &self.namespace.tenant_id,
        );
        let digest = crate::SchemeContinuationAdmission::digest_capabilities(&capabilities)?;
        let transactional = Self::check_authority(&self.journal, authority.as_ref())
            .map_err(|_| Error::Fenced(self.expected.continuation_id.clone()))?;
        if self.live.is_some()
            || revision == 0
            || scope.validate().is_err()
            || capabilities.policy.is_none()
            || !capabilities.allows("scheme.continuation")
            || !self
                .expected
                .admission
                .as_ref()
                .is_some_and(|a| a.capability_digest == digest)
        {
            return Err(Error::Fenced(self.expected.continuation_id.clone()));
        }
        self.live = Some(LivePolicy {
            authority,
            transactional,
            revision,
            scope,
            capabilities,
        });
        Ok(self)
    }

    fn write_policy<'a>(
        &'a self,
        operations: &'a [&'a str],
        check_deadline: bool,
    ) -> Option<EventWritePolicy<'a>> {
        let live = self.live.as_ref()?;
        live.transactional.then_some(EventWritePolicy {
            scope: &live.scope,
            revision: live.revision,
            capabilities: &live.capabilities,
            capability: "scheme.continuation",
            resource: &self.expected.procedure,
            operations,
            deadline_unix_ms: if check_deadline {
                self.expected.deadline_unix_ms
            } else {
                None
            },
        })
    }

    async fn authorize(&self, operation: &str) -> Result<(), ServiceError> {
        self.authorize_operations(&[operation]).await
    }

    async fn authorize_operations(&self, operations: &[&str]) -> Result<(), ServiceError> {
        let Some(live) = &self.live else {
            if self.journal.events.event_policy_domain().is_some() {
                return Err(ServiceError::Fenced);
            }
            return Ok(());
        };
        if live.transactional != Self::check_authority(&self.journal, live.authority.as_ref())? {
            return Err(ServiceError::Fenced);
        }
        // A blocking authority can finish a single poll after the timer expired.
        let end = tokio::time::Instant::now() + Duration::from_secs(5);
        let policy = tokio::time::timeout_at(end, live.authority.current(&live.scope))
            .await
            .ok()
            .and_then(Result::ok)
            .flatten()
            .filter(|p| tokio::time::Instant::now() < end && p.revision == live.revision)
            .ok_or(ServiceError::Fenced)?;
        policy
            .check(&live.scope, &live.capabilities)
            .map_err(|_| ServiceError::Fenced)?;
        self.check_scopes(operations)
    }

    fn check_scopes(&self, operations: &[&str]) -> Result<(), ServiceError> {
        let live = self.live.as_ref().ok_or(ServiceError::Fenced)?;
        let now = crate::now_unix_ms();
        for operation in operations {
            live.capabilities
                .require_scoped(
                    &live.scope.tenant,
                    "scheme.continuation",
                    &self.expected.procedure,
                    operation,
                    now,
                )
                .map_err(|_| ServiceError::Fenced)?;
        }
        Ok(())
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
        self.authorize("read").await?;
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
            self.authorize("read").await?;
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
        let operation = match proposed.state {
            State::Pending => "create",
            State::Cancelled => "cancel",
            _ => "resolve",
        };
        // Read and mutation grants may have independent expiry times.
        let operations = ["read", operation];
        self.authorize_operations(&operations).await?;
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
        let policy = self.write_policy(
            &operations,
            sequence == 0 || matches!(proposed.state, State::Completed { .. }),
        );
        self.journal
            .write_batch(&self.stream, sequence, events, policy)
            .await?;
        // A successful append cannot be undone by revocation during storage I/O.
        if self.authorize_operations(&operations).await.is_err() {
            return Err(ServiceError::Unknown {
                operation_id: request.request_id,
                reason: "continuation authorization changed during commit".into(),
            });
        }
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
