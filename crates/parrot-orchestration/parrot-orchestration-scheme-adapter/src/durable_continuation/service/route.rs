//! Trusted control-plane data. Only the host can create or restore a route.
use super::*;
use crate::SchemeContinuationStore;
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_runtime::DurableError;
use tokio::time::{timeout_at, Instant};

#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Route {
    version: u16,
    scope: DurableNamespace,
    pending: Record,
    revision: u64,
    capabilities: CapabilitySet,
}

impl Route {
    fn stream(journal: &DurableSchemeContinuationStore, id: &str) -> Result<String, Error> {
        Ok(format!(
            "scheme-route:v1:{}",
            crate::hash_id(&journal.stream(id)?)
        ))
    }

    fn event(&self, stream: &str) -> Result<OrchestrationEvent, Error> {
        let payload = serde_json::to_string(self).map_err(|e| Error::Invalid(e.to_string()))?;
        Ok(OrchestrationEvent {
            event_id: format!("scheme-route:{}", crate::hash_id(&payload)),
            run_id: stream.into(),
            step_id: Some(self.pending.step_id.clone()),
            node_id: Some(self.pending.node_id.clone()),
            kind: EventKind::CommandClaimed,
            payload: Some(OrchestrationValue::Text(payload)),
        })
    }

    async fn read(
        journal: &DurableSchemeContinuationStore,
        id: &str,
    ) -> Result<Option<Self>, Error> {
        let stream = Self::stream(journal, id)?;
        let page = journal
            .events
            .read_from(&stream, None, 2)
            .await
            .map_err(|e| super::super::map_error(id, e))?;
        let invalid = || Error::Fenced(id.into());
        if page.next.is_some() {
            return Err(invalid());
        }
        let event = match page.events.as_slice() {
            [] => return Ok(None),
            [event] => event,
            _ => return Err(invalid()),
        };
        let Some(OrchestrationValue::Text(payload)) = &event.payload else {
            return Err(invalid());
        };
        let route: Self = serde_json::from_str(payload).map_err(|_| invalid())?;
        if route.version != 1
            || route.scope != journal.scope
            || route.pending.continuation_id != id
            || route.event(&stream)? != *event
        {
            return Err(invalid());
        }
        Ok(Some(route))
    }
}

impl SchemeContinuationService {
    fn dispatch_deadline(&self) -> Result<Option<Instant>, Error> {
        let now = Instant::now();
        let remaining = self
            .expected
            .deadline_unix_ms
            .and_then(|end| end.checked_sub(crate::now_unix_ms()))
            .filter(|ms| *ms > 0);
        remaining
            .map(|ms| {
                now.checked_add(Duration::from_millis(ms))
                    .ok_or_else(|| Error::Invalid("continuation deadline out of range".into()))
            })
            .transpose()
    }

    async fn require_route(&self) -> Result<(), Error> {
        let id = &self.expected.continuation_id;
        let fenced = || Error::Fenced(id.clone());
        let live = self.live.as_ref().ok_or_else(fenced)?;
        self.authorize("read").await.map_err(|_| fenced())?;
        let route = Route::read(&self.journal, id).await?.ok_or_else(fenced)?;
        if route.pending != self.expected
            || route.revision != live.revision
            || route.capabilities != live.capabilities
        {
            return Err(fenced());
        }
        Ok(())
    }

    fn claim_stream(&self) -> Result<String, Error> {
        // VM replacement must not reset the original operation's claim.
        let identity = serde_json::to_string(&(&self.journal.scope, &self.expected.operation_id))
            .map_err(|e| Error::Invalid(e.to_string()))?;
        Ok(format!("scheme-dispatch:v1:{}", crate::hash_id(&identity)))
    }

    fn claim_event(&self, event_id: String) -> Result<OrchestrationEvent, Error> {
        let id = &self.expected.continuation_id;
        Ok(OrchestrationEvent {
            event_id,
            run_id: self.claim_stream()?,
            step_id: Some(self.expected.step_id.clone()),
            node_id: Some(self.expected.node_id.clone()),
            kind: EventKind::CommandClaimed,
            payload: Some(OrchestrationValue::Text(Route::stream(&self.journal, id)?)),
        })
    }

    async fn check_grants(&self, action: &str) -> Result<(), Error> {
        self.authorize_operations(&["read", "resolve", action])
            .await
            .map_err(|_| Error::Fenced(self.expected.continuation_id.clone()))
    }

    async fn authorized_pending(&self, action: &str) -> Result<(Record, Duration), Error> {
        let id = &self.expected.continuation_id;
        self.authorize("read")
            .await
            .map_err(|_| Error::Fenced(id.clone()))?;
        let current = self
            .journal
            .load(id)
            .await?
            .ok_or_else(|| Error::Fenced(id.clone()))?;
        self.check_grants(action).await?;
        let remaining = current.authorize_dispatch(&self.expected)?;
        Ok((current, remaining))
    }

    // The live policy lookup can block while another host cancels or resolves
    // this wait. A claim is not permission to call back on a stale snapshot.
    async fn refresh_for_callback(&self, prior: &Record, action: &str) -> Result<Record, Error> {
        let id = &self.expected.continuation_id;
        let fenced = || Error::Fenced(id.clone());
        let page = self
            .journal
            .events
            .read_from(&self.stream, None, 2)
            .await
            .map_err(|e| super::super::map_error(id, e))?;
        let latest = self.journal.decode_history(id, &page)?.ok_or_else(fenced)?;
        latest.verify_binding(&self.expected)?;
        if latest != *prior {
            if matches!(latest.state, State::Pending) {
                return Err(fenced());
            }
            // Reauthorize before disclosing a concurrently committed result.
            self.check_grants(action).await?;
            return Ok(latest);
        }
        // The last policy reply can already be stale. Transactional stores
        // serialize the final check with both revocation and cancellation.
        let operations = ["read", "resolve", action];
        if let Some(policy) = self.write_policy(&operations, true) {
            self.journal
                .events
                .verify_history_authorized(&self.stream, &page.events, &policy)
                .await
                .map_err(|_| fenced())?;
        }
        self.check_scopes(&operations).map_err(|_| fenced())?;
        Ok(latest)
    }

    async fn commit_checked(
        &self,
        pending: &Record,
        state: State,
        action: &str,
    ) -> Result<Record, Error> {
        // An inconclusive callback must leave the original claim and wait
        // intact. A persisted Unknown would permanently close reconciliation.
        if !matches!(state, State::Completed { .. } | State::Failed { .. }) {
            return Err(Error::OutcomeUnknown {
                operation_id: pending.operation_id.clone(),
                reason: "no confirmed continuation settlement".into(),
            });
        }
        let (latest, _) = self.authorized_pending(action).await?;
        if &latest != pending {
            return Err(Error::Fenced(self.expected.continuation_id.clone()));
        }
        // Do not add another storage read between the live check and the CAS.
        let next = latest.resolved(state)?;
        let operations = ["read", "resolve", action];
        self.journal
            .append_with_policy(&next, self.write_policy(&operations, true))
            .await?;
        self.check_grants(action).await?;
        Ok(next)
    }

    /// Recover a previously claimed dispatch using an authenticated, read-only
    /// business ledger. A lookup may run more than once. Never submit work here.
    /// Requires read, resolve and reconcile on the original live grant.
    /// Return None if no unique final receipt is available. The claim is never
    /// released. An ambiguous commit must be read back through the same route.
    /// An expired operation permits at most five seconds of authorized journal
    /// reads for an existing terminal result. It cannot invoke the lookup.
    pub async fn reconcile_dispatch<F, Fut>(&self, lookup: F) -> Result<Record, Error>
    where
        F: FnOnce(DurableNamespace, Record, Duration) -> Fut,
        Fut: std::future::Future<Output = Result<Option<SchemeDispatchReceipt>, Error>>,
    {
        // Past the execution deadline, allow only a bounded read of a winner.
        let deadline = self.dispatch_deadline()?;
        let end = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(5));
        self.until_deadline(end, self.reconcile_before(deadline, lookup))
            .await
    }

    async fn until_deadline(
        &self,
        end: Instant,
        operation: impl std::future::Future<Output = Result<Record, Error>>,
    ) -> Result<Record, Error> {
        // Tokio polls the inner future first. A synchronous store can return
        // a committed result after expiry without ever yielding to the timer.
        match timeout_at(end, operation).await {
            Ok(result) if Instant::now() < end => result,
            Ok(Err(error @ Error::Unknown { .. })) => Err(error),
            _ => Err(Error::OutcomeUnknown {
                operation_id: self.expected.operation_id.clone(),
                reason: "continuation deadline reached, verify the durable outcome".into(),
            }),
        }
    }

    async fn reconcile_before<F, Fut>(
        &self,
        deadline: Option<Instant>,
        lookup: F,
    ) -> Result<Record, Error>
    where
        F: FnOnce(DurableNamespace, Record, Duration) -> Fut,
        Fut: std::future::Future<Output = Result<Option<SchemeDispatchReceipt>, Error>>,
    {
        let id = &self.expected.continuation_id;
        let fenced = || Error::Fenced(id.clone());
        let unknown = || Error::OutcomeUnknown {
            operation_id: self.expected.operation_id.clone(),
            reason: "no confirmed continuation settlement".into(),
        };
        self.require_route().await?;
        self.check_grants("reconcile").await?;
        let stream = self.claim_stream()?;
        let page = self
            .journal
            .events
            .read_from(&stream, None, 2)
            .await
            .map_err(|e| super::super::map_error(id, e))?;
        let [claim] = page.events.as_slice() else {
            return Err(fenced());
        };
        if page.next.is_some()
            || uuid::Uuid::parse_str(&claim.event_id).is_err()
            || self.claim_event(claim.event_id.clone())? != *claim
        {
            return Err(fenced());
        }
        let pending = self.journal.load(id).await?.ok_or_else(fenced)?;
        pending.verify_binding(&self.expected)?;
        self.check_grants("reconcile").await?;
        if !matches!(pending.state, State::Pending) {
            return Ok(pending);
        }
        let deadline = deadline.ok_or_else(unknown)?;
        let pending = self.refresh_for_callback(&pending, "reconcile").await?;
        if !matches!(pending.state, State::Pending) {
            return Ok(pending);
        }
        let scope = self.journal.scope.clone();
        let args = (scope.clone(), pending.clone());
        let remaining = pending
            .authorize_dispatch(&self.expected)?
            .min(deadline.saturating_duration_since(Instant::now()));
        if remaining.is_zero() {
            return Err(unknown());
        }
        let receipt = lookup(args.0, args.1, remaining)
            .await
            .map_err(|_| unknown())?
            .ok_or_else(unknown)?;
        if Instant::now() >= deadline {
            return Err(unknown());
        }
        if receipt.scope != scope || receipt.pending != pending {
            return Err(fenced());
        }
        self.commit_checked(&pending, receipt.outcome, "reconcile")
            .await
            .map_err(|_| unknown())
    }

    /// Execute one host-side business callback for a provisioned operation.
    /// All contenders must use the same durable store and this entry point.
    /// A claim is never recycled, even after a crash before the callback.
    /// Reconcile an uncertain claim with the external ledger by operation id.
    /// The callback must pass that id to the downstream service for deduplication.
    /// Only Completed and Failed settle the wait. Pending, Cancelled and Unknown
    /// return OutcomeUnknown without releasing the claim, regardless of retryability.
    /// The parent deadline covers admission, the claim, the callback and the
    /// settlement acknowledgement. Once the claim starts, timeout is uncertain.
    pub async fn dispatch_once<F, Fut>(&self, submit: F) -> Result<Record, Error>
    where
        F: FnOnce(Record, Duration) -> Fut,
        Fut: std::future::Future<Output = Result<State, Error>>,
    {
        let fenced = || Error::Fenced(self.expected.continuation_id.clone());
        let end = self.dispatch_deadline()?.ok_or_else(fenced)?;
        timeout_at(end, async {
            self.require_route().await?;
            self.authorized_pending("dispatch").await
        })
        .await
        .map_err(|_| fenced())??;
        if Instant::now() >= end {
            return Err(fenced());
        }
        // Once the claim write starts, timeout cannot prove non-delivery.
        self.until_deadline(end, self.claim_and_submit(end, submit))
            .await
    }

    async fn claim_and_submit<F, Fut>(&self, end: Instant, submit: F) -> Result<Record, Error>
    where
        F: FnOnce(Record, Duration) -> Fut,
        Fut: std::future::Future<Output = Result<State, Error>>,
    {
        let id = &self.expected.continuation_id;
        let unknown = || Error::OutcomeUnknown {
            operation_id: self.expected.operation_id.clone(),
            reason: "continuation dispatch requires ledger reconciliation".into(),
        };
        let claim = self.claim_event(uuid::Uuid::new_v4().to_string())?;
        let stream = claim.run_id.clone();
        match self
            .journal
            .write_batch(
                &stream,
                0,
                vec![claim],
                self.write_policy(&["read", "resolve", "dispatch"], true),
            )
            .await
        {
            Ok(()) => (),
            Err(DurableError::Conflict) => return Err(unknown()),
            Err(error) => return Err(super::super::map_error(id, error)),
        }
        // Never turn a lost claim acknowledgement into another permit.
        let (pending, _) = self
            .authorized_pending("dispatch")
            .await
            .map_err(|_| unknown())?;
        let pending = self
            .refresh_for_callback(&pending, "dispatch")
            .await
            .map_err(|_| unknown())?;
        // Prepare the owned argument before the final budget check.
        let argument = pending.clone();
        let remaining = pending
            .authorize_dispatch(&self.expected)
            .map_err(|_| unknown())?
            .min(end.saturating_duration_since(Instant::now()));
        if remaining.is_zero() {
            return Err(unknown());
        }
        let state = submit(argument, remaining).await.map_err(|_| unknown())?;
        if Instant::now() >= end {
            return Err(unknown());
        }
        self.commit_checked(&pending, state, "dispatch")
            .await
            .map_err(|_| unknown())
    }

    /// Persist the immutable route before exposing its continuation RPC.
    /// This does not dispatch work. Retry an uncertain registration with the
    /// exact same record, or restore it using the trusted scope and id.
    /// An acknowledged write followed by failed authorization is Unknown.
    /// No caller is given access until the live policy has been rechecked.
    /// Retire unrestricted writers before enabling this route.
    pub async fn provision(
        journal: DurableSchemeContinuationStore,
        pending: Record,
        authority: Arc<dyn CapabilityAuthority>,
        revision: u64,
        capabilities: CapabilitySet,
    ) -> Result<Self, Error> {
        let route = Route {
            version: 1,
            scope: journal.scope.clone(),
            pending,
            revision,
            capabilities,
        };
        let id = &route.pending.continuation_id;
        let service = Self::new(journal.clone(), route.pending.clone())?.with_live_authority(
            authority,
            revision,
            route.capabilities.clone(),
        )?;
        let fenced = || Error::Fenced(id.clone());
        service.authorize("read").await.map_err(|_| fenced())?;
        if let Some(saved) = Route::read(&journal, id).await? {
            if saved != route {
                return Err(fenced());
            }
        } else {
            let operations = ["read", "create"];
            service
                .authorize_operations(&operations)
                .await
                .map_err(|_| fenced())?;
            // A peer may have registered the route and created the wait
            // since our first read. Never adopt an unregistered legacy wait.
            if journal.load(id).await?.is_some() {
                if Route::read(&journal, id).await?.as_ref() != Some(&route) {
                    return Err(fenced());
                }
                service.check_restored().await?;
                return Ok(service);
            }
            let stream = Route::stream(&journal, id)?;
            let event = route.event(&stream)?;
            let request_id = event.event_id.clone();
            service
                .authorize_operations(&operations)
                .await
                .map_err(|_| fenced())?;
            route.pending.validate_create()?;
            match journal
                .write_batch(
                    &stream,
                    0,
                    vec![event],
                    service.write_policy(&operations, true),
                )
                .await
            {
                Ok(()) => {
                    // A post-commit denial cannot roll back the immutable route.
                    // Never report that it was definitely refused before CAS.
                    service
                        .check_restored_for(&operations)
                        .await
                        .map_err(|_| Error::Unknown {
                            id: id.clone(),
                            request_id,
                            reason: "route could not be confirmed after commit".into(),
                        })?;
                    return Ok(service);
                }
                Err(DurableError::Conflict)
                    if Route::read(&journal, id).await?.as_ref() == Some(&route) => {}
                Err(DurableError::Conflict) => return Err(fenced()),
                Err(e) => return Err(super::super::map_error(id, e)),
            }
        }
        service.check_restored().await?;
        Ok(service)
    }

    /// Rebuild the exact route after restart without accepting a replacement
    /// policy revision, VM reference, or capability set from the caller.
    pub async fn restore(
        journal: DurableSchemeContinuationStore,
        id: &str,
        authority: Arc<dyn CapabilityAuthority>,
    ) -> Result<Self, Error> {
        Self::check_authority(&journal, authority.as_ref())
            .map_err(|_| Error::Fenced(id.into()))?;
        let route = Route::read(&journal, id)
            .await?
            .ok_or_else(|| Error::NotFound(id.into()))?;
        let service = Self::new(journal, route.pending)?.with_live_authority(
            authority,
            route.revision,
            route.capabilities,
        )?;
        service.check_restored().await?;
        Ok(service)
    }

    async fn check_restored(&self) -> Result<(), Error> {
        self.check_restored_for(&["read"]).await
    }

    async fn check_restored_for(&self, operations: &[&str]) -> Result<(), Error> {
        let id = &self.expected.continuation_id;
        let fenced = || Error::Fenced(id.clone());
        self.authorize_operations(operations)
            .await
            .map_err(|_| fenced())?;
        match self.journal.load(id).await? {
            Some(record) => record.verify_binding(&self.expected)?,
            None => self.expected.validate_create()?,
        }
        self.authorize_operations(operations)
            .await
            .map_err(|_| fenced())
    }
}
