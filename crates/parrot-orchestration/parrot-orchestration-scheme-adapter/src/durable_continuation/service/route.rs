//! Trusted control-plane data. Only the host can create or restore a route.
use super::*;
use crate::SchemeContinuationStore;
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_runtime::DurableError;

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
            service.authorize("create").await.map_err(|_| fenced())?;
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
            service.authorize("create").await.map_err(|_| fenced())?;
            route.pending.validate_create()?;
            match journal
                .events
                .append_batch_if(&stream, 0, vec![event])
                .await
            {
                Ok(()) => {
                    // A post-commit denial cannot roll back the immutable route.
                    // Never report that it was definitely refused before CAS.
                    if service.authorize("create").await.is_err() {
                        return Err(Error::Unknown {
                            id: id.clone(),
                            request_id,
                            reason: "route authorization changed during commit".into(),
                        });
                    }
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
        let id = &self.expected.continuation_id;
        let fenced = || Error::Fenced(id.clone());
        self.authorize("read").await.map_err(|_| fenced())?;
        match self.journal.load(id).await? {
            Some(record) => record.verify_binding(&self.expected)?,
            None => self.expected.validate_create()?,
        }
        self.authorize("read").await.map_err(|_| fenced())
    }
}
