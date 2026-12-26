use super::{
    DecisionAuditError as Error, DecisionAuditRecord, DecisionAuditSignature,
    HmacSha256DecisionAuditSigner, SignedAuditRecord, SignedDecisionAuditPublisher,
};
use async_trait::async_trait;
use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue};
use parrot_orchestration_runtime::{AtomicEventStore, DurableError};
use ring::digest::{digest, SHA256};
use std::{collections::BTreeMap, sync::Arc};

impl From<DurableError> for Error {
    fn from(error: DurableError) -> Self {
        match error {
            DurableError::Unknown {
                operation_id,
                reason,
            } => Self::Unknown {
                operation_id,
                reason,
            },
            error => Self::Store(error.to_string()),
        }
    }
}

/// Verify against trusted keys selected by the host, never a key supplied by the record.
pub trait DecisionAuditVerifier: Send + Sync {
    fn verify(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
        signature: &DecisionAuditSignature,
    ) -> Result<bool, Error>;
}

impl DecisionAuditVerifier for HmacSha256DecisionAuditSigner {
    fn verify(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
        signature: &DecisionAuditSignature,
    ) -> Result<bool, Error> {
        Self::verify(self, event_id, record, signature)
    }
}

impl<V: DecisionAuditVerifier> DecisionAuditVerifier for BTreeMap<String, V> {
    fn verify(
        &self,
        event_id: &str,
        record: &DecisionAuditRecord,
        signature: &DecisionAuditSignature,
    ) -> Result<bool, Error> {
        match self.get(&signature.key_id) {
            Some(verifier) => verifier.verify(event_id, record, signature),
            None => Ok(false),
        }
    }
}

/// An immutable, signed publication per tenant and event id. Bind the backing
/// store to the application's runtime and tenant, allowing dedicated streams.
pub struct DurableDecisionAuditPublisher {
    events: Arc<dyn AtomicEventStore>,
    tenant: String,
    verifier: Arc<dyn DecisionAuditVerifier>,
}

impl DurableDecisionAuditPublisher {
    pub fn new(
        events: Arc<dyn AtomicEventStore>,
        tenant: impl Into<String>,
        verifier: Arc<dyn DecisionAuditVerifier>,
    ) -> Result<Self, Error> {
        let tenant = tenant.into();
        if tenant.trim().is_empty() {
            return Err(Error::Store("empty audit tenant".into()));
        }
        Ok(Self {
            events,
            tenant,
            verifier,
        })
    }

    fn stream(&self, event_id: &str) -> Result<String, Error> {
        if event_id.trim().is_empty() || event_id.contains('\0') {
            return Err(Error::Decode("invalid audit event id".into()));
        }
        let key = serde_json::to_vec(&(&self.tenant, event_id))
            .map_err(|e| Error::Decode(e.to_string()))?;
        let hash: String = digest(&SHA256, &key)
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Ok(format!("decision-audit:v1:{hash}"))
    }

    fn check(&self, event_id: &str, item: &SignedAuditRecord) -> Result<(), Error> {
        if item.event_id != event_id
            || item.record.tenant_id != self.tenant
            || !self
                .verifier
                .verify(event_id, &item.record, &item.signature)?
        {
            return Err(Error::Decode("audit identity or signature mismatch".into()));
        }
        Ok(())
    }

    /// Reconcile uncertain publication by business id. A missing or revoked
    /// verification key must fail closed, not appear as an absent publication.
    pub async fn load(
        &self,
        event_id: &str,
    ) -> Result<Option<(DecisionAuditRecord, DecisionAuditSignature)>, Error> {
        let stream = self.stream(event_id)?;
        let page = self.events.read_from(&stream, None, 1).await?;
        if page.next.is_some() || page.events.len() > 1 {
            return Err(Error::Decode("multiple audit publications".into()));
        }
        let Some(event) = page.events.into_iter().next() else {
            return Ok(None);
        };
        if event.run_id != stream
            || event.event_id != stream
            || event.kind != EventKind::ExternalEventAccepted
            || event.step_id.is_some()
            || event.node_id.is_some()
        {
            return Err(Error::Decode("invalid audit publication envelope".into()));
        }
        let Some(OrchestrationValue::Text(payload)) = event.payload else {
            return Err(Error::Decode("missing signed audit payload".into()));
        };
        let item: SignedAuditRecord =
            serde_json::from_str(&payload).map_err(|e| Error::Decode(e.to_string()))?;
        self.check(event_id, &item)?;
        Ok(Some((item.record, item.signature)))
    }
}

#[async_trait]
impl SignedDecisionAuditPublisher for DurableDecisionAuditPublisher {
    async fn publish_signed(
        &self,
        event_id: &str,
        record: DecisionAuditRecord,
        signature: DecisionAuditSignature,
    ) -> Result<(), Error> {
        let stream = self.stream(event_id)?;
        let item = SignedAuditRecord {
            event_id: event_id.to_owned(),
            record,
            signature,
        };
        self.check(event_id, &item)?;
        let payload = serde_json::to_string(&item).map_err(|e| Error::Decode(e.to_string()))?;
        let event = OrchestrationEvent {
            event_id: stream.clone(),
            run_id: stream.clone(),
            node_id: None,
            step_id: None,
            kind: EventKind::ExternalEventAccepted,
            payload: Some(OrchestrationValue::Text(payload)),
        };
        match self.events.append_batch_if(&stream, 0, vec![event]).await {
            Ok(()) => Ok(()),
            // A backend may reject even an identical replay at a stale sequence.
            Err(DurableError::Conflict) => {
                if self.load(event_id).await? == Some((item.record, item.signature)) {
                    Ok(())
                } else {
                    Err(Error::Store("conflicting audit publication".into()))
                }
            }
            Err(e) => Err(e.into()),
        }
    }
}
