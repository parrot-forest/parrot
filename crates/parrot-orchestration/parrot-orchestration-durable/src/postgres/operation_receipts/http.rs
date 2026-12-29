//! Read-only HTTP clients for independent business and charge receipts.
use super::*;
use crate::postgres::ReceiptHttpClient;
#[cfg(feature = "workflow")]
use crate::postgres::{
    ExternalReceiptLookup, ExternalReceiptQuery, ExternalSubflowKey, ExternalSubflowPart,
    SignedExternalReceipt,
};

impl OperationReceiptKey {
    /// Stable identifier shared at dispatch. Never put raw run or tenant ids in the URL.
    pub fn lookup_id(&self) -> Result<String, DurableError> {
        let bytes =
            serde_json::to_vec(&("parrot.operation-lookup.v1", self)).map_err(json_error)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}

#[cfg(feature = "workflow")]
impl ExternalSubflowKey {
    /// Share this opaque identity with the two authorities at dispatch.
    pub fn lookup_id(&self) -> Result<String, DurableError> {
        let bytes = serde_json::to_vec(&("parrot.subflow-lookup.v1", self)).map_err(json_error)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}

/// Uses distinct read-only credentials for business results and charges.
/// Only use a route with endpoints authorized for the supervisor's tenant.
pub struct HttpOperationReceiptLookup {
    result: ReceiptHttpClient,
    charge: ReceiptHttpClient,
}

impl HttpOperationReceiptLookup {
    pub fn new(
        result_url: &str,
        result_token: &str,
        charge_url: &str,
        charge_token: &str,
    ) -> Result<Self, DurableError> {
        if result_token == charge_token {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            result: ReceiptHttpClient::new(result_url, result_token)?,
            charge: ReceiptHttpClient::new(charge_url, charge_token)?,
        })
    }
}

#[async_trait]
impl OperationReceiptLookup for HttpOperationReceiptLookup {
    async fn lookup(
        &self,
        query: &OperationReceiptQuery,
    ) -> Result<Option<SignedOperationFact>, DurableError> {
        let (endpoint, role) = match query.role {
            ExternalReceiptRole::Result => (&self.result, "result"),
            ExternalReceiptRole::Charge => (&self.charge, "charge"),
        };
        let proof = endpoint
            .read(role, &query.key.lookup_id()?, query.revision, None)
            .await?;
        if proof.as_ref().is_some_and(|p| !query.matches(p)) {
            return Err(DurableError::Conflict);
        }
        Ok(proof)
    }
}

/// Reads external child receipts. The workflow store checks signatures, expiry
/// and current signing keys under lock before accepting either part.
#[cfg(feature = "workflow")]
pub struct HttpExternalReceiptLookup(HttpOperationReceiptLookup);

#[cfg(feature = "workflow")]
impl HttpExternalReceiptLookup {
    pub fn new(
        result_url: &str,
        result_token: &str,
        charge_url: &str,
        charge_token: &str,
    ) -> Result<Self, DurableError> {
        HttpOperationReceiptLookup::new(result_url, result_token, charge_url, charge_token)
            .map(Self)
    }
}

#[cfg(feature = "workflow")]
#[async_trait]
impl ExternalReceiptLookup for HttpExternalReceiptLookup {
    async fn lookup(
        &self,
        query: &ExternalReceiptQuery,
    ) -> Result<Option<SignedExternalReceipt>, DurableError> {
        let (endpoint, role) = match query.role {
            ExternalReceiptRole::Result => (&self.0.result, "subflow-result"),
            ExternalReceiptRole::Charge => (&self.0.charge, "subflow-charge"),
        };
        let receipt: Option<SignedExternalReceipt> = endpoint
            .read(role, &query.key.lookup_id()?, query.generation, None)
            .await?;
        if let Some(proof) = &receipt {
            if proof.statement.query != *query
                || !matches!(
                    (query.role, &proof.statement.part),
                    (ExternalReceiptRole::Result, ExternalSubflowPart::Result(_))
                        | (
                            ExternalReceiptRole::Charge,
                            ExternalSubflowPart::Charge { .. }
                        )
                )
            {
                return Err(DurableError::Conflict);
            }
        }
        Ok(receipt)
    }
}
