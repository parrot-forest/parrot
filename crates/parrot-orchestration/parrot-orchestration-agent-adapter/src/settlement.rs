//! Read-only, challenge-bound queries to trusted billing authorities.
//! The authority must fence the former writer before attesting a final bill.
//! Use separate bearer tokens, keys and authorization scopes for each service.
use crate::mcp_ledger::{
    McpAccountRecord, McpAccountStatus, McpSettlement, McpSettlementAuthority,
};
use async_trait::async_trait;
use parrot_agent_provider_api::ProviderError;
use parrot_agent_providers::{ProviderAttemptKey, ProviderBill, ProviderBillingAuthority};
use parrot_orchestration_durable::postgres::ReceiptHttpClient;
use parrot_orchestration_runtime::DurableError;
use ring::signature::{UnparsedPublicKey, ED25519};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// The signing service returns the same challenge as the GET header
/// `parrot-receipt-challenge`. Timestamps are UTC milliseconds.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettlementStatement<T> {
    pub challenge: String,
    pub signing_generation: u64,
    pub issued_unix_ms: u64,
    pub expires_unix_ms: u64,
    pub previous_writer_fenced: bool,
    pub final_bill: T,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedSettlement<T> {
    pub statement: SettlementStatement<T>,
    pub signature: Vec<u8>,
}

fn bytes(value: impl Serialize) -> Result<Vec<u8>, DurableError> {
    serde_json::to_vec(&value).map_err(|_| DurableError::Conflict)
}

impl SettlementStatement<ProviderBill> {
    /// Exact bytes to sign with the provider billing key.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, DurableError> {
        bytes(("parrot.provider-bill.v1", self))
    }
}

impl SettlementStatement<McpSettlement> {
    /// Exact bytes to sign with the MCP session billing key.
    pub fn signing_bytes(&self) -> Result<Vec<u8>, DurableError> {
        bytes(("parrot.mcp-settlement.v1", self))
    }
}

struct Authority {
    client: ReceiptHttpClient,
    key: [u8; 32],
    generation: u64,
}

impl Authority {
    fn new(base: &str, bearer: &str, key: [u8; 32], generation: u64) -> Result<Self, DurableError> {
        if generation == 0 || key == [0; 32] {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            client: ReceiptHttpClient::new(base, bearer)?,
            key,
            generation,
        })
    }

    async fn read<T: DeserializeOwned>(
        &self,
        role: &str,
        id: String,
        signing_bytes: impl FnOnce(&SettlementStatement<T>) -> Result<Vec<u8>, DurableError>,
    ) -> Result<Option<T>, DurableError> {
        let challenge = Uuid::new_v4();
        let Some(proof) = self
            .client
            .read::<SignedSettlement<T>>(role, &id, self.generation, Some(challenge))
            .await?
        else {
            return Ok(None);
        };
        let statement = proof.statement;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| DurableError::Conflict)?
            .as_millis();
        if !statement.previous_writer_fenced
            || statement.challenge != challenge.to_string()
            || statement.signing_generation != self.generation
            || u128::from(statement.issued_unix_ms) > now
            || u128::from(statement.expires_unix_ms) <= now
            || statement.expires_unix_ms - statement.issued_unix_ms > 300_000
        {
            return Err(DurableError::Conflict);
        }
        UnparsedPublicKey::new(&ED25519, self.key)
            .verify(&signing_bytes(&statement)?, &proof.signature)
            .map_err(|_| DurableError::Conflict)?;
        Ok(Some(statement.final_bill))
    }
}

/// Pin a provider billing key and generation for this authenticated route.
pub struct HttpProviderBillingAuthority(Authority);

impl HttpProviderBillingAuthority {
    pub fn new(
        base: &str,
        bearer: &str,
        key: [u8; 32],
        generation: u64,
    ) -> Result<Self, DurableError> {
        Authority::new(base, bearer, key, generation).map(Self)
    }
    /// Use the exact durable attempt, including its actual provider after rerouting.
    pub fn lookup_id(key: &ProviderAttemptKey) -> Result<String, DurableError> {
        Ok(format!(
            "{:x}",
            Sha256::digest(bytes(("parrot.provider-lookup.v1", key))?)
        ))
    }
}

#[async_trait]
impl ProviderBillingAuthority for HttpProviderBillingAuthority {
    async fn lookup(
        &self,
        key: &ProviderAttemptKey,
    ) -> Result<Option<ProviderBill>, ProviderError> {
        let conflict = || ProviderError::Protocol("invalid signed provider bill".into());
        let id = Self::lookup_id(key).map_err(|_| conflict())?;
        let bill = self
            .0
            .read(
                "provider-bill",
                id,
                SettlementStatement::<ProviderBill>::signing_bytes,
            )
            .await
            .map_err(|e| match e {
                DurableError::Store(_) => {
                    ProviderError::Unavailable("billing authority unavailable".into())
                }
                _ => conflict(),
            })?;
        if bill.as_ref().is_some_and(|b| {
            b.key != *key || b.receipt.trim().is_empty() || b.receipt.chars().any(char::is_control)
        }) {
            return Err(conflict());
        }
        Ok(bill)
    }
}

/// Pin an MCP settlement key and generation independently of session generation.
pub struct HttpMcpSettlementAuthority(Authority);

impl HttpMcpSettlementAuthority {
    pub fn new(
        base: &str,
        bearer: &str,
        key: [u8; 32],
        generation: u64,
    ) -> Result<Self, DurableError> {
        Authority::new(base, bearer, key, generation).map(Self)
    }
    /// Excludes mutable counters so a single operation retains its identity.
    pub fn lookup_id(record: &McpAccountRecord) -> Result<String, DurableError> {
        let input = bytes((
            "parrot.mcp-lookup.v1",
            record.binding,
            &record.operation_id,
            record.generation,
        ))?;
        Ok(format!("{:x}", Sha256::digest(input)))
    }
}

#[async_trait]
impl McpSettlementAuthority for HttpMcpSettlementAuthority {
    async fn confirmed(
        &self,
        record: &McpAccountRecord,
    ) -> Result<Option<McpSettlement>, DurableError> {
        if record.status != McpAccountStatus::Reserved {
            return Err(DurableError::Conflict);
        }
        let bill = self
            .0
            .read(
                "mcp-settlement",
                Self::lookup_id(record)?,
                SettlementStatement::<McpSettlement>::signing_bytes,
            )
            .await
            .map_err(|_| DurableError::Unknown {
                operation_id: record.operation_id.clone(),
                reason: "unverified MCP billing response".into(),
            })?;
        if bill.as_ref().is_some_and(|b| {
            b.binding != record.binding
                || b.generation != record.generation
                || b.operation_id != record.operation_id
                || b.receipt_id.trim().is_empty()
                || b.receipt_id.chars().any(char::is_control)
        }) {
            return Err(DurableError::Conflict);
        }
        Ok(bill)
    }
}
