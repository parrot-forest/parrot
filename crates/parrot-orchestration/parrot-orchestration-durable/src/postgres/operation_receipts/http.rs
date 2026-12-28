//! Read-only HTTP client for signed operation statements.
use super::*;
use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    Client, Url,
};
use std::time::Duration;

const MAX_REPLY: usize = 8 * 1024 * 1024;
struct Endpoint {
    url: Url,
    token: HeaderValue,
}
impl Endpoint {
    fn new(base: &str, secret: &str) -> Result<Self, DurableError> {
        let url = Url::parse(base).map_err(|_| DurableError::Conflict)?;
        if !(url.scheme() == "https"
            || url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]")))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || secret.is_empty()
            || !secret.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(DurableError::Conflict);
        }
        let mut token = HeaderValue::from_str(&format!("Bearer {secret}"))
            .map_err(|_| DurableError::Conflict)?;
        token.set_sensitive(true);
        Ok(Self { url, token })
    }
}

impl OperationReceiptKey {
    /// Stable identifier shared at dispatch. Never put raw run or tenant ids in the URL.
    pub fn lookup_id(&self) -> Result<String, DurableError> {
        let bytes =
            serde_json::to_vec(&("parrot.operation-lookup.v1", self)).map_err(json_error)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}

/// Uses distinct read-only credentials for business results and charges.
/// Only use a route with endpoints authorized for the supervisor's tenant.
pub struct HttpOperationReceiptLookup {
    client: Client,
    result: Endpoint,
    charge: Endpoint,
}

fn unavailable() -> DurableError {
    DurableError::Store("operation receipt service unavailable".into())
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
        let result = Endpoint::new(result_url, result_token)?;
        let charge = Endpoint::new(charge_url, charge_token)?;
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| unavailable())?;
        Ok(Self {
            client,
            result,
            charge,
        })
    }
}

#[async_trait]
impl OperationReceiptLookup for HttpOperationReceiptLookup {
    async fn lookup(
        &self,
        query: &OperationReceiptQuery,
    ) -> Result<Option<SignedOperationFact>, DurableError> {
        if query.revision == 0 {
            return Err(DurableError::Conflict);
        }
        let (endpoint, role) = match query.role {
            ExternalReceiptRole::Result => (&self.result, "result"),
            ExternalReceiptRole::Charge => (&self.charge, "charge"),
        };
        let mut url = endpoint.url.clone();
        url.path_segments_mut()
            .map_err(|_| DurableError::Conflict)?
            .pop_if_empty()
            .extend([
                "v1",
                role,
                &query.key.lookup_id()?,
                &query.revision.to_string(),
            ]);
        let mut response = self
            .client
            .get(url)
            .header(AUTHORIZATION, endpoint.token.clone())
            .header("accept", "application/json")
            .header("cache-control", "no-store")
            .send()
            .await
            .map_err(|_| unavailable())?;
        match response.status().as_u16() {
            200 => {}
            202 | 204 | 404 => return Ok(None),
            _ => return Err(unavailable()),
        }
        if response
            .content_length()
            .is_some_and(|n| n > MAX_REPLY as u64)
        {
            return Err(DurableError::Conflict);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            if chunk.len() > MAX_REPLY - bytes.len() {
                return Err(DurableError::Conflict);
            }
            bytes.extend_from_slice(&chunk);
        }
        let proof = serde_json::from_slice(&bytes).map_err(|_| DurableError::Conflict)?;
        if !query.matches(&proof) {
            return Err(DurableError::Conflict);
        }
        Ok(Some(proof))
    }
}
