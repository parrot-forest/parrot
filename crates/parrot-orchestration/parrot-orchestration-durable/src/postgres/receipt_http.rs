//! Read-only HTTP client for signed operation statements.
use parrot_orchestration_runtime::DurableError;
use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    Client, Url,
};
use std::time::Duration;

const MAX_REPLY: usize = 8 * 1024 * 1024;
/// GET-only transport. A decoded response still requires application-specific
/// signature, authority and scope verification before settlement.
pub struct ReceiptHttpClient {
    client: Client,
    url: Url,
    token: HeaderValue,
}
impl ReceiptHttpClient {
    pub fn new(base: &str, secret: &str) -> Result<Self, DurableError> {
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
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| unavailable())?;
        Ok(Self { client, url, token })
    }

    /// The path contains only a fixed resource name, a 256-bit hex identifier
    /// and a positive signing generation. The optional challenge is per read.
    pub async fn read<T: serde::de::DeserializeOwned>(
        &self,
        resource: &str,
        id: &str,
        generation: u64,
        challenge: Option<uuid::Uuid>,
    ) -> Result<Option<T>, DurableError> {
        if resource.is_empty()
            || resource.len() > 48
            || !resource
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b == b'-')
            || id.len() != 64
            || !id.bytes().all(|b| b.is_ascii_hexdigit())
            || generation == 0
        {
            return Err(DurableError::Conflict);
        }
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|_| DurableError::Conflict)?
            .pop_if_empty()
            .extend(["v1", resource, id, &generation.to_string()]);
        let mut request = self
            .client
            .get(url)
            .header(AUTHORIZATION, self.token.clone())
            .header("accept", "application/json")
            .header("cache-control", "no-store");
        if let Some(nonce) = challenge {
            request = request.header("parrot-receipt-challenge", nonce.to_string());
        }
        let mut response = request.send().await.map_err(|_| unavailable())?;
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
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| DurableError::Conflict)
    }
}

fn unavailable() -> DurableError {
    DurableError::Store("receipt service unavailable".into())
}
