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

    /// The path contains only a fixed resource name, a 256-bit lowercase hex identifier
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
            || !id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    async fn local() -> (ReceiptHttpClient, TcpListener) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/billing/", listener.local_addr().unwrap());
        (
            ReceiptHttpClient::new(&endpoint, "read-only").unwrap(),
            listener,
        )
    }

    async fn exchange(reply: &[u8]) -> Result<Option<bool>, DurableError> {
        let (client, listener) = local().await;
        let id = "ab".repeat(32);
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            while !buf.ends_with(b"\r\n\r\n") {
                assert!(socket.read_buf(&mut buf).await.unwrap() > 0 && buf.len() < 8192);
            }
            let request = String::from_utf8(buf).unwrap();
            assert!(request.starts_with(&format!("GET /billing/v1/result/{id}/7 HTTP/1.1\r\n")));
            assert!(request.contains("cache-control: no-store\r\n"));
            assert!(request.contains("authorization: Bearer read-only\r\n"));
            // The client may close immediately after reaching the size limit.
            let _ = socket.write_all(reply).await;
        };
        timeout(Duration::from_secs(5), async {
            let (result, ()) = tokio::join!(client.read("result", &id, 7, None), serve);
            result
        })
        .await
        .expect("one GET without a retry")
    }

    #[tokio::test]
    async fn noncanonical_identity_is_rejected_before_connecting() {
        let (client, listener) = local().await;
        let id = "AB".repeat(32);
        tokio::select! {
            result = client.read::<bool>("result", &id, 7, None) =>
                assert!(matches!(result, Err(DurableError::Conflict))),
            _ = listener.accept() => panic!("noncanonical request reached the server"),
            _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("validation timed out"),
        }
    }

    #[tokio::test]
    async fn chunked_json_respects_exact_cumulative_limit() {
        for extra in [0, 1] {
            let mut reply =
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ntrue\r\n".to_vec();
            let padding = MAX_REPLY - 4 + extra;
            reply.extend_from_slice(format!("{padding:x}\r\n").as_bytes());
            reply.resize(reply.len() + padding, b' ');
            reply.extend_from_slice(b"\r\n0\r\n\r\n");
            let result = exchange(&reply).await;
            if extra == 0 {
                assert_eq!(result.unwrap(), Some(true));
            } else {
                assert!(matches!(result, Err(DurableError::Conflict)));
            }
        }
    }

    #[tokio::test]
    async fn pending_outage_and_incomplete_body_are_distinct() {
        for code in [202, 204, 404] {
            let response = format!("HTTP/1.1 {code} pending\r\nContent-Length: 0\r\n\r\n");
            assert_eq!(exchange(response.as_bytes()).await.unwrap(), None);
        }
        for response in [
            "HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\ntrue",
        ] {
            assert!(matches!(
                exchange(response.as_bytes()).await,
                Err(DurableError::Store(_))
            ));
        }
        assert!(matches!(
            exchange(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\noops").await,
            Err(DurableError::Conflict)
        ));
    }
}
