use crate::{Datum, Error, Registry, Result};
use sha2::{Digest, Sha256};
use std::{future::Future, pin::Pin, time::Instant};
use tokio::runtime::Handle;

type Cleanup = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// An explicit join operation for resources created by this invocation.
/// Borrowed systems never receive a shutdown request from the launcher.
pub struct Ownership(Option<(Handle, Cleanup)>);

impl Ownership {
    pub fn borrowed() -> Self {
        Self(None)
    }

    /// Construct inside a live Tokio runtime. The cleanup future must own
    /// its dependencies. It is started exactly once even if the caller leaves.
    pub fn owned(cleanup: impl Future<Output = Result<()>> + Send + 'static) -> Self {
        Self(Some((Handle::current(), Box::pin(cleanup))))
    }

    async fn finish(mut self, result: Result<Datum>) -> Result<Datum> {
        let Some((runtime, cleanup)) = self.0.take() else {
            return result;
        };
        match runtime
            .spawn(cleanup)
            .await
            .unwrap_or(Err(Error::OutcomeUnknown))
        {
            Ok(()) => result,
            Err(cleanup) => Err(Error::Cleanup {
                primary: result.err().map(Box::new),
                cleanup: Box::new(cleanup),
            }),
        }
    }
}

impl Drop for Ownership {
    fn drop(&mut self) {
        if let Some((runtime, cleanup)) = self.0.take() {
            drop(runtime.spawn(cleanup));
        }
    }
}

/// One trusted, immutable root program. The expected digest is supplied by
/// the deployment manifest. Never derive it from an untrusted request.
pub struct Entry {
    name: String,
    source: String,
}

impl Entry {
    pub fn admit(name: &str, source: &str, expected: [u8; 32]) -> Result<Self> {
        if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
            return Err(Error::InvalidKey);
        }
        if source.len() > 65536 {
            return Err(Error::Limit);
        }
        if <[u8; 32]>::from(Sha256::digest(source.as_bytes())) != expected {
            return Err(Error::Integrity);
        }
        Ok(Self {
            name: name.into(),
            source: source.into(),
        })
    }

    /// Assembly, authorization, VM execution and bridge drain share a deadline.
    /// The owner joins its own shutdown separately, including after failed setup.
    pub async fn launch(
        &self,
        ownership: Ownership,
        setup: impl Future<Output = Result<Registry>>,
        tenant: &str,
        aliases: &[(&str, &str)],
        input: Datum,
        deadline: Instant,
    ) -> Result<Datum> {
        let result = async {
            if Instant::now() >= deadline {
                return Err(Error::Deadline);
            }
            let host = tokio::time::timeout_at(deadline.into(), setup)
                .await
                .map_err(|_| Error::Deadline)??
                .for_tenant(tenant)?;
            let grant = host.issue(tenant, aliases, deadline)?;
            let result = host
                .authorize(&grant)?
                .run(&self.name, &self.source, input)
                .await;
            if let Err(cleanup) = host.cancel_and_wait(deadline).await {
                return Err(Error::Cleanup {
                    primary: result.err().map(Box::new),
                    cleanup: Box::new(cleanup),
                });
            }
            result
        }
        .await;
        ownership.finish(result).await
    }
}
