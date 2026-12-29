use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

enum Fault {
    Concurrent(Box<Record>, Store),
    LoseAck,
    Revoke(Arc<MemoryCapabilityAuthority>),
}

struct Intercept {
    transport: TcpDurableServiceTransport,
    fault: Fault,
    triggered: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl DurableServiceTransport for Intercept {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let selected = match (&self.fault, &request.operation) {
            (Fault::Concurrent(..), DurableServiceOperation::EventReadFrom { run_id, .. }) => {
                run_id.starts_with("scheme-route:")
            }
            (
                Fault::LoseAck | Fault::Revoke(_),
                DurableServiceOperation::EventAppendBatchIf { run_id, .. },
            ) => run_id.starts_with("scheme-route:"),
            _ => false,
        };
        let reply = self.transport.call(request).await?;
        if selected && reply.result.is_ok() && !self.triggered.swap(true, Ordering::SeqCst) {
            match &self.fault {
                Fault::Concurrent(r, store) => {
                    // Hold the first empty read while the peer registers and starts waiting.
                    Service::provision(
                        store.clone(),
                        *r.clone(),
                        source().await,
                        1,
                        CapabilitySet::scoped(policy()).unwrap(),
                    )
                    .await
                    .unwrap();
                    store.create(*r.clone()).await.unwrap();
                }
                Fault::LoseAck => {
                    return Err(DurableError::Unknown {
                        operation_id: reply.request_id,
                        reason: "registration reply lost".into(),
                    })
                }
                Fault::Revoke(authority) => {
                    authority.publish(&scope(), 1, None).await.unwrap();
                }
            }
        }
        Ok(reply)
    }
}

#[tokio::test]
async fn late_registration_recognizes_only_the_identical_winner() {
    for identical in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let (mut server, endpoint) = spawn(&root).await;
        let caps = CapabilitySet::scoped(policy()).unwrap();
        let pending = bound(&caps);
        let mut peer = pending.clone();
        if !identical {
            peer.generation += 1;
        }
        let fired = Arc::new(AtomicBool::new(false));
        let other = client(TcpDurableServiceTransport::new(&endpoint));
        let intercepted = client(Intercept {
            transport: TcpDurableServiceTransport::new(endpoint),
            fault: Fault::Concurrent(Box::new(peer.clone()), other.clone()),
            triggered: fired.clone(),
        });
        let result = Service::provision(intercepted, pending, source().await, 1, caps).await;
        assert!(fired.load(Ordering::SeqCst));
        if identical {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(Error::Fenced(_))));
        }
        assert_eq!(other.load("handoff").await.unwrap(), Some(peer));
        server.kill().await.unwrap();
    }
}

#[tokio::test]
async fn lost_registration_ack_or_post_commit_revocation_never_dispatches() {
    for revoked in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (mut server, endpoint) = spawn(&root).await;
        let authority = source().await;
        let caps = CapabilitySet::scoped(policy()).unwrap();
        let pending = bound(&caps);
        let fired = Arc::new(AtomicBool::new(false));
        let intercepted = client(Intercept {
            transport: TcpDurableServiceTransport::new(endpoint),
            fault: if revoked {
                Fault::Revoke(authority.clone())
            } else {
                Fault::LoseAck
            },
            triggered: fired.clone(),
        });
        let result = Service::provision(
            intercepted,
            pending.clone(),
            authority.clone(),
            1,
            caps.clone(),
        )
        .await;
        assert!(fired.load(Ordering::SeqCst));
        assert!(
            matches!(result, Err(Error::Unknown { id, request_id, .. }) if id == "handoff" && !request_id.is_empty())
        );
        server.kill().await.unwrap();
        let (mut server, endpoint) = spawn(&root).await;
        let store = client(TcpDurableServiceTransport::new(endpoint));
        let restored = Service::restore(store.clone(), "handoff", authority.clone()).await;
        let retry = Service::provision(store.clone(), pending, authority, 1, caps).await;
        if revoked {
            assert!(matches!(restored, Err(Error::Fenced(_))));
            assert!(matches!(retry, Err(Error::Fenced(_))));
        } else {
            restored.unwrap();
            retry.unwrap();
        }
        assert_eq!(store.load("handoff").await.unwrap(), None);
        server.kill().await.unwrap();
    }
}
