use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

// Resolve through a second client while the permission check is suspended,
// after the dispatch claim and the first read of the pending record.
#[derive(Default)]
struct ClaimedRead {
    claimed: AtomicBool,
    seen: AtomicBool,
    resolved: AtomicBool,
}

struct WatchRead {
    transport: TcpDurableServiceTransport,
    state: Arc<ClaimedRead>,
    revoke: Option<Arc<MemoryCapabilityAuthority>>,
}

#[async_trait::async_trait]
impl DurableServiceTransport for WatchRead {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let claim = matches!(
            &request.operation,
            DurableServiceOperation::EventAppendBatchIf {run_id, ..}
            | DurableServiceOperation::EventReadFrom {run_id, ..}
            if run_id.starts_with("scheme-dispatch:")
        );
        let read = matches!(
            &request.operation,
            DurableServiceOperation::EventReadFrom {run_id, ..}
            if run_id.starts_with("scheme-continuation:")
        );
        let response = self.transport.call(request).await?;
        if response.result.is_ok() {
            if claim {
                self.state.claimed.store(true, Ordering::SeqCst);
            } else if read && self.state.claimed.load(Ordering::SeqCst) {
                if self.state.resolved.load(Ordering::SeqCst) {
                    if let Some(authority) = &self.revoke {
                        authority.publish(&scope(), 1, None).await.unwrap();
                    }
                }
                self.state.seen.store(true, Ordering::SeqCst);
            }
        }
        Ok(response)
    }
}

struct LateGrant {
    state: Arc<ClaimedRead>,
    source: Arc<MemoryCapabilityAuthority>,
    delayed: AtomicBool,
}

#[async_trait::async_trait]
impl CapabilityAuthority for LateGrant {
    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
        let snapshot = self.source.current(scope).await?;
        if self.state.seen.load(Ordering::SeqCst) && !self.delayed.swap(true, Ordering::SeqCst) {
            // A blocking authority can finish in one poll after its five-second limit.
            std::thread::sleep(Duration::from_millis(5100));
        }
        Ok(snapshot)
    }
}

async fn late_grant(lookup: bool) {
    let root = tempfile::tempdir().unwrap();
    let (mut server, endpoint) = spawn(&root).await;
    let direct = client(TcpDurableServiceTransport::new(&endpoint));
    let (original, pending, source) = dispatch_route(&direct).await;
    if lookup {
        let lost = original
            .dispatch_once(|_, _| async { Err(Error::Store("lost".into())) })
            .await;
        assert!(matches!(lost, Err(Error::OutcomeUnknown { .. })));
    }
    let state = Arc::new(ClaimedRead::default());
    let authority = Arc::new(LateGrant {
        state: state.clone(),
        source: source.clone(),
        delayed: AtomicBool::new(false),
    });
    let service = Service::restore(
        client(WatchRead {
            transport: TcpDurableServiceTransport::new(endpoint),
            revoke: None,
            state,
        }),
        "handoff",
        authority.clone(),
    )
    .await
    .unwrap();
    let mut calls = 0;
    let result = if lookup {
        service
            .reconcile_dispatch(|_, _, _| {
                calls += 1;
                async { Ok(None) }
            })
            .await
    } else {
        service
            .dispatch_once(|_, _| {
                calls += 1;
                async { Ok(complete()) }
            })
            .await
    };
    assert!(authority.delayed.load(Ordering::SeqCst));
    assert_eq!(calls, 0, "late policy response permitted a callback");
    if lookup {
        assert!(matches!(result, Err(Error::Fenced(_))));
    } else {
        assert!(
            matches!(result, Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == pending.operation_id)
        );
    }
    assert_eq!(direct.load("handoff").await.unwrap(), Some(pending.clone()));
    server.kill().await.unwrap();
    let (mut replacement, endpoint) = spawn(&root).await;
    let fresh = client(TcpDurableServiceTransport::new(endpoint));
    let restored = Service::restore(fresh.clone(), "handoff", source)
        .await
        .unwrap();
    let duplicate = restored
        .dispatch_once(|_, _| async { panic!("claim recycled") })
        .await;
    assert!(matches!(duplicate, Err(Error::OutcomeUnknown { .. })));
    assert_eq!(fresh.load("handoff").await.unwrap(), Some(pending));
    replacement.kill().await.unwrap();
}

#[tokio::test]
async fn late_grant_does_not_authorize_submission() {
    late_grant(false).await;
}

#[tokio::test]
async fn late_grant_does_not_authorize_lookup() {
    late_grant(true).await;
}

struct ResolveDuringCheck {
    state: Arc<ClaimedRead>,
    client: Store,
    terminal: State,
    source: Arc<MemoryCapabilityAuthority>,
    peer: Option<DurableServiceClient<TcpDurableServiceTransport>>,
}

#[async_trait::async_trait]
impl CapabilityAuthority for ResolveDuringCheck {
    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
        if self.state.seen.load(Ordering::SeqCst)
            && !self.state.resolved.swap(true, Ordering::SeqCst)
        {
            if let Some(peer) = &self.peer {
                // Signal only after the route observed both the claim and Pending.
                peer.append(grant_barrier("grant-ready")).await.unwrap();
                loop {
                    let latest = self.client.load("handoff").await.unwrap().unwrap();
                    if latest.state != State::Pending {
                        assert_eq!(latest.state, self.terminal);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            } else {
                self.client
                    .resolve("handoff", 1, self.terminal.clone())
                    .await
                    .unwrap();
            }
        }
        self.source.current(scope).await
    }
}

async fn resolve_at_grant(lookup: bool, terminal: State, revoke: bool) {
    let root = tempfile::tempdir().unwrap();
    let (mut server, endpoint) = spawn(&root).await;
    check_grant(endpoint, lookup, terminal, revoke, false).await;
    server.kill().await.unwrap();
}

async fn check_grant(
    endpoint: String,
    lookup: bool,
    terminal: State,
    revoke: bool,
    separate_peer: bool,
) {
    let peer = separate_peer.then(|| barrier_client(&endpoint));
    if let Some(events) = &peer {
        // Worker startup must not consume the live authorization timeout.
        wait_for_marker(events, "peer-ready").await;
    }
    let direct = client(TcpDurableServiceTransport::new(&endpoint));
    let (original, pending, source) = dispatch_route(&direct).await;
    if lookup {
        let lost = original
            .dispatch_once(|_, _| async { Err(Error::Store("lost".into())) })
            .await;
        assert!(matches!(lost, Err(Error::OutcomeUnknown { .. })));
    }
    let state = Arc::new(ClaimedRead::default());
    let route = Service::restore(
        client(WatchRead {
            transport: TcpDurableServiceTransport::new(endpoint),
            revoke: revoke.then(|| source.clone()),
            state: state.clone(),
        }),
        "handoff",
        Arc::new(ResolveDuringCheck {
            state: state.clone(),
            client: direct.clone(),
            terminal: terminal.clone(),
            source,
            peer,
        }),
    )
    .await
    .unwrap();
    let called = AtomicBool::new(false);
    let outcome = if lookup {
        route
            .reconcile_dispatch(|_, _, _| async {
                called.store(true, Ordering::SeqCst);
                Ok(None)
            })
            .await
    } else {
        route
            .dispatch_once(|_, _| async {
                called.store(true, Ordering::SeqCst);
                Ok(complete())
            })
            .await
    };
    let winner = direct.load("handoff").await.unwrap().unwrap();
    assert!(state.resolved.load(Ordering::SeqCst));
    assert_eq!(winner.version, 2);
    assert_eq!(winner.operation_id, pending.operation_id);
    assert_eq!(winner.state, terminal);
    assert!(
        !called.load(Ordering::SeqCst),
        "callback ran after durable resolution"
    );
    if revoke {
        assert!(matches!(outcome, Err(Error::Fenced(_))));
    } else if lookup {
        assert_eq!(outcome.unwrap(), winner);
    } else {
        assert!(
            matches!(outcome, Err(Error::OutcomeUnknown { operation_id, .. })
            if operation_id == pending.operation_id)
        );
    }
}

#[tokio::test]
async fn cancel_during_live_check_prevents_submission() {
    resolve_at_grant(false, State::Cancelled, false).await;
}

#[tokio::test]
async fn cancel_during_live_check_prevents_lookup() {
    resolve_at_grant(true, State::Cancelled, false).await;
}

#[tokio::test]
async fn completion_during_live_check_prevents_repeat_calls() {
    resolve_at_grant(false, complete(), false).await;
    resolve_at_grant(true, complete(), false).await;
}

#[tokio::test]
async fn revocation_during_live_check_hides_concurrent_winner() {
    resolve_at_grant(true, complete(), true).await;
}

fn barrier_client(endpoint: &str) -> DurableServiceClient<TcpDurableServiceTransport> {
    DurableServiceClient::new(
        Arc::new(TcpDurableServiceTransport::new(endpoint)),
        namespace(""),
    )
}

fn grant_barrier(marker: &str) -> parrot_orchestration_core::OrchestrationEvent {
    parrot_orchestration_core::OrchestrationEvent {
        event_id: marker.into(),
        run_id: format!("grant-barrier-{marker}"),
        step_id: None,
        node_id: None,
        kind: parrot_orchestration_core::EventKind::CommandClaimed,
        payload: None,
    }
}

async fn wait_for_marker(events: &DurableServiceClient<TcpDurableServiceTransport>, marker: &str) {
    let expected = grant_barrier(marker);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let markers = events.read(&expected.run_id).await.unwrap();
            if !markers.is_empty() {
                assert_eq!(markers, [expected]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {marker}"));
}

async fn grant_peer(endpoint: &str, terminal: State) {
    let events = barrier_client(endpoint);
    let store = client(TcpDurableServiceTransport::new(endpoint));
    events.append(grant_barrier("peer-ready")).await.unwrap();
    wait_for_marker(&events, "grant-ready").await;
    let pending = store.load("handoff").await.unwrap().unwrap();
    assert_eq!((pending.version, pending.state), (1, State::Pending));
    let winner = store.resolve("handoff", 1, terminal.clone()).await.unwrap();
    assert_eq!(winner.operation_id, pending.operation_id);
    assert_eq!((winner.version, winner.state), (2, terminal));
}

#[tokio::test]
async fn grant_handoff() {
    let Ok(case) = std::env::var("PARROT_SCHEME_GRANT_CASE") else {
        let root = tempfile::tempdir().unwrap();
        let (mut server, endpoint) = spawn(&root).await;
        tokio::join!(
            check_grant(endpoint.clone(), false, State::Cancelled, false, true),
            grant_peer(&endpoint, State::Cancelled)
        );
        server.kill().await.unwrap();
        return;
    };
    let (lookup, terminal, revoke) = match case.as_str() {
        "cancel-submit" => (false, State::Cancelled, false),
        "cancel-lookup" => (true, State::Cancelled, false),
        "complete-submit" => (false, complete(), false),
        "complete-lookup" => (true, complete(), false),
        "revoke-lookup" => (true, complete(), true),
        _ => panic!("unknown grant handoff case"),
    };
    let role = std::env::var(ROLE).unwrap();
    let endpoint = std::env::var(ENDPOINT).unwrap();
    match role.as_str() {
        "owner" => check_grant(endpoint, lookup, terminal, revoke, true).await,
        "peer" => grant_peer(&endpoint, terminal).await,
        "verify" => {
            let store = client(TcpDurableServiceTransport::new(endpoint));
            let winner = store.load("handoff").await.unwrap().unwrap();
            assert_eq!(winner.version, 2);
            assert_eq!(winner.state, terminal);
            let (_, authority) = dispatch_authority().await;
            if revoke {
                authority.publish(&scope(), 1, None).await.unwrap();
                assert!(matches!(
                    Service::restore(store, "handoff", authority).await,
                    Err(Error::Fenced(_))
                ));
            } else {
                let service = Service::restore(store, "handoff", authority).await.unwrap();
                assert!(service
                    .dispatch_once(|_, _| async { panic!("repeat submit") })
                    .await
                    .is_err());
                let replay = service
                    .reconcile_dispatch(|_, _, _| async { panic!("repeat lookup") })
                    .await
                    .unwrap();
                assert_eq!(winner, replay);
            }
        }
        _ => panic!("unknown grant handoff role"),
    }
    println!("GRANT_FINISHED {case} {role}");
}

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
            ) => run_id.starts_with("scheme-route:") || run_id.starts_with("scheme-dispatch:"),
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
async fn dispatch_once_lost_claim_ack_and_revocation_do_not_authorize_a_callback() {
    for revoke in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (mut server, endpoint) = spawn(&root).await;
        let store = client(TcpDurableServiceTransport::new(endpoint.clone()));
        let (_, record, authority) = dispatch_route(&store).await;
        let triggered = Arc::new(AtomicBool::new(false));
        let interrupted = client(Intercept {
            transport: TcpDurableServiceTransport::new(endpoint),
            fault: if revoke {
                Fault::Revoke(authority.clone())
            } else {
                Fault::LoseAck
            },
            triggered: triggered.clone(),
        });
        let service = Service::restore(interrupted, "handoff", authority.clone())
            .await
            .unwrap();
        let submit = |_: Record, _: Duration| async { panic!("unconfirmed claim dispatched") };
        let result = service.dispatch_once(submit).await;
        assert!(triggered.load(Ordering::SeqCst));
        if revoke {
            assert!(
                matches!(result, Err(Error::OutcomeUnknown { .. })),
                "{result:?}"
            );
        } else {
            assert!(matches!(result, Err(Error::Unknown { .. })), "{result:?}");
        }
        assert_eq!(store.load("handoff").await.unwrap(), Some(record));
        server.kill().await.unwrap();
        let (mut next, endpoint) = spawn(&root).await;
        let store = client(TcpDurableServiceTransport::new(endpoint));
        let restored = Service::restore(store, "handoff", authority).await;
        if revoke {
            assert!(matches!(restored, Err(Error::Fenced(_))));
        } else {
            assert!(matches!(
                restored.unwrap().dispatch_once(submit).await,
                Err(Error::OutcomeUnknown { .. })
            ));
        }
        next.kill().await.unwrap();
    }
}

#[tokio::test]
async fn dispatch_once_cannot_overwrite_cancellation_or_retry_in_a_new_generation() {
    let store = local();
    let (service, mut record, authority) = dispatch_route(&store).await;
    let result = service
        .dispatch_once(|_, _| async {
            store.resolve("handoff", 1, State::Cancelled).await.unwrap();
            Ok(complete())
        })
        .await;
    assert!(matches!(result, Err(Error::OutcomeUnknown { .. })));
    assert_eq!(
        store.load("handoff").await.unwrap().unwrap().state,
        State::Cancelled
    );
    record.continuation_id = "new-wait".into();
    record.generation += 1;
    let mut policy = policy();
    policy.grants[0].operations.insert("dispatch".into());
    policy.grants[0].operations.insert("reconcile".into());
    let next = Service::provision(
        store.clone(),
        record.clone(),
        authority,
        1,
        CapabilitySet::scoped(policy).unwrap(),
    )
    .await
    .unwrap();
    store.create(record.clone()).await.unwrap();
    assert!(
        matches!(next.dispatch_once(|_, _| async { panic!("duplicate") }).await,
        Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == record.operation_id)
    );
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
