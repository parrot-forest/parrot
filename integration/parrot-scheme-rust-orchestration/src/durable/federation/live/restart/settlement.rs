use super::*;

async fn interrupt(service: &Service) {
    assert!(matches!(
        service
            .dispatch_once(|_, _| async { Err(Error::Store("business connection lost".into())) })
            .await,
        Err(Error::OutcomeUnknown { .. })
    ));
}

fn receipt(pending: &Record) -> SchemeDispatchReceipt {
    SchemeDispatchReceipt {
        scope: namespace("run-1"),
        pending: pending.clone(),
        outcome: complete(),
    }
}

async fn invalid_failure(code: &str, message: &str, lookup: bool) {
    let root = tempfile::tempdir().unwrap();
    let store = journal(root.path());
    let (caps, authority) = dispatch_authority().await;
    let mut pending = bound(&caps);
    let budget = &mut pending.admission.as_mut().unwrap().budget;
    budget.max_bytes = 1024;
    budget.consumed_bytes = 768;
    let service = Service::provision(store.clone(), pending.clone(), authority.clone(), 1, caps)
        .await
        .unwrap();
    store.create(pending.clone()).await.unwrap();
    let bad = State::Failed {
        code: code.into(),
        message: message.into(),
        retryable: true,
    };
    let result = if lookup {
        interrupt(&service).await;
        let mut bill = receipt(&pending);
        bill.outcome = bad;
        service
            .reconcile_dispatch(|_, _, _| async { Ok(Some(bill)) })
            .await
    } else {
        service.dispatch_once(|_, _| async { Ok(bad) }).await
    };
    assert!(
        matches!(result, Err(Error::OutcomeUnknown { ref operation_id, .. })
            if operation_id == &pending.operation_id),
        "invalid failure consumed the claim: {:?}",
        result.as_ref().map(|r| r.version)
    );
    drop(service);
    let reopened = journal(root.path());
    assert_eq!(
        reopened.load("handoff").await.unwrap().as_ref(),
        Some(&pending)
    );
    let restored = Service::restore(reopened.clone(), "handoff", authority)
        .await
        .unwrap();
    assert!(matches!(
        restored
            .dispatch_once(|_, _| async { panic!("duplicate submission") })
            .await,
        Err(Error::OutcomeUnknown { .. })
    ));
    let result = restored
        .reconcile_dispatch(|_, _, _| async { Ok(Some(receipt(&pending))) })
        .await
        .unwrap();
    assert_eq!(result.version, 2);
    assert_eq!(result.state, complete());
    recover(&reopened, &pending, false).await;
}

#[tokio::test]
async fn invalid_failure_dispatch_empty_code() {
    invalid_failure(" \t", "declined", false).await;
}

#[tokio::test]
async fn invalid_failure_dispatch_over_budget() {
    invalid_failure("DECLINED", &"x".repeat(260), false).await;
}

#[tokio::test]
async fn invalid_failure_lookup_empty_message() {
    invalid_failure("DECLINED", " \n", true).await;
}

#[tokio::test]
async fn invalid_failure_lookup_over_budget() {
    invalid_failure("DECLINED", &"x".repeat(260), true).await;
}

#[tokio::test]
async fn dispatch_unconfirmed_keeps_the_claim_and_can_settle_after_restart() {
    for reported in [
        State::Unknown {
            reason: "awaiting receipt".into(),
            retryable: true,
        },
        State::Unknown {
            reason: "awaiting receipt".into(),
            retryable: false,
        },
        State::Pending,
        State::Cancelled,
    ] {
        let root = tempfile::tempdir().unwrap();
        let (service, pending, live) = dispatch_route(&journal(root.path())).await;
        let mut calls = 0;
        let result = service
            .dispatch_once(|record, _| {
                calls += 1;
                assert_eq!(record, pending);
                async move { Ok(reported) }
            })
            .await;
        assert_eq!(calls, 1);
        assert!(
            matches!(&result, Err(Error::OutcomeUnknown { operation_id, .. })
                if operation_id == &pending.operation_id),
            "unconfirmed dispatch must stay reconcilable: {result:?}"
        );
        drop(service);
        let store = journal(root.path());
        let restored = Service::restore(store.clone(), "handoff", live.clone())
            .await
            .unwrap();
        assert_eq!(
            store.load("handoff").await.unwrap().as_ref(),
            Some(&pending)
        );
        assert!(matches!(
            restored.dispatch_once(|_, _| async { panic!("redispatch") }).await,
            Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == pending.operation_id
        ));
        assert!(matches!(
            restored.reconcile_dispatch(|_, _, _| async { Ok(None) }).await,
            Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == pending.operation_id
        ));
        assert_eq!(
            store.load("handoff").await.unwrap().as_ref(),
            Some(&pending)
        );
        let settled = restored
            .reconcile_dispatch(|scope, record, _| {
                assert_eq!(scope, namespace("run-1"));
                assert_eq!(record, pending);
                async { Ok(Some(receipt(&pending))) }
            })
            .await
            .unwrap();
        assert_eq!(settled.version, 2);
        assert_eq!(settled.state, complete());
        drop(restored);
        drop(store);
        let store = journal(root.path());
        let reopened = Service::restore(store.clone(), "handoff", live)
            .await
            .unwrap();
        assert_eq!(
            reopened
                .reconcile_dispatch(|_, _, _| async { panic!("duplicate lookup") })
                .await
                .unwrap(),
            settled
        );
        recover(&store, &pending, false).await;
    }
}

#[tokio::test]
async fn dispatch_unconfirmed_does_not_change_explicit_terminals() {
    for final_state in [
        State::Failed {
            code: "DECLINED".into(),
            message: "declined".into(),
            retryable: true,
        },
        State::Unknown {
            reason: "explicit terminal".into(),
            retryable: false,
        },
    ] {
        let store = local();
        let (service, _, live) = dispatch_route(&store).await;
        let saved = if matches!(final_state, State::Unknown { .. }) {
            interrupt(&service).await;
            store
                .resolve("handoff", 1, final_state.clone())
                .await
                .unwrap()
        } else {
            service
                .dispatch_once(|_, _| async { Ok(final_state.clone()) })
                .await
                .unwrap()
        };
        assert_eq!(saved.version, 2);
        assert_eq!(saved.state, final_state);
        let restored = Service::restore(store, "handoff", live).await.unwrap();
        assert_eq!(
            restored
                .reconcile_dispatch(|_, _, _| async { panic!("terminal lookup") })
                .await
                .unwrap(),
            saved
        );
    }
}

#[tokio::test]
async fn reconcile_dispatch_requires_own_claim_and_explicit_grant() {
    let store = local();
    let (service, mut pending, authority) = dispatch_route(&store).await;
    let forbidden = |_, _, _| async { panic!("unowned lookup") };
    assert!(matches!(
        service.reconcile_dispatch(forbidden).await,
        Err(Error::Fenced(_))
    ));
    interrupt(&service).await;
    pending.continuation_id = "replacement".into();
    pending.generation += 1;
    let (caps, _) = dispatch_authority().await;
    let replacement = Service::provision(store.clone(), pending.clone(), authority, 1, caps)
        .await
        .unwrap();
    store.create(pending.clone()).await.unwrap();
    assert!(matches!(
        replacement.reconcile_dispatch(forbidden).await,
        Err(Error::Fenced(_))
    ));
    assert_eq!(store.load("replacement").await.unwrap(), Some(pending));

    let store = local();
    let mut policy = policy();
    policy.grants[0].operations.insert("dispatch".into());
    let authority = Arc::new(MemoryCapabilityAuthority::default());
    authority
        .publish(&scope(), 0, Some(policy.clone()))
        .await
        .unwrap();
    let caps = CapabilitySet::scoped(policy).unwrap();
    let pending = bound(&caps);
    let legacy = Service::provision(store.clone(), pending.clone(), authority, 1, caps)
        .await
        .unwrap();
    store.create(pending).await.unwrap();
    interrupt(&legacy).await;
    assert!(matches!(
        legacy.reconcile_dispatch(forbidden).await,
        Err(Error::Fenced(_))
    ));
}

#[tokio::test]
async fn reconcile_dispatch_rejects_wrong_scope_request_and_non_final_receipts() {
    let store = local();
    let (service, pending, _) = dispatch_route(&store).await;
    interrupt(&service).await;
    for change in 0..6 {
        let mut wrong = receipt(&pending);
        match change {
            0 => wrong.scope.tenant_id.push('b'),
            1 => wrong.scope.runtime_id.push('b'),
            2 => wrong.pending.operation_id.push('b'),
            3 => wrong.pending.generation += 1,
            4 => wrong.pending.payload_digest = Admission::digest("changed"),
            _ => wrong.pending.updated_at_unix_ms += 1,
        }
        assert!(matches!(
            service
                .reconcile_dispatch(|_, _, _| async { Ok(Some(wrong)) })
                .await,
            Err(Error::Fenced(_))
        ));
    }
    for outcome in [
        State::Pending,
        State::Cancelled,
        State::Unknown {
            reason: "missing".into(),
            retryable: true,
        },
    ] {
        let mut invalid = receipt(&pending);
        invalid.outcome = outcome;
        assert!(matches!(
            service
                .reconcile_dispatch(|_, _, _| async { Ok(Some(invalid)) })
                .await,
            Err(Error::OutcomeUnknown { .. })
        ));
    }
    assert_eq!(store.load("handoff").await.unwrap(), Some(pending));
}

#[tokio::test]
async fn reconcile_dispatch_does_not_overwrite_cancel_or_leak_after_revocation() {
    for revoke in [false, true] {
        let store = local();
        let (service, pending, authority) = dispatch_route(&store).await;
        interrupt(&service).await;
        let result = service
            .reconcile_dispatch(|_, _, _| async {
                if revoke {
                    authority.publish(&scope(), 1, None).await.unwrap();
                } else {
                    store.resolve("handoff", 1, State::Cancelled).await.unwrap();
                }
                Ok(Some(receipt(&pending)))
            })
            .await;
        assert!(matches!(result, Err(Error::OutcomeUnknown { .. })));
        let retry = service
            .reconcile_dispatch(|_, _, _| async { panic!("duplicate lookup") })
            .await;
        if revoke {
            assert!(matches!(retry, Err(Error::Fenced(_))));
            assert_eq!(store.load("handoff").await.unwrap(), Some(pending));
        } else {
            assert_eq!(retry.unwrap().state, State::Cancelled);
        }
    }
}

#[tokio::test]
async fn reconcile_dispatch_two_readers_only_commit_once() {
    let store = local();
    let (service, pending, authority) = dispatch_route(&store).await;
    interrupt(&service).await;
    let other = Service::restore(store.clone(), "handoff", authority)
        .await
        .unwrap();
    let barrier = tokio::sync::Barrier::new(2);
    let lookup = |_, _, _| async {
        barrier.wait().await;
        Ok(Some(receipt(&pending)))
    };
    let (a, b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            service.reconcile_dispatch(lookup),
            other.reconcile_dispatch(lookup)
        )
    })
    .await
    .unwrap();
    assert_ne!(a.is_ok(), b.is_ok());
    let winner = a.or(b).unwrap();
    assert_eq!(winner.version, 2);
    assert_eq!(winner.state, complete());
    assert_eq!(store.load("handoff").await.unwrap(), Some(winner));
}

#[tokio::test]
async fn reconcile_dispatch_lost_ack_reloads_the_winner_without_a_lookup() {
    let root = tempfile::tempdir().unwrap();
    let (mut server, endpoint) = spawn(&root).await;
    let store = client(TcpDurableServiceTransport::new(&endpoint));
    let (service, pending, live) = dispatch_route(&store).await;
    interrupt(&service).await;
    let uncertain = client(DropTerminalAck(TcpDurableServiceTransport::new(endpoint)));
    let service = Service::restore(uncertain, "handoff", live.clone())
        .await
        .unwrap();
    assert!(matches!(
        service.reconcile_dispatch(|_,_,_| async { Ok(Some(receipt(&pending))) }).await,
        Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == pending.operation_id
    ));
    server.kill().await.unwrap();
    let (mut server, endpoint) = spawn(&root).await;
    let store = client(TcpDurableServiceTransport::new(endpoint));
    let service = Service::restore(store.clone(), "handoff", live)
        .await
        .unwrap();
    let record = service
        .reconcile_dispatch(|_, _, _| async { panic!("duplicate lookup") })
        .await
        .unwrap();
    assert_eq!(record.state, complete());
    recover(&store, &pending, false).await;
    server.kill().await.unwrap();
}

#[tokio::test]
async fn reconcile_dispatch_authority_lost_after_commit_hides_the_result() {
    struct RevokeAfterWrite(Store, Arc<MemoryCapabilityAuthority>);
    #[async_trait::async_trait]
    impl CapabilityAuthority for RevokeAfterWrite {
        async fn current(
            &self,
            requested: &PolicyScope,
        ) -> Result<Option<PolicySnapshot>, AuthorityError> {
            if self.0.load("handoff").await.unwrap().unwrap().version == 2 {
                return Err(AuthorityError::Unavailable);
            }
            self.1.current(requested).await
        }
    }
    let store = local();
    let (service, pending, authority) = dispatch_route(&store).await;
    interrupt(&service).await;
    let guarded = Service::restore(
        store.clone(),
        "handoff",
        Arc::new(RevokeAfterWrite(store.clone(), authority)),
    )
    .await
    .unwrap();
    let mut failed = receipt(&pending);
    failed.outcome = State::Failed {
        code: "DECLINED".into(),
        message: "declined".into(),
        retryable: false,
    };
    let outcome = failed.outcome.clone();
    assert!(
        matches!(guarded.reconcile_dispatch(|_,_,_| async { Ok(Some(failed)) }).await,
        Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == pending.operation_id)
    );
    assert_eq!(store.load("handoff").await.unwrap().unwrap().state, outcome);
    assert!(matches!(
        guarded
            .reconcile_dispatch(|_, _, _| async { panic!("unauthorized lookup") })
            .await,
        Err(Error::Fenced(_))
    ));
}

#[tokio::test]
async fn reconcile_dispatch_lookup_timeout_keeps_original_claim_and_wait() {
    let store = local();
    let (caps, live) = dispatch_authority().await;
    let mut pending = bound(&caps);
    pending.deadline_unix_ms = Some(deadline() - 59_000);
    let service = Service::provision(store.clone(), pending.clone(), live, 1, caps)
        .await
        .unwrap();
    store.create(pending.clone()).await.unwrap();
    interrupt(&service).await;
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        service.reconcile_dispatch(|_, _, remaining| async move {
            assert!(remaining <= Duration::from_secs(1));
            std::future::pending().await
        }),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::OutcomeUnknown { .. })));
    assert_eq!(store.load("handoff").await.unwrap(), Some(pending));
    assert!(service
        .dispatch_once(|_, _| async { panic!("expired dispatch") })
        .await
        .is_err());
}
