use super::*;
use parrot_orchestration_core::{CapabilityGrant, CapabilityPolicy};
use parrot_orchestration_runtime::{
    AuthorityError, CapabilityAuthority, MemoryAtomicDurableStore, MemoryCapabilityAuthority,
    PolicyScope, PolicySnapshot,
};
use parrot_orchestration_scheme_adapter::SchemeContinuationService as Service;
mod mtls;
mod read_expiry;
mod restart;

fn scope() -> PolicyScope {
    PolicyScope::new("scheme-consumer", "runtime-a", "tenant-a")
}
fn policy() -> CapabilityPolicy {
    CapabilityPolicy {
        policy_version: "p1".into(),
        delegations_used: 0,
        denies: vec![],
        grants: vec![CapabilityGrant {
            name: "scheme.continuation".into(),
            tenant_id: "tenant-a".into(),
            resource: Some("add-third".into()),
            operations: ["read", "create", "resolve", "cancel"]
                .map(str::to_owned)
                .into(),
            expires_unix_ms: None,
            delegation_depth: 1,
        }],
    }
}
fn bound(caps: &CapabilitySet) -> Record {
    let mut r = request(deadline());
    r.admission = Some(
        Admission::new(
            1,
            "scheme-flow",
            "v1",
            SOURCE,
            caps,
            BudgetSnapshot::new(2, 90_000),
            PortableDatum,
        )
        .unwrap(),
    );
    r
}
fn local() -> Store {
    Store::new(
        Arc::new(MemoryAtomicDurableStore::default()),
        namespace("run-1"),
    )
    .unwrap()
}
async fn connect(
    store: &Store,
    caps: CapabilitySet,
    source: Arc<dyn CapabilityAuthority>,
) -> (Record, Store, tokio::task::JoinHandle<()>) {
    let expected = bound(&caps);
    let service = Service::new(store.clone(), expected.clone())
        .unwrap()
        .with_live_authority(source, 1, caps)
        .unwrap();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(TcpDurableServiceTransport::new(
        socket.local_addr().unwrap().to_string(),
    ));
    let task = tokio::spawn(async move { serve_tcp(socket, Arc::new(service)).await.unwrap() });
    (expected, client, task)
}
fn complete() -> State {
    State::Completed {
        output: encode_portable_datum(&parrot_scheme::parse_portable_sexpr("2/3").unwrap())
            .unwrap(),
    }
}

#[tokio::test]
async fn revoked_and_reissued_policy_cannot_complete_a_vm_wait() {
    let source = Arc::new(MemoryCapabilityAuthority::default());
    let store = local();
    let caps = CapabilitySet::scoped(policy()).unwrap();
    let (r, remote, task) = connect(&store, caps, source.clone()).await;
    assert!(matches!(
        remote.create(r.clone()).await,
        Err(Error::Fenced(_))
    ));
    source.publish(&scope(), 0, Some(policy())).await.unwrap();
    remote.create(r.clone()).await.unwrap();
    let a = remote.resolve("handoff", 1, complete());
    let b = remote.resolve("handoff", 1, State::Cancelled);
    let (a, b) = tokio::join!(a, b);
    assert!(
        matches!(
            (&a, &b),
            (Ok(_), Err(Error::Conflict { .. })) | (Err(Error::Conflict { .. }), Ok(_))
        ),
        "{a:?} {b:?}"
    );
    let winner = a.or(b).unwrap();
    let vm = suspended_vm();
    let token = vm.pending_operation().unwrap();
    source.publish(&scope(), 1, None).await.unwrap();
    assert!(matches!(
        replay_stored_continuation(&remote, &r, &token).await,
        Err(Error::Fenced(_))
    ));
    let mut replacement = policy();
    replacement.policy_version = "p2".into();
    source
        .publish(&scope(), 2, Some(replacement))
        .await
        .unwrap();
    assert!(matches!(
        replay_stored_continuation(&remote, &r, &token).await,
        Err(Error::Fenced(_))
    ));
    assert!(matches!(
        token.state(),
        parrot_scheme_rust::PendingState::Pending
    ));
    assert_eq!(store.load("handoff").await.unwrap(), Some(winner));
    task.abort();
}

#[tokio::test]
async fn resource_expiry_and_deny_rules_survive_service_admission() {
    for mode in [
        "wrong-procedure",
        "expired",
        "denied",
        "delegation",
        "no-cancel",
    ] {
        let mut p = policy();
        match mode {
            "wrong-procedure" => p.grants[0].resource = Some("other".into()),
            "expired" => p.grants[0].expires_unix_ms = Some(1),
            "delegation" => p.grants[0].delegation_depth = 0,
            "denied" => p.denies.push(p.grants[0].clone()),
            _ => {
                p.grants[0].operations.remove("cancel");
            }
        }
        let source = Arc::new(MemoryCapabilityAuthority::default());
        source.publish(&scope(), 0, Some(p.clone())).await.unwrap();
        let mut caps = CapabilitySet::scoped(p).unwrap();
        if mode == "delegation" {
            caps.policy.as_mut().unwrap().delegations_used = 1;
        }
        let journal = local();
        let (r, remote, task) = connect(&journal, caps, source).await;
        let result = remote.create(r.clone()).await;
        if mode == "no-cancel" {
            result.unwrap();
            assert!(matches!(
                remote.resolve("handoff", 1, State::Cancelled).await,
                Err(Error::Fenced(_))
            ));
            assert_eq!(remote.load("handoff").await.unwrap(), Some(r.clone()));
            remote.resolve("handoff", 1, complete()).await.unwrap();
            recover(&remote, &r, false).await;
        } else {
            assert!(
                matches!(result, Err(Error::Fenced(_))),
                "{mode}: {result:?}"
            );
            assert!(journal.load("handoff").await.unwrap().is_none());
        }
        task.abort();
    }
}

struct DuringIo {
    journal: Store,
    deny_after: u64,
}

#[async_trait::async_trait]
impl CapabilityAuthority for DuringIo {
    async fn current(
        &self,
        requested: &PolicyScope,
    ) -> Result<Option<PolicySnapshot>, AuthorityError> {
        assert_eq!(requested, &scope());
        let current = self.journal.load("handoff").await.unwrap();
        if current.is_some_and(|r| r.version >= self.deny_after) {
            return Err(AuthorityError::Unavailable);
        }
        Ok(Some(PolicySnapshot {
            revision: 1,
            policy: Some(policy()),
        }))
    }
}

#[tokio::test]
async fn authority_lost_after_terminal_cas_is_unknown_and_never_replays() {
    let journal = local();
    let source = Arc::new(DuringIo {
        journal: journal.clone(),
        deny_after: 2,
    });
    let (r, remote, task) =
        connect(&journal, CapabilitySet::scoped(policy()).unwrap(), source).await;
    remote.create(r.clone()).await.unwrap();
    let outcome = commit_continuation(&remote, &r, complete()).await;
    assert!(
        matches!(outcome,Err(Error::Unknown{ref request_id,..}) if !request_id.is_empty()),
        "{outcome:?}"
    );
    let winner = journal.load("handoff").await.unwrap().unwrap();
    assert_eq!(winner.state, complete());
    let vm = suspended_vm();
    let token = vm.pending_operation().unwrap();
    assert!(matches!(
        replay_stored_continuation(&remote, &r, &token).await,
        Err(Error::Fenced(_))
    ));
    assert!(matches!(
        token.state(),
        parrot_scheme_rust::PendingState::Pending
    ));
    assert_eq!(journal.load("handoff").await.unwrap(), Some(winner));
    task.abort();
}

#[tokio::test]
async fn rejects_read_after_policy_changed_while_loading() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Switch(AtomicBool);
    #[async_trait::async_trait]
    impl CapabilityAuthority for Switch {
        async fn current(&self, _: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
            let revision = if self.0.swap(true, Ordering::SeqCst) {
                2
            } else {
                1
            };
            Ok(Some(PolicySnapshot {
                revision,
                policy: Some(policy()),
            }))
        }
    }
    let journal = local();
    let caps = CapabilitySet::scoped(policy()).unwrap();
    let source = Arc::new(Switch(AtomicBool::new(false)));
    let (r, remote, task) = connect(&journal, caps.clone(), source.clone()).await;
    journal.create(r.clone()).await.unwrap();
    journal.resolve("handoff", 1, complete()).await.unwrap();
    assert!(Service::new(journal.clone(), r.clone())
        .unwrap()
        .with_live_authority(source.clone(), 1, caps.delegated().unwrap())
        .is_err());
    let vm = suspended_vm();
    let token = vm.pending_operation().unwrap();
    assert!(matches!(
        replay_stored_continuation(&remote, &r, &token).await,
        Err(Error::Fenced(_))
    ));
    assert!(matches!(
        token.state(),
        parrot_scheme_rust::PendingState::Pending
    ));
    task.abort();
}
