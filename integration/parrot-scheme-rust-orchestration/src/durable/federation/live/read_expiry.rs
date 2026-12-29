use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct ExpiringRead {
    policy: CapabilityPolicy,
    calls: AtomicUsize,
    wait_at: usize,
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[async_trait::async_trait]
impl CapabilityAuthority for ExpiringRead {
    async fn current(
        &self,
        requested: &PolicyScope,
    ) -> Result<Option<PolicySnapshot>, AuthorityError> {
        assert_eq!(requested, &scope());
        if self.calls.fetch_add(1, Ordering::SeqCst) + 1 == self.wait_at {
            let expires = self.policy.grants[1].expires_unix_ms.unwrap();
            assert!(
                now() < expires,
                "test did not reach the authorization barrier in time"
            );
            while now() < expires {
                tokio::time::sleep(Duration::from_millis(expires.saturating_sub(now()) + 1)).await;
            }
        }
        Ok(Some(PolicySnapshot {
            revision: 1,
            policy: Some(self.policy.clone()),
        }))
    }
}

async fn exercise(operation: &str, after_commit: bool) {
    let mut policy = policy();
    let mut read = policy.grants[0].clone();
    policy.grants[0].operations.remove("read");
    read.operations = ["read".to_owned()].into();
    read.expires_unix_ms = Some(now() + 1000);
    policy.grants.push(read);
    let caps = CapabilitySet::scoped(policy.clone()).unwrap();
    // Terminal updates read the pending row first. Registration separately
    // checks create before inspecting legacy waits and before its route CAS.
    let pre_commit = match operation {
        "create" => 2,
        "route" => 3,
        _ => 4,
    };
    let authority = Arc::new(ExpiringRead {
        policy,
        calls: AtomicUsize::new(0),
        wait_at: pre_commit + usize::from(after_commit),
    });
    let journal = local();
    let result = if operation == "route" {
        let request = bound(&caps);
        let result = Service::provision(journal.clone(), request, authority.clone(), 1, caps)
            .await
            .map(|_| ());
        let restored = Service::restore(journal.clone(), "handoff", authority.clone()).await;
        if after_commit {
            assert!(matches!(restored, Err(Error::Fenced(_))));
        } else {
            assert!(matches!(restored, Err(Error::NotFound(_))));
        }
        result
    } else {
        let (request, remote, task) = connect(&journal, caps, authority.clone()).await;
        let result = if operation == "create" {
            remote.create(request.clone()).await
        } else {
            journal.create(request.clone()).await.unwrap();
            let state = if operation == "cancel" {
                State::Cancelled
            } else {
                complete()
            };
            remote.resolve("handoff", 1, state).await.map(|_| ())
        };
        let saved = journal.load("handoff").await.unwrap();
        let expected = match (operation, after_commit) {
            ("create", false) => None,
            ("create", true) | (_, false) => Some(request),
            (_, true) => Some(Record {
                version: 2,
                updated_at_unix_ms: {
                    let updated = saved.as_ref().unwrap().updated_at_unix_ms;
                    assert!((request.updated_at_unix_ms..=now()).contains(&updated));
                    updated
                },
                state: if operation == "cancel" {
                    State::Cancelled
                } else {
                    complete()
                },
                ..request
            }),
        };
        assert_eq!(saved, expected, "{operation}, after_commit={after_commit}");
        assert!(matches!(
            remote.load("handoff").await,
            Err(Error::Fenced(_))
        ));
        task.abort();
        result
    };
    if after_commit {
        assert!(
            matches!(&result, Err(Error::Unknown{request_id,..}) if !request_id.is_empty()),
            "{operation}: {result:?}"
        );
    } else {
        assert!(
            matches!(&result, Err(Error::Fenced(_))),
            "{operation}: {result:?}"
        );
    }
}

#[tokio::test]
async fn create_read_expires_before_commit() {
    exercise("create", false).await;
}

#[tokio::test]
async fn create_read_expires_after_commit() {
    exercise("create", true).await;
}

#[tokio::test]
async fn resolve_read_expires_before_commit() {
    exercise("resolve", false).await;
}

#[tokio::test]
async fn resolve_read_expires_after_commit() {
    exercise("resolve", true).await;
}

#[tokio::test]
async fn cancel_read_expires_before_commit() {
    exercise("cancel", false).await;
}

#[tokio::test]
async fn cancel_read_expires_after_commit() {
    exercise("cancel", true).await;
}

#[tokio::test]
async fn route_read_expires_before_commit() {
    exercise("route", false).await;
}

#[tokio::test]
async fn route_read_expires_after_commit() {
    exercise("route", true).await;
}
