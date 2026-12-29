use super::*;
use parrot_orchestration_runtime::EventPolicyDomain;
use std::sync::atomic::{AtomicUsize, Ordering};

// Return the snapshot that was current when the request started, while
// a separate connection commits revocation before the reply arrives.
struct Snapshot {
    inner: Arc<PostgresCapabilityAuthority>,
    admin: PostgresCapabilityAuthority,
    remaining: AtomicUsize,
}

#[async_trait::async_trait]
impl CapabilityAuthority for Snapshot {
    fn event_policy_domain(&self) -> Option<EventPolicyDomain<'_>> {
        self.inner.event_policy_domain()
    }

    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>, AuthorityError> {
        let read = self.inner.current(scope).await?;
        if self
            .remaining
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            == Ok(1)
        {
            self.admin.publish(scope, 1, None).await.unwrap();
        }
        Ok(read)
    }
}

async fn revoke_before_callback(reconcile: bool) {
    let f = Fixture::new().await;
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let source = Arc::new(Snapshot {
        inner: f.authority(),
        admin: PostgresCapabilityAuthority::new(PgPool::connect(&url).await.unwrap()),
        remaining: AtomicUsize::new(0),
    });
    let service = Service::provision(
        f.store.clone(),
        f.expected.clone(),
        source.clone(),
        1,
        f.caps.clone(),
    )
    .await
    .unwrap();
    f.store.create(f.expected.clone()).await.unwrap();
    let calls = AtomicUsize::new(0);
    let result = if reconcile {
        assert!(matches!(
            service
                .dispatch_once(|_, _| async { Err(Error::Store("lost acknowledgement".into())) })
                .await,
            Err(Error::OutcomeUnknown { .. })
        ));
        // Route, reconcile grants, then the post-read snapshot.
        source.remaining.store(3, Ordering::SeqCst);
        service
            .reconcile_dispatch(|_, _, _| async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
    } else {
        // Route plus two read/grant pairs, before and after the claim.
        source.remaining.store(5, Ordering::SeqCst);
        service
            .dispatch_once(|_, _| async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(complete())
            })
            .await
    };
    assert_eq!(source.remaining.load(Ordering::SeqCst), 0);
    assert!(f
        .admin
        .current(&f.scope)
        .await
        .unwrap()
        .unwrap()
        .policy
        .is_none());
    f.assert_pending(3).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "callback after committed revocation, reconcile={reconcile}"
    );
    if reconcile {
        assert!(matches!(result, Err(Error::Fenced(_))), "{result:?}");
    } else {
        assert!(
            matches!(result, Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == f.expected.operation_id)
        );
    }
}

#[tokio::test]
async fn dispatch_checks_current_policy_at_callback() {
    revoke_before_callback(false).await;
}

#[tokio::test]
async fn reconciliation_checks_current_policy_at_callback() {
    revoke_before_callback(true).await;
}

#[tokio::test]
async fn callback_snapshot_must_match_content_length_and_live_grant() {
    use parrot_orchestration_core::{EventKind, OrchestrationEvent, OrchestrationValue};
    use parrot_orchestration_runtime::{AtomicEventStore, EventWritePolicy};
    let f = Fixture::new().await;
    let db = PostgresAtomicDurableStore::new(f.pool.clone(), f.ns.clone());
    let policy = EventWritePolicy {
        scope: &f.scope,
        revision: 1,
        capabilities: &f.caps,
        capability: "scheme.continuation",
        resource: "add-third",
        operations: &["read", "resolve", "dispatch"],
        deadline_unix_ms: None,
    };
    let pending = OrchestrationEvent {
        event_id: "first".into(),
        run_id: "journal".into(),
        step_id: None,
        node_id: None,
        kind: EventKind::NodeSuspended,
        payload: None,
    };
    db.append(pending.clone()).await.unwrap();
    let history = std::slice::from_ref(&pending);
    db.verify_history_authorized("journal", history, &policy)
        .await
        .unwrap();
    let mut changed = pending.clone();
    changed.payload = Some(OrchestrationValue::text("different"));
    assert!(matches!(
        db.verify_history_authorized("journal", &[changed], &policy)
            .await,
        Err(DurableError::Conflict)
    ));
    let expired = EventWritePolicy {
        deadline_unix_ms: Some(1),
        ..policy
    };
    assert!(matches!(
        db.verify_history_authorized("journal", history, &expired)
            .await,
        Err(DurableError::Fenced)
    ));

    // Hold the same stream lock used by the writer, then append a terminal
    // event before letting the blocked verifier take its snapshot.
    let mut tx = f.pool.begin().await.unwrap();
    let stream_key = format!(
        "{}:{}:{}:journal",
        f.ns.application_id, f.ns.runtime_id, f.ns.tenant_id
    );
    sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(stream_key)
        .execute(&mut *tx)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("select pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let finish = async {
        f.wait_for_writer(pid).await;
        let next = OrchestrationEvent {
            event_id: "terminal".into(),
            kind: EventKind::ExternalEventAccepted,
            ..pending.clone()
        };
        sqlx::query(
            "insert into orchestration_events
            (application_id,runtime_id,tenant_id,run_id,sequence,event_id,event)
            values ($1,$2,$3,'journal',1,'terminal',$4)",
        )
        .bind(&f.ns.application_id)
        .bind(&f.ns.runtime_id)
        .bind(&f.ns.tenant_id)
        .bind(sqlx::types::Json(&next))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(
        db.verify_history_authorized("journal", history, &policy),
        finish
    );
    assert!(matches!(result, Err(DurableError::Conflict)), "{result:?}");
    let latest = db.read("journal").await.unwrap();
    assert_eq!(latest.len(), 2);
    db.verify_history_authorized("journal", &latest, &policy)
        .await
        .unwrap();
    f.revoke().await;
    assert!(matches!(
        db.verify_history_authorized("journal", &latest, &policy)
            .await,
        Err(DurableError::Fenced)
    ));
}
