use super::*;
use parrot_orchestration_durable::postgres::{
    ExternalReceiptKeys as Keys, ExternalReceiptLookup, ExternalReceiptQuery as Query,
    ExternalReceiptRole as Role, ExternalReceiptStatement as Statement,
    SignedExternalReceipt as Signed,
};
use ring::signature::{Ed25519KeyPair, KeyPair};
#[cfg(feature = "receipt-http")]
#[path = "signed/http.rs"]
mod http;
#[path = "signed/payment.rs"]
mod payment;
use std::{
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn pair(seed: u8) -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap()
}

fn public(seed: u8) -> [u8; 32] {
    pair(seed).public_key().as_ref().try_into().unwrap()
}

fn sign(statement: Statement, seed: u8) -> Signed {
    let signature = pair(seed)
        .sign(&statement.signing_bytes().unwrap())
        .as_ref()
        .to_vec();
    Signed {
        statement,
        signature,
    }
}

fn signed(q: &Query, seed: u8) -> Signed {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    sign(
        Statement {
            query: q.clone(),
            part: match q.role {
                Role::Result => result(),
                Role::Charge => charge(),
            },
            issued_unix_ms: now - 1000,
            expires_unix_ms: now + 60000,
        },
        seed,
    )
}

async fn prepare(base: &PostgresAtomicDurableStore) -> (Workflow, Key, Query, Query) {
    let writer = Workflow::new(base.clone()).unwrap();
    let record = writer
        .register_signed_external_subflow(
            "order",
            0,
            Keys {
                result: public(1),
                charge: public(2),
            },
        )
        .await
        .unwrap();
    let (writer, key) = start_registered(base, writer, record).await;
    let needed = writer.missing_external_receipts().await.unwrap();
    assert_eq!(needed.len(), 2);
    assert_eq!(needed[0].role, Role::Result);
    assert_eq!(needed[1].role, Role::Charge);
    (writer, key, needed[0].clone(), needed[1].clone())
}

async fn settled(base: &PostgresAtomicDurableStore) {
    let mut owner = supervisor(base, true);
    let stop = CancellationHandle::new();
    let reports = owner.recover_page(&stop).await.unwrap();
    assert!(
        matches!(&reports[..],[r] if matches!(&r.status,RecoveryStatus::Completed(result) if result.output==OrchestrationValue::text("confirmed")))
    );
    let cp = base.load("run-1").await.unwrap().unwrap();
    let budget = cp.admission.unwrap().budget;
    assert_eq!(
        (
            cp.steps,
            budget.consumed_bytes,
            budget.consumed_external_calls,
            budget.consumed_cost_micros
        ),
        (3, 23, 1, 40)
    );
    assert!(owner.recover_page(&stop).await.unwrap().is_empty());
}

#[tokio::test]
async fn signed_mode_rejects_unsigned_wrong_key_tamper_expiry_and_rebinding() {
    let Some(base) = store().await else { return };
    let (writer, key, r, c) = prepare(&base).await;
    assert!(writer.register_external_subflow("order", 0).await.is_err());
    assert!(writer
        .accept_external_subflow_part(&key, charge())
        .await
        .is_err());
    let valid = signed(&c, 2);
    let mut wrong = valid.clone();
    wrong.statement.part = Part::Charge {
        usage: Default::default(),
        steps: 1,
    };
    let mut rebound = valid.clone();
    rebound.statement.query.key.parent_step_id.push('x');
    let mut stale = valid.statement.clone();
    stale.expires_unix_ms = stale.issued_unix_ms + 1;
    let mut long = valid.statement.clone();
    long.expires_unix_ms = long.issued_unix_ms + 300001;
    let mut corrupt = valid.clone();
    corrupt.signature[0] ^= 1;
    let mut confused = valid.statement.clone();
    confused.query.role = Role::Result;
    for proof in [
        wrong,
        rebound,
        sign(stale, 2),
        sign(long, 2),
        corrupt,
        sign(confused, 1),
        signed(&r, 2),
        signed(&c, 1),
    ] {
        assert!(writer.accept_signed_external_receipt(proof).await.is_err());
    }
    assert_eq!(
        writer.missing_external_receipts().await.unwrap(),
        [r.clone(), c]
    );
    writer
        .accept_signed_external_receipt(valid.clone())
        .await
        .unwrap();
    writer
        .accept_signed_external_receipt(signed(&r, 1))
        .await
        .unwrap();
    settled(&base).await;
    assert_eq!(
        writer
            .accept_signed_external_receipt(valid)
            .await
            .unwrap()
            .status,
        SubflowStatus::Completed
    );
    assert!(writer
        .rotate_external_signer(&key.child_run_id, Role::Charge, 1, None)
        .await
        .is_err());
}

#[tokio::test]
async fn revoke_unsettled_proof_and_reauthorize_only_the_missing_role() {
    let Some(base) = store().await else { return };
    let (writer, key, r, c) = prepare(&base).await;
    let old = signed(&r, 1);
    writer
        .accept_signed_external_receipt(old.clone())
        .await
        .unwrap();
    let peer = reopen(key.namespace.clone()).await;
    let id = &key.child_run_id;
    assert_eq!(
        peer.rotate_external_signer(id, Role::Result, 1, None)
            .await
            .unwrap(),
        2
    );
    assert!(writer
        .accept_signed_external_receipt(old.clone())
        .await
        .is_err());
    assert!(writer
        .rotate_external_signer(id, Role::Result, 1, Some(public(3)))
        .await
        .is_err());
    assert_eq!(
        writer
            .accept_signed_external_receipt(signed(&c, 2))
            .await
            .unwrap()
            .status,
        SubflowStatus::Running
    );
    assert!(writer.missing_external_receipts().await.unwrap().is_empty());
    assert_eq!(
        peer.rotate_external_signer(id, Role::Result, 2, Some(public(3)))
            .await
            .unwrap(),
        3
    );
    let q = writer.missing_external_receipts().await.unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(q[0].generation, 3);
    assert!(writer.accept_signed_external_receipt(old).await.is_err());
    assert!(writer
        .accept_signed_external_receipt(signed(&q[0], 1))
        .await
        .is_err());
    peer.accept_signed_external_receipt(signed(&q[0], 3))
        .await
        .unwrap();
    settled(&base).await;
}

struct Source {
    calls: Mutex<Vec<Query>>,
    rotate: Option<Workflow>,
    stall: bool,
}

struct PartiallyAvailable {
    stalled: String,
    calls: Mutex<Vec<String>>,
    pending: tokio::sync::Semaphore,
    reject_first: bool,
}

#[async_trait::async_trait]
impl ExternalReceiptLookup for PartiallyAvailable {
    async fn lookup(&self, query: &Query) -> Result<Option<Signed>, DurableError> {
        assert_eq!(query.role, Role::Charge);
        self.calls
            .lock()
            .unwrap()
            .push(query.key.child_run_id.clone());
        if query.key.child_run_id == self.stalled {
            if self.reject_first {
                return Err(DurableError::Store("receipt service unavailable".into()));
            }
            let _guard = self.pending.try_acquire().unwrap();
            return std::future::pending().await;
        }
        if !self.reject_first {
            assert_eq!(
                self.pending.available_permits(),
                0,
                "first lookup must still be pending"
            );
        }
        Ok(Some(signed(query, 2)))
    }
}

#[tokio::test]
async fn committed_sibling_precedes_any_external_lookup() {
    sibling_progress(true, false).await
}

#[tokio::test]
async fn stalled_first_receipt_cannot_starve_later_child() {
    sibling_progress(false, false).await
}

#[tokio::test]
async fn rejected_first_receipt_cannot_starve_later_child() {
    sibling_progress(false, true).await
}

async fn sibling_progress(prepaid: bool, reject_first: bool) {
    let Some(base) = store().await else { return };
    let writer = Workflow::new(base.clone()).unwrap();
    let mut spec = review();
    spec.kind = SUBFLOW.into();
    spec.id = "left".into();
    let mut graph = flow(spec.clone());
    graph.output_schema.kind = SchemaKind::Any;
    spec.id = "right".into();
    graph.nodes.push(spec);
    for node in &graph.nodes {
        writer
            .register_signed_external_subflow(
                &node.id,
                0,
                Keys {
                    result: public(1),
                    charge: public(2),
                },
            )
            .await
            .unwrap();
    }
    let runtime = InlineRuntime::new(
        &base.namespace().application_id,
        "runtime",
        graph,
        NodeRegistry::default().with_executor(SUBFLOW, Arc::new(child_node(writer.clone()))),
    )
    .unwrap();
    let owner = || {
        PostgresRunSupervisor::new(
            base.pool().clone(),
            "tenant-a",
            runtime.clone(),
            SupervisorPolicy {
                owner: uuid::Uuid::new_v4().to_string(),
                lease_ms: 3000,
                poll_ms: 20,
                page_size: 5,
                parallel: true,
            },
        )
        .unwrap()
    };
    let stop = CancellationHandle::new();
    let started = owner()
        .start(
            "run-1",
            OrchestrationValue::text("order"),
            BudgetSnapshot {
                max_concurrency: 2,
                max_external_calls: 8,
                max_cost_micros: 400,
                max_bytes: 200,
                ..BudgetSnapshot::new(24, 60_000)
            },
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &stop,
        )
        .await;
    assert!(
        matches!(
            started,
            RecoveryStatus::Runtime(RuntimeError::Unknown { .. })
        ),
        "{started:?}"
    );
    let queries = writer.missing_external_receipts().await.unwrap();
    assert_eq!(queries.len(), 4);
    for q in queries.iter().filter(|q| q.role == Role::Result) {
        writer
            .accept_signed_external_receipt(signed(q, 1))
            .await
            .unwrap();
    }
    let bills = writer.missing_external_receipts().await.unwrap();
    assert_eq!(bills.len(), 2);
    if prepaid {
        writer
            .accept_signed_external_receipt(signed(&bills[1], 2))
            .await
            .unwrap();
    }
    let stalled = bills[0].key.child_run_id.clone();
    let service = Arc::new(PartiallyAvailable {
        stalled,
        calls: Default::default(),
        pending: tokio::sync::Semaphore::new(1),
        reject_first,
    });
    let mut supervisor = owner()
        .with_external_receipt_lookup(service.clone(), Duration::from_secs(3))
        .unwrap();
    let reports = supervisor.recover_page(&stop).await.unwrap();
    assert_eq!(
        service.pending.available_permits(),
        1,
        "outstanding query not released"
    );
    let cp = base.load("run-1").await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), 1, "{reports:?}");
    assert_eq!(
        cp.active_nodes[0].context.step_id,
        bills[0].key.parent_step_id
    );
    if prepaid {
        assert!(service.calls.lock().unwrap().is_empty());
    } else {
        assert!(service
            .calls
            .lock()
            .unwrap()
            .contains(&bills[1].key.child_run_id));
    }
    assert_eq!(
        writer.missing_external_receipts().await.unwrap(),
        [bills[0].clone()]
    );
    writer
        .accept_signed_external_receipt(signed(&bills[0], 2))
        .await
        .unwrap();
    let reports = owner().recover_page(&stop).await.unwrap();
    assert!(
        matches!(&reports[..],[r] if matches!(r.status,RecoveryStatus::Completed(_))),
        "{reports:?}"
    );
    let cp = base.load("run-1").await.unwrap().unwrap();
    let budget = cp.admission.unwrap().budget;
    assert_eq!(
        (
            cp.steps,
            budget.consumed_external_calls,
            budget.consumed_bytes,
            budget.consumed_cost_micros
        ),
        (6, 2, 46, 80)
    );
}
#[async_trait::async_trait]
impl ExternalReceiptLookup for Source {
    async fn lookup(&self, query: &Query) -> Result<Option<Signed>, DurableError> {
        self.calls.lock().unwrap().push(query.clone());
        if self.stall {
            return std::future::pending().await;
        }
        if let Some(writer) = &self.rotate {
            writer
                .rotate_external_signer(&query.key.child_run_id, query.role, 1, Some(public(3)))
                .await?;
        }
        Ok(Some(signed(
            query,
            match query.role {
                Role::Charge => 2,
                Role::Result => 1,
            },
        )))
    }
}

#[tokio::test]
async fn lookup_rechecks_signer_after_io_without_holding_parent_lock() {
    let Some(base) = store().await else { return };
    let (writer, key, _, c) = prepare(&base).await;
    writer
        .accept_signed_external_receipt(signed(&c, 2))
        .await
        .unwrap();
    let source = Source {
        calls: Default::default(),
        rotate: Some(reopen(key.namespace.clone()).await),
        stall: false,
    };
    let err = writer
        .reconcile_external_receipts(&source, Duration::from_secs(3), &CancellationHandle::new())
        .await
        .unwrap_err();
    assert!(matches!(err,DurableError::Store(message) if message.contains("generation")));
    let missing = writer.missing_external_receipts().await.unwrap();
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].generation, 2);
    assert_eq!(missing[0].role, Role::Result);
}

#[tokio::test]
async fn supervisors_query_once_under_lease_and_resume_the_parent() {
    let Some(base) = store().await else { return };
    let (writer, _, r, c) = prepare(&base).await;
    writer
        .accept_signed_external_receipt(signed(&r, 1))
        .await
        .unwrap();
    let provider = Arc::new(Source {
        calls: Default::default(),
        rotate: None,
        stall: false,
    });
    let stop = CancellationHandle::new();
    let owner = || {
        supervisor(&base, true)
            .with_external_receipt_lookup(provider.clone(), Duration::from_secs(2))
            .unwrap()
    };
    assert!(supervisor(&base, true)
        .recover_page(&stop)
        .await
        .unwrap()
        .is_empty());
    assert!(owner()
        .for_run("unrelated")
        .unwrap()
        .recover_page(&stop)
        .await
        .unwrap()
        .is_empty());
    let (mut a, mut b) = (owner(), owner());
    let (left, right) = tokio::join!(a.recover_page(&stop), b.recover_page(&stop));
    let all = left
        .unwrap()
        .into_iter()
        .chain(right.unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        all.iter()
            .filter(|r| matches!(r.status, RecoveryStatus::Completed(_)))
            .count(),
        1,
        "{all:?}"
    );
    assert_eq!(*provider.calls.lock().unwrap(), [c]);
    assert!(owner().recover_page(&stop).await.unwrap().is_empty());
    let cp = base.load("run-1").await.unwrap().unwrap();
    assert!(cp.completed);
    assert_eq!(cp.admission.unwrap().budget.consumed_cost_micros, 40);
}

#[tokio::test]
async fn expired_first_proof_must_be_refreshed_before_parent_wakes() {
    let Some(base) = store().await else { return };
    let (writer, _, r, c) = prepare(&base).await;
    let mut expiring = signed(&r, 1).statement;
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let expiry = now() + 1000;
    expiring.expires_unix_ms = expiry;
    writer
        .accept_signed_external_receipt(sign(expiring, 1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis((expiry + 10).saturating_sub(now()))).await;
    let pending = writer
        .accept_signed_external_receipt(signed(&c, 2))
        .await
        .unwrap();
    assert_eq!(pending.status, SubflowStatus::Running);
    assert_eq!(
        writer.missing_external_receipts().await.unwrap(),
        std::slice::from_ref(&r)
    );
    assert!(supervisor(&base, true)
        .recover_page(&CancellationHandle::new())
        .await
        .unwrap()
        .is_empty());
    let mut changed = signed(&r, 1).statement;
    changed.part = Part::Result(Outcome::Completed(OrchestrationValue::text("changed")));
    assert!(writer
        .accept_signed_external_receipt(sign(changed, 1))
        .await
        .is_err());
    writer
        .accept_signed_external_receipt(signed(&r, 1))
        .await
        .unwrap();
    settled(&base).await;
}

#[tokio::test]
async fn query_only_missing_after_timeout_stop_and_reopen() {
    let Some(base) = store().await else { return };
    let (writer, key, r, c) = prepare(&base).await;
    writer
        .accept_signed_external_receipt(signed(&r, 1))
        .await
        .unwrap();
    let mut source = Source {
        calls: Default::default(),
        rotate: None,
        stall: true,
    };
    let stop = CancellationHandle::new();
    stop.cancel();
    let limit = Duration::from_millis(100);
    assert!(writer
        .reconcile_external_receipts(&source, limit, &stop)
        .await
        .unwrap()
        .is_empty());
    assert!(source.calls.lock().unwrap().is_empty());
    let stop = CancellationHandle::new();
    assert!(writer
        .reconcile_external_receipts(&source, limit, &stop)
        .await
        .is_err());
    source.stall = false;
    let peer = reopen(key.namespace.clone()).await;
    let finished = peer
        .reconcile_external_receipts(&source, limit, &stop)
        .await
        .unwrap();
    assert_eq!(finished.len(), 1);
    assert!(peer
        .reconcile_external_receipts(&source, limit, &stop)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(*source.calls.lock().unwrap(), [c.clone(), c]);
    settled(&base).await;
}
