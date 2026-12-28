use super::*;
use parrot_orchestration_durable::postgres::{
    ExternalReceiptKeys, OperationFact as Fact, OperationReceiptKey as Key,
    OperationStatement as Statement, PostgresOperationReceipts as Ledger,
    SignedOperationFact as Signed,
};
use parrot_orchestration_runtime::{ResolutionProof, ResourceCost};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::time::{SystemTime, UNIX_EPOCH};

fn signer(seed: u8) -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap()
}
fn ledger(db: &PostgresAtomicDurableStore, seed: u8) -> Ledger {
    let public = |s| signer(s).public_key().as_ref().try_into().unwrap();
    Ledger::new(
        db.clone(),
        ExternalReceiptKeys {
            result: public(seed),
            charge: public(2),
        },
    )
    .unwrap()
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
fn sign(statement: Statement, seed: u8) -> Signed {
    let signature = signer(seed)
        .sign(&statement.signing_bytes().unwrap())
        .as_ref()
        .to_vec();
    Signed {
        statement,
        signature,
    }
}
fn signed(key: &Key, fact: Fact) -> Signed {
    let seed = if matches!(fact, Fact::Charge(_)) {
        2
    } else {
        1
    };
    sign(
        Statement {
            key: key.clone(),
            transaction: "txn-1".into(),
            fact,
            issued_unix_ms: now() - 1000,
            expires_unix_ms: now() + 60_000,
        },
        seed,
    )
}
fn cost(n: u64) -> ResourceCost {
    ResourceCost {
        cost_micros: n,
        external_calls: 1,
        bytes: 0,
    }
}
struct Payment {
    ledger: Ledger,
    calls: AtomicUsize,
}

pub(super) fn queued_ledger(pool: sqlx::PgPool, ctx: &NodeContext) -> Ledger {
    ledger(
        &PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(
                &ctx.application_id,
                &ctx.runtime_id,
                &ctx.tenant_id,
                &ctx.run_id,
            ),
        ),
        1,
    )
}

pub(super) async fn submit_after_crash(db: &PostgresAtomicDurableStore) {
    let cp = db.load("run-1").await.unwrap().unwrap();
    let receipts = ledger(db, 1);
    for n in &cp.active_nodes {
        let op = format!("payment-{}", n.node.id);
        let key = Key::new(&n.node, &n.context, &op).unwrap();
        let receipt = signed(&key, Fact::Completed(OrchestrationValue::text("paid")));
        if n.node.id == "step-b" {
            assert!(matches!(
                receipts.record(&receipt).await,
                Err(DurableError::Fenced)
            ));
            continue;
        }
        receipts.record(&receipt).await.unwrap();
        assert!(receipts
            .recover_attempt(&n.node, &n.context, &op)
            .await
            .unwrap()
            .is_none());
        let amount = ResourceCost {
            cost_micros: 1,
            ..Default::default()
        };
        receipts
            .record(&signed(&key, Fact::Charge(amount)))
            .await
            .unwrap();
    }
}
#[async_trait::async_trait]
impl NodeExecutor for Payment {
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        cost(40)
    }
    fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some("pay".into())
    }
    async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(NodeOutcome::Unknown {
            operation_id: "pay".into(),
            reason: "lost reply".into(),
        })
    }
    async fn resolution_proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        op: &str,
    ) -> Result<ResolutionProof, RuntimeError> {
        self.ledger
            .proof(node, ctx, op)
            .await
            .map_err(|_| RuntimeError::Unknown {
                node: node.id.clone(),
                operation_id: op.into(),
                reason: "receipt unavailable".into(),
            })
    }
}
async fn pending(db: &PostgresAtomicDurableStore) -> (Arc<Payment>, Key) {
    authorize(db, "tenant-a").await;
    let pay = Arc::new(Payment {
        ledger: ledger(db, 1),
        calls: AtomicUsize::new(0),
    });
    let initial = supervisor(db, "tenant-a", "first", pay.clone()).await;
    let status = start(initial, "tenant-a", "run-1", 1).await;
    assert!(
        matches!(
            status,
            RecoveryStatus::Runtime(RuntimeError::Unknown { .. })
        ),
        "{status:?}"
    );
    let cp = db.load("run-1").await.unwrap().unwrap();
    let a = &cp.active_nodes[0];
    (pay, Key::new(&a.node, &a.context, "pay").unwrap())
}

#[tokio::test]
async fn charge_first_and_competing_recovery_settle_once() {
    let Some(db) = store().await else { return };
    let (pay, k) = pending(&db).await;
    let charge = signed(&k, Fact::Charge(cost(7)));
    let result = signed(&k, Fact::Completed(OrchestrationValue::text("paid")));
    pay.ledger.record(&charge).await.unwrap();
    let mut one = (*supervisor(&db, "tenant-a", "one", pay.clone()).await).clone();
    let mut two = (*supervisor(&db, "tenant-a", "two", pay.clone()).await)
        .clone()
        .with_recovery_window(1)
        .unwrap();
    let stop = CancellationHandle::new();
    assert!(one.recover_page(&stop).await.unwrap().is_empty());
    let saved = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(
        saved
            .admission
            .as_ref()
            .unwrap()
            .budget
            .consumed_cost_micros,
        40
    );
    let manual = one
        .resolve(
            "run-1",
            saved.checkpoint_version,
            "pay".into(),
            OrchestrationValue::text("paid"),
            &stop,
        )
        .await;
    assert!(!matches!(manual, RecoveryStatus::Completed(_)));
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), saved);
    let (a, b) = tokio::join!(pay.ledger.record(&result), pay.ledger.record(&result));
    a.unwrap();
    b.unwrap();
    let (a, b) = tokio::join!(one.recover_page(&stop), two.recover_page(&stop));
    let winners=a.unwrap().into_iter().chain(b.unwrap()).filter(|r|matches!(&r.status,RecoveryStatus::Completed(v) if v.output==OrchestrationValue::text("paid"))).count();
    assert_eq!(winners, 1);
    pay.ledger.record(&charge).await.unwrap();
    let end = db.load("run-1").await.unwrap().unwrap();
    assert!(end.completed);
    assert_eq!(end.admission.unwrap().budget.consumed_cost_micros, 7);
    assert_eq!(pay.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn refuse_wrong_tenant_attempt_role_transaction_amount_and_revoked_signer() {
    let Some(db) = store().await else { return };
    let (pay, k) = pending(&db).await;
    let saved = db.load("run-1").await.unwrap().unwrap();
    let a = &saved.active_nodes[0];
    for mut key in [k.clone(), k.clone(), k.clone(), k.clone()]
        .into_iter()
        .enumerate()
    {
        match key.0 {
            0 => key.1.tenant = "tenant-b".into(),
            1 => key.1.attempt += 1,
            2 => key.1.operation = "wrong".into(),
            _ => key.1.intent[0] ^= 1,
        }
        assert!(pay
            .ledger
            .record(&signed(&key.1, Fact::Charge(cost(7))))
            .await
            .is_err());
    }
    let result = signed(&k, Fact::Completed(OrchestrationValue::text("paid")));
    let charge = signed(&k, Fact::Charge(cost(7)));
    assert!(pay
        .ledger
        .record(&sign(result.statement.clone(), 2))
        .await
        .is_err());
    assert!(pay
        .ledger
        .record(&signed(&k, Fact::Charge(cost(41))))
        .await
        .is_err());
    pay.ledger.record(&result).await.unwrap();
    let mut mismatch = charge.statement.clone();
    mismatch.transaction = "txn-2".into();
    assert!(pay.ledger.record(&sign(mismatch, 2)).await.is_err());
    assert_eq!(
        pay.ledger.proof(&a.node, &a.context, "pay").await.unwrap(),
        ResolutionProof::Pending
    );
    pay.ledger.record(&charge).await.unwrap();
    assert!(pay
        .ledger
        .record(&signed(&k, Fact::Charge(cost(8))))
        .await
        .is_err());
    assert!(ledger(&db, 3)
        .proof(&a.node, &a.context, "pay")
        .await
        .is_err());
    sqlx::query(
        "update orchestration_operation_receipts set result=charge where application_id=$1",
    )
    .bind(&k.application)
    .execute(db.pool())
    .await
    .unwrap();
    assert!(pay.ledger.proof(&a.node, &a.context, "pay").await.is_err());
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), saved);
}

#[tokio::test]
async fn expired_receipt_must_be_renewed_without_changing_business_fact() {
    let Some(db) = store().await else { return };
    let (pay, k) = pending(&db).await;
    let saved = db.load("run-1").await.unwrap().unwrap();
    let a = &saved.active_nodes[0];
    let mut s = signed(&k, Fact::Failed("declined".into())).statement;
    s.expires_unix_ms = now() - 5;
    assert!(pay.ledger.record(&sign(s.clone(), 1)).await.is_err());
    s.expires_unix_ms = now() + 250;
    pay.ledger.record(&sign(s.clone(), 1)).await.unwrap();
    pay.ledger
        .record(&signed(&k, Fact::Charge(cost(1))))
        .await
        .unwrap();
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        pay.ledger.proof(&a.node, &a.context, "pay").await.unwrap(),
        ResolutionProof::Pending
    );
    assert!(pay
        .ledger
        .record(&signed(&k, Fact::Cancelled))
        .await
        .is_err());
    s.expires_unix_ms = now() + 60_000;
    pay.ledger.record(&sign(s, 1)).await.unwrap();
    assert!(
        matches!(pay.ledger.proof(&a.node,&a.context,"pay").await.unwrap(),ResolutionProof::Stopped{metering:Some((c,0)),..} if c==cost(1))
    );
}
