use super::*;
use parrot_orchestration_durable::postgres::{
    ExternalReceiptKeys, OperationFact as Fact, OperationReceiptKey as Key,
    OperationStatement as Statement, PostgresOperationReceipts as Ledger,
    SignedOperationFact as Signed,
};
use parrot_orchestration_runtime::{ResolutionProof, ResourceCost};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(feature = "receipt-http-core")]
#[path = "operation_lookup.rs"]
pub(super) mod lookup;

fn signer(seed: u8) -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap()
}
fn ledger(db: &PostgresAtomicDurableStore, seed: u8) -> Ledger {
    Ledger::new(db.clone(), keys(seed)).unwrap()
}
fn keys(seed: u8) -> ExternalReceiptKeys {
    let public = |s| signer(s).public_key().as_ref().try_into().unwrap();
    ExternalReceiptKeys {
        result: public(seed),
        charge: public(2),
    }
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
// Recreate pre-upgrade rows without using today's mutually exclusive writers.
async fn legacy_pair(db: &PostgresAtomicDurableStore) -> (RunCheckpoint, Signed) {
    node_queue::interrupt(db, 82).await;
    insert_legacy_pair(db).await
}

async fn insert_legacy_pair(db: &PostgresAtomicDurableStore) -> (RunCheckpoint, Signed) {
    let cp = db.load("run-1").await.unwrap().unwrap();
    let n = &cp.active_nodes[0];
    let key = Key::new(&n.node, &n.context, "payment-step").unwrap();
    let result = signed(&key, Fact::Completed(OrchestrationValue::text("external")));
    let charge = signed(
        &key,
        Fact::Charge(ResourceCost {
            cost_micros: 2,
            ..Default::default()
        }),
    );
    sqlx::query(
        "insert into orchestration_operation_receipts
        (application_id,runtime_id,tenant_id,run_id,step_id,attempt,operation_id,result,charge)
        values ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
    )
    .bind(&key.application)
    .bind(&key.runtime)
    .bind(&key.tenant)
    .bind(&key.run)
    .bind(&key.step)
    .bind(i64::from(key.attempt))
    .bind(&key.operation)
    .bind(serde_json::to_vec(&result).unwrap())
    .bind(serde_json::to_vec(&charge).unwrap())
    .execute(db.pool())
    .await
    .unwrap();
    (cp, result)
}

pub(super) async fn conflicts(db: &PostgresAtomicDurableStore) -> Vec<String> {
    sqlx::query_scalar(concat!(
        "select conflict from (",
        include_str!("../../sql/receipt_conflicts.sql"),
        ") conflicts where application_id=$1",
    ))
    .bind(&db.namespace().application_id)
    .fetch_all(db.pool())
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn legacy_conflict_between_recovery_and_commit_keeps_both_sources() {
    let Some(db) = store().await else { return };
    node_queue::interrupt(&db, 82).await;
    wait_for_expiry(&db).await;
    assert!(conflicts(&db).await.is_empty());
    let (pause, release) = start_queue::PauseCommit::new(true);
    let mut owner = node_queue::receipt_owner(&db, Some(pause.clone())).await;
    let task = tokio::spawn(async move { owner.recover_page(&CancellationHandle::new()).await });
    timeout(Duration::from_secs(4), pause.reached.notified())
        .await
        .unwrap();
    let (before, _) = insert_legacy_pair(&db).await;
    release.send(()).unwrap();
    let report = task.await.unwrap().unwrap().pop().unwrap();
    assert!(
        matches!(&report.status, RecoveryStatus::Runtime(RuntimeError::NodeFailed { node, message })
            if node == "durable-checkpoint" && message == &DurableError::Conflict.to_string()),
        "{:?}",
        report.status
    );
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), before);
    assert_eq!(conflicts(&db).await, ["dual_settlement"]);
}

#[tokio::test]
async fn legacy_conflict_cannot_authorize_external_proof_or_replay() {
    let Some(db) = store().await else { return };
    let (cp, result) = legacy_pair(&db).await;
    let receipts = ledger(&db, 1);
    let n = &cp.active_nodes[0];
    let proof = receipts.proof(&n.node, &n.context, "payment-step").await;
    assert!(matches!(proof, Err(DurableError::Conflict)), "{proof:?}");
    assert!(matches!(
        receipts.record(&result).await,
        Err(DurableError::Conflict)
    ));
}

#[tokio::test]
async fn legacy_conflict_stops_local_settlement() {
    legacy_recovery(false).await;
}

#[tokio::test]
async fn legacy_conflict_stops_redispatch_after_lost_claim() {
    legacy_recovery(true).await;
}

async fn legacy_recovery(lost_claim: bool) {
    let Some(db) = store().await else { return };
    let (before, result) = legacy_pair(&db).await;
    let key = &result.statement.key;
    if lost_claim {
        let rows = sqlx::query(
            "update orchestration_node_attempts set claimed_by=null,
            result=null,result_digest=null where application_id=$1 and step_id=$2",
        )
        .bind(&key.application)
        .bind(&key.step)
        .execute(db.pool())
        .await
        .unwrap();
        assert_eq!(rows.rows_affected(), 1);
    }
    wait_for_expiry(&db).await;
    assert_eq!(
        conflicts(&db).await,
        [if lost_claim {
            "missing_claim"
        } else {
            "dual_settlement"
        }]
    );
    for _ in 0..2 {
        let mut owner = node_queue::receipt_owner(&db, None).await;
        let report = owner
            .recover_page(&CancellationHandle::new())
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert!(
            matches!(&report.status, RecoveryStatus::Runtime(RuntimeError::Unknown { operation_id, .. })
            if operation_id == "payment-step"),
            "{:?}",
            report.status
        );
        assert_eq!(db.load("run-1").await.unwrap().unwrap(), before);
        let counts: (i64, i64, i64) = sqlx::query_as(
            "select
            (select count(*) from dispatch_test_effects where app=$1),
            (select count(*) from orchestration_node_attempts where application_id=$1),
            (select count(*) from orchestration_operation_receipts where application_id=$1)",
        )
        .bind(&key.application)
        .fetch_one(db.pool())
        .await
        .unwrap();
        assert_eq!(counts, (2, 2, 1));
    }
}

async fn wait_for_expiry(db: &PostgresAtomicDurableStore) {
    timeout(Duration::from_secs(4), async {
        while db.production_usage("tenant-a").await.unwrap().global_slots != 0 {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

struct Payment {
    ledger: Ledger,
    calls: AtomicUsize,
    pause: std::sync::atomic::AtomicBool,
    verified: Notify,
    resume: Notify,
}

pub(super) async fn queued_ledger(pool: sqlx::PgPool, ctx: &NodeContext) -> Ledger {
    let db = PostgresAtomicDurableStore::new(
        pool,
        DurableNamespace::new(
            &ctx.application_id,
            &ctx.runtime_id,
            &ctx.tenant_id,
            &ctx.run_id,
        ),
    );
    if Ledger::authority(&db).await.unwrap().0 > 0 {
        Ledger::managed(db).await.unwrap()
    } else {
        ledger(&db, 1)
    }
}

pub(super) async fn early_charge(pool: sqlx::PgPool, node: &NodeSpec, ctx: &NodeContext) {
    let key = Key::new(node, ctx, "payment-step").unwrap();
    let charge = signed(
        &key,
        Fact::Charge(ResourceCost {
            cost_micros: 2,
            ..Default::default()
        }),
    );
    let receipts = queued_ledger(pool, ctx).await;
    receipts.record(&charge).await.unwrap();
    receipts.record(&charge).await.unwrap();
}

pub(super) async fn complete_charge(db: &PostgresAtomicDurableStore) {
    let cp = db.load("run-1").await.unwrap().unwrap();
    let n = cp
        .active_nodes
        .iter()
        .find(|n| n.node.id == "step")
        .unwrap();
    let key = Key::new(&n.node, &n.context, "payment-step").unwrap();
    let result = signed(&key, Fact::Completed(OrchestrationValue::text("paid")));
    ledger(db, 1).record(&result).await.unwrap();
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
    async fn confirm_resolution(
        &self,
        _: &NodeSpec,
        _: &NodeContext,
        _: &str,
        _: &OrchestrationValue,
    ) -> Result<(), RuntimeError> {
        if self.pause.swap(false, Ordering::SeqCst) {
            self.verified.notify_one();
            self.resume.notified().await;
        }
        Ok(())
    }
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        cost(40)
    }
    fn interrupted_operation_id(&self, n: &NodeSpec, _: &NodeContext) -> Option<String> {
        Some(
            if n.id == "step-b" {
                "pay-second"
            } else {
                "pay"
            }
            .into(),
        )
    }
    async fn execute(&self, n: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(NodeOutcome::Unknown {
            operation_id: self.interrupted_operation_id(n, &ctx).unwrap(),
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
    let pay = payment(ledger(db, 1));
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
fn payment(ledger: Ledger) -> Arc<Payment> {
    Arc::new(Payment {
        ledger,
        calls: AtomicUsize::new(0),
        pause: Default::default(),
        verified: Notify::new(),
        resume: Notify::new(),
    })
}

fn reissue(original: &Signed, seed: u8, revision: u64) -> Signed {
    let signature = signer(seed)
        .sign(&original.statement.signing_bytes_at(revision).unwrap())
        .as_ref()
        .to_vec();
    Signed {
        statement: original.statement.clone(),
        signature,
    }
}

#[tokio::test]
async fn managed_rollover_rejects_stale_clients_and_legacy_signatures() {
    let Some(db) = store().await else { return };
    let (old, k) = pending(&db).await;
    let cp = db.load("run-1").await.unwrap().unwrap();
    let a = &cp.active_nodes[0];
    let result = signed(&k, Fact::Completed(OrchestrationValue::text("paid")));
    let charge = signed(&k, Fact::Charge(cost(7)));
    old.ledger.record(&result).await.unwrap();
    old.ledger.record(&charge).await.unwrap();
    assert_eq!(Ledger::authority(&db).await.unwrap(), (0, None));
    assert!(Ledger::managed(db.clone()).await.is_err());
    assert!(Ledger::revise_authority(&db, 0, Some(keys(2)))
        .await
        .is_err());
    let (l, r) = tokio::join!(
        Ledger::revise_authority(&db, 0, Some(keys(3))),
        Ledger::revise_authority(&db, 0, Some(keys(3)))
    );
    assert!(matches!(
        (l, r),
        (Ok(1), Err(DurableError::Conflict)) | (Err(DurableError::Conflict), Ok(1))
    ));
    assert!(matches!(
        old.ledger.proof(&a.node, &a.context, "pay").await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        old.ledger.record(&result).await,
        Err(DurableError::Fenced)
    ));
    let first = Ledger::managed(db.clone()).await.unwrap();
    assert_eq!(first.revision(), 1);
    assert!(first.record(&result).await.is_err());
    let one = reissue(&result, 3, 1);
    first.record(&one).await.unwrap();
    assert!(first.proof(&a.node, &a.context, "pay").await.is_err());
    first.record(&reissue(&charge, 2, 1)).await.unwrap();
    assert!(matches!(
        first.proof(&a.node, &a.context, "pay").await.unwrap(),
        ResolutionProof::Metered { .. }
    ));
    assert_eq!(
        Ledger::revise_authority(&db, 1, Some(keys(3)))
            .await
            .unwrap(),
        2
    );
    assert!(matches!(
        first.record(&one).await,
        Err(DurableError::Fenced)
    ));
    let second = Ledger::managed(db.clone()).await.unwrap();
    assert!(second.record(&one).await.is_err());
    assert!(second.proof(&a.node, &a.context, "pay").await.is_err());
    second.record(&reissue(&result, 3, 2)).await.unwrap();
    second.record(&reissue(&charge, 2, 2)).await.unwrap();
    assert!(matches!(
        second.proof(&a.node, &a.context, "pay").await.unwrap(),
        ResolutionProof::Metered { .. }
    ));
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), cp);
}

#[tokio::test]
async fn independent_revocation_between_proof_and_commit_blocks_settlement() {
    const CHILD: &str = "PARROT_RECEIPT_REVOKE_APP";
    if let Ok(app) = std::env::var(CHILD) {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let admin = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", "tenant-a", ""),
        );
        assert_eq!(Ledger::revise_authority(&admin, 1, None).await.unwrap(), 2);
        return;
    }
    let Some(db) = store().await else { return };
    let (original, k) = pending(&db).await;
    let cp = db.load("run-1").await.unwrap().unwrap();
    let a = &cp.active_nodes[0];
    Ledger::revise_authority(&db, 0, Some(keys(1)))
        .await
        .unwrap();
    let pay = payment(Ledger::managed(db.clone()).await.unwrap());
    let result = signed(&k, Fact::Completed(OrchestrationValue::text("paid")));
    let charge = signed(&k, Fact::Charge(cost(7)));
    pay.ledger.record(&reissue(&result, 1, 1)).await.unwrap();
    pay.ledger.record(&reissue(&charge, 2, 1)).await.unwrap();
    let mut owner = (*supervisor(&db, "tenant-a", "revoke", pay.clone()).await)
        .clone()
        .with_recovery_window(1)
        .unwrap();
    pay.pause.store(true, Ordering::SeqCst);
    let stop = CancellationHandle::new();
    let revoke = async {
        timeout(Duration::from_secs(4), pay.verified.notified())
            .await
            .unwrap();
        let app = k.application.clone();
        let result=tokio::task::spawn_blocking(move|| std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","production::operation_receipts::independent_revocation_between_proof_and_commit_blocks_settlement","--nocapture"])
            .env(CHILD,app).output().unwrap()).await.unwrap();
        assert!(result.status.success(), "{result:?}");
        assert_eq!(Ledger::authority(&db).await.unwrap(), (2, None));
        pay.resume.notify_one();
    };
    let (reports, _) = tokio::join!(owner.recover_page(&stop), revoke);
    let reports = reports.unwrap();
    assert!(
        matches!(&reports[..],[r] if !matches!(r.status,RecoveryStatus::Completed(_))),
        "{reports:?}"
    );
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), cp);
    assert!(Ledger::managed(db.clone()).await.is_err());
    assert!(matches!(
        pay.ledger.proof(&a.node, &a.context, "pay").await,
        Err(DurableError::Fenced)
    ));
    Ledger::revise_authority(&db, 2, Some(keys(1)))
        .await
        .unwrap();
    let new = payment(Ledger::managed(db.clone()).await.unwrap());
    assert!(new.ledger.proof(&a.node, &a.context, "pay").await.is_err());
    new.ledger.record(&reissue(&result, 1, 3)).await.unwrap();
    new.ledger.record(&reissue(&charge, 2, 3)).await.unwrap();
    let mut current = (*supervisor(&db, "tenant-a", "fresh", new.clone()).await).clone();
    let done = current.recover_page(&stop).await.unwrap();
    assert!(
        matches!(&done[..],[r] if matches!(r.status,RecoveryStatus::Completed(_))),
        "{done:?}"
    );
    assert_eq!(
        db.load("run-1")
            .await
            .unwrap()
            .unwrap()
            .admission
            .unwrap()
            .budget
            .consumed_cost_micros,
        7
    );
    assert_eq!(original.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        pay.calls.load(Ordering::SeqCst) + new.calls.load(Ordering::SeqCst),
        0
    );
}

#[tokio::test]
async fn pending_sibling_retains_its_charge_during_managed_settlement() {
    let Some(db) = store().await else { return };
    authorize(&db, "tenant-a").await;
    Ledger::revise_authority(&db, 0, Some(keys(1)))
        .await
        .unwrap();
    let pay = payment(Ledger::managed(db.clone()).await.unwrap());
    let owner = class_owner(&db, "tenant-a", pay.clone(), 2).await.unwrap();
    let status = start(owner.clone(), "tenant-a", "run-1", 2).await;
    assert!(
        matches!(
            status,
            RecoveryStatus::Runtime(RuntimeError::Unknown { .. })
        ),
        "{status:?}"
    );
    let cp = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(cp.active_nodes.len(), 2);
    let mut later = None;
    for a in &cp.active_nodes {
        let op = pay.interrupted_operation_id(&a.node, &a.context).unwrap();
        let key = Key::new(&a.node, &a.context, &op).unwrap();
        let amount = if op == "pay" { 7 } else { 3 };
        let statement = |fact| {
            let mut s = signed(&key, fact).statement;
            s.transaction = format!("txn-{op}");
            s
        };
        let charge = statement(Fact::Charge(cost(amount)));
        let output = statement(Fact::Completed(OrchestrationValue::text(&op)));
        pay.ledger
            .record(&reissue(&sign(charge, 2), 2, 1))
            .await
            .unwrap();
        let result = reissue(&sign(output, 1), 1, 1);
        if op == "pay" {
            pay.ledger.record(&result).await.unwrap()
        } else {
            later = Some(result)
        }
    }
    let mut owner = (*owner).clone().with_recovery_window(1).unwrap();
    let stop = CancellationHandle::new();
    let first = owner.recover_page(&stop).await.unwrap();
    let middle = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(middle.active_nodes.len(), 1, "{first:?}");
    assert_eq!(middle.active_nodes[0].node.id, "step-b");
    assert_eq!(middle.admission.unwrap().budget.consumed_cost_micros, 47);
    assert!(owner.recover_page(&stop).await.unwrap().is_empty());
    pay.ledger.record(&later.unwrap()).await.unwrap();
    let last = owner.recover_page(&stop).await.unwrap();
    assert!(
        matches!(&last[..],[r] if matches!(r.status,RecoveryStatus::Completed(_))),
        "{last:?}"
    );
    let end = db.load("run-1").await.unwrap().unwrap();
    assert_eq!(end.admission.unwrap().budget.consumed_cost_micros, 10);
    assert_eq!(pay.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn expiry_between_proof_and_commit_blocks_settlement() {
    let Some(db) = store().await else { return };
    let (pay, k) = pending(&db).await;
    let mut owner = (*supervisor(&db, "tenant-a", "expiry", pay.clone()).await).clone();
    let cp = db.load("run-1").await.unwrap().unwrap();
    let mut statement = signed(&k, Fact::Completed(OrchestrationValue::text("paid"))).statement;
    statement.expires_unix_ms = now() + 1000;
    pay.ledger
        .record(&sign(statement.clone(), 1))
        .await
        .unwrap();
    pay.ledger
        .record(&signed(&k, Fact::Charge(cost(7))))
        .await
        .unwrap();
    pay.pause.store(true, Ordering::SeqCst);
    let stop = CancellationHandle::new();
    let delay = async {
        timeout(Duration::from_secs(3), pay.verified.notified())
            .await
            .unwrap();
        sleep(Duration::from_millis(
            statement.expires_unix_ms.saturating_sub(now()) + 20,
        ))
        .await;
        pay.resume.notify_one();
    };
    let (reports, _) = tokio::join!(owner.recover_page(&stop), delay);
    let reports = reports.unwrap();
    assert!(
        matches!(&reports[..],[r] if !matches!(r.status,RecoveryStatus::Completed(_))),
        "{reports:?}"
    );
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), cp);
    statement.expires_unix_ms = now() + 60_000;
    pay.ledger.record(&sign(statement, 1)).await.unwrap();
    let resumed = owner.recover_page(&stop).await.unwrap();
    assert!(
        matches!(&resumed[..],[r] if matches!(r.status,RecoveryStatus::Completed(_))),
        "{resumed:?}"
    );
    assert_eq!(pay.calls.load(Ordering::SeqCst), 1);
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
async fn expired_fact_does_not_fill_a_slot_after_a_blocked_upsert() {
    let Some(db) = store().await else { return };
    let (pay, k) = pending(&db).await;
    let cp = db.load("run-1").await.unwrap().unwrap();
    let n = &cp.active_nodes[0];
    pay.ledger
        .record(&signed(&k, Fact::Charge(cost(7))))
        .await
        .unwrap();
    let gate = if std::env::var("PARROT_TEST_HANDOFF_ROLE").as_deref() == Ok("settlement-writer") {
        use std::io::Write;
        println!("SETTLEMENT_READY {}", k.application);
        std::io::stdout().flush().unwrap();
        let mut ack = String::new();
        std::io::stdin().read_line(&mut ack).unwrap();
        assert_eq!(ack.trim(), "locked");
        None
    } else {
        let mut lock = db.pool().begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar(
            "select pg_backend_pid() from orchestration_operation_receipts
         where application_id=$1 and step_id=$2 and attempt=$3 for update",
        )
        .bind(&k.application)
        .bind(&k.step)
        .bind(i64::from(k.attempt))
        .fetch_one(&mut *lock)
        .await
        .unwrap();
        Some((lock, pid))
    };
    let good = signed(&k, Fact::Completed(OrchestrationValue::text("paid")));
    let mut statement = good.statement.clone();
    let expiry = now() + 1000;
    statement.expires_unix_ms = expiry;
    let short = sign(statement, 1);
    let (attempt, ()) = tokio::join!(pay.ledger.record(&short), async {
        if let Some((lock, pid)) = gate {
            crate::wait_for_blocked_expiry(&db, pid, expiry).await;
            lock.rollback().await.unwrap();
        } else {
            use std::io::Write;
            println!("SETTLEMENT_EXPIRY {expiry}");
            std::io::stdout().flush().unwrap();
        }
    });
    assert!(attempt.is_err(), "expired result stored after row lock");
    let empty: bool = sqlx::query_scalar(
        "select result is null and charge is not null from orchestration_operation_receipts
         where application_id=$1 and step_id=$2 and attempt=$3",
    )
    .bind(&k.application)
    .bind(&k.step)
    .bind(i64::from(k.attempt))
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert!(empty);
    assert_eq!(db.load("run-1").await.unwrap().unwrap(), cp);
    pay.ledger.record(&good).await.unwrap();
    assert!(
        matches!(pay.ledger.proof(&n.node, &n.context, "pay").await.unwrap(),
        ResolutionProof::Metered { usage, .. } if usage == cost(7))
    );
    assert_eq!(pay.calls.load(Ordering::SeqCst), 1);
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
