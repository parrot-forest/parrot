use super::*;
use parrot_orchestration_durable::postgres::payment::{PaymentOrder, Posting, PAYMENT_SCHEMA};
use sqlx::PgPool;

async fn setup() -> Option<(PostgresAtomicDurableStore, PaymentOrder)> {
    let base = store().await?;
    let mut tx = base.pool().begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(41700361)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(PAYMENT_SCHEMA)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let ns = base.namespace().clone();
    let mut intent = capture();
    intent.merchant.clone_from(&ns.application_id);
    Some((
        base,
        PaymentOrder {
            order_id: "order-A".into(),
            key: Key {
                namespace: ns,
                child_run_id: "payment".into(),
                parent_step_id: "checkout".into(),
                parent_budget_version: 0,
            },
            intent,
        },
    ))
}

async fn post(db: &PgPool, order: &PaymentOrder, id: &str) -> Result<Posting, DurableError> {
    let mut tx = db.begin().await.unwrap();
    let outcome = order.post(&mut tx, id).await;
    // Commit even after a logical conflict to detect leaked provisional rows.
    tx.commit().await.unwrap();
    outcome
}

fn refund(order: &PaymentOrder, id: &str, amount: i64) -> PaymentOrder {
    let mut result = order.clone();
    result.key.child_run_id = id.into();
    result.intent = order
        .intent
        .full_refund(&order.intent.receipt("paid").unwrap(), id.into())
        .unwrap();
    result.intent.amount_minor = amount;
    result
}

#[tokio::test]
async fn managed_refund_rolls_back_callback_and_skips_replay() {
    let Some((base, order)) = setup().await else {
        return;
    };
    let db = base.pool();
    assert_eq!(post(db, &order, "paid").await.unwrap(), Posting::Inserted);
    let credit = refund(&order, "full", order.intent.amount_minor);
    let failed = credit
        .apply(db, "return", |conn| {
            Box::pin(async move {
                sqlx::query("create temporary table refund_callback_rollback (amount bigint)")
                    .execute(conn)
                    .await
                    .unwrap();
                Err(DurableError::Fenced)
            })
        })
        .await;
    assert!(matches!(failed, Err(DurableError::Fenced)));
    assert!(credit.lookup(db).await.unwrap().is_none());
    assert_eq!(
        credit
            .apply(db, "return", |_| Box::pin(async { Ok(()) }))
            .await
            .unwrap(),
        Posting::Inserted
    );
    assert_eq!(
        credit
            .apply(db, "return", |_| panic!("repeated mutation"))
            .await
            .unwrap(),
        Posting::Replayed
    );
    assert!(matches!(
        credit
            .apply(db, "different", |_| panic!("conflicting mutation"))
            .await,
        Err(DurableError::Conflict)
    ));
}

#[tokio::test]
#[ignore = "requires the isolated PostgreSQL merchant promotion controller"]
async fn refund_commit_across_promotion() {
    use std::io::Write;
    let retained = match std::env::var("PARROT_TEST_REFUND").unwrap().as_str() {
        "retained" => true,
        "absent" => false,
        _ => panic!("invalid refund scenario"),
    };
    let (base, order) = setup().await.unwrap();
    let db = PgPool::connect(&std::env::var("PARROT_TEST_MERCHANT_URL").unwrap())
        .await
        .unwrap();
    sqlx::raw_sql(PAYMENT_SCHEMA).execute(&db).await.unwrap();
    sqlx::query(
        "create table merchant_refunds (operation text primary key, amount bigint not null)",
    )
    .execute(&db)
    .await
    .unwrap();
    assert_eq!(post(&db, &order, "paid").await.unwrap(), Posting::Inserted);
    let mut credit = refund(&order, "partial", 3000);
    let (writer, r, c) = begin_payment(&base, &credit.intent).await;
    credit.key = r.key.clone();
    writer
        .accept_signed_external_receipt(signed(&c, 2))
        .await
        .unwrap();
    let before = base.load("run-1").await.unwrap().unwrap();
    assert!(matches!(before.status, CheckpointStatus::Unknown { .. }));
    println!("PAYMENT_READY");
    std::io::stdout().flush().unwrap();
    let mut signal = String::new();
    std::io::stdin().read_line(&mut signal).unwrap();
    assert_eq!(signal.trim(), "post");
    let outcome = credit
        .apply(&db, "returned", |conn| {
            Box::pin(async move {
                sqlx::query("insert into merchant_refunds values ('partial',3000)")
                    .execute(conn)
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .await;
    assert!(
        matches!(outcome, Err(DurableError::Unknown{ref operation_id,..}) if operation_id=="partial"),
        "{outcome:?}"
    );
    drop(db);
    drop(writer);
    println!("PAYMENT_UNKNOWN");
    std::io::stdout().flush().unwrap();
    signal.clear();
    std::io::stdin().read_line(&mut signal).unwrap();
    assert_eq!(signal.trim(), "recover");
    let reader = PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("PARROT_TEST_STANDBY_URL").unwrap())
        .await
        .unwrap();
    let recovery: bool = sqlx::query_scalar("select pg_is_in_recovery()")
        .fetch_one(&reader)
        .await
        .unwrap();
    assert!(!recovery);
    sqlx::query("set default_transaction_read_only=on")
        .execute(&reader)
        .await
        .unwrap();
    assert_eq!(
        order.lookup(&reader).await.unwrap(),
        Some(order.intent.receipt("paid").unwrap())
    );
    let peer = reopen(r.key.namespace.clone()).await;
    assert_eq!(
        peer.missing_external_receipts().await.unwrap(),
        std::slice::from_ref(&r)
    );
    let stop = CancellationHandle::new();
    let output = credit.lookup(&reader).await.unwrap();
    if retained {
        let value = output.expect("confirmed ledger entry missing");
        assert_eq!(credit.intent.verify(&value), Ok("returned"));
        let receipt = proof(&r, Outcome::Completed(value.clone()), 1);
        peer.accept_signed_external_receipt(receipt.clone())
            .await
            .unwrap();
        let reports = owner(&base).recover_page(&stop).await.unwrap();
        assert!(
            matches!(&reports[..],[row] if matches!(&row.status,RecoveryStatus::Completed(run) if run.output==value))
        );
        peer.accept_signed_external_receipt(receipt).await.unwrap();
        assert!(owner(&base).recover_page(&stop).await.unwrap().is_empty());
        assert_eq!(
            base.load("run-1")
                .await
                .unwrap()
                .unwrap()
                .admission
                .unwrap()
                .budget
                .consumed_cost_micros,
            40
        );
        println!("PAYMENT_SETTLED");
    } else {
        assert!(output.is_none());
        assert_eq!(peer.missing_external_receipts().await.unwrap(), [r]);
        assert_eq!(base.load("run-1").await.unwrap().unwrap(), before);
        println!("PAYMENT_UNRESOLVED");
    }
}

#[tokio::test]
async fn merchant_commit_lost_reply_recovers_signed_child_once() {
    const CHILD: &str = "PARROT_TEST_PAYMENT_COMMIT";
    if let Ok(encoded) = std::env::var(CHILD) {
        let (key, intent, order_id) = serde_json::from_str(&encoded).unwrap();
        let order = PaymentOrder {
            key,
            intent,
            order_id,
        };
        let db = PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let mut tx = db.begin().await.unwrap();
        assert_eq!(
            order.post(&mut tx, "paid").await.unwrap(),
            Posting::Inserted
        );
        let updated = sqlx::query(
            "update payment_test_orders set captures=captures+1
             where merchant=$1 and order_id=$2 and amount_minor=$3",
        )
        .bind(&order.intent.merchant)
        .bind(&order.order_id)
        .bind(order.intent.amount_minor)
        .execute(&mut *tx)
        .await
        .unwrap();
        assert_eq!(updated.rows_affected(), 1);
        tx.commit().await.unwrap();
        std::process::exit(73);
    }
    let Some((base, mut order)) = setup().await else {
        return;
    };
    let (writer, r, c) = begin_payment(&base, &order.intent).await;
    order.key = r.key.clone();
    writer
        .accept_signed_external_receipt(signed(&c, 2))
        .await
        .unwrap();
    let db = base.pool();
    sqlx::query(
        "create table if not exists payment_test_orders (
        merchant text, order_id text, amount_minor bigint, captures integer not null default 0,
        primary key (merchant,order_id))",
    )
    .execute(db)
    .await
    .unwrap();
    sqlx::query(
        "insert into payment_test_orders (merchant,order_id,amount_minor) values ($1,$2,$3)",
    )
    .bind(&order.intent.merchant)
    .bind(&order.order_id)
    .bind(order.intent.amount_minor)
    .execute(db)
    .await
    .unwrap();
    let mut tx = db.begin().await.unwrap();
    assert_eq!(
        order.post(&mut tx, "paid").await.unwrap(),
        Posting::Inserted
    );
    assert!(order.lookup(db).await.unwrap().is_none());
    tx.rollback().await.unwrap();
    assert!(order.lookup(db).await.unwrap().is_none());
    assert!(matches!(
        base.load("run-1").await.unwrap().unwrap().status,
        CheckpointStatus::Unknown { .. }
    ));
    let child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact","workflow::external::signed::payment::ledger::merchant_commit_lost_reply_recovers_signed_child_once"])
        .env(CHILD, serde_json::to_string(&(&order.key,&order.intent,&order.order_id)).unwrap())
        .kill_on_drop(true).output();
    let result = tokio::time::timeout(Duration::from_secs(30), child)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result.status.code(),
        Some(73),
        "merchant did not reach post-commit exit"
    );
    drop(writer);
    let peer = reopen(r.key.namespace.clone()).await;
    assert_eq!(
        peer.missing_external_receipts().await.unwrap(),
        std::slice::from_ref(&r)
    );
    let reader = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    sqlx::query("set default_transaction_read_only=on")
        .execute(&reader)
        .await
        .unwrap();
    let output = order.lookup(&reader).await.unwrap().unwrap();
    assert_eq!(order.intent.verify(&output), Ok("paid"));
    let receipt = proof(&r, Outcome::Completed(output.clone()), 1);
    peer.accept_signed_external_receipt(receipt.clone())
        .await
        .unwrap();
    let stop = CancellationHandle::new();
    let reports = owner(&base).recover_page(&stop).await.unwrap();
    assert!(
        matches!(&reports[..],[row] if matches!(&row.status, RecoveryStatus::Completed(run) if run.output==output))
    );
    peer.accept_signed_external_receipt(receipt).await.unwrap();
    assert!(owner(&base).recover_page(&stop).await.unwrap().is_empty());
    let captures: i32 = sqlx::query_scalar(
        "select captures from payment_test_orders where merchant=$1 and order_id=$2",
    )
    .bind(&order.intent.merchant)
    .bind(&order.order_id)
    .fetch_one(&reader)
    .await
    .unwrap();
    assert_eq!(captures, 1);
    assert_eq!(
        base.load("run-1")
            .await
            .unwrap()
            .unwrap()
            .admission
            .unwrap()
            .budget
            .consumed_cost_micros,
        40
    );
}

#[tokio::test]
async fn concurrent_replays_and_cross_order_reuse_do_not_repost() {
    let Some((base, order)) = setup().await else {
        return;
    };
    let db = base.pool();
    let (one, two) = tokio::join!(post(db, &order, "paid"), post(db, &order, "paid"));
    assert!(matches!(
        (one.unwrap(), two.unwrap()),
        (Posting::Inserted, Posting::Replayed) | (Posting::Replayed, Posting::Inserted)
    ));
    assert!(matches!(
        post(db, &order, "replacement").await,
        Err(DurableError::Conflict)
    ));
    for case in 0..6 {
        let mut other = order.clone();
        let mut transaction = "second";
        match case {
            0 => {
                other.order_id = "order-B".into();
                other.key.child_run_id = "second".into();
            }
            1 => {
                other.intent.operation = "other".into();
                other.key.child_run_id = "second".into();
            }
            2 => {
                other.order_id = "order-B".into();
                other.intent.operation = "other".into();
            }
            3 => {
                other.key.child_run_id = "second".into();
                other.order_id = "order-B".into();
                other.intent.operation = "other".into();
                transaction = "paid";
            }
            4 => other.key.parent_budget_version += 1,
            _ => other.intent.amount_minor += 1,
        }
        assert!(
            matches!(
                post(db, &other, transaction).await,
                Err(DurableError::Conflict)
            ),
            "case {case}"
        );
        assert!(other.lookup(db).await.unwrap().is_none());
    }
    assert_eq!(
        order.lookup(db).await.unwrap().unwrap(),
        order.intent.receipt("paid").unwrap()
    );
}

#[tokio::test]
async fn duplicate_refund_waits_for_the_original_commit_and_consumes_credit_once() {
    let Some((base, order)) = setup().await else {
        return;
    };
    let db = base.pool();
    assert_eq!(post(db, &order, "paid").await.unwrap(), Posting::Inserted);
    let partial = refund(&order, "partial", 3000);
    let mut first = db.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("select pg_backend_pid()")
        .fetch_one(&mut *first)
        .await
        .unwrap();
    assert_eq!(
        partial.post(&mut first, "credit").await.unwrap(),
        Posting::Inserted
    );
    let second = post(db, &partial, "credit");
    let commit = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let blocked: bool = sqlx::query_scalar(
                    "select exists(select from pg_stat_activity where $1=any(pg_blocking_pids(pid)))"
                ).bind(pid).fetch_one(db).await.unwrap();
                if blocked { break; }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.expect("replay did not wait on the original posting");
        assert!(partial.lookup(db).await.unwrap().is_none());
        first.commit().await.unwrap();
    };
    let (duplicate, ()) = tokio::join!(second, commit);
    assert_eq!(duplicate.unwrap(), Posting::Replayed);
    let rest = refund(&order, "rest", order.intent.amount_minor - 3000);
    assert_eq!(
        post(db, &rest, "remaining").await.unwrap(),
        Posting::Inserted
    );
    assert_eq!(
        partial.lookup(db).await.unwrap(),
        Some(partial.intent.receipt("credit").unwrap())
    );
}

#[tokio::test]
async fn competing_refunds_share_a_checked_capture_balance() {
    let Some((base, mut order)) = setup().await else {
        return;
    };
    let db = base.pool();
    order.intent.amount_minor = i64::MAX;
    assert_eq!(post(db, &order, "paid").await.unwrap(), Posting::Inserted);
    let a = refund(&order, "refund-a", i64::MAX - 1);
    let b = refund(&order, "refund-b", i64::MAX - 1);
    let (x, y) = tokio::join!(post(db, &a, "a"), post(db, &b, "b"));
    let (winner, id, loser) = match (x, y) {
        (Ok(Posting::Inserted), Err(DurableError::Conflict)) => (&a, "a", &b),
        (Err(DurableError::Conflict), Ok(Posting::Inserted)) => (&b, "b", &a),
        unexpected => panic!("unexpected refund outcomes {unexpected:?}"),
    };
    assert_eq!(post(db, winner, id).await.unwrap(), Posting::Replayed);
    assert!(loser.lookup(db).await.unwrap().is_none());
    let last = refund(&order, "last", 1);
    assert_eq!(post(db, &last, "final").await.unwrap(), Posting::Inserted);
    let excess = refund(&order, "extra", 1);
    assert!(matches!(
        post(db, &excess, "extra").await,
        Err(DurableError::Conflict)
    ));
    assert!(excess.lookup(db).await.unwrap().is_none());
    let total: i64 = sqlx::query_scalar("select refunded_minor from parrot_payment_journal_v1 where merchant=$1 and transaction_id='paid'")
        .bind(&order.intent.merchant).fetch_one(db).await.unwrap();
    assert_eq!(total, i64::MAX);
}

#[tokio::test]
async fn refund_requires_same_owner_order_currency_and_original_capture() {
    let Some((base, order)) = setup().await else {
        return;
    };
    let db = base.pool();
    let original = refund(&order, "refund", order.intent.amount_minor);
    assert!(matches!(
        post(db, &original, "refunded").await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(post(db, &order, "paid").await.unwrap(), Posting::Inserted);
    for case in 0..5 {
        let mut other = original.clone();
        match case {
            0 => other.key.namespace.tenant_id = "different".into(),
            1 => other.order_id = "different".into(),
            2 => other.intent.currency = "USD".into(),
            3 => other.intent.merchant.push('x'),
            _ => other.intent.service.push('x'),
        }
        assert!(matches!(
            post(db, &other, "refunded").await,
            Err(DurableError::Conflict)
        ));
        assert!(other.lookup(db).await.unwrap().is_none());
    }
    let mut tx = db.begin().await.unwrap();
    assert_eq!(
        original.post(&mut tx, "refunded").await.unwrap(),
        Posting::Inserted
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        post(db, &original, "refunded").await.unwrap(),
        Posting::Inserted
    );
    let mut nested = refund(&order, "nested", 1);
    nested.intent.action = PaymentAction::Refund {
        original_transaction: "refunded".into(),
    };
    assert!(matches!(
        post(db, &nested, "r2").await,
        Err(DurableError::Conflict)
    ));
}
