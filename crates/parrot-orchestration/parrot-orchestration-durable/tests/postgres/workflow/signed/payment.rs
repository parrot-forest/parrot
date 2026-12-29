use super::*;
use parrot_workflow_core::payment::{PaymentAction, PaymentIntent};
#[path = "payment/ledger.rs"]
mod ledger;

fn capture() -> PaymentIntent {
    PaymentIntent {
        service: "payments".into(),
        merchant: "merchant-1".into(),
        operation: "capture-1".into(),
        currency: "CNY".into(),
        amount_minor: 10009,
        action: PaymentAction::Capture,
    }
}

#[cfg(feature = "receipt-http")]
#[tokio::test]
async fn http_recovery_queries_only_the_original_refund_after_reopen() {
    use parrot_orchestration_durable::postgres::HttpExternalReceiptLookup;
    use tokio::net::TcpListener;
    let Some(base) = store().await else { return };
    let intent = capture()
        .full_refund(&capture().receipt("paid-123").unwrap(), "refund-123".into())
        .unwrap();
    let (writer, r, c) = begin_payment(&base, &intent).await;
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    let client = HttpExternalReceiptLookup::new(
        &format!("{url}/result"),
        "read-result",
        &format!("{url}/charge"),
        "read-charge",
    )
    .unwrap();
    let stop = CancellationHandle::new();
    let timeout = Duration::from_secs(2);
    tokio::time::timeout(Duration::from_secs(10), async {
        let (pending, ()) = tokio::join!(
            writer.reconcile_external_receipts(&client,timeout,&stop),
            async {
                http::respond(&socket,&r,None).await;
                http::respond(&socket,&c,Some(signed(&c,2))).await;
            }
        );
        assert!(pending.unwrap().is_empty());
        drop(writer);
        let peer = reopen(r.key.namespace.clone()).await;
        let output = intent.receipt("returned-123").unwrap();
        let business = proof(&r,Outcome::Completed(output.clone()),1);
        let (done,()) = tokio::join!(
            peer.reconcile_external_receipts(&client,timeout,&stop),
            http::respond(&socket,&r,Some(business))
        );
        assert_eq!(done.unwrap().len(),1);
        assert!(peer.reconcile_external_receipts(&client,timeout,&stop).await.unwrap().is_empty());
        let reports = owner(&base).recover_page(&stop).await.unwrap();
        assert!(matches!(&reports[..],[r] if matches!(&r.status, RecoveryStatus::Completed(run) if run.output==output)));
        assert!(owner(&base).recover_page(&stop).await.unwrap().is_empty());
    }).await.unwrap();
}

fn keys() -> Keys {
    Keys {
        result: public(1),
        charge: public(2),
    }
}

fn owner(base: &PostgresAtomicDurableStore) -> PostgresRunSupervisor {
    let mut node = review();
    node.output_schema.id = "payment".into();
    node.output_schema.kind = SchemaKind::Map;
    node.input_schema = node.output_schema.clone();
    supervisor_with_node(base, true, node)
}

async fn begin_payment(
    base: &PostgresAtomicDurableStore,
    intent: &PaymentIntent,
) -> (Workflow, Query, Query) {
    let writer = Workflow::new(base.clone()).unwrap();
    let record = writer
        .register_payment_subflow("order", 0, keys(), intent.clone())
        .await
        .unwrap();
    let input = OrchestrationValue::Map(BTreeMap::from([(
        "operation".into(),
        OrchestrationValue::text(&intent.operation),
    )]));
    let (writer, _) = start_with_owner(base, writer, record, owner(base), input).await;
    let mut queries = writer.missing_external_receipts().await.unwrap();
    assert_eq!(queries.len(), 2);
    let cost = queries.pop().unwrap();
    (writer, queries.pop().unwrap(), cost)
}

fn proof(query: &Query, result: Outcome, key: u8) -> Signed {
    let mut statement = signed(query, key).statement;
    statement.part = Part::Result(result);
    sign(statement, key)
}

#[tokio::test]
async fn saved_result_expires_while_charge_waits_for_record() {
    blocked_payment(Expires::SavedResult).await;
}

#[tokio::test]
async fn incoming_charge_expires_while_waiting_for_record() {
    blocked_payment(Expires::FinalCharge).await;
}

#[tokio::test]
async fn first_charge_expires_before_partial_write() {
    blocked_payment(Expires::FirstCharge).await;
}

enum Expires {
    SavedResult,
    FinalCharge,
    FirstCharge,
}

async fn blocked_payment(expiry_case: Expires) {
    let Some(base) = store().await else { return };
    let intent = capture();
    let (writer, r, c) = begin_payment(&base, &intent).await;
    let output = intent.receipt("ledger-1").unwrap();
    let result = proof(&r, Outcome::Completed(output.clone()), 1);
    let cost = signed(&c, 2);
    let before = base.load("run-1").await.unwrap().unwrap();
    assert!(matches!(before.status, CheckpointStatus::Unknown { .. }));
    let expiry: i64 = sqlx::query_scalar(
        "select floor(extract(epoch from clock_timestamp())*1000)::bigint + 1000",
    )
    .fetch_one(base.pool())
    .await
    .unwrap();
    let shortened = |receipt: &Signed, seed| {
        let mut statement = receipt.statement.clone();
        statement.expires_unix_ms = expiry as u64;
        sign(statement, seed)
    };
    let saved = match expiry_case {
        Expires::SavedResult => Some(shortened(&result, 1)),
        Expires::FinalCharge => Some(result.clone()),
        Expires::FirstCharge => None,
    };
    let incoming = if matches!(expiry_case, Expires::SavedResult) {
        cost.clone()
    } else {
        shortened(&cost, 2)
    };
    if let Some(saved) = saved {
        writer.accept_signed_external_receipt(saved).await.unwrap();
    }

    // A row lock lets verification read the previous version, then blocks its upsert.
    let mut gate = base.pool().begin().await.unwrap();
    let ns = base.namespace();
    let (pid, revision): (i32, i64) = sqlx::query_as(
        "select pg_backend_pid(),revision from orchestration_workflow_records
         where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
         and kind='subflow' and object_id=$5 for update",
    )
    .bind(&ns.application_id)
    .bind(&ns.runtime_id)
    .bind(&ns.tenant_id)
    .bind(&ns.run_id)
    .bind(&r.key.child_run_id)
    .fetch_one(&mut *gate)
    .await
    .unwrap();
    let (attempt, ()) = tokio::join!(writer.accept_signed_external_receipt(incoming), async {
        crate::wait_for_blocked_expiry(&base, pid, expiry as u64).await;
        gate.rollback().await.unwrap();
    });
    assert!(
        matches!(attempt, Err(DurableError::Conflict)),
        "{attempt:?}"
    );
    let current: i64 = sqlx::query_scalar(
        "select revision from orchestration_workflow_records
         where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
         and kind='subflow' and object_id=$5",
    )
    .bind(&ns.application_id)
    .bind(&ns.runtime_id)
    .bind(&ns.tenant_id)
    .bind(&ns.run_id)
    .bind(&r.key.child_run_id)
    .fetch_one(base.pool())
    .await
    .unwrap();
    assert_eq!(current, revision);
    assert_eq!(base.load("run-1").await.unwrap().unwrap(), before);
    let peer = reopen(ns.clone()).await;
    let need_result = !matches!(expiry_case, Expires::FinalCharge);
    let expected = if need_result { vec![r, c] } else { vec![c] };
    assert_eq!(peer.missing_external_receipts().await.unwrap(), expected);
    if need_result {
        peer.accept_signed_external_receipt(result).await.unwrap();
    }
    let settled = peer
        .accept_signed_external_receipt(cost.clone())
        .await
        .unwrap();
    assert_eq!(settled.result, Some(output));
    assert_eq!(
        writer.accept_signed_external_receipt(cost).await.unwrap(),
        settled
    );
    let stop = CancellationHandle::new();
    let reports = owner(&base).recover_page(&stop).await.unwrap();
    assert!(matches!(&reports[..], [r] if matches!(r.status, RecoveryStatus::Completed(_))));
    assert!(owner(&base).recover_page(&stop).await.unwrap().is_empty());
    let cp = base.load("run-1").await.unwrap().unwrap();
    assert_eq!(cp.admission.unwrap().budget.consumed_cost_micros, 40);
}

#[tokio::test]
async fn authenticated_mismatches_never_release_parent_reservation() {
    let Some(base) = store().await else { return };
    let original = capture();
    let refund = original
        .full_refund(&original.receipt("tx-1").unwrap(), "refund-1".into())
        .unwrap();
    let (writer, r, c) = begin_payment(&base, &refund).await;
    assert!(writer
        .register_signed_external_subflow("order", 0, keys())
        .await
        .is_err());
    assert!(writer
        .register_payment_subflow("order", 0, keys(), original.clone())
        .await
        .is_err());
    assert!(writer
        .accept_external_subflow_part(&r.key, result())
        .await
        .is_err());
    writer
        .accept_signed_external_receipt(signed(&c, 2))
        .await
        .unwrap();
    let before = base.load("run-1").await.unwrap().unwrap();
    let receipt = refund.receipt("refund-tx").unwrap();
    for (key, value) in [
        ("service", OrchestrationValue::text("other")),
        ("merchant", OrchestrationValue::text("wrong")),
        ("operation", OrchestrationValue::text("changed")),
        ("currency", OrchestrationValue::text("USD")),
        ("amount_minor", OrchestrationValue::Integer(10008)),
        ("original_transaction", OrchestrationValue::text("tx-2")),
        ("status", OrchestrationValue::text("processing")),
        ("transaction", OrchestrationValue::text("tx-1")),
        ("extra", OrchestrationValue::Bool(true)),
    ] {
        let OrchestrationValue::Map(mut fields) = receipt.clone() else {
            panic!()
        };
        fields.insert(key.into(), value);
        let invalid = proof(&r, Outcome::Completed(OrchestrationValue::Map(fields)), 1);
        assert!(
            writer
                .accept_signed_external_receipt(invalid)
                .await
                .is_err(),
            "{key}"
        );
    }
    for outcome in [
        Outcome::Failed("timeout".into()),
        Outcome::Cancelled("cancel".into()),
        Outcome::Completed(original.receipt("tx-1").unwrap()),
    ] {
        assert!(writer
            .accept_signed_external_receipt(proof(&r, outcome, 1))
            .await
            .is_err());
    }
    assert_eq!(
        writer.missing_external_receipts().await.unwrap(),
        std::slice::from_ref(&r)
    );
    assert_eq!(base.load("run-1").await.unwrap().unwrap(), before);
    assert!(matches!(before.status, CheckpointStatus::Unknown { .. }));
    let saved = writer
        .accept_signed_external_receipt(proof(&r, Outcome::Completed(receipt.clone()), 1))
        .await
        .unwrap();
    assert_eq!(saved.result, Some(receipt));
}

#[tokio::test]
async fn signer_rotation_reopen_and_concurrent_receipts_settle_once() {
    let Some(base) = store().await else { return };
    let intent = capture();
    let (writer, r, c) = begin_payment(&base, &intent).await;
    let receipt = intent.receipt("ledger-1").unwrap();
    let stale = proof(&r, Outcome::Completed(receipt.clone()), 1);
    writer
        .accept_signed_external_receipt(stale.clone())
        .await
        .unwrap();
    let peer = reopen(r.key.namespace.clone()).await;
    peer.rotate_external_signer(&r.key.child_run_id, Role::Result, 1, Some(public(3)))
        .await
        .unwrap();
    assert!(writer.accept_signed_external_receipt(stale).await.is_err());
    writer
        .accept_signed_external_receipt(signed(&c, 2))
        .await
        .unwrap();
    let queries = peer.missing_external_receipts().await.unwrap();
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].generation, 2);
    let good = proof(&queries[0], Outcome::Completed(receipt.clone()), 3);
    let (a, b) = tokio::join!(
        writer.accept_signed_external_receipt(good.clone()),
        peer.accept_signed_external_receipt(good.clone())
    );
    assert_eq!(a.unwrap(), b.unwrap());
    let stop = CancellationHandle::new();
    let reports = owner(&base).recover_page(&stop).await.unwrap();
    assert!(
        matches!(&reports[..],[r] if matches!(&r.status,RecoveryStatus::Completed(run) if run.output==receipt)),
        "{reports:?}"
    );
    let cp = base.load("run-1").await.unwrap().unwrap();
    assert_eq!(
        cp.admission.as_ref().unwrap().budget.consumed_cost_micros,
        40
    );
    peer.accept_signed_external_receipt(good).await.unwrap();
    let other = proof(
        &queries[0],
        Outcome::Completed(intent.receipt("ledger-2").unwrap()),
        3,
    );
    assert!(peer.accept_signed_external_receipt(other).await.is_err());
    assert!(owner(&base).recover_page(&stop).await.unwrap().is_empty());
    assert_eq!(base.load("run-1").await.unwrap().unwrap(), cp);
}
