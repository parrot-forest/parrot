use super::*;
use parrot_workflow_core::activity::*;

fn key(base: &PostgresAtomicDurableStore) -> ActivityKey {
    let ns = base.namespace();
    ActivityKey {
        application_id: ns.application_id.clone(),
        runtime_id: ns.runtime_id.clone(),
        tenant_id: ns.tenant_id.clone(),
        run_id: ns.run_id.clone(),
        flow_version: 1,
        step_id: "step-1".into(),
        activity_id: "charge".into(),
    }
}

fn start(worker: &str, ttl: u64) -> ActivityUpdate {
    ActivityUpdate::Start {
        worker: worker.into(),
        heartbeat_timeout_ms: ttl,
        deadline_unix_ms: i64::MAX as u64,
        attempt: 1,
        operation_id: "charge-1".into(),
        input_digest: [1; 32],
        effect: ActivityEffect::ExternalWrite,
    }
}

#[tokio::test]
async fn heartbeat_competing_owners_and_stale_completion() {
    let Some(base) = store().await else { return };
    let key = key(&base);
    let other = PostgresAtomicDurableStore::new(
        PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap(),
        base.namespace().clone(),
    );
    let (first, second) = tokio::join!(
        base.update_activity(&key, 0, start("w1", 5000)),
        other.update_activity(&key, 0, start("w2", 5000))
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let saved = first.or(second).unwrap();
    assert_eq!(saved.revision, 1);
    let (a, b) = tokio::join!(
        base.update_activity(
            &key,
            1,
            ActivityUpdate::Heartbeat(OrchestrationValue::Integer(1))
        ),
        other.update_activity(
            &key,
            1,
            ActivityUpdate::Heartbeat(OrchestrationValue::Integer(2))
        )
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let beat = a.or(b).unwrap();
    assert_eq!(beat.heartbeat_count, 1);
    assert_eq!(beat.revision, 2);
    assert_eq!(other.load_activity(&key).await.unwrap().unwrap(), beat);
    let completion = ActivityUpdate::Finish(ActivityStatus::Completed {
        output: OrchestrationValue::text("paid"),
        output_digest: OrchestrationValue::text("paid")
            .validated_digest(Default::default())
            .unwrap(),
    });
    assert_eq!(
        other
            .update_activity(&key, 1, completion.clone())
            .await
            .unwrap_err(),
        ActivityError::Conflict
    );
    let done = base.update_activity(&key, 2, completion).await.unwrap();
    assert!(other
        .update_activity(&key, 3, ActivityUpdate::Heartbeat(OrchestrationValue::Null))
        .await
        .is_err());
    assert_eq!(other.load_activity(&key).await.unwrap().unwrap(), done);
    let mut wrong = key.clone();
    wrong.tenant_id = "other".into();
    assert!(base.load_activity(&wrong).await.is_err());
    assert!(base
        .update_activity(&wrong, 0, start("w3", 100))
        .await
        .is_err());
}

#[tokio::test]
async fn heartbeat_uses_database_expiry_and_requires_the_original_operation() {
    let Some(base) = store().await else { return };
    let key = key(&base);
    base.update_activity(&key, 0, start("w1", 150))
        .await
        .unwrap();
    sqlx::query("select pg_sleep(0.2)")
        .execute(base.pool())
        .await
        .unwrap();
    assert_eq!(
        base.update_activity(
            &key,
            1,
            ActivityUpdate::Heartbeat(OrchestrationValue::Integer(2))
        )
        .await
        .unwrap_err(),
        ActivityError::Expired
    );
    let expired = base
        .update_activity(&key, 1, ActivityUpdate::Expire)
        .await
        .unwrap();
    assert_eq!(expired.status, ActivityStatus::Unknown);
    assert!(base
        .update_activity(&key, 2, start("w2", 5000))
        .await
        .is_err());
    let reconcile = |id: &str| ActivityUpdate::Reconcile {
        operation_id: id.into(),
        output: OrchestrationValue::text("paid"),
        output_digest: OrchestrationValue::text("paid")
            .validated_digest(Default::default())
            .unwrap(),
    };
    assert!(base
        .update_activity(&key, 2, reconcile("other"))
        .await
        .is_err());
    let done = base
        .update_activity(&key, 2, reconcile("charge-1"))
        .await
        .unwrap();
    assert_eq!(done.revision, 3);
    assert!(base
        .update_activity(&key, 3, reconcile("charge-1"))
        .await
        .is_err());
    assert_eq!(base.load_activity(&key).await.unwrap().unwrap(), done);
    let changed = sqlx::query(
        "update orchestration_activities set record=jsonb_set(record,'{heartbeat_count}','999')
         where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
    )
    .bind(&key.application_id)
    .bind(&key.runtime_id)
    .bind(&key.tenant_id)
    .bind(&key.run_id)
    .execute(base.pool())
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    assert_eq!(base.load_activity(&key).await, Err(ActivityError::Invalid));
    assert_eq!(
        base.update_activity(&key, done.revision, ActivityUpdate::Expire)
            .await,
        Err(ActivityError::Invalid)
    );
}
