use super::*;
use parrot_orchestration_runtime::{CancellationHandle, DefaultExecutionDispatcher, NodeExecutor};
use parrot_workflow_runtime::activity::*;
use std::time::Duration;
use tokio::time::{sleep, timeout};

struct Transfer;
#[async_trait::async_trait]
impl LongActivity for Transfer {
    async fn run(
        &self,
        _: &NodeSpec,
        ctx: &NodeContext,
        progress: &mut ActivityContext<'_>,
    ) -> Result<OrchestrationValue, ActivityError> {
        for i in 1..=4 {
            progress.heartbeat(OrchestrationValue::Integer(i)).await?;
            if ctx.run_id == "crash" && i == 2 {
                std::process::exit(75)
            }
            sleep(Duration::from_millis(130)).await;
        }
        Ok(OrchestrationValue::text("paid"))
    }
    async fn reconcile(
        &self,
        _: &ActivityKey,
        _: &str,
    ) -> Result<OrchestrationValue, ActivityError> {
        Ok(OrchestrationValue::text("paid"))
    }
}

fn handler(store: Arc<dyn ActivityStore>) -> Arc<HeartbeatActivity> {
    Arc::new(
        HeartbeatActivity::new(
            store,
            Arc::new(Transfer),
            "remote",
            400,
            ActivityEffect::ExternalWrite,
        )
        .unwrap(),
    )
}
async fn enroll(base: &PostgresAtomicDurableStore, q: &PostgresWorkerQueue, id: &str) -> WorkItem {
    let task = item(base, "a", id, None).await;
    let mut routing = route(1);
    routing.operation_id = Some(HeartbeatActivity::operation_id(&task.context));
    q.enqueue(&task, &routing).await.unwrap();
    task
}

#[tokio::test]
async fn remote_progress_outlives_initial_lease_and_survives_process_loss() {
    const APP: &str = "PARROT_ACTIVITY_HANDOFF_APP";
    if let Ok(app) = std::env::var(APP) {
        let pool = PgPoolOptions::new()
            .max_connections(3)
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let base =
            PostgresAtomicDurableStore::new(pool, DurableNamespace::new(app, "runtime", "a", ""));
        let q = queue(&base, 360).await;
        let claim = q.poll(&descriptor("remote"), 1).await.unwrap().remove(0);
        let handle = q.activity_store("remote", &claim).unwrap();
        let key = HeartbeatActivity::key(&claim.context);
        assert!(handle.load_activity(&key).await.is_err());
        let executor = handler(Arc::new(handle.clone()));
        let result = q
            .execute_claim(
                "remote",
                &claim,
                executor,
                &DefaultExecutionDispatcher,
                &CancellationHandle::new(),
            )
            .await
            .unwrap();
        assert!(
            matches!(result.outcome, NodeOutcome::Completed { .. }),
            "{result:?}"
        );
        assert!(handle
            .update_activity(&key, 6, ActivityUpdate::Heartbeat(OrchestrationValue::Null))
            .await
            .is_err());
        return;
    }
    let Some(base) = store().await else { return };
    let q = queue(&base, 360).await;
    for id in ["progress", "crash"] {
        let task = enroll(&base, &q, id).await;
        let key = HeartbeatActivity::key(&task.context);
        let db = tenant_store(&base, "a", id);
        let app = base.namespace().application_id.clone();
        let output=tokio::task::spawn_blocking(move||std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","worker::activity_claim::remote_progress_outlives_initial_lease_and_survives_process_loss","--nocapture"])
            .env(APP,app).output().unwrap()).await.unwrap();
        assert_eq!(
            output.status.code(),
            Some(if id == "crash" { 75 } else { 0 }),
            "{output:?}"
        );
        let record = db.load_activity(&key).await.unwrap().unwrap();
        assert_eq!(record.worker, "remote");
        if id == "progress" {
            assert_eq!(record.heartbeat_count, 4);
            assert!(matches!(record.status, ActivityStatus::Completed { .. }));
            assert!(matches!(
                q.inspect("a", id).await.unwrap(),
                WorkDisposition::Finished {
                    acknowledged: true,
                    ..
                }
            ));
        } else {
            assert_eq!(record.details, Some(OrchestrationValue::Integer(2)));
            assert_eq!(record.status, ActivityStatus::Started);
            assert!(db
                .update_activity(
                    &key,
                    record.revision,
                    ActivityUpdate::Heartbeat(OrchestrationValue::Null)
                )
                .await
                .is_err());
            let replacement = handler(Arc::new(db.clone()));
            timeout(Duration::from_secs(3), async {
                while replacement
                    .recover_attempt(&task.node, &task.context)
                    .await
                    .unwrap()
                    .is_none()
                {
                    sleep(Duration::from_millis(30)).await
                }
            })
            .await
            .unwrap();
            assert!(
                matches!(q.inspect("a",id).await.unwrap(),WorkDisposition::Unknown{operation_id} if operation_id==record.operation_id)
            );
            assert!(q.poll(&descriptor("new"), 1).await.unwrap().is_empty());
            let output = replacement
                .reconcile(&task.node, &task.context, &record.operation_id)
                .await
                .unwrap();
            replacement
                .confirm_resolution(&task.node, &task.context, &record.operation_id, &output)
                .await
                .unwrap();
            assert_eq!(output, OrchestrationValue::text("paid"));
        }
    }
}

#[tokio::test]
async fn late_heartbeat_rejected_on_cancel_revocation_fence_and_expiry() {
    for fault in ["cancel", "revoke", "fence", "expiry"] {
        let Some(base) = store().await else { return };
        let q = queue(&base, 5000).await;
        let task = scoped_item(&base, fault).await;
        let scope = PolicyScope::new(&base.namespace().application_id, "runtime", "a");
        let admin = PostgresCapabilityAuthority::new(base.pool().clone());
        admin
            .publish(&scope, 0, task.context.capabilities.policy.clone())
            .await
            .unwrap();
        let mut routing = route(1);
        routing.operation_id = Some(HeartbeatActivity::operation_id(&task.context));
        q.enqueue(&task, &routing).await.unwrap();
        let claim = q.poll(&descriptor("remote"), 1).await.unwrap().remove(0);
        let key = HeartbeatActivity::key(&claim.context);
        let bound = q.activity_store("remote", &claim).unwrap();
        let db = tenant_store(&base, "a", fault);
        let stop = CancellationHandle::new();
        let work = q.execute_claim(
            "remote",
            &claim,
            handler(Arc::new(bound.clone())),
            &DefaultExecutionDispatcher,
            &stop,
        );
        tokio::pin!(work);
        // Suspend the real executor once the initial heartbeat has committed.
        let observed = async {
            loop {
                if let Some(r) = db.load_activity(&key).await.unwrap() {
                    if r.heartbeat_count > 0 {
                        break r;
                    }
                }
                sleep(Duration::from_millis(5)).await;
            }
        };
        let old = tokio::select! {
            result=&mut work=>panic!("early completion {result:?}"),
            saved=observed=>saved,
            _=sleep(Duration::from_secs(3))=>panic!("no heartbeat"),
        };
        assert!(q
            .activity_store("wrong", &claim)
            .unwrap()
            .load_activity(&key)
            .await
            .is_err());
        let mut other = key.clone();
        other.tenant_id = "other".into();
        assert!(bound.load_activity(&other).await.is_err());
        let mut altered = claim.clone();
        altered.context.input = OrchestrationValue::text("changed");
        assert!(q
            .activity_store("remote", &altered)
            .unwrap()
            .load_activity(&key)
            .await
            .is_err());
        match fault {
            "cancel" => {
                sqlx::query("insert into orchestration_run_commands (application_id,runtime_id,tenant_id,command_id,run_id,flow_id,flow_version,expected_version,intent,signal)
                    values($1,'runtime','a','stop',$2,'flow','1',2,'','cancel')")
                    .bind(&scope.application).bind(fault).execute(base.pool()).await.unwrap();
            }
            "revoke" => {
                admin.publish(&scope, 1, None).await.unwrap();
            }
            "fence" | "expiry" => {
                let changed=sqlx::query("update orchestration_work set fence=fence+$3,expires=case when $3=0 then 0 else expires end where application_id=$1 and work_id=$2")
                    .bind(&scope.application).bind(fault).bind(i64::from(fault=="fence")).execute(base.pool()).await.unwrap();
                assert_eq!(changed.rows_affected(), 1);
            }
            _ => unreachable!(),
        }
        let result = bound
            .update_activity(
                &key,
                old.revision,
                ActivityUpdate::Heartbeat(OrchestrationValue::Integer(99)),
            )
            .await;
        if fault == "cancel" {
            assert_eq!(result, Err(ActivityError::Cancelled))
        } else {
            assert_eq!(result, Err(ActivityError::Conflict))
        }
        assert!(bound
            .update_activity(
                &key,
                old.revision,
                ActivityUpdate::Finish(ActivityStatus::Unknown)
            )
            .await
            .is_err());
        assert_eq!(db.load_activity(&key).await.unwrap().unwrap(), old);
        stop.cancel();
        let _ = timeout(Duration::from_secs(2), work).await.unwrap();
    }
}

#[tokio::test]
async fn managed_factory_binds_each_concurrent_activity_to_its_own_claim() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 1000).await;
    for id in ["one", "two"] {
        enroll(&base, &q, id).await;
    }
    let stop = CancellationHandle::new();
    let worker = descriptor("remote");
    let service = q.serve_worker_with(
        &worker,
        |claim| Ok(handler(Arc::new(q.activity_store("remote", claim)?)) as Arc<dyn NodeExecutor>),
        &DefaultExecutionDispatcher,
        Default::default(),
        &stop,
    );
    let check = async {
        for id in ["one", "two"] {
            loop {
                if let WorkDisposition::Finished { result, .. } = q.inspect("a", id).await.unwrap()
                {
                    assert!(
                        matches!(result.outcome, NodeOutcome::Completed { .. }),
                        "{result:?}"
                    );
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        }
        stop.cancel();
    };
    let (report, ()) = timeout(Duration::from_secs(6), async {
        tokio::join!(service, check)
    })
    .await
    .unwrap();
    assert_eq!(report.unwrap().acknowledged, 2);
}

#[tokio::test]
async fn activity_expiry_while_waiting_on_run_fence_rolls_back_heartbeat() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 5000).await;
    let mut task = item(&base, "a", "blocked", None).await;
    let db = tenant_store(&base, "a", "blocked");
    let lease = db
        .acquire_run_lease("blocked", "controller", 10000)
        .await
        .unwrap();
    let mut cp = db.load("blocked").await.unwrap().unwrap();
    cp.fencing_token = lease.fencing_token;
    cp.checkpoint_version += 1;
    task.checkpoint_version = cp.checkpoint_version;
    db.compare_and_set_fenced("blocked", 1, lease.fencing_token, cp)
        .await
        .unwrap();
    let mut routing = route(1);
    routing.operation_id = Some(HeartbeatActivity::operation_id(&task.context));
    q.enqueue(&task, &routing).await.unwrap();
    let claim = q.poll(&descriptor("remote"), 1).await.unwrap().remove(0);
    let key = HeartbeatActivity::key(&claim.context);
    let bound = q.activity_store("remote", &claim).unwrap();
    let stop = CancellationHandle::new();
    let work = q.execute_claim(
        "remote",
        &claim,
        handler(Arc::new(bound.clone())),
        &DefaultExecutionDispatcher,
        &stop,
    );
    tokio::pin!(work);
    let old = tokio::select! {
        result=&mut work=>panic!("early completion {result:?}"),
        saved=async{loop{
            if let Some(r)=db.load_activity(&key).await.unwrap(){
                if r.heartbeat_count>0{break r}
            }
            sleep(Duration::from_millis(5)).await;
        }}=>saved,
        _=sleep(Duration::from_secs(3))=>panic!("no heartbeat"),
    };
    let mut tx = db.pool().begin().await.unwrap();
    sqlx::query(
        "select 1 from orchestration_leases where application_id=$1 and lease_key=$2 for update",
    )
    .bind(&db.namespace().application_id)
    .bind(&lease.key)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let release = async {
        sleep(Duration::from_millis(480)).await;
        tx.rollback().await.unwrap();
    };
    let (result, ()) = tokio::join!(
        bound.update_activity(
            &key,
            old.revision,
            ActivityUpdate::Heartbeat(OrchestrationValue::Integer(77))
        ),
        release
    );
    assert!(
        matches!(result, Err(ActivityError::Expired)),
        "late heartbeat committed: {result:?}"
    );
    assert_eq!(db.load_activity(&key).await.unwrap().unwrap(), old);
    stop.cancel();
    let _ = timeout(Duration::from_secs(2), work).await.unwrap();
}
