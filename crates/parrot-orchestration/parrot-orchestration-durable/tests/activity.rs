use async_trait::async_trait;
use parrot_orchestration_core::{
    BudgetSnapshot, FlowDefinition, NodeContext, NodeSpec, OrchestrationValue as Value,
    SchemaDescriptor, SchemaKind, SchemaSource,
};
use parrot_orchestration_durable::{FileActivityStore, FileCheckpointStore};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, CheckpointStore, InlineRuntime, MemoryCheckpointStore,
    RunContextOverrides, RunResult, RuntimeError,
};
use parrot_workflow_core::ACTIVITY;
use parrot_workflow_runtime::{activity::*, workflow_registry};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Payment {
    dispatched: Mutex<Vec<String>>,
    queried: Mutex<Vec<String>>,
    key: Mutex<Option<ActivityKey>>,
}

#[async_trait]
impl LongActivity for Payment {
    async fn run(
        &self,
        _: &NodeSpec,
        ctx: &NodeContext,
        activity: &mut ActivityContext<'_>,
    ) -> Result<Value, ActivityError> {
        assert_eq!(activity.run_id(), ctx.run_id);
        assert_eq!(activity.activity_id(), "charge");
        *self.key.lock().unwrap() = Some(HeartbeatActivity::key(ctx));
        self.dispatched
            .lock()
            .unwrap()
            .push(activity.operation_id().into());
        activity.heartbeat(Value::Integer(1)).await?;
        match ctx.run_id.as_str() {
            "stall" | "cancel" => std::future::pending().await,
            "progress" => {
                for i in 2..=5 {
                    tokio::time::sleep(Duration::from_millis(85)).await;
                    activity.heartbeat(Value::Integer(i)).await?;
                }
            }
            "retry" if ctx.attempt == 1 => {
                return Err(ActivityError::Failed {
                    code: "busy".into(),
                    retryable: true,
                })
            }
            "lost" => return Err(ActivityError::Unknown),
            _ => {}
        }
        Ok(Value::text("paid"))
    }

    async fn reconcile(&self, _: &ActivityKey, id: &str) -> Result<Value, ActivityError> {
        self.queried.lock().unwrap().push(id.into());
        Ok(Value::text("paid"))
    }
}

fn runtime(
    store: Arc<dyn ActivityStore>,
    handler: Arc<Payment>,
    worker: &str,
    ttl: u64,
    effect: ActivityEffect,
) -> (InlineRuntime, Arc<HeartbeatActivity>) {
    let activity = Arc::new(HeartbeatActivity::new(store, handler, worker, ttl, effect).unwrap());
    let schema = SchemaDescriptor {
        id: "text".into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Text,
    };
    let node = NodeSpec {
        id: "charge".into(),
        kind: ACTIVITY.into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        config: Value::Null,
        execution: Default::default(),
        timeout_ms: None,
        max_attempts: 3,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    };
    let flow = FlowDefinition {
        id: "orders".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![node],
        transitions: vec![],
        policies: Default::default(),
    };
    (
        InlineRuntime::new(
            "billing",
            "shared",
            flow,
            workflow_registry(activity.clone()),
        )
        .unwrap(),
        activity,
    )
}

async fn run(
    rt: &InlineRuntime,
    cp: Arc<dyn CheckpointStore>,
    run: &str,
    cancel: &CancellationHandle,
) -> Result<RunResult, RuntimeError> {
    rt.run_with_cancel_and_budget_context_and_checkpoint(
        run,
        Value::text("open"),
        cancel,
        false,
        BudgetSnapshot::new(20, 30_000),
        RunContextOverrides {
            tenant_id: "acme".into(),
            ..Default::default()
        },
        cp,
    )
    .await
}

#[tokio::test]
async fn registration_is_scoped_idempotent_and_survives_reopening() {
    use parrot_orchestration_durable::FileCompensationStack;
    use parrot_workflow_core::{CompensationEntry, CompensationStack, MemoryCompensationStack};
    let dir = tempfile::tempdir().unwrap();
    let key = ActivityKey {
        application_id: "orders".into(),
        runtime_id: "shared".into(),
        tenant_id: "acme".into(),
        run_id: "order".into(),
        flow_version: 1,
        activity_id: "payment".into(),
        step_id: "step1".into(),
    };
    let entry = CompensationEntry {
        source_activity_id: "payment".into(),
        compensation_node_id: "refund".into(),
        input: Value::text("paid"),
        completed_sequence: 1,
    };
    let memory = MemoryCompensationStack::default();
    let file = FileCompensationStack::new(dir.path());
    for stack in [&memory as &dyn CompensationStack, &file] {
        stack.push("order", entry.clone()).await.unwrap();
        assert!(!stack.registered(&key, &entry).await.unwrap());
        stack.register(key.clone(), entry.clone()).await.unwrap();
        stack.register(key.clone(), entry.clone()).await.unwrap();
        let mut wrong = key.clone();
        wrong.tenant_id = "other".into();
        assert!(!stack.registered(&wrong, &entry).await.unwrap());
        let mut forged = entry.clone();
        forged.input = Value::text("changed");
        assert!(stack.register(key.clone(), forged.clone()).await.is_err());
        assert!(!stack.registered(&key, &forged).await.unwrap());
    }
    let reopened = FileCompensationStack::new(dir.path());
    for stack in [&memory as &dyn CompensationStack, &reopened] {
        assert!(stack.registered(&key, &entry).await.unwrap());
        assert_eq!(stack.pop("order").await.unwrap().unwrap(), entry);
        assert!(!stack.registered(&key, &entry).await.unwrap());
        assert_eq!(stack.pop("order").await.unwrap().unwrap(), entry);
        assert_eq!(stack.pop("order").await.unwrap(), None);
    }
}

#[tokio::test]
async fn corrupted_file_receipt_cannot_be_replayed_or_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FileActivityStore::new(dir.path()));
    let payment = Arc::new(Payment::default());
    let (rt, _) = runtime(
        store.clone(),
        payment.clone(),
        "worker",
        5000,
        ActivityEffect::ExternalWrite,
    );
    run(
        &rt,
        Arc::new(MemoryCheckpointStore::default()),
        "damage",
        &CancellationHandle::new(),
    )
    .await
    .unwrap();
    let key = payment.key.lock().unwrap().clone().unwrap();
    let mut record = store.load_activity(&key).await.unwrap().unwrap();
    let ActivityStatus::Completed { output, .. } = &mut record.status else {
        panic!()
    };
    *output = Value::text("forged");
    let file = std::fs::read_dir(dir.path().join("workflow-activities"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "json"))
        .unwrap();
    std::fs::write(file, serde_json::to_vec(&record).unwrap()).unwrap();
    assert_eq!(store.load_activity(&key).await, Err(ActivityError::Invalid));
    assert_eq!(
        store
            .update_activity(&key, record.revision, ActivityUpdate::Expire)
            .await,
        Err(ActivityError::Invalid)
    );
}

#[tokio::test]
async fn application_heartbeats_extend_the_watchdog_and_persist_progress() {
    let payment = Arc::new(Payment::default());
    let store = Arc::new(MemoryActivityStore::default());
    let (rt, _) = runtime(
        store.clone(),
        payment.clone(),
        "w1",
        250,
        ActivityEffect::ExternalWrite,
    );
    let cp = Arc::new(MemoryCheckpointStore::default());
    let result = run(&rt, cp.clone(), "progress", &CancellationHandle::new())
        .await
        .unwrap();
    assert_eq!(result.output, Value::text("paid"));
    let key = payment.key.lock().unwrap().clone().unwrap();
    let saved = store.load_activity(&key).await.unwrap().unwrap();
    assert_eq!(saved.heartbeat_count, 5);
    assert_eq!(saved.details, Some(Value::Integer(5)));
    assert_eq!(saved.worker, "w1");
    assert_eq!(saved.revision, 7);
    assert!(matches!(saved.status, ActivityStatus::Completed { .. }));
    assert_eq!(
        cp.load("progress")
            .await
            .unwrap()
            .unwrap()
            .admission
            .unwrap()
            .budget
            .consumed_external_calls,
        1
    );
}

#[tokio::test]
async fn missed_heartbeat_requires_a_verified_result_and_never_redispatches() {
    let payment = Arc::new(Payment::default());
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(FileActivityStore::new(root.path()));
    let (rt, _) = runtime(
        store.clone(),
        payment.clone(),
        "w1",
        2_000,
        ActivityEffect::ExternalWrite,
    );
    let cp = Arc::new(FileCheckpointStore::new(root.path()));
    let cancel = CancellationHandle::new();
    let result = run(&rt, cp.clone(), "stall", &cancel).await;
    let Err(RuntimeError::Unknown { operation_id, .. }) = result else {
        panic!("{result:?}")
    };
    let checkpoint = cp.load("stall").await.unwrap().unwrap();
    let active = &checkpoint.active_nodes[0];
    let key = HeartbeatActivity::key(&active.context);
    let record = store.load_activity(&key).await.unwrap().unwrap();
    assert_eq!(record.status, ActivityStatus::Unknown);
    assert_eq!(record.details, Some(Value::Integer(1)));
    assert_eq!(record.revision, 3, "start, heartbeat, expiry");
    assert_eq!(record.operation_id, operation_id);
    let (new_rt, activity) = runtime(
        Arc::new(FileActivityStore::new(root.path())),
        payment.clone(),
        "w2",
        500,
        ActivityEffect::ExternalWrite,
    );
    let resolve = |output| {
        new_rt.resume_from_checkpoint_with_resolution(
            checkpoint.clone(),
            &operation_id,
            output,
            &cancel,
            false,
            cp.clone(),
        )
    };
    assert!(resolve(Value::text("paid")).await.is_err());
    assert!(activity
        .reconcile(&active.node, &active.context, "other")
        .await
        .is_err());
    assert_eq!(
        activity
            .reconcile(&active.node, &active.context, &operation_id)
            .await
            .unwrap(),
        Value::text("paid")
    );
    assert!(resolve(Value::text("forged")).await.is_err());
    assert_eq!(cp.load("stall").await.unwrap().unwrap(), checkpoint);
    assert_eq!(
        activity
            .reconcile(&active.node, &active.context, &operation_id)
            .await
            .unwrap(),
        Value::text("paid")
    );
    assert_eq!(
        resolve(Value::text("paid")).await.unwrap().output,
        Value::text("paid")
    );
    assert_eq!(payment.queried.lock().unwrap().len(), 1);
    assert_eq!(payment.dispatched.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn only_a_confirmed_repeatable_failure_advances_the_attempt() {
    for (effect, count) in [
        (ActivityEffect::Idempotent, 2),
        (ActivityEffect::ExternalWrite, 1),
    ] {
        let payment = Arc::new(Payment::default());
        let store = Arc::new(MemoryActivityStore::default());
        let cp = Arc::new(MemoryCheckpointStore::default());
        let (rt, _) = runtime(store.clone(), payment.clone(), "w1", 2000, effect);
        let result = run(&rt, cp.clone(), "retry", &CancellationHandle::new()).await;
        assert_eq!(result.is_ok(), count == 2, "{result:?}");
        let ids = payment.dispatched.lock().unwrap().clone();
        assert_eq!(ids.len(), count);
        assert!(ids.iter().all(|id| id == &ids[0]));
        let key = payment.key.lock().unwrap().clone().unwrap();
        let record = store.load_activity(&key).await.unwrap().unwrap();
        assert_eq!(record.attempt, count as u32);
        assert_eq!(
            cp.load("retry")
                .await
                .unwrap()
                .unwrap()
                .admission
                .unwrap()
                .budget
                .consumed_external_calls,
            count as u32
        );
    }
}

#[tokio::test]
async fn cancelling_an_active_payment_retains_its_operation_id() {
    let payment = Arc::new(Payment::default());
    let store = Arc::new(MemoryActivityStore::default());
    let cp = Arc::new(MemoryCheckpointStore::default());
    let (rt, _) = runtime(
        store.clone(),
        payment.clone(),
        "w1",
        5000,
        ActivityEffect::ExternalWrite,
    );
    let cancel = CancellationHandle::new();
    let interrupt = async {
        while payment.dispatched.lock().unwrap().is_empty() {
            tokio::task::yield_now().await
        }
        cancel.cancel();
    };
    let (result, _) = tokio::join!(
        run(&rt, cp.clone(), "cancel", &cancel),
        tokio::time::timeout(Duration::from_secs(1), interrupt)
    );
    assert!(
        matches!(result,Err(RuntimeError::Unknown{operation_id,..}) if operation_id==payment.dispatched.lock().unwrap()[0])
    );
    assert!(matches!(
        cp.load("cancel").await.unwrap().unwrap().status,
        CheckpointStatus::Unknown { .. }
    ));
}

struct ExitAfterRecord(FileActivityStore);

#[async_trait]
impl ActivityStore for ExitAfterRecord {
    async fn load_activity(
        &self,
        k: &ActivityKey,
    ) -> Result<Option<ActivityRecord>, ActivityError> {
        self.0.load_activity(k).await
    }
    async fn update_activity(
        &self,
        k: &ActivityKey,
        v: u64,
        command: ActivityUpdate,
    ) -> Result<ActivityRecord, ActivityError> {
        let record = self.0.update_activity(k, v, command).await?;
        if k.run_id == "interrupted" && record.heartbeat_count == 1 {
            std::process::exit(74)
        }
        if matches!(record.status, ActivityStatus::Completed { .. }) {
            std::process::exit(75)
        }
        Ok(record)
    }
}

#[tokio::test]
async fn process_exit_after_heartbeat_or_terminal_receipt_never_reexecutes_payment() {
    const DIR: &str = "PARROT_ACTIVITY_EXIT_DIR";
    const PHASE: &str = "PARROT_ACTIVITY_EXIT_PHASE";
    if let Some(dir) = std::env::var_os(DIR) {
        let phase = std::env::var(PHASE).unwrap();
        let (rt, _) = runtime(
            Arc::new(ExitAfterRecord(FileActivityStore::new(&dir))),
            Arc::new(Payment::default()),
            "first",
            1250,
            ActivityEffect::ExternalWrite,
        );
        let result = run(
            &rt,
            Arc::new(FileCheckpointStore::new(dir)),
            &phase,
            &CancellationHandle::new(),
        )
        .await;
        panic!("unexpected result before simulated crash: {result:?}");
    }
    for (phase, code) in [("interrupted", 74), ("confirmed", 75)] {
        let dir = tempfile::tempdir().unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process_exit_after_heartbeat_or_terminal_receipt_never_reexecutes_payment",
                "--nocapture",
            ])
            .env(DIR, dir.path())
            .env(PHASE, phase)
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(code),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        let store = Arc::new(FileActivityStore::new(dir.path()));
        let cp = Arc::new(FileCheckpointStore::new(dir.path()));
        let before = cp.load(phase).await.unwrap().unwrap();
        assert!(matches!(before.status, CheckpointStatus::InFlight { .. }));
        let key = HeartbeatActivity::key(&before.active_nodes[0].context);
        let saved = store.load_activity(&key).await.unwrap().unwrap();
        assert_eq!(saved.heartbeat_count, 1);
        let payment = Arc::new(Payment::default());
        let (rt, activity) = runtime(
            store.clone(),
            payment.clone(),
            "second",
            1250,
            ActivityEffect::ExternalWrite,
        );
        let cancel = CancellationHandle::new();
        if code == 74 {
            let end = std::time::UNIX_EPOCH + Duration::from_millis(saved.expires_unix_ms);
            tokio::time::sleep(
                end.duration_since(std::time::SystemTime::now())
                    .unwrap_or_default()
                    + Duration::from_millis(5),
            )
            .await;
            let result = rt
                .resume_from_checkpoint(before, &cancel, false, cp.clone())
                .await;
            assert!(
                matches!(result,Err(RuntimeError::Unknown{operation_id,..}) if operation_id==saved.operation_id)
            );
            let unresolved = cp.load(phase).await.unwrap().unwrap();
            let active = &unresolved.active_nodes[0];
            let output = activity
                .reconcile(&active.node, &active.context, &saved.operation_id)
                .await
                .unwrap();
            rt.resume_from_checkpoint_with_resolution(
                unresolved,
                &saved.operation_id,
                output,
                &cancel,
                false,
                cp.clone(),
            )
            .await
            .unwrap();
            assert_eq!(payment.queried.lock().unwrap().len(), 1);
        } else {
            rt.resume_from_checkpoint(before, &cancel, false, cp.clone())
                .await
                .unwrap();
            assert!(payment.queried.lock().unwrap().is_empty());
        }
        let after = cp.load(phase).await.unwrap().unwrap();
        assert!(after.completed);
        assert_eq!(after.output, Some(Value::text("paid")));
        assert!(payment.dispatched.lock().unwrap().is_empty());
        assert!(store
            .update_activity(&key, saved.revision, ActivityUpdate::Heartbeat(Value::Null))
            .await
            .is_err());
    }
}

#[test]
fn heartbeat_limits_expiry_and_deadline_fencing() {
    let key = ActivityKey {
        application_id: "a".into(),
        runtime_id: "r".into(),
        tenant_id: "tenant".into(),
        run_id: "run".into(),
        flow_version: 1,
        activity_id: "activity".into(),
        step_id: "step".into(),
    };
    let record = ActivityRecord::transition(
        &key,
        None,
        0,
        ActivityUpdate::Start {
            operation_id: "op".into(),
            input_digest: [0; 32],
            worker: "worker".into(),
            effect: ActivityEffect::ExternalWrite,
            attempt: 1,
            deadline_unix_ms: 200,
            heartbeat_timeout_ms: 80,
        },
        100,
    )
    .unwrap();
    assert_eq!(record.expires_unix_ms, 180);
    let invalid_completion = ActivityUpdate::Finish(ActivityStatus::Completed {
        output: Value::text("paid"),
        output_digest: [0; 32],
    });
    assert_eq!(
        ActivityRecord::transition(&key, Some(record.clone()), 1, invalid_completion, 101),
        Err(ActivityError::Invalid)
    );
    let mut damaged = record.clone();
    damaged.expires_unix_ms = 201;
    assert!(ActivityRecord::transition(
        &key,
        Some(damaged),
        1,
        ActivityUpdate::Heartbeat(Value::Null),
        102
    )
    .is_err());
    let beat = |v, t| {
        ActivityRecord::transition(
            &key,
            Some(record.clone()),
            1,
            ActivityUpdate::Heartbeat(v),
            t,
        )
    };
    assert_eq!(
        beat(Value::text("x".repeat(65537)), 105),
        Err(ActivityError::Invalid)
    );
    assert_eq!(
        beat(Value::Number(f64::NAN), 105),
        Err(ActivityError::Invalid)
    );
    assert_eq!(beat(Value::Null, 99), Err(ActivityError::Conflict));
    assert_eq!(beat(Value::Null, 180), Err(ActivityError::Expired));
    let extended = beat(Value::Null, 170).unwrap();
    assert_eq!(extended.expires_unix_ms, 200);
    assert_eq!(
        ActivityRecord::transition(
            &key,
            Some(extended),
            2,
            ActivityUpdate::Finish(ActivityStatus::Completed {
                output: Value::Null,
                output_digest: [0; 32]
            }),
            200
        ),
        Err(ActivityError::Expired)
    );
}

#[tokio::test]
async fn process_exit_during_backoff_preserves_operation_and_due_time() {
    use parrot_orchestration_core::{NodeRetryPolicy, SideEffectClass};
    use parrot_orchestration_runtime::ActiveNodeOutcome;
    const DIR: &str = "PARROT_BACKOFF_CRASH_DIR";
    let root = tempfile::tempdir().unwrap();
    let child_dir = std::env::var_os(DIR);
    let dir = child_dir
        .as_deref()
        .map(std::path::Path::new)
        .unwrap_or(root.path());
    let payment = Arc::new(Payment::default());
    let store = Arc::new(FileActivityStore::new(dir));
    let cp = Arc::new(FileCheckpointStore::new(dir));
    let (base, activity) = runtime(
        store.clone(),
        payment.clone(),
        "local",
        5000,
        ActivityEffect::Idempotent,
    );
    let mut flow = base.flow().clone();
    flow.nodes[0] = flow.nodes[0]
        .clone()
        .with_retry_policy(NodeRetryPolicy {
            effect: Some(SideEffectClass::Idempotent),
            retry_budget: Some(1),
            ..NodeRetryPolicy::fixed(500)
        })
        .unwrap();
    let rt = InlineRuntime::new("billing", "shared", flow, workflow_registry(activity)).unwrap();
    let cancel = CancellationHandle::new();
    if child_dir.is_some() {
        let crash = async {
            loop {
                if let Some(saved) = cp.load("retry").await.unwrap() {
                    if saved
                        .active_nodes
                        .iter()
                        .any(|n| matches!(n.outcome, ActiveNodeOutcome::RetryScheduled { .. }))
                    {
                        std::process::exit(76);
                    }
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            _=crash=>unreachable!(),
            result=run(&rt,cp.clone(),"retry",&cancel)=>panic!("missed backoff {result:?}"),
        }
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "process_exit_during_backoff_preserves_operation_and_due_time",
            "--nocapture",
        ])
        .env(DIR, dir)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(76),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let saved = cp.load("retry").await.unwrap().unwrap();
    assert_eq!(
        saved
            .admission
            .as_ref()
            .unwrap()
            .budget
            .consumed_external_calls,
        1
    );
    let active = &saved.active_nodes[0];
    let key = HeartbeatActivity::key(&active.context);
    let first = store.load_activity(&key).await.unwrap().unwrap();
    struct ChangedOperation(std::sync::atomic::AtomicBool);
    #[async_trait]
    impl parrot_orchestration_runtime::NodeExecutor for ChangedOperation {
        fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
            Some("different-payment-after-restart".into())
        }
        async fn execute(
            &self,
            _: &NodeSpec,
            ctx: NodeContext,
        ) -> Result<parrot_orchestration_core::NodeOutcome, parrot_orchestration_runtime::NodeError>
        {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(parrot_orchestration_core::NodeOutcome::Completed {
                output: ctx.input,
                state_patch: None,
            })
        }
    }
    let changed = Arc::new(ChangedOperation(false.into()));
    let replacement = InlineRuntime::new(
        "billing",
        "shared",
        rt.flow().clone(),
        workflow_registry(changed.clone()),
    )
    .unwrap();
    let rejected = replacement
        .resume_from_checkpoint(saved.clone(), &cancel, false, cp.clone())
        .await;
    assert!(
        !changed.0.load(std::sync::atomic::Ordering::SeqCst),
        "redispatched payment under another key: {rejected:?}"
    );
    assert!(
        matches!(rejected,Err(RuntimeError::Unknown{operation_id,..}) if operation_id==first.operation_id)
    );
    assert_eq!(cp.load("retry").await.unwrap().unwrap(), saved);
    let ActiveNodeOutcome::RetryScheduled { due_unix_ms, .. } = active.outcome else {
        panic!()
    };
    let result = rt
        .resume_from_checkpoint(saved, &cancel, false, cp.clone())
        .await
        .unwrap();
    assert_eq!(result.output, Value::text("paid"));
    let final_record = store.load_activity(&key).await.unwrap().unwrap();
    assert_eq!(final_record.attempt, 2);
    assert!(final_record.last_heartbeat_unix_ms >= due_unix_ms);
    assert_eq!(
        payment.dispatched.lock().unwrap().as_slice(),
        [first.operation_id]
    );
    assert_eq!(
        cp.load("retry")
            .await
            .unwrap()
            .unwrap()
            .admission
            .unwrap()
            .budget
            .consumed_external_calls,
        2
    );
}
