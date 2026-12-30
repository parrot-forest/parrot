use super::*;
#[cfg(feature = "workflow")]
#[path = "worker_activity.rs"]
mod activity_claim;
#[path = "worker_inspection.rs"]
mod inspection;
#[path = "worker_shutdown.rs"]
mod shutdown;
use parrot_orchestration_core::{
    BudgetSnapshot, ExecutionProfile, NodeContext, NodeOutcome, NodeSpec, SchemaDescriptor,
    SchemaKind,
};
use parrot_orchestration_durable::postgres::{
    DispatchPolicy, PostgresWorkerQueue, WorkDisposition, WorkRouting,
};
use parrot_orchestration_runtime::{
    ActiveNode, ActiveNodeOutcome, WorkItem, WorkResult, WorkerDescriptor, WorkerError, WorkerQueue,
};

pub(super) fn descriptor(worker: &str) -> WorkerDescriptor {
    WorkerDescriptor {
        worker_id: worker.into(),
        runtime_ids: BTreeSet::from(["runtime".into()]),
        node_kinds: BTreeSet::from(["work".into()]),
        resource_classes: BTreeSet::from(["cpu".into()]),
        max_concurrency: 8,
        version: "1".into(),
    }
}

pub(super) async fn queue(base: &PostgresAtomicDurableStore, ms: u32) -> PostgresWorkerQueue {
    PostgresWorkerQueue::open(
        base.pool().clone(),
        &base.namespace().application_id,
        "runtime",
        DispatchPolicy {
            capacity: 6,
            lease_ms: ms,
            weights: BTreeMap::from([("a".into(), 2)]),
        },
    )
    .await
    .unwrap()
}

fn route(priority: i32) -> WorkRouting {
    WorkRouting {
        resource: "cpu".into(),
        priority,
        operation_id: None,
    }
}

#[tokio::test]
async fn inspection_tenant_client_tracks_two_runs_and_disconnects() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 30000).await;
    let shared = Arc::new(tenant_store(&base, "a", ""));
    let first = tenant_store(&base, "a", "first");
    let second = tenant_store(&base, "a", "second");
    for (id, priority) in [("first", 1), ("second", 2)] {
        q.enqueue(&item(&base, "a", id, None).await, &route(priority))
            .await
            .unwrap();
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serve = |listener| {
        let service = StoreBackedDurableService::new(shared.clone(), shared.namespace().clone());
        tokio::spawn(serve_tcp(listener, Arc::new(service)))
    };
    let server = serve(listener);
    let transport = Arc::new(TcpDurableServiceTransport::new(addr.to_string()));
    let client = DurableServiceClient::new(transport.clone(), shared.namespace().clone())
        .with_dispatch_inspection();
    let fixed =
        DurableServiceClient::new(transport, first.namespace().clone()).with_dispatch_inspection();
    let inspect = || client.inspect_dispatch(first.namespace(), 1, 0);
    assert_eq!(inspect().await.unwrap().queue_position, Some(2));
    assert_eq!(
        client
            .inspect_dispatch(second.namespace(), 1, 0)
            .await
            .unwrap()
            .queue_position,
        Some(1)
    );
    assert!(fixed
        .inspect_dispatch(second.namespace(), 1, 0)
        .await
        .is_err());
    assert!(client
        .inspect_dispatch(shared.namespace(), 1, 0)
        .await
        .is_err());
    assert!(client
        .inspect_dispatch(first.namespace(), 2, 0)
        .await
        .is_err());
    assert!(client
        .inspect_dispatch(first.namespace(), 1, 1)
        .await
        .is_err());
    server.abort();
    let _ = server.await;
    for scope in [
        DurableNamespace::new("wrong", "runtime", "a", "first"),
        DurableNamespace::new(&shared.namespace().application_id, "wrong", "a", "first"),
        DurableNamespace::new(&shared.namespace().application_id, "runtime", "b", "first"),
        DurableNamespace::new(&shared.namespace().application_id, "runtime", "a", " "),
    ] {
        assert!(matches!(
            client.inspect_dispatch(&scope, 1, 0).await,
            Err(DurableError::Conflict)
        ));
    }
    assert!(matches!(inspect().await, Err(DurableError::Unknown { .. })));
    let claimed = q.poll(&descriptor("worker"), 1).await.unwrap();
    assert_eq!(claimed[0].work_id, "second");
    let lease = first
        .acquire_run_lease("first", "replacement", 30000)
        .await
        .unwrap();
    let server = serve(tokio::net::TcpListener::bind(addr).await.unwrap());
    let fresh = inspect().await.unwrap();
    assert_eq!(fresh.queue_position, Some(1));
    assert_eq!(fresh.lease.unwrap().fencing_token, lease.fencing_token);
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn inspection_tracks_tenant_queue_and_live_run_lease_over_tcp() {
    use parrot_orchestration_core::FlowDefinition;
    use parrot_orchestration_runtime::{
        InlineRuntime, MemoryControlPlane, NodeRegistry, OrchestrationControlPlane,
    };
    let Some(base) = store().await else { return };
    let q = queue(&base, 30000).await;
    let work = item(&base, "a", "inspect", None).await;
    let high = item(&base, "a", "urgent", None).await;
    let other = item(&base, "b", "private", None).await;
    q.enqueue(&work, &route(1)).await.unwrap();
    q.enqueue(&high, &route(5)).await.unwrap();
    q.enqueue(&other, &route(10)).await.unwrap();
    let db = Arc::new(tenant_store(&base, "a", "inspect"));
    let shared = tenant_store(&base, "a", "");
    let ns = db.namespace().clone();
    let schema = work.node.input_schema.clone();
    let runtime = InlineRuntime::new(
        &ns.application_id,
        "runtime",
        FlowDefinition {
            id: "flow".into(),
            version: 1,
            input_schema: schema.clone(),
            state_schema: schema.clone(),
            output_schema: schema,
            nodes: vec![work.node],
            transitions: vec![],
            policies: Default::default(),
        },
        NodeRegistry::default(),
    )
    .unwrap();
    let direct = MemoryControlPlane::new(runtime.clone()).with_checkpoint_store(db.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport = Arc::new(TcpDurableServiceTransport::new(
        listener.local_addr().unwrap().to_string(),
    ));
    let service = StoreBackedDurableService::new(db.clone(), ns.clone());
    let server = tokio::spawn(serve_tcp(listener, Arc::new(service)));
    let client = DurableServiceClient::new(transport, ns.clone());
    assert_eq!(
        client
            .inspect_dispatch(&ns, 1, 0)
            .await
            .unwrap()
            .queue_position,
        None
    );
    let client = Arc::new(client.with_dispatch_inspection());
    let remote = MemoryControlPlane::new(runtime).with_checkpoint_store(client.clone());
    assert!(remote.inspect("b", "inspect").await.is_err());
    assert!(client.inspect_dispatch(&ns, 2, 0).await.is_err());
    assert!(client.inspect_dispatch(&ns, 1, 1).await.is_err());
    let mut wrong = ns.clone();
    wrong.tenant_id = "b".into();
    assert!(db.inspect_dispatch(&wrong, 1, 0).await.is_err());
    assert!(shared.inspect_dispatch(&wrong, 1, 0).await.is_err());
    let mut wrong = ns.clone();
    wrong.application_id.push_str("-other");
    assert!(shared.inspect_dispatch(&wrong, 1, 0).await.is_err());
    let mut wrong = ns.clone();
    wrong.runtime_id.push_str("-other");
    assert!(shared.inspect_dispatch(&wrong, 1, 0).await.is_err());
    assert!(shared
        .inspect_dispatch(shared.namespace(), 1, 0)
        .await
        .is_err());
    assert!(shared.inspect_dispatch(&ns, 2, 0).await.is_err());
    assert!(shared.inspect_dispatch(&ns, 1, 1).await.is_err());
    let mut urgent = ns.clone();
    urgent.run_id = "urgent".into();
    assert!(db.inspect_dispatch(&urgent, 1, 0).await.is_err());
    assert_eq!(
        shared
            .inspect_dispatch(&urgent, 1, 0)
            .await
            .unwrap()
            .queue_position,
        Some(1)
    );
    assert_eq!(
        shared
            .inspect_dispatch(&ns, 1, 0)
            .await
            .unwrap()
            .queue_position,
        Some(2)
    );
    let view = direct.inspect("a", "inspect").await.unwrap();
    assert_eq!(view.queue_position, Some(2));
    assert_eq!(view.lease, None);
    assert_eq!(view, remote.inspect("a", "inspect").await.unwrap());
    let first = db
        .acquire_run_lease("inspect", "first", 30000)
        .await
        .unwrap();
    let view = remote.inspect("a", "inspect").await.unwrap();
    assert_eq!(
        shared.inspect_dispatch(&ns, 1, 0).await.unwrap().lease,
        view.lease
    );
    assert_eq!(view.lease.as_ref().unwrap().owner, "first");
    assert_eq!(view.lease.unwrap().fencing_token, first.fencing_token);
    db.release_fenced(&first).await.unwrap();
    assert!(remote
        .inspect("a", "inspect")
        .await
        .unwrap()
        .lease
        .is_none());
    let second = db
        .acquire_run_lease("inspect", "second", 30000)
        .await
        .unwrap();
    let claimed = q.poll(&descriptor("worker"), 1).await.unwrap();
    assert_eq!(claimed[0].work_id, "urgent");
    let view = remote.inspect("a", "inspect").await.unwrap();
    assert_eq!(view.queue_position, Some(1));
    assert_eq!(view.lease.unwrap().fencing_token, second.fencing_token);
    q.poll(&descriptor("worker"), 5).await.unwrap();
    assert_eq!(
        direct.inspect("a", "inspect").await.unwrap().queue_position,
        None
    );
    sqlx::query("update orchestration_leases set expires_unix_ms=1 where application_id=$1 and owner='second'")
        .bind(&ns.application_id).execute(db.pool()).await.unwrap();
    assert!(remote
        .inspect("a", "inspect")
        .await
        .unwrap()
        .lease
        .is_none());
    server.abort();
    let _ = server.await;
}

fn tenant_store(
    base: &PostgresAtomicDurableStore,
    tenant: &str,
    id: &str,
) -> PostgresAtomicDurableStore {
    PostgresAtomicDurableStore::new(
        base.pool().clone(),
        DurableNamespace::new(&base.namespace().application_id, "runtime", tenant, id),
    )
}

fn work_node() -> NodeSpec {
    let schema = SchemaDescriptor::native("text", 1, SchemaKind::Text).unwrap();
    NodeSpec {
        id: "node".into(),
        kind: "work".into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema,
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    }
}

async fn item(
    base: &PostgresAtomicDurableStore,
    tenant: &str,
    id: &str,
    deadline: Option<u64>,
) -> WorkItem {
    let store = tenant_store(base, tenant, id);
    let node = work_node();
    let ctx = NodeContext {
        application_id: store.namespace().application_id.clone(),
        runtime_id: "runtime".into(),
        tenant_id: tenant.into(),
        run_id: id.into(),
        flow_version: 1,
        step_id: "step".into(),
        node_id: "node".into(),
        attempt: 1,
        state: RunState::new(OrchestrationValue::text("state")),
        input: OrchestrationValue::text("input"),
        metadata: Default::default(),
        trace: Default::default(),
        capabilities: Default::default(),
        budget: BudgetSnapshot::new(20, 60000),
        deadline_unix_ms: deadline,
    };
    let mut cp = checkpoint(id, 1, 0);
    cp.status = CheckpointStatus::InFlight {
        node_ids: vec![node.id.clone()],
    };
    cp.active_nodes = vec![ActiveNode {
        node: node.clone(),
        context: ctx.clone(),
        outcome: ActiveNodeOutcome::InFlight,
    }];
    store.save(cp).await.unwrap();
    WorkItem {
        work_id: id.into(),
        tenant_id: tenant.into(),
        run_id: id.into(),
        checkpoint_version: 1,
        node,
        context: ctx,
        fencing_token: 0,
        lease_expires_unix_ms: 0,
    }
}

fn done(item: &WorkItem) -> WorkResult {
    WorkResult {
        work_id: item.work_id.clone(),
        run_id: item.run_id.clone(),
        expected_checkpoint_version: item.checkpoint_version,
        fencing_token: item.fencing_token,
        outcome: NodeOutcome::Completed {
            output: OrchestrationValue::text("done"),
            state_patch: None,
        },
        events: vec![OrchestrationEvent {
            node_id: Some(item.node.id.clone()),
            step_id: Some(item.context.step_id.clone()),
            ..event(&item.run_id, "finish")
        }],
        usage: Default::default(),
    }
}

#[tokio::test]
async fn worker_fairness_survives_reopen_and_honours_deadline_priority_capacity() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 60000).await;
    let now: i64 =
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .fetch_one(base.pool())
            .await
            .unwrap();
    for (tenant, id, p, ms) in [
        ("a", "slow", 1, 50000),
        ("a", "fast", 1, 30000),
        ("a", "priority", 5, 50000),
        ("a", "last", 0, 10000),
        ("b", "b1", 0, 30000),
        ("b", "b2", 0, 30000),
    ] {
        let task = item(&base, tenant, id, Some(now as u64 + ms)).await;
        q.enqueue(&task, &route(p)).await.unwrap();
        q.enqueue(&task, &route(p)).await.unwrap();
        assert!(q.enqueue(&task, &route(p + 1)).await.is_err());
    }
    assert!(q
        .enqueue(&item(&base, "c", "overflow", None).await, &route(0))
        .await
        .is_err());
    let mut d = descriptor("reader");
    assert!(q.poll(&d, 0).await.unwrap().is_empty());
    d.resource_classes = BTreeSet::from(["gpu".into()]);
    assert!(q.poll(&d, 10).await.unwrap().is_empty());
    let mut d = descriptor("reader");
    d.max_concurrency = 2;
    assert_eq!(q.poll(&d, 1).await.unwrap()[0].work_id, "priority");
    let metrics = parrot_orchestration_runtime::metrics::Metrics::default();
    q.sample_metrics(&metrics).await.unwrap();
    assert!(metrics
        .prometheus()
        .contains("orchestration_queue_depth 5\n"));
    let other = queue(&base, 60000).await;
    let items = other.poll(&d, 20).await.unwrap();
    assert_eq!(items.len(), 1);
    other.sample_metrics(&metrics).await.unwrap();
    assert!(metrics
        .prometheus()
        .contains("orchestration_active_workers 1\n"));
    assert!(metrics
        .prometheus()
        .contains("orchestration_queue_depth 4\n"));
    assert_eq!(items[0].work_id, "fast");
    assert_eq!(
        items[0].lease_expires_unix_ms,
        items[0].context.deadline_unix_ms.unwrap()
    );
    assert!(q.poll(&d, 1).await.unwrap().is_empty());
    let rest = other.poll(&descriptor("next"), 10).await.unwrap();
    assert_eq!(
        rest.iter().map(|w| w.work_id.as_str()).collect::<Vec<_>>(),
        ["b1", "slow", "last", "b2"]
    );
}

#[tokio::test]
async fn worker_fences_claim_race_and_records_exactly_one_result() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 10000).await;
    let other = queue(&base, 10000).await;
    let item = item(&base, "a", "one", None).await;
    let mut forged = item.clone();
    forged.context.input = OrchestrationValue::Null;
    assert!(q.enqueue(&forged, &route(0)).await.is_err());
    q.enqueue(&item, &route(0)).await.unwrap();
    let (a, b) = (descriptor("a"), descriptor("b"));
    let (x, y) = tokio::join!(q.poll(&a, 1), other.poll(&b, 1));
    let mut all = x.unwrap();
    all.extend(y.unwrap());
    assert_eq!(all.len(), 1);
    let token = all[0].fencing_token;
    q.nack("one", token, "busy".into()).await.unwrap();
    q.set_draining("a", true).await.unwrap();
    assert!(other.poll(&a, 1).await.unwrap().is_empty());
    let current = other.poll(&b, 1).await.unwrap().remove(0);
    assert!(current.fencing_token > token);
    assert!(q.ack("one", token).await.is_err());
    let renewed = q.renew("one", current.fencing_token, 10000).await.unwrap();
    assert!(renewed.lease_expires_unix_ms >= current.lease_expires_unix_ms);
    let result = done(&current);
    assert!(q.finish("a", &result).await.is_err());
    assert!(q.finish("b", &done(&all[0])).await.is_err());
    let mut forged = result.clone();
    forged.events[0].run_id = "elsewhere".into();
    assert!(q.finish("b", &forged).await.is_err());
    q.finish("b", &result).await.unwrap();
    other.finish("b", &result).await.unwrap();
    forged = result.clone();
    forged.outcome = NodeOutcome::Cancelled;
    assert!(other.finish("b", &forged).await.is_err());
    q.ack("one", current.fencing_token).await.unwrap();
    assert_eq!(
        other.inspect("a", "one").await.unwrap(),
        WorkDisposition::Finished {
            result: Box::new(result),
            acknowledged: true
        }
    );
    assert!(q.inspect("b", "one").await.is_err());
}

#[tokio::test]
async fn shutdown_rejects_new_side_effect_after_durable_drain() {
    use parrot_orchestration_runtime::{
        CancellationHandle, DefaultExecutionDispatcher, NodeError, NodeExecutor,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[derive(Default)]
    struct Payment(AtomicUsize);
    #[async_trait::async_trait]
    impl NodeExecutor for Payment {
        fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
            Some("transfer-4".into())
        }
        async fn execute(&self, _: &NodeSpec, _: NodeContext) -> Result<NodeOutcome, NodeError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(NodeOutcome::Completed {
                output: OrchestrationValue::text("paid"),
                state_patch: None,
            })
        }
    }
    let Some(db) = store().await else { return };
    let q = queue(&db, 10000).await;
    let mut write = route(1);
    write.operation_id = Some("transfer-4".into());
    q.enqueue(&item(&db, "a", "bill", None).await, &write)
        .await
        .unwrap();
    let task = q.poll(&descriptor("payer"), 1).await.unwrap().remove(0);
    queue(&db, 10000)
        .await
        .set_draining("payer", true)
        .await
        .unwrap();
    let executor = Arc::new(Payment::default());
    let result = q
        .execute_claim(
            "payer",
            &task,
            executor.clone(),
            &DefaultExecutionDispatcher,
            &CancellationHandle::new(),
        )
        .await;
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
    assert!(result.is_err());
}

#[tokio::test]
async fn worker_process_exit_recovers_only_repeatable_work() {
    const APP: &str = "PARROT_WORKER_EXIT_APP";
    if let Ok(app) = std::env::var(APP) {
        let pool = PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        let base = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", "a", "one"),
        );
        let q = queue(&base, 350).await;
        assert_eq!(q.poll(&descriptor("lost"), 2).await.unwrap().len(), 2);
        std::process::exit(76);
    }
    let Some(base) = store().await else { return };
    let q = queue(&base, 350).await;
    let mut billing = route(1);
    billing.operation_id = Some("charge-1".into());
    q.enqueue(&item(&base, "a", "charge", None).await, &billing)
        .await
        .unwrap();
    q.enqueue(&item(&base, "a", "read", None).await, &route(0))
        .await
        .unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worker::worker_process_exit_recovers_only_repeatable_work",
            "--nocapture",
        ])
        .env(APP, &base.namespace().application_id)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(76),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let takeover = q.poll(&descriptor("next"), 8).await.unwrap();
    assert_eq!(takeover.len(), 1);
    assert_eq!(takeover[0].work_id, "read");
    assert_eq!(
        q.inspect("a", "charge").await.unwrap(),
        WorkDisposition::Unknown {
            operation_id: "charge-1".into()
        }
    );
    q.finish("next", &done(&takeover[0])).await.unwrap();
}

#[tokio::test]
async fn worker_graph_dispatch_renews_and_returns_result_to_runtime() {
    use parrot_orchestration_core::FlowDefinition;
    use parrot_orchestration_durable::postgres::PostgresQueueDispatcher;
    use parrot_orchestration_runtime::{
        CancellationHandle, DefaultExecutionDispatcher, InlineRuntime, NodeError, NodeExecutor,
        NodeRegistry, RunContextOverrides,
    };
    struct Slow;
    #[async_trait::async_trait]
    impl NodeExecutor for Slow {
        fn interrupted_operation_id(&self, _: &NodeSpec, _: &NodeContext) -> Option<String> {
            Some("bank-001".into())
        }
        async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
            assert_eq!(ctx.input, OrchestrationValue::text("order"));
            tokio::time::sleep(std::time::Duration::from_millis(900)).await;
            Ok(NodeOutcome::Completed {
                output: OrchestrationValue::text("processed"),
                state_patch: None,
            })
        }
    }
    let Some(base) = store().await else { return };
    let q = queue(&base, 450).await;
    let sample = item(&base, "a", "sample", None).await;
    let schema = sample.node.input_schema.clone();
    let flow = FlowDefinition {
        id: "orders".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![sample
            .node
            .with_retry_policy(parrot_orchestration_core::NodeRetryPolicy {
                effect: Some(parrot_orchestration_core::SideEffectClass::ExternalWrite),
                ..Default::default()
            })
            .unwrap()],
        transitions: vec![],
        policies: Default::default(),
    };
    let runtime = InlineRuntime::new(
        &base.namespace().application_id,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", Arc::new(Slow)),
    )
    .unwrap()
    .with_dispatcher(Arc::new(PostgresQueueDispatcher {
        queue: q.clone(),
        priority: 9,
        resource: "cpu".into(),
    }));
    let store = Arc::new(tenant_store(&base, "a", "orders-1"));
    let cancel = CancellationHandle::new();
    let parent = runtime.run_with_cancel_and_budget_context_and_checkpoint(
        "orders-1",
        OrchestrationValue::text("order"),
        &cancel,
        true,
        BudgetSnapshot::new(10, 6000),
        RunContextOverrides {
            tenant_id: "a".into(),
            ..Default::default()
        },
        store.clone(),
    );
    let worker = async {
        let task = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if let Some(item) = q.poll(&descriptor("processor"), 1).await.unwrap().pop() {
                    break item;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let cp = store.load("orders-1").await.unwrap().unwrap();
        let binding = &cp.admission.as_ref().unwrap().operations[&task.context.step_id];
        assert_eq!(binding.operation_id, "bank-001");
        binding.verify(&task.node, &task.context).unwrap();
        let mut requeued = task.clone();
        requeued.fencing_token = 0;
        requeued.lease_expires_unix_ms = 0;
        requeued.work_id.push_str("-copy");
        for op in ["bank-001", "bank-002"] {
            let mut wrong = route(9);
            wrong.operation_id = Some(op.into());
            assert!(matches!(
                q.enqueue(&requeued, &wrong).await,
                Err(WorkerError::Rejected(_))
            ));
        }
        let mut forged = task.clone();
        forged.context.input = OrchestrationValue::text("forged");
        assert!(binding.verify(&forged.node, &forged.context).is_err());
        assert!(q
            .execute_claim(
                "processor",
                &forged,
                Arc::new(Slow),
                &DefaultExecutionDispatcher,
                &cancel
            )
            .await
            .is_err());
        let execution = q.execute_claim(
            "processor",
            &task,
            Arc::new(Slow),
            &DefaultExecutionDispatcher,
            &cancel,
        );
        let compete = async {
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            assert!(matches!(
                q.execute_claim(
                    "processor",
                    &task,
                    Arc::new(Slow),
                    &DefaultExecutionDispatcher,
                    &cancel
                )
                .await,
                Err(WorkerError::StaleWorker)
            ));
            tokio::time::sleep(std::time::Duration::from_millis(620)).await;
            assert!(q.poll(&descriptor("other"), 1).await.unwrap().is_empty());
        };
        let (result, _) = tokio::join!(execution, compete);
        assert!(result.unwrap().usage.wall_time_ms >= 850);
    };
    let (result, _) = tokio::join!(parent, worker);
    let result = result.unwrap();
    assert_eq!(result.output, OrchestrationValue::text("processed"));
    let cp = store.load("orders-1").await.unwrap().unwrap();
    assert_eq!(cp.status, CheckpointStatus::Completed);
    assert_eq!(cp.output, Some(result.output));
}

#[tokio::test]
async fn worker_parallel_reservations_publish_one_revision_before_dispatch() {
    parallel_scenario(Interrupt::Never).await;
}

#[tokio::test]
async fn worker_restart_verifies_partial_and_different_dispatch_revisions() {
    parallel_scenario(Interrupt::DuringRetry).await;
}

#[tokio::test]
async fn worker_restart_retries_only_failed_branch() {
    parallel_scenario(Interrupt::BeforeRetry).await;
}

#[derive(Clone, Copy, PartialEq)]
enum Interrupt {
    Never,
    BeforeRetry,
    DuringRetry,
}

async fn parallel_scenario(stop: Interrupt) {
    use parrot_orchestration_core::{FlowDefinition, NodeFailure};
    use parrot_orchestration_durable::postgres::PostgresQueueDispatcher;
    use parrot_orchestration_runtime::{
        CancellationHandle, InlineRuntime, NodeRegistry, ReplaceNode, RunContextOverrides,
    };
    let Some(base) = store().await else { return };
    let q = queue(&base, 5000).await;
    let sample = item(&base, "a", "sample", None).await;
    let mut left = sample.node;
    left.id = "left".into();
    left.max_attempts = 2;
    left.metadata.insert(
        "parrot.budget.external_calls".into(),
        OrchestrationValue::Integer(1),
    );
    let mut right = left.clone();
    right.id = "right".into();
    let flow = FlowDefinition {
        id: "parallel".into(),
        version: 1,
        input_schema: left.input_schema.clone(),
        state_schema: left.input_schema.clone(),
        output_schema: SchemaDescriptor::native("combined", 1, SchemaKind::Any).unwrap(),
        nodes: vec![left, right],
        transitions: vec![],
        policies: Default::default(),
    };
    let runtime = InlineRuntime::new(
        &base.namespace().application_id,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", Arc::new(ReplaceNode)),
    )
    .unwrap()
    .with_dispatcher(Arc::new(PostgresQueueDispatcher {
        queue: q.clone(),
        priority: 1,
        resource: "cpu".into(),
    }));
    let store = Arc::new(tenant_store(&base, "a", "parallel"));
    let cancel = CancellationHandle::new();
    let mut budget = BudgetSnapshot::new(10, 6000);
    budget.max_concurrency = 2;
    budget.max_external_calls = 3;
    let parent = runtime.run_with_cancel_and_budget_context_and_checkpoint(
        "parallel",
        OrchestrationValue::text("order"),
        &cancel,
        true,
        budget,
        RunContextOverrides {
            tenant_id: "a".into(),
            ..Default::default()
        },
        store.clone(),
    );
    let claim = async |count: usize| {
        let mut tasks = Vec::new();
        for _ in 0..150 {
            tasks.extend(
                q.poll(&descriptor("both"), count - tasks.len())
                    .await
                    .unwrap(),
            );
            if tasks.len() == count {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(8)).await;
        }
        tasks
    };
    let worker = async {
        let mut tasks = claim(2).await;
        assert_eq!(tasks.len(), 2, "expected both siblings to remain claimable");
        tasks.sort_by_key(|w| w.node.id.clone());
        let revision = tasks[0].checkpoint_version;
        assert_eq!(revision, tasks[1].checkpoint_version);
        assert_eq!(tasks[0].context.budget.max_external_calls, 1);
        assert_eq!(tasks[1].context.budget.max_external_calls, 2);
        let mut failed = done(&tasks[0]);
        failed.outcome = NodeOutcome::Failed(NodeFailure {
            code: "retry".into(),
            message: "retry".into(),
            retryable: true,
        });
        q.finish("both", &failed).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(75)).await;
        assert_eq!(
            store
                .load("parallel")
                .await
                .unwrap()
                .unwrap()
                .checkpoint_version,
            revision
        );
        if stop == Interrupt::BeforeRetry {
            return done(&tasks[1]);
        }
        q.finish("both", &done(&tasks[1])).await.unwrap();
        let retry = claim(1).await.remove(0);
        assert_eq!(retry.node.id, "left");
        assert_eq!(retry.context.attempt, 2);
        assert!(retry.checkpoint_version > revision);
        assert_eq!(retry.context.budget.max_external_calls, 3);
        let mut accepted = done(&retry);
        accepted.outcome = NodeOutcome::Completed {
            output: OrchestrationValue::text("retry-ok"),
            state_patch: None,
        };
        if stop == Interrupt::Never {
            q.finish("both", &accepted).await.unwrap();
        }
        accepted
    };
    let result = if stop == Interrupt::BeforeRetry {
        let last = tokio::select! {
            v=worker=>v,
            result=parent=>panic!("early return: {result:?}"),
        };
        q.finish("both", &last).await.unwrap();
        let cp = store.load("parallel").await.unwrap().unwrap();
        let recovery = runtime.resume_from_checkpoint(cp, &cancel, true, store.clone());
        let run_retry = async {
            let retry = claim(1).await.remove(0);
            assert_eq!(retry.node.id, "left");
            assert_eq!(retry.context.attempt, 2);
            assert_eq!(retry.context.budget.max_external_calls, 3);
            let mut receipt = done(&retry);
            receipt.outcome = NodeOutcome::Completed {
                output: OrchestrationValue::text("retry-ok"),
                state_patch: None,
            };
            q.finish("both", &receipt).await.unwrap();
        };
        tokio::join!(recovery, run_retry).0
    } else if stop == Interrupt::DuringRetry {
        // Drop the dispatcher after it has staged a new attempt, but before
        // the worker publishes its response. The other sibling is complete.
        let last = tokio::select! {
            receipt=worker=>receipt,
            value=parent=>panic!("unexpected early result {value:?}"),
        };
        let cp = store.load("parallel").await.unwrap().unwrap();
        let revisions = &cp.admission.as_ref().unwrap().dispatch_revisions;
        assert_eq!(revisions.len(), 2);
        assert_ne!(
            revisions[&cp.active_nodes[0].context.step_id],
            revisions[&cp.active_nodes[1].context.step_id]
        );
        assert!(matches!(
            runtime
                .resume_from_checkpoint(cp.clone(), &cancel, true, store.clone())
                .await,
            Err(parrot_orchestration_runtime::RuntimeError::Unknown { .. })
        ));
        assert_eq!(store.load("parallel").await.unwrap(), Some(cp.clone()));
        q.finish("both", &last).await.unwrap();
        let mut forged = cp.clone();
        forged
            .admission
            .as_mut()
            .unwrap()
            .dispatch_revisions
            .clear();
        assert!(runtime
            .resume_from_checkpoint(forged, &cancel, true, store.clone())
            .await
            .is_err());
        assert_eq!(store.load("parallel").await.unwrap(), Some(cp.clone()));
        let (first, second) = tokio::join!(
            runtime.resume_from_checkpoint(cp.clone(), &cancel, true, store.clone()),
            runtime.resume_from_checkpoint(cp, &cancel, true, store.clone()),
        );
        assert_ne!(first.is_ok(), second.is_ok(), "{first:?} {second:?}");
        first.or(second)
    } else {
        tokio::join!(parent, worker).0
    };
    assert_eq!(
        result.unwrap().output,
        OrchestrationValue::List(vec![
            OrchestrationValue::text("retry-ok"),
            OrchestrationValue::text("done")
        ])
    );
    let cp = store.load("parallel").await.unwrap().unwrap();
    assert_eq!(cp.status, CheckpointStatus::Completed);
    assert_eq!(cp.admission.unwrap().budget.consumed_external_calls, 3);
}

#[tokio::test]
async fn worker_restart_recovers_committed_result_without_redispatch() {
    use parrot_orchestration_core::FlowDefinition;
    use parrot_orchestration_durable::postgres::PostgresQueueDispatcher;
    use parrot_orchestration_durable::postgres::{
        PostgresRunSupervisor, RecoveryStatus, SupervisorPolicy,
    };
    use parrot_orchestration_runtime::{
        CancellationHandle, ExecutionDispatcher, InlineRuntime, NodeError, NodeExecutor,
        NodeRegistry, ReplaceNode, RunContextOverrides,
    };
    const CHILD: &str = "PARROT_WORKER_RECEIPT_EXIT_APP";
    struct ExitAfterReceipt(PostgresQueueDispatcher);
    #[async_trait::async_trait]
    impl ExecutionDispatcher for ExitAfterReceipt {
        async fn dispatch(
            &self,
            profile: &ExecutionProfile,
            executor: Arc<dyn NodeExecutor>,
            node: &NodeSpec,
            context: NodeContext,
            cancel: &CancellationHandle,
        ) -> Result<NodeOutcome, NodeError> {
            let result = self
                .0
                .dispatch(profile, executor, node, context, cancel)
                .await?;
            assert!(matches!(result, NodeOutcome::Completed { .. }));
            std::process::exit(77)
        }
    }
    let writer = std::env::var(CHILD).ok();
    let base = if let Some(app) = &writer {
        let pool = PgPoolOptions::new()
            .connect(&database_url().unwrap())
            .await
            .unwrap();
        PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new(app, "runtime", "a", "checkout"),
        )
    } else {
        let Some(base) = store().await else { return };
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "worker::worker_restart_recovers_committed_result_without_redispatch",
                "--nocapture",
            ])
            .env(CHILD, &base.namespace().application_id)
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(77),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        base
    };
    let q = queue(&base, 5000).await;
    let sample = item(
        &base,
        "a",
        if writer.is_some() { "first" } else { "second" },
        None,
    )
    .await;
    let schema = sample.node.input_schema.clone();
    let flow = FlowDefinition {
        id: "checkout".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![sample.node],
        transitions: vec![],
        policies: Default::default(),
    };
    let dispatcher = PostgresQueueDispatcher {
        queue: q.clone(),
        priority: 1,
        resource: "cpu".into(),
    };
    let runtime = InlineRuntime::new(
        &base.namespace().application_id,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", Arc::new(ReplaceNode)),
    )
    .unwrap();
    let backend = Arc::new(tenant_store(&base, "a", "checkout"));
    let cancel = CancellationHandle::new();
    let stop = CancellationHandle::new();
    let supervisor = |runtime, owner: &str| {
        PostgresRunSupervisor::new(
            base.pool().clone(),
            "a",
            runtime,
            SupervisorPolicy {
                owner: owner.into(),
                lease_ms: 600,
                poll_ms: 25,
                page_size: 4,
                parallel: true,
            },
        )
        .unwrap()
    };
    if writer.is_some() {
        let runtime = runtime.with_dispatcher(Arc::new(ExitAfterReceipt(dispatcher)));
        let writer = supervisor(runtime, "writer");
        let parent = writer.start(
            "checkout",
            OrchestrationValue::text("unprocessed"),
            BudgetSnapshot::new(8, 30000),
            RunContextOverrides {
                tenant_id: "a".into(),
                ..Default::default()
            },
            &cancel,
            &stop,
        );
        let worker = async {
            loop {
                if let Some(task) = q.poll(&descriptor("processor"), 1).await.unwrap().pop() {
                    q.finish("processor", &done(&task)).await.unwrap();
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(6), async {
            tokio::join!(parent, worker)
        })
        .await;
        panic!("unexpected writer return {result:?}");
    }
    let runtime = runtime.with_dispatcher(Arc::new(dispatcher));
    let snapshot = backend.load("checkout").await.unwrap().unwrap();
    assert!(matches!(snapshot.status, CheckpointStatus::InFlight { .. }));
    assert!(snapshot.fencing_token > 0);
    let mut reader = supervisor(runtime.clone(), "reader");
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let listen = async {
        let report = rx.recv().await.unwrap();
        stop.cancel();
        report
    };
    let (res, report) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(reader.serve(&stop, tx), listen)
    })
    .await
    .unwrap();
    res.unwrap();
    assert_eq!(report.run_id, "checkout");
    let result = match report.status {
        RecoveryStatus::Completed(result) => *result,
        wrong => panic!("recovery failed {wrong:?}"),
    };
    assert_eq!(result.output, OrchestrationValue::text("done"));
    assert_eq!(result.steps, 1);
    assert_eq!(
        result
            .events
            .iter()
            .filter(|e| e.kind == EventKind::NodeCompleted)
            .count(),
        1
    );
    let committed = backend.load("checkout").await.unwrap().unwrap();
    assert!(committed.fencing_token > snapshot.fencing_token);
    assert_eq!(backend.read("checkout").await.unwrap(), committed.events);
    assert!(reader
        .recover_page(&CancellationHandle::new())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(committed.status, CheckpointStatus::Completed);
    assert!(runtime
        .resume_from_checkpoint(snapshot, &cancel, true, backend.clone())
        .await
        .is_err());
    let again = runtime
        .resume_from_checkpoint(committed.clone(), &cancel, true, backend.clone())
        .await
        .unwrap();
    assert_eq!(again, result);
    assert_eq!(backend.load("checkout").await.unwrap().unwrap(), committed);
    assert!(q.poll(&descriptor("other"), 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn worker_restart_keeps_expired_payment_for_explicit_resolution() {
    use parrot_orchestration_core::FlowDefinition;
    use parrot_orchestration_durable::postgres::PostgresQueueDispatcher;
    use parrot_orchestration_runtime::{
        CancellationHandle, InlineRuntime, NodeRegistry, ReplaceNode, RuntimeError,
    };
    let Some(base) = store().await else { return };
    let q = queue(&base, 200).await;
    let mut task = item(&base, "a", "payment", None).await;
    task.work_id = serde_json::to_string(&("a", "payment", "step", 1)).unwrap();
    let mut routing = route(0);
    routing.operation_id = Some("bank-operation".into());
    q.enqueue(&task, &routing).await.unwrap();
    let claimed = q.poll(&descriptor("dead"), 1).await.unwrap().remove(0);
    let schema = task.node.input_schema.clone();
    let flow = FlowDefinition {
        id: "flow".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![task.node],
        transitions: vec![],
        policies: Default::default(),
    };
    let runtime = InlineRuntime::new(
        &base.namespace().application_id,
        "runtime",
        flow,
        NodeRegistry::default().with_executor("work", Arc::new(ReplaceNode)),
    )
    .unwrap()
    .with_dispatcher(Arc::new(PostgresQueueDispatcher {
        queue: q.clone(),
        priority: 0,
        resource: "cpu".into(),
    }));
    let backend = Arc::new(tenant_store(&base, "a", "payment"));
    let cancel = CancellationHandle::new();
    let cp = backend.load("payment").await.unwrap().unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let recovered = runtime
        .resume_from_checkpoint(cp, &cancel, true, backend.clone())
        .await;
    assert!(
        matches!(&recovered,Err(RuntimeError::Unknown{operation_id,..}) if operation_id=="bank-operation"),
        "{recovered:?}"
    );
    assert!(q.finish("dead", &done(&claimed)).await.is_err());
    assert!(q.poll(&descriptor("other"), 1).await.unwrap().is_empty());
    let cp = backend.load("payment").await.unwrap().unwrap();
    assert!(
        matches!(&cp.status,CheckpointStatus::Unknown{operation_id,..} if operation_id=="bank-operation")
    );
    assert!(runtime
        .resume_from_checkpoint_with_resolution(
            cp.clone(),
            "other",
            OrchestrationValue::text("paid"),
            &cancel,
            true,
            backend.clone()
        )
        .await
        .is_err());
    let result = runtime
        .resume_from_checkpoint_with_resolution(
            cp,
            "bank-operation",
            OrchestrationValue::text("paid"),
            &cancel,
            true,
            backend,
        )
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("paid"));
}

#[tokio::test]
async fn worker_changed_checkpoint_blocks_late_writes() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 15000).await;
    q.enqueue(&item(&base, "a", "old", None).await, &route(0))
        .await
        .unwrap();
    let task = q.poll(&descriptor("reader"), 1).await.unwrap().remove(0);
    let backend = tenant_store(&base, "a", "old");
    backend
        .compare_and_set("old", 1, checkpoint("old", 2, 0))
        .await
        .unwrap();
    assert!(matches!(
        q.finish("reader", &done(&task)).await,
        Err(WorkerError::StaleWorker)
    ));
    assert!(q.renew("old", task.fencing_token, 1000).await.is_err());
    assert_eq!(
        q.inspect("a", "old").await.unwrap(),
        WorkDisposition::Superseded
    );
}

#[tokio::test]
async fn worker_scoped_capability_expires_after_claim() {
    use parrot_orchestration_core::{CapabilityGrant, CapabilityPolicy, CapabilitySet};
    use parrot_orchestration_runtime::{
        CancellationHandle, DefaultExecutionDispatcher, MemoryNode,
    };
    let Some(base) = store().await else { return };
    let q = queue(&base, 5000).await;
    let mut task = item(&base, "a", "expiring", None).await;
    let backend = tenant_store(&base, "a", "expiring");
    let mut saved = backend.load("expiring").await.unwrap().unwrap();
    let now: i64 =
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .fetch_one(base.pool())
            .await
            .unwrap();
    task.node.required_capabilities = CapabilitySet::default().grant("read");
    task.context.capabilities = CapabilitySet::scoped(CapabilityPolicy {
        policy_version: "1".into(),
        delegations_used: 0,
        denies: vec![],
        grants: vec![CapabilityGrant {
            name: "read".into(),
            tenant_id: "a".into(),
            resource: Some("node".into()),
            operations: ["work".into()].into(),
            expires_unix_ms: Some(now as u64 + 500),
            delegation_depth: 0,
        }],
    })
    .unwrap();
    saved.active_nodes[0].node = task.node.clone();
    saved.active_nodes[0].context = task.context.clone();
    saved.checkpoint_version += 1;
    task.checkpoint_version = saved.checkpoint_version;
    backend
        .compare_and_set("expiring", task.checkpoint_version - 1, saved)
        .await
        .unwrap();
    parrot_orchestration_durable::postgres::PostgresCapabilityAuthority::new(base.pool().clone())
        .publish(
            &parrot_orchestration_runtime::PolicyScope::new(
                &task.context.application_id,
                "runtime",
                "a",
            ),
            0,
            task.context.capabilities.policy.clone(),
        )
        .await
        .unwrap();
    q.enqueue(&task, &route(1)).await.unwrap();
    let claimed = q.poll(&descriptor("expiry"), 1).await.unwrap().remove(0);
    let started: i64 =
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .fetch_one(base.pool())
            .await
            .unwrap();
    assert!(started < now + 500);
    sqlx::query("select pg_sleep(0.55)")
        .execute(base.pool())
        .await
        .unwrap();
    let result = q
        .execute_claim(
            "expiry",
            &claimed,
            Arc::new(MemoryNode::new(|_| panic!("expired grant executed"))),
            &DefaultExecutionDispatcher,
            &CancellationHandle::new(),
        )
        .await;
    assert!(
        matches!(result, Err(WorkerError::Rejected(_))),
        "{result:?}"
    );
}

async fn scoped_item(base: &PostgresAtomicDurableStore, id: &str) -> WorkItem {
    scoped_item_until(base, id, None).await
}

async fn scoped_item_until(
    base: &PostgresAtomicDurableStore,
    id: &str,
    expires_unix_ms: Option<u64>,
) -> WorkItem {
    use parrot_orchestration_core::{CapabilityGrant, CapabilityPolicy, CapabilitySet};
    let mut task = item(base, "a", id, None).await;
    let backend = tenant_store(base, "a", id);
    let mut saved = backend.load(id).await.unwrap().unwrap();
    task.node.required_capabilities = CapabilitySet::default().grant("read");
    task.context.capabilities = CapabilitySet::scoped(CapabilityPolicy {
        policy_version: "1".into(),
        delegations_used: 0,
        denies: vec![],
        grants: vec![CapabilityGrant {
            name: "read".into(),
            tenant_id: "a".into(),
            resource: Some("node".into()),
            operations: ["work".into()].into(),
            expires_unix_ms,
            delegation_depth: 0,
        }],
    })
    .unwrap();
    saved.active_nodes[0].node = task.node.clone();
    saved.active_nodes[0].context = task.context.clone();
    saved.checkpoint_version += 1;
    task.checkpoint_version = saved.checkpoint_version;
    backend
        .compare_and_set(id, task.checkpoint_version - 1, saved)
        .await
        .unwrap();

    task
}

#[derive(Clone, Copy)]
enum BatchExpiry {
    Lease,
    Deadline,
    Grant,
}

async fn blocked_batch(expiry: BatchExpiry) {
    let Some(base) = store().await else { return };
    let lease = if matches!(expiry, BatchExpiry::Lease) {
        300
    } else {
        30_000
    };
    let q = queue(&base, lease).await;
    let second = item(&base, "b", "second", None).await;
    let now: i64 =
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .fetch_one(base.pool())
            .await
            .unwrap();
    let until = now as u64 + 750;
    let first = match expiry {
        BatchExpiry::Lease => item(&base, "a", "first", None).await,
        BatchExpiry::Deadline => item(&base, "a", "first", Some(until)).await,
        BatchExpiry::Grant => {
            let task = scoped_item_until(&base, "first", Some(until)).await;
            let admin = PostgresCapabilityAuthority::new(base.pool().clone());
            let scope = PolicyScope::new(&base.namespace().application_id, "runtime", "a");
            admin
                .publish(&scope, 0, task.context.capabilities.policy.clone())
                .await
                .unwrap();
            task
        }
    };
    let mut payment = route(1);
    payment.operation_id = Some("charge-01".into());
    q.enqueue(&first, &payment).await.unwrap();
    q.enqueue(&second, &route(1)).await.unwrap();
    let mut blocker = base.pool().begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "select pg_backend_pid() from orchestration_work
        where application_id=$1 and work_id='second' for update",
    )
    .bind(&base.namespace().application_id)
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let reader = q.clone();
    let pending = tokio::spawn(async move { reader.poll(&descriptor("blocked"), 2).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "select exists(select from pg_stat_activity where $1=any(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(base.pool())
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("poll did not wait for the second item");
    // The first claim must already be held by the poll transaction.
    let free: bool = sqlx::query_scalar(
        "select exists(select from orchestration_work
        where application_id=$1 and work_id='first' for update skip locked)",
    )
    .bind(&base.namespace().application_id)
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    assert!(!free);
    sqlx::query("select pg_sleep(0.8)")
        .execute(&mut *blocker)
        .await
        .unwrap();
    blocker.rollback().await.unwrap();
    let delivered = pending.await.unwrap().unwrap();
    assert!(
        delivered.is_empty(),
        "stale batch delivered {} claims",
        delivered.len()
    );
    let claimed: i64 = sqlx::query_scalar(
        "select count(*) from orchestration_work
        where application_id=$1 and (owner is not null or started or result is not null)",
    )
    .bind(&base.namespace().application_id)
    .fetch_one(base.pool())
    .await
    .unwrap();
    assert_eq!(claimed, 0, "an unissued payment must not become Unknown");
    let retry = q.poll(&descriptor("retry"), 2).await.unwrap();
    let ids = retry
        .iter()
        .map(|item| item.work_id.as_str())
        .collect::<Vec<_>>();
    match expiry {
        BatchExpiry::Lease => assert_eq!(ids, ["first", "second"]),
        BatchExpiry::Deadline => {
            assert_eq!(ids, ["second"]);
            assert!(matches!(
                q.inspect("a", "first").await.unwrap(),
                WorkDisposition::Expired
            ));
        }
        BatchExpiry::Grant => {
            assert_eq!(ids, ["second"]);
            let WorkDisposition::Finished { result, .. } = q.inspect("a", "first").await.unwrap()
            else {
                panic!("expected a durable denial")
            };
            assert!(
                matches!(result.outcome, NodeOutcome::Failed(ref failure) if failure.code=="capability_denied")
            );
        }
    }
}

#[tokio::test]
async fn worker_batch_rechecks_lease_before_returning_payment() {
    blocked_batch(BatchExpiry::Lease).await;
}

#[tokio::test]
async fn worker_batch_rechecks_parent_deadline_before_returning_payment() {
    blocked_batch(BatchExpiry::Deadline).await;
}

#[tokio::test]
async fn worker_batch_rechecks_grant_before_returning_payment() {
    blocked_batch(BatchExpiry::Grant).await;
}

// The deferred trigger and the queue rows are private to this one connection.
// Other tests use the normal tables and never see the artificial delay.
async fn delayed_worker() -> Option<(PostgresAtomicDurableStore, PostgresWorkerQueue)> {
    let base = store().await?;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url()?)
        .await
        .unwrap();
    sqlx::query("create temp table orchestration_work (like orchestration_work including all)")
        .execute(&pool)
        .await
        .unwrap();
    let db = PostgresAtomicDurableStore::new(pool, base.namespace().clone());
    let q = queue(&db, 300).await;
    q.enqueue(&item(&db, "a", "delayed", None).await, &route(1))
        .await
        .unwrap();
    Some((db, q))
}

async fn delay_commit(db: &PostgresAtomicDurableStore) {
    sqlx::raw_sql("create function pg_temp.delay_worker_commit() returns trigger language plpgsql
         as $$ begin perform pg_sleep(0.45); return new; end $$;
         create constraint trigger slow_commit after update on pg_temp.orchestration_work
         deferrable initially deferred for each row execute function pg_temp.delay_worker_commit();")
        .execute(db.pool()).await.unwrap();
}

#[tokio::test]
async fn worker_commit_delay_prevents_delivery_of_stale_batch() {
    let Some((db, q)) = delayed_worker().await else {
        return;
    };
    delay_commit(&db).await;
    let reply = q.poll(&descriptor("late"), 1).await;
    assert!(
        matches!(reply, Err(WorkerError::OutcomeUnknown(_))),
        "stale batch returned"
    );
    assert_eq!(
        q.inspect("a", "delayed").await.unwrap(),
        WorkDisposition::Ready
    );
}

#[tokio::test]
async fn worker_commit_delay_does_not_confirm_an_expired_renewal() {
    let Some((db, q)) = delayed_worker().await else {
        return;
    };
    let work = q.poll(&descriptor("late"), 1).await.unwrap().remove(0);
    delay_commit(&db).await;
    let reply = q.renew(&work.work_id, work.fencing_token, 300).await;
    assert!(
        matches!(reply, Err(WorkerError::StaleWorker)),
        "expired renewal confirmed"
    );
}

#[tokio::test]
async fn worker_commit_delay_cannot_start_a_stale_executor() {
    use parrot_orchestration_runtime::{
        CancellationHandle, DefaultExecutionDispatcher, MemoryNode,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    let Some((db, q)) = delayed_worker().await else {
        return;
    };
    let work = q.poll(&descriptor("late"), 1).await.unwrap().remove(0);
    delay_commit(&db).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let executor = MemoryNode::new(move |_| {
        observed.fetch_add(1, Ordering::SeqCst);
        Ok(OrchestrationValue::Null)
    });
    let reply = q
        .execute_claim(
            "late",
            &work,
            Arc::new(executor),
            &DefaultExecutionDispatcher,
            &CancellationHandle::new(),
        )
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 0, "stale executor invoked");
    assert!(matches!(reply, Err(WorkerError::StaleWorker)));
}

#[tokio::test]
async fn revoked_claim_cannot_renew_or_commit_new_results() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 5000).await;
    let task = scoped_item(&base, "revoked-active").await;
    let admin = PostgresCapabilityAuthority::new(base.pool().clone());
    let scope = PolicyScope::new(&base.namespace().application_id, "runtime", "a");
    admin
        .publish(&scope, 0, task.context.capabilities.policy.clone())
        .await
        .unwrap();
    q.enqueue(&task, &route(1)).await.unwrap();
    let claimed = q.poll(&descriptor("worker"), 1).await.unwrap().remove(0);
    admin.publish(&scope, 1, None).await.unwrap();
    let renewed = q.renew(&claimed.work_id, claimed.fencing_token, 5000).await;
    let committed = q.finish("worker", &done(&claimed)).await;
    assert!(
        renewed.is_err() && committed.is_err(),
        "revoked worker renewed={} committed={}",
        renewed.is_ok(),
        committed.is_ok()
    );
}

#[tokio::test]
async fn worker_online_policy_rejects_unregistered_scope() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 5000).await;
    let task = scoped_item(&base, "unregistered").await;
    let result = q.enqueue(&task, &route(1)).await;
    assert!(
        matches!(result, Err(WorkerError::Rejected(_))),
        "no policy published, got {result:?}"
    );
}

use parrot_orchestration_durable::postgres::PostgresCapabilityAuthority;
use parrot_orchestration_runtime::{AuthorityError, CapabilityAuthority, PolicyScope};

#[tokio::test]
async fn worker_online_policy_cross_connection_claim_revoke_and_reopen() {
    use parrot_orchestration_runtime::{
        CancellationHandle, DefaultExecutionDispatcher, MemoryNode,
    };
    let Some(base) = store().await else { return };
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let admin = PostgresCapabilityAuthority::new(pool);
    let worker = PostgresCapabilityAuthority::new(base.pool().clone());
    let scope = PolicyScope::new(&base.namespace().application_id, "runtime", "a");
    let task = scoped_item(&base, "revoke").await;
    let policy = task.context.capabilities.policy.clone().unwrap();
    let q = queue(&base, 5000).await;
    assert_eq!(admin.publish(&scope, 0, Some(policy.clone())).await, Ok(1));
    q.enqueue(&task, &route(1)).await.unwrap();
    let claimed = q.poll(&descriptor("executor"), 1).await.unwrap().remove(0);
    assert_eq!(admin.publish(&scope, 1, None).await, Ok(2));
    let fresh = queue(&base, 5000).await;
    assert!(matches!(
        fresh.enqueue(&task, &route(1)).await,
        Err(WorkerError::Rejected(_))
    ));
    assert!(matches!(
        fresh
            .execute_claim(
                "executor",
                &claimed,
                Arc::new(MemoryNode::new(|_| panic!("revoked code executed"))),
                &DefaultExecutionDispatcher,
                &CancellationHandle::new()
            )
            .await,
        Err(WorkerError::Rejected(_))
    ));
    assert_eq!(worker.current(&scope).await.unwrap().unwrap().policy, None);
    assert_eq!(
        worker.publish(&scope, 2, Some(policy.clone())).await,
        Err(AuthorityError::Conflict)
    );
    let mut next = policy.clone();
    next.policy_version = "2".into();
    let mut alt = next.clone();
    alt.policy_version = "3".into();
    let (a, b) = tokio::join!(
        admin.publish(&scope, 2, Some(next)),
        worker.publish(&scope, 2, Some(alt))
    );
    assert!(matches!(
        (a, b),
        (Ok(3), Err(AuthorityError::Conflict)) | (Err(AuthorityError::Conflict), Ok(3))
    ));
    assert!(matches!(
        fresh
            .execute_claim(
                "executor",
                &claimed,
                Arc::new(MemoryNode::new(|_| panic!("stale version executed"))),
                &DefaultExecutionDispatcher,
                &CancellationHandle::new()
            )
            .await,
        Err(WorkerError::StaleWorker)
    ));
    let names = item(&base, "a", "downgrade", None).await;
    assert!(matches!(
        q.enqueue(&names, &route(1)).await,
        Err(WorkerError::Rejected(_))
    ));
    let other = PolicyScope::new(&scope.application, "runtime", "b");
    assert_eq!(worker.current(&other).await.unwrap(), None);
    assert_eq!(
        admin.publish(&other, 0, Some(policy)).await,
        Err(AuthorityError::Invalid)
    );
    let no_scope = item(&base, "b", "other-tenant", None).await;
    q.enqueue(&no_scope, &route(1)).await.unwrap();
}

#[tokio::test]
async fn worker_online_policy_pins_strict_mode_across_restarts() {
    use parrot_orchestration_runtime::{
        CancellationHandle, DefaultExecutionDispatcher, MemoryNode,
    };
    let Some(base) = store().await else { return };
    let scope = PolicyScope::new(&base.namespace().application_id, "runtime", "a");
    let policy = DispatchPolicy {
        capacity: 6,
        lease_ms: 5000,
        weights: BTreeMap::from([("a".into(), 2)]),
    };
    let q = PostgresWorkerQueue::open_authorized(
        base.pool().clone(),
        &scope.application,
        &scope.runtime,
        policy.clone(),
    )
    .await
    .unwrap();
    assert!(PostgresWorkerQueue::open(
        base.pool().clone(),
        &scope.application,
        &scope.runtime,
        policy
    )
    .await
    .is_err());
    let unscoped = item(&base, "b", "plain", None).await;
    assert!(matches!(
        q.enqueue(&unscoped, &route(1)).await,
        Err(WorkerError::Rejected(_))
    ));
    let task = scoped_item(&base, "approved").await;
    let admin = PostgresCapabilityAuthority::new(base.pool().clone());
    admin
        .publish(&scope, 0, task.context.capabilities.policy.clone())
        .await
        .unwrap();
    q.enqueue(&task, &route(1)).await.unwrap();
    let claimed = q.poll(&descriptor("executor"), 1).await.unwrap().remove(0);
    let result = q
        .execute_claim(
            "executor",
            &claimed,
            Arc::new(MemoryNode::new(|ctx| Ok(ctx.input))),
            &DefaultExecutionDispatcher,
            &CancellationHandle::new(),
        )
        .await
        .unwrap();
    assert!(matches!(result.outcome, NodeOutcome::Completed { .. }));
    admin.publish(&scope, 1, None).await.unwrap();
    q.ack(&claimed.work_id, claimed.fencing_token)
        .await
        .unwrap();
}

#[tokio::test]
async fn worker_online_policy_revoked_before_poll_never_delivers_input() {
    let Some(base) = store().await else { return };
    let scope = PolicyScope::new(&base.namespace().application_id, "runtime", "a");
    let q = queue(&base, 5000).await;
    let admin = PostgresCapabilityAuthority::new(base.pool().clone());
    let task = scoped_item(&base, "before-poll").await;
    admin
        .publish(&scope, 0, task.context.capabilities.policy.clone())
        .await
        .unwrap();
    q.enqueue(&task, &route(1)).await.unwrap();
    admin.publish(&scope, 1, None).await.unwrap();
    assert!(q.poll(&descriptor("worker"), 1).await.unwrap().is_empty());
    let WorkDisposition::Finished { result, .. } = q.inspect("a", &task.work_id).await.unwrap()
    else {
        panic!("no denial receipt")
    };
    assert!(
        matches!(result.outcome,NodeOutcome::Failed(ref failure) if !failure.retryable && failure.code=="capability_denied")
    );
    assert!(result.fencing_token > 0);
    let other = item(&base, "b", "allowed", None).await;
    q.enqueue(&other, &route(1)).await.unwrap();
    assert_eq!(
        q.poll(&descriptor("worker"), 1).await.unwrap()[0].work_id,
        other.work_id
    );
}

#[tokio::test]
async fn worker_supervisor_old_controller_must_not_enqueue_after_takeover() {
    let Some(base) = store().await else { return };
    let q = queue(&base, 5000).await;
    let mut task = item(&base, "a", "handoff", None).await;
    let db = tenant_store(&base, "a", "handoff");
    let old = db.acquire_run_lease("handoff", "old", 5000).await.unwrap();
    let mut cp = db.load("handoff").await.unwrap().unwrap();
    cp.fencing_token = old.fencing_token;
    cp.checkpoint_version += 1;
    task.checkpoint_version = cp.checkpoint_version;
    db.compare_and_set_fenced("handoff", 1, old.fencing_token, cp)
        .await
        .unwrap();
    db.release_fenced(&old).await.unwrap();
    let new = db.acquire_run_lease("handoff", "new", 5000).await.unwrap();
    assert!(new.fencing_token > old.fencing_token);
    let result = q.enqueue(&task, &route(1)).await;
    assert!(
        matches!(result, Err(WorkerError::StaleWorker)),
        "old generation queued: {result:?}"
    );
    assert!(q.poll(&descriptor("target"), 1).await.unwrap().is_empty());
}
