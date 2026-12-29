use super::*;
use parrot_orchestration_core::{
    CapabilityGrant, CapabilityPolicy, NodeRetryPolicy, SideEffectClass,
};
use parrot_orchestration_durable::postgres::{
    FileEventArchive, PostgresAtomicDurableStore, PostgresCapabilityAuthority,
    PostgresRunSupervisor, ProductionConfig, RecoveryStatus,
};
use parrot_orchestration_runtime::{
    DeploymentCatalog, DurableNamespace, NodeContract, PolicyScope, RetentionPolicy,
    RunContextOverrides,
};
use sqlx::PgPool;
use std::fs;

const TENANT: &str = "shop";
const URI: &str = "archive://scheme";

fn deployment(app: &str, host: &Host, policy: CapabilityPolicy) -> InlineRuntime {
    let effect = SideEffectClass::Pure;
    let spec = NodeSpec {
        required_capabilities: CapabilitySet::default().grant("scheme.node"),
        ..node("identity")
    }
    .with_retry_policy(NodeRetryPolicy {
        effect: Some(effect),
        ..Default::default()
    })
    .unwrap();
    let mut catalog = DeploymentCatalog::default();
    catalog
        .register_executor(
            &spec.kind,
            &spec.version,
            NodeContract {
                implementation_id: "identity-v1".into(),
                input_schema: spec.input_schema.clone(),
                output_schema: spec.output_schema.clone(),
                config_schema: schema("config"),
                execution: ExecutionProfile::Inline,
                effect,
                required_capabilities: spec.required_capabilities.names.clone(),
            },
            Arc::new(SchemeNode::new(
                context(host),
                "identity.ss",
                "(import (rnrs) (parrot actor)) (request)",
            )),
        )
        .unwrap();
    let flow = FlowDefinition {
        id: "identity".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![spec],
        transitions: vec![],
        policies: Default::default(),
    };
    catalog.register_flow(&flow).unwrap();
    InlineRuntime::new(app, "runtime", flow, catalog.into_registry())
        .unwrap()
        .with_capabilities(CapabilitySet::scoped(policy).unwrap())
}

fn controller(runtime: &InlineRuntime, source: PostgresAtomicDurableStore) -> Arc<SchemeControl> {
    let plane = MemoryControlPlane::new(runtime.clone()).with_checkpoint_store(Arc::new(source));
    Arc::new(
        SchemeControl::new(
            Arc::new(plane),
            runtime,
            "operator",
            BudgetSnapshot::new(10, 5000),
            runtime.capabilities().clone(),
        )
        .unwrap(),
    )
}

async fn cursor(store: &PostgresAtomicDurableStore) -> serde_json::Value {
    let rows: Vec<serde_json::Value> =
        sqlx::query_scalar("select to_jsonb(r) from orchestration_runs r where application_id=$1")
            .bind(&store.namespace().application_id)
            .fetch_all(store.pool())
            .await
            .unwrap();
    assert_eq!(rows.len(), 1);
    rows.into_iter().next().unwrap()
}

fn poll() -> Datum {
    args(r#"("42" 0)"#)
}

async fn unavailable(ctx: &Context, batch: &Datum) {
    for (op, arg) in [(POLL, poll()), (ACK, ack(batch))] {
        assert!(matches!(
            ctx.invoke(op, arg).await,
            Err(Error::OutcomeUnknown)
        ));
    }
}

struct Fixture {
    _host: Host,
    runtime: InlineRuntime,
    source: PostgresAtomicDurableStore,
    cursors: Arc<PostgresAtomicDurableStore>,
    owner: PostgresRunSupervisor,
    online: Arc<SchemeControl>,
    run: String,
    policy: CapabilityPolicy,
}

async fn fixture() -> Fixture {
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
        .expect("postgres-contracts requires a disposable PostgreSQL database");
    let pool = PgPool::connect(&url).await.unwrap();
    let app: String = sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let store = |name: &str| {
        PostgresAtomicDurableStore::new(
            pool.clone(),
            DurableNamespace::new(name, "runtime", TENANT, ""),
        )
    };
    let source = store(&app);
    source.migrate().await.unwrap();
    let cursors = Arc::new(store(&format!("{app}-subscriber")));
    let policy = CapabilityPolicy {
        policy_version: "one".into(),
        grants: vec![CapabilityGrant {
            name: "scheme.node".into(),
            tenant_id: TENANT.into(),
            resource: Some("identity".into()),
            operations: ["scheme.node".into()].into(),
            expires_unix_ms: None,
            delegation_depth: 0,
        }],
        denies: vec![],
        delegations_used: 0,
    };
    let authority = Arc::new(PostgresCapabilityAuthority::new(pool.clone()));
    authority
        .publish(
            &PolicyScope::new(&app, "runtime", TENANT),
            0,
            Some(policy.clone()),
        )
        .await
        .unwrap();
    let host = Registry::new().build();
    let runtime = deployment(&app, &host, policy.clone()).with_capability_authority(authority);
    let online = controller(&runtime, source.clone());
    let run = online.run_id(TENANT, "42");
    let owner = PostgresRunSupervisor::production(
        pool.clone(),
        TENANT,
        runtime.clone(),
        "owner",
        ProductionConfig {
            profile: "durable-production".into(),
            durable: "postgres".into(),
            worker_count: 2,
            lease_ttl_ms: 3000,
            lease_renew_interval_ms: 500,
            event_cursor_retention_days: 7,
            max_global_concurrency: 3,
            max_tenant_concurrency: 2,
        },
    )
    .await
    .unwrap();
    let input = OrchestrationValue::text("paid");
    let result = owner
        .start(
            &run,
            input,
            BudgetSnapshot::new(10, 5000),
            RunContextOverrides {
                tenant_id: TENANT.into(),
                ..Default::default()
            },
            &CancellationHandle::new(),
            &CancellationHandle::new(),
        )
        .await;
    assert!(matches!(result, RecoveryStatus::Completed(_)), "{result:?}");
    Fixture {
        _host: host,
        runtime,
        source,
        cursors,
        owner,
        online,
        run,
        policy,
    }
}

#[tokio::test]
async fn pending_batch_survives_cold_history_and_restore() {
    let Fixture {
        _host,
        runtime,
        source,
        cursors,
        owner,
        online,
        run,
        ..
    } = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let backend = || Arc::new(FileEventArchive::new(URI, dir.path()).unwrap());
    let retention = RetentionPolicy {
        event_days: 8,
        checkpoint_days: 9,
        audit_days: 60,
        unknown_days: 30,
        outbox_days: 11,
        archive_uri: Some(URI.into()),
    };
    let mut owner = owner
        .with_event_retention(retention.clone(), backend())
        .await
        .unwrap()
        .with_payload_retention()
        .unwrap();
    let original = source.load(&run).await.unwrap().unwrap();
    assert_eq!(original.output, Some(OrchestrationValue::text("paid")));
    let (_api, api) = deploy(&online, TENANT);
    let Datum::List(events, None) = api
        .invoke("script.events/v1", args(r#"("42" 0 64)"#))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(events.len(), original.events.len());
    assert!(events.len() >= 3);
    let (_first, first) = subscriber(online.clone(), cursors.clone(), "audit", TENANT);
    let batch = first.invoke(READ, poll()).await.unwrap();
    assert_eq!(unpack(&batch).1, events[0]);
    let saved = cursor(&cursors).await;
    assert_eq!(owner.archive_completed_page().await.unwrap().runs, 0);
    let aged = sqlx::query(
        "update orchestration_runs set updated_at=now()-interval '61 days'
         where application_id=$1 and run_id=$2",
    )
    .bind(runtime.application_id())
    .bind(&run)
    .execute(source.pool())
    .await
    .unwrap();
    assert_eq!(aged.rows_affected(), 1);
    assert_eq!(
        owner.archive_completed_page().await.unwrap().events,
        events.len() as u64
    );
    let files = || {
        fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect::<Vec<_>>()
    };
    let [segment] = files().try_into().unwrap();
    assert_eq!(owner.archive_payloads_page().await.unwrap().checkpoints, 1);
    let checkpoint = files().into_iter().find(|p| p != &segment).unwrap();
    unavailable(&first, &batch).await;
    let reader = source
        .clone()
        .with_event_archive(retention, backend())
        .unwrap();
    let cold = controller(&runtime, reader.clone());
    let (_second, second) = subscriber(cold, cursors.clone(), "audit", TENANT);
    assert_eq!(reader.load(&run).await.unwrap().unwrap(), original);
    assert_eq!(second.invoke(READ, poll()).await.unwrap(), batch);
    for path in [segment, checkpoint] {
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        unavailable(&second, &batch).await;
        assert!(owner.restore_archived_run(&run).await.is_err());
        fs::write(&path, b"damaged").unwrap();
        unavailable(&second, &batch).await;
        assert!(owner.restore_archived_run(&run).await.is_err());
        assert_eq!(cursor(&cursors).await, saved);
        fs::write(&path, bytes).unwrap();
        assert_eq!(second.invoke(READ, poll()).await.unwrap(), batch);
    }
    assert_eq!(
        second.invoke(CONFIRM, ack(&batch)).await.unwrap(),
        Datum::Boolean(true)
    );
    let next = second.invoke(READ, poll()).await.unwrap();
    assert_eq!(unpack(&next).1, events[1]);
    let pending = cursor(&cursors).await;
    assert_eq!(
        owner.restore_archived_run(&run).await.unwrap().events,
        events.len() as u64
    );
    assert_eq!(cursor(&cursors).await, pending);
    assert_eq!(source.load(&run).await.unwrap().unwrap(), original);
    let (_last, last) = subscriber(online, cursors.clone(), "audit", TENANT);
    assert_eq!(last.invoke(READ, poll()).await.unwrap(), next);
    for expected in &events[1..] {
        let page = last.invoke(READ, poll()).await.unwrap();
        assert_eq!(&unpack(&page).1, expected);
        last.invoke(CONFIRM, ack(&page)).await.unwrap();
    }
    assert_eq!(
        last.invoke(READ, poll()).await.unwrap(),
        Datum::Boolean(false)
    );
    assert_eq!(
        cursor(&cursors).await["checkpoint_version"],
        2 * events.len()
    );
}

// Pause the response after the real cursor commit. A separate policy
// transaction finishes before the result reaches the subscription adapter.
struct PolicyChange {
    store: Arc<PostgresAtomicDurableStore>,
    scope: PolicyScope,
    at_revision: u64,
    replacement: Option<CapabilityPolicy>,
}

#[async_trait]
impl CheckpointStore for PolicyChange {
    async fn load(&self, key: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.store.load(key).await
    }
    async fn save(&self, _: RunCheckpoint) -> Result<(), DurableError> {
        panic!("unexpected unconditional cursor write")
    }
}

#[async_trait]
impl AtomicDurableStore for PolicyChange {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        let revision = request.checkpoint.checkpoint_version;
        self.store.commit(request).await?;
        if revision == self.at_revision {
            let admin = PostgresCapabilityAuthority::new(self.store.pool().clone());
            assert_eq!(
                admin
                    .publish(&self.scope, 1, self.replacement.clone())
                    .await
                    .unwrap(),
                2
            );
        }
        Ok(())
    }
}

async fn change_during_commit(at_revision: u64, rotate: bool) {
    let f = fixture().await;
    let store = Arc::new(PolicyChange {
        store: f.cursors.clone(),
        scope: PolicyScope::new(f.runtime.application_id(), f.runtime.runtime_id(), TENANT),
        at_revision,
        replacement: rotate.then(|| CapabilityPolicy {
            policy_version: "two".into(),
            ..f.policy
        }),
    });
    let (_host, ctx) = subscriber(f.online, store, "audit", TENANT);
    let result = if at_revision == 1 {
        ctx.invoke(POLL, poll()).await
    } else {
        let batch = ctx.invoke(READ, poll()).await.unwrap();
        ctx.invoke(ACK, ack(&batch)).await
    };
    let saved = cursor(&f.cursors).await;
    assert_eq!(saved["checkpoint_version"], at_revision);
    assert!(ctx.invoke(POLL, poll()).await.is_err());
    assert_eq!(cursor(&f.cursors).await, saved);
    assert!(
        matches!(result, Err(Error::OutcomeUnknown)),
        "unexpected successful response after policy change"
    );
}

#[tokio::test]
async fn poll_rechecks_policy_after_cursor_commit() {
    change_during_commit(1, true).await
}

#[tokio::test]
async fn ack_rechecks_policy_after_cursor_commit() {
    change_during_commit(2, false).await
}
