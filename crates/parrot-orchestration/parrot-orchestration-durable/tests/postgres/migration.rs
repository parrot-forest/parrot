use super::*;
use parrot_orchestration_core::{
    BudgetSnapshot, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue as Value,
    SchemaDescriptor, SchemaKind, SchemaSource,
};
use parrot_orchestration_runtime::{CancellationHandle, ReplaceNode, RunContextOverrides};
use parrot_workflow_core::{WorkflowDefinition, ACTIVITY};
use parrot_workflow_runtime::{
    workflow_registry, DurableMigrationError, WorkflowCheckpointMigration,
    WorkflowMigrationRequest, WorkflowRuntime, WorkflowVersionRegistry,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const RUN: &str = "run-1";
const TENANT: &str = "tenant-a";

fn deployment(version: u64) -> Arc<WorkflowRuntime> {
    let schema = SchemaDescriptor {
        id: "text".into(),
        version,
        source: SchemaSource::Native,
        kind: SchemaKind::Text,
    };
    let flow = FlowDefinition {
        id: "flow".into(),
        version,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema.clone(),
        nodes: vec![NodeSpec {
            id: format!("step-{version}"),
            kind: ACTIVITY.into(),
            version: "1".into(),
            input_schema: SchemaDescriptor {
                id: "batch".into(),
                version,
                source: SchemaSource::Native,
                kind: SchemaKind::Any,
            },
            output_schema: schema,
            config: Value::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: Default::default(),
        }],
        transitions: vec![],
        policies: Default::default(),
    };
    Arc::new(
        WorkflowRuntime::new(
            WorkflowDefinition {
                id: flow.id.clone(),
                version,
                flow,
                activities: vec![],
                timers: vec![],
                wait_events: vec![],
                human_tasks: vec![],
                subflows: vec![],
                compensation: Default::default(),
            },
            workflow_registry(Arc::new(ReplaceNode)),
        )
        .unwrap(),
    )
}

#[derive(Clone, Copy)]
enum Behavior {
    Valid,
    InvalidSchema,
    RewriteHistory,
    Stalled,
    DropPending,
}

struct Rename(u64, Arc<AtomicUsize>, Behavior);

impl WorkflowCheckpointMigration for Rename {
    fn source_version(&self) -> u64 {
        self.0
    }
    fn target_version(&self) -> u64 {
        self.0 + 1
    }
    fn artifact_digest(&self) -> Option<[u8; 32]> {
        Some([self.2 as u8 + 1; 32])
    }
    fn node_mapping(&self) -> BTreeMap<String, String> {
        BTreeMap::from([(format!("step-{}", self.0), format!("step-{}", self.0 + 1))])
    }
    fn migrate(&self, mut cp: RunCheckpoint) -> Result<RunCheckpoint, String> {
        self.1.fetch_add(1, Ordering::SeqCst);
        cp.flow_version += 1;
        cp.pending
            .remove(&format!("step-{}", self.0))
            .ok_or("missing pending node")?;
        cp.state.value = Value::text(format!("v{}", cp.flow_version));
        cp.pending.insert(
            format!("step-{}", cp.flow_version),
            vec![cp.state.value.clone()],
        );
        match self.2 {
            Behavior::InvalidSchema => cp.state.value = Value::Null,
            Behavior::RewriteHistory => cp.events.clear(),
            Behavior::DropPending => cp.pending.clear(),
            Behavior::Stalled => std::thread::sleep(Duration::from_millis(200)),
            Behavior::Valid => (),
        }
        Ok(cp)
    }
}

async fn registry(behavior: Behavior) -> (WorkflowVersionRegistry, Arc<AtomicUsize>) {
    let registry = WorkflowVersionRegistry::new();
    let calls = Arc::new(AtomicUsize::new(0));
    for version in 1..=3 {
        registry.register(deployment(version)).await.unwrap();
        if version < 3 {
            registry
                .register_migration_for(
                    "flow",
                    Arc::new(Rename(
                        version,
                        calls.clone(),
                        if version == 1 {
                            behavior
                        } else {
                            Behavior::Valid
                        },
                    )),
                )
                .await
                .unwrap();
        }
    }
    (registry, calls)
}

async fn pause(db: &PostgresAtomicDurableStore) -> RunCheckpoint {
    let store = Arc::new(db.clone());
    let live = tokio::spawn(async move {
        let cancel = CancellationHandle::new();
        cancel.pause();
        deployment(1)
            .run_with_cancel_and_budget_context_and_checkpoint(
                RUN,
                Value::text("v1"),
                &cancel,
                BudgetSnapshot::new(10, 60_000),
                RunContextOverrides {
                    tenant_id: TENANT.into(),
                    ..Default::default()
                },
                store,
            )
            .await
    });
    let paused = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(cp) = db.load(RUN).await.unwrap() {
                if cp.status == CheckpointStatus::Paused {
                    break cp;
                }
            }
            assert!(!live.is_finished());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    live.abort();
    assert!(live.await.unwrap_err().is_cancelled());
    paused
}

async fn request(
    registry: &WorkflowVersionRegistry,
    cp: &RunCheckpoint,
) -> WorkflowMigrationRequest {
    WorkflowMigrationRequest {
        tenant_id: TENANT.into(),
        run_id: RUN.into(),
        expected_revision: cp.checkpoint_version,
        migration_id: "upgrade".into(),
        plan: registry.migration_plan("flow", &[1, 2, 3]).await.unwrap(),
    }
}

#[tokio::test]
async fn paused_migration_commits_once_and_resumes_on_target() {
    let Some(db) = store().await else { return };
    let (versions, calls) = registry(Behavior::Valid).await;
    let before = pause(&db).await;
    let req = request(&versions, &before).await;
    let receipt = versions
        .migrate_paused(&db, &req, "first", 20_000)
        .await
        .unwrap();
    assert_eq!(receipt.checkpoint_version, before.checkpoint_version + 1);
    let after = db.load(RUN).await.unwrap().unwrap();
    assert_eq!(after.flow_version, 3);
    assert_eq!(after.status, CheckpointStatus::Paused);
    assert_eq!(after.events, db.read(RUN).await.unwrap());
    assert_eq!(
        after.events.last().unwrap().kind,
        EventKind::MigrationApplied
    );
    assert!(after.fencing_token > before.fencing_token);
    let fresh = WorkflowVersionRegistry::new();
    assert_eq!(
        fresh
            .migrate_paused(&db, &req, "again", 20_000)
            .await
            .unwrap(),
        receipt
    );
    let mut changed = req.clone();
    changed.plan.digest[0] ^= 1;
    assert!(fresh
        .migrate_paused(&db, &changed, "again", 20_000)
        .await
        .is_err());
    let mut stale = after.clone();
    stale.fencing_token = before.fencing_token;
    assert!(matches!(
        db.compare_and_set_fenced(RUN, after.checkpoint_version, before.fencing_token, stale)
            .await,
        Err(DurableError::Fenced)
    ));
    let lease = db
        .acquire_run_lease(RUN, "new-worker", 20_000)
        .await
        .unwrap();
    let result = deployment(3)
        .inline_runtime()
        .resume_from_checkpoint_with_context(
            after,
            &CancellationHandle::new(),
            false,
            Arc::new(db.clone()),
            Some(RunContextOverrides {
                tenant_id: TENANT.into(),
                fencing_token: lease.fencing_token,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert_eq!(result.output, Value::text("v3"));
    db.release_fenced(&lease).await.unwrap();
    assert_eq!(
        versions
            .migrate_paused(&db, &req, "again", 20_000)
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn rejecting_a_lost_pending_input_preserves_both_values() {
    let Some(db) = store().await else { return };
    let (versions, calls) = registry(Behavior::Valid).await;
    let mut before = pause(&db).await;
    before
        .pending
        .get_mut("step-1")
        .unwrap()
        .push(Value::text("second"));
    db.save(before.clone()).await.unwrap();
    let req = request(&versions, &before).await;
    let result = versions.migrate_paused(&db, &req, "worker", 10_000).await;
    assert!(
        matches!(result, Err(DurableMigrationError::Rejected(_))),
        "{result:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!before.events.is_empty());
    assert_eq!(db.read(RUN).await.unwrap(), before.events);
    assert_eq!(db.load(RUN).await.unwrap(), Some(before));
}

#[tokio::test]
async fn failures_and_expired_lease_do_not_change_source_or_audit() {
    let Some(db) = store().await else { return };
    let before = pause(&db).await;
    for mode in [
        Behavior::InvalidSchema,
        Behavior::RewriteHistory,
        Behavior::DropPending,
        Behavior::Stalled,
    ] {
        let (versions, calls) = registry(mode).await;
        let req = request(&versions, &before).await;
        let ttl = if matches!(mode, Behavior::Stalled) {
            80
        } else {
            20_000
        };
        let error = versions
            .migrate_paused(&db, &req, "failed", ttl)
            .await
            .unwrap_err();
        if matches!(mode, Behavior::Stalled) {
            assert!(
                matches!(error, DurableMigrationError::Store(DurableError::Fenced)),
                "{error:?}"
            );
        } else {
            assert!(
                matches!(error, DurableMigrationError::Rejected(_)),
                "{error:?}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        assert_eq!(db.load(RUN).await.unwrap(), Some(before.clone()));
        assert!(!before.events.is_empty());
        assert_eq!(db.read(RUN).await.unwrap(), before.events);
    }
    let (versions, _) = registry(Behavior::Valid).await;
    let req = request(&versions, &before).await;
    versions
        .migrate_paused(&db, &req, "retry", 20_000)
        .await
        .unwrap();
}

#[tokio::test]
async fn rejects_foreign_stale_running_and_conflicting_migrations_before_dispatch() {
    let Some(db) = store().await else { return };
    let (versions, calls) = registry(Behavior::Valid).await;
    let before = pause(&db).await;
    let req = request(&versions, &before).await;
    let mut foreign = req.clone();
    foreign.tenant_id = "tenant-b".into();
    let mut stale = req.clone();
    stale.expected_revision += 1;
    let mut wrong = req.clone();
    wrong.plan.digest[0] ^= 1;
    for invalid in [foreign, stale, wrong] {
        assert!(versions
            .migrate_paused(&db, &invalid, "worker", 20_000)
            .await
            .is_err());
    }
    let mut live = before.clone();
    live.status = CheckpointStatus::InProgress;
    db.save(live).await.unwrap();
    assert!(versions
        .migrate_paused(&db, &req, "worker", 20_000)
        .await
        .is_err());
    db.save(before).await.unwrap();
    let lease = db.acquire_run_lease(RUN, "other", 20_000).await.unwrap();
    assert!(matches!(
        versions.migrate_paused(&db, &req, "worker", 20_000).await,
        Err(DurableMigrationError::Store(DurableError::Conflict))
    ));
    db.release_fenced(&lease).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn tcp_lost_migration_reply_reconciles_after_replica_exit() {
    let Some(db) = store().await else { return };
    let (versions, calls) = registry(Behavior::Valid).await;
    let req = request(&versions, &pause(&db).await).await;
    let (mut server, client) = start_postgres_replica(db.namespace(), "exit").await;
    let result = versions
        .migrate_paused(&client, &req, "original", 10_000)
        .await;
    assert!(
        matches!(
            result,
            Err(DurableMigrationError::Store(DurableError::Unknown { .. }))
        ),
        "{result:?}"
    );
    let status = tokio::time::timeout(Duration::from_secs(10), server.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(72));
    let (mut standby, replacement) = start_postgres_replica(db.namespace(), "normal").await;
    let receipt = versions
        .migrate_paused(&replacement, &req, "replacement", 10_000)
        .await
        .unwrap();
    assert_eq!(receipt.checkpoint_version, req.expected_revision + 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let events = replacement.read(RUN).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::MigrationApplied)
            .count(),
        1
    );
    assert_eq!(replacement.load(RUN).await.unwrap().unwrap().events, events);
    standby.kill().await.unwrap();
}

#[tokio::test]
async fn concurrent_requests_do_not_both_transform_the_same_snapshot() {
    let Some(db) = store().await else { return };
    let (versions, calls) = registry(Behavior::Stalled).await;
    let req = request(&versions, &pause(&db).await).await;
    let mut rival = req.clone();
    rival.migration_id = "different-id".into();
    let (left, right) = tokio::join!(
        versions.migrate_paused(&db, &req, "worker-a", 10_000),
        versions.migrate_paused(&db, &rival, "worker-b", 10_000)
    );
    assert_ne!(left.is_ok(), right.is_ok(), "{left:?} {right:?}");
    let (winner, loser) = if left.is_ok() {
        (&req, &rival)
    } else {
        (&rival, &req)
    };
    assert!(versions
        .migrate_paused(&db, loser, "retry", 10_000)
        .await
        .is_err());
    assert_eq!(
        versions
            .migrate_paused(&db, winner, "retry", 10_000)
            .await
            .unwrap(),
        left.or(right).unwrap()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
