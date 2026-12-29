use super::*;
use parrot_agent_durable::{
    postgres::{PgPool, PostgresAgentStore},
    ChildJournalMode, ChildRunAdmission, JournalStatus, RunJournal,
};
use parrot_orchestration_core::NodeOutcome;

#[path = "worker.rs"]
mod worker;

async fn store(app: &str, tenant: &str) -> Arc<PostgresAgentStore> {
    let url =
        std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").expect("isolated PostgreSQL required");
    let db = PostgresAgentStore::new(PgPool::connect(&url).await.unwrap(), app, "runtime", tenant)
        .unwrap();
    db.migrate().await.unwrap();
    Arc::new(db)
}

use super::agent_receipt::context;

#[cfg(feature = "receipt-http")]
async fn legacy_split(prior_default: bool) {
    use super::agent_receipt::provider_pending::{check_split_recovery, pending_with_ledger};
    let app = uuid::Uuid::new_v4().to_string();
    let journal = Arc::new(MemoryStore::default());
    let driver = pending_with_ledger(journal.clone(), store(&app, "merchant").await, &app).await;
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    sqlx::query(
        "create temporary table parrot_agent_children as
         select application_id,runtime_id,tenant_id,child_id,binding,revision,record
         from parrot_agent_children where application_id=$1",
    )
    .bind(&app)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("alter table pg_temp.parrot_agent_children add primary key(application_id,runtime_id,tenant_id,child_id)")
        .execute(&pool).await.unwrap();
    if prior_default {
        sqlx::query("alter table pg_temp.parrot_agent_children add column journal_required boolean not null default false")
            .execute(&pool).await.unwrap();
    }
    let peer = Arc::new(PostgresAgentStore::new(pool, &app, "runtime", "merchant").unwrap());
    peer.migrate().await.unwrap();
    peer.migrate().await.unwrap();
    check_split_recovery(journal, driver, peer, &app).await;
}

#[cfg(feature = "receipt-http")]
#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn legacy_split_postgres_without_flag() {
    legacy_split(false).await;
}

#[cfg(feature = "receipt-http")]
#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn legacy_split_postgres_with_old_default() {
    legacy_split(true).await;
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn journal_admission_migration_keeps_old_records_and_detects_local_history() {
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let app = uuid::Uuid::new_v4().to_string();
    // Keep the pre-upgrade table private to this database session.
    sqlx::query(
        "create temporary table parrot_agent_children (
        application_id text not null, runtime_id text not null, tenant_id text not null,
        child_id text not null, binding bytea, revision bigint not null, record bytea not null,
        primary key(application_id,runtime_id,tenant_id,child_id))",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "insert into parrot_agent_children values ($1,'runtime','merchant','child',$2,7,$3)",
    )
    .bind(&app)
    .bind([9u8; 32].as_slice())
    .bind(serde_json::to_vec(&child()).unwrap())
    .execute(&pool)
    .await
    .unwrap();
    let db = PostgresAgentStore::new(pool.clone(), &app, "runtime", "merchant").unwrap();
    db.migrate().await.unwrap();
    db.migrate().await.unwrap();
    assert_eq!(
        db.read_bound("child", [9; 32]).await.unwrap(),
        Some((child(), 7))
    );
    assert!(db.requires_journal("child").await.unwrap());
    let mut legacy = parrot_agent_durable::Journal::create(
        agent_graph(),
        "child".into(),
        AgentValue::Text("existing".into()),
    )
    .unwrap();
    db.commit(&mut legacy).await.unwrap();
    assert!(db.requires_journal("child").await.unwrap());
    assert!(db
        .migrate_child_journal_mode(&child(), Some([9; 32]), 7, ChildJournalMode::Unjournaled)
        .await
        .is_err());
    let foreign = PostgresAgentStore::new(pool.clone(), &app, "runtime", "other").unwrap();
    foreign.admit_bound(child(), [9; 32]).await.unwrap();
    assert!(!foreign.requires_journal("child").await.unwrap());
    let current = PostgresAgentStore::new(pool, &app, "runtime", "current").unwrap();
    current.admit_journaled(child(), [9; 32]).await.unwrap();
    current.migrate().await.unwrap();
    assert!(current.requires_journal("child").await.unwrap());
    assert_eq!(db.revision("child").await.unwrap(), 7);
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn legacy_mode_postgres_migration_fences_concurrent_classification() {
    use ChildJournalMode::*;
    let app = uuid::Uuid::new_v4().to_string();
    let db = store(&app, "merchant").await;
    let peer = store(&app, "merchant").await;
    let foreign = store(&app, "other").await;
    let pool = PgPool::connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let original = child();
    let digest = Some([6; 32]);
    sqlx::query(
        "insert into parrot_agent_children
        (application_id,runtime_id,tenant_id,child_id,binding,revision,record)
        values ($1,'runtime','merchant','child',$2,7,$3)",
    )
    .bind(&app)
    .bind([6u8; 32].as_slice())
    .bind(serde_json::to_vec(&original).unwrap())
    .execute(&pool)
    .await
    .unwrap();
    assert!(db.requires_journal("child").await.unwrap());
    assert!(foreign
        .migrate_child_journal_mode(&original, digest, 7, Unjournaled)
        .await
        .is_err());
    assert!(db
        .migrate_child_journal_mode(&original, None, 7, Unjournaled)
        .await
        .is_err());
    let mut wrong = original.clone();
    wrong.step_id = "different".into();
    assert!(db
        .migrate_child_journal_mode(&wrong, digest, 7, Required)
        .await
        .is_err());
    let (yes, no) = tokio::join!(
        db.migrate_child_journal_mode(&original, digest, 7, Required),
        peer.migrate_child_journal_mode(&original, digest, 7, Unjournaled),
    );
    let (winner, loser) = match (yes, no) {
        (
            Ok(8),
            Err(StoreError::VersionConflict {
                expected: 7,
                actual: 8,
            }),
        ) => (Required, Unjournaled),
        (
            Err(StoreError::VersionConflict {
                expected: 7,
                actual: 8,
            }),
            Ok(8),
        ) => (Unjournaled, Required),
        outcome => panic!("unexpected concurrent migration outcomes: {outcome:?}"),
    };
    assert_eq!(
        db.requires_journal("child").await.unwrap(),
        winner == Required
    );
    assert_eq!(
        db.migrate_child_journal_mode(&original, digest, 8, winner)
            .await
            .unwrap(),
        8
    );
    assert!(peer
        .migrate_child_journal_mode(&original, digest, 8, loser)
        .await
        .is_err());
    assert!(db.update_if_revision(original.clone(), 7).await.is_err());
    assert_eq!(
        peer.read_bound("child", [6; 32]).await.unwrap(),
        Some((original, 8))
    );
}

#[cfg(feature = "receipt-http")]
#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn omitted_journal_postgres() {
    let app = uuid::Uuid::new_v4().to_string();
    super::agent_receipt::provider_pending::omitted_journal(
        store(&app, "merchant").await,
        store(&app, "merchant").await,
        &app,
    )
    .await;
}

#[cfg(feature = "receipt-http")]
#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn provider_pending_restores_meter_across_connections() {
    let app = uuid::Uuid::new_v4().to_string();
    super::agent_receipt::provider_pending::settle(
        store(&app, "merchant").await,
        store(&app, "merchant").await,
        &app,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn journal_interruption_independent_connections() {
    for after in [true, false] {
        for abort in [true, false] {
            for status in [
                ChildRunStatus::Completed,
                ChildRunStatus::Failed,
                ChildRunStatus::Cancelled,
            ] {
                let app = uuid::Uuid::new_v4().to_string();
                super::agent_receipt::interrupt_journal(
                    &app,
                    store(&app, "merchant").await,
                    store(&app, "merchant").await,
                    after,
                    abort,
                    status,
                )
                .await;
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn drop_during_terminal_cas_recovers_from_an_independent_connection() {
    for after in [false, true] {
        let app = uuid::Uuid::new_v4().to_string();
        super::agent_receipt::abort_terminal_write(
            &app,
            store(&app, "merchant").await,
            store(&app, "merchant").await,
            after,
        )
        .await;
    }
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn stopped_journal_recovery_is_fenced_across_connections() {
    for cancel in [false, true] {
        let app = uuid::Uuid::new_v4().to_string();
        super::agent_receipt::concurrent_stops(
            &app,
            store(&app, "merchant").await,
            store(&app, "merchant").await,
            cancel,
        )
        .await;
    }
}

fn child() -> ChildRunRecord {
    ChildRunRecord {
        child_run_id: "child".into(),
        parent_run_id: "parent".into(),
        node_id: "agent".into(),
        step_id: "one".into(),
        status: ChildRunStatus::Running,
        error: None,
        result: None,
    }
}

#[cfg(feature = "receipt-http")]
#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn provider_reservation_survives_independent_settlement() {
    use parrot_agent_durable::{Journal, JournalUsage};
    use parrot_agent_providers::{text_request, MockProvider};
    let app = uuid::Uuid::new_v4().to_string();
    let db = store(&app, "merchant").await;
    let peer = store(&app, "merchant").await;
    db.admit_bound(child(), [1; 32]).await.unwrap();
    let mut journal =
        Journal::create(agent_graph(), "child".into(), AgentValue::Text("q".into())).unwrap();
    journal.usage = Some(JournalUsage {
        limit: parrot_agent_core::UsageBudget {
            max_bytes: 16,
            max_calls: 1,
            ..Default::default()
        },
        totals: Default::default(),
    });
    db.commit(&mut journal).await.unwrap();
    journal
        .record(parrot_agent_core::AgentEvent::NodeStarted {
            event_id: "child:step:1:start".into(),
            run_id: "child".into(),
            step_id: "child:step:1".into(),
            node_id: "agent-node".into(),
        })
        .unwrap();
    journal.status = JournalStatus::ProviderReserved {
        provider_id: "p".into(),
        request_id: "child:step:1".into(),
        input_bytes: 12,
    };
    db.commit(&mut journal).await.unwrap();
    let mut cancelled = child();
    cancelled.status = ChildRunStatus::Cancelled;
    assert!(peer.update_if_revision(cancelled, 0).await.is_err());
    let mut downgrade = peer.restore("child").await.unwrap();
    downgrade.status = JournalStatus::ProviderPending {
        provider_id: "p".into(),
        request_id: "child:step:1".into(),
    };
    assert!(peer.commit(&mut downgrade).await.is_err());
    let version = journal.checkpoint.version;
    let left = GraphRunner::new(agent_graph())
        .unwrap()
        .with_journal(db.clone());
    let right = GraphRunner::new(agent_graph())
        .unwrap()
        .with_journal(peer.clone());
    let mut response = MockProvider::response(&text_request("child:step:1", "q"), "answer", "p");
    response.usage.input_bytes = 2;
    response.usage.output_bytes = 5;
    assert!(left
        .resolve_provider_receipt("child", version, response.clone())
        .await
        .is_err());
    assert_eq!(peer.restore("child").await.unwrap(), journal);
    response.usage.output_bytes = 4;
    let (a, b) = tokio::join!(
        left.resolve_provider_receipt("child", version, response.clone()),
        right.resolve_provider_receipt("child", version, response)
    );
    assert_ne!(a.is_ok(), b.is_ok(), "{a:?} {b:?}");
    let saved = peer.restore("child").await.unwrap();
    assert_eq!(saved, a.or(b).unwrap());
    assert_eq!(saved.status, JournalStatus::Completed);
    let totals = saved.usage.unwrap().totals;
    assert_eq!((totals.calls, totals.bytes), (1, 16));
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn shared_admission_cas_quarantine_and_tenant_isolation() {
    let app = uuid::Uuid::new_v4().to_string();
    let a = store(&app, "merchant").await;
    let b = store(&app, "merchant").await;
    let other = store(&app, "foreign").await;
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..16 {
        let db = if i % 2 == 0 { a.clone() } else { b.clone() };
        tasks.spawn(async move { db.admit_bound(child(), [1; 32]).await.unwrap() });
    }
    let mut owners = 0;
    while let Some(result) = tasks.join_next().await {
        owners += usize::from(matches!(result.unwrap(), ChildRunAdmission::Created(_)));
    }
    assert_eq!(owners, 1);
    assert!(other.get("child").await.unwrap().is_none());
    assert!(b.admit_bound(child(), [2; 32]).await.is_err());
    assert!(b.admit_with_status(child()).await.is_err());
    let mut other_parent = child();
    other_parent.parent_run_id = "other".into();
    assert!(b.admit_bound(other_parent, [1; 32]).await.is_err());
    let mut done = child();
    done.status = ChildRunStatus::Completed;
    done.result = Some(AgentValue::Text("verified".into()));
    assert!(b.update(done.clone()).await.is_err());
    let mut changed = done.clone();
    changed.result = Some(AgentValue::Text("other".into()));
    let (x, y) = tokio::join!(
        a.update_if_revision(done.clone(), 0),
        b.update_if_revision(changed.clone(), 0)
    );
    assert!(matches!(
        (&x, &y),
        (Ok(1), Err(StoreError::VersionConflict { actual: 1, .. }))
            | (Err(StoreError::VersionConflict { actual: 1, .. }), Ok(1))
    ));
    let loser = if x.is_ok() { changed } else { done };
    assert!(b.update_if_revision(loser, 1).await.is_err());
    let mut quarantine = child();
    quarantine.status = ChildRunStatus::Failed;
    quarantine.error = Some("invalid result".into());
    assert!(a
        .quarantine_completed_if_revision(quarantine.clone(), 0)
        .await
        .is_err());
    assert_eq!(
        b.quarantine_completed_if_revision(quarantine, 1)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        a.get("child").await.unwrap().unwrap().status,
        ChildRunStatus::Failed
    );
    assert_eq!(a.revision("child").await.unwrap(), 2);
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn independent_journals_reject_stale_or_substituted_history() {
    use parrot_agent_durable::Journal;
    let app = uuid::Uuid::new_v4().to_string();
    let a = store(&app, "merchant").await;
    let b = store(&app, "merchant").await;
    let mut first = Journal::create(
        agent_graph(),
        "paid".into(),
        AgentValue::Text("order".into()),
    )
    .unwrap();
    let mut second = first.clone();
    let (x, y) = tokio::join!(a.commit(&mut first), b.commit(&mut second));
    assert_ne!(x.is_ok(), y.is_ok());
    assert_eq!(first.checkpoint.version + second.checkpoint.version, 1);
    let mut current = a.restore("paid").await.unwrap();
    let mut forged = Journal::create(
        agent_graph(),
        "paid".into(),
        AgentValue::Text("changed".into()),
    )
    .unwrap();
    forged.checkpoint.version = current.checkpoint.version;
    assert!(b.commit(&mut forged).await.is_err());
    current.transition(JournalStatus::Paused, "review").unwrap();
    a.commit(&mut current).await.unwrap();
    assert_eq!(b.restore("paid").await.unwrap(), current);
    assert!(matches!(
        store(&app, "other").await.restore("paid").await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn executing_child_rejects_late_terminal_writes_until_journal_settles() {
    use parrot_agent_durable::Journal;
    let app = uuid::Uuid::new_v4().to_string();
    let db = store(&app, "merchant").await;
    let stale = store(&app, "merchant").await;
    db.admit_bound(child(), [1; 32]).await.unwrap();
    let mut journal = Journal::create(
        agent_graph(),
        "child".into(),
        AgentValue::Text("order".into()),
    )
    .unwrap();
    db.commit(&mut journal).await.unwrap();
    journal.status = JournalStatus::Executing;
    db.commit(&mut journal).await.unwrap();
    for status in [
        ChildRunStatus::Cancelled,
        ChildRunStatus::Failed,
        ChildRunStatus::Completed,
    ] {
        let mut late = child();
        late.status = status;
        if late.status == ChildRunStatus::Completed {
            late.result = Some(AgentValue::Text("unverified".into()));
        } else {
            late.error = Some("late worker".into());
        }
        let result = stale.update_if_revision(late, 0).await;
        assert!(matches!(result, Err(StoreError::Failure(_))), "{result:?}");
        assert_eq!(
            db.read_bound("child", [1; 32]).await.unwrap(),
            Some((child(), 0))
        );
    }
    journal
        .transition(JournalStatus::Cancelled, "confirmed cancellation")
        .unwrap();
    db.commit(&mut journal).await.unwrap();
    let mut terminal = child();
    terminal.status = ChildRunStatus::Cancelled;
    terminal.error = Some("confirmed cancellation".into());
    assert_eq!(db.update_if_revision(terminal, 0).await.unwrap(), 1);
}

// The controller pauses standby replay before allowing a specific test write.
fn handoff_barrier(phase: &str) -> bool {
    if std::env::var("PARROT_TEST_HANDOFF_ROLE").ok() != Some(format!("owner-{phase}")) {
        return false;
    }
    println!("AGENT_BEFORE_COMMIT {phase}");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "commit");
    true
}

fn lost_ack(phase: &str) -> ! {
    println!("AGENT_ACK_LOST {phase}");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    std::process::exit(78)
}

struct CrashAfterCommit(Arc<PostgresAgentStore>);
#[async_trait]
impl RunJournal for CrashAfterCommit {
    async fn restore(&self, id: &str) -> Result<parrot_agent_durable::Journal, StoreError> {
        self.0.restore(id).await
    }
    async fn commit(&self, run: &mut parrot_agent_durable::Journal) -> Result<(), StoreError> {
        if run.status == JournalStatus::Completed && handoff_barrier("journal") {
            let result = self.0.commit(run).await;
            assert!(
                matches!(&result, Err(StoreError::CommitUnknown(id))
                if id == &run.checkpoint.run_id),
                "{result:?}"
            );
            lost_ack("journal");
        }
        self.0.commit(run).await?;
        if run.status == JournalStatus::Completed {
            std::process::exit(77);
        }
        Ok(())
    }
}

struct Once(PgPool);
#[async_trait]
impl AgentNodeExecutor for Once {
    async fn execute(
        &self,
        _: &AgentNodeDefinition,
        ctx: AgentNodeContext,
    ) -> Result<NodeResult, parrot_agent_runtime::RuntimeError> {
        let app = ctx.metadata.get("parrot.application_id").unwrap();
        let AgentValue::Text(app) = app else { panic!() };
        parrot_agent_runtime::RunUsage::charge(parrot_agent_core::UsageTotals {
            calls: 2,
            bytes: 32,
            cost_micros: 123,
            input_tokens: 9,
            output_tokens: 4,
        })
        .unwrap();
        let interrupted = handoff_barrier("charge");
        let result = self
            .0
            .execute(sqlx::query("insert into agent_test_charges(app) values($1)").bind(app))
            .await;
        if interrupted {
            assert!(
                matches!(
                    &result,
                    Err(sqlx::Error::Io(_)) | Err(sqlx::Error::Database(_))
                ),
                "{result:?}"
            );
            lost_ack("charge");
        }
        result.unwrap();
        Ok(NodeResult {
            output: AgentValue::Text("paid".into()),
            events: vec![],
        })
    }
}
use sqlx::Executor;

async fn prepare_charges(pool: &PgPool) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(hashtext('agent_test_charges'))")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("create table if not exists agent_test_charges(app text not null)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated PARROT_ORCHESTRATION_DATABASE_URL"]
async fn restart_between_journal_and_child_commit_does_not_charge_twice() {
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    let node = workflow_node("agent", ACTIVITY);
    let runner = child_runner(Arc::new(Once(pool.clone())));
    if let Ok(app) = std::env::var("PARROT_AGENT_CRASH_FIXTURE") {
        let db = store(&app, "merchant").await;
        let activity = AgentActivity::new(runner)
            .with_journal(Arc::new(CrashAfterCommit(db.clone())))
            .with_child_run_store(db);
        let _ = activity.execute(&node, context(&app)).await;
        panic!("worker did not exit at commit");
    }
    prepare_charges(&pool).await;
    let app = uuid::Uuid::new_v4().to_string();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "postgres::restart_between_journal_and_child_commit_does_not_charge_twice",
            "--ignored",
            "--nocapture",
        ])
        .env("PARROT_AGENT_CRASH_FIXTURE", &app)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(77));
    let db = store(&app, "merchant").await;
    let id = "parent/agent/agent/one";
    assert_eq!(
        db.get(id).await.unwrap().unwrap().status,
        ChildRunStatus::Running
    );
    assert_eq!(
        db.restore(id).await.unwrap().status,
        JournalStatus::Completed
    );
    let mut late = db.get(id).await.unwrap().unwrap();
    late.status = ChildRunStatus::Cancelled;
    assert!(db.update_if_revision(late.clone(), 0).await.is_err());
    late.status = ChildRunStatus::Completed;
    late.result = Some(AgentValue::Text("substituted".into()));
    assert!(db.update_if_revision(late, 0).await.is_err());
    assert_eq!(db.revision(id).await.unwrap(), 0);
    let activity = AgentActivity::new(runner)
        .with_journal(db.clone())
        .with_child_run_store(db.clone());
    let mut wrong = context(&app);
    wrong.tenant_id = "other".into();
    assert!(activity
        .resolution_proof(&node, &wrong, "parent:one")
        .await
        .is_err());
    assert!(activity.execute(&node, wrong).await.is_err());
    let mut wrong = context(&app);
    wrong.input = OrchestrationValue::text("substitute");
    assert!(activity
        .resolution_proof(&node, &wrong, "parent:one")
        .await
        .is_err());
    assert!(activity.execute(&node, wrong).await.is_err());
    let ctx = context(&app);
    assert!(activity
        .resolution_proof(&node, &ctx, "parent:two")
        .await
        .is_err());
    assert!(
        matches!(activity.resolution_proof(&node,&ctx,"parent:one").await.unwrap(),
        parrot_orchestration_runtime::ResolutionProof::Metered { output, usage, steps: 1 }
        if output == OrchestrationValue::text("paid") && usage.external_calls == 2
        && usage.bytes == 32 && usage.cost_micros == 123)
    );
    assert_eq!(db.revision(id).await.unwrap(), 0);
    assert!(
        matches!(activity.recover_attempt(&node,&ctx).await.unwrap(),
        Some(NodeOutcome::Completed { output, .. }) if output == OrchestrationValue::text("paid"))
    );
    assert_eq!(db.revision(id).await.unwrap(), 1);
    for _ in 0..2 {
        let activity = activity.child_attempt().unwrap();
        let ctx = context(&app);
        let NodeOutcome::Completed { output, .. } =
            activity.execute(&node, ctx.clone()).await.unwrap()
        else {
            panic!("missing recovered child result")
        };
        assert_eq!(output, OrchestrationValue::text("paid"));
        assert_eq!(activity.child_steps(), Some(1));
        assert_eq!(
            activity.usage(&node, &ctx, &output, Default::default()),
            parrot_orchestration_runtime::ResourceCost {
                external_calls: 2,
                bytes: 32,
                cost_micros: 123,
            }
        );
    }
    assert_eq!(db.revision(id).await.unwrap(), 1);
    assert_eq!(
        db.get(id).await.unwrap().unwrap().status,
        ChildRunStatus::Completed
    );
    let charges: i64 = sqlx::query_scalar("select count(*) from agent_test_charges where app=$1")
        .bind(&app)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(charges, 1);
}
