use super::*;
use parrot_orchestration_core::{
    CompatibilityMode, NodeContext, OrchestrationValue as Value, RunState, SchemaDescriptor,
    SchemaError, SchemaKind, SchemaRegistry, SchemaSource, SchemaValidator,
};
use parrot_workflow_core::{HumanTaskStatus, MemoryHumanTaskStore};

fn namespace() -> DurableNamespace {
    DurableNamespace::new("shop", "rt", "tenant", "order")
}

fn context() -> NodeContext {
    NodeContext {
        application_id: "shop".into(),
        runtime_id: "rt".into(),
        tenant_id: "tenant".into(),
        run_id: "order".into(),
        node_id: "review".into(),
        step_id: "step".into(),
        attempt: 1,
        flow_version: 1,
        input: Value::Null,
        state: RunState::new(Value::Null),
        metadata: Default::default(),
        trace: Default::default(),
        capabilities: Default::default(),
        budget: Default::default(),
        deadline_unix_ms: None,
    }
}

fn approval() -> HumanTaskRecord {
    HumanTaskRecord {
        task_id: "review".into(),
        run_id: "order".into(),
        tenant_id: "tenant".into(),
        assignee: "alice".into(),
        candidate_groups: vec!["ops".into()],
        title: "Review".into(),
        input: Value::Null,
        status: HumanTaskStatus::Created,
        due_unix_ms: None,
        version: 0,
        result: None,
    }
}

fn event() -> ExternalEvent {
    ExternalEvent {
        event_id: "event".into(),
        tenant_id: "tenant".into(),
        correlation_key: "order".into(),
        event_type: "paid".into(),
        payload: Value::text("confirmed"),
        occurred_unix_ms: 1,
        source: "billing".into(),
    }
}

fn output() -> SchemaDescriptor {
    SchemaDescriptor::native("decision", 1, SchemaKind::Text).unwrap()
}

async fn check_bound_decision(store: &dyn HumanTaskStore) {
    let initial = approval();
    let ctx = context();
    let schema = output();
    for decision in [
        HumanTaskDecision::Approve {
            output: Value::Null,
        },
        HumanTaskDecision::Reject {
            output: Value::Integer(1),
        },
    ] {
        assert!(store
            .complete("review", "tenant", "alice", 0, decision)
            .await
            .is_err());
        assert_eq!(store.get("review").await.unwrap().as_ref(), Some(&initial));
    }
    let saved = store
        .complete(
            "review",
            "tenant",
            "alice",
            0,
            HumanTaskDecision::Approve {
                output: Value::text("yes"),
            },
        )
        .await
        .unwrap();
    assert_eq!(saved.version, 1);
    assert_eq!(
        store
            .read_task(&initial, &ctx, &schema)
            .await
            .unwrap()
            .as_ref(),
        Some(&saved)
    );
    assert_eq!(
        store.open_task(initial, &ctx, &schema).await.unwrap(),
        saved
    );
}

async fn check_binding(store: &dyn HumanTaskStore) {
    for axis in 0..10 {
        let mut ctx = context();
        let mut schema = output();
        let mut task = approval();
        match axis {
            0 => ctx.application_id.push('2'),
            1 => ctx.runtime_id.push('2'),
            2 => ctx.node_id.push('2'),
            3 => ctx.flow_version += 1,
            4 => task.assignee = "different".into(),
            5 => task.candidate_groups.clear(),
            6 => schema.version += 1,
            7 => {
                ctx.deadline_unix_ms = Some(u64::MAX);
                task.due_unix_ms = ctx.deadline_unix_ms;
            }
            8 => schema.kind = SchemaKind::Any,
            _ => ctx.step_id.push('2'),
        }
        assert!(
            store.read_task(&task, &ctx, &schema).await.is_err(),
            "read axis {axis}"
        );
        assert!(
            store.open_task(task, &ctx, &schema).await.is_err(),
            "open axis {axis}"
        );
    }
}

#[tokio::test]
async fn approval_probe_does_not_create_or_upgrade_direct_tasks() {
    let root = tempfile::tempdir().unwrap();
    let file = FileHumanTaskStore::new(root.path());
    let memory = MemoryHumanTaskStore::default();
    for store in [&file as &dyn HumanTaskStore, &memory] {
        assert!(store
            .read_task(&approval(), &context(), &output())
            .await
            .unwrap()
            .is_none());
        assert!(store.get("review").await.unwrap().is_none());
        store.create(approval()).await.unwrap();
        assert!(store
            .read_task(&approval(), &context(), &output())
            .await
            .is_err());
        assert!(store
            .open_task(approval(), &context(), &output())
            .await
            .is_err());
        assert_eq!(store.get("review").await.unwrap(), Some(approval()));
    }
}

#[tokio::test]
async fn invalid_terminal_receipts_cannot_resume_workflow() {
    let root = tempfile::tempdir().unwrap();
    let file = FileHumanTaskStore::new(root.path());
    file.open_task(approval(), &context(), &output())
        .await
        .unwrap();
    let path = file.store.path("human-tasks", "review");
    let original = file.load("review").await.unwrap().unwrap();
    for (status, result, version) in [
        (HumanTaskStatus::Approved, None, 1),
        (HumanTaskStatus::Rejected, Some(Value::Integer(1)), 1),
        (HumanTaskStatus::Cancelled, Some(Value::text("yes")), 1),
        (HumanTaskStatus::Approved, Some(Value::text("yes")), 2),
    ] {
        let mut stored = original.clone();
        let StoredHumanTask::Workflow { task, .. } = &mut stored else {
            panic!()
        };
        task.status = status;
        task.result = result;
        task.version = version;
        file.store.write(&path, &stored).await.unwrap();
        assert!(file
            .read_task(&approval(), &context(), &output())
            .await
            .is_err());
        assert!(file
            .open_task(approval(), &context(), &output())
            .await
            .is_err());
    }
}

struct OnlyYes(SchemaDescriptor);

impl SchemaValidator for OnlyYes {
    fn descriptor(&self) -> &SchemaDescriptor {
        &self.0
    }
    fn validate(&self, value: &Value) -> Result<(), SchemaError> {
        if value == &Value::text("yes") {
            Ok(())
        } else {
            Err(SchemaError::Registry("expected yes".into()))
        }
    }
    fn accepts_schema(&self, other: &SchemaDescriptor) -> bool {
        other == &self.0
    }
}

#[tokio::test]
async fn approval_requires_registered_validator_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let schema = SchemaDescriptor::scheme(
        "review",
        1,
        b"(equal? value \"yes\")".to_vec(),
        SchemaKind::Text,
    )
    .unwrap();
    let mut schemas = SchemaRegistry::default();
    let key = schemas
        .register_validator(
            Arc::new(OnlyYes(schema.clone())),
            CompatibilityMode::Exact,
            vec![],
        )
        .unwrap();
    schemas.freeze(&key).unwrap();
    let registry = Arc::new(schemas);
    let file = || FileHumanTaskStore::new(root.path());
    let memory = MemoryHumanTaskStore::default().with_schemas(registry.clone());
    let bound = file().with_schemas(registry.clone());
    let approve = |s| HumanTaskDecision::Approve {
        output: Value::text(s),
    };
    assert!(file()
        .open_task(approval(), &context(), &schema)
        .await
        .is_err());
    for store in [&memory as &dyn HumanTaskStore, &bound] {
        store
            .open_task(approval(), &context(), &schema)
            .await
            .unwrap();
        assert!(store
            .complete("review", "tenant", "alice", 0, approve("no"))
            .await
            .is_err());
        assert_eq!(store.get("review").await.unwrap(), Some(approval()));
    }
    assert!(file()
        .complete("review", "tenant", "alice", 0, approve("yes"))
        .await
        .is_err());
    let saved = file()
        .with_schemas(registry.clone())
        .complete("review", "tenant", "alice", 0, approve("yes"))
        .await
        .unwrap();
    assert!(file()
        .read_task(&approval(), &context(), &schema)
        .await
        .is_err());
    assert_eq!(
        file()
            .with_schemas(registry)
            .read_task(&approval(), &context(), &schema)
            .await
            .unwrap(),
        Some(saved)
    );
}

#[tokio::test]
async fn memory_binds_output_before_consuming_the_approval() {
    let store = MemoryHumanTaskStore::default();
    store
        .open_task(approval(), &context(), &output())
        .await
        .unwrap();
    check_bound_decision(&store).await;
    check_binding(&store).await;
}

#[tokio::test]
async fn reopened_file_preserves_output_before_and_after_completion() {
    let root = tempfile::tempdir().unwrap();
    let open = || FileHumanTaskStore::new(root.path());
    open()
        .open_task(approval(), &context(), &output())
        .await
        .unwrap();
    check_bound_decision(&open()).await;
    check_binding(&open()).await;
}

#[tokio::test]
async fn competing_file_admissions_cannot_change_the_output_contract() {
    let root = tempfile::tempdir().unwrap();
    let first = FileHumanTaskStore::new(root.path());
    let second = FileHumanTaskStore::new(root.path());
    let text = output();
    let flag = SchemaDescriptor::native("decision", 2, SchemaKind::Bool).unwrap();
    let ctx = context();
    let (a, b) = tokio::join!(
        first.open_task(approval(), &ctx, &text),
        second.open_task(approval(), &ctx, &flag)
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let winner = if a.is_ok() { text } else { flag };
    assert_eq!(
        first.read_task(&approval(), &ctx, &winner).await.unwrap(),
        Some(approval())
    );
}

async fn check_completion(store: &dyn HumanTaskStore) {
    for scenario in ["expired", "version", "blank"] {
        let mut task = approval();
        task.task_id = scenario.into();
        match scenario {
            "expired" => task.due_unix_ms = Some(1),
            "version" => task.version = u64::MAX,
            _ => task.assignee.clear(),
        }
        store.create(task.clone()).await.unwrap();
        for decision in [
            HumanTaskDecision::Approve {
                output: Value::Null,
            },
            HumanTaskDecision::Reject {
                output: Value::Null,
            },
            HumanTaskDecision::Cancel,
        ] {
            assert!(
                store
                    .complete(scenario, "tenant", &task.assignee, task.version, decision)
                    .await
                    .is_err(),
                "{scenario}"
            );
            assert_eq!(store.get(scenario).await.unwrap().as_ref(), Some(&task));
        }
    }
    store.create(approval()).await.unwrap();
    let done = store
        .complete(
            "review",
            "tenant",
            "ops",
            0,
            HumanTaskDecision::Approve {
                output: Value::text("ok"),
            },
        )
        .await
        .unwrap();
    assert_eq!(done.version, 1);
    assert!(store
        .complete("review", "tenant", "alice", 1, HumanTaskDecision::Cancel)
        .await
        .is_err());
    assert_eq!(store.get("review").await.unwrap(), Some(done));
}

#[tokio::test]
async fn memory_approval_checks_time_identity_and_version_before_mutating() {
    check_completion(&MemoryHumanTaskStore::default()).await;
}

#[tokio::test]
async fn file_approval_checks_time_identity_and_version_before_mutating() {
    let root = tempfile::tempdir().unwrap();
    check_completion(&FileHumanTaskStore::new(root.path())).await;
}

#[tokio::test]
async fn concurrent_approval_has_one_persisted_winner() {
    let root = tempfile::tempdir().unwrap();
    let open = || FileHumanTaskStore::new_scoped(root.path(), &namespace());
    let first = open();
    let second = open();
    first.create(approval()).await.unwrap();
    let (yes, no) = tokio::join!(
        first.complete(
            "review",
            "tenant",
            "alice",
            0,
            HumanTaskDecision::Approve {
                output: Value::text("yes")
            }
        ),
        second.complete(
            "review",
            "tenant",
            "ops",
            0,
            HumanTaskDecision::Reject {
                output: Value::text("no")
            }
        )
    );
    assert_ne!(yes.is_ok(), no.is_ok());
    let winner = yes.or(no).unwrap();
    assert_eq!(winner.version, 1);
    assert_eq!(open().get("review").await.unwrap(), Some(winner));
}

#[tokio::test]
async fn file_approval_expiry_at_publish_preserves_pending_record() {
    let root = tempfile::tempdir().unwrap();
    let mut store = FileHumanTaskStore::new(root.path());
    let mut task = approval();
    task.due_unix_ms = Some(now_unix_ms() + 60_000);
    store.create(task.clone()).await.unwrap();
    store.store.publish_unix_ms = task.due_unix_ms;
    assert!(store
        .complete("review", "tenant", "alice", 0, HumanTaskDecision::Cancel)
        .await
        .is_err());
    assert_eq!(
        FileHumanTaskStore::new(root.path())
            .get("review")
            .await
            .unwrap(),
        Some(task)
    );
}

#[tokio::test]
async fn file_approval_scope_checked_before_open_read_and_completion() {
    let root = tempfile::tempdir().unwrap();
    let store = FileHumanTaskStore::new_scoped(root.path(), &namespace());
    let schema = SchemaDescriptor {
        id: "output".into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    };
    let mut other = context();
    other.application_id.push('2');
    assert!(store.open_task(approval(), &other, &schema).await.is_err());
    let mut task = approval();
    task.run_id.push('2');
    assert!(store.create(task).await.is_err());
    let mut task = approval();
    task.tenant_id.push('2');
    assert!(store.create(task).await.is_err());
    assert!(store.get("review").await.unwrap().is_none());
    store
        .open_task(approval(), &context(), &schema)
        .await
        .unwrap();
    assert!(store.read_task(&approval(), &other, &schema).await.is_err());
    let mut wrong = approval();
    wrong.task_id = "different".into();
    store
        .store
        .write(&store.store.path("human-tasks", "review"), &wrong)
        .await
        .unwrap();
    assert!(store.get("review").await.is_err());
    assert!(store
        .complete("review", "tenant", "alice", 0, HumanTaskDecision::Cancel)
        .await
        .is_err());
}

#[tokio::test]
async fn file_inbox_rejects_foreign_tenant_before_publish_or_claim() {
    let root = tempfile::tempdir().unwrap();
    let inbox = FileExternalEventInbox::new_scoped(root.path(), &namespace());
    let mut other = event();
    other.tenant_id.push('2');
    assert!(inbox.publish(other).await.is_err());
    assert!(inbox.claim("tenant2", "paid", "order").await.is_err());
}

#[tokio::test]
async fn foreign_step_cannot_remove_an_event_from_a_scoped_inbox() {
    let root = tempfile::tempdir().unwrap();
    let inbox = FileExternalEventInbox::new_scoped(root.path(), &namespace());
    inbox.publish(event()).await.unwrap();
    for axis in 0..4 {
        let mut other = context();
        [
            &mut other.application_id,
            &mut other.runtime_id,
            &mut other.tenant_id,
            &mut other.run_id,
        ][axis]
            .push('2');
        assert!(
            inbox.claim_for_step(&other, "paid", "order").await.is_err(),
            "axis {axis}"
        );
    }
    let claim = inbox
        .claim_for_step(&context(), "paid", "order")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.event, event());
    inbox.nack(&claim).await.unwrap();
    let next = inbox
        .claim("tenant", "paid", "order")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(next.claim_id, claim.claim_id);
    inbox.ack(&next).await.unwrap();
    assert!(inbox
        .take("tenant", "paid", "order")
        .await
        .unwrap()
        .is_none());
}
