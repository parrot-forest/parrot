use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, ExecutionProfile, FlowDefinition, NodeSpec,
    OrchestrationValue as Value, SchemaDescriptor, SchemaKind, SchemaSource, TransitionCondition,
    TransitionSpec,
};
use parrot_orchestration_durable::FileCheckpointStore;
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStatus, CheckpointStore, InlineRuntime, MemoryNode, NodeRegistry,
    RunContextOverrides, RuntimeError,
};
use std::sync::Arc;

fn graph() -> FlowDefinition {
    let schema = SchemaDescriptor {
        id: "item".into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    };
    let node = |id: &str| NodeSpec {
        id: id.into(),
        kind: "external".into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        config: Value::Null,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: [
            ("parrot.budget.external_calls".into(), Value::Integer(1)),
            ("parrot.budget.bytes".into(), Value::Integer(10)),
            ("parrot.budget.cost_micros".into(), Value::Integer(20)),
        ]
        .into(),
    };
    FlowDefinition {
        id: "quota".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema.clone(),
        nodes: vec![node("first"), node("second")],
        transitions: vec![TransitionSpec {
            from: "first".into(),
            to: "second".into(),
            condition: TransitionCondition::Always,
        }],
        policies: Default::default(),
    }
}

#[tokio::test]
async fn file_resume_cannot_reissue_or_widen_spent_allowance() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(FileCheckpointStore::new(root.path()));
    let cancel = CancellationHandle::new();
    let before_pause = cancel.clone();
    let runtime = InlineRuntime::new(
        "app",
        "runtime",
        graph(),
        NodeRegistry::default().with_executor(
            "external",
            Arc::new(MemoryNode::new(move |ctx| {
                assert_eq!(ctx.node_id, "first");
                before_pause.pause();
                Ok(Value::text("paid"))
            })),
        ),
    )
    .unwrap();
    let write = store.clone();
    let mut task = tokio::spawn(async move {
        runtime
            .run_with_cancel_and_budget_context_and_checkpoint(
                "order",
                Value::Null,
                &cancel,
                false,
                BudgetSnapshot {
                    max_external_calls: 2,
                    consumed_external_calls: 1,
                    max_bytes: 40,
                    max_cost_micros: 80,
                    ..BudgetSnapshot::new(5, 30_000)
                },
                RunContextOverrides {
                    tenant_id: "tenant".into(),
                    capabilities: Some(CapabilitySet::default()),
                    ..Default::default()
                },
                write,
            )
            .await
    });
    let paused = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(cp) = store.load("order").await.unwrap() {
                if cp.status == CheckpointStatus::Paused {
                    break cp;
                }
            }
            tokio::select! {
                result = &mut task => panic!("run ended before the durable pause: {result:?}"),
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => (),
            }
        }
    })
    .await
    .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(store);
    let reopened = Arc::new(FileCheckpointStore::new(root.path()));
    let cp = reopened.load("order").await.unwrap().unwrap();
    assert_eq!(
        cp, paused,
        "reopening must preserve the entire paused checkpoint"
    );
    let saved = cp.admission.as_ref().unwrap();
    assert_eq!(saved.context.tenant_id, "tenant");
    assert_eq!(saved.budget.consumed_steps, 1);
    assert_eq!(saved.budget.consumed_external_calls, 2);
    let runtime = InlineRuntime::new(
        "app",
        "runtime",
        graph(),
        NodeRegistry::default().with_executor(
            "external",
            Arc::new(MemoryNode::new(|_| panic!("replayed a spent allowance"))),
        ),
    )
    .unwrap()
    .with_capabilities(CapabilitySet {
        names: ["extra".into()].into(),
        ..Default::default()
    });
    for denied in [
        RunContextOverrides {
            deadline_unix_ms: Some(u64::MAX),
            ..Default::default()
        },
        RunContextOverrides {
            tenant_id: "other".into(),
            ..Default::default()
        },
        RunContextOverrides {
            capabilities: Some(runtime.capabilities().clone()),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            runtime
                .resume_from_checkpoint_with_context(
                    cp.clone(),
                    &CancellationHandle::new(),
                    false,
                    reopened.clone(),
                    Some(denied)
                )
                .await,
            Err(RuntimeError::InvalidInput(_))
        ));
    }
    assert_eq!(reopened.load("order").await.unwrap(), Some(cp.clone()));
    let result = runtime
        .resume_from_checkpoint(cp, &CancellationHandle::new(), false, reopened.clone())
        .await;
    assert!(
        matches!(
            result,
            Err(RuntimeError::ResourceExhausted {
                resource: "external_calls",
                ..
            })
        ),
        "{result:?}"
    );
    let failed = reopened.load("order").await.unwrap().unwrap();
    assert!(matches!(failed.status, CheckpointStatus::Failed { .. }));
    let restarted = Arc::new(FileCheckpointStore::new(root.path()));
    let replay = runtime
        .resume_from_checkpoint(
            failed.clone(),
            &CancellationHandle::new(),
            false,
            restarted.clone(),
        )
        .await;
    assert!(matches!(
        replay,
        Err(RuntimeError::ResourceExhausted {
            resource: "external_calls",
            ..
        })
    ));
    assert_eq!(restarted.load("order").await.unwrap(), Some(failed.clone()));
    let budget = failed.admission.unwrap().budget;
    assert_eq!(
        (
            budget.consumed_bytes,
            budget.consumed_external_calls,
            budget.consumed_cost_micros
        ),
        (10, 2, 20)
    );
}
