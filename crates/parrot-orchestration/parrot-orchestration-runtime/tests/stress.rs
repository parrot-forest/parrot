extern crate tokio_orchestration as tokio;

use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor, SchemaKind, SchemaSource,
};
use parrot_orchestration_runtime::{CancellationHandle, InlineRuntime, MemoryNode, NodeRegistry};
use std::collections::BTreeMap;
use std::sync::Arc;

fn schema(id: &str) -> SchemaDescriptor {
    SchemaDescriptor {
        id: id.into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    }
}

fn runtime() -> Arc<InlineRuntime> {
    Arc::new(
        InlineRuntime::new(
            "stress",
            "shared",
            FlowDefinition {
                id: "stress-flow".into(),
                version: 1,
                input_schema: schema("input"),
                state_schema: schema("state"),
                output_schema: schema("output"),
                nodes: vec![NodeSpec {
                    id: "identity".into(),
                    kind: "memory.identity".into(),
                    version: "1".into(),
                    input_schema: schema("node-input"),
                    output_schema: schema("node-output"),
                    config: OrchestrationValue::Null,
                    execution: ExecutionProfile::Inline,
                    timeout_ms: None,
                    max_attempts: 1,
                    required_capabilities: Default::default(),
                    metadata: BTreeMap::new(),
                }],
                transitions: Vec::new(),
                policies: ExecutionPolicies {
                    max_steps: 8,
                    max_wall_time_ms: 5_000,
                    allow_cycles: false,
                },
            },
            NodeRegistry::default().with_executor(
                "memory.identity",
                Arc::new(MemoryNode::new(|context| Ok(context.input))),
            ),
        )
        .expect("valid stress runtime"),
    )
}

#[tokio_orchestration::test(flavor = "current_thread")]
async fn concurrent_runs_keep_deterministic_results_under_pressure() {
    let runtime = runtime();
    let mut tasks = Vec::new();
    for index in 0..256u32 {
        let runtime = runtime.clone();
        tasks.push(tokio_orchestration::spawn(async move {
            runtime
                .run_with_cancel(
                    format!("pressure-{index}"),
                    OrchestrationValue::Integer(index as i64),
                    &CancellationHandle::new(),
                    false,
                )
                .await
                .expect("pressure run")
        }));
    }
    for (index, task) in tasks.into_iter().enumerate() {
        let result = task.await.expect("pressure task");
        assert_eq!(result.output, OrchestrationValue::Integer(index as i64));
        assert_eq!(result.steps, 1);
    }
}

#[tokio_orchestration::test]
async fn repeated_runs_remain_stable_on_one_runtime() {
    let runtime = runtime();
    for index in 0..2_000u32 {
        let result = runtime
            .run_with_cancel(
                format!("long-{index}"),
                OrchestrationValue::Text(format!("value-{index}")),
                &CancellationHandle::new(),
                false,
            )
            .await
            .expect("long stability run");
        assert_eq!(
            result.output,
            OrchestrationValue::Text(format!("value-{index}"))
        );
        assert_eq!(result.events.len(), 5);
    }
}

#[tokio_orchestration::test]
async fn sustained_run_window_keeps_results_and_event_shapes_stable() {
    let runtime = runtime();
    let started = std::time::Instant::now();
    let mut runs = 0u32;
    while started.elapsed() < std::time::Duration::from_millis(250) {
        let result = runtime
            .run_with_cancel(
                format!("window-{runs}"),
                OrchestrationValue::Integer(runs as i64),
                &CancellationHandle::new(),
                false,
            )
            .await
            .expect("sustained run");
        assert_eq!(result.output, OrchestrationValue::Integer(runs as i64));
        assert_eq!(result.events.len(), 5);
        runs = runs.saturating_add(1);
    }
    assert!(runs >= 100, "sustained window only completed {runs} runs");
}
