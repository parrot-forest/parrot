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

fn flow() -> FlowDefinition {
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
    }
}

fn runtime() -> Arc<InlineRuntime> {
    Arc::new(
        InlineRuntime::new(
            "stress",
            "shared",
            flow(),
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

use parrot_orchestration_core::{
    EventKind, NodeContext, NodeOutcome, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{NodeError, NodeExecutor, RuntimeRegistry};
use std::time::Duration;

struct Rendezvous(tokio::sync::Barrier);

#[async_trait::async_trait]
impl NodeExecutor for Rendezvous {
    async fn execute(&self, _: &NodeSpec, context: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.0.wait().await;
        Ok(NodeOutcome::Completed {
            output: context.input,
            state_patch: None,
        })
    }
}

#[tokio_orchestration::test(flavor = "current_thread")]
async fn all_runs_reach_the_same_node_before_any_run_finishes() {
    for count in [1, 10, 100, 1_000, 10_000] {
        let mut definition = flow();
        definition.policies.max_wall_time_ms = 60_000;
        let nodes = NodeRegistry::default().with_executor(
            "memory.identity",
            Arc::new(Rendezvous(tokio::sync::Barrier::new(count))),
        );
        let runtime = InlineRuntime::new("stress", "shared", definition, nodes).unwrap();
        let calls = (0..count)
            .map(|n| runtime.run(format!("run-{n}"), OrchestrationValue::Integer(n as i64)));
        let results =
            tokio::time::timeout(Duration::from_secs(65), futures::future::join_all(calls))
                .await
                .expect("all runs reach the rendezvous");
        for (n, result) in results.into_iter().enumerate() {
            let result = result.unwrap();
            assert_eq!(result.output, OrchestrationValue::Integer(n as i64));
            assert_eq!(result.steps, 1);
            assert_eq!(result.events.len(), 5);
            assert!(result.events.iter().all(|e| e.run_id == result.run_id));
            assert_eq!(result.events.last().unwrap().kind, EventKind::RunCompleted);
        }
    }
}

struct DelayedBranch;

#[async_trait::async_trait]
impl NodeExecutor for DelayedBranch {
    async fn execute(
        &self,
        node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        let output = if let Some(number) = node.id.strip_prefix("branch-") {
            let n: u64 = number.parse().unwrap();
            tokio::time::sleep(Duration::from_millis(5 - n % 5)).await;
            OrchestrationValue::text(node.id.clone())
        } else {
            context.input
        };
        Ok(NodeOutcome::Completed {
            output,
            state_patch: None,
        })
    }
}

#[tokio_orchestration::test]
async fn inline_shared_and_dedicated_have_matching_fan_in_lifecycles() {
    for width in [1, 10, 100] {
        let mut definition = flow();
        definition.policies.max_steps = width + 1;
        let mut join = definition.nodes.pop().unwrap();
        join.id = "join".into();
        for n in 0..width {
            let mut branch = join.clone();
            branch.id = format!("branch-{n:03}");
            definition.transitions.push(TransitionSpec {
                from: branch.id.clone(),
                to: join.id.clone(),
                condition: TransitionCondition::Always,
            });
            definition.nodes.push(branch);
        }
        definition.nodes.push(join);
        let registry = RuntimeRegistry::default();
        let nodes =
            || NodeRegistry::default().with_executor("memory.identity", Arc::new(DelayedBranch));
        let inline = InlineRuntime::new("stress", "inline", definition.clone(), nodes()).unwrap();
        let shared = InlineRuntime::new("stress", "shared", definition.clone(), nodes()).unwrap();
        registry.register_shared("shared", shared).await.unwrap();
        let shared = registry.get("shared").await.unwrap();
        let dedicated = registry
            .dedicated("stress", "dedicated", definition, nodes())
            .unwrap();
        let mut previous = None;
        for runtime in [&inline, shared.as_ref(), &dedicated] {
            let result = runtime
                .run_parallel(
                    "conformance",
                    OrchestrationValue::Null,
                    &CancellationHandle::new(),
                )
                .await
                .unwrap();
            assert_eq!(result.steps, width + 1);
            let expected: Vec<_> = (0..width)
                .map(|n| OrchestrationValue::text(format!("branch-{n:03}")))
                .collect();
            assert_eq!(
                result.output,
                if width == 1 {
                    expected[0].clone()
                } else {
                    OrchestrationValue::List(expected)
                }
            );
            let lifecycle: Vec<_> = result
                .events
                .into_iter()
                .map(|e| (e.kind, e.node_id))
                .collect();
            if let Some(previous) = previous.replace(lifecycle.clone()) {
                assert_eq!(previous, lifecycle);
            }
        }
    }
}
