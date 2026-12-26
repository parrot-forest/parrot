extern crate tokio_orchestration as tokio;

use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor, SchemaKind, SchemaSource, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{
    CancellationHandle, EventStore, InlineRuntime, MemoryEventStore, MemoryNode, NodeRegistry,
};
use std::collections::BTreeMap;
use std::sync::Arc;

fn any_schema(id: &str) -> SchemaDescriptor {
    SchemaDescriptor {
        id: id.into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    }
}

fn node(id: &str) -> NodeSpec {
    NodeSpec {
        id: id.into(),
        kind: "memory".into(),
        version: "1".into(),
        input_schema: any_schema("input"),
        output_schema: any_schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: BTreeMap::new(),
    }
}

#[tokio_orchestration::test]
async fn scenario_matrix_covers_join_media_event_ledger_and_replay(
) -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowDefinition {
        id: "scenario".into(),
        version: 1,
        input_schema: any_schema("input"),
        state_schema: any_schema("state"),
        output_schema: any_schema("output"),
        nodes: vec![node("start"), node("left"), node("right"), node("join")],
        transitions: vec![
            TransitionSpec {
                from: "start".into(),
                to: "left".into(),
                condition: TransitionCondition::Always,
            },
            TransitionSpec {
                from: "start".into(),
                to: "right".into(),
                condition: TransitionCondition::Always,
            },
            TransitionSpec {
                from: "left".into(),
                to: "join".into(),
                condition: TransitionCondition::Always,
            },
            TransitionSpec {
                from: "right".into(),
                to: "join".into(),
                condition: TransitionCondition::Always,
            },
        ],
        policies: ExecutionPolicies::default(),
    };
    let events = Arc::new(MemoryEventStore::default());
    let runtime = InlineRuntime::new(
        "scenario",
        "inline",
        flow,
        NodeRegistry::default().with_executor(
            "memory",
            Arc::new(MemoryNode::new(|context| Ok(context.input))),
        ),
    )?
    .with_event_store(events.clone());
    let input = OrchestrationValue::Media(parrot_orchestration_core::MediaValue {
        media_type: "audio/wav".into(),
        uri: None,
        bytes: Some(vec![1, 2, 3]),
        reference: None,
        metadata: BTreeMap::new(),
    });
    let first = runtime
        .run_parallel("scenario-run", input.clone(), &CancellationHandle::new())
        .await?;
    let second = runtime.run("scenario-replay", input).await?;
    assert_eq!(first.output, second.output);
    assert!(events.read("scenario-run").await?.len() >= 6);
    Ok::<(), Box<dyn std::error::Error>>(())
}
