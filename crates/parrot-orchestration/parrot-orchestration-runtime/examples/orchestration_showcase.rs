//! Runnable orchestration showcase covering media values, parallel branches,
//! deterministic joins, event persistence and a shared RuntimeRegistry.
//! Run with `cargo run -p parrot-orchestration-runtime --example orchestration_showcase`.

extern crate tokio_orchestration as tokio;

use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor, SchemaKind, SchemaSource, TransitionCondition, TransitionSpec,
};
use parrot_orchestration_runtime::{
    EventStore, InlineRuntime, MemoryEventStore, MemoryNode, NodeRegistry, RuntimeRegistry,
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
        kind: "memory.identity".into(),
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

#[tokio_orchestration::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowDefinition {
        id: "showcase".into(),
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
    let registry = NodeRegistry::default().with_executor(
        "memory.identity",
        Arc::new(MemoryNode::new(|context| Ok(context.input))),
    );
    let events = Arc::new(MemoryEventStore::default());
    let runtime =
        InlineRuntime::new("showcase", "shared", flow, registry)?.with_event_store(events.clone());
    let runtimes = RuntimeRegistry::default();
    runtimes.register_shared("shared", runtime).await?;
    let shared = runtimes.get("shared").await.expect("shared runtime");

    let input = OrchestrationValue::Map(BTreeMap::from([
        ("message".into(), OrchestrationValue::text("hello")),
        (
            "media".into(),
            OrchestrationValue::Media(parrot_orchestration_core::MediaValue {
                media_type: "image/png".into(),
                uri: Some("https://example.invalid/image.png".into()),
                bytes: None,
                reference: None,
                metadata: BTreeMap::new(),
            }),
        ),
    ]));
    let result = shared
        .run_parallel("showcase-run", input, &Default::default())
        .await?;
    let persisted = events.read("showcase-run").await?;
    println!(
        "output={:?} steps={} persisted_events={}",
        result.output,
        result.steps,
        persisted.len()
    );
    Ok(())
}
