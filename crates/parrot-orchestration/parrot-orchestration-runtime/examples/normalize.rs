use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor,
};
use parrot_orchestration_runtime::{InlineRuntime, MemoryNode, NodeRegistry};
use std::collections::BTreeMap;
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio_orchestration::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(normalize())
}

async fn normalize() -> Result<(), Box<dyn std::error::Error>> {
    let flow = FlowDefinition {
        id: "normalize".into(),
        version: 1,
        input_schema: SchemaDescriptor::any("input")?,
        state_schema: SchemaDescriptor::any("state")?,
        output_schema: SchemaDescriptor::any("output")?,
        nodes: vec![NodeSpec {
            id: "normalize".into(),
            kind: "memory.normalize".into(),
            version: "1".into(),
            input_schema: SchemaDescriptor::any("node-input")?,
            output_schema: SchemaDescriptor::any("node-output")?,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: Default::default(),
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };

    let registry = NodeRegistry::default().with_executor(
        "memory.normalize",
        Arc::new(MemoryNode::new(|context| match context.input {
            OrchestrationValue::Text(value) => Ok(OrchestrationValue::text(value.trim())),
            value => Ok(value),
        })),
    );
    let runtime = InlineRuntime::new("demo", "inline", flow, registry)?;
    let result = runtime
        .run("normalize-1", OrchestrationValue::text(" hello "))
        .await?;
    assert_eq!(result.output, OrchestrationValue::text("hello"));
    Ok(())
}
