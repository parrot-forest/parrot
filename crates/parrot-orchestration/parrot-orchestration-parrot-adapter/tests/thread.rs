use parrot::thread::{ThreadActorSystem, ThreadContext};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    address::ActorRef,
    errors::ActorError,
    types::{ActorResult, BoxedFuture, BoxedMessage},
};
use parrot_orchestration_core::{
    ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec, OrchestrationValue,
    SchemaDescriptor, SchemaKind, SchemaSource,
};
use parrot_orchestration_parrot_adapter::{ActorNodeAdapter, ActorNodeRequest, ActorNodeResponse};
use parrot_orchestration_runtime::{InlineRuntime, NodeRegistry};
use std::collections::BTreeMap;
use std::sync::Arc;

struct EchoActor;

impl Actor for EchoActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn state(&self) -> ActorState {
        ActorState::Running
    }

    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let request = message
                .downcast::<ActorNodeRequest>()
                .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
            Ok(Box::new(ActorNodeResponse {
                output: request.input,
            }) as BoxedMessage)
        })
    }
}

fn schema(id: &str) -> SchemaDescriptor {
    SchemaDescriptor {
        id: id.into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    }
}

#[tokio::test]
async fn actor_node_executes_through_real_thread_mailbox() {
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_root_typed_thread(EchoActor, EmptyConfig)
        .await
        .unwrap();
    let adapter = Arc::new(ActorNodeAdapter::new(actor.clone_boxed()));
    let node_schema = schema("node");
    let flow = FlowDefinition {
        id: "actor-flow".into(),
        version: 1,
        input_schema: schema("input"),
        state_schema: schema("state"),
        output_schema: schema("output"),
        nodes: vec![NodeSpec {
            id: "actor".into(),
            kind: "actor.echo".into(),
            version: "1".into(),
            input_schema: node_schema.clone(),
            output_schema: node_schema,
            config: OrchestrationValue::Null,
            execution: ExecutionProfile::ParrotActor {
                runtime_id: "shared-thread".into(),
            },
            timeout_ms: Some(1_000),
            max_attempts: 1,
            metadata: BTreeMap::new(),
        }],
        transitions: vec![],
        policies: ExecutionPolicies::default(),
    };
    let runtime = InlineRuntime::new(
        "adapter-test",
        "shared-thread",
        flow,
        NodeRegistry::default().with_executor("actor.echo", adapter),
    )
    .unwrap();
    let result = runtime
        .run("actor-run", OrchestrationValue::text("mailbox"))
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("mailbox"));
    system.shutdown_internal().await.unwrap();
}
