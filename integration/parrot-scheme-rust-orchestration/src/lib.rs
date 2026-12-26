//! External consumer/conformance fixture for the canonical Scheme adapter.
//!
//! This package is outside the Parrot workspace and consumes the published
//! `parrot-scheme-rust` API plus the local orchestration adapter. It uses one
//! host with a shared VM template and never serializes an authoritative Datum
//! through JSON or creates an OS thread per call.

#[cfg(test)]
use parrot_orchestration_core::{
    CapabilitySet, ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec,
    OrchestrationValue, SchemaDescriptor, SchemaKind, SchemaSource,
};
#[cfg(test)]
use parrot_orchestration_runtime::{CancellationHandle, InlineRuntime, NodeExecutor, NodeRegistry};
#[cfg(test)]
use parrot_orchestration_scheme_adapter::{
    complete_pending, from_datum, to_datum, InMemorySchemeContinuationStore,
    SchemeContinuationRequest, SchemeContinuationState, SchemeContinuationStore, SchemeNode,
};
#[cfg(test)]
use parrot_scheme::{Datum, Registry};
#[cfg(test)]
use parrot_scheme_rust::{HostOutcome, NativeFunction, NativeLibrary, RunState, Vm};
#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use std::time::{Duration, Instant};

#[cfg(test)]
fn schema(id: &str) -> SchemaDescriptor {
    SchemaDescriptor {
        id: id.into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    }
}
#[cfg(test)]
fn node(id: &str) -> NodeSpec {
    NodeSpec {
        id: id.into(),
        kind: "scheme.node".into(),
        version: "1".into(),
        input_schema: schema("input"),
        output_schema: schema("output"),
        config: OrchestrationValue::Null,
        execution: ExecutionProfile::Inline,
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: CapabilitySet::default(),
        metadata: BTreeMap::new(),
    }
}

#[cfg(test)]
fn context() -> parrot_scheme::Context {
    let host: &'static parrot_scheme::Host = Box::leak(Box::new(Registry::new().build()));
    host.scope(&[], Instant::now() + Duration::from_secs(10))
        .expect("host context")
}

#[cfg(test)]
fn runtime(executor: Arc<dyn NodeExecutor>) -> InlineRuntime {
    InlineRuntime::new(
        "scheme-consumer",
        "shared-scheme-runtime",
        FlowDefinition {
            id: "scheme-flow".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes: vec![node("scheme")],
            transitions: vec![],
            policies: ExecutionPolicies::default(),
        },
        NodeRegistry::default().with_executor("scheme.node", executor),
    )
    .expect("runtime")
}

#[test]
fn canonical_datum_roundtrip_preserves_tagged_values() {
    let value = OrchestrationValue::Map(BTreeMap::from([
        ("text".into(), OrchestrationValue::text("hello")),
        ("bytes".into(), OrchestrationValue::Bytes(vec![1, 2, 3])),
    ]));
    assert_eq!(from_datum(&to_datum(&value).unwrap()).unwrap(), value);
}

#[tokio::test]
async fn rust_runtime_executes_a_scheme_node_through_shared_host() {
    let executor: Arc<dyn NodeExecutor> = Arc::new(SchemeNode::new(
        context(),
        "identity.ss",
        "(import (rnrs) (parrot actor)) (request)",
    ));
    let result = runtime(executor)
        .run("scheme-run", OrchestrationValue::text("hello"))
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::text("hello"));
}

#[tokio::test]
async fn scheme_node_propagates_cancellation_without_replaying_side_effects() {
    let executor: Arc<dyn NodeExecutor> = Arc::new(SchemeNode::new(
        context(),
        "slow.ss",
        "(import (rnrs)) (let loop () (loop))",
    ));
    let cancellation = CancellationHandle::new();
    let orchestration = runtime(executor);
    let run =
        orchestration.run_with_cancel("cancelled", OrchestrationValue::Null, &cancellation, false);
    tokio::pin!(run);
    cancellation.cancel();
    assert!(matches!(
        run.await,
        Err(parrot_orchestration_runtime::RuntimeError::Cancelled(_))
    ));
}

#[test]
fn public_vm_api_remains_the_external_consumer_boundary() {
    let datum = Datum::String("canonical".into());
    assert_eq!(
        datum,
        to_datum(&OrchestrationValue::text("canonical")).unwrap()
    );
}

#[cfg(test)]
fn drive_pending(vm: &mut Vm) -> RunState {
    for _ in 0..1000 {
        match vm.run_slice(512).expect("drive Scheme VM") {
            RunState::Yielded => continue,
            state => return state,
        }
    }
    panic!("Scheme VM did not suspend or complete");
}

#[test]
fn canonical_pending_token_completes_through_orchestration_projection() {
    let mut vm = Vm::default();
    let operation = NativeFunction::asynchronous(0, 0, |ctx, _| {
        Ok(HostOutcome::Pending(ctx.pending(
            Duration::from_secs(10),
            || Ok(()),
            || Ok(()),
        )?))
    })
    .expect("pending native function");
    vm.add_native_library(
        NativeLibrary::new("test pending", vec![1], [("get".into(), operation)].into())
            .expect("pending library"),
    )
    .expect("register pending library");
    vm.start_named("pending", "(import (rnrs) (test pending)) (get)")
        .expect("start pending program");
    assert!(matches!(drive_pending(&mut vm), RunState::Waiting { .. }));
    let token = vm.pending_operation().expect("canonical pending token");
    let value = OrchestrationValue::Map(BTreeMap::from([
        ("status".into(), OrchestrationValue::text("accepted")),
        ("attempt".into(), OrchestrationValue::Integer(2)),
    ]));
    assert!(complete_pending(&token, &value).expect("complete pending"));
    assert!(!complete_pending(&token, &OrchestrationValue::Null).expect("late completion"));
    let RunState::Complete(done) = drive_pending(&mut vm) else {
        panic!("pending completion did not resume Scheme VM");
    };
    let datum = vm.export_value(&done.objects[0]).expect("export completion");
    assert_eq!(from_datum(&datum).expect("decode completion"), value);
    vm.close_interaction().expect("close pending interaction");
}

#[tokio::test]
async fn continuation_record_is_vm_neutral_and_cas_recoverable() {
    let store = InMemorySchemeContinuationStore::default();
    let record = parrot_orchestration_scheme_adapter::SchemeContinuationRecord::pending(
        SchemeContinuationRequest {
            continuation_id: "external-continuation".into(),
            application_id: "scheme-consumer".into(),
            tenant_id: "tenant-a".into(),
            run_id: "run-1".into(),
            node_id: "scheme".into(),
            step_id: "step-1".into(),
            generation: 1,
            operation_id: "run-1:scheme:step-1".into(),
            procedure: "lookup".into(),
            payload_digest: "sha256:payload".into(),
            deadline_unix_ms: None,
        },
    )
    .expect("continuation record");
    store.create(record.clone()).await.expect("create record");
    let completed = store
        .resolve(
            &record.continuation_id,
            record.version,
            SchemeContinuationState::Completed {
                output: OrchestrationValue::text("recovered"),
            },
        )
        .await
        .expect("resolve record");
    assert_eq!(completed.version, 2);
    assert!(matches!(
        store
            .resolve(
                &record.continuation_id,
                record.version,
                SchemeContinuationState::Cancelled,
            )
            .await,
        Err(parrot_orchestration_scheme_adapter::SchemeContinuationError::Conflict { .. })
    ));
    assert_eq!(
        store
            .load(&record.continuation_id)
            .await
            .expect("load record"),
        Some(completed)
    );
}
