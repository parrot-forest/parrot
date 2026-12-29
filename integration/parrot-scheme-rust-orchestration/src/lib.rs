//! External consumer/conformance fixture for the canonical Scheme adapter.
//!
//! This package is outside the Parrot workspace and consumes the published
//! `parrot-scheme-rust` API plus the local orchestration adapter. It uses one
//! host with a shared VM template and never serializes an authoritative Datum
//! through JSON or creates an OS thread per call.

#[cfg(test)]
mod control;
#[cfg(test)]
mod durable;
#[cfg(test)]
mod interrupt;
#[cfg(test)]
mod projection;
#[cfg(test)]
mod schemas;

#[cfg(test)]
use parrot_orchestration_core::{
    CapabilitySet, ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec,
    OrchestrationValue, SchemaDescriptor, SchemaKind, SchemaSource,
};
#[cfg(test)]
use parrot_orchestration_runtime::{CancellationHandle, InlineRuntime, NodeExecutor, NodeRegistry};
#[cfg(test)]
use parrot_orchestration_scheme_adapter::{
    complete_pending, decode_portable_datum, encode_portable_datum, from_datum, to_datum,
    InMemorySchemeContinuationStore, SchemeContinuationRequest, SchemeContinuationState,
    SchemeContinuationStore, SchemeNode,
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
fn context(host: &parrot_scheme::Host) -> parrot_scheme::Context {
    host.scope(&[], Instant::now() + Duration::from_secs(10))
        .expect("host context")
}

#[cfg(test)]
fn runtime(executor: Arc<dyn NodeExecutor>) -> InlineRuntime {
    runtime_with_node(node("scheme"), executor)
}

#[cfg(test)]
fn runtime_with_node(spec: NodeSpec, executor: Arc<dyn NodeExecutor>) -> InlineRuntime {
    InlineRuntime::new(
        "scheme-consumer",
        "shared-scheme-runtime",
        FlowDefinition {
            id: "scheme-flow".into(),
            version: 1,
            input_schema: schema("input"),
            state_schema: schema("state"),
            output_schema: schema("output"),
            nodes: vec![spec],
            transitions: vec![],
            policies: ExecutionPolicies::default(),
        },
        NodeRegistry::default().with_executor("scheme.node", executor),
    )
    .expect("runtime")
}

#[test]
fn wire_protocol_uses_canonical_datum_and_rejects_noncanonical_payloads() {
    use parrot_orchestration_core::{BudgetSnapshot, MediaReference, MediaValue};
    use parrot_orchestration_scheme_adapter::{decode_wire_datum, encode_wire_datum, wire};
    assert_eq!(wire::MAX_PAYLOAD, parrot_scheme::MAX_DATUM_WIRE_BYTES);
    let header = wire::SchemeHeader {
        encoding: wire::ENCODING.into(),
        request_id: "req".into(),
        message_type: wire::SchemeMessageKind::Invoke,
        application_id: "billing".into(),
        tenant_id: "tenant".into(),
        run_id: Some("run".into()),
        node_id: Some("compute".into()),
        flow_version: 2,
        trace: Default::default(),
        deadline_unix_ms: None,
        capabilities: CapabilitySet::default(),
        budget: BudgetSnapshot::new(5, 1000),
    };
    let media = OrchestrationValue::Media(MediaValue {
        media_type: "audio/ogg".into(),
        uri: None,
        bytes: None,
        reference: Some(MediaReference {
            namespace: "tenant".into(),
            key: "clip".into(),
        }),
        metadata: BTreeMap::from([("duration_ms".into(), "150".into())]),
    });
    for datum in [
        parrot_scheme::parse_portable_sexpr("(exact 1/3 9223372036854775808)").unwrap(),
        Datum::Bytevector(vec![0, 255]),
        to_datum(&media).unwrap(),
    ] {
        let frame = encode_wire_datum(header.clone(), &datum).unwrap();
        assert_eq!(
            decode_wire_datum(&frame, 2).unwrap(),
            (header.clone(), datum)
        );
        assert!(decode_wire_datum(&frame, 3).is_err());
    }
    for invalid in [b"1 2".to_vec(), b"  1/3".to_vec(), vec![0xff]] {
        let frame = wire::SchemeWireEnvelope::new(header.clone(), invalid)
            .unwrap()
            .encode()
            .unwrap();
        assert!(decode_wire_datum(&frame, 2).is_err());
    }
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
async fn exact_rational_crosses_the_runtime_node_in_both_directions() {
    use parrot_orchestration_scheme_adapter::SchemeProjection::PortableDatum;
    use parrot_scheme::{HostOptions, ProtocolProfile};
    let host = Registry::new()
        .build_with_options(
            HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let context = host
        .scope(&[], Instant::now() + Duration::from_secs(10))
        .unwrap();
    let node = SchemeNode::new(
        context,
        "exact.ss",
        "(import (rnrs) (parrot actor)) (+ (request) 1/3)",
    )
    .with_projection(PortableDatum, PortableDatum);
    let exact = parrot_scheme::parse_portable_sexpr("1/3").unwrap();
    let input = encode_portable_datum(&exact).unwrap();
    let result = runtime(Arc::new(node))
        .run("exact-run", input)
        .await
        .unwrap();
    assert_eq!(
        decode_portable_datum(&result.output).unwrap(),
        parrot_scheme::parse_portable_sexpr("2/3").unwrap()
    );
}

#[tokio::test]
async fn rust_runtime_executes_a_scheme_node_through_shared_host() {
    let host = Registry::new().build();
    let executor: Arc<dyn NodeExecutor> = Arc::new(SchemeNode::new(
        context(&host),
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
    let host = Registry::new().build();
    let executor: Arc<dyn NodeExecutor> = Arc::new(SchemeNode::new(
        context(&host),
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
fn vm_exact_numbers_survive_the_explicit_portable_projection() {
    for literal in [
        "1/3",
        "-7/11",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        let mut vm = Vm::default();
        vm.start_named("exact", &format!("(import (rnrs)) {literal}"))
            .unwrap();
        let RunState::Complete(done) = drive_pending(&mut vm) else {
            panic!("exact value did not complete");
        };
        let datum = vm.export_value(&done.objects[0]).unwrap();
        assert!(from_datum(&datum).is_err());
        let encoded = encode_portable_datum(&datum).unwrap();
        assert_eq!(
            encoded,
            OrchestrationValue::Bytes(literal.as_bytes().to_vec())
        );
        assert_eq!(decode_portable_datum(&encoded).unwrap(), datum);
        assert!(matches!(to_datum(&encoded).unwrap(), Datum::Bytevector(_)));
        vm.close_interaction().unwrap();
    }
    for n in [i64::MIN, i64::MAX] {
        let value = OrchestrationValue::Integer(n);
        assert_eq!(from_datum(&to_datum(&value).unwrap()).unwrap(), value);
    }
    for n in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(from_datum(&Datum::Number(parrot_scheme::Number::Inexact(n))).is_err());
    }
    for bytes in [vec![0xff], b"1 2".to_vec(), b"(".to_vec()] {
        assert!(decode_portable_datum(&OrchestrationValue::Bytes(bytes)).is_err());
    }
}

#[cfg(test)]
fn suspended_vm() -> Vm {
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
    vm
}

#[test]
fn canonical_pending_token_completes_through_orchestration_projection() {
    let mut vm = suspended_vm();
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
    let datum = vm
        .export_value(&done.objects[0])
        .expect("export completion");
    assert_eq!(from_datum(&datum).expect("decode completion"), value);
    vm.close_interaction().expect("close pending interaction");
}

#[cfg(test)]
fn pending_record() -> parrot_orchestration_scheme_adapter::SchemeContinuationRecord {
    parrot_orchestration_scheme_adapter::SchemeContinuationRecord::pending(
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
    .expect("continuation record")
}

#[tokio::test]
async fn terminal_record_survives_exit_before_token_completion() {
    use parrot_orchestration_scheme_adapter::{
        replay_continuation, FileSchemeContinuationStore, SchemeContinuationError,
    };
    const ROOT: &str = "PARROT_SCHEME_RESTART_TEST_ROOT";
    let record = pending_record();
    let id = &record.continuation_id;
    let output = OrchestrationValue::text("durable result");
    if let Some(root) = std::env::var_os(ROOT) {
        let vm = suspended_vm();
        let _old_token = vm.pending_operation().unwrap();
        let store = FileSchemeContinuationStore::new_in_namespace(root, "tenant-a");
        store.create(record.clone()).await.unwrap();
        store
            .resolve(
                id,
                record.version,
                SchemeContinuationState::Completed { output },
            )
            .await
            .unwrap();
        // Exit after durable CAS and before completing the VM-owned token.
        std::process::exit(0);
    }
    let root = tempfile::tempdir().unwrap();
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "terminal_record_survives_exit_before_token_completion",
        ])
        .env(ROOT, root.path())
        .kill_on_drop(true)
        .status()
        .await
        .unwrap();
    assert!(status.success());
    let other = FileSchemeContinuationStore::new_in_namespace(root.path(), "tenant-b");
    assert!(other.load(id).await.unwrap().is_none());
    let store = FileSchemeContinuationStore::new_in_namespace(root.path(), "tenant-a");
    let completed = store.load(id).await.unwrap().unwrap();
    assert_eq!(completed.version, 2);
    assert_eq!(completed.operation_id, record.operation_id);
    assert_eq!(completed.payload_digest, record.payload_digest);
    assert!(matches!(
        store
            .resolve(id, 1, SchemeContinuationState::Cancelled)
            .await,
        Err(SchemeContinuationError::Conflict { .. })
    ));
    let mut vm = suspended_vm();
    let token = vm.pending_operation().unwrap();
    assert!(!replay_continuation(&record, &token).unwrap());
    assert!(replay_continuation(&completed, &token).unwrap());
    assert!(!replay_continuation(&completed, &token).unwrap());
    let RunState::Complete(done) = drive_pending(&mut vm) else {
        panic!("new VM did not consume recovered projection");
    };
    assert_eq!(
        from_datum(&vm.export_value(&done.objects[0]).unwrap()).unwrap(),
        output
    );
    vm.close_interaction().unwrap();
}

#[tokio::test]
async fn continuation_record_is_vm_neutral_and_cas_recoverable() {
    let store = InMemorySchemeContinuationStore::default();
    let record = pending_record();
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
