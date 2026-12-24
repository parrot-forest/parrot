//! External `parrot-scheme-rust` integration evidence for the Parrot
//! orchestration ABI.
//!
//! This fixture is intentionally outside the workspace. It proves that the
//! VM-neutral Scheme API can be hosted by the real sibling VM without copying
//! VM code into Parrot. The native library is the ABI adapter. Its payload is
//! JSON for the test fixture, while `SchemeDatum` stays the stable opaque
//! boundary exposed to production hosts.

#![allow(dead_code, unused_imports)]

use async_trait::async_trait;
use parrot_orchestration_core::{
    BudgetSnapshot, CapabilitySet, ExecutionPolicies, ExecutionProfile, FlowDefinition,
    NodeContext, NodeOutcome, NodeSpec, OrchestrationValue, SchemaDescriptor, SchemaKind,
    SchemaSource,
};
use parrot_orchestration_runtime::{InlineRuntime, NodeError, NodeExecutor, NodeRegistry};
use parrot_orchestration_scheme_api::{
    InlineSchemeHost, SchemeApiError, SchemeDatum, SchemeError, SchemeHost, SchemeHostEvent,
    SchemeReply, SchemeRunRequest,
};
use parrot_scheme_rust::{
    Datum, Engine, EngineConfig, Error, ErrorKind, FiberState, HostOutcome, Limits, NativeContext,
    NativeFunction, NativeLibrary, Number, Vm,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Default)]
struct BridgeLog {
    replies: Arc<Mutex<Vec<SchemeReply>>>,
    errors: Arc<Mutex<Vec<String>>>,
    events: Arc<Mutex<Vec<SchemeHostEvent>>>,
}

struct SleepNode {
    delay: Duration,
}

#[async_trait]
impl NodeExecutor for SleepNode {
    async fn execute(
        &self,
        _node: &NodeSpec,
        context: NodeContext,
    ) -> Result<NodeOutcome, NodeError> {
        tokio::time::sleep(self.delay).await;
        Ok(NodeOutcome::Completed {
            output: context.input,
            state_patch: None,
        })
    }
}

fn any_schema(id: &str) -> SchemaDescriptor {
    SchemaDescriptor {
        id: id.into(),
        version: 1,
        source: SchemaSource::Native,
        kind: SchemaKind::Any,
    }
}

fn host(delay: Option<Duration>) -> InlineSchemeHost {
    let executor: Arc<dyn NodeExecutor> = match delay {
        Some(delay) => Arc::new(SleepNode { delay }),
        None => Arc::new(parrot_orchestration_runtime::MemoryNode::new(|context| {
            Ok(context.input)
        })),
    };
    let runtime = InlineRuntime::new(
        "scheme-app",
        "scheme-runtime",
        FlowDefinition {
            id: "scheme-flow".into(),
            version: 7,
            input_schema: any_schema("input"),
            state_schema: any_schema("state"),
            output_schema: any_schema("output"),
            nodes: vec![NodeSpec {
                id: "node".into(),
                kind: "scheme.integration".into(),
                version: "1".into(),
                input_schema: any_schema("node-input"),
                output_schema: any_schema("node-output"),
                config: OrchestrationValue::Null,
                execution: ExecutionProfile::Inline,
                timeout_ms: None,
                max_attempts: 1,
                required_capabilities: CapabilitySet::default(),
                metadata: BTreeMap::new(),
            }],
            transitions: vec![],
            policies: ExecutionPolicies {
                max_steps: 20,
                max_wall_time_ms: 10_000,
                ..ExecutionPolicies::default()
            },
        },
        NodeRegistry::default().with_executor("scheme.integration", executor),
    )
    .expect("valid integration flow");
    InlineSchemeHost::new(runtime, CapabilitySet::default().grant("orchestration.run"))
}

fn request(run_id: &str, value: &str) -> SchemeRunRequest {
    SchemeRunRequest {
        application_id: "scheme-app".into(),
        tenant_id: "tenant-a".into(),
        run_id: run_id.into(),
        input: SchemeDatum::new(
            serde_json::to_vec(&OrchestrationValue::text(value)).expect("value encoding"),
        ),
        flow_version: 7,
        trace: parrot_orchestration_core::TraceContext {
            trace_id: "trace-scheme".into(),
            span_id: "span-scheme".into(),
            parent_span_id: None,
        },
        deadline_unix_ms: None,
        capabilities: CapabilitySet::default().grant("orchestration.run"),
        budget: BudgetSnapshot::new(10, 5_000),
    }
}

fn message(error: SchemeApiError) -> Error {
    Error::try_message(ErrorKind::Host, &error.to_string())
}

fn scheme_error_code(error: &SchemeApiError) -> &'static str {
    match error {
        SchemeApiError::BudgetInvalid(_) => "budget-invalid",
        SchemeApiError::CapabilityDenied(_) => "capability-denied",
        SchemeApiError::Cancelled => "cancelled",
        SchemeApiError::DeadlineExceeded => "deadline-exceeded",
        SchemeApiError::ProtocolVersion { .. } => "protocol-version",
        SchemeApiError::VersionMismatch { .. } => "version-mismatch",
        SchemeApiError::RunNotFound(_) => "run-not-found",
        SchemeApiError::Rejected(_) => "rejected",
        _ => "scheme-error",
    }
}

fn datum_string(
    context: &mut NativeContext<'_>,
    root: &parrot_scheme_rust::Root,
) -> Result<String, Error> {
    match context.export(root)? {
        Datum::String(value) => Ok(value),
        _ => Err(Error::try_message(
            ErrorKind::Type,
            "expected Scheme string",
        )),
    }
}

fn sync_call<T>(future: impl Future<Output = Result<T, SchemeApiError>>) -> Result<T, Error> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| Error::try_message(ErrorKind::Host, &error.to_string()))?;
    runtime.block_on(future).map_err(message)
}

fn native_library(host: InlineSchemeHost, log: BridgeLog) -> NativeLibrary {
    let mut functions = BTreeMap::new();

    let create_host = host.clone();
    let create_log = log.clone();
    functions.insert(
        "orchestration-create".into(),
        NativeFunction::new(2, 2, move |context, arguments| {
            let run_id = datum_string(context, &arguments[0])?;
            let input = datum_string(context, &arguments[1])?;
            let datum = SchemeDatum::new(input.into_bytes());
            sync_call(create_host.create_run("scheme-app", &run_id, datum))?;
            create_log
                .events
                .lock()
                .expect("event log lock")
                .extend(sync_call(create_host.observe_run(&run_id))?);
            Ok(vec![context.import(&Datum::symbol("created"))?])
        })
        .expect("create native function"),
    );

    let observe_host = host.clone();
    let observe_log = log.clone();
    functions.insert(
        "orchestration-observe".into(),
        NativeFunction::new(1, 1, move |context, arguments| {
            let run_id = datum_string(context, &arguments[0])?;
            let events = sync_call(observe_host.observe_run(&run_id))?;
            observe_log
                .events
                .lock()
                .expect("event log lock")
                .extend(events.iter().cloned());
            Ok(vec![context.integer(events.len() as i64)?])
        })
        .expect("observe native function"),
    );

    let cancel_host = host.clone();
    functions.insert(
        "orchestration-cancel".into(),
        NativeFunction::new(1, 1, move |context, arguments| {
            let run_id = datum_string(context, &arguments[0])?;
            sync_call(cancel_host.cancel(&run_id))?;
            Ok(vec![context.import(&Datum::symbol("cancelled"))?])
        })
        .expect("cancel native function"),
    );

    let run_host = host.clone();
    let run_log = log.clone();
    functions.insert(
        "orchestration-run".into(),
        NativeFunction::asynchronous(1, 1, move |context, arguments| {
            let encoded = datum_string(context, &arguments[0])?;
            let request: SchemeRunRequest = serde_json::from_str(&encoded).map_err(|error| {
                Error::try_message(ErrorKind::Host, &format!("invalid run request: {error}"))
            })?;
            let run_id = request.run_id.clone();
            let worker_host = run_host.clone();
            let worker_log = run_log.clone();
            let cancel_host = run_host.clone();
            let cancel_run_id = run_id.clone();
            let token = context.pending(
                Duration::from_secs(5),
                move || sync_call(cancel_host.cancel(&cancel_run_id)),
                || Ok(()),
            )?;
            let worker_token = token.clone();
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("worker runtime");
                match runtime.block_on(worker_host.run(request)) {
                    Ok(reply) => {
                        worker_log
                            .replies
                            .lock()
                            .expect("reply log lock")
                            .push(reply.clone());
                        let symbol = if reply.error.is_some() {
                            "run-error"
                        } else {
                            "run-ok"
                        };
                        let _ = worker_token.succeed(vec![Datum::symbol(symbol)]);
                    }
                    Err(error) => {
                        let reply = SchemeReply {
                            call_id: run_id,
                            output: None,
                            output_datum: None,
                            error: Some(SchemeError {
                                code: scheme_error_code(&error).into(),
                                message: error.to_string(),
                                retryable: false,
                            }),
                        };
                        worker_log
                            .replies
                            .lock()
                            .expect("reply log lock")
                            .push(reply);
                        let _ = worker_token.succeed(vec![Datum::symbol("run-error")]);
                    }
                }
            });
            Ok(HostOutcome::Pending(token))
        })
        .expect("run native function"),
    );

    NativeLibrary::new("parrot orchestration", vec![1], functions).expect("native library")
}

fn engine(host: InlineSchemeHost, log: BridgeLog) -> Engine {
    let mut config = EngineConfig::try_default().expect("engine config");
    config.limits = Limits {
        instructions: 200_000,
        ..Limits::default()
    };
    config.native_libraries.push(native_library(host, log));
    Engine::try_new(config).expect("scheme engine")
}

fn source_string(value: &str) -> String {
    serde_json::to_string(value).expect("Scheme string quoting")
}

#[test]
fn scheme_creates_runs_and_observes_a_parrot_orchestration_run() {
    let host = host(None);
    let log = BridgeLog::default();
    let input = serde_json::to_string(&OrchestrationValue::text("hello from scheme")).unwrap();
    let run_request = serde_json::to_string(&request("scheme-run", "hello from scheme")).unwrap();
    let mut engine = engine(host, log.clone());
    let source = format!(
        "(import (parrot orchestration))\n(orchestration-create {run_id} {input})\n(orchestration-run {run})\n(orchestration-observe {run_id})",
        run_id = source_string("scheme-run"),
        input = source_string(&input),
        run = source_string(&run_request),
    );
    let evaluation = engine.evaluate(&source).expect("Scheme workflow");
    assert!(evaluation
        .values
        .last()
        .and_then(|value| value.parse::<usize>().ok())
        .is_some_and(|count| count >= 1));
    let replies = log.replies.lock().expect("reply log lock");
    assert_eq!(replies.len(), 1);
    assert_eq!(
        replies[0].output,
        Some(OrchestrationValue::text("hello from scheme"))
    );
    assert!(replies[0].error.is_none());
    drop(replies);
    engine.close().expect("engine close");
}

#[test]
fn rust_calls_a_scheme_procedure_through_the_public_vm_api() {
    let mut vm = Vm::new(Limits::default()).expect("VM");
    let procedure = vm
        .eval("(lambda (value) (+ value 1))")
        .expect("procedure evaluation")
        .objects
        .into_iter()
        .next()
        .expect("procedure root");
    let argument = vm
        .import_value(&Datum::Number(Number::integer(41)), true)
        .expect("argument import");
    let result = vm
        .call_value(&procedure, &[argument])
        .expect("procedure call");
    assert_eq!(result.values, ["42"]);
}

#[test]
fn vm_cancellation_reaches_the_orchestration_run_and_preserves_error_mapping() {
    let host = host(Some(Duration::from_secs(2)));
    let log = BridgeLog::default();
    let run_request = serde_json::to_string(&request("cancelled-run", "cancel me")).unwrap();
    let mut engine = engine(host.clone(), log.clone());
    let source = format!(
        "(import (parrot orchestration)) (orchestration-run {})",
        source_string(&run_request)
    );
    let fiber = engine.start(&source).expect("Scheme fiber");
    assert_eq!(
        fiber.run_slice(4_096).expect("initial slice"),
        FiberState::Waiting
    );
    fiber.cancel();
    let mut terminal = false;
    for _ in 0..20 {
        match fiber.run_slice(4_096) {
            Ok(FiberState::Cancelled | FiberState::Failed | FiberState::Succeeded) => {
                terminal = true;
                break;
            }
            Err(error) if error.kind == ErrorKind::Cancelled => {
                terminal = true;
                break;
            }
            Ok(_) => {}
            Err(error) => panic!("unexpected cancellation error: {error:?}"),
        }
    }
    assert!(terminal, "cancelled fiber must reach a terminal state");
    // Fiber cancellation and the host's worker run on separate schedulers.
    // Wait for the explicit reply instead of assuming it is observable in the
    // same 500 ms window as the fiber's terminal transition.
    for _ in 0..200 {
        if !log.replies.lock().expect("reply log lock").is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let replies = log.replies.lock().expect("reply log lock");
    assert_eq!(replies.len(), 1);
    assert_eq!(
        replies[0].error.as_ref().map(|error| error.code.as_str()),
        Some("cancelled")
    );
    drop(replies);
    engine.close().expect("engine close");
}

#[test]
fn async_continuation_maps_scheme_errors_and_budget_rejection() {
    let host = host(None);
    let log = BridgeLog::default();
    let mut invalid = request("budget-run", "budget");
    invalid.budget = BudgetSnapshot::new(100, 60_000);
    let encoded = serde_json::to_string(&invalid).unwrap();
    let mut engine = engine(host, log.clone());
    let source = format!(
        "(import (parrot orchestration)) (orchestration-run {})",
        source_string(&encoded)
    );
    let evaluation = engine.evaluate(&source).expect("Scheme error symbol");
    assert_eq!(evaluation.values, ["run-error"]);
    let replies = log.replies.lock().expect("reply log lock");
    assert_eq!(
        replies[0].error.as_ref().map(|error| error.code.as_str()),
        Some("budget-invalid")
    );
    drop(replies);
    engine.close().expect("engine close");
}

#[test]
fn fiber_state_waiting_is_backed_by_a_pending_token() {
    let host = host(None);
    let log = BridgeLog::default();
    let run_request = serde_json::to_string(&request("pending-run", "pending")).unwrap();
    let mut engine = engine(host, log);
    let source = format!(
        "(import (parrot orchestration)) (orchestration-run {})",
        source_string(&run_request)
    );
    let fiber = engine.start(&source).expect("Scheme fiber");
    assert_eq!(
        fiber.run_slice(4_096).expect("initial slice"),
        FiberState::Waiting
    );
    assert!(fiber.pending_operation().is_some());
    loop {
        match fiber.run_slice(4_096).expect("continuation slice") {
            FiberState::Succeeded => break,
            FiberState::Cancelled | FiberState::Failed => panic!("continuation failed"),
            FiberState::Ready | FiberState::Running | FiberState::Waiting => {}
        }
    }
    assert_eq!(fiber.result().expect("fiber result").values, ["run-ok"]);
    engine.close().expect("engine close");
}
