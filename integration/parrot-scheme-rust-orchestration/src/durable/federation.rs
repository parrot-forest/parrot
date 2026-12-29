use super::*;
use parrot_orchestration_core::BudgetSnapshot;
use parrot_orchestration_runtime::EventStore;
use parrot_orchestration_scheme_adapter::{
    commit_continuation, replay_stored_continuation, SchemeContinuationAdmission as Admission,
    SchemeContinuationRecord as Record, SchemeContinuationState as State,
    SchemeProjection::PortableDatum,
};
use parrot_scheme::{HostOptions, ProtocolProfile};
mod live;

pub(super) const DEADLINE: &str = "PARROT_SCHEME_FEDERATION_DEADLINE";
const ROLE: &str = "PARROT_SCHEME_FEDERATION_ROLE";
const ENDPOINT: &str = "PARROT_SCHEME_FEDERATION_ENDPOINT";
const SOURCE: &str = "(import (rnrs) (parrot actor)) (+ (request) 1/3)";

fn deadline() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000
}

pub(super) fn request(deadline: u64) -> Record {
    let context = Admission::new(
        1,
        "scheme-flow",
        "v1",
        SOURCE,
        &CapabilitySet::default(),
        BudgetSnapshot::new(2, 90_000),
        PortableDatum,
    )
    .unwrap();
    Record::pending_bound(
        SchemeContinuationRequest {
            continuation_id: "handoff".into(),
            application_id: "scheme-consumer".into(),
            tenant_id: "tenant-a".into(),
            run_id: "run-1".into(),
            node_id: "scheme".into(),
            step_id: "step-1".into(),
            generation: 1,
            operation_id: "run-1:scheme:step-1".into(),
            procedure: "add-third".into(),
            payload_digest: Admission::digest("1/3"),
            deadline_unix_ms: Some(deadline),
        },
        context,
    )
    .unwrap()
}

async fn vm_process(role: &str, endpoint: &str, deadline: u64) {
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "durable::federation::exact_recovery_after_lost_ack",
                "--nocapture",
            ])
            .env(ROLE, role)
            .env(ENDPOINT, endpoint)
            .env(DEADLINE, deadline.to_string())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(output.status.success(), "{role}: {output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains(&format!("VM_FINISHED {role}")));
}

async fn worker(endpoint: &str, expected: &Record) {
    let remote = client(DropTerminalAck(TcpDurableServiceTransport::new(endpoint)));
    let pending = remote
        .load(&expected.continuation_id)
        .await
        .unwrap()
        .unwrap();
    let host = Registry::new()
        .build_with_options(
            HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let start = Instant::now();
    let remaining = pending.authorize_dispatch(expected).unwrap();
    let context = host
        .scope(&[], start + remaining.min(Duration::from_secs(10)))
        .unwrap();
    let node = SchemeNode::new(context, "add-third.ss", SOURCE)
        .with_projection(PortableDatum, PortableDatum);
    let input = parrot_scheme::parse_portable_sexpr("1/3").unwrap();
    assert_eq!(
        Admission::digest(&parrot_scheme::render_portable_sexpr(&input).unwrap()),
        pending.payload_digest
    );
    let output = runtime(Arc::new(node))
        .run("run-1", encode_portable_datum(&input).unwrap())
        .await
        .unwrap()
        .output;
    let result = commit_continuation(&remote, &pending, State::Completed { output }).await;
    assert!(
        matches!(result, Err(Error::Unknown { id, request_id, .. }) if id == "handoff" && !request_id.is_empty())
    );
}

async fn recover(remote: &Store, expected: &Record, cancelled: bool) {
    let mut vm = suspended_vm();
    let token = vm.pending_operation().unwrap();
    let record = remote
        .load(&expected.continuation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.version, 2);
    let late = if cancelled {
        State::Completed {
            output: encode_portable_datum(&parrot_scheme::parse_portable_sexpr("2/3").unwrap())
                .unwrap(),
        }
    } else {
        State::Cancelled
    };
    assert!(matches!(
        remote.resolve("handoff", 1, late).await,
        Err(Error::Conflict {
            expected: 1,
            actual: 2,
            ..
        })
    ));
    assert_eq!(
        remote.load("handoff").await.unwrap().as_ref(),
        Some(&record)
    );
    assert!(replay_continuation(&record, &token).is_err());
    let mut stale = expected.clone();
    stale.generation += 1;
    assert!(matches!(
        replay_stored_continuation(remote, &stale, &token).await,
        Err(Error::Invalid(_))
    ));
    stale = expected.clone();
    stale.payload_digest = Admission::digest("2/3");
    assert!(matches!(
        replay_stored_continuation(remote, &stale, &token).await,
        Err(Error::Invalid(_))
    ));
    assert!(replay_stored_continuation(remote, expected, &token)
        .await
        .unwrap());
    assert!(!replay_stored_continuation(remote, expected, &token)
        .await
        .unwrap());
    if cancelled {
        assert_eq!(record.state, State::Cancelled);
        assert_eq!(
            vm.run_slice(512).unwrap_err().kind,
            parrot_scheme_rust::ErrorKind::Cancelled
        );
    } else {
        let RunState::Complete(done) = drive_pending(&mut vm) else {
            panic!("new VM did not complete the waiting call");
        };
        let datum = vm.export_value(&done.objects[0]).unwrap();
        assert_eq!(datum, parrot_scheme::parse_portable_sexpr("2/3").unwrap());
        vm.close_interaction().unwrap();
    }
}

#[tokio::test]
async fn exact_recovery_after_lost_ack() {
    if let Ok(role) = std::env::var(ROLE) {
        let endpoint = std::env::var(ENDPOINT).unwrap();
        let expected = request(std::env::var(DEADLINE).unwrap().parse().unwrap());
        let remote = client(TcpDurableServiceTransport::new(&endpoint));
        match role.as_str() {
            "suspend" => {
                let vm = suspended_vm();
                let token = vm.pending_operation().unwrap();
                remote.create(expected.clone()).await.unwrap();
                assert!(!replay_stored_continuation(&remote, &expected, &token)
                    .await
                    .unwrap());
            }
            "compute" => worker(&endpoint, &expected).await,
            "reject" => reject_unbound(&endpoint, &remote, &expected).await,
            "cancel" => {
                let pending = remote.load("handoff").await.unwrap().unwrap();
                pending.verify_binding(&expected).unwrap();
                let terminal = commit_continuation(&remote, &pending, State::Cancelled)
                    .await
                    .unwrap();
                assert_eq!(terminal.version, 2);
            }
            "resume" => recover(&remote, &expected, false).await,
            "cancelled" => recover(&remote, &expected, true).await,
            _ => panic!("unexpected role"),
        }
        println!("VM_FINISHED {role}");
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let deadline = deadline();
    let (mut service, endpoint) = spawn_service(&root, Some(deadline)).await;
    vm_process("suspend", &endpoint, deadline).await;
    vm_process("compute", &endpoint, deadline).await;
    service.kill().await.unwrap();
    let (mut service, endpoint) = spawn_service(&root, Some(deadline)).await;
    vm_process("resume", &endpoint, deadline).await;
    service.kill().await.unwrap();
}

async fn reject_unbound(endpoint: &str, remote: &Store, expected: &Record) {
    let raw = DurableServiceClient::new(
        Arc::new(TcpDurableServiceTransport::new(endpoint)),
        namespace(""),
    );
    assert!(matches!(
        raw.read("another-stream").await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        raw.append_batch(vec![]).await,
        Err(DurableError::Fenced)
    ));
    for mutate in [
        |r: &mut Record| r.generation += 1,
        |r: &mut Record| r.operation_id.push_str("-wrong"),
        |r: &mut Record| r.node_id.push_str("-wrong"),
        |r: &mut Record| r.payload_digest = Admission::digest("different"),
        |r: &mut Record| r.admission.as_mut().unwrap().flow_version += 1,
        |r: &mut Record| {
            r.admission.as_mut().unwrap().procedure_digest = Admission::digest("other")
        },
        |r: &mut Record| {
            r.admission.as_mut().unwrap().capability_digest = Admission::digest("admin")
        },
        |r: &mut Record| r.admission.as_mut().unwrap().budget.max_steps += 1,
    ] {
        let mut stale = expected.clone();
        mutate(&mut stale);
        assert!(matches!(remote.create(stale).await, Err(Error::Fenced(id)) if id == "handoff"));
        assert!(remote.load("handoff").await.unwrap().is_none());
    }
}

#[tokio::test]
async fn server_rejects_unbound_writes_and_cancellation_survives_restart() {
    let root = tempfile::tempdir().unwrap();
    let deadline = deadline();
    let (mut service, endpoint) = spawn_service(&root, Some(deadline)).await;
    vm_process("reject", &endpoint, deadline).await;
    vm_process("suspend", &endpoint, deadline).await;
    vm_process("cancel", &endpoint, deadline).await;
    service.kill().await.unwrap();
    let (mut service, endpoint) = spawn_service(&root, Some(deadline)).await;
    vm_process("cancelled", &endpoint, deadline).await;
    service.kill().await.unwrap();
}

#[tokio::test]
async fn business_unknown_is_not_a_transport_error_or_a_vm_retry() {
    let root = tempfile::tempdir().unwrap();
    let deadline = deadline();
    let (mut service, endpoint) = spawn_service(&root, Some(deadline)).await;
    let remote = client(TcpDurableServiceTransport::new(&endpoint));
    let expected = request(deadline);
    remote.create(expected.clone()).await.unwrap();
    let vm = suspended_vm();
    let token = vm.pending_operation().unwrap();
    let terminal = State::Unknown {
        reason: "unconfirmed effect".into(),
        retryable: true,
    };
    let result = resolve_pending_with_store(&remote, &expected, &token, terminal.clone()).await;
    assert!(
        matches!(result, Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == expected.operation_id)
    );
    assert!(matches!(
        replay_stored_continuation(&remote, &expected, &token).await,
        Err(Error::OutcomeUnknown { .. })
    ));
    assert_eq!(
        remote.load("handoff").await.unwrap().unwrap().state,
        terminal
    );
    assert!(matches!(
        commit_continuation(&remote, &expected, State::Cancelled).await,
        Err(Error::Conflict { actual: 2, .. })
    ));
    assert!(matches!(
        token.state(),
        parrot_scheme_rust::PendingState::Pending
    ));
    service.kill().await.unwrap();
}

#[tokio::test]
async fn competing_cancellation_and_completion_replay_only_the_durable_winner() {
    let root = tempfile::tempdir().unwrap();
    let deadline = deadline();
    let (mut service, endpoint) = spawn_service(&root, Some(deadline)).await;
    vm_process("suspend", &endpoint, deadline).await;
    let left = client(TcpDurableServiceTransport::new(&endpoint));
    let right = client(TcpDurableServiceTransport::new(&endpoint));
    let pending = left.load("handoff").await.unwrap().unwrap();
    let completed = State::Completed {
        output: encode_portable_datum(&parrot_scheme::parse_portable_sexpr("2/3").unwrap())
            .unwrap(),
    };
    let race = tokio::join!(
        commit_continuation(&left, &pending, completed),
        commit_continuation(&right, &pending, State::Cancelled),
    );
    let (winner, role) = match race {
        (Ok(record), Err(Error::Conflict { actual: 2, .. })) => (record, "resume"),
        (Err(Error::Conflict { actual: 2, .. }), Ok(record)) => (record, "cancelled"),
        other => panic!("expected one terminal CAS winner: {other:?}"),
    };
    assert_eq!(left.load("handoff").await.unwrap(), Some(winner));
    vm_process(role, &endpoint, deadline).await;
    service.kill().await.unwrap();
}
