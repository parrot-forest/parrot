//! Two trusted hosts share a journal. A second service records business calls.
use super::*;
use parrot_orchestration_core::{EventKind, OrchestrationEvent};
use std::sync::atomic::{AtomicBool, Ordering};

const CASE: &str = "durable::federation::live::restart::dispatch::dispatch_once_across_services";
const LEDGER: &str = "PARROT_SCHEME_DISPATCH_LEDGER";
const FAULT: &str = "PARROT_SCHEME_DISPATCH_FAULT";
const EXIT: i32 = 86;
type Events = DurableServiceClient<TcpDurableServiceTransport>;

fn events(endpoint: &str) -> Events {
    DurableServiceClient::new(
        Arc::new(TcpDurableServiceTransport::new(endpoint)),
        namespace(""),
    )
}

fn event(stream: &str, role: &str, value: &str) -> OrchestrationEvent {
    OrchestrationEvent {
        event_id: format!("{stream}-{role}"),
        run_id: stream.into(),
        step_id: None,
        node_id: Some(role.into()),
        kind: EventKind::CommandClaimed,
        payload: Some(OrchestrationValue::text(value)),
    }
}

struct Contender {
    endpoint: String,
    role: String,
    fault: String,
    won: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl DurableServiceTransport for Contender {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        let claim_stream = match &request.operation {
            DurableServiceOperation::EventAppendBatchIf {
                run_id,
                expected_sequence: 0,
                ..
            } if run_id.starts_with("scheme-dispatch:") => Some(run_id),
            _ => None,
        };
        let claim = claim_stream.is_some();
        let terminal = matches!(
            &request.operation,
            DurableServiceOperation::EventAppendBatchIf {
                expected_sequence: 1,
                ..
            }
        );
        if let Some(stream) = claim_stream {
            // No worker can send the CAS until both have validated the same live wait.
            let sync = events(&self.endpoint);
            sync.append(event("ready", &self.role, &self.fault)).await?;
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let both = sync.read("ready").await.unwrap();
                    if both.len() == 2 {
                        for peer in ["a", "b"] {
                            assert!(both.contains(&event("ready", peer, &self.fault)));
                        }
                        if self.role == "b"
                            && std::env::var_os("PARROT_SCHEME_DISPATCH_ORDERED").is_some()
                        {
                            // Also exercise a stale CAS after the other host has won.
                            while sync.read(stream).await.unwrap().is_empty() {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                        }
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("other dispatcher did not reach the claim");
        }
        let reply = TcpDurableServiceTransport::new(&self.endpoint)
            .call(request)
            .await?;
        if reply.result.is_ok() {
            if claim {
                assert!(!self.won.swap(true, Ordering::SeqCst));
            }
            if (claim && self.fault == "claim-ack") || (terminal && self.fault == "terminal-ack") {
                return Err(DurableError::Unknown {
                    operation_id: reply.request_id,
                    reason: "injected acknowledgement loss".into(),
                });
            }
        }
        Ok(reply)
    }
}

async fn compete(role: &str, endpoint: &str, ledger: &Events, fault: &str) {
    let (_, live) = dispatch_authority().await;
    let won = Arc::new(AtomicBool::new(false));
    let store = client(Contender {
        endpoint: endpoint.into(),
        role: role.into(),
        fault: fault.into(),
        won: won.clone(),
    });
    let service = Service::restore(store, "handoff", live).await.unwrap();
    let result = service
        .dispatch_once(|pending, _| async move {
            // Different event ids expose duplicate effects even for the same operation.
            let state = complete();
            let mut receipt = event("effect", role, &pending.operation_id);
            receipt.kind = EventKind::CommandSettled;
            receipt.step_id = Some(pending.operation_id.clone());
            let settlement = SchemeDispatchReceipt {
                scope: namespace("run-1"),
                pending,
                outcome: state.clone(),
            };
            receipt.payload = Some(OrchestrationValue::Text(
                serde_json::to_string(&settlement).unwrap(),
            ));
            ledger.append(receipt).await.unwrap();
            if fault == "exit" {
                println!("DISPATCH_EXIT {role}");
                std::io::Write::flush(&mut std::io::stdout()).unwrap();
                std::process::exit(EXIT);
            }
            Ok(state)
        })
        .await;
    if won.load(Ordering::SeqCst) {
        match fault {
            "race" => assert_eq!(result.unwrap().state, complete()),
            "terminal-ack" => assert!(
                matches!(result, Err(Error::OutcomeUnknown { operation_id, .. })
                if operation_id == "run-1:scheme:step-1")
            ),
            "claim-ack" => assert!(matches!(result, Err(Error::Unknown { id, request_id, .. })
                if id == "handoff" && !request_id.is_empty())),
            _ => panic!("winner should have exited: {result:?}"),
        }
        println!("DISPATCH_WIN {role}");
    } else {
        assert!(
            matches!(&result, Err(Error::OutcomeUnknown { operation_id, .. })
            if operation_id == "run-1:scheme:step-1"),
            "{result:?}"
        );
        println!("DISPATCH_LOST {role}");
    }
}

async fn reconcile(store: &Store, ledger: &Events, fault: &str) {
    let (caps, live) = dispatch_authority().await;
    let mut expected = bound(&caps);
    expected.deadline_unix_ms = Some(std::env::var(DEADLINE).unwrap().parse().unwrap());
    let service = Service::restore(store.clone(), "handoff", live)
        .await
        .unwrap();
    let retry = service
        .dispatch_once(|_, _| async { panic!("redispatched after restart") })
        .await;
    let saved = store.load("handoff").await.unwrap().unwrap();
    saved.verify_binding(&expected).unwrap();
    let effects = ledger.read("effect").await.unwrap();
    if matches!(fault, "exit" | "claim-ack") {
        assert!(
            matches!(retry, Err(Error::OutcomeUnknown { operation_id, .. })
            if operation_id == expected.operation_id)
        );
        assert_eq!(saved.version, 1);
        assert_eq!(saved.state, State::Pending);
    } else {
        assert!(matches!(retry, Err(Error::Invalid(_))));
        assert_eq!(saved.state, complete());
    }
    if fault == "claim-ack" {
        assert!(effects.is_empty());
        assert!(matches!(
            service.reconcile_dispatch(|_, _, _| async { Ok(None) }).await,
            Err(Error::OutcomeUnknown { operation_id, .. }) if operation_id == expected.operation_id
        ));
        assert_eq!(store.load("handoff").await.unwrap(), Some(saved));
        println!("DISPATCH_PENDING 0");
        return;
    }
    let [entry] = effects.as_slice() else {
        panic!("unexpected ledger {effects:?}")
    };
    let owner = entry.node_id.as_deref().unwrap();
    assert!(matches!(owner, "a" | "b"));
    assert_eq!(entry.kind, EventKind::CommandSettled);
    assert_eq!(entry.step_id.as_ref(), Some(&expected.operation_id));
    let Some(OrchestrationValue::Text(encoded)) = &entry.payload else {
        panic!("missing receipt")
    };
    let receipt: SchemeDispatchReceipt = serde_json::from_str(encoded).unwrap();
    assert_eq!(receipt.outcome, complete());
    let settled = service
        .reconcile_dispatch(|scope, pending, remaining| async move {
            assert_eq!(fault, "exit");
            assert_eq!(scope, receipt.scope);
            assert_eq!(pending, receipt.pending);
            assert!(!remaining.is_zero());
            Ok(Some(receipt))
        })
        .await
        .unwrap();
    assert_eq!(settled.version, 2);
    assert_eq!(settled.state, complete());
    recover(store, &expected, false).await;
    println!("DISPATCH_RECOVERED {owner} 1 2/3");
}

async fn worker_role(role: &str) {
    let endpoint = std::env::var(ENDPOINT).unwrap();
    let ledger = events(&std::env::var(LEDGER).unwrap());
    let fault = std::env::var(FAULT).unwrap();
    let store = client(TcpDurableServiceTransport::new(&endpoint));
    match role {
        "init" => {
            let (caps, live) = dispatch_authority().await;
            let mut record = bound(&caps);
            record.deadline_unix_ms = Some(std::env::var(DEADLINE).unwrap().parse().unwrap());
            Service::provision(store.clone(), record.clone(), live, 1, caps)
                .await
                .unwrap();
            store.create(record).await.unwrap();
        }
        "a" | "b" => compete(role, &endpoint, &ledger, &fault).await,
        "recover" => reconcile(&store, &ledger, &fault).await,
        _ => panic!("unexpected dispatcher role"),
    }
    println!("DISPATCH_FINISHED {role}");
}

async fn launch(role: &str, addr: &str, ledger: &str, fault: &str, until: &str) -> String {
    let out = tokio::time::timeout(
        Duration::from_secs(25),
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE, "--nocapture"])
            .env(ROLE, role)
            .env(ENDPOINT, addr)
            .env(LEDGER, ledger)
            .env(FAULT, fault)
            .env(DEADLINE, until)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    let log = String::from_utf8(out.stdout).unwrap();
    if fault == "exit" && out.status.code() == Some(EXIT) {
        assert!(matches!(role, "a" | "b"));
        assert!(log.lines().any(|s| s == format!("DISPATCH_EXIT {role}")));
    } else {
        assert!(
            out.status.success(),
            "{role} {fault}: {log} {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(log
            .lines()
            .any(|s| s == format!("DISPATCH_FINISHED {role}")));
    }
    log
}

#[tokio::test]
async fn dispatch_once_across_services() {
    if let Ok(role) = std::env::var(ROLE) {
        worker_role(&role).await;
        return;
    }
    for fault in ["race", "claim-ack", "terminal-ack", "exit"] {
        let journal = tempfile::tempdir().unwrap();
        let business = tempfile::tempdir().unwrap();
        let (mut server, addr) = spawn(&journal).await;
        let (mut ledger, ledger_addr) = spawn(&business).await;
        let until = deadline().to_string();
        launch("init", &addr, &ledger_addr, fault, &until).await;
        let (a, b) = tokio::join!(
            launch("a", &addr, &ledger_addr, fault, &until),
            launch("b", &addr, &ledger_addr, fault, &until)
        );
        let marker = if fault == "exit" {
            "DISPATCH_EXIT"
        } else {
            "DISPATCH_WIN"
        };
        let a = a.lines().any(|s| s == format!("{marker} a"));
        let b = b.lines().any(|s| s == format!("{marker} b"));
        assert_ne!(a, b, "{fault}: expected one successful claim");
        server.kill().await.unwrap();
        ledger.kill().await.unwrap();
        let (mut server, addr) = spawn(&journal).await;
        let (mut ledger, ledger_addr) = spawn(&business).await;
        let log = launch("recover", &addr, &ledger_addr, fault, &until).await;
        let expected = if fault == "claim-ack" {
            "DISPATCH_PENDING 0".to_owned()
        } else {
            format!("DISPATCH_RECOVERED {} 1 2/3", if a { "a" } else { "b" })
        };
        assert!(log.lines().any(|s| s == expected));
        server.kill().await.unwrap();
        ledger.kill().await.unwrap();
    }
}
