use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone, Copy)]
enum Stall {
    Route,
    Claim,
    Wait,
    Terminal,
    LateTerminal,
}

struct HoldAck {
    transport: TcpDurableServiceTransport,
    stall: Stall,
    armed: Arc<AtomicBool>,
    entered: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl DurableServiceTransport for HoldAck {
    async fn call(
        &self,
        request: DurableServiceRequest,
    ) -> Result<DurableServiceResponse, DurableError> {
        use DurableServiceOperation::{EventAppendBatchIf, EventReadFrom};
        let selected = match (self.stall, &request.operation) {
            (Stall::Route, EventReadFrom { run_id, .. }) => run_id.starts_with("scheme-route:"),
            (Stall::Claim, EventAppendBatchIf { run_id, .. }) => {
                run_id.starts_with("scheme-dispatch:")
            }
            (Stall::Wait, EventReadFrom { run_id, .. }) => {
                run_id.starts_with("scheme-continuation:")
            }
            (
                Stall::Terminal | Stall::LateTerminal,
                EventAppendBatchIf {
                    expected_sequence: 1,
                    ..
                },
            ) => true,
            _ => false,
        };
        let response = self.transport.call(request).await?;
        if selected && response.result.is_ok() && self.armed.load(Ordering::SeqCst) {
            self.entered.store(true, Ordering::SeqCst);
            if matches!(self.stall, Stall::LateTerminal) {
                // An executor cannot preempt a blocking completion in this poll.
                std::thread::sleep(Duration::from_millis(1600));
                return Ok(response);
            }
            return std::future::pending().await;
        }
        Ok(response)
    }
}

async fn check(stall: Stall, lookup: bool) {
    let root = tempfile::tempdir().unwrap();
    let (mut server, endpoint) = spawn(&root).await;
    let store = client(TcpDurableServiceTransport::new(&endpoint));
    let (caps, authority) = dispatch_authority().await;
    let mut expected = bound(&caps);
    expected.deadline_unix_ms = Some(deadline() - 58_500);
    let original = Service::provision(store.clone(), expected.clone(), authority.clone(), 1, caps)
        .await
        .unwrap();
    store.create(expected.clone()).await.unwrap();
    if lookup {
        let lost = original
            .dispatch_once(|_, _| async { Err(Error::Store("lost".into())) })
            .await;
        assert!(matches!(lost, Err(Error::OutcomeUnknown { .. })));
    }
    let armed = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));
    let service = Service::restore(
        client(HoldAck {
            transport: TcpDurableServiceTransport::new(&endpoint),
            stall,
            armed: armed.clone(),
            entered: entered.clone(),
        }),
        "handoff",
        authority.clone(),
    )
    .await
    .unwrap();
    armed.store(true, Ordering::SeqCst);
    let mut calls = 0;
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        if lookup {
            service
                .reconcile_dispatch(|scope, pending, _| {
                    calls += 1;
                    async move {
                        Ok(Some(SchemeDispatchReceipt {
                            scope,
                            pending,
                            outcome: complete(),
                        }))
                    }
                })
                .await
        } else {
            service
                .dispatch_once(|_, _| {
                    calls += 1;
                    async { Ok(complete()) }
                })
                .await
        }
    })
    .await;
    assert!(entered.load(Ordering::SeqCst));
    let result = result.expect("continuation ignored parent deadline during durable I/O");
    if matches!(stall, Stall::Route) {
        assert!(matches!(result, Err(Error::Fenced(_))));
    } else {
        assert!(
            matches!(result, Err(Error::OutcomeUnknown { ref operation_id, .. })
            if operation_id == &expected.operation_id),
            "late receipt escaped: {:?}",
            result.as_ref().map(|r| r.version)
        );
    }
    let committed = matches!(stall, Stall::Terminal | Stall::LateTerminal);
    assert_eq!(calls, usize::from(committed));
    let saved = store.load("handoff").await.unwrap().unwrap();
    assert_eq!(saved.version, if committed { 2 } else { 1 });
    // The first attempt has its own conservative monotonic deadline. A new
    // process reads the persisted Unix deadline, so establish expiry on that
    // clock before asserting that even an unclaimed operation cannot start.
    let expires = expected.deadline_unix_ms.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            < u128::from(expires)
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("persisted continuation deadline did not elapse");
    let recovered = Service::restore(store.clone(), "handoff", authority)
        .await
        .unwrap();
    assert!(recovered
        .dispatch_once(|_, _| async { panic!("late dispatch") })
        .await
        .is_err());
    let read = recovered
        .reconcile_dispatch(|_, _, _| async { panic!("late lookup") })
        .await;
    if committed {
        assert_eq!(read.unwrap(), saved);
        recover(&store, &expected, false).await;
    } else {
        assert!(read.is_err());
        assert_eq!(saved, expected);
    }
    server.kill().await.unwrap();
}

#[tokio::test]
async fn deadline_before_dispatch_claim() {
    check(Stall::Route, false).await;
}

#[tokio::test]
async fn deadline_during_claim_ack() {
    check(Stall::Claim, false).await;
}

#[tokio::test]
async fn deadline_during_dispatch_terminal_ack() {
    check(Stall::Terminal, false).await;
}

#[tokio::test]
async fn deadline_during_reconciliation_read() {
    check(Stall::Wait, true).await;
}

#[tokio::test]
async fn deadline_during_reconciliation_terminal_ack() {
    check(Stall::Terminal, true).await;
}

#[tokio::test]
async fn late_ack_dispatch() {
    check(Stall::LateTerminal, false).await;
}

#[tokio::test]
async fn late_ack_reconciliation() {
    check(Stall::LateTerminal, true).await;
}
