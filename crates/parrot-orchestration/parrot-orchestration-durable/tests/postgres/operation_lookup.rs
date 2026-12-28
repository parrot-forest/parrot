use super::*;
use parrot_orchestration_durable::postgres::{
    ExternalReceiptRole as Role, HttpOperationReceiptLookup as Http, OperationReceiptLookup,
    OperationReceiptQuery,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}
fn client(server: &TcpListener) -> Arc<Http> {
    let url = format!("http://{}", server.local_addr().unwrap());
    Arc::new(
        Http::new(
            &format!("{url}/sales/"),
            "sales-only",
            &format!("{url}/billing"),
            "billing-only",
        )
        .unwrap(),
    )
}
async fn serve(server: &TcpListener, expected: &Key, role: Role, reply: Option<&Signed>) {
    let (mut socket, _) = server.accept().await.unwrap();
    let mut buf = Vec::new();
    while !buf.ends_with(b"\r\n\r\n") {
        assert!(socket.read_buf(&mut buf).await.unwrap() > 0 && buf.len() < 8192);
    }
    let wire = String::from_utf8(buf).unwrap();
    let (path, bearer) = match role {
        Role::Result => ("sales/v1/result", "sales-only"),
        Role::Charge => ("billing/v1/charge", "billing-only"),
    };
    assert!(
        wire.starts_with(&format!(
            "GET /{path}/{}/1 HTTP/1.1\r\n",
            expected.lookup_id().unwrap()
        )),
        "{wire}"
    );
    assert!(wire.contains(&format!("authorization: Bearer {bearer}\r\n")));
    assert!(!wire.contains(&expected.tenant) && !wire.contains(&expected.run));
    let (status, body) = match reply {
        Some(s) => ("200 OK", serde_json::to_string(s).unwrap()),
        None => ("404 Not Found", String::new()),
    };
    socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
}

async fn setup(db: &PostgresAtomicDurableStore) -> (Arc<Payment>, Key) {
    let (original, k) = pending(db).await;
    assert_eq!(original.calls.load(Ordering::SeqCst), 1);
    Ledger::revise_authority(db, 0, Some(keys(1)))
        .await
        .unwrap();
    (payment(Ledger::managed(db.clone()).await.unwrap()), k)
}
async fn owner(
    db: &PostgresAtomicDurableStore,
    pay: Arc<Payment>,
    lookup: Arc<dyn OperationReceiptLookup>,
    id: &str,
) -> PostgresRunSupervisor {
    (*supervisor(db, "tenant-a", id, pay).await)
        .clone()
        .with_recovery_window(1)
        .unwrap()
        .with_operation_receipt_lookup("work", "1", lookup, Duration::from_secs(2))
        .unwrap()
}

#[tokio::test]
async fn two_owners_pull_only_missing_roles_without_redispatch() {
    let Some(db) = store().await else { return };
    let (pay, k) = setup(&db).await;
    let server = listen().await;
    let source = client(&server);
    let mut first = owner(&db, pay.clone(), source.clone(), "new").await;
    let stop = CancellationHandle::new();
    let result = reissue(
        &signed(&k, Fact::Completed(OrchestrationValue::text("paid"))),
        1,
        1,
    );
    let charge = reissue(&signed(&k, Fact::Charge(cost(7))), 2, 1);
    let before = db.load("run-1").await.unwrap().unwrap();
    let replies = async {
        serve(&server, &k, Role::Result, Some(&result)).await;
        serve(&server, &k, Role::Charge, None).await;
    };
    let (report, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(first.recover_page(&stop), replies)
    })
    .await
    .unwrap();
    assert!(matches!(&report.unwrap()[..],[r] if matches!(r.status,RecoveryStatus::Superseded)));
    assert_eq!(before, db.load("run-1").await.unwrap().unwrap());
    drop(first);
    let mut second = owner(&db, pay.clone(), source.clone(), "second").await;
    let mut third = owner(&db, pay.clone(), source, "third").await;
    let (a, b, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            second.recover_page(&stop),
            third.recover_page(&stop),
            serve(&server, &k, Role::Charge, Some(&charge))
        )
    })
    .await
    .unwrap();
    let reports: Vec<_> = a.unwrap().into_iter().chain(b.unwrap()).collect();
    assert_eq!(reports.iter().filter(|r|matches!(&r.status,RecoveryStatus::Completed(v) if v.output==OrchestrationValue::text("paid"))).count(),1,"{reports:?}");
    let end = db.load("run-1").await.unwrap().unwrap();
    assert!(end.completed);
    assert_eq!(end.admission.unwrap().budget.consumed_cost_micros, 7);
    assert_eq!(pay.calls.load(Ordering::SeqCst), 0);
    assert!(second.recover_page(&stop).await.unwrap().is_empty());
}

struct Delayed {
    entered: Notify,
    release: Notify,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl OperationReceiptLookup for Delayed {
    async fn lookup(&self, q: &OperationReceiptQuery) -> Result<Option<Signed>, DurableError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        Ok(Some(reissue(
            &signed(&q.key, Fact::Completed(OrchestrationValue::text("paid"))),
            1,
            q.revision,
        )))
    }
}

#[tokio::test]
async fn late_receipts_after_revocation_lease_loss_or_stop_cannot_write() {
    for fault in ["revoke", "lease", "stop", "timeout"] {
        let Some(db) = store().await else { return };
        let (pay, k) = setup(&db).await;
        let before = db.load("run-1").await.unwrap().unwrap();
        let source = Arc::new(Delayed {
            entered: Notify::new(),
            release: Notify::new(),
            calls: AtomicUsize::new(0),
        });
        let mut ctl = (*supervisor(&db, "tenant-a", "reader", pay.clone()).await)
            .clone()
            .with_operation_receipt_lookup(
                "work",
                "1",
                source.clone(),
                Duration::from_millis(if fault == "timeout" { 50 } else { 3000 }),
            )
            .unwrap();
        let stop = CancellationHandle::new();
        let inject = async {
            source.entered.notified().await;
            match fault {
                "revoke" => {
                    Ledger::revise_authority(&db, 1, None).await.unwrap();
                }
                "lease" => {
                    let n=sqlx::query("update orchestration_leases set fencing_token=fencing_token+1 where application_id=$1 and owner='reader'")
                        .bind(&k.application).execute(db.pool()).await.unwrap().rows_affected();
                    assert_eq!(n, 1);
                }
                "stop" => {
                    stop.cancel();
                }
                "timeout" => return,
                _ => unreachable!(),
            }
            source.release.notify_one();
        };
        let (result, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(ctl.recover_page(&stop), inject)
        })
        .await
        .unwrap();
        let reports = result.unwrap();
        assert!(
            matches!(&reports[..],[r] if !matches!(r.status,RecoveryStatus::Completed(_))),
            "{fault}: {reports:?}"
        );
        assert_eq!(
            source.calls.load(Ordering::SeqCst),
            if fault == "timeout" { 2 } else { 1 }
        );
        assert_eq!(pay.calls.load(Ordering::SeqCst), 0);
        assert_eq!(db.load("run-1").await.unwrap().unwrap(), before);
        let count: i64 = sqlx::query_scalar(
            "select count(*) from orchestration_operation_receipts where application_id=$1",
        )
        .bind(&k.application)
        .fetch_one(db.pool())
        .await
        .unwrap();
        assert_eq!(count, 0, "{fault}");
    }
}

#[tokio::test]
async fn reject_unsafe_endpoint_redirect_wrong_identity_and_oversize() {
    let url = "https://example.invalid";
    for invalid in [
        "http://example.invalid",
        "https://x:y@example.invalid",
        "https://example.invalid?key=x",
        "https://example.invalid/#x",
    ] {
        assert!(Http::new(invalid, "read-business", url, "read-fees").is_err());
    }
    assert!(Http::new(url, "same", url, "same").is_err());
    let server = listen().await;
    let target = listen().await;
    let source = client(&server);
    let query = OperationReceiptQuery {
        key: Key {
            application: "app".into(),
            runtime: "rt".into(),
            tenant: "t".into(),
            run: "run".into(),
            step: "step".into(),
            attempt: 1,
            operation: "pay".into(),
            intent: [5; 32],
        },
        role: Role::Result,
        revision: 1,
    };
    let mut wrong = query.key.clone();
    wrong.operation = "other".into();
    let bodies = [
        signed(&wrong, Fact::Cancelled),
        signed(&query.key, Fact::Charge(cost(2))),
    ]
    .map(|s| serde_json::to_string(&s).unwrap());
    let mut responses = vec![
        format!(
            "307 Temporary Redirect\r\nLocation: http://{}/redirect\r\nContent-Length: 0\r\n\r\n",
            target.local_addr().unwrap()
        ),
        "200 OK\r\nContent-Length: 9000000\r\n\r\n".to_string(),
    ];
    responses.extend(bodies.map(|b| format!("200 OK\r\nContent-Length: {}\r\n\r\n{b}", b.len())));
    for response in responses {
        let upstream = async {
            let (mut socket, _) = server.accept().await.unwrap();
            let mut buf = [0; 2048];
            assert!(socket.read(&mut buf).await.unwrap() > 0);
            socket
                .write_all(format!("HTTP/1.1 {response}").as_bytes())
                .await
                .unwrap();
            std::future::pending::<()>().await
        };
        tokio::select! {
            res=source.lookup(&query)=>assert!(res.is_err()),
            _=target.accept()=>panic!("redirected credentials"),
            _=upstream=>unreachable!(),
            _=sleep(Duration::from_secs(2))=>panic!("unbounded lookup"),
        }
    }
}

#[tokio::test]
async fn reconcile_claim_after_process_exit_without_touching_queued_sibling() {
    super::super::node_queue::process_recovery(true, true).await
}

pub(in super::super) async fn pull_after_crash(
    db: &PostgresAtomicDurableStore,
    owner: PostgresRunSupervisor,
    stop: &CancellationHandle,
) -> parrot_orchestration_durable::postgres::RecoveryReport {
    let cp = db.load("run-1").await.unwrap().unwrap();
    let active = cp
        .active_nodes
        .iter()
        .find(|a| a.node.id == "step")
        .unwrap();
    let k = Key::new(&active.node, &active.context, "payment-step").unwrap();
    let effects: Vec<String> =
        sqlx::query_scalar("select node from dispatch_test_effects where app=$1")
            .bind(&k.application)
            .fetch_all(db.pool())
            .await
            .unwrap();
    assert_eq!(effects, vec!["step"]);
    Ledger::revise_authority(db, 0, Some(keys(1)))
        .await
        .unwrap();
    let server = listen().await;
    let mut owner = owner
        .with_operation_receipt_lookup("work", "1", client(&server), Duration::from_secs(1))
        .unwrap();
    let result = reissue(
        &signed(&k, Fact::Completed(OrchestrationValue::text("paid"))),
        1,
        1,
    );
    let charge = reissue(
        &signed(
            &k,
            Fact::Charge(ResourceCost {
                cost_micros: 1,
                ..Default::default()
            }),
        ),
        2,
        1,
    );
    let replies = async {
        serve(&server, &k, Role::Result, Some(&result)).await;
        serve(&server, &k, Role::Charge, Some(&charge)).await;
    };
    let (reports, ()) = timeout(Duration::from_secs(4), async {
        tokio::join!(owner.recover_page(stop), replies)
    })
    .await
    .unwrap();
    reports.unwrap().pop().unwrap()
}
