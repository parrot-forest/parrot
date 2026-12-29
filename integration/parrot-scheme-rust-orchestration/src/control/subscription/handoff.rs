use super::*;
use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
use parrot_orchestration_runtime::DurableNamespace;

fn receipt(batch: &Datum) -> String {
    let (Datum::String(token), _) = unpack(batch) else {
        panic!()
    };
    token
}

fn read_receipts() -> Vec<String> {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn confirm(token: &str) -> Datum {
    Datum::List(
        vec![Datum::String("42".into()), Datum::String(token.into())],
        None,
    )
}

#[tokio::test]
#[ignore = "requires the isolated PostgreSQL subscription controller"]
async fn subscription_handoff() {
    let role = std::env::var("PARROT_TEST_HANDOFF_ROLE").unwrap();
    let db = sqlx::PgPool::connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::default());
    let workflow = orders(calls.clone());
    let runtime = workflow.inline_runtime();
    let scoped = |app: &str| {
        Arc::new(PostgresAtomicDurableStore::new(
            db.clone(),
            DurableNamespace::new(app, runtime.runtime_id(), "shop", ""),
        ))
    };
    let source = scoped(runtime.application_id());
    let cursors = scoped("scheme-subscriber");
    if role == "owner" {
        source.migrate().await.unwrap();
    }
    let plane = Arc::new(
        MemoryControlPlane::new(runtime.clone())
            .with_checkpoint_store(source.clone())
            .with_idempotency_store(source),
    );
    let control = Arc::new(
        SchemeControl::new(
            plane.clone(),
            runtime,
            "operator",
            BudgetSnapshot::new(10, 5000),
            CapabilitySet::default(),
        )
        .unwrap(),
    );
    let (_host, api) = deploy(&control, "shop");
    if role == "owner" {
        api.invoke("script.start/v1", args(r#"("42" "start" "paid")"#))
            .await
            .unwrap();
    }
    let run = control.run_id("shop", "42");
    let stop = Instant::now() + Duration::from_secs(5);
    loop {
        let result = api.invoke("script.inspect/v1", args(r#"("42")"#)).await;
        if matches!(&result, Ok(Datum::List(items,None)) if items.first()==Some(&Datum::String("completed".into())))
        {
            break;
        }
        if Instant::now() >= stop {
            panic!(
                "observation {result:?}, calls {}, control {:?}",
                calls.load(Ordering::SeqCst),
                plane.inspect("shop", &run).await
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let Datum::List(events, None) = api
        .invoke("script.events/v1", args(r#"("42" 0 64)"#))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(events.len() >= 3);
    let (_subscriber, ctx) = subscriber(control.clone(), cursors.clone(), "audit", "shop");
    let (_foreign, foreign) = subscriber(control, cursors, "audit", "other");
    let poll = args(r#"("42" 0)"#);
    assert!(foreign.invoke(READ, poll.clone()).await.is_err());
    let first = ctx.invoke(READ, poll.clone()).await.unwrap();
    let mut tokens = vec![receipt(&first)];
    match role.as_str() {
        "owner" => {
            assert_eq!(unpack(&first).1, events[0]);
            assert_eq!(ctx.invoke(READ, poll).await.unwrap(), first);
        }
        "successor" => {
            assert_eq!(tokens, read_receipts());
            assert_eq!(unpack(&first).1, events[0]);
            assert!(foreign.invoke(ACK, ack(&first)).await.is_err());
            for _ in 0..2 {
                assert_eq!(
                    ctx.invoke(CONFIRM, ack(&first)).await.unwrap(),
                    Datum::Boolean(true)
                );
            }
            let second = ctx.invoke(READ, poll).await.unwrap();
            assert_eq!(unpack(&second).1, events[1]);
            assert_ne!(receipt(&first), receipt(&second));
            tokens.push(receipt(&second));
        }
        "stale" => {
            let previous = read_receipts();
            assert_eq!(previous.len(), 2);
            assert_eq!(tokens[0], previous[1]);
            assert_eq!(unpack(&first).1, events[1]);
            ctx.invoke(CONFIRM, ack(&first)).await.unwrap();
            assert!(matches!(
                ctx.invoke(ACK, confirm(&previous[0])).await,
                Err(Error::Denied)
            ));
            for expected in &events[2..] {
                let page = ctx.invoke(READ, poll.clone()).await.unwrap();
                assert_eq!(&unpack(&page).1, expected);
                ctx.invoke(CONFIRM, ack(&page)).await.unwrap();
            }
            assert_eq!(ctx.invoke(READ, poll).await.unwrap(), Datum::Boolean(false));
            tokens.clear();
        }
        _ => panic!("unexpected subscription role"),
    }
    let count = calls.load(Ordering::SeqCst);
    assert_eq!(count, usize::from(role == "owner"));
    println!(
        "SUBSCRIPTION {}",
        serde_json::json!({
            "role": role, "events": events.len(), "tokens": tokens, "calls": count,
        })
    );
}
