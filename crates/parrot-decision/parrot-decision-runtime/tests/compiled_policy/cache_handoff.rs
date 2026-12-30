use super::*;

async fn revise(db: &PostgresPolicyStore, revision: i64, enabled: bool) {
    for (principal, resource) in [("reader", decision()), ("provider", route())] {
        assert_eq!(
            db.revise_cache_access(principal, &resource, revision, enabled)
                .await
                .unwrap(),
            revision + 1
        );
    }
}

async fn verify_pinned(db: &PostgresPolicyStore, tenant: &str) {
    let pinned = db.recover_with_facts("fixed").await.unwrap();
    assert_eq!(pinned.event().revision, 1);
    assert_eq!(pinned.event().selection.version, "2");
    assert_eq!(*pinned.snapshot(), facts(tenant, "snap", 1));
    assert_eq!(*pinned.input(), input(tenant, 1));
    assert_eq!(pinned.evaluate().unwrap(), example("2").expected);
}

async fn phase(db: &PostgresPolicyStore, tenant: &str, role: &str, revoked: bool) -> usize {
    let decisions = cache(db, "reader", 60_000);
    let source = Arc::new(Source::default());
    let provider = gateway(db, &source);
    let read = || provider.fetch_shared(req(tenant));
    match role {
        "owner" => {
            publish(db, &plan(1, "1", "2", 100)).await;
            db.admit_with_facts("fixed", &input(tenant, 1), &facts(tenant, "snap", 1))
                .await
                .unwrap();
            revise(db, 0, true).await;
            let result = decisions.evaluate("fixed", "2").await.unwrap();
            assert!(!result.hit);
            assert_eq!(result.value, example("2").expected);
            let fact = read().await.unwrap();
            assert!(!fact.hit);
            assert_eq!(fact.value.value, Some(V::Integer(0)));
            if revoked {
                revise(db, 1, false).await;
            }
        }
        "takeover" => {
            if !revoked {
                let result = decisions.evaluate("fixed", "2").await.unwrap();
                assert!(result.hit);
                assert_eq!(result.value, example("2").expected);
                let fact = read().await.unwrap();
                assert!(fact.hit);
                assert_eq!(fact.value.value, Some(V::Integer(0)));
                revise(db, 1, false).await;
            }
            assert!(matches!(
                decisions.evaluate("fixed", "2").await,
                Err(Denied)
            ));
            assert!(matches!(read().await, Err(DecisionError::InvalidInput(_))));
        }
        "stale" => {
            for (principal, resource) in [("reader", decision()), ("provider", route())] {
                assert_eq!(
                    db.cache_access(principal, &resource).await.unwrap(),
                    Some((2, false))
                );
                assert!(matches!(
                    db.revise_cache_access(principal, &resource, 1, true).await,
                    Err(Conflict)
                ));
            }
            assert!(matches!(
                decisions.evaluate("fixed", "2").await,
                Err(Denied)
            ));
            assert!(matches!(read().await, Err(DecisionError::InvalidInput(_))));
        }
        "renew" => {
            revise(db, 2, true).await;
            assert!(!decisions.evaluate("fixed", "2").await.unwrap().hit);
            assert!(!read().await.unwrap().hit);
            assert!(decisions.evaluate("fixed", "2").await.unwrap().hit);
            assert!(read().await.unwrap().hit);
            publish(db, &plan(2, "1", "2", 0)).await;
        }
        "replay" => {
            // A new deployment invalidates both entries. A prior decision
            // remains pinned even though fresh admissions select version 1.
            assert_eq!(db.current().await.unwrap().revision, 2);
            let result = decisions.evaluate("fixed", "2").await.unwrap();
            assert!(!result.hit);
            assert_eq!(result.value, example("2").expected);
            assert!(!read().await.unwrap().hit);
            assert!(decisions.evaluate("fixed", "2").await.unwrap().hit);
            assert!(read().await.unwrap().hit);
            let fresh = db
                .admit_with_facts("fresh", &input(tenant, 1), &facts(tenant, "snap", 1))
                .await
                .unwrap();
            assert_eq!(fresh.event().revision, 2);
            assert_eq!(fresh.event().selection.version, "1");
            assert_eq!(fresh.evaluate().unwrap(), example("1").expected);
        }
        _ => panic!("unexpected cache handoff phase"),
    }
    verify_pinned(db, tenant).await;
    let calls = source.calls.load(SeqCst);
    assert_eq!(
        calls,
        usize::from(matches!(role, "owner" | "renew" | "replay"))
    );
    calls
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn decision_cache_handoff() {
    if let Ok(role) = std::env::var("PARROT_TEST_HANDOFF_ROLE") {
        let tenant = std::env::var("PARROT_TEST_HANDOFF_APP").unwrap();
        let revoked = match std::env::var("PARROT_CACHE_HANDOFF").unwrap().as_str() {
            "warm" => false,
            "revoked" => true,
            _ => panic!("unexpected cache scenario"),
        };
        let pool = pool().await;
        if role == "owner" {
            sqlx::raw_sql(POLICY_SCHEMA).execute(&pool).await.unwrap();
        }
        let calls = phase(&store(&pool, &tenant, 11), &tenant, &role, revoked).await;
        println!(
            "DECISION_CACHE {}",
            serde_json::json!({"role": role, "revoked": revoked, "calls": calls})
        );
        return;
    }
    // The standard PostgreSQL suite exercises both sequences even without
    // the dedicated multi-process promotion controller.
    for revoked in [false, true] {
        let (_pool, tenant, db) = setup().await;
        for role in ["owner", "takeover", "stale", "renew", "replay"] {
            phase(&db, &tenant, role, revoked).await;
        }
    }
}
