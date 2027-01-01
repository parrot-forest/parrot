use parrot_agent_core::{AgentValue, ChatMessage, MessageRole};
use parrot_agent_durable::{
    session::{SessionChange::*, SessionCommit::*, SessionCursor, SessionStore},
    MemoryStore,
};

const START: SessionCursor = SessionCursor {
    generation: 0,
    revision: 0,
};
const CREATED: SessionCursor = SessionCursor {
    generation: 1,
    revision: 1,
};

async fn handoff(store: &dyn SessionStore, peer: &dyn SessionStore, id: &str) {
    assert_eq!(store.load_session(id).await.unwrap(), None);
    let (a, b) = tokio::join!(
        store.commit_session(id, "a", "create", START, &Create),
        peer.commit_session(id, "a", "create", START, &Create),
    );
    let results = [a.unwrap(), b.unwrap()];
    assert!(results.contains(&Applied(CREATED)) && results.contains(&Replayed(CREATED)));
    let begin = Begin {
        turn: "turn".into(),
        input: AgentValue::Integer(3),
        messages: vec![ChatMessage::text(MessageRole::User, "question")],
    };
    let complete = Complete {
        turn: "turn".into(),
        output: AgentValue::Integer(4),
        messages: vec![ChatMessage::text(MessageRole::Assistant, "answer")],
    };
    let opened = SessionCursor {
        generation: 1,
        revision: 2,
    };
    assert_eq!(
        store
            .commit_session(id, "a", "start", CREATED, &begin)
            .await
            .unwrap(),
        Applied(opened)
    );
    let changed = Begin {
        turn: "turn".into(),
        input: AgentValue::Integer(4),
        messages: vec![],
    };
    assert!(store
        .commit_session(id, "a", "start", CREATED, &changed)
        .await
        .is_err());
    assert!(store
        .commit_session(
            id,
            "a",
            "second",
            opened,
            &Begin {
                turn: "other".into(),
                input: AgentValue::Null,
                messages: vec![]
            }
        )
        .await
        .is_err());
    let freeze = Offer { target: "b".into() };
    let frozen = SessionCursor {
        generation: 1,
        revision: 3,
    };
    assert_eq!(
        store
            .commit_session(id, "a", "freeze", opened, &freeze)
            .await
            .unwrap(),
        Applied(frozen)
    );
    let accept = Accept {
        offer: "freeze".into(),
    };
    for (writer, change) in [
        ("a", &complete),
        ("b", &complete),
        ("c", &accept),
        ("a", &freeze),
    ] {
        assert!(peer
            .commit_session(id, writer, "bad", frozen, change)
            .await
            .is_err());
    }
    assert!(peer
        .commit_session(
            id,
            "b",
            "bad",
            frozen,
            &Accept {
                offer: "different".into()
            }
        )
        .await
        .is_err());
    let state = peer.load_session(id).await.unwrap().unwrap();
    assert_eq!(state.cursor, frozen);
    assert_eq!(state.pending.unwrap().target, "b");
    let acquired = SessionCursor {
        generation: 2,
        revision: 4,
    };
    assert_eq!(
        peer.commit_session(id, "b", "acquire", frozen, &accept)
            .await
            .unwrap(),
        Applied(acquired)
    );
    assert!(store
        .commit_session(id, "a", "late", acquired, &complete)
        .await
        .is_err());
    assert!(peer
        .commit_session(
            id,
            "b",
            "late",
            SessionCursor {
                generation: 1,
                ..acquired
            },
            &complete
        )
        .await
        .is_err());
    let done = SessionCursor {
        generation: 2,
        revision: 5,
    };
    assert_eq!(
        peer.commit_session(id, "b", "done", acquired, &complete)
            .await
            .unwrap(),
        Applied(done)
    );
    for (writer, op, prior, change, receipt) in [
        ("a", "create", START, &Create, CREATED),
        ("a", "start", CREATED, &begin, opened),
        ("a", "freeze", opened, &freeze, frozen),
        ("b", "acquire", frozen, &accept, acquired),
        ("b", "done", acquired, &complete, done),
    ] {
        assert_eq!(
            store
                .commit_session(id, writer, op, prior, change)
                .await
                .unwrap(),
            Replayed(receipt)
        );
    }
    assert!(store
        .commit_session(id, "b", "again", done, &complete)
        .await
        .is_err());
    assert!(store
        .commit_session(id, "b", "repeat", done, &begin)
        .await
        .is_err());
    let saved = store.load_session(id).await.unwrap().unwrap();
    assert_eq!(saved.cursor, done);
    assert_eq!(saved.owner, "b");
    assert!(saved.pending.is_none());
    assert_eq!(saved.session.version, 2);
    assert_eq!(saved.session.turns.len(), 1);
    let turn = &saved.session.turns[0];
    assert_eq!(turn.messages.len(), 2);
    assert_eq!(turn.input, Some(AgentValue::Integer(3)));
    assert_eq!(turn.output, Some(AgentValue::Integer(4)));
}

async fn race(store: &dyn SessionStore, peer: &dyn SessionStore, id: &str) {
    store
        .commit_session(id, "a", "create", START, &Create)
        .await
        .unwrap();
    let offer = Offer { target: "b".into() };
    store
        .commit_session(id, "a", "request", CREATED, &offer)
        .await
        .unwrap();
    let frozen = SessionCursor {
        generation: 1,
        revision: 2,
    };
    let accept = Accept {
        offer: "request".into(),
    };
    let withdraw = Withdraw {
        offer: "request".into(),
    };
    let (a, b) = tokio::join!(
        store.commit_session(id, "a", "cancel", frozen, &withdraw),
        peer.commit_session(id, "b", "take", frozen, &accept),
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let saved = store.load_session(id).await.unwrap().unwrap();
    assert_eq!(saved.owner, if a.is_ok() { "a" } else { "b" });
    assert_eq!(
        saved.cursor,
        SessionCursor {
            generation: 2,
            revision: 3
        }
    );
    assert!(saved.pending.is_none());
    let old = saved.cursor;
    let target = if saved.owner == "a" { "b" } else { "a" };
    let next = Offer {
        target: target.into(),
    };
    store
        .commit_session(id, &saved.owner, "request2", old, &next)
        .await
        .unwrap();
    let pending = store.load_session(id).await.unwrap().unwrap();
    assert!(peer
        .commit_session(id, target, "stale", pending.cursor, &accept)
        .await
        .is_err());
    store
        .commit_session(
            id,
            &saved.owner,
            "withdraw2",
            pending.cursor,
            &Withdraw {
                offer: "request2".into(),
            },
        )
        .await
        .unwrap();
    let final_state = peer.load_session(id).await.unwrap().unwrap();
    assert_eq!(final_state.owner, saved.owner);
    assert_eq!(
        final_state.cursor,
        SessionCursor {
            generation: 3,
            revision: 5
        }
    );
}

#[tokio::test]
async fn memory_owner_and_receipts() {
    let store = MemoryStore::default();
    handoff(&store, &store.clone(), "s").await;
    race(&store, &store.clone(), "race").await;
}

#[tokio::test]
async fn malformed_changes_preserve_state() {
    let store = MemoryStore::default();
    for bad in ["", " ", "x\0y", &"x".repeat(1025)] {
        assert!(store
            .commit_session(bad, "a", "op", START, &Create)
            .await
            .is_err());
        assert!(store
            .commit_session("s", bad, "op", START, &Create)
            .await
            .is_err());
        assert!(store
            .commit_session("s", "a", bad, START, &Create)
            .await
            .is_err());
    }
    store
        .commit_session("s", "a", "op", START, &Create)
        .await
        .unwrap();
    let before = store.load_session("s").await.unwrap();
    for change in [
        Offer { target: "a".into() },
        Begin {
            turn: "one".into(),
            input: AgentValue::Float(f64::NAN),
            messages: vec![],
        },
        Accept {
            offer: "none".into(),
        },
    ] {
        assert!(store
            .commit_session("s", "a", "invalid", CREATED, &change)
            .await
            .is_err());
    }
    assert_eq!(store.load_session("s").await.unwrap(), before);
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires PARROT_ORCHESTRATION_DATABASE_URL"]
async fn postgres_turn_ledger_fences_claims_and_preserves_pending_across_handoff() {
    use parrot_agent_durable::postgres::{PgPool, PostgresAgentStore};
    use parrot_agent_durable::{ClaimState, IdempotencyClaim};
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let app = format!("turn-{:?}", std::process::id());
    let db = PgPool::connect(&url).await.unwrap();
    let a = PostgresAgentStore::new(db.clone(), &app, "r", "t").unwrap();
    let b = PostgresAgentStore::new(PgPool::connect(&url).await.unwrap(), &app, "r", "t").unwrap();
    a.migrate().await.unwrap();
    a.commit_session("s", "a", "create", START, &Create)
        .await
        .unwrap();
    let begin = Begin {
        turn: "one".into(),
        input: AgentValue::Null,
        messages: vec![ChatMessage::text(MessageRole::User, "ask")],
    };
    let Applied(open) = a
        .commit_session("s", "a", "start", CREATED, &begin)
        .await
        .unwrap()
    else {
        panic!()
    };
    let old = a.turn_ledger("s", "one", "a", open).unwrap();
    let wrong = b.turn_ledger("s", "one", "b", open).unwrap();
    assert!(wrong.claim("effect", "input").await.is_err());
    assert_eq!(
        old.claim("effect", "input").await.unwrap(),
        IdempotencyClaim::New
    );
    let mut lock = db.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar(
        "select pg_backend_pid() from parrot_agent_sessions where application_id=$1 and session_id='s' for update"
    ).bind(&app).fetch_one(&mut *lock).await.unwrap();
    let pool = &db;
    let wait_for = |owner: i32| async move {
        tokio::time::timeout(std::time::Duration::from_secs(8), async {
            loop {
                let waiting: Option<i32> = sqlx::query_scalar(
                    "select pid from pg_stat_activity where $1 = any(pg_blocking_pids(pid)) limit 1"
                ).bind(owner).fetch_optional(pool).await.unwrap();
                if let Some(pid) = waiting {
                    return pid;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    };
    let source = a.clone();
    let offer = tokio::spawn(async move {
        source
            .commit_session("s", "a", "offer", open, &Offer { target: "b".into() })
            .await
    });
    let first = wait_for(pid).await;
    let late = old.clone();
    let queued = tokio::spawn(async move { late.claim("next", "input").await });
    wait_for(first).await;
    lock.commit().await.unwrap();
    assert!(queued.await.unwrap().is_err());
    let Applied(frozen) = offer.await.unwrap().unwrap() else {
        panic!()
    };
    assert!(old.claim("next", "input").await.is_err());
    let pending = a.turn_ledger("s", "one", "a", frozen).unwrap();
    assert!(pending.claim("next", "input").await.is_err());
    let Applied(taken) = b
        .commit_session(
            "s",
            "b",
            "accept",
            frozen,
            &Accept {
                offer: "offer".into(),
            },
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(old.complete("effect", AgentValue::Null).await.is_err());
    assert!(old.inspect_claim("effect", "input").await.is_err());
    let current = b.turn_ledger("s", "one", "b", taken).unwrap();
    assert_eq!(current.inspect_claim("next", "input").await.unwrap(), None);
    assert_eq!(
        current.inspect_claim("effect", "input").await.unwrap(),
        Some(ClaimState::Pending)
    );
    assert_eq!(
        current.claim("effect", "input").await.unwrap(),
        IdempotencyClaim::Existing
    );
    assert!(current.claim("effect", "changed").await.is_err());
    current
        .complete("effect", AgentValue::Integer(12))
        .await
        .unwrap();
    assert_eq!(
        current.result("effect").await.unwrap(),
        Some(AgentValue::Integer(12))
    );
    assert!(old.result("effect").await.is_err());
    let complete = Complete {
        turn: "one".into(),
        output: AgentValue::Integer(12),
        messages: vec![ChatMessage::text(MessageRole::Assistant, "done")],
    };
    let Applied(end) = b
        .commit_session("s", "b", "end", taken, &complete)
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(b
        .turn_ledger("s", "one", "b", end)
        .unwrap()
        .claim("next", "input")
        .await
        .is_err());
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires PARROT_ORCHESTRATION_DATABASE_URL"]
async fn postgres_session_handoff() {
    use parrot_agent_durable::postgres::{PgPool, PostgresAgentStore};
    use parrot_agent_durable::{ClaimState, IdempotencyClaim, IdempotencyStore};
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    let db = PgPool::connect(&url).await.unwrap();
    if let Ok(app) = std::env::var("PARROT_TEST_SESSION_RECEIVER") {
        let target = PostgresAgentStore::new(db.clone(), &app, "r", "t").unwrap();
        assert_eq!(
            target.inspect_claim("charge", "intent").await.unwrap(),
            Some(ClaimState::Pending)
        );
        assert_eq!(
            target.claim("charge", "intent").await.unwrap(),
            IdempotencyClaim::Existing
        );
        assert!(target.claim("charge", "different").await.is_err());
        let cursor = SessionCursor {
            generation: 1,
            revision: 2,
        };
        let accept = Accept {
            offer: "send".into(),
        };
        assert_eq!(
            target
                .commit_session("transfer", "b", "take", cursor, &accept)
                .await
                .unwrap(),
            Applied(SessionCursor {
                generation: 2,
                revision: 3
            })
        );
        target
            .complete("charge", AgentValue::Integer(1))
            .await
            .unwrap();
        return;
    }
    let app = format!(
        "agent-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let store = PostgresAgentStore::new(db.clone(), &app, "r", "t").unwrap();
    store.migrate().await.unwrap();
    let second = PgPool::connect(&url).await.unwrap();
    let peer = PostgresAgentStore::new(second.clone(), &app, "r", "t").unwrap();
    assert!(store.complete("charge", AgentValue::Null).await.is_err());
    let (left, right) = tokio::join!(
        store.claim("charge", "intent"),
        peer.claim("charge", "intent")
    );
    let outcomes = [left.unwrap(), right.unwrap()];
    assert!(
        outcomes.contains(&IdempotencyClaim::New) && outcomes.contains(&IdempotencyClaim::Existing)
    );
    handoff(&store, &peer, "s").await;
    for n in 0..10 {
        race(&store, &peer, &format!("race-{n}")).await;
    }
    for (a, r, t) in [
        ("other", "r", "t"),
        (app.as_str(), "other", "t"),
        (&app, "r", "other"),
    ] {
        let other = PostgresAgentStore::new(db.clone(), a, r, t).unwrap();
        assert!(other
            .inspect_claim("charge", "intent")
            .await
            .unwrap()
            .is_none());
        assert!(other.load_session("s").await.unwrap().is_none());
        assert!(other
            .commit_session(
                "s",
                "b",
                "acquire",
                SessionCursor {
                    generation: 1,
                    revision: 3
                },
                &Accept {
                    offer: "freeze".into()
                }
            )
            .await
            .is_err());
    }
    store
        .commit_session("transfer", "a", "init", START, &Create)
        .await
        .unwrap();
    store
        .commit_session(
            "transfer",
            "a",
            "send",
            CREATED,
            &Offer { target: "b".into() },
        )
        .await
        .unwrap();
    db.close().await;
    second.close().await;
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "postgres_session_handoff", "--ignored"])
        .env("PARROT_TEST_SESSION_RECEIVER", &app)
        .status()
        .unwrap();
    assert!(status.success());
    let db = PgPool::connect(&url).await.unwrap();
    let resumed = PostgresAgentStore::new(db.clone(), &app, "r", "t").unwrap();
    assert_eq!(
        resumed.result("charge").await.unwrap(),
        Some(AgentValue::Integer(1))
    );
    resumed
        .complete("charge", AgentValue::Integer(1))
        .await
        .unwrap();
    assert!(resumed
        .complete("charge", AgentValue::Integer(2))
        .await
        .is_err());
    assert!(resumed.inspect_claim("charge", "changed").await.is_err());
    assert_eq!(
        resumed.inspect_claim("charge", "intent").await.unwrap(),
        Some(ClaimState::Completed(AgentValue::Integer(1)))
    );
    let saved = resumed.load_session("transfer").await.unwrap().unwrap();
    assert_eq!(saved.owner, "b");
    let frozen = SessionCursor {
        generation: 1,
        revision: 2,
    };
    assert_eq!(
        resumed
            .commit_session(
                "transfer",
                "b",
                "take",
                frozen,
                &Accept {
                    offer: "send".into()
                }
            )
            .await
            .unwrap(),
        Replayed(saved.cursor)
    );
    assert!(resumed
        .commit_session(
            "transfer",
            "a",
            "late",
            frozen,
            &Withdraw {
                offer: "send".into()
            }
        )
        .await
        .is_err());
    sqlx::query("update parrot_agent_sessions set generation=1 where application_id=$1 and session_id='transfer'")
        .bind(&app).execute(&db).await.unwrap();
    assert!(resumed.load_session("transfer").await.is_err());
}
