use super::*;
use parrot_agent_core::{ChatMessage, MessageRole, UsageBudget, UsageTotals};
use parrot_agent_durable::{
    postgres::{PgPool, PostgresAgentStore},
    session::{SessionChange::*, SessionCommit::Applied, SessionCursor, SessionStore},
    IdempotencyClaim, IdempotencyStore,
};

async fn store(app: &str) -> PostgresAgentStore {
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap();
    PostgresAgentStore::new(PgPool::connect(&url).await.unwrap(), app, "r", "t").unwrap()
}

async fn open(db: &PostgresAgentStore) -> SessionCursor {
    db.migrate().await.unwrap();
    let start = SessionCursor {
        generation: 0,
        revision: 0,
    };
    let Applied(created) = db
        .commit_session("s", "a", "c", start, &Create)
        .await
        .unwrap()
    else {
        panic!()
    };
    let begin = Begin {
        turn: "turn".into(),
        input: AgentValue::Null,
        messages: vec![ChatMessage::text(MessageRole::User, "request")],
    };
    let Applied(opened) = db
        .commit_session("s", "a", "start", created, &begin)
        .await
        .unwrap()
    else {
        panic!()
    };
    opened
}

fn runner(ledger: Arc<dyn IdempotencyStore>, max_calls: u64) -> (ToolRunner, Arc<AtomicUsize>) {
    let registry = ToolRegistry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    registry
        .register(
            write_call().tool,
            Arc::new(EchoTool {
                calls: calls.clone(),
            }),
        )
        .unwrap();
    let mut policy = ToolPolicy::default();
    policy.budget.max_calls = max_calls;
    let runner = ToolRunner::new(registry)
        .with_ledger(ledger)
        .with_policy(policy)
        .with_approval(|_, _| true);
    (runner, calls)
}

#[tokio::test]
#[ignore = "requires PARROT_ORCHESTRATION_DATABASE_URL"]
async fn process_takeover_replays_receipt_but_cannot_reset_budget() {
    const CHILD: &str = "PARROT_TEST_TOOL_TURN_CHILD";
    if let Ok(app) = std::env::var(CHILD) {
        let db = store(&app).await;
        let frozen = SessionCursor {
            revision: 3,
            generation: 1,
        };
        let Applied(taken) = db
            .commit_session(
                "s",
                "b",
                "take",
                frozen,
                &Accept {
                    offer: "send".into(),
                },
            )
            .await
            .unwrap()
        else {
            panic!()
        };
        let ledger = db.turn_ledger("s", "turn", "b", taken).unwrap();
        let before = ledger.tool_usage().await.unwrap().unwrap();
        assert_eq!(before.calls, 1);
        let (peer, calls) = runner(ledger.clone(), 100);
        assert_eq!(peer.call(write_call()).await.unwrap(), AgentValue::Null);
        let mut second = write_call();
        second.idempotency_key = Some("next".into());
        assert!(peer.call(second).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(peer.usage(), UsageTotals::default());
        assert_eq!(ledger.tool_usage().await.unwrap(), Some(before));
        return;
    }
    let app = format!("tool-takeover-{}", std::process::id());
    let db = store(&app).await;
    let opened = open(&db).await;
    let ledger = db.turn_ledger("s", "turn", "a", opened).unwrap();
    let (owner, calls) = runner(ledger.clone(), 1);
    owner.call(write_call()).await.unwrap();
    assert_eq!(ledger.tool_usage().await.unwrap(), Some(owner.usage()));
    db.commit_session("s", "a", "send", opened, &Offer { target: "b".into() })
        .await
        .unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "turn_budget::process_takeover_replays_receipt_but_cannot_reset_budget",
        ])
        .env(CHILD, &app)
        .status()
        .unwrap();
    assert!(child.success());
    assert_eq!(db.load_session("s").await.unwrap().unwrap().owner, "b");
    assert!(owner.call(write_call()).await.is_err());
    assert!(ledger.tool_usage().await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires PARROT_ORCHESTRATION_DATABASE_URL"]
async fn concurrent_claims_and_denied_output_are_charged_once() {
    let app = format!("tool-race-{}", std::process::id());
    let db = store(&app).await;
    let opened = open(&db).await;
    let a = db.turn_ledger("s", "turn", "a", opened).unwrap();
    let b = store(&app)
        .await
        .turn_ledger("s", "turn", "a", opened)
        .unwrap();
    let limits = UsageBudget {
        max_calls: 1,
        max_bytes: 8,
        ..Default::default()
    };
    assert_eq!(a.tool_usage().await.unwrap(), Some(UsageTotals::default()));
    assert!(a.claim("tool:unmetered", "i").await.is_err());
    assert!(a.claim_tool("tool:0", "i", limits, 9).await.is_err());
    assert_eq!(a.inspect_claim("tool:0", "i").await.unwrap(), None);
    let (left, right) = tokio::join!(
        a.claim_tool("tool:a", "i", limits, 8),
        b.claim_tool("tool:b", "i", limits, 8),
    );
    let (key, loser) = match (left, right) {
        (Ok(IdempotencyClaim::New), Err(_)) => ("tool:a", "tool:b"),
        (Err(_), Ok(IdempotencyClaim::New)) => ("tool:b", "tool:a"),
        other => panic!("{other:?}"),
    };
    assert_eq!(a.inspect_claim(loser, "i").await.unwrap(), None);
    assert_eq!(
        b.claim_tool(key, "i", limits, 8).await.unwrap(),
        IdempotencyClaim::Existing
    );
    let output = AgentValue::Integer(2);
    for ledger in [a, b] {
        assert!(ledger.complete(key, output.clone()).await.is_err());
        assert!(ledger.result(key).await.is_err());
        assert!(ledger.inspect_claim(key, "i").await.is_err());
        let usage = ledger.tool_usage().await.unwrap().unwrap();
        assert_eq!(usage.calls, 1);
        assert_eq!(
            usage.bytes,
            8 + serde_json::to_vec(&output).unwrap().len() as u64
        );
    }
}
