use super::*;
use parrot_orchestration_core::{
    BudgetSnapshot, FlowDefinition, NodeSpec, SchemaDescriptor, SchemaKind, SchemaSource,
    TransitionCondition, TransitionSpec,
};
use parrot_orchestration_durable::postgres::PostgresExternalEventInbox as Inbox;
use parrot_orchestration_runtime::{
    CancellationHandle, InlineRuntime, NodeRegistry, RunContextOverrides, RuntimeError,
};
use parrot_workflow_core::{ExternalEvent, ExternalEventInbox, WAIT_EVENT};
use parrot_workflow_runtime::WaitEventNode;

fn payment() -> ExternalEvent {
    ExternalEvent {
        tenant_id: "tenant-a".into(),
        event_id: "charge".into(),
        event_type: "paid".into(),
        correlation_key: "order".into(),
        occurred_unix_ms: 1,
        source: "billing".into(),
        payload: OrchestrationValue::text("paid"),
    }
}

async fn run(
    base: &PostgresAtomicDurableStore,
    inbox: Inbox,
) -> Result<parrot_orchestration_runtime::RunResult, RuntimeError> {
    let schema = SchemaDescriptor {
        id: "text".into(),
        version: 1,
        kind: SchemaKind::Text,
        source: SchemaSource::Native,
    };
    let node = NodeSpec {
        id: "payment".into(),
        kind: WAIT_EVENT.into(),
        version: "1".into(),
        input_schema: schema.clone(),
        output_schema: schema.clone(),
        config: OrchestrationValue::Null,
        execution: Default::default(),
        timeout_ms: None,
        max_attempts: 1,
        required_capabilities: Default::default(),
        metadata: Default::default(),
    };
    let flow = FlowDefinition {
        id: "orders".into(),
        version: 1,
        input_schema: schema.clone(),
        state_schema: schema.clone(),
        output_schema: schema,
        nodes: vec![
            node.clone(),
            NodeSpec {
                id: "receipt".into(),
                kind: "echo".into(),
                ..node
            },
        ],
        transitions: vec![TransitionSpec {
            from: "payment".into(),
            to: "receipt".into(),
            condition: TransitionCondition::EventAccepted {
                event_type: "paid".into(),
            },
        }],
        policies: Default::default(),
    };
    let registry = NodeRegistry::default().with_executor(
        WAIT_EVENT,
        Arc::new(WaitEventNode {
            event_type: "paid".into(),
            correlation_key: "order".into(),
            inbox: Some(Arc::new(inbox)),
        }),
    );
    let registry =
        registry.with_executor("echo", Arc::new(parrot_orchestration_runtime::ReplaceNode));
    InlineRuntime::new(&base.namespace().application_id, "runtime", flow, registry)
        .unwrap()
        .run_with_cancel_and_budget_context_and_checkpoint(
            "run-1",
            OrchestrationValue::text("open"),
            &CancellationHandle::new(),
            false,
            BudgetSnapshot::new(10, 60_000),
            RunContextOverrides {
                tenant_id: "tenant-a".into(),
                ..Default::default()
            },
            Arc::new(base.clone()),
        )
        .await
}

async fn consumed(base: &PostgresAtomicDurableStore) -> bool {
    let (used,cleared):(bool,bool)=sqlx::query_as("select consumed,body is null from orchestration_inbox where application_id=$1 and event_id='charge'")
        .bind(&base.namespace().application_id).fetch_one(base.pool()).await.unwrap();
    assert_eq!(used, cleared);
    used
}

#[tokio::test]
async fn transactional_payment_graph_survives_reopen() {
    let Some(base) = store().await else { return };
    let inbox = Inbox::new(base.clone(), 5000).unwrap();
    inbox.publish(payment()).await.unwrap();
    let result = run(&base, inbox).await.unwrap();
    assert_eq!(result.output, payment().payload);
    assert_eq!(result.steps, 2);
    assert!(result
        .events
        .iter()
        .any(|e| e.kind == EventKind::NodeCompleted && e.node_id.as_deref() == Some("receipt")));
    assert_eq!(
        result
            .events
            .iter()
            .filter(|e| e.kind == EventKind::ExternalEventAccepted)
            .count(),
        1
    );
    assert!(consumed(&base).await);
    let other = PgPoolOptions::new()
        .connect(&database_url().unwrap())
        .await
        .unwrap();
    let reopened = PostgresAtomicDurableStore::new(other, base.namespace().clone());
    let inbox = Inbox::new(reopened.clone(), 5000).unwrap();
    inbox.publish(payment()).await.unwrap();
    assert!(inbox
        .claim("tenant-a", "paid", "order")
        .await
        .unwrap()
        .is_none());
    assert!(reopened.load("run-1").await.unwrap().unwrap().completed);
}

#[tokio::test]
async fn transactional_payment_claim_fences_expired_owner_and_other_tenant() {
    let Some(base) = store().await else { return };
    let inbox = Inbox::new(base.clone(), 5000).unwrap();
    let mut forged = payment();
    forged.tenant_id = "tenant-b".into();
    assert!(inbox.publish(forged).await.is_err());
    assert!(inbox.claim("tenant-b", "paid", "order").await.is_err());
    inbox.publish(payment()).await.unwrap();
    let claim = || inbox.claim("tenant-a", "paid", "order");
    let (a, b) = tokio::join!(claim(), claim());
    let winners = a.unwrap().into_iter().chain(b.unwrap()).collect::<Vec<_>>();
    assert_eq!(winners.len(), 1);
    let old = &winners[0];
    sqlx::query("update orchestration_inbox set expires=0 where application_id=$1 and receipt=$2")
        .bind(&base.namespace().application_id)
        .bind(&old.claim_id)
        .execute(base.pool())
        .await
        .unwrap();
    let next = claim().await.unwrap().unwrap();
    assert_ne!(old.claim_id, next.claim_id);
    assert!(inbox.ack(old).await.is_err());
    assert!(inbox.nack(old).await.is_err());
    inbox.nack(&next).await.unwrap();
    let current = claim().await.unwrap().unwrap();
    inbox.ack(&current).await.unwrap();
    inbox.ack(&current).await.unwrap();
    let mut changed = payment();
    changed.source = "changed".into();
    assert!(inbox.publish(changed).await.is_err());
    assert!(consumed(&base).await);
}

#[tokio::test]
async fn transactional_payment_rollback_and_lost_ack() {
    verify_transaction(false).await
}

#[tokio::test]
async fn transactional_payment_rejects_old_writer_after_reassignment() {
    verify_transaction(true).await
}

#[tokio::test]
async fn feed_rejection_rolls_back_claim_and_redacts_content() {
    let Some(base) = store().await else { return };
    let inbox = Inbox::new(base.clone(), 5000).unwrap();
    assert!(matches!(
        run(&base, inbox.clone()).await,
        Err(RuntimeError::Waiting { .. })
    ));
    let old = base.load("run-1").await.unwrap().unwrap();
    let ctx = &old.active_nodes[0].context;
    inbox.publish(payment()).await.unwrap();
    sqlx::query("update orchestration_inbox set digest='bad'::bytea where application_id=$1")
        .bind(&base.namespace().application_id)
        .execute(base.pool())
        .await
        .unwrap();
    assert!(inbox.claim_for_step(ctx, "paid", "order").await.is_err());
    let free:bool=sqlx::query_scalar("select receipt is null and consumer is null and not consumed from orchestration_inbox where application_id=$1")
        .bind(&base.namespace().application_id).fetch_one(base.pool()).await.unwrap();
    assert!(free);
    let events = base.read_feed("run-1", 0, 100).await.unwrap();
    let e = events.last().unwrap();
    assert_eq!(
        e.event_type,
        parrot_orchestration_core::EventType::ExternalEventRejected
    );
    assert_eq!(e.checkpoint_version, Some(old.checkpoint_version));
    assert!(!serde_json::to_string(&e).unwrap().contains("charge"));
}

async fn verify_transaction(reassign: bool) {
    let Some(base) = store().await else { return };
    let inbox = Inbox::new(base.clone(), 5000).unwrap();
    assert!(matches!(
        run(&base, inbox.clone()).await,
        Err(RuntimeError::Waiting { .. })
    ));
    let old = base.load("run-1").await.unwrap().unwrap();
    assert!(!old.events.is_empty());
    assert_eq!(base.read_events("run-1").await.unwrap(), old.events);
    let context = &old.active_nodes[0].context;
    inbox.publish(payment()).await.unwrap();
    let claim = inbox
        .claim_for_step(context, "paid", "order")
        .await
        .unwrap()
        .unwrap();
    assert!(inbox.ack(&claim).await.is_err());
    let mut cp = old.clone();
    cp.active_nodes.clear();
    cp.status = CheckpointStatus::InProgress;
    cp.completed_nodes.insert("payment".into());
    cp.state.value = payment().payload;
    let events = vec![
        OrchestrationEvent {
            event_id: claim.claim_id.clone(),
            node_id: Some("payment".into()),
            step_id: Some(context.step_id.clone()),
            run_id: "run-1".into(),
            kind: EventKind::ExternalEventAccepted,
            payload: None,
        },
        OrchestrationEvent {
            event_id: "payment-done".into(),
            node_id: Some("payment".into()),
            step_id: Some(context.step_id.clone()),
            run_id: "run-1".into(),
            kind: EventKind::NodeCompleted,
            payload: Some(payment().payload),
        },
    ];
    cp.events.extend(events.clone());
    let mut req = DurableCommitRequest {
        checkpoint: cp,
        expected_checkpoint_version: old.checkpoint_version,
        expected_event_sequence: old.events.len() as u64 + 1,
        events: events.clone(),
        effects: vec![],
        fencing_token: old.fencing_token,
    };
    assert!(matches!(
        base.commit(req.clone()).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(base.load("run-1").await.unwrap().unwrap(), old);
    assert!(!consumed(&base).await);
    assert_eq!(base.read_events("run-1").await.unwrap(), old.events);
    req.expected_event_sequence = old.events.len() as u64;
    if reassign {
        sqlx::query(
            "update orchestration_inbox set expires=0 where application_id=$1 and receipt=$2",
        )
        .bind(&base.namespace().application_id)
        .bind(&claim.claim_id)
        .execute(base.pool())
        .await
        .unwrap();
        assert!(matches!(
            base.commit(req.clone()).await,
            Err(DurableError::Conflict)
        ));
        let fresh = inbox
            .claim_for_step(context, "paid", "order")
            .await
            .unwrap()
            .unwrap();
        assert_ne!(fresh.claim_id, claim.claim_id);
        assert!(matches!(
            base.commit(req).await,
            Err(DurableError::Conflict)
        ));
        assert_eq!(base.load("run-1").await.unwrap().unwrap(), old);
        assert!(!consumed(&base).await);
        assert_eq!(base.read_events("run-1").await.unwrap(), old.events);
        inbox.nack(&fresh).await.unwrap();
        return;
    }
    base.commit(req).await.unwrap();
    assert!(consumed(&base).await);
    let mut expected = old.events;
    expected.extend(events);
    assert_eq!(base.read_events("run-1").await.unwrap(), expected);
    let fresh = Inbox::new(base.clone(), 5000).unwrap();
    fresh.publish(payment()).await.unwrap();
    assert!(fresh
        .claim("tenant-a", "paid", "order")
        .await
        .unwrap()
        .is_none());
    fresh.ack(&claim).await.unwrap();
    assert!(fresh.nack(&claim).await.is_err());
}
