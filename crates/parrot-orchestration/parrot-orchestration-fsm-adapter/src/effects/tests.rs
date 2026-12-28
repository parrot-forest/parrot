use super::*;
use crate::{tokio, FsmResponse};
use parrot_fsm_core::{ContextMap, InputMap, StateMachine};
use parrot_orchestration_runtime::{
    AtomicDurableStore, MemoryAtomicDurableStore, MemoryIdempotencyStore, OutboxDrainer,
    OutboxStore, RunCheckpoint,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio_orchestration::test]
async fn committed_receipt_survives_process_exit_before_outbox_ack() {
    use parrot_orchestration_durable::FileDurableServiceStore;
    use parrot_orchestration_runtime::{CheckpointStore, DurableNamespace, EventStore};
    const ROOT: &str = "PARROT_FSM_EFFECT_EXIT_ROOT";
    let open = |root: &std::path::Path| {
        Arc::new(FileDurableServiceStore::new_scoped(
            root,
            &DurableNamespace::new("test", "inline", "tenant", "run"),
        ))
    };
    if let Some(root) = std::env::var_os(ROOT) {
        let store = open(std::path::Path::new(&root));
        let (context, snapshot, result) = candidate();
        store
            .commit(stage_fsm_transition(base(), &context, &snapshot, &result).unwrap())
            .await
            .unwrap();
        let target = Arc::new(Target::default());
        let publisher = FsmEffectPublisher::new("tenant", "invoice", target.clone(), store.clone());
        publisher
            .publish(&store.pending("tenant", 1).await.unwrap()[0])
            .await
            .unwrap();
        assert_eq!(target.calls.load(Ordering::SeqCst), 1);
        std::process::exit(0);
    }
    let root = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "effects::tests::committed_receipt_survives_process_exit_before_outbox_ack",
        ])
        .env(ROOT, root.path())
        .status()
        .unwrap();
    assert!(status.success());
    let store = open(root.path());
    let events = store.read("run").await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(store.load("run").await.unwrap().unwrap().events, events);
    let receipt = recover_fsm_transition::<String, ContextMap>(&events[0]).unwrap();
    assert_eq!(
        receipt.operation_ids[0],
        store.pending("tenant", 1).await.unwrap()[0].operation_id
    );
    let target = Arc::new(Target::default());
    let publisher = Arc::new(FsmEffectPublisher::new(
        "tenant",
        "invoice",
        target.clone(),
        store.clone(),
    ));
    assert_eq!(
        OutboxDrainer::new(store.clone(), publisher)
            .drain_once("tenant", 1)
            .await
            .unwrap(),
        1
    );
    assert!(open(root.path())
        .pending("tenant", 1)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(target.calls.load(Ordering::SeqCst), 0);
    assert_eq!(target.queries.load(Ordering::SeqCst), 0);
}

fn candidate() -> (
    NodeContext,
    InstanceSnapshot<String, ContextMap>,
    TransitionResult<String>,
) {
    let mut context = crate::tests::context();
    context.capabilities = context.capabilities.grant("fsm.effect.invoice");
    let engine = StateMachine::builder::<String>("billing")
        .initial_state("new".into())
        .state("new".into())
        .done()
        .state("paid".into())
        .final_state()
        .done()
        .transition("new".into(), "paid".into())
        .id("pay")
        .on("pay")
        .action("invoice")
        .done()
        .action_handler("invoice", |_| {
            FsmEffectIntent {
                action: "invoice".into(),
                payload: OrchestrationValue::Bytes(vec![0, 255]),
            }
            .action_output()
            .map_err(|e| e.to_string())
        })
        .build_engine()
        .unwrap();
    engine.create("ord-1", ContextMap::new()).unwrap();
    let result = engine
        .fire_with_id("ord-1", "pay-1", "pay", InputMap::new())
        .unwrap();
    let snapshot = engine.get_instance("ord-1").unwrap().unwrap();
    (context, snapshot, result)
}

fn base() -> DurableCommitRequest {
    DurableCommitRequest {
        checkpoint: RunCheckpoint {
            admission: None,
            run_id: "run".into(),
            flow_id: "flow".into(),
            flow_version: 1,
            state: parrot_orchestration_core::RunState::new(OrchestrationValue::Null),
            checkpoint_version: 0,
            fencing_token: 7,
            output: None,
            steps: 1,
            completed: false,
            input: None,
            pending: Default::default(),
            completed_nodes: Default::default(),
            terminal: vec![],
            events: vec![],
            active_nodes: vec![],
            status: Default::default(),
        },
        expected_checkpoint_version: 0,
        expected_event_sequence: 0,
        events: vec![],
        effects: vec![],
        fencing_token: 7,
    }
}

#[test]
fn reject_wrong_generation_duplicate_expired_and_unbudgeted_effects() {
    let (ctx, snap, result) = candidate();
    let prepare = |ctx: &NodeContext| stage_fsm_transition(base(), ctx, &snap, &result);
    let mut limited = ctx.clone();
    limited.budget.max_external_calls = 0;
    assert!(prepare(&limited).is_err());
    limited = ctx.clone();
    limited.capabilities.names.clear();
    assert!(prepare(&limited).is_err());
    limited = ctx.clone();
    limited.deadline_unix_ms = Some(1);
    assert!(prepare(&limited).is_err());
    let mut wrong = snap.clone();
    wrong.version += 1;
    assert!(stage_fsm_transition(base(), &ctx, &wrong, &result).is_err());
    let mut duplicate = result.clone();
    duplicate.duplicate = true;
    assert!(stage_fsm_transition(base(), &ctx, &snap, &duplicate).is_err());
    assert!(stage_fsm_transition(prepare(&ctx).unwrap(), &ctx, &snap, &result).is_err());
}

#[tokio_orchestration::test]
async fn only_the_winning_checkpoint_exposes_effects_and_replay_material() {
    let (mut ctx, snap, result) = candidate();
    let store = MemoryAtomicDurableStore::default();
    let first = stage_fsm_transition(base(), &ctx, &snap, &result).unwrap();
    let expected = first.effects.clone();
    ctx.step_id = "loser".into();
    let other = stage_fsm_transition(base(), &ctx, &snap, &result).unwrap();
    assert_ne!(first.effects, other.effects);
    store.commit(first).await.unwrap();
    assert!(matches!(
        store.commit(other).await,
        Err(DurableError::Conflict)
    ));
    assert_eq!(store.pending("tenant", 10).await.unwrap(), expected);
    let checkpoint = store.checkpoint("run").await.unwrap();
    let restored = recover_fsm_transition::<String, ContextMap>(&checkpoint.events[0]).unwrap();
    assert_eq!(restored.result, result);
    assert_eq!(restored.snapshot.current_state, "paid");
    assert_eq!(
        restored.operation_ids,
        vec![expected[0].operation_id.clone()]
    );
    assert_eq!(restored.budget.consumed_external_calls, 1);
}

#[derive(Default)]
struct Target {
    calls: AtomicUsize,
    queries: AtomicUsize,
    lose_reply: bool,
}

fn response(key: &str, unknown: bool) -> FsmResponse {
    FsmResponse {
        operation_id: Some(key.into()),
        output: serde_json::json!({"accepted": true}),
        unknown,
        seed: None,
        samples: None,
        replay_digest: None,
    }
}

#[async_trait]
impl FsmBackend for Target {
    async fn execute(&self, request: FsmRequest) -> Result<FsmResponse, FsmAdapterError> {
        assert_eq!(
            crate::from_tagged_json(&request.input).unwrap(),
            OrchestrationValue::Bytes(vec![0, 255])
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(response(&request.idempotency_key, self.lose_reply))
    }
    async fn reconcile(
        &self,
        request: &FsmRequest,
    ) -> Result<Option<FsmResponse>, FsmAdapterError> {
        self.queries.fetch_add(1, Ordering::SeqCst);
        Ok(Some(response(&request.idempotency_key, false)))
    }
}

#[tokio_orchestration::test]
async fn wrong_receipt_is_not_cached_as_a_terminal_success() {
    let (context, snapshot, result) = candidate();
    let record = stage_fsm_transition(base(), &context, &snapshot, &result)
        .unwrap()
        .effects
        .remove(0);
    let target = Arc::new(crate::FnFsmBackend::new(|_: FsmRequest| async {
        Ok(response("other", false))
    }));
    let publisher = FsmEffectPublisher::new(
        "tenant",
        "invoice",
        target,
        Arc::new(MemoryIdempotencyStore::default()),
    );
    assert!(matches!(
        publisher.publish(&record).await,
        Err(DurableError::Unknown { .. })
    ));
    let OrchestrationValue::Bytes(bytes) = &record.payload else {
        unreachable!()
    };
    let envelope: Envelope = serde_json::from_slice(bytes).unwrap();
    let key = publisher.backend.key(&envelope.request);
    assert!(publisher
        .backend
        .idempotency
        .get(&key)
        .await
        .unwrap()
        .is_none());
}

#[tokio_orchestration::test]
async fn unknown_reconciles_after_lease_expiry_without_a_second_execution() {
    let (ctx, snap, result) = candidate();
    let store = Arc::new(MemoryAtomicDurableStore::default());
    let target = Arc::new(Target {
        lose_reply: true,
        ..Default::default()
    });
    let ledger = Arc::new(MemoryIdempotencyStore::default().with_lease_ttl_ms(20));
    let drainer = || {
        OutboxDrainer::new(
            store.clone(),
            Arc::new(FsmEffectPublisher::new(
                "tenant",
                "invoice",
                target.clone(),
                ledger.clone(),
            )),
        )
    };
    store
        .commit(stage_fsm_transition(base(), &ctx, &snap, &result).unwrap())
        .await
        .unwrap();
    assert!(matches!(
        drainer().drain_once("tenant", 1).await,
        Err(DurableError::Unknown { .. })
    ));
    assert_eq!(store.pending("tenant", 1).await.unwrap()[0].attempts, 1);
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    assert_eq!(drainer().drain_once("tenant", 1).await.unwrap(), 1);
    assert_eq!(drainer().drain_once("tenant", 1).await.unwrap(), 0);
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);
    assert_eq!(target.queries.load(Ordering::SeqCst), 1);
}

#[tokio_orchestration::test]
async fn unacknowledged_delivery_replays_the_receipt_after_publisher_restart() {
    let (ctx, snap, result) = candidate();
    let target = Arc::new(Target::default());
    let ledger = Arc::new(MemoryIdempotencyStore::default());
    let publisher = || FsmEffectPublisher::new("tenant", "invoice", target.clone(), ledger.clone());
    let mut effect = stage_fsm_transition(base(), &ctx, &snap, &result)
        .unwrap()
        .effects
        .remove(0);
    publisher().publish(&effect).await.unwrap();
    publisher().publish(&effect).await.unwrap();
    effect.tenant_id = "other".into();
    assert!(matches!(
        publisher().publish(&effect).await,
        Err(DurableError::Fenced)
    ));
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);
    assert_eq!(target.queries.load(Ordering::SeqCst), 0);
}
