use super::*;
use parrot_orchestration_core::{
    NodeFailure, NodeRetryPolicy as Policy, SideEffectClass as Effect,
};

#[derive(Default)]
struct Busy {
    attempts: Mutex<Vec<u32>>,
    keyed: bool,
    failures: u32,
}
#[async_trait]
impl NodeExecutor for Busy {
    fn interrupted_operation_id(&self, _: &NodeSpec, ctx: &NodeContext) -> Option<String> {
        self.keyed.then(|| ctx.step_id.clone())
    }
    fn reservation(&self, _: &NodeSpec, _: &NodeContext) -> ResourceCost {
        ResourceCost {
            external_calls: 1,
            ..Default::default()
        }
    }
    async fn execute(&self, _: &NodeSpec, ctx: NodeContext) -> Result<NodeOutcome, NodeError> {
        self.attempts.lock().await.push(ctx.attempt);
        Ok(if ctx.attempt <= self.failures {
            NodeOutcome::Failed(NodeFailure {
                code: "busy".into(),
                message: "service busy".into(),
                retryable: true,
            })
        } else {
            NodeOutcome::Completed {
                output: ctx.input,
                state_patch: None,
            }
        })
    }
}
fn setup(p: Policy, keyed: bool, failures: u32) -> (InlineRuntime, Arc<Busy>) {
    let handler = Arc::new(Busy {
        keyed,
        failures,
        ..Default::default()
    });
    let mut n = node("lookup").with_retry_policy(p).unwrap();
    n.max_attempts = 4;
    let rt = InlineRuntime::new(
        "app",
        "local",
        flow(vec![n], vec![]),
        NodeRegistry::default().with_executor("replace", handler.clone()),
    )
    .unwrap();
    (rt, handler)
}

#[test]
fn policy_roundtrip_bounds_and_deterministic_jitter() {
    let mut p = Policy {
        initial_backoff_ms: 100,
        max_backoff_ms: 950,
        multiplier_milli: 2000,
        retry_budget: Some(3),
        retryable_codes: Some(BTreeSet::from(["busy".into()])),
        seed: u64::MAX,
        ..Default::default()
    };
    assert_eq!(p.delay_ms("a", "b", 1), 100);
    assert_eq!(p.delay_ms("a", "b", 3), 400);
    assert_eq!(p.delay_ms("a", "b", u32::MAX), 950);
    p.jitter_milli = 500;
    let n = node("read").with_retry_policy(p.clone()).unwrap();
    let copy: NodeSpec = serde_json::from_slice(&serde_json::to_vec(&n).unwrap()).unwrap();
    assert_eq!(copy.retry_policy().unwrap(), p);
    let jitter = p.delay_ms("a", "b", 2);
    assert_eq!(copy.retry_policy().unwrap().delay_ms("a", "b", 2), jitter);
    assert!((200..300).contains(&jitter));
    assert_eq!(p.delay_ms("a", "b", 4).min(950), p.delay_ms("a", "b", 4));
    let mut bad = copy;
    bad.metadata
        .insert("parrot.retry.v1".into(), OrchestrationValue::Bool(true));
    assert!(flow(vec![bad], vec![]).validate().is_err());
    p.multiplier_milli = 0;
    assert!(node("bad").with_retry_policy(p).is_err());
}

#[tokio::test]
async fn effects_codes_and_limits_are_checked_before_dispatch() {
    for (effect, keyed, code, budget, count) in [
        (Effect::ExternalWrite, true, "busy", 3, 1),
        (Effect::Unknown, true, "busy", 3, 1),
        (Effect::ExternalWrite, false, "busy", 3, 0),
        (Effect::Idempotent, false, "busy", 3, 0),
        (Effect::Idempotent, true, "busy", 1, 2),
        (Effect::Pure, false, "denied", 3, 1),
        (Effect::ExternalRead, false, "busy", 0, 1),
        (Effect::ExternalRead, false, "busy", 8, 4),
    ] {
        let (rt, handler) = setup(
            Policy {
                effect: Some(effect),
                retry_budget: Some(budget),
                retryable_codes: Some(BTreeSet::from([code.into()])),
                ..Default::default()
            },
            keyed,
            6,
        );
        assert!(rt.run("limited", OrchestrationValue::Null).await.is_err());
        assert_eq!(handler.attempts.lock().await.len(), count, "{effect:?}");
    }
}

async fn scheduled(store: &MemoryCheckpointStore) -> RunCheckpoint {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(cp) = store.load("backoff").await.unwrap() {
                if cp
                    .active_nodes
                    .iter()
                    .any(|n| matches!(n.outcome, ActiveNodeOutcome::RetryScheduled { .. }))
                {
                    return cp;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn cancellation_while_waiting_keeps_one_charge() {
    let (rt, handler) = setup(Policy::fixed(5000), false, 1);
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let stop = async {
        let cp = scheduled(&store).await;
        assert_eq!(cp.admission.unwrap().budget.consumed_external_calls, 1);
        cancel.cancel();
    };
    let run = rt.run_with_checkpoint_store(
        "backoff",
        OrchestrationValue::Null,
        &cancel,
        false,
        store.clone(),
    );
    let (result, _) = tokio::join!(run, stop);
    assert!(matches!(result, Err(RuntimeError::Cancelled(_))));
    let cp = store.load("backoff").await.unwrap().unwrap();
    assert_eq!(cp.status, CheckpointStatus::Cancelled);
    assert_eq!(cp.admission.unwrap().budget.consumed_external_calls, 1);
    assert_eq!(*handler.attempts.lock().await, [1]);
}

#[tokio::test]
async fn recovered_schedule_is_fenced_and_charged_once() {
    let (rt, handler) = setup(Policy::fixed(150), false, 1);
    let events = Arc::new(MemoryEventStore::default());
    let rt = rt.with_event_store(events.clone());
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let cp = tokio::select! {
        cp=scheduled(&store)=>cp,
        r=rt.run_with_checkpoint_store("backoff",OrchestrationValue::Null,&cancel,false,store.clone())=>panic!("{r:?}"),
    };
    let mut bad = cp.clone();
    let ActiveNodeOutcome::RetryScheduled { due_unix_ms, .. } = &mut bad.active_nodes[0].outcome
    else {
        panic!()
    };
    let due = *due_unix_ms;
    *due_unix_ms -= 1;
    assert!(matches!(
        rt.resume_from_checkpoint(bad, &cancel, false, store.clone())
            .await,
        Err(RuntimeError::InvalidInput(_))
    ));
    let (a, b) = tokio::join!(
        rt.resume_from_checkpoint(cp.clone(), &cancel, false, store.clone()),
        rt.resume_from_checkpoint(cp, &cancel, false, store.clone())
    );
    assert_ne!(a.is_ok(), b.is_ok(), "{a:?} {b:?}");
    assert!(now_unix_ms() >= due);
    assert_eq!(*handler.attempts.lock().await, [1, 2]);
    let cp = store.load("backoff").await.unwrap().unwrap();
    assert_eq!(cp.admission.unwrap().budget.consumed_external_calls, 2);
    let records = events.read("backoff").await.unwrap();
    assert_eq!(records, cp.events);
    assert_eq!(
        records
            .iter()
            .filter(|e| e.kind == EventKind::NodeStarted)
            .count(),
        2
    );
    assert_eq!(
        records
            .iter()
            .filter(|e| e.kind == EventKind::NodeRetryScheduled)
            .count(),
        1
    );
}

#[tokio::test]
async fn deadline_rejects_backoff_without_charging_a_second_call() {
    let (rt, h) = setup(Policy::fixed(100_000), false, 1);
    let cp = Arc::new(MemoryCheckpointStore::default());
    let result = rt
        .run_with_checkpoint_store(
            "limit",
            OrchestrationValue::Null,
            &CancellationHandle::new(),
            false,
            cp.clone(),
        )
        .await;
    assert!(matches!(result, Err(RuntimeError::WallTimeExceeded)));
    let saved = cp.load("limit").await.unwrap().unwrap();
    assert!(matches!(saved.status, CheckpointStatus::Failed { .. }));
    assert_eq!(saved.admission.unwrap().budget.consumed_external_calls, 1);
    assert_eq!(*h.attempts.lock().await, [1]);
}

#[tokio::test]
async fn operation_binding_rejects_missing_or_corrupt_intent_before_retry() {
    let (rt, handler) = setup(
        Policy {
            effect: Some(Effect::Idempotent),
            ..Policy::fixed(5000)
        },
        true,
        1,
    );
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let cp = tokio::select! {
        cp=scheduled(&store)=>cp,
        r=rt.run_with_checkpoint_store("backoff",OrchestrationValue::Null,&cancel,false,store.clone())=>panic!("{r:?}"),
    };
    for kind in 0..3 {
        let mut bad = cp.clone();
        let active = &mut bad.active_nodes[0];
        let operations = &mut bad.admission.as_mut().unwrap().operations;
        match kind {
            0 => operations.clear(),
            1 => active.context.input = OrchestrationValue::text("other"),
            _ => {
                operations
                    .get_mut(&active.context.step_id)
                    .unwrap()
                    .operation_id = "replacement".into()
            }
        }
        assert!(matches!(
            rt.resume_from_checkpoint(bad, &cancel, false, store.clone())
                .await,
            Err(RuntimeError::InvalidInput(_))
        ));
        assert_eq!(store.load("backoff").await.unwrap().unwrap(), cp);
        assert_eq!(*handler.attempts.lock().await, [1]);
    }
}
