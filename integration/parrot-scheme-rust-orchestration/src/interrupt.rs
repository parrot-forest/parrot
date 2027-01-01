use super::*;
use parrot_orchestration_core::{NodeRetryPolicy, SideEffectClass};
use parrot_orchestration_durable::FileCheckpointStore;
use parrot_orchestration_runtime::{
    CheckpointStatus, CheckpointStore, MemoryCheckpointStore, RuntimeError,
};
use parrot_orchestration_scheme_adapter::{ResidentSchemeNode, RestartableSchemeNode};
use parrot_scheme::{ActorCommand, ActorHostBackend, SchemeActor, SchemeActorConfig};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

struct PendingCall {
    _host: parrot_scheme::Host,
    runtime: InlineRuntime,
    calls: Arc<AtomicUsize>,
    admitted: Arc<Notify>,
}

fn pending_call(spec: NodeSpec) -> PendingCall {
    let calls = Arc::new(AtomicUsize::new(0));
    let admitted = Arc::new(Notify::new());
    let mut registry = Registry::new();
    registry
        .service("receipt.wait/v1", {
            let calls = calls.clone();
            let admitted = admitted.clone();
            move |_, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                admitted.notify_one();
                std::future::pending()
            }
        })
        .unwrap();
    let host = registry.build();
    let scope = host
        .scope(
            &["receipt.wait/v1"],
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();
    let executor = SchemeNode::new(
        scope,
        "receipt.ss",
        r#"(import (rnrs) (parrot component)) (component-call "receipt.wait/v1" 0)"#,
    );
    PendingCall {
        _host: host,
        runtime: runtime_with_node(spec, Arc::new(executor)),
        calls,
        admitted,
    }
}

async fn interrupted_call(spec: NodeSpec, cancel_after_admission: bool) {
    let fixture = pending_call(spec);
    let store = Arc::new(MemoryCheckpointStore::default());
    let cancel = CancellationHandle::new();
    let run = fixture.runtime.run_with_checkpoint_store(
        "interrupted",
        OrchestrationValue::text("request"),
        &cancel,
        false,
        store.clone(),
    );
    let result = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => result,
            _ = fixture.admitted.notified() => {
                if cancel_after_admission {
                    cancel.cancel();
                }
                run.await
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1, "{result:?}");
    let checkpoint = store.load("interrupted").await.unwrap().unwrap();
    assert!(
        matches!(result, Err(RuntimeError::Unknown { .. })),
        "interruption lost the operation: {result:?}"
    );
    let active = &checkpoint.active_nodes[0];
    let step = &active.context.step_id;
    let id = format!("interrupted:{step}");
    assert_eq!(active.context.attempt, 1);
    assert_eq!(
        checkpoint.admission.as_ref().unwrap().operations[step].operation_id,
        id
    );
    assert!(matches!(
        &checkpoint.status,
        CheckpointStatus::Unknown { operation_id, .. } if operation_id == &id
    ));
    let fresh = CancellationHandle::new();
    let resolved = fixture
        .runtime
        .resume_from_checkpoint_with_resolution(
            checkpoint,
            id,
            OrchestrationValue::text("confirmed"),
            &fresh,
            false,
            store,
        )
        .await
        .unwrap();
    assert_eq!(resolved.output, OrchestrationValue::text("confirmed"));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn outer_timeout_does_not_reissue_scheme_call() {
    let mut spec = node("scheme");
    spec.timeout_ms = Some(200);
    spec.max_attempts = 3;
    interrupted_call(spec, false).await;
}

#[tokio::test]
async fn cancellation_after_scheme_admission_preserves_operation() {
    interrupted_call(node("scheme"), true).await;
}

#[tokio::test]
async fn detached_task_cancellation_preserves_operation() {
    let mut spec = node("scheme");
    spec.execution = ExecutionProfile::TokioTask {
        pool: "scheme-pool".into(),
    };
    interrupted_call(spec, true).await;
}

#[tokio::test]
async fn explicit_external_write_is_admitted_and_reconciled() {
    let spec = node("scheme")
        .with_retry_policy(NodeRetryPolicy {
            effect: Some(SideEffectClass::ExternalWrite),
            ..Default::default()
        })
        .unwrap();
    interrupted_call(spec, true).await;
}

#[tokio::test]
async fn dropped_scheme_dispatch_recovers_original_operation() {
    let fixture = pending_call(node("scheme"));
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(FileCheckpointStore::new(root.path()));
    let cancel = CancellationHandle::new();
    {
        let run = fixture.runtime.run_with_checkpoint_store(
            "abandoned",
            OrchestrationValue::text("request"),
            &cancel,
            false,
            store.clone(),
        );
        tokio::select! {
            result = run => panic!("unexpected completion {result:?}"),
            _ = fixture.admitted.notified() => {},
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("no admission"),
        }
    }
    drop(store);
    let store = Arc::new(FileCheckpointStore::new(root.path()));
    let restarted = pending_call(node("scheme"));
    let cp = store.load("abandoned").await.unwrap().unwrap();
    let id = format!("abandoned:{}", cp.active_nodes[0].context.step_id);
    let result = restarted
        .runtime
        .resume_from_checkpoint(cp, &cancel, false, store)
        .await;
    assert!(
        matches!(&result, Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == &id),
        "wrong recovery identity: {result:?}"
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    assert_eq!(restarted.calls.load(Ordering::SeqCst), 0);
}

const HOLD: &str = r#"(import (rnrs) (parrot actor))
    (define (handle-message msg) (actor-ask "/pending" msg 10000))"#;

// Keep the invocation pending independently of VM instruction speed.
#[derive(Default)]
struct PendingActor(AtomicUsize);

impl ActorHostBackend for PendingActor {
    fn handle_command(
        &self,
        _: &str,
        command: ActorCommand,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = parrot_scheme::Result<Datum>> + Send + '_>,
    > {
        assert!(matches!(command, ActorCommand::Ask { target, .. } if target == "/pending"));
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::pending())
    }
}

async fn timed_out_actor(executor: Arc<dyn NodeExecutor>, host: &PendingActor) -> String {
    let before = host.0.load(Ordering::SeqCst);
    let mut spec = node("scheme");
    spec.timeout_ms = Some(150);
    spec.max_attempts = 3;
    let runtime = runtime_with_node(spec, executor);
    let store = Arc::new(MemoryCheckpointStore::default());
    let result = runtime
        .run_with_checkpoint_store(
            "resident",
            OrchestrationValue::text("hold"),
            &CancellationHandle::new(),
            false,
            store.clone(),
        )
        .await;
    let cp = store.load("resident").await.unwrap().unwrap();
    assert_eq!(host.0.load(Ordering::SeqCst), before + 1, "{result:?}");
    let [active] = cp.active_nodes.as_slice() else {
        panic!(
            "expected one interrupted operation, got {:?} with {result:?}",
            cp.status
        );
    };
    assert_eq!(active.context.attempt, 1);
    let id = format!("resident:{}", active.context.step_id);
    assert!(
        matches!(&cp.status, CheckpointStatus::Unknown { operation_id, .. } if operation_id == &id)
    );
    assert!(matches!(
        result,
        Err(RuntimeError::Unknown { operation_id, .. }) if operation_id == id
    ));
    assert_eq!(
        cp.admission.unwrap().operations[&active.context.step_id].operation_id,
        id
    );
    id
}

#[tokio::test]
async fn resident_timeout_retires_actor_without_a_second_attempt() {
    let host = Arc::new(PendingActor::default());
    let actor = SchemeActor::start(
        SchemeActorConfig {
            slice: 64,
            ..Default::default()
        },
        host.clone(),
        "hold.ss",
        HOLD,
    )
    .await
    .unwrap();
    let node = Arc::new(ResidentSchemeNode::new(actor));
    timed_out_actor(node.clone(), &host).await;
    assert!(node.actor().lock().await.is_stopped());
}

#[tokio::test]
async fn restartable_timeout_retains_identity_across_restart() {
    let host = Arc::new(PendingActor::default());
    let actor = Arc::new(
        RestartableSchemeNode::start(
            SchemeActorConfig {
                slice: 64,
                ..Default::default()
            },
            host.clone(),
            "hold.ss",
            HOLD,
        )
        .await
        .unwrap(),
    );
    let first = timed_out_actor(actor.clone(), &host).await;
    assert!(!actor.is_running().await);
    actor.restart().await.unwrap();
    assert!(actor.is_running().await);
    assert_eq!(timed_out_actor(actor.clone(), &host).await, first);
    assert!(!actor.is_running().await);
}
