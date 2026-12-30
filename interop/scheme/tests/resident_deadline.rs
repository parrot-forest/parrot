use parrot_scheme::{
    ActorCommand, ActorHostBackend, ActorReply, Command, Datum, Result, SchemeActor,
    SchemeActorConfig, Status, VmExecutionMode,
};
use parrot_scheme_rust::ErrorKind;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
struct Host {
    calls: Mutex<Vec<Duration>>,
}

impl ActorHostBackend for Host {
    fn handle_command(
        &self,
        _: &str,
        command: ActorCommand,
    ) -> Pin<Box<dyn Future<Output = Result<Datum>> + Send + '_>> {
        Box::pin(async move {
            match command {
                ActorCommand::Ask {
                    target, timeout, ..
                } => {
                    self.calls.lock().unwrap().push(timeout);
                    match target.as_str() {
                        "/slow" => {
                            // Simulate a non-yielding host poll crossing the parent deadline.
                            std::thread::sleep(Duration::from_millis(250));
                        }
                        "/pending" => return std::future::pending().await,
                        _ => {}
                    }
                }
                ActorCommand::ParrotAsk { timeout, .. } => self.calls.lock().unwrap().push(timeout),
                other => panic!("unexpected command {other:?}"),
            }
            Ok(Datum::Boolean(true))
        })
    }
}

fn actor(host: &Arc<Host>, timeout: Duration, mode: VmExecutionMode) -> SchemeActor {
    SchemeActor::new_uninitialized(
        SchemeActorConfig {
            default_timeout: timeout,
            mode,
            slice: 1,
            ..Default::default()
        },
        host.clone(),
    )
    .unwrap()
}

fn script(source: &str) -> Command {
    Command::Execute {
        generation: 1,
        name: "deadline.ss".into(),
        source: format!("(import (rnrs) (parrot actor)) {source}"),
    }
}

fn expired(reply: ActorReply) {
    assert_eq!(reply.status, Status::Failed, "{reply:?}");
    assert_eq!(reply.error.unwrap().kind, ErrorKind::HostTimeout);
    assert!(reply.datum.is_none());
}

#[tokio::test]
async fn resident_deadline_covers_pure_yields_and_retires_the_vm() {
    for mode in [VmExecutionMode::Shared, VmExecutionMode::Isolated] {
        let host = Arc::new(Host::default());
        let mut actor = actor(&host, Duration::from_millis(100), mode);
        let mut call = Box::pin(actor.handle_command(script(
            "(let loop ((n 100)) (if (= n 0) 42 (loop (- n 1))))",
        )));
        std::future::poll_fn(|cx| {
            assert!(call.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        tokio::time::sleep(Duration::from_millis(125)).await;
        expired(call.await);
        assert!(actor.is_stopped());
    }
}

#[tokio::test]
async fn resident_deadline_excludes_late_replies_and_guard_reentry() {
    let host = Arc::new(Host::default());
    let mut actor = actor(&host, Duration::from_millis(150), VmExecutionMode::Shared);
    expired(
        actor
            .handle_command(script(
                r#"(guard (ex (#t 99)) (actor-ask "/slow" 1) (actor-ask "/later" 2))"#,
            ))
            .await,
    );
    assert_eq!(host.calls.lock().unwrap().len(), 1);
    assert!(actor.is_stopped());
}

#[tokio::test]
async fn resident_deadline_bounds_both_ask_variants() {
    let host = Arc::new(Host::default());
    let parent = Duration::from_secs(2);
    let mut actor = actor(&host, parent, VmExecutionMode::Shared);
    let reply = actor.handle_command(script(
        r#"(begin (actor-ask "/local" 1 60000) (parrot-ask "parrot://node-b/user/calc" 2 60000))"#,
    )).await;
    assert_eq!(reply.status, Status::Succeeded, "{reply:?}");
    let calls = host.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls.iter().all(|d| !d.is_zero() && *d <= parent),
        "{calls:?}"
    );
}

#[tokio::test]
async fn resident_deadline_keeps_shorter_ask_timeout_recoverable() {
    let host = Arc::new(Host::default());
    let mut actor = actor(&host, Duration::from_secs(2), VmExecutionMode::Shared);
    let reply = actor
        .handle_command(script(
            r#"(guard (ex (#t "recovered")) (actor-ask "/pending" 1 25))"#,
        ))
        .await;
    assert_eq!(
        reply.datum,
        Some(Datum::String("recovered".into())),
        "{reply:?}"
    );
    assert!(!actor.is_stopped());
}

#[tokio::test]
async fn resident_deadline_rejects_zero_before_evaluation() {
    let host = Arc::new(Host::default());
    let mut actor = actor(&host, Duration::ZERO, VmExecutionMode::Shared);
    expired(actor.handle_command(script("42")).await);
    assert!(!actor.is_stopped());
}

#[tokio::test]
async fn resident_deadline_overflow_is_a_failure_not_a_panic() {
    let host = Arc::new(Host::default());
    let mut actor = actor(&host, Duration::MAX, VmExecutionMode::Shared);
    let reply = actor.handle_command(script("42")).await;
    assert_eq!(reply.status, Status::Failed);
    assert_eq!(reply.error.unwrap().kind, ErrorKind::Range);
    assert!(!actor.is_stopped());
}
