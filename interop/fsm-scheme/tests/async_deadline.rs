use parrot_fsm_actor::{
    FsmEngineRegistry, FsmWireCodec, FsmWireTransport, WireError, WireQuotas, WireReply,
};
use parrot_fsm_scheme::{FsmHostContext, SchemeAsyncError, SchemeFsmHost};
use std::{
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};

const SETUP: &str = r#"(import (rnrs) (parrot fsm))
    (define machine (fsm-define '(fsm-definition
        (id "order") (initial cold) (states (state cold) (state ready (final #t)))
        (transitions (transition (id "open") (from cold) (to ready) (on "go"))))))
    #t"#;
const CREATE: &str = r#"(import (rnrs) (parrot fsm))
    (fsm-create (fsm-lookup-engine "order") "one")"#;
const REMOTE: &str = r#"(import (rnrs) (parrot fsm))
    (fsm-create (fsm-remote-ref "parrot://remote-node/user/parrot-fsm#order") "one")"#;
fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap()
}

#[test]
fn dropped_or_expired_queued_create_is_never_run() {
    for drop_future in [true, false] {
        runtime().block_on(async {
            let host = SchemeFsmHost::with_async_capacity(FsmHostContext::default(), 1).unwrap();
            host.eval_program(SETUP).unwrap();
            let engine = host.host_context().registry().get("order").unwrap();
            let (ready, entered) = tokio::sync::oneshot::channel();
            let (release, wait) = mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                ready.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(10)).unwrap();
            });
            entered.await.unwrap();
            let deadline = if drop_future {
                end()
            } else {
                Instant::now() + Duration::from_millis(400)
            };
            let mut pending = Box::pin(host.eval_program_until(CREATE, deadline));
            tokio::select! {
                result = &mut pending => panic!("unexpected early result: {result:?}"),
                _ = tokio::time::sleep(Duration::from_millis(30)) => {}
            }
            assert!(matches!(
                host.eval_program_until(CREATE, end()).await,
                Err(SchemeAsyncError::Busy)
            ));
            if drop_future {
                drop(pending);
            } else {
                assert!(matches!(pending.await, Err(SchemeAsyncError::Deadline)));
            }
            release.send(()).unwrap();
            blocker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert!(engine.get_json("one").unwrap().is_none());
            host.eval_program_until(CREATE, end()).await.unwrap();
            assert!(engine.get_json("one").unwrap().is_some());
        });
    }
}

struct SlowReply {
    registry: FsmEngineRegistry,
    wait: Mutex<mpsc::Receiver<()>>,
}
impl FsmWireTransport for SlowReply {
    fn send_wire(
        &self,
        _uri: &str,
        type_key: &str,
        payload: Vec<u8>,
        trace: Option<&str>,
    ) -> Result<WireReply, WireError> {
        let reply = FsmWireCodec::dispatch_with_trace(
            &self.registry,
            None,
            WireQuotas::default(),
            type_key,
            &payload,
            trace,
        )?;
        self.wait
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
        Ok(reply)
    }
}

#[test]
fn committed_create_lost_reply_is_unknown_and_holds_slot_until_exit() {
    runtime().block_on(async {
        let remote = SchemeFsmHost::new(FsmHostContext::default()).unwrap();
        remote.eval_program(SETUP).unwrap();
        let engine = remote.host_context().registry().get("order").unwrap();
        let context = FsmHostContext::default();
        let (release, wait) = mpsc::channel();
        context.set_remote_transport(Arc::new(SlowReply {
            registry: remote.host_context().registry().clone(),
            wait: Mutex::new(wait),
        }));
        let host = SchemeFsmHost::with_async_capacity(context, 1).unwrap();
        let result = host
            .eval_program_until(REMOTE, Instant::now() + Duration::from_millis(600))
            .await;
        assert!(
            matches!(result, Err(SchemeAsyncError::OutcomeUnknown)),
            "{result:?}"
        );
        assert!(engine.get_json("one").unwrap().is_some());
        assert!(matches!(
            host.eval_program_until(REMOTE, end()).await,
            Err(SchemeAsyncError::Busy)
        ));
        release.send(()).unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        host.eval_program_until("(import (rnrs)) #t", end())
            .await
            .unwrap();
    });
}
