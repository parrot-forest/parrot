use async_trait::async_trait;
use parrot::thread::{
    config::{ThreadActorConfig, ThreadActorSystemConfig},
    context::ThreadContext,
    system::ThreadActorSystem,
};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    errors::ActorError,
    system::ActorSystem,
    trace::TraceContext,
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use parrot_remote::{
    LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig, codec_registry::DatumEnvelope,
    sexpr::SExpr,
};
use parrot_scheme::{
    Datum, ParrotSystemBackend, SchemeActor, SchemeActorConfig, SchemeRawDeliver,
    datum_to_envelope, envelope_to_datum,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

struct EngineLookup(Arc<ThreadActorSystem>);

#[async_trait]
impl LocalLookup for EngineLookup {
    async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
        self.0.resolve_actor(path)
    }
}

type RawDeliveryLog = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// Real Rust ThreadActor on Node B that handles Wire 1.0 `+datum` (`DatumEnvelope`)
/// and raw-bytes (`SchemeRawDeliver`) messages.
struct RemoteRustDatumActor {
    state: ActorState,
    tells: Arc<Mutex<Vec<SExpr>>>,
    raw_deliveries: RawDeliveryLog,
    observed_traces: Arc<Mutex<Vec<String>>>,
    notify: Arc<Notify>,
}

impl Actor for RemoteRustDatumActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            if let Some(trace) = TraceContext::current() {
                self.observed_traces
                    .lock()
                    .unwrap()
                    .push(format!("{:?}", trace.trace_id()));
            }
            if let Some(env) = msg.downcast_ref::<DatumEnvelope>() {
                match &env.value {
                    SExpr::List(items) if !items.is_empty() => {
                        if matches!(&items[0], SExpr::Sym(s) if s == "double")
                            && let Some(SExpr::Int(n)) = items.get(1)
                        {
                            return Ok(Box::new(DatumEnvelope {
                                type_key: env.type_key.clone(),
                                value: SExpr::List(vec![
                                    SExpr::Sym("doubled".into()),
                                    SExpr::Int(n * 2),
                                ]),
                            }) as BoxedMessage);
                        }
                        if matches!(&items[0], SExpr::Sym(s) if s == "slow") {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                            return Ok(Box::new(DatumEnvelope {
                                type_key: env.type_key.clone(),
                                value: SExpr::Sym("late".into()),
                            }) as BoxedMessage);
                        }
                        if matches!(&items[0], SExpr::Sym(s) if s == "record") {
                            self.tells.lock().unwrap().push(env.value.clone());
                            self.notify.notify_waiters();
                            return Ok(Box::new(()) as BoxedMessage);
                        }
                    }
                    _ => {}
                }
                return Ok(Box::new(DatumEnvelope {
                    type_key: env.type_key.clone(),
                    value: SExpr::List(vec![SExpr::Sym("echo".into()), env.value.clone()]),
                }) as BoxedMessage);
            }
            if let Some(raw) = msg.downcast_ref::<SchemeRawDeliver>() {
                self.raw_deliveries
                    .lock()
                    .unwrap()
                    .push((raw.content_type.clone(), raw.payload.clone()));
                self.notify.notify_waiters();
                return Ok(Box::new(()) as BoxedMessage);
            }
            Err(ActorError::MessageHandlingError(
                "unexpected message type".into(),
            ))
        })
    }

    fn state(&self) -> ActorState {
        self.state
    }
}

/// Real ThreadActor hosting a stateful `SchemeActor` on Node B receiving Wire 1.0 `+datum`.
struct RemoteSchemeHostActor {
    state: ActorState,
    inner: tokio::sync::Mutex<SchemeActor>,
}

impl Actor for RemoteSchemeHostActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let env = msg
                .downcast_ref::<DatumEnvelope>()
                .ok_or_else(|| ActorError::MessageHandlingError("expected DatumEnvelope".into()))?;
            let datum = envelope_to_datum(env)
                .map_err(|e| ActorError::MessageHandlingError(e.to_string()))?;
            let trace_id = TraceContext::current().map(|t| format!("{:?}", t.trace_id()));
            let mut actor = self.inner.lock().await;
            let reply = actor
                .deliver_with_context(datum, None, None, trace_id)
                .await;
            let out = reply.datum.ok_or_else(|| {
                ActorError::MessageHandlingError(format!("scheme actor failed: {:?}", reply.error))
            })?;
            let reply_env = datum_to_envelope(&env.type_key, &out)
                .map_err(|e| ActorError::MessageHandlingError(e.to_string()))?;
            Ok(Box::new(reply_env) as BoxedMessage)
        })
    }

    fn state(&self) -> ActorState {
        self.state
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_tcp_wire_v1_scheme_to_rust_and_scheme_cross_node_interop() {
    // Node B: real ThreadActorSystem + TCP RemoteActorSystem
    let engine_b = ThreadActorSystem::try_shared(ThreadActorSystemConfig::default()).unwrap();
    let tells = Arc::new(Mutex::new(Vec::new()));
    let raw_deliveries = Arc::new(Mutex::new(Vec::new()));
    let observed_traces = Arc::new(Mutex::new(Vec::new()));
    let notify = Arc::new(Notify::new());

    engine_b
        .spawn_at(
            RemoteRustDatumActor {
                state: ActorState::Running,
                tells: tells.clone(),
                raw_deliveries: raw_deliveries.clone(),
                observed_traces: observed_traces.clone(),
                notify: notify.clone(),
            },
            "/user/rust-service",
            None,
            ThreadActorConfig::default(),
        )
        .await
        .unwrap();

    let remote_scheme = SchemeActor::start(
        SchemeActorConfig {
            path: "/user/scheme-service".into(),
            ..Default::default()
        },
        ParrotSystemBackend::new(),
        "remote-scheme.ss",
        r#"
        (import (rnrs) (parrot actor))
        (define hits 0)
        (define (handle-message msg)
          (set! hits (+ hits 1))
          (list 'from-node-b hits (message-trace-id) msg))
        "#,
    )
    .await
    .unwrap();

    engine_b
        .spawn_at(
            RemoteSchemeHostActor {
                state: ActorState::Running,
                inner: tokio::sync::Mutex::new(remote_scheme),
            },
            "/user/scheme-service",
            None,
            ThreadActorConfig::default(),
        )
        .await
        .unwrap();

    let mut cfg_b = RemoteConfig::tcp("node-b", Some("127.0.0.1:0".parse().unwrap()))
        .with_insecure_development();
    cfg_b.heartbeat_enabled = false;
    let remote_b = RemoteActorSystem::new(cfg_b, Arc::new(EngineLookup(engine_b.clone()))).unwrap();
    remote_b.start().await.unwrap();
    let addr_b = remote_b.local_addr().unwrap();

    // Node A: TCP RemoteActorSystem connected to Node B
    let engine_a = ThreadActorSystem::try_shared(ThreadActorSystemConfig::default()).unwrap();
    let mut cfg_a = RemoteConfig::tcp("node-a", Some("127.0.0.1:0".parse().unwrap()))
        .with_insecure_development();
    cfg_a.heartbeat_enabled = false;
    let remote_a = RemoteActorSystem::new(cfg_a, Arc::new(EngineLookup(engine_a.clone()))).unwrap();
    remote_a.start().await.unwrap();
    remote_a
        .connect(&NodeAddr::tcp("node-b", addr_b))
        .await
        .unwrap();

    // SchemeActor on Node A wired directly to Node A's real RemoteActorSystem
    let backend_a = ParrotSystemBackend::with_remote(remote_a.clone());
    let mut caller = SchemeActor::start(
        SchemeActorConfig {
            path: "/user/caller".into(),
            ..Default::default()
        },
        backend_a,
        "caller.ss",
        r#"
        (import (rnrs) (parrot actor))
        (define (handle-message msg)
          (let ((op (car msg)))
            (cond
              ((eq? op 'lookup-ok)
               (parrot-lookup "parrot://node-b/user/rust-service"))
              ((eq? op 'lookup-miss)
               (parrot-lookup "parrot://ghost-node/user/rust-service"))
              ((eq? op 'ask-rust)
               (parrot-ask "parrot://node-b/user/rust-service" (list 'double (cadr msg)) 5000))
              ((eq? op 'transparent-ask)
               (actor-ask "parrot://node-b/user/rust-service" (list 'double (cadr msg)) 5000))
              ((eq? op 'ask-scheme)
               (parrot-ask "parrot://node-b/user/scheme-service" (cadr msg) 5000))
              ((eq? op 'tell-rust)
               (parrot-tell "parrot://node-b/user/rust-service" (list 'record (cadr msg))))
              ((eq? op 'deliver-json)
               (parrot-deliver "parrot://node-b/user/rust-service"
                               (string->utf8 "{\"kind\":\"order\",\"id\":99}")
                               "application/json"))
              ((eq? op 'deliver-sexpr)
               (parrot-deliver "parrot://node-b/user/rust-service"
                               (string->utf8 "(record 777)")
                               "application/parrot-sexpr"))
              ((eq? op 'guarded-timeout)
               (guard (ex (else 'caught-timeout))
                 (parrot-ask "parrot://node-b/user/rust-service" '(slow) 40)))
              (else 'unknown))))
        "#,
    )
    .await
    .unwrap();

    // 1. parrot-lookup live & missing nodes
    let found = caller
        .deliver(Datum::List(vec![Datum::Symbol("lookup-ok".into())], None))
        .await
        .unwrap();
    assert_eq!(
        found,
        Datum::String("parrot://node-b/user/rust-service".into())
    );

    let missing = caller
        .deliver(Datum::List(vec![Datum::Symbol("lookup-miss".into())], None))
        .await
        .unwrap();
    assert_eq!(missing, Datum::Boolean(false));

    // 2. parrot-ask over real TCP Wire 1.0 (+datum) with W3C TraceContext propagation
    let trace = TraceContext::root();
    let expected_trace = format!("{:?}", trace.trace_id());
    let doubled = parrot_api::trace::scope(Some(trace.clone()), async {
        caller
            .deliver(Datum::List(
                vec![
                    Datum::Symbol("ask-rust".into()),
                    parrot_scheme::datum_i64(21),
                ],
                None,
            ))
            .await
            .unwrap()
    })
    .await;
    assert_eq!(
        doubled,
        Datum::List(
            vec![
                Datum::Symbol("doubled".into()),
                parrot_scheme::datum_i64(42)
            ],
            None
        )
    );
    assert!(
        observed_traces.lock().unwrap().contains(&expected_trace),
        "TraceContext must propagate over real TCP Wire 1.0"
    );

    // 3. Transparent actor-ask with parrot:// URI
    let transparent = caller
        .deliver(Datum::List(
            vec![
                Datum::Symbol("transparent-ask".into()),
                parrot_scheme::datum_i64(15),
            ],
            None,
        ))
        .await
        .unwrap();
    assert_eq!(
        transparent,
        Datum::List(
            vec![
                Datum::Symbol("doubled".into()),
                parrot_scheme::datum_i64(30)
            ],
            None
        )
    );

    // 4. Cross-node Scheme -> Scheme ask over TCP Wire 1.0 (+datum) preserving TraceContext
    let scheme_reply = parrot_api::trace::scope(Some(trace.clone()), async {
        caller
            .deliver(Datum::List(
                vec![
                    Datum::Symbol("ask-scheme".into()),
                    Datum::String("hello-federation".into()),
                ],
                None,
            ))
            .await
            .unwrap()
    })
    .await;
    assert_eq!(
        scheme_reply,
        Datum::List(
            vec![
                Datum::Symbol("from-node-b".into()),
                parrot_scheme::datum_i64(1),
                Datum::String(expected_trace),
                Datum::String("hello-federation".into()),
            ],
            None
        )
    );

    // 5. parrot-tell & parrot-deliver (both raw application/json and application/parrot-sexpr)
    assert_eq!(
        caller
            .deliver(Datum::List(
                vec![
                    Datum::Symbol("tell-rust".into()),
                    parrot_scheme::datum_i64(101)
                ],
                None,
            ))
            .await
            .unwrap(),
        Datum::Boolean(true)
    );
    assert_eq!(
        caller
            .deliver(Datum::List(
                vec![Datum::Symbol("deliver-json".into())],
                None
            ))
            .await
            .unwrap(),
        Datum::Boolean(true)
    );
    assert_eq!(
        caller
            .deliver(Datum::List(
                vec![Datum::Symbol("deliver-sexpr".into())],
                None
            ))
            .await
            .unwrap(),
        Datum::Boolean(true)
    );

    // Wait briefly for fire-and-forget TCP frames to arrive at Node B
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let tell_len = tells.lock().unwrap().len();
        let raw_len = raw_deliveries.lock().unwrap().len();
        if tell_len >= 2 && raw_len >= 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for TCP tell/deliver frames (tells={tell_len}, raw={raw_len})"
        );
        let _ = tokio::time::timeout(Duration::from_millis(50), notify.notified()).await;
    }
    let received_tells = tells.lock().unwrap().clone();
    assert!(received_tells.contains(&SExpr::List(vec![
        SExpr::Sym("record".into()),
        SExpr::Int(101),
    ])));
    assert!(received_tells.contains(&SExpr::List(vec![
        SExpr::Sym("record".into()),
        SExpr::Int(777),
    ])));
    let received_raw = raw_deliveries.lock().unwrap().clone();
    assert_eq!(
        received_raw,
        vec![(
            "application/json".to_string(),
            br#"{"kind":"order","id":99}"#.to_vec()
        )]
    );

    // 6. Remote timeout is recoverable via Scheme (guard ...)
    let guarded = caller
        .deliver(Datum::List(
            vec![Datum::Symbol("guarded-timeout".into())],
            None,
        ))
        .await
        .unwrap();
    assert_eq!(guarded, Datum::Symbol("caught-timeout".into()));

    let _ = remote_a.shutdown().await;
    let _ = remote_b.shutdown().await;
    drop(remote_a);
    drop(remote_b);
    let _ = Arc::try_unwrap(engine_a).ok().map(|e| e.shutdown());
    let _ = Arc::try_unwrap(engine_b).ok().map(|e| e.shutdown());
}
