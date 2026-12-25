//! Full Integration & Federation tests for `parrot-fsm-actor`
//! implementing TEST_PLAN_11 I-01..I-04.

use parrot::thread::ThreadActorSystem;
use parrot_api::address::ActorRef;
use parrot_api::trace::{TraceContext, TraceParent};
use parrot_fsm_actor::*;
use parrot_fsm_core::prelude::*;
use parrot_remote::sexpr;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum AutoState {
    Waiting,
    Active,
    TimedOut,
    AutoDone,
    Done,
}

// =========================================================================
// I-01: FsmInstanceActor real automatic timeout firing & cancellation
// =========================================================================
#[tokio::test]
async fn i01_instance_actor_auto_timeout_and_cancellation() {
    let engine = Arc::new(
        StateMachine::builder::<AutoState>("auto-timer-fsm")
            .initial_state(AutoState::Waiting)
            .state(AutoState::Waiting)
            .timeout(Duration::from_millis(60))
            .done()
            .state(AutoState::Active)
            .done()
            .state(AutoState::TimedOut)
            .final_state()
            .done()
            .state(AutoState::Done)
            .final_state()
            .done()
            .transition(AutoState::Waiting, AutoState::TimedOut)
            .id("expire")
            .on_timeout()
            .done()
            .transition(AutoState::Waiting, AutoState::Active)
            .id("activate")
            .on("activate")
            .done()
            .transition(AutoState::Active, AutoState::Done)
            .id("finish")
            .on("finish")
            .done()
            .build_engine()
            .unwrap(),
    );

    let system = ThreadActorSystem::shared(Default::default());

    // Case A: Let auto-timeout fire without any external polling
    let actor_a = system
        .spawn_at(
            FsmInstanceActor::new(engine.clone(), "timer-fire-1"),
            "/user/timer-a",
            None,
            Default::default(),
        )
        .await
        .unwrap();
    let _ = actor_a
        .send(Box::new(FsmInstanceCmd::<AutoState>::Create {
            context: ContextMap::new(),
        }))
        .await
        .unwrap();

    // Wait slightly longer than 60ms for auto-scheduled HandleTimeout
    tokio::time::sleep(Duration::from_millis(160)).await;
    let snap_a = engine.get_instance("timer-fire-1").unwrap().unwrap();
    assert_eq!(snap_a.current_state, AutoState::TimedOut);
    assert_eq!(snap_a.status, InstanceStatus::Completed);

    // Case B: Transition before timeout cancels old timer -> must NOT time out
    let actor_b = system
        .spawn_at(
            FsmInstanceActor::new(engine.clone(), "timer-cancel-1"),
            "/user/timer-b",
            None,
            Default::default(),
        )
        .await
        .unwrap();
    let _ = actor_b
        .send(Box::new(FsmInstanceCmd::<AutoState>::Create {
            context: ContextMap::new(),
        }))
        .await
        .unwrap();
    let _ = actor_b
        .send(Box::new(FsmInstanceCmd::<AutoState>::Fire {
            event: "activate".into(),
            event_id: None,
            input: InputMap::new(),
            seed: None,
        }))
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(140)).await;
    let snap_b = engine.get_instance("timer-cancel-1").unwrap().unwrap();
    assert_eq!(snap_b.current_state, AutoState::Active);
    assert_eq!(snap_b.status, InstanceStatus::Running);

    system.shutdown_internal().await.unwrap();
}

// =========================================================================
// I-02 & I-03: All 11 Wire 1.0 typeKeys, TraceContext propagation,
// async replyTo/correlationId wrappers, payload/trial/horizon quotas
// =========================================================================
#[tokio::test]
async fn i02_i03_all_wire_10_operations_trace_propagation_and_quotas() {
    let engine = Arc::new(
        StateMachine::builder::<AutoState>("wire-full")
            .initial_state(AutoState::Waiting)
            .state(AutoState::Waiting)
            .timeout(Duration::from_secs(10))
            .done()
            .state(AutoState::Active)
            .done()
            .state(AutoState::TimedOut)
            .final_state()
            .done()
            .state(AutoState::AutoDone)
            .final_state()
            .done()
            .state(AutoState::Done)
            .final_state()
            .done()
            .random_var("coin", Distribution::bernoulli_rational(1, 2))
            .transition(AutoState::Waiting, AutoState::Active)
            .id("go-active")
            .on("go")
            .priority(10)
            .guard(Guard::rv_bool("coin"))
            .action("capture_trace")
            .done()
            .transition(AutoState::Waiting, AutoState::Done)
            .id("go-done")
            .on("go")
            .priority(0)
            .action("capture_trace")
            .done()
            .transition(AutoState::Waiting, AutoState::TimedOut)
            .id("timeout-out")
            .on_timeout()
            .done()
            .transition(AutoState::Active, AutoState::AutoDone)
            .id("auto-finish")
            .on_auto()
            .guard(Guard::ctx_eq("auto_ready", true))
            .done()
            .action_handler("capture_trace", |ctx| {
                let tp = ctx.trace_parent.unwrap_or("none").to_owned();
                Ok(ActionOutput::ok().with_context("traceparent", tp))
            })
            .build_engine()
            .unwrap(),
    );

    let registry = FsmEngineRegistry::new();
    registry.register(engine);
    let mut allowed = BTreeSet::new();
    allowed.insert("wire-full".to_owned());

    let quotas = WireQuotas {
        max_payload_bytes: 1024 * 1024 - 28,
        max_sim_trials: 500,
        max_joint_states: 1024,
        max_horizon: 4,
    };

    let system = ThreadActorSystem::shared(Default::default());
    let service = system
        .spawn_at(
            FsmServiceActor::new(registry.clone())
                .with_allowed_machines(allowed.clone())
                .with_quotas(quotas),
            "/user/parrot-fsm",
            None,
            Default::default(),
        )
        .await
        .unwrap();

    // Helper to invoke FsmServiceActor
    let call_service = |req: FsmWireRequest| {
        let svc = service.clone();
        async move {
            *svc.send(Box::new(req))
                .await
                .unwrap()
                .downcast::<Result<WireReply, WireError>>()
                .unwrap()
        }
    };

    // 1. Create + Pause + Restore + Timeout
    let create_rep = call_service(FsmWireRequest {
        type_key: TYPE_CREATE.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "instanceId": "w-t1",
            "correlationId": "corr-1",
            "replyTo": "parrot://caller/user/cb"
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(create_rep.correlation_id.as_deref(), Some("corr-1"));
    assert_eq!(
        create_rep.reply_to.as_deref(),
        Some("parrot://caller/user/cb")
    );

    // Verify wrap_async_reply & wrap_async_error (JSON & +datum)
    let wrapped_ok =
        FsmWireCodec::wrap_async_reply("corr-1", &create_rep.type_key, &create_rep.payload)
            .unwrap();
    let wrapped_json: Value = serde_json::from_slice(&wrapped_ok).unwrap();
    assert_eq!(wrapped_json["ok"], true);
    assert_eq!(wrapped_json["correlationId"], "corr-1");

    let wrapped_err = FsmWireCodec::wrap_async_error(
        "corr-err",
        &WireError::new(CODE_FORBIDDEN, "fsm.forbidden", false, "nope"),
        true,
    )
    .unwrap();
    let err_expr = sexpr::parse(std::str::from_utf8(&wrapped_err).unwrap()).unwrap();
    assert_eq!(sexpr_to_json(&err_expr)["ok"], false);

    // Pause & Restore
    let paused = call_service(FsmWireRequest {
        type_key: TYPE_PAUSE.into(),
        payload: serde_json::to_vec(&json!({ "machineId": "wire-full", "instanceId": "w-t1" }))
            .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&paused.payload).unwrap()["status"],
        "PAUSED"
    );

    let restored = call_service(FsmWireRequest {
        type_key: TYPE_RESTORE.into(),
        payload: serde_json::to_vec(&json!({ "machineId": "wire-full", "instanceId": "w-t1" }))
            .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    let restored_json: Value = serde_json::from_slice(&restored.payload).unwrap();
    assert_eq!(restored_json["status"], "RUNNING");
    let ver = restored_json["version"].as_u64().unwrap();

    // Timeout -> TimedOut (final), then Reopen -> Active
    let timed = call_service(FsmWireRequest {
        type_key: TYPE_TIMEOUT.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "instanceId": "w-t1",
            "expectedVersion": ver,
            "expectedState": "Waiting"
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&timed.payload).unwrap()["to_state"],
        "TimedOut"
    );

    let reopened = call_service(FsmWireRequest {
        type_key: TYPE_REOPEN.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "instanceId": "w-t1",
            "targetState": "Active",
            "reason": "ops-reopen"
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reopened.payload).unwrap()["current_state"],
        "Active"
    );

    // Evaluate
    let eval_rep = call_service(FsmWireRequest {
        type_key: TYPE_EVALUATE.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "instanceId": "w-t1"
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(eval_rep.type_key, TYPE_TRANSITION);

    // 2. Fire with W3C TraceContext propagated to ActionContext + Replay via Wire
    let pre_create = call_service(FsmWireRequest {
        type_key: TYPE_CREATE.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "instanceId": "w-trace"
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    let pre_snap: Value = serde_json::from_slice(&pre_create.payload).unwrap();

    let tp = TraceParent::new([0x11; 16], [0x22; 8]).unwrap();
    let tc = TraceContext::remote_parent(tp);
    let fire_rep = call_service(FsmWireRequest {
        type_key: TYPE_FIRE.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "instanceId": "w-trace",
            "event": "go",
            "rngMode": "seeded",
            "seed": 42
        }))
        .unwrap(),
        trace_context: Some(tc),
    })
    .await
    .unwrap();
    let fire_json: Value = serde_json::from_slice(&fire_rep.payload).unwrap();
    let snap_after = call_service(FsmWireRequest {
        type_key: TYPE_GET.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "instanceId": "w-trace"
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    let snap_after_json: Value = serde_json::from_slice(&snap_after.payload).unwrap();
    assert_eq!(
        snap_after_json["context"]["traceparent"],
        "00-11111111111111111111111111111111-2222222222222222-01"
    );

    // Wire Replay reproduces exact same state!
    let replay_rep = call_service(FsmWireRequest {
        type_key: TYPE_REPLAY.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "snapshot": pre_snap,
            "event": "go",
            "decision": fire_json["decisions"][0]
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&replay_rep.payload).unwrap()["to_state"],
        fire_json["to_state"]
    );

    // 3. Distribution (evolve_belief) + Simulate + Quota guards
    let belief_rep = call_service(FsmWireRequest {
        type_key: TYPE_DISTRIBUTION.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "state": "Waiting",
            "events": ["go"]
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&belief_rep.payload).unwrap()["exact"],
        true
    );

    let sim_rep = call_service(FsmWireRequest {
        type_key: TYPE_SIMULATE.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "state": "Waiting",
            "trials": 200,
            "seed": 7,
            "plan": { "mode": "sequence", "steps": [{ "event": "go" }] }
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&sim_rep.payload).unwrap()["trials"],
        200
    );

    // Quota enforcement: trials > 500 -> 409; horizon > 4 -> 409; payload > 1 MiB -> 400
    let too_many_trials = call_service(FsmWireRequest {
        type_key: TYPE_SIMULATE.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "state": "Waiting",
            "trials": 9999,
            "plan": { "mode": "sequence", "steps": [{ "event": "go" }] }
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap_err();
    assert_eq!(too_many_trials.code, CODE_CONFLICT);

    let too_long_horizon = call_service(FsmWireRequest {
        type_key: TYPE_DISTRIBUTION.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "wire-full",
            "state": "Waiting",
            "events": ["go", "go", "go", "go", "go"]
        }))
        .unwrap(),
        trace_context: None,
    })
    .await
    .unwrap_err();
    assert_eq!(too_long_horizon.code, CODE_CONFLICT);

    let oversized = call_service(FsmWireRequest {
        type_key: TYPE_GET.into(),
        payload: vec![b' '; 1024 * 1024],
        trace_context: None,
    })
    .await
    .unwrap_err();
    assert_eq!(oversized.code, CODE_BAD_REQUEST);

    system.shutdown_internal().await.unwrap();
}

// =========================================================================
// I-04: Cross-node Wire 1.0 binary frame federation via `parrot-remote::Frame`
// =========================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn i04_cross_node_wire10_binary_frame_federation() {
    use parrot_remote::bytes::{Bytes, BytesMut};
    use parrot_remote::frame::Frame;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Node B hosts `/user/parrot-fsm` with a probabilistic machine
    let engine_b = Arc::new(
        StateMachine::builder::<AutoState>("federated-fsm")
            .initial_state(AutoState::Waiting)
            .state(AutoState::Waiting)
            .done()
            .state(AutoState::Active)
            .final_state()
            .done()
            .state(AutoState::Done)
            .final_state()
            .done()
            .probabilistic_transition(AutoState::Waiting)
            .id("fed-split")
            .on("route")
            .remainder(RemainderPolicy::Fail)
            .branch(AutoState::Active, Prob::rational(3, 10))
            .id("a")
            .done()
            .branch(AutoState::Done, Prob::rational(7, 10))
            .id("d")
            .done()
            .done()
            .build_engine()
            .unwrap(),
    );
    let registry_b = FsmEngineRegistry::new();
    registry_b.register(engine_b);

    // Connect Node A <-> Node B over a full-duplex binary Wire 1.0 byte stream
    let (stream_a, mut stream_b) = tokio::io::duplex(64 * 1024);

    // Node B server loop: decodes genuine Wire 1.0 binary `Frame::ask`, dispatches `FsmWireCodec`,
    // and replies with genuine Wire 1.0 binary `Frame::reply`
    let reg_b_clone = registry_b.clone();
    let server_task = tokio::spawn(async move {
        let mut rbuf = BytesMut::with_capacity(4096);
        let mut tmp = [0u8; 4096];
        loop {
            let n = match stream_b.read(&mut tmp).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            rbuf.extend_from_slice(&tmp[..n]);
            while let Some(frame) = Frame::decode(&mut rbuf).expect("decode Wire 1.0 frame") {
                assert_eq!(frame.path, "/user/parrot-fsm");
                let (_reply_to, body_bytes) = frame.split_reply_to().expect("split ask body");
                let reply = FsmWireCodec::dispatch(
                    &reg_b_clone,
                    None,
                    WireQuotas::default(),
                    &frame.type_key,
                    &body_bytes,
                )
                .expect("dispatch on Node B");
                let resp = Frame::reply(
                    frame.header.correlation_id,
                    &frame.path,
                    &reply.type_key,
                    Bytes::from(reply.payload),
                );
                let mut wbuf = BytesMut::new();
                resp.encode(&mut wbuf).expect("encode Wire 1.0 reply frame");
                stream_b.write_all(&wbuf).await.expect("write reply frame");
            }
        }
    });

    // Node A transport bridge implementing `FsmWireTransport` over genuine Wire 1.0 binary `Frame`s!
    struct Wire10DuplexBridge {
        stream: Arc<tokio::sync::Mutex<tokio::io::DuplexStream>>,
        next_cid: std::sync::atomic::AtomicU64,
        rt: tokio::runtime::Handle,
    }
    impl FsmWireTransport for Wire10DuplexBridge {
        fn send_wire(
            &self,
            _uri: &str,
            type_key: &str,
            payload: Vec<u8>,
            _trace_parent: Option<&str>,
        ) -> Result<WireReply, WireError> {
            let cid = self
                .next_cid
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1;
            let req = Frame::ask(
                cid,
                "/user/parrot-fsm",
                type_key,
                Bytes::from(payload),
                None,
            );
            let mut wbuf = BytesMut::new();
            req.encode(&mut wbuf)
                .map_err(|e| WireError::new(CODE_INTERNAL, "frame.encode", false, e.to_string()))?;
            let stream = self.stream.clone();
            tokio::task::block_in_place(|| {
                self.rt.block_on(async move {
                    let mut guard = stream.lock().await;
                    guard.write_all(&wbuf).await.map_err(|e| {
                        WireError::new(CODE_INTERNAL, "io.write", true, e.to_string())
                    })?;
                    let mut rbuf = BytesMut::with_capacity(4096);
                    let mut tmp = [0u8; 4096];
                    loop {
                        let n = guard.read(&mut tmp).await.map_err(|e| {
                            WireError::new(CODE_INTERNAL, "io.read", true, e.to_string())
                        })?;
                        if n == 0 {
                            return Err(WireError::new(
                                CODE_INTERNAL,
                                "eof",
                                true,
                                "stream closed",
                            ));
                        }
                        rbuf.extend_from_slice(&tmp[..n]);
                        if let Some(resp) = Frame::decode(&mut rbuf).map_err(|e| {
                            WireError::new(CODE_INTERNAL, "frame.decode", false, e.to_string())
                        })? {
                            assert_eq!(resp.header.correlation_id, cid);
                            return Ok(WireReply {
                                type_key: resp.type_key,
                                payload: resp.payload.to_vec(),
                                correlation_id: None,
                                reply_to: None,
                            });
                        }
                    }
                })
            })
        }
    }

    let bridge: Arc<dyn FsmWireTransport> = Arc::new(Wire10DuplexBridge {
        stream: Arc::new(tokio::sync::Mutex::new(stream_a)),
        next_cid: std::sync::atomic::AtomicU64::new(0),
        rt: tokio::runtime::Handle::current(),
    });

    // Drive Node B remotely from Node A via `RemoteFsmClient` using Wire 1.0 `+datum` frames!
    let client = RemoteFsmClient::new(
        "parrot://node-b/user/parrot-fsm",
        "federated-fsm",
        true,
        bridge,
    );
    let snap = client
        .create_json("fed-inst-1", None, ContextMap::new())
        .unwrap();
    assert_eq!(snap["current_state"], "Waiting");

    let dist = client
        .step_distribution_json(
            "Waiting",
            "route",
            ContextMap::new(),
            InputMap::new(),
            ExactInferenceBudget::default(),
        )
        .unwrap();
    assert_eq!(dist["exact"], true);

    let fired = client
        .fire_json(
            "fed-inst-1",
            Some("fed-ev-1"),
            "route",
            InputMap::new(),
            Some("seeded"),
            Some(9),
            None,
            None,
        )
        .unwrap();
    assert_eq!(fired["transitioned"], true);

    server_task.abort();
}

// =========================================================================
// I-05 & Perf #6: admin-v2 component lifecycle (Deploy/Drain/Stop/Status)
//                 + Actor throughput comparison (InstanceActor vs Service JSON vs +datum)
// =========================================================================
#[tokio::test]
async fn i05_admin_v2_lifecycle_and_actor_throughput_comparison() {
    use parrot_remote::admin_v2::AdminArtifactRef;
    use std::time::Instant;

    let registry = FsmEngineRegistry::new();
    let service = FsmServiceActor::new(registry.clone());
    let admin = FsmAdminController::new(registry.clone(), service.drain_gate());

    // 1. Deploy declarative FSM dynamically via admin-v2
    let def_json = serde_json::to_string(&StateMachineDefinition::<String> {
        machine_id: "hot-order".into(),
        name: Some("Hot Order".into()),
        description: None,
        initial_state: "open".into(),
        states: vec![
            StateDefinition {
                state: "open".into(),
                final_state: false,
                entry_actions: vec![],
                exit_actions: vec![],
                during_actions: vec![],
                timeout_ms: None,
                completion_delay_ms: None,
                description: None,
            },
            StateDefinition {
                state: "closed".into(),
                final_state: false,
                entry_actions: vec![],
                exit_actions: vec![],
                during_actions: vec![],
                timeout_ms: None,
                completion_delay_ms: None,
                description: None,
            },
        ],
        random_vars: vec![],
        transitions: vec![
            TransitionDefinition {
                id: "close".into(),
                from: "open".into(),
                to: "closed".into(),
                trigger: Trigger::Event("toggle".into()),
                priority: 0,
                guard: GuardExpr::Always,
                local_random_vars: vec![],
                actions: vec![],
                description: None,
            },
            TransitionDefinition {
                id: "reopen".into(),
                from: "closed".into(),
                to: "open".into(),
                trigger: Trigger::Event("toggle".into()),
                priority: 0,
                guard: GuardExpr::Always,
                local_random_vars: vec![],
                actions: vec![],
                description: None,
            },
        ],
        stochastic_groups: vec![],
    })
    .unwrap();

    let deployed = admin
        .deploy_json_machine(FsmDeploySpec {
            component_id: "comp-hot-order".into(),
            machine_id: "hot-order".into(),
            artifact: AdminArtifactRef::Props {
                factory: "parrot-fsm".into(),
            },
            definition_json: Some(def_json),
        })
        .unwrap();
    assert_eq!(deployed.phase, "Running");
    assert!(deployed.deterministic);
    assert_eq!(admin.list_statuses().len(), 1);

    let system = ThreadActorSystem::shared(Default::default());
    let svc_ref = system
        .spawn_at(service, "/user/parrot-fsm-bench", None, Default::default())
        .await
        .unwrap();

    // Create instance on service
    let _ = svc_ref
        .send(Box::new(FsmWireRequest {
            type_key: TYPE_CREATE.into(),
            payload: serde_json::to_vec(&json!({
                "machineId": "hot-order",
                "instanceId": "bench-1"
            }))
            .unwrap(),
            trace_context: None,
        }))
        .await
        .unwrap();

    // Actor throughput comparison: FsmInstanceActor vs Service JSON vs Service +datum
    let n = 500usize;
    let json_payload = serde_json::to_vec(&json!({
        "machineId": "hot-order",
        "instanceId": "bench-1",
        "event": "toggle"
    }))
    .unwrap();
    let t_json = Instant::now();
    for _ in 0..n {
        let rep = (*svc_ref
            .send(Box::new(FsmWireRequest {
                type_key: TYPE_FIRE.into(),
                payload: json_payload.clone(),
                trace_context: None,
            }))
            .await
            .unwrap()
            .downcast::<Result<WireReply, WireError>>()
            .unwrap())
        .unwrap();
        assert_eq!(rep.type_key, TYPE_TRANSITION);
    }
    let json_ops_s = (n as f64) / t_json.elapsed().as_secs_f64();

    let datum_payload =
        br#"((machineId . "hot-order") (instanceId . "bench-1") (event . "toggle"))"#.to_vec();
    let t_datum = Instant::now();
    for _ in 0..n {
        let rep = (*svc_ref
            .send(Box::new(FsmWireRequest {
                type_key: format!("{}+datum", TYPE_FIRE),
                payload: datum_payload.clone(),
                trace_context: None,
            }))
            .await
            .unwrap()
            .downcast::<Result<WireReply, WireError>>()
            .unwrap())
        .unwrap();
        assert_eq!(rep.type_key, format!("{}+datum", TYPE_TRANSITION));
    }
    let datum_ops_s = (n as f64) / t_datum.elapsed().as_secs_f64();

    let inst_eng = Arc::new(
        StateMachine::builder::<AutoState>("inst-bench")
            .initial_state(AutoState::Waiting)
            .state(AutoState::Waiting)
            .done()
            .state(AutoState::Active)
            .done()
            .transition(AutoState::Waiting, AutoState::Active)
            .on("toggle")
            .done()
            .transition(AutoState::Active, AutoState::Waiting)
            .on("toggle")
            .done()
            .build_engine()
            .unwrap(),
    );
    let inst_ref = system
        .spawn_at(
            FsmInstanceActor::new(inst_eng, "ib-1"),
            "/user/ib-1",
            None,
            Default::default(),
        )
        .await
        .unwrap();
    let _ = inst_ref
        .send(Box::new(FsmInstanceCmd::<AutoState>::Create {
            context: ContextMap::new(),
        }))
        .await
        .unwrap();
    let t_inst = Instant::now();
    for _ in 0..n {
        let _ = inst_ref
            .send(Box::new(FsmInstanceCmd::<AutoState>::Fire {
                event: "toggle".into(),
                event_id: None,
                input: InputMap::new(),
                seed: None,
            }))
            .await
            .unwrap();
    }
    let inst_ops_s = (n as f64) / t_inst.elapsed().as_secs_f64();
    println!(
        "=== Actor Throughput ({} ops): FsmInstanceActor={:.0} ops/s, Service JSON={:.0} ops/s, Service +datum={:.0} ops/s ===",
        n, inst_ops_s, json_ops_s, datum_ops_s
    );

    // 2. Drain & Stop via admin-v2 controller
    let drained = admin.drain_component("comp-hot-order").await.unwrap();
    assert_eq!(drained.phase, "Draining");
    assert!(drained.draining);

    let stopped = admin.stop_component("comp-hot-order").unwrap();
    assert_eq!(stopped.phase, "Stopped");
    assert!(registry.get("hot-order").is_none());

    system.shutdown_internal().await.unwrap();
}
