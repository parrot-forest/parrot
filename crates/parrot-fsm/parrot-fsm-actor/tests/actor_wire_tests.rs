use parrot::thread::ThreadActorSystem;
use parrot_api::address::ActorRef;
use parrot_fsm_actor::*;
use parrot_fsm_core::prelude::*;
use parrot_remote::sexpr;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum FlowState {
    Init,
    FastTrack,
    Review,
    Done,
}

fn build_hybrid_engine() -> Arc<StateMachineEngine<FlowState>> {
    Arc::new(
        StateMachine::builder::<FlowState>("hybrid-flow")
            .initial_state(FlowState::Init)
            .state(FlowState::Init)
            .done()
            .state(FlowState::FastTrack)
            .final_state()
            .done()
            .state(FlowState::Review)
            .done()
            .state(FlowState::Done)
            .final_state()
            .done()
            .random_var("flag_a", Distribution::bernoulli_rational(1, 2))
            .random_var("flag_b", Distribution::bernoulli_rational(1, 2))
            .transition(FlowState::Init, FlowState::Review)
            .id("both-flags")
            .on("route")
            .priority(20)
            .guard(Guard::rv_bool("flag_a").and(Guard::rv_bool("flag_b")))
            .done()
            .transition(FlowState::Init, FlowState::FastTrack)
            .id("fast-default")
            .on("route")
            .priority(0)
            .done()
            .transition(FlowState::Review, FlowState::Done)
            .id("approve")
            .on("approve")
            .done()
            .build_engine()
            .unwrap(),
    )
}

#[tokio::test]
async fn actor_per_instance_on_thread_actor_system() {
    let engine = build_hybrid_engine();
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_at(
            FsmInstanceActor::new(engine, "inst-actor-1"),
            "/user/fsm-inst-1",
            None,
            Default::default(),
        )
        .await
        .unwrap();

    // Create instance
    let reply = actor
        .send(Box::new(FsmInstanceCmd::<FlowState>::Create {
            context: ContextMap::new(),
        }))
        .await
        .unwrap();
    let create_res = reply
        .downcast::<Result<FsmInstanceReply<FlowState>, FsmError>>()
        .unwrap();
    match (*create_res).unwrap() {
        FsmInstanceReply::Snapshot(Some(snap)) => assert_eq!(snap.current_state, FlowState::Init),
        _ => panic!("expected snapshot"),
    }

    // Query exact distribution via Actor message
    let dist_reply = actor
        .send(Box::new(FsmInstanceCmd::<FlowState>::StepDistribution {
            state: FlowState::Init,
            event: "route".into(),
            input: InputMap::new(),
            budget: ExactInferenceBudget::default(),
        }))
        .await
        .unwrap();
    let dist_res = dist_reply
        .downcast::<Result<FsmInstanceReply<FlowState>, FsmError>>()
        .unwrap();
    match (*dist_res).unwrap() {
        FsmInstanceReply::Distribution(d) => {
            assert!(d.exact);
            assert_eq!(
                d.exact_prob_of(&FlowState::Review),
                ExactProb::from_rational(Rational::reduced(1, 4))
            );
            assert_eq!(
                d.exact_prob_of(&FlowState::FastTrack),
                ExactProb::from_rational(Rational::reduced(3, 4))
            );
        }
        _ => panic!("expected distribution"),
    }

    // Fire with seeded RNG + event_id idempotency
    let fire_reply = actor
        .send(Box::new(FsmInstanceCmd::<FlowState>::Fire {
            event: "route".into(),
            event_id: Some("evt-actor-1".into()),
            input: InputMap::new(),
            seed: Some(99),
        }))
        .await
        .unwrap();
    let fire_res = fire_reply
        .downcast::<Result<FsmInstanceReply<FlowState>, FsmError>>()
        .unwrap();
    let first = match (*fire_res).unwrap() {
        FsmInstanceReply::Transition(t) => t,
        _ => panic!("expected transition"),
    };
    assert!(first.transitioned);
    assert!(!first.decisions.is_empty());

    // Duplicate event_id returns exact same decision
    let dup_reply = actor
        .send(Box::new(FsmInstanceCmd::<FlowState>::Fire {
            event: "route".into(),
            event_id: Some("evt-actor-1".into()),
            input: InputMap::new(),
            seed: Some(12345),
        }))
        .await
        .unwrap();
    let dup_res = dup_reply
        .downcast::<Result<FsmInstanceReply<FlowState>, FsmError>>()
        .unwrap();
    match (*dup_res).unwrap() {
        FsmInstanceReply::Transition(t) => {
            assert!(t.duplicate);
            assert_eq!(t.to_state, first.to_state);
            assert_eq!(t.decisions, first.decisions);
        }
        _ => panic!("expected duplicate transition"),
    }

    system.shutdown_internal().await.unwrap();
}

#[tokio::test]
async fn service_actor_wire_json_and_datum_whitelist_and_drain() {
    let registry = FsmEngineRegistry::new();
    registry.register(build_hybrid_engine());

    let mut allowed = BTreeSet::new();
    allowed.insert("hybrid-flow".to_owned());

    let service = FsmServiceActor::new(registry).with_allowed_machines(allowed);
    let system = ThreadActorSystem::shared(Default::default());
    let actor = system
        .spawn_at(service, "/user/parrot-fsm", None, Default::default())
        .await
        .unwrap();

    // 1. JSON Create
    let create_req = FsmWireRequest {
        type_key: TYPE_CREATE.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "hybrid-flow",
            "instanceId": "wire-1",
            "context": { "tenant": "acme" }
        }))
        .unwrap(),
        trace_context: None,
    };
    let reply = *actor
        .send(Box::new(create_req))
        .await
        .unwrap()
        .downcast::<Result<WireReply, WireError>>()
        .unwrap();
    let rep = reply.unwrap();
    assert_eq!(rep.type_key, TYPE_SNAPSHOT);
    let snap_json: Value = serde_json::from_slice(&rep.payload).unwrap();
    assert_eq!(snap_json["current_state"], "Init");

    // 2. +datum S-Expr Fire (dual-protocol negotiation!)
    let datum_payload =
        br#"((machineId . "hybrid-flow") (instanceId . "wire-1") (eventId . "ev-d1") (event . "route") (rngMode . "seeded") (seed . 7))"#
            .to_vec();
    let fire_req = FsmWireRequest {
        type_key: format!("{}+datum", TYPE_FIRE),
        payload: datum_payload,
        trace_context: None,
    };
    let datum_reply = *actor
        .send(Box::new(fire_req))
        .await
        .unwrap()
        .downcast::<Result<WireReply, WireError>>()
        .unwrap();
    let drep = datum_reply.unwrap();
    assert_eq!(drep.type_key, format!("{}+datum", TYPE_TRANSITION));
    let parsed_sexpr = sexpr::parse(std::str::from_utf8(&drep.payload).unwrap()).unwrap();
    let parsed_json = sexpr_to_json(&parsed_sexpr);
    assert_eq!(parsed_json["transitioned"], true);

    // 3. JSON Exact Distribution query
    let dist_req = FsmWireRequest {
        type_key: TYPE_DISTRIBUTION.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "hybrid-flow",
            "state": "Init",
            "event": "route"
        }))
        .unwrap(),
        trace_context: None,
    };
    let dist_rep = (*actor
        .send(Box::new(dist_req))
        .await
        .unwrap()
        .downcast::<Result<WireReply, WireError>>()
        .unwrap())
    .unwrap();
    assert_eq!(dist_rep.type_key, TYPE_DISTRIBUTION_REPLY);
    let dist_json: Value = serde_json::from_slice(&dist_rep.payload).unwrap();
    assert_eq!(dist_json["exact"], true);

    // 4. Fail-closed whitelist denies unknown machine
    let denied_req = FsmWireRequest {
        type_key: TYPE_GET.into(),
        payload: serde_json::to_vec(&json!({
            "machineId": "secret-machine",
            "instanceId": "x"
        }))
        .unwrap(),
        trace_context: None,
    };
    let denied = (*actor
        .send(Box::new(denied_req))
        .await
        .unwrap()
        .downcast::<Result<WireReply, WireError>>()
        .unwrap())
    .unwrap_err();
    assert_eq!(denied.code, CODE_FORBIDDEN);

    // 5. Graceful DrainGate rejects subsequent requests with 503
    let _ = actor.send(Box::new(FsmDrainRequest)).await.unwrap();
    let post_drain = (*actor
        .send(Box::new(FsmWireRequest {
            type_key: TYPE_GET.into(),
            payload: serde_json::to_vec(&json!({
                "machineId": "hybrid-flow",
                "instanceId": "wire-1"
            }))
            .unwrap(),
            trace_context: None,
        }))
        .await
        .unwrap()
        .downcast::<Result<WireReply, WireError>>()
        .unwrap())
    .unwrap_err();
    assert_eq!(post_drain.code, CODE_DRAINING);

    system.shutdown_internal().await.unwrap();
}
