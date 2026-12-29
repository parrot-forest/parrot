//! External consumer fixture for the real FSM Actor to orchestration path.
//!
//! The fixture intentionally uses the public APIs only. The call path under
//! test is `FsmNode -> DynEngineBackend -> RemoteFsmClient ->
//! FsmServiceActor -> ThreadActorSystem`.

#[cfg(test)]
mod tests {
    use parrot_actor::thread::ThreadActorSystem;
    use parrot_api::address::ActorRef;
    use parrot_decision_core::{DecisionError, ProbabilityRequestContext, TemporalState};
    use parrot_fsm_actor::{
        DynFsmEngine, FsmEngineRegistry, FsmServiceActor, FsmWireRequest, FsmWireTransport,
        RemoteFsmClient, WireError, WireReply,
    };
    use parrot_fsm_core::prelude::*;
    use parrot_orchestration_core::{
        BudgetSnapshot, CapabilitySet, ExecutionProfile, Metadata, NodeContext, NodeOutcome,
        NodeSpec, OrchestrationValue, RunState, SchemaDescriptor, SchemaKind, SchemaSource,
        TraceContext,
    };
    use parrot_orchestration_fsm_adapter::{
        temporal_machine, DynEngineBackend, FsmNode, FsmTemporalStateBridge,
    };
    use parrot_orchestration_runtime::NodeExecutor;
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    enum State {
        Pending,
        Approved,
    }

    fn engine() -> Arc<StateMachineEngine<State>> {
        Arc::new(
            StateMachine::builder::<State>("orders")
                .initial_state(State::Pending)
                .state(State::Pending)
                .done()
                .state(State::Approved)
                .final_state()
                .done()
                .transition(State::Pending, State::Approved)
                .id("approve")
                .on("approve")
                .done()
                .build_engine()
                .expect("fixture FSM definition"),
        )
    }

    #[derive(Clone)]
    struct ActorWire {
        actor: parrot_actor::thread::ThreadActorRef<FsmServiceActor>,
        runtime: tokio::runtime::Handle,
    }

    impl FsmWireTransport for ActorWire {
        fn send_wire(
            &self,
            _uri: &str,
            type_key: &str,
            payload: Vec<u8>,
            _trace_parent: Option<&str>,
        ) -> Result<WireReply, WireError> {
            let actor = self.actor.clone();
            let request = FsmWireRequest {
                type_key: type_key.to_owned(),
                payload,
                // The orchestration adapter currently exports its trace id as
                // a diagnostic string. The service accepts an optional native
                // TraceContext, so leave the actor message unset here while
                // still exercising the full request path.
                trace_context: None,
            };
            tokio::task::block_in_place(|| {
                self.runtime.block_on(async move {
                    let response = actor.send(Box::new(request)).await.map_err(|error| {
                        WireError::new(500, "actor.send", true, error.to_string())
                    })?;
                    let response = response
                        .downcast::<Result<WireReply, WireError>>()
                        .map_err(|_| {
                            WireError::new(500, "actor.reply", false, "invalid actor reply")
                        })?;
                    *response
                })
            })
        }
    }

    fn schema(id: &str) -> SchemaDescriptor {
        SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind: SchemaKind::Any,
        }
    }

    fn node(instance_id: &str, event_id: &str) -> NodeSpec {
        NodeSpec {
            id: "fsm".into(),
            kind: "fsm.transition".into(),
            version: "1".into(),
            input_schema: schema("input"),
            output_schema: schema("output"),
            config: OrchestrationValue::Map(BTreeMap::from([
                ("operation".into(), OrchestrationValue::text("transition")),
                ("machine_id".into(), OrchestrationValue::text("orders")),
                ("definition_version".into(), OrchestrationValue::text("v1")),
                ("instance_id".into(), OrchestrationValue::text(instance_id)),
                ("event".into(), OrchestrationValue::text("approve")),
                ("event_id".into(), OrchestrationValue::text(event_id)),
            ])),
            execution: ExecutionProfile::Inline,
            timeout_ms: None,
            max_attempts: 1,
            required_capabilities: CapabilitySet::default(),
            metadata: BTreeMap::new(),
        }
    }

    fn context(run_id: &str) -> NodeContext {
        NodeContext {
            application_id: "fsm-consumer".into(),
            runtime_id: "thread".into(),
            flow_version: 1,
            tenant_id: "tenant-a".into(),
            run_id: run_id.into(),
            node_id: "fsm".into(),
            step_id: "step-1".into(),
            attempt: 1,
            input: OrchestrationValue::Map(BTreeMap::new()),
            state: RunState::new(OrchestrationValue::Null),
            metadata: Metadata::new(),
            capabilities: CapabilitySet::default(),
            budget: BudgetSnapshot::new(10, 1024),
            trace: TraceContext {
                trace_id: "trace-fsm".into(),
                span_id: "span-fsm".into(),
                parent_span_id: None,
            },
            deadline_unix_ms: None,
        }
    }

    async fn setup() -> (
        Arc<parrot_actor::thread::ThreadActorSystem>,
        parrot_actor::thread::ThreadActorRef<FsmServiceActor>,
    ) {
        let registry = FsmEngineRegistry::new();
        registry.register(engine());
        registry.register(Arc::new(
            temporal_machine("windows").build_engine().unwrap(),
        ));
        let service = FsmServiceActor::new(registry);
        let system = ThreadActorSystem::shared(Default::default());
        let actor = system
            .spawn_at(service, "/user/parrot-fsm", None, Default::default())
            .await
            .expect("spawn FSM service actor");
        (system, actor)
    }

    async fn create(client: &RemoteFsmClient, instance_id: &str) {
        let snapshot = client
            .create_json(instance_id, None, ContextMap::new())
            .expect("create FSM instance");
        assert_eq!(snapshot["current_state"], "Pending");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn temporal_actor_load_and_cas() {
        let (system, actor) = setup().await;
        let wire = Arc::new(ActorWire {
            actor,
            runtime: tokio::runtime::Handle::current(),
        });
        let definition = temporal_machine("windows").build_compiled().unwrap();
        for datum in [false, true] {
            let client = RemoteFsmClient::new(
                "parrot://local/user/parrot-fsm",
                "windows",
                datum,
                wire.clone(),
            );
            let backend = Arc::new(DynEngineBackend::new(Arc::new(client)));
            let store =
                FsmTemporalStateBridge::new(backend, "windows", definition.definition_version());
            let mut ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
            let key = if datum { "risk:datum" } else { "risk:json" };
            assert_eq!(store.load(key, &ctx).await.unwrap(), None);
            let next = TemporalState {
                sequence: 1,
                count: 5,
                last_event_at: None,
            };
            assert!(store
                .compare_and_set(key, 0, next.clone(), &ctx)
                .await
                .unwrap());
            assert_eq!(store.load(key, &ctx).await.unwrap(), Some(next.clone()));
            assert!(store
                .reconcile_compare_and_set(key, 0, &next, &ctx)
                .await
                .unwrap());
            assert!(store
                .compare_and_set(key, 0, next.clone(), &ctx)
                .await
                .unwrap());
            ctx.idempotency_key = Some("conflict".into());
            assert!(!store
                .compare_and_set(key, 0, next.clone(), &ctx)
                .await
                .unwrap());
            assert!(!store
                .reconcile_compare_and_set(key, 0, &next, &ctx)
                .await
                .unwrap());
            ctx.idempotency_key = Some("update".into());
            let update = TemporalState {
                sequence: 2,
                count: 6,
                last_event_at: Some(i64::MAX as u64),
            };
            assert!(store
                .compare_and_set(key, 1, update.clone(), &ctx)
                .await
                .unwrap());
            assert_eq!(store.load(key, &ctx).await.unwrap(), Some(update));
        }
        system.shutdown_internal().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn temporal_actor_lost_receipt_never_refires_during_lookup() {
        struct LoseReply {
            wire: ActorWire,
            fired: AtomicUsize,
        }
        impl FsmWireTransport for LoseReply {
            fn send_wire(
                &self,
                uri: &str,
                kind: &str,
                payload: Vec<u8>,
                trace: Option<&str>,
            ) -> Result<WireReply, WireError> {
                let response = self.wire.send_wire(uri, kind, payload, trace)?;
                if kind.starts_with(parrot_fsm_actor::TYPE_FIRE) {
                    self.fired.fetch_add(1, Ordering::SeqCst);
                    return Err(WireError::new(500, "fixture", true, "lost reply"));
                }
                Ok(response)
            }
        }
        let (system, actor) = setup().await;
        let wire = Arc::new(LoseReply {
            wire: ActorWire {
                actor,
                runtime: tokio::runtime::Handle::current(),
            },
            fired: AtomicUsize::new(0),
        });
        let definition = temporal_machine("windows").build_compiled().unwrap();
        for (index, datum) in [false, true].into_iter().enumerate() {
            let client = RemoteFsmClient::new(
                "parrot://local/user/parrot-fsm",
                "windows",
                datum,
                wire.clone(),
            );
            let backend = Arc::new(DynEngineBackend::new(Arc::new(client)));
            let store =
                FsmTemporalStateBridge::new(backend, "windows", definition.definition_version());
            let mut ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
            let key = if datum { "datum" } else { "json" };
            let mut next = TemporalState {
                sequence: 1,
                count: 2,
                last_event_at: None,
            };
            assert!(
                matches!(store.compare_and_set(key, 0, next.clone(), &ctx).await,
                Err(DecisionError::OutcomeUnknown { operation_id, .. }) if operation_id == ctx.idempotency_key)
            );
            ctx.deadline_unix_ms = Some(1);
            assert!(store
                .reconcile_compare_and_set(key, 0, &next, &ctx)
                .await
                .unwrap());
            next.count += 1;
            assert!(matches!(
                store.reconcile_compare_and_set(key, 0, &next, &ctx).await,
                Err(DecisionError::OutcomeUnknown { .. })
            ));
            ctx.deadline_unix_ms = None;
            assert!(matches!(
                store.compare_and_set(key, 0, next, &ctx).await,
                Err(DecisionError::OutcomeUnknown { .. })
            ));
            assert_eq!(wire.fired.load(Ordering::SeqCst), index + 1);
        }
        system.shutdown_internal().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn temporal_actor_abort_before_creation() {
        abort_temporal_at(parrot_fsm_actor::TYPE_GET, false, 0).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn temporal_actor_abort_after_creation() {
        abort_temporal_at(parrot_fsm_actor::TYPE_CREATE, true, 1).await;
    }

    async fn abort_temporal_at(pause_after: &'static str, datum: bool, expected_creates: usize) {
        use std::sync::{mpsc, Mutex};
        use std::time::Duration;
        use tokio::sync::Notify;

        struct PausedWire {
            wire: ActorWire,
            pause_after: &'static str,
            paused: Arc<Notify>,
            resume: Mutex<mpsc::Receiver<()>>,
            done: Arc<Notify>,
            creates: Arc<AtomicUsize>,
            fires: Arc<AtomicUsize>,
        }
        impl Drop for PausedWire {
            fn drop(&mut self) {
                self.done.notify_one();
            }
        }
        impl FsmWireTransport for PausedWire {
            fn send_wire(
                &self,
                uri: &str,
                kind: &str,
                payload: Vec<u8>,
                trace: Option<&str>,
            ) -> Result<WireReply, WireError> {
                if kind.starts_with(parrot_fsm_actor::TYPE_CREATE) {
                    self.creates.fetch_add(1, Ordering::SeqCst);
                }
                if kind.starts_with(parrot_fsm_actor::TYPE_FIRE) {
                    self.fires.fetch_add(1, Ordering::SeqCst);
                }
                let result = self.wire.send_wire(uri, kind, payload, trace);
                if kind.starts_with(self.pause_after) {
                    self.paused.notify_one();
                    self.resume
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                }
                result
            }
        }
        let (system, actor) = setup().await;
        let paused = Arc::new(Notify::new());
        let done = Arc::new(Notify::new());
        let creates = Arc::new(AtomicUsize::new(0));
        let fires = Arc::new(AtomicUsize::new(0));
        let (resume, receiver) = mpsc::channel();
        let wire = Arc::new(PausedWire {
            wire: ActorWire {
                actor,
                runtime: tokio::runtime::Handle::current(),
            },
            pause_after,
            paused: paused.clone(),
            resume: Mutex::new(receiver),
            done: done.clone(),
            creates: creates.clone(),
            fires: fires.clone(),
        });
        let client = RemoteFsmClient::new("parrot://local/user/parrot-fsm", "windows", datum, wire);
        let backend = Arc::new(DynEngineBackend::new(Arc::new(client)));
        let definition = temporal_machine("windows").build_compiled().unwrap();
        let store =
            FsmTemporalStateBridge::new(backend, "windows", definition.definition_version());
        let worker = tokio::spawn(async move {
            let ctx = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
            let next = TemporalState {
                sequence: 1,
                count: 1,
                last_event_at: None,
            };
            store.compare_and_set("risk", 0, next, &ctx).await
        });
        tokio::time::timeout(Duration::from_secs(10), paused.notified())
            .await
            .unwrap();
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), done.notified())
            .await
            .unwrap();
        system.shutdown_internal().await.unwrap();
        assert_eq!(
            creates.load(Ordering::SeqCst),
            expected_creates,
            "created after drop"
        );
        assert_eq!(fires.load(Ordering::SeqCst), 0, "fired after drop");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn temporal_actor_one_winner_per_tenant_and_key() {
        let (system, actor) = setup().await;
        let wire = Arc::new(ActorWire {
            actor,
            runtime: tokio::runtime::Handle::current(),
        });
        let definition = temporal_machine("windows").build_compiled().unwrap();
        let store = |datum| {
            let client = RemoteFsmClient::new(
                "parrot://local/user/parrot-fsm",
                "windows",
                datum,
                wire.clone(),
            );
            FsmTemporalStateBridge::new(
                Arc::new(DynEngineBackend::new(Arc::new(client))),
                "windows",
                definition.definition_version(),
            )
        };
        let (json, datum) = (store(false), store(true));
        let mut a = ProbabilityRequestContext::for_policy("risk", "v1", None, 1);
        a.tenant_id = "a:b".into();
        let mut b = a.clone();
        b.idempotency_key = Some("second".into());
        let state = TemporalState {
            sequence: 1,
            count: 1,
            last_event_at: None,
        };
        let (one, two) = tokio::join!(
            json.compare_and_set("c", 0, state.clone(), &a),
            datum.compare_and_set("c", 0, state.clone(), &b),
        );
        assert_ne!(one.unwrap(), two.unwrap());
        assert_eq!(datum.load("c", &a).await.unwrap(), Some(state.clone()));
        a.tenant_id = "a".into();
        assert_eq!(json.load("b:c", &a).await.unwrap(), None);
        assert!(json.compare_and_set("b:c", 0, state, &a).await.unwrap());
        let missing =
            RemoteFsmClient::new("parrot://local/user/parrot-fsm", "missing", false, wire);
        assert!(missing.get_json("c").is_err());
        system.shutdown_internal().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn orchestration_node_reaches_real_thread_actor_over_json_and_datum() {
        let (system, actor) = setup().await;
        let wire: Arc<dyn FsmWireTransport> = Arc::new(ActorWire {
            actor,
            runtime: tokio::runtime::Handle::current(),
        });

        let json_client = RemoteFsmClient::new(
            "parrot://local/user/parrot-fsm",
            "orders",
            false,
            wire.clone(),
        );
        create(&json_client, "json-instance").await;
        let json_backend = Arc::new(DynEngineBackend::new(Arc::new(json_client))) as Arc<_>;
        let json_result = FsmNode::new(json_backend)
            .execute(
                &node("json-instance", "event-json"),
                context("json-instance"),
            )
            .await
            .expect("JSON orchestration node");
        assert!(
            matches!(json_result, NodeOutcome::Completed { output: OrchestrationValue::Map(ref values), .. } if values.get("transitioned") == Some(&OrchestrationValue::Bool(true)))
        );

        let datum_client =
            RemoteFsmClient::new("parrot://local/user/parrot-fsm", "orders", true, wire);
        create(&datum_client, "datum-instance").await;
        let datum_backend = Arc::new(DynEngineBackend::new(Arc::new(datum_client))) as Arc<_>;
        let datum_result = FsmNode::new(datum_backend)
            .execute(
                &node("datum-instance", "event-datum"),
                context("datum-instance"),
            )
            .await
            .expect("+datum orchestration node");
        assert!(
            matches!(datum_result, NodeOutcome::Completed { output: OrchestrationValue::Map(ref values), .. } if values.get("to_state") == Some(&OrchestrationValue::Text("Approved".into())))
        );

        system
            .shutdown_internal()
            .await
            .expect("shutdown actor system");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remote_duplicate_event_is_idempotent_and_unknown_wire_errors_are_preserved() {
        let (system, actor) = setup().await;
        let wire: Arc<dyn FsmWireTransport> = Arc::new(ActorWire {
            actor: actor.clone(),
            runtime: tokio::runtime::Handle::current(),
        });
        let client = RemoteFsmClient::new("parrot://local/user/parrot-fsm", "orders", false, wire);
        create(&client, "duplicate-instance").await;
        let first = client
            .fire_json(
                "duplicate-instance",
                Some("same-event"),
                "approve",
                InputMap::new(),
                None,
                None,
                None,
                Some("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"),
            )
            .expect("first transition");
        let duplicate = client
            .fire_json(
                "duplicate-instance",
                Some("same-event"),
                "approve",
                InputMap::new(),
                None,
                Some(99),
                None,
                None,
            )
            .expect("duplicate transition");
        assert_eq!(first["transitioned"], duplicate["transitioned"]);
        assert_eq!(duplicate["duplicate"], true);

        let missing = client
            .fire_json(
                "missing-instance",
                None,
                "approve",
                InputMap::new(),
                None,
                None,
                None,
                None,
            )
            .expect_err("missing instance should fail");
        assert!(missing.to_string().contains("instance"));
        system
            .shutdown_internal()
            .await
            .expect("shutdown actor system");
    }
}
