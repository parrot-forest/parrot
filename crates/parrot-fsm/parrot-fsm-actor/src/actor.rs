use crate::registry::FsmEngineRegistry;
use crate::wire::{FsmWireCodec, WireError, WireQuotas, WireReply, CODE_DRAINING};
use parrot::thread::ThreadContext;
use parrot_api::actor::{Actor, ActorState, EmptyConfig};
use parrot_api::errors::ActorError;
use parrot_api::message::Message;
use parrot_api::trace::TraceContext;
use parrot_api::types::{ActorResult, BoxedFuture, BoxedMessage};
use parrot_fsm_core::prelude::*;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;
use tokio::task::AbortHandle;

/// Graceful drain coordinator for `/user/parrot-fsm` service actors.
#[derive(Default)]
pub struct DrainGate {
    draining: AtomicBool,
    inflight: AtomicUsize,
    notify: Notify,
}

impl DrainGate {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub fn try_enter(&self) -> Option<DrainGuard<'_>> {
        if self.draining.load(Ordering::Acquire) {
            return None;
        }
        self.inflight.fetch_add(1, Ordering::AcqRel);
        if self.draining.load(Ordering::Acquire) {
            if self.inflight.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.notify.notify_waiters();
            }
            return None;
        }
        Some(DrainGuard { gate: self })
    }

    pub async fn drain(&self) {
        self.draining.store(true, Ordering::Release);
        while self.inflight.load(Ordering::Acquire) > 0 {
            self.notify.notified().await;
        }
    }
}

pub struct DrainGuard<'a> {
    gate: &'a DrainGate,
}

impl Drop for DrainGuard<'_> {
    fn drop(&mut self) {
        if self.gate.inflight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.gate.notify.notify_waiters();
        }
    }
}

/// Wire 1.0 message accepted by `FsmServiceActor` (`/user/parrot-fsm`).
#[derive(Debug, Clone)]
pub struct FsmWireRequest {
    pub type_key: String,
    pub payload: Vec<u8>,
    pub trace_context: Option<TraceContext>,
}

impl Message for FsmWireRequest {
    type Result = Result<WireReply, WireError>;
}

/// Admin command to gracefully drain `FsmServiceActor`.
#[derive(Debug, Clone)]
pub struct FsmDrainRequest;

impl Message for FsmDrainRequest {
    type Result = ();
}

/// Mode A aggregated Parrot service actor hosting multiple FSM engines at `/user/parrot-fsm`.
///
/// Supports Wire 1.0 JSON + `+datum` dual protocol, fail-closed `allowed_machines` whitelist,
/// W3C `TraceContext` propagation, and graceful `DrainGate`.
pub struct FsmServiceActor {
    registry: FsmEngineRegistry,
    allowed_machines: Option<BTreeSet<String>>,
    quotas: WireQuotas,
    drain_gate: Arc<DrainGate>,
    state: ActorState,
}

impl FsmServiceActor {
    pub fn new(registry: FsmEngineRegistry) -> Self {
        Self {
            registry,
            allowed_machines: None,
            quotas: WireQuotas::default(),
            drain_gate: Arc::new(DrainGate::new()),
            state: ActorState::Starting,
        }
    }

    pub fn with_allowed_machines(mut self, allowed: BTreeSet<String>) -> Self {
        self.allowed_machines = Some(allowed);
        self
    }

    pub fn with_quotas(mut self, quotas: WireQuotas) -> Self {
        self.quotas = quotas;
        self
    }

    pub fn drain_gate(&self) -> Arc<DrainGate> {
        self.drain_gate.clone()
    }
}

impl Actor for FsmServiceActor {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn init<'a>(&'a mut self, _ctx: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        self.state = ActorState::Running;
        Box::pin(async { Ok(()) })
    }

    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        _ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        if msg.is::<FsmDrainRequest>() {
            let gate = self.drain_gate.clone();
            return Box::pin(async move {
                gate.drain().await;
                Ok(Box::new(()) as BoxedMessage)
            });
        }

        let req = match msg.downcast::<FsmWireRequest>() {
            Ok(r) => *r,
            Err(_) => {
                return Box::pin(async {
                    Err(ActorError::MessageHandlingError(
                        "FsmServiceActor only accepts FsmWireRequest or FsmDrainRequest".into(),
                    ))
                });
            }
        };

        let registry = self.registry.clone();
        let allowed = self.allowed_machines.clone();
        let quotas = self.quotas;
        let gate = self.drain_gate.clone();

        Box::pin(async move {
            let Some(_guard) = gate.try_enter() else {
                let err: Result<WireReply, WireError> = Err(WireError::new(
                    CODE_DRAINING,
                    "fsm.draining",
                    true,
                    "FSM service is draining",
                ));
                return Ok(Box::new(err) as BoxedMessage);
            };
            let traceparent = req.trace_context.as_ref().map(format_traceparent);
            let span = tracing::debug_span!(
                "parrot_fsm.wire_dispatch",
                type_key = %req.type_key,
                traceparent = traceparent.as_deref().unwrap_or("")
            );
            let type_key = req.type_key;
            let payload = req.payload;
            let result = tokio::task::spawn_blocking(move || {
                span.in_scope(|| {
                    FsmWireCodec::dispatch_with_trace(
                        &registry,
                        allowed.as_ref(),
                        quotas,
                        &type_key,
                        &payload,
                        traceparent.as_deref(),
                    )
                })
            })
            .await
            .map_err(|error| {
                ActorError::MessageHandlingError(format!("FSM Wire dispatch task failed: {error}"))
            })?;
            Ok(Box::new(result) as BoxedMessage)
        })
    }

    fn state(&self) -> ActorState {
        self.state
    }
}

/// Typed commands for Deployment Mode 1: `FsmInstanceActor<S, C>` (Actor-per-Instance).
pub enum FsmInstanceCmd<S: StateKey, C: FsmContext = ContextMap> {
    Create {
        context: C,
    },
    CreateFrom {
        state: S,
        context: C,
    },
    Get,
    Fire {
        event: String,
        event_id: Option<String>,
        input: InputMap,
        seed: Option<u64>,
    },
    Evaluate {
        event_id: Option<String>,
        input: InputMap,
    },
    HandleTimeout {
        expected_version: u64,
        expected_state: S,
    },
    Pause,
    Restore,
    Reopen {
        target_state: S,
        reason: String,
    },
    StepDistribution {
        state: S,
        event: String,
        input: InputMap,
        budget: ExactInferenceBudget,
    },
    Simulate {
        initial_state: S,
        plan: SimulationPlan,
        config: SimulationConfig,
    },
}

/// Unified response enum from `FsmInstanceActor<S, C>`.
#[allow(clippy::large_enum_variant)]
pub enum FsmInstanceReply<S: StateKey, C: FsmContext = ContextMap> {
    Snapshot(Option<InstanceSnapshot<S, C>>),
    Transition(TransitionResult<S>),
    Distribution(StepDistribution<S>),
    Simulation(SimulationReport<S>),
}

impl<S: StateKey, C: FsmContext> Message for FsmInstanceCmd<S, C> {
    type Result = Result<FsmInstanceReply<S, C>, FsmError>;
}

/// Deployment Mode 1: Actor-per-Instance hosting one FSM instance with mailbox serialization
/// and automatic deadline timer scheduling & cancellation (TECH_DESIGN_11 §7.1).
pub struct FsmInstanceActor<S: StateKey, C: FsmContext = ContextMap> {
    engine: Arc<StateMachineEngine<S, C>>,
    instance_id: String,
    state: ActorState,
    auto_schedule_timeouts: bool,
    pending_timer: Option<AbortHandle>,
}

impl<S: StateKey, C: FsmContext> Drop for FsmInstanceActor<S, C> {
    fn drop(&mut self) {
        if let Some(h) = self.pending_timer.take() {
            h.abort();
        }
    }
}

impl<S: StateKey, C: FsmContext> FsmInstanceActor<S, C> {
    pub fn new(engine: Arc<StateMachineEngine<S, C>>, instance_id: impl Into<String>) -> Self {
        Self {
            engine,
            instance_id: instance_id.into(),
            state: ActorState::Starting,
            auto_schedule_timeouts: true,
            pending_timer: None,
        }
    }

    pub fn with_auto_timeouts(mut self, enabled: bool) -> Self {
        self.auto_schedule_timeouts = enabled;
        self
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    fn cancel_timer(&mut self) {
        if let Some(h) = self.pending_timer.take() {
            h.abort();
        }
    }

    fn sync_timeout_timer(&mut self, ctx: &ThreadContext<Self>) {
        self.cancel_timer();
        if !self.auto_schedule_timeouts {
            return;
        }
        let Ok(Some(snap)) = self.engine.get_instance(&self.instance_id) else {
            return;
        };
        if !snap.is_running() {
            return;
        }
        let Some(deadline_ms) = snap.deadline_ms else {
            return;
        };
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let delay_ms = deadline_ms.saturating_sub(now_ms);
        let self_ref = ctx.get_self_ref();
        let expected_version = snap.version;
        let expected_state = snap.current_state;
        let handle = tokio::spawn(async move {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            let _ = self_ref
                .send(Box::new(FsmInstanceCmd::<S, C>::HandleTimeout {
                    expected_version,
                    expected_state,
                }))
                .await;
        });
        self.pending_timer = Some(handle.abort_handle());
    }
}

impl<S: StateKey, C: FsmContext> Actor for FsmInstanceActor<S, C> {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;

    fn init<'a>(&'a mut self, _ctx: &'a mut Self::Context) -> BoxedFuture<'a, ActorResult<()>> {
        self.state = ActorState::Running;
        Box::pin(async { Ok(()) })
    }

    fn receive_message<'a>(
        &'a mut self,
        msg: BoxedMessage,
        ctx: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        let cmd = match msg.downcast::<FsmInstanceCmd<S, C>>() {
            Ok(c) => *c,
            Err(_) => {
                return Box::pin(async {
                    Err(ActorError::MessageHandlingError(
                        "FsmInstanceActor received unsupported message type".into(),
                    ))
                });
            }
        };
        let engine = self.engine.clone();
        let id = self.instance_id.clone();

        let should_resync_timer = matches!(
            cmd,
            FsmInstanceCmd::Create { .. }
                | FsmInstanceCmd::CreateFrom { .. }
                | FsmInstanceCmd::Fire { .. }
                | FsmInstanceCmd::Evaluate { .. }
                | FsmInstanceCmd::HandleTimeout { .. }
                | FsmInstanceCmd::Pause
                | FsmInstanceCmd::Restore
                | FsmInstanceCmd::Reopen { .. }
        );

        let reply: Result<FsmInstanceReply<S, C>, FsmError> = match cmd {
            FsmInstanceCmd::Create { context } => engine
                .create(&id, context)
                .map(|s| FsmInstanceReply::Snapshot(Some(s))),
            FsmInstanceCmd::CreateFrom { state, context } => engine
                .create_from(&id, state, context)
                .map(|s| FsmInstanceReply::Snapshot(Some(s))),
            FsmInstanceCmd::Get => engine.get_instance(&id).map(FsmInstanceReply::Snapshot),
            FsmInstanceCmd::Fire {
                event,
                event_id,
                input,
                seed,
            } => {
                let mut req = FireRequest::new(event).with_input(input);
                if let Some(eid) = event_id {
                    req = req.with_event_id(eid);
                }
                if let Some(s) = seed {
                    req = req.with_seed(s);
                }
                engine
                    .fire_with_options(&id, req)
                    .map(FsmInstanceReply::Transition)
            }
            FsmInstanceCmd::Evaluate { event_id, input } => engine
                .evaluate(&id, event_id.as_deref(), input)
                .map(FsmInstanceReply::Transition),
            FsmInstanceCmd::HandleTimeout {
                expected_version,
                expected_state,
            } => engine
                .handle_timeout(&id, expected_version, &expected_state)
                .map(FsmInstanceReply::Transition),
            FsmInstanceCmd::Pause => engine
                .pause(&id)
                .map(|s| FsmInstanceReply::Snapshot(Some(s))),
            FsmInstanceCmd::Restore => engine.restore(&id).map(FsmInstanceReply::Snapshot),
            FsmInstanceCmd::Reopen {
                target_state,
                reason,
            } => engine
                .reopen(&id, target_state, &reason)
                .map(|s| FsmInstanceReply::Snapshot(Some(s))),
            FsmInstanceCmd::StepDistribution {
                state,
                event,
                input,
                budget,
            } => match engine.get_instance(&id) {
                Ok(Some(snap)) => engine
                    .step_distribution(&state, &event, &snap.context, &input, budget)
                    .map(FsmInstanceReply::Distribution),
                Ok(None) => Err(FsmError::InstanceNotFound(id.clone())),
                Err(e) => Err(e),
            },
            FsmInstanceCmd::Simulate {
                initial_state,
                plan,
                config,
            } => match engine.get_instance(&id) {
                Ok(Some(snap)) => engine
                    .simulate(&initial_state, &plan, &snap.context, config)
                    .map(FsmInstanceReply::Simulation),
                Ok(None) => Err(FsmError::InstanceNotFound(id.clone())),
                Err(e) => Err(e),
            },
        };

        if should_resync_timer {
            self.sync_timeout_timer(ctx);
        }

        Box::pin(async move { Ok(Box::new(reply) as BoxedMessage) })
    }

    fn state(&self) -> ActorState {
        self.state
    }
}

fn format_traceparent(tc: &TraceContext) -> String {
    fn hex(bytes: &[u8]) -> String {
        const H: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(bytes.len() * 2);
        for &b in bytes {
            s.push(H[(b >> 4) as usize] as char);
            s.push(H[(b & 0x0f) as usize] as char);
        }
        s
    }
    format!("00-{}-{}-01", hex(&tc.trace_id()), hex(&tc.span_id()))
}
