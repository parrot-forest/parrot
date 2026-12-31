use crate::{
    CapabilityHandle, CapabilityPayload, CapabilityRegistry, Datum, Error, HandleKind, Mode,
    Number, Result,
};
use parrot_scheme_rust::{Error as VmError, ErrorKind, HostOutcome, NativeFunction, NativeLibrary};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// Capability mask controlling which `(parrot actor)` primitives a Scheme VM/Actor may call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActorCapabilityMask(u32);

impl ActorCapabilityMask {
    pub const NONE: Self = Self(0);
    pub const MESSAGE_READ: Self = Self(1 << 0);
    pub const TELL: Self = Self(1 << 1);
    pub const ASK: Self = Self(1 << 2);
    pub const REPLY: Self = Self(1 << 3);
    pub const LOOKUP: Self = Self(1 << 4);
    pub const SPAWN_STOP: Self = Self(1 << 5);
    pub const WATCH: Self = Self(1 << 6);
    pub const SCHEDULE: Self = Self(1 << 7);
    pub const RECEPTIONIST: Self = Self(1 << 8);
    pub const PARROT_REMOTE: Self = Self(1 << 9);
    pub const COMPONENT_CALL: Self = Self(1 << 10);

    pub const FULL: Self = Self(0x7ff);
    pub const DEFAULT_BRIDGE: Self =
        Self(Self::MESSAGE_READ.0 | Self::TELL.0 | Self::ASK.0 | Self::COMPONENT_CALL.0);

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn contains(self, required: Self) -> bool {
        (self.0 & required.0) == required.0
    }

    pub const fn bits(self) -> u32 {
        self.0
    }
}

impl Default for ActorCapabilityMask {
    fn default() -> Self {
        Self::FULL
    }
}

/// Asynchronous operation emitted by a Scheme primitive and resolved by the host driver.
#[derive(Debug)]
pub enum ActorCommand {
    ComponentCall {
        key: String,
        body: Datum,
    },
    Tell {
        target: String,
        body: Datum,
    },
    Ask {
        target: String,
        body: Datum,
        timeout: Duration,
    },
    Forward {
        target: String,
        body: Datum,
        reply_to: Option<String>,
    },
    Lookup {
        path: String,
    },
    Spawn {
        name: String,
        source: String,
    },
    Stop {
        target: String,
    },
    Watch {
        target: String,
    },
    ScheduleOnce {
        delay: Duration,
        target: String,
        body: Datum,
    },
    SchedulePeriodic {
        initial_delay: Duration,
        interval: Duration,
        target: String,
        body: Datum,
    },
    ScheduleCancel {
        timer_id: String,
    },
    ReceptionistRegister {
        service_key: String,
        actor_path: String,
    },
    ReceptionistFind {
        service_key: String,
    },
    ParrotLookup {
        uri: String,
    },
    ParrotTell {
        uri: String,
        body: Datum,
    },
    ParrotAsk {
        uri: String,
        body: Datum,
        timeout: Duration,
    },
    ParrotDeliver {
        uri: String,
        payload: Vec<u8>,
        content_type: String,
    },
}

/// Pluggable backend for resident `SchemeActor` & full `(parrot actor)` execution.
pub trait ActorHostBackend: Send + Sync + 'static {
    /// Reserve direct local paths so a denied or inactive managed instance
    /// cannot accidentally fall back to a different registered handler.
    fn owns_local_path(&self, _path: &str) -> bool {
        false
    }

    fn handle_command(
        &self,
        actor_path: &str,
        command: ActorCommand,
    ) -> Pin<Box<dyn Future<Output = Result<Datum>> + Send + '_>>;
}

type DatumHandler = Arc<dyn Fn(Datum) -> Result<Datum> + Send + Sync>;

/// In-process simulation for tests and standalone examples. Spawn echoes
/// messages, Watch tests existence and scheduling fires immediately. Production
/// lifecycle and timer commands require a real control host.
#[derive(Default)]
pub struct LocalActorBackend {
    actors: Mutex<BTreeMap<String, DatumHandler>>,
    receptionist: Mutex<BTreeMap<String, Vec<String>>>,
    timers: Mutex<BTreeMap<String, bool>>,
    remote_handlers: Mutex<BTreeMap<String, DatumHandler>>,
    delivered: Mutex<Vec<(String, String, Vec<u8>)>>,
}

impl LocalActorBackend {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register_actor(
        &self,
        path: impl Into<String>,
        handler: impl Fn(Datum) -> Result<Datum> + Send + Sync + 'static,
    ) {
        self.actors
            .lock()
            .unwrap()
            .insert(path.into(), Arc::new(handler));
    }

    pub fn register_remote(
        &self,
        uri: impl Into<String>,
        handler: impl Fn(Datum) -> Result<Datum> + Send + Sync + 'static,
    ) {
        self.remote_handlers
            .lock()
            .unwrap()
            .insert(uri.into(), Arc::new(handler));
    }

    pub fn delivered_messages(&self) -> Vec<(String, String, Vec<u8>)> {
        self.delivered.lock().unwrap().clone()
    }
}

impl ActorHostBackend for LocalActorBackend {
    fn handle_command(
        &self,
        _actor_path: &str,
        command: ActorCommand,
    ) -> Pin<Box<dyn Future<Output = Result<Datum>> + Send + '_>> {
        Box::pin(async move {
            match command {
                ActorCommand::ComponentCall { key, body }
                | ActorCommand::Ask {
                    target: key, body, ..
                } => {
                    let handler = self.actors.lock().unwrap().get(&key).cloned();
                    match handler {
                        Some(f) => f(body),
                        None => Err(Error::Denied),
                    }
                }
                ActorCommand::Tell { target, body }
                | ActorCommand::Forward { target, body, .. } => {
                    let handler = self.actors.lock().unwrap().get(&target).cloned();
                    match handler {
                        Some(f) => {
                            let _ = f(body)?;
                            Ok(Datum::Boolean(true))
                        }
                        None => Err(Error::Denied),
                    }
                }
                ActorCommand::Lookup { path } => {
                    if self.actors.lock().unwrap().contains_key(&path) {
                        Ok(Datum::String(path))
                    } else {
                        Ok(Datum::Boolean(false))
                    }
                }
                ActorCommand::Spawn { name, .. } => {
                    let path = if name.starts_with('/') {
                        name
                    } else {
                        format!("/user/{name}")
                    };
                    self.actors
                        .lock()
                        .unwrap()
                        .entry(path.clone())
                        .or_insert_with(|| Arc::new(Ok));
                    Ok(Datum::String(path))
                }
                ActorCommand::Stop { target } => {
                    let removed = self.actors.lock().unwrap().remove(&target).is_some();
                    Ok(Datum::Boolean(removed))
                }
                ActorCommand::Watch { target } => {
                    let exists = self.actors.lock().unwrap().contains_key(&target);
                    Ok(Datum::Boolean(exists))
                }
                ActorCommand::ScheduleOnce { target, body, .. }
                | ActorCommand::SchedulePeriodic { target, body, .. } => {
                    let mut timers = self.timers.lock().unwrap();
                    let id = format!("timer-{}", timers.len() + 1);
                    timers.insert(id.clone(), true);
                    drop(timers);
                    if let Some(f) = self.actors.lock().unwrap().get(&target).cloned() {
                        let _ = f(body);
                    }
                    Ok(Datum::String(id))
                }
                ActorCommand::ScheduleCancel { timer_id } => {
                    let mut timers = self.timers.lock().unwrap();
                    let cancelled = timers.remove(&timer_id).unwrap_or(false);
                    Ok(Datum::Boolean(cancelled))
                }
                ActorCommand::ReceptionistRegister {
                    service_key,
                    actor_path,
                } => {
                    let mut map = self.receptionist.lock().unwrap();
                    let list = map.entry(service_key).or_default();
                    if !list.contains(&actor_path) {
                        list.push(actor_path);
                    }
                    Ok(Datum::Boolean(true))
                }
                ActorCommand::ReceptionistFind { service_key } => {
                    let list = self
                        .receptionist
                        .lock()
                        .unwrap()
                        .get(&service_key)
                        .cloned()
                        .unwrap_or_default();
                    Ok(Datum::List(
                        list.into_iter().map(Datum::String).collect(),
                        None,
                    ))
                }
                ActorCommand::ParrotLookup { uri } => {
                    if !uri.starts_with("parrot://") {
                        return Err(Error::InvalidKey);
                    }
                    if self.remote_handlers.lock().unwrap().contains_key(&uri) {
                        Ok(Datum::String(uri))
                    } else {
                        Ok(Datum::Boolean(false))
                    }
                }
                ActorCommand::ParrotTell { uri, body } => {
                    if !uri.starts_with("parrot://") {
                        return Err(Error::InvalidKey);
                    }
                    let handler = self.remote_handlers.lock().unwrap().get(&uri).cloned();
                    match handler {
                        Some(f) => {
                            let _ = f(body)?;
                            Ok(Datum::Boolean(true))
                        }
                        None => Err(Error::Denied),
                    }
                }
                ActorCommand::ParrotAsk { uri, body, .. } => {
                    if !uri.starts_with("parrot://") {
                        return Err(Error::InvalidKey);
                    }
                    let handler = self.remote_handlers.lock().unwrap().get(&uri).cloned();
                    match handler {
                        Some(f) => f(body),
                        None => Err(Error::Denied),
                    }
                }
                ActorCommand::ParrotDeliver {
                    uri,
                    payload,
                    content_type,
                } => {
                    if !uri.starts_with("parrot://") {
                        return Err(Error::InvalidKey);
                    }
                    self.delivered
                        .lock()
                        .unwrap()
                        .push((uri, content_type, payload));
                    Ok(Datum::Boolean(true))
                }
            }
        })
    }
}

/// Active synchronous slice bridge installed in TLS only while `vm.run_slice(...)` runs.
pub(crate) struct ActiveSliceContext {
    pub(crate) self_path: String,
    pub(crate) input: Datum,
    pub(crate) sender: Option<String>,
    pub(crate) reply_to: Option<String>,
    pub(crate) trace_id: Option<String>,
    pub(crate) capabilities: ActorCapabilityMask,
    pub(crate) deadline: Instant,
    pub(crate) explicit_reply: Option<Datum>,
    pub(crate) registry: CapabilityRegistry,
    pub(crate) pending_tx: tokio::sync::mpsc::Sender<PendingCommand>,
    pub(crate) counters: Option<crate::metrics::Counters>,
}

pub(crate) struct PendingCommand {
    pub(crate) command: ActorCommand,
    #[allow(dead_code)]
    pub(crate) legacy_mode: Option<Mode>,
    pub(crate) token: parrot_scheme_rust::PendingToken,
    pub(crate) slot: Option<crate::metrics::Slot>,
}

thread_local! {
    static ACTIVE_SLICE: RefCell<Option<ActiveSliceContext>> = const { RefCell::new(None) };
}

/// RAII guard installing `ActiveSliceContext` on the current OS thread for the exact duration
/// of one synchronous `vm.run_slice(...)` step (never held across `.await`, 100% safe Rust).
pub(crate) struct SliceGuard<'a> {
    slot: &'a mut Option<ActiveSliceContext>,
    prev: Option<ActiveSliceContext>,
}

impl<'a> SliceGuard<'a> {
    pub(crate) fn enter(slot: &'a mut Option<ActiveSliceContext>) -> Self {
        let current = slot.take();
        let prev = ACTIVE_SLICE.with(|cell| cell.borrow_mut().replace(current.expect("slice ctx")));
        Self { slot, prev }
    }
}

impl Drop for SliceGuard<'_> {
    fn drop(&mut self) {
        let returned = ACTIVE_SLICE.with(|cell| {
            let mut borrow = cell.borrow_mut();
            let cur = borrow.take();
            *borrow = self.prev.take();
            cur
        });
        *self.slot = returned;
    }
}

fn with_active<R>(
    f: impl FnOnce(&mut ActiveSliceContext) -> parrot_scheme_rust::Result<R>,
) -> parrot_scheme_rust::Result<R> {
    ACTIVE_SLICE.with(|cell| {
        let mut borrow = cell.borrow_mut();
        let active = borrow.as_mut().ok_or_else(|| {
            VmError::new(
                ErrorKind::State,
                "parrot actor primitive called outside active host execution slice",
            )
        })?;
        f(active)
    })
}

fn require_cap(
    active: &ActiveSliceContext,
    cap: ActorCapabilityMask,
    op: &str,
) -> parrot_scheme_rust::Result<()> {
    if active.capabilities.contains(cap) {
        Ok(())
    } else {
        Err(VmError::new(
            ErrorKind::Restriction,
            format!("security:capability-denied: {op} requires capability {cap:?}"),
        ))
    }
}

fn resolve_actor_target_arg(
    ctx: &parrot_scheme_rust::NativeContext<'_>,
    active: &ActiveSliceContext,
    arg: &parrot_scheme_rust::Root,
) -> parrot_scheme_rust::Result<String> {
    if let Ok(href) = ctx.export_reference(arg) {
        let handle =
            CapabilityHandle::from_host_reference(&href, HandleKind::Actor).map_err(|_| {
                VmError::new(ErrorKind::Type, "expected opaque actor capability handle")
            })?;
        return match active.registry.resolve(handle, HandleKind::Actor) {
            Ok(CapabilityPayload::ActorPath(path)) => Ok(path.clone()),
            _ => Err(VmError::new(
                ErrorKind::Host,
                "revoked or foreign actor capability handle",
            )),
        };
    }
    let Datum::String(raw) = ctx.export(arg)? else {
        return Err(VmError::new(
            ErrorKind::Type,
            "expected actor handle or path string",
        ));
    };
    resolve_actor_target(active, &raw)
}

fn resolve_actor_target(
    active: &ActiveSliceContext,
    raw: &str,
) -> parrot_scheme_rust::Result<String> {
    if raw.starts_with("cap:") {
        let handle = CapabilityHandle::decode(raw)
            .map_err(|_| VmError::new(ErrorKind::Type, "invalid actor capability handle"))?;
        match active.registry.resolve(handle, HandleKind::Actor) {
            Ok(CapabilityPayload::ActorPath(path)) => Ok(path.clone()),
            _ => Err(VmError::new(
                ErrorKind::Host,
                "revoked or foreign actor capability handle",
            )),
        }
    } else {
        Ok(raw.to_string())
    }
}

fn as_timeout_ms(datum: &Datum) -> parrot_scheme_rust::Result<Duration> {
    match datum {
        Datum::Number(n) => {
            let ms = n
                .as_integer()
                .ok()
                .and_then(|i| u64::try_from(i).ok())
                .ok_or_else(|| VmError::new(ErrorKind::Type, "expected non-negative timeout ms"))?;
            Ok(Duration::from_millis(ms.max(1)))
        }
        _ => Err(VmError::new(
            ErrorKind::Type,
            "expected timeout in milliseconds",
        )),
    }
}

fn enqueue_async(
    ctx: &mut parrot_scheme_rust::NativeContext<'_>,
    active: &ActiveSliceContext,
    command: ActorCommand,
    legacy_mode: Option<Mode>,
    timeout_override: Option<Duration>,
) -> parrot_scheme_rust::Result<HostOutcome> {
    let mut left = active
        .deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| VmError::new(ErrorKind::HostTimeout, "deadline"))?;
    if let Some(t) = timeout_override {
        left = left.min(t);
    }
    let token = ctx.pending(left, || Ok(()), || Ok(()))?;
    let slot = active.counters.as_ref().map(|c| c.slot());
    active
        .pending_tx
        .try_send(PendingCommand {
            command,
            legacy_mode,
            token: token.clone(),
            slot,
        })
        .map_err(|_| VmError::new(ErrorKind::Host, "bridge queue full or closed"))?;
    Ok(HostOutcome::Pending(token))
}

/// Build the immutable, template-freezable `(parrot actor (1))` native library with all 23 primitives
/// (plus the `request` compatibility alias and `actor-capabilities`).
pub fn build_parrot_actor_library() -> parrot_scheme_rust::Result<NativeLibrary> {
    let mut fns = BTreeMap::<String, NativeFunction>::new();

    // 1. request, current-message, message, message-payload
    let msg_fn = || {
        NativeFunction::new(0, 0, |ctx, _| {
            let input = with_active(|a| {
                require_cap(a, ActorCapabilityMask::MESSAGE_READ, "current-message")?;
                Ok(a.input.clone())
            })?;
            Ok(vec![ctx.import(&input)?])
        })
    };
    fns.insert("request".into(), msg_fn()?);
    fns.insert("current-message".into(), msg_fn()?);
    fns.insert("message".into(), msg_fn()?);
    fns.insert("message-payload".into(), msg_fn()?);

    // message-type-key
    fns.insert(
        "message-type-key".into(),
        NativeFunction::new(0, 0, |ctx, _| {
            let v = with_active(|a| {
                require_cap(a, ActorCapabilityMask::MESSAGE_READ, "message-type-key")?;
                Ok(Datum::String("bin:parrot.scheme.Datum#v1+datum".into()))
            })?;
            Ok(vec![ctx.import(&v)?])
        })?,
    );

    // 3. message-sender
    fns.insert(
        "message-sender".into(),
        NativeFunction::new(0, 0, |ctx, _| {
            let v = with_active(|a| {
                require_cap(a, ActorCapabilityMask::MESSAGE_READ, "message-sender")?;
                Ok(a.sender
                    .clone()
                    .map(Datum::String)
                    .unwrap_or(Datum::Boolean(false)))
            })?;
            Ok(vec![ctx.import(&v)?])
        })?,
    );

    // 4. message-reply-to
    fns.insert(
        "message-reply-to".into(),
        NativeFunction::new(0, 0, |ctx, _| {
            let v = with_active(|a| {
                require_cap(a, ActorCapabilityMask::MESSAGE_READ, "message-reply-to")?;
                Ok(a.reply_to
                    .clone()
                    .map(Datum::String)
                    .unwrap_or(Datum::Boolean(false)))
            })?;
            Ok(vec![ctx.import(&v)?])
        })?,
    );

    // 5. actor-self (returns genuinely opaque, unforgeable HostType<CapabilityHandle>!)
    fns.insert(
        "actor-self".into(),
        NativeFunction::new(0, 0, |ctx, _| {
            let href = with_active(|a| {
                require_cap(a, ActorCapabilityMask::MESSAGE_READ, "actor-self")?;
                let handle = a
                    .registry
                    .register(
                        HandleKind::Actor,
                        CapabilityPayload::ActorPath(a.self_path.clone()),
                    )
                    .map_err(|_| VmError::new(ErrorKind::Resource, "capability registry full"))?;
                handle.into_host_reference()
            })?;
            Ok(vec![ctx.import_reference(href)?])
        })?,
    );

    // actor-handle?, timer-handle?, actor-path, actor-local?
    fns.insert(
        "actor-handle?".into(),
        NativeFunction::new(1, 1, |ctx, args| {
            let is_actor = ctx
                .export_reference(&args[0])
                .ok()
                .is_some_and(|h| crate::capability::actor_host_type().accepts(&h));
            Ok(vec![ctx.import(&Datum::Boolean(is_actor))?])
        })?,
    );
    fns.insert(
        "timer-handle?".into(),
        NativeFunction::new(1, 1, |ctx, args| {
            let is_timer = ctx
                .export_reference(&args[0])
                .ok()
                .is_some_and(|h| crate::capability::timer_host_type().accepts(&h));
            Ok(vec![ctx.import(&Datum::Boolean(is_timer))?])
        })?,
    );
    fns.insert(
        "actor-path".into(),
        NativeFunction::new(1, 1, |ctx, args| {
            let path = with_active(|a| resolve_actor_target_arg(ctx, a, &args[0]))?;
            Ok(vec![ctx.import(&Datum::String(path))?])
        })?,
    );
    fns.insert(
        "actor-local?".into(),
        NativeFunction::new(1, 1, |ctx, args| {
            let path = with_active(|a| resolve_actor_target_arg(ctx, a, &args[0]))?;
            Ok(vec![
                ctx.import(&Datum::Boolean(!path.starts_with("parrot://")))?,
            ])
        })?,
    );

    // 6. trace-context, message-trace-id, message-trace-span-id
    let trace_fn = || {
        NativeFunction::new(0, 0, |ctx, _| {
            let v = with_active(|a| {
                require_cap(a, ActorCapabilityMask::MESSAGE_READ, "trace-context")?;
                Ok(a.trace_id
                    .clone()
                    .map(Datum::String)
                    .unwrap_or(Datum::Boolean(false)))
            })?;
            Ok(vec![ctx.import(&v)?])
        })
    };
    fns.insert("trace-context".into(), trace_fn()?);
    fns.insert("message-trace-id".into(), trace_fn()?);
    fns.insert("message-trace-span-id".into(), trace_fn()?);

    // 7. actor-lookup
    fns.insert(
        "actor-lookup".into(),
        NativeFunction::asynchronous(1, 1, |ctx, args| {
            let Datum::String(path) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected actor path string"));
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::LOOKUP, "actor-lookup")?;
                enqueue_async(ctx, a, ActorCommand::Lookup { path }, None, None)
            })
        })?,
    );

    // 8. actor-spawn
    fns.insert(
        "actor-spawn".into(),
        NativeFunction::asynchronous(2, 2, |ctx, args| {
            let Datum::String(name) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected child actor name"));
            };
            let Datum::String(source) = ctx.export(&args[1])? else {
                return Err(VmError::new(
                    ErrorKind::Type,
                    "expected Scheme source string",
                ));
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::SPAWN_STOP, "actor-spawn")?;
                enqueue_async(ctx, a, ActorCommand::Spawn { name, source }, None, None)
            })
        })?,
    );

    // 9. actor-stop
    fns.insert(
        "actor-stop".into(),
        NativeFunction::asynchronous(1, 1, |ctx, args| {
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::SPAWN_STOP, "actor-stop")?;
                let target = resolve_actor_target_arg(ctx, a, &args[0])?;
                enqueue_async(ctx, a, ActorCommand::Stop { target }, None, None)
            })
        })?,
    );

    // 10. actor-watch
    fns.insert(
        "actor-watch".into(),
        NativeFunction::asynchronous(1, 1, |ctx, args| {
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::WATCH, "actor-watch")?;
                let target = resolve_actor_target_arg(ctx, a, &args[0])?;
                enqueue_async(ctx, a, ActorCommand::Watch { target }, None, None)
            })
        })?,
    );

    // 11. actor-tell
    fns.insert(
        "actor-tell".into(),
        NativeFunction::asynchronous(2, 2, |ctx, args| {
            let body = ctx.export(&args[1])?;
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::TELL, "actor-tell")?;
                let target = resolve_actor_target_arg(ctx, a, &args[0])?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::Tell { target, body },
                    Some(Mode::Tell),
                    None,
                )
            })
        })?,
    );

    // 12. actor-ask (supports 2 args `(actor-ask target msg)` and 3 args `(actor-ask target msg timeout-ms)`)
    fns.insert(
        "actor-ask".into(),
        NativeFunction::asynchronous(2, 3, |ctx, args| {
            let body = ctx.export(&args[1])?;
            let timeout_opt = if args.len() == 3 {
                Some(as_timeout_ms(&ctx.export(&args[2])?)?)
            } else {
                None
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::ASK, "actor-ask")?;
                let target = resolve_actor_target_arg(ctx, a, &args[0])?;
                let timeout = timeout_opt.unwrap_or_else(|| {
                    a.deadline
                        .saturating_duration_since(Instant::now())
                        .max(Duration::from_millis(1))
                });
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::Ask {
                        target,
                        body,
                        timeout,
                    },
                    Some(Mode::Ask),
                    timeout_opt,
                )
            })
        })?,
    );

    // 13. actor-reply (sets single-shot reply for current message)
    fns.insert(
        "actor-reply".into(),
        NativeFunction::new(1, 1, |ctx, args| {
            let reply_val = ctx.export(&args[0])?;
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::REPLY, "actor-reply")?;
                if a.explicit_reply.is_some() {
                    return Err(VmError::new(
                        ErrorKind::State,
                        "actor-reply already called for current message",
                    ));
                }
                a.explicit_reply = Some(reply_val);
                Ok(())
            })?;
            Ok(vec![ctx.import(&Datum::Boolean(true))?])
        })?,
    );

    // 14. actor-forward
    fns.insert(
        "actor-forward".into(),
        NativeFunction::asynchronous(2, 2, |ctx, args| {
            let body = ctx.export(&args[1])?;
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::TELL, "actor-forward")?;
                let target = resolve_actor_target_arg(ctx, a, &args[0])?;
                let reply_to = a.reply_to.clone();
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::Forward {
                        target,
                        body,
                        reply_to,
                    },
                    None,
                    None,
                )
            })
        })?,
    );

    // 15. schedule-once & alias actor-schedule
    let sched_once = || {
        NativeFunction::asynchronous(3, 3, |ctx, args| {
            let delay = as_timeout_ms(&ctx.export(&args[0])?)?;
            let body = ctx.export(&args[2])?;
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::SCHEDULE, "schedule-once")?;
                let target = resolve_actor_target_arg(ctx, a, &args[1])?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::ScheduleOnce {
                        delay,
                        target,
                        body,
                    },
                    None,
                    None,
                )
            })
        })
    };
    fns.insert("schedule-once".into(), sched_once()?);
    fns.insert("actor-schedule".into(), sched_once()?);

    // 16. schedule-periodic
    fns.insert(
        "schedule-periodic".into(),
        NativeFunction::asynchronous(4, 4, |ctx, args| {
            let initial_delay = as_timeout_ms(&ctx.export(&args[0])?)?;
            let interval = as_timeout_ms(&ctx.export(&args[1])?)?;
            let body = ctx.export(&args[3])?;
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::SCHEDULE, "schedule-periodic")?;
                let target = resolve_actor_target_arg(ctx, a, &args[2])?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::SchedulePeriodic {
                        initial_delay,
                        interval,
                        target,
                        body,
                    },
                    None,
                    None,
                )
            })
        })?,
    );

    // 17. schedule-cancel & alias actor-cancel
    let sched_cancel = || {
        NativeFunction::asynchronous(1, 1, |ctx, args| {
            let Datum::String(timer_id) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected timer handle"));
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::SCHEDULE, "schedule-cancel")?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::ScheduleCancel { timer_id },
                    None,
                    None,
                )
            })
        })
    };
    fns.insert("schedule-cancel".into(), sched_cancel()?);
    fns.insert("actor-cancel".into(), sched_cancel()?);

    // 18. receptionist-register & alias actor-register
    let rec_reg = || {
        NativeFunction::asynchronous(2, 2, |ctx, args| {
            let Datum::String(service_key) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected service key string"));
            };
            with_active(|a| {
                require_cap(
                    a,
                    ActorCapabilityMask::RECEPTIONIST,
                    "receptionist-register",
                )?;
                let actor_path = resolve_actor_target_arg(ctx, a, &args[1])?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::ReceptionistRegister {
                        service_key,
                        actor_path,
                    },
                    None,
                    None,
                )
            })
        })
    };
    fns.insert("receptionist-register".into(), rec_reg()?);
    fns.insert("actor-register".into(), rec_reg()?);

    // 19. receptionist-find & alias actor-find
    let rec_find = || {
        NativeFunction::asynchronous(1, 1, |ctx, args| {
            let Datum::String(service_key) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected service key string"));
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::RECEPTIONIST, "receptionist-find")?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::ReceptionistFind { service_key },
                    None,
                    None,
                )
            })
        })
    };
    fns.insert("receptionist-find".into(), rec_find()?);
    fns.insert("actor-find".into(), rec_find()?);

    // 20. parrot-lookup
    fns.insert(
        "parrot-lookup".into(),
        NativeFunction::asynchronous(1, 1, |ctx, args| {
            let Datum::String(uri) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected parrot:// URI"));
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::PARROT_REMOTE, "parrot-lookup")?;
                enqueue_async(ctx, a, ActorCommand::ParrotLookup { uri }, None, None)
            })
        })?,
    );

    // 21. parrot-tell
    fns.insert(
        "parrot-tell".into(),
        NativeFunction::asynchronous(2, 2, |ctx, args| {
            let Datum::String(uri) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected parrot:// URI"));
            };
            let body = ctx.export(&args[1])?;
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::PARROT_REMOTE, "parrot-tell")?;
                enqueue_async(ctx, a, ActorCommand::ParrotTell { uri, body }, None, None)
            })
        })?,
    );

    // 22. parrot-ask
    fns.insert(
        "parrot-ask".into(),
        NativeFunction::asynchronous(2, 3, |ctx, args| {
            let Datum::String(uri) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected parrot:// URI"));
            };
            let body = ctx.export(&args[1])?;
            let timeout_opt = if args.len() == 3 {
                Some(as_timeout_ms(&ctx.export(&args[2])?)?)
            } else {
                None
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::PARROT_REMOTE, "parrot-ask")?;
                let timeout = timeout_opt.unwrap_or_else(|| {
                    a.deadline
                        .saturating_duration_since(Instant::now())
                        .max(Duration::from_millis(1))
                });
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::ParrotAsk { uri, body, timeout },
                    None,
                    timeout_opt,
                )
            })
        })?,
    );

    // 23. parrot-deliver (raw bytes + content_type, e.g. application/vnd.parrot.wire+datum)
    fns.insert(
        "parrot-deliver".into(),
        NativeFunction::asynchronous(2, 3, |ctx, args| {
            let Datum::String(uri) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected parrot:// URI"));
            };
            let payload = match ctx.export(&args[1])? {
                Datum::Bytevector(bytes) => bytes,
                Datum::String(text) => text.into_bytes(),
                _ => {
                    return Err(VmError::new(
                        ErrorKind::Type,
                        "expected bytevector or string payload",
                    ));
                }
            };
            let content_type = if args.len() == 3 {
                match ctx.export(&args[2])? {
                    Datum::String(ct) => ct,
                    _ => {
                        return Err(VmError::new(
                            ErrorKind::Type,
                            "expected content-type string",
                        ));
                    }
                }
            } else {
                "application/vnd.parrot.wire+datum".to_string()
            };
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::PARROT_REMOTE, "parrot-deliver")?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::ParrotDeliver {
                        uri,
                        payload,
                        content_type,
                    },
                    None,
                    None,
                )
            })
        })?,
    );

    // Bonus introspection helper: actor-capabilities -> exact integer bitmask
    fns.insert(
        "actor-capabilities".into(),
        NativeFunction::new(0, 0, |ctx, _| {
            let bits = with_active(|a| Ok(i64::from(a.capabilities.bits())))?;
            Ok(vec![ctx.import(&Datum::Number(Number::integer(bits)))?])
        })?,
    );

    NativeLibrary::new("parrot actor", vec![1], fns)
}

/// Build the immutable, template-freezable `(parrot component (1))` native library.
pub fn build_parrot_component_library() -> parrot_scheme_rust::Result<NativeLibrary> {
    let mut fns = BTreeMap::<String, NativeFunction>::new();
    fns.insert(
        "component-call".into(),
        NativeFunction::asynchronous(2, 2, |ctx, args| {
            let Datum::String(key) = ctx.export(&args[0])? else {
                return Err(VmError::new(ErrorKind::Type, "expected an operation key"));
            };
            let body = ctx.export(&args[1])?;
            with_active(|a| {
                require_cap(a, ActorCapabilityMask::COMPONENT_CALL, "component-call")?;
                enqueue_async(
                    ctx,
                    a,
                    ActorCommand::ComponentCall { key, body },
                    Some(Mode::Call),
                    None,
                )
            })
        })?,
    );
    NativeLibrary::new("parrot component", vec![1], fns)
}
