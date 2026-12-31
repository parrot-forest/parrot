// SPDX-License-Identifier: AGPL-3.0-only
//! Per-owner lifecycle and timer capabilities for a resident actor.
use crate::{
    ActorCapabilityMask as Mask, ActorCommand, ActorHostBackend, DEFAULT_DATUM_TYPE_KEY, Datum,
    Error, Result, datum_to_envelope,
};
use parrot_api::{address::ActorRef, types::BoxedActorRef};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;
mod spawn;

type Target = Arc<dyn ActorRef>;
type Timers = Arc<Mutex<BTreeMap<String, Timer>>>;
#[derive(Clone)]
struct Timer {
    cancel: CancellationToken,
    finished: CancellationToken,
}
struct Permit {
    timers: Timers,
    id: String,
    finished: CancellationToken,
}
impl Drop for Permit {
    fn drop(&mut self) {
        self.timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
        self.finished.cancel();
    }
}

/// Bind only direct generation-specific references. Allocate a separate host
/// for each owner generation. The notification recipient handles native
/// termination events. Spawn requires an exact host-supplied source grant.
pub struct ActorControls {
    children: BTreeMap<String, spawn::Child>,
    owner: String,
    watcher: Option<Target>,
    targets: BTreeMap<String, (Target, Mask)>,
    timers: Timers,
    limit: usize,
    stop: CancellationToken,
}

impl ActorControls {
    pub fn new(owner: impl Into<String>, max_timers: usize) -> Result<Self> {
        let owner = owner.into();
        if owner.is_empty() {
            return Err(Error::InvalidKey);
        }
        Ok(Self {
            children: BTreeMap::new(),
            owner,
            watcher: None,
            targets: BTreeMap::new(),
            timers: Timers::default(),
            limit: max_timers,
            stop: CancellationToken::new(),
        })
    }

    pub fn set_watcher(&mut self, watcher: BoxedActorRef) -> Result<()> {
        if watcher.mailbox_id().is_none() {
            return Err(Error::Unsupported);
        }
        self.watcher = Some(Arc::from(watcher));
        Ok(())
    }

    pub fn grant(
        &mut self,
        name: impl Into<String>,
        target: BoxedActorRef,
        mask: Mask,
    ) -> Result<()> {
        let name = name.into();
        if name.is_empty() {
            return Err(Error::InvalidKey);
        }
        if target.mailbox_id().is_none() {
            return Err(Error::Unsupported);
        }
        if self.targets.contains_key(&name) || self.children.contains_key(&name) {
            return Err(Error::Duplicate);
        }
        self.targets.insert(name, (Arc::from(target), mask));
        Ok(())
    }

    fn target(&self, name: &str, mask: Mask) -> Result<Target> {
        if let Some(child) = self.children.get(name) {
            return child.target(mask);
        }
        let (actor, rights) = self.targets.get(name).ok_or(Error::Denied)?;
        if !rights.contains(mask) {
            return Err(Error::Denied);
        }
        Ok(actor.clone())
    }

    pub fn pending_timers(&self) -> usize {
        self.timers.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Revoke this owner and wait for pending tasks. Messages already in a
    /// recipient's mailbox remain admitted. The runtime belongs to the caller.
    pub async fn shutdown(&self) -> Result<()> {
        self.stop.cancel();
        let timers: Vec<_> = self
            .timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        for token in timers {
            token.finished.cancelled().await;
        }
        let mut result = Ok(());
        for child in self.children.values() {
            if let Err(e) = child.shutdown().await {
                result = Err(e);
            }
        }
        result
    }

    fn schedule(
        &self,
        target: &str,
        body: Datum,
        delay: Duration,
        period: Option<Duration>,
    ) -> Result<Datum> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let target = self.target(target, Mask::SCHEDULE)?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Unsupported)?;
        let now = tokio::time::Instant::now();
        if now.checked_add(delay).is_none()
            || period.is_some_and(|d| d.is_zero() || now.checked_add(d).is_none())
        {
            return Err(Error::InvalidValue);
        }
        let msg = datum_to_envelope(DEFAULT_DATUM_TYPE_KEY, &body)?;
        let cancel = self.stop.child_token();
        let finished = CancellationToken::new();
        let id = {
            let mut timers = self.timers.lock().unwrap_or_else(|e| e.into_inner());
            if self.stop.is_cancelled() {
                return Err(Error::Revoked);
            }
            if timers.len() >= self.limit {
                return Err(Error::Busy);
            }
            let next = NEXT
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
                .map_err(|_| Error::Limit)?;
            let id = format!("timer-{next}");
            timers.insert(
                id.clone(),
                Timer {
                    cancel: cancel.clone(),
                    finished: finished.clone(),
                },
            );
            id
        };
        let guard = Permit {
            timers: self.timers.clone(),
            id: id.clone(),
            finished,
        };
        runtime.spawn(async move {
            let _guard = guard;
            let mut wait = delay;
            while let Some(at) = tokio::time::Instant::now().checked_add(wait) {
                tokio::select! {biased;
                    _=cancel.cancelled()=>break,
                    _=tokio::time::sleep_until(at)=>{}
                }
                tokio::select! {biased;
                    _=cancel.cancelled()=>break,
                    result=target.deliver(Box::new(msg.clone()))=>if result.is_err(){break},
                }
                let Some(d) = period else { break };
                wait = d;
            }
        });
        Ok(Datum::String(id))
    }
}
impl Drop for ActorControls {
    fn drop(&mut self) {
        self.stop.cancel()
    }
}
impl ActorHostBackend for ActorControls {
    fn owns_local_path(&self, path: &str) -> bool {
        self.children.contains_key(path)
    }
    fn handle_command(
        &self,
        actor_path: &str,
        command: ActorCommand,
    ) -> Pin<Box<dyn Future<Output = Result<Datum>> + Send + '_>> {
        let allowed = actor_path == self.owner;
        Box::pin(async move {
            if !allowed {
                return Err(Error::Denied);
            }
            if self.stop.is_cancelled() {
                return Err(Error::Revoked);
            }
            match command {
                ActorCommand::Spawn { name, source } => self.spawn(&name, &source).await,
                ActorCommand::Ask {
                    target,
                    body,
                    timeout,
                } => {
                    let actor = self.target(&target, Mask::ASK)?;
                    let msg = datum_to_envelope(DEFAULT_DATUM_TYPE_KEY, &body)?;
                    let response = actor
                        .send_with_timeout(Box::new(msg), Some(timeout))
                        .await
                        .map_err(Error::Actor)?;
                    crate::envelope_to_datum(response.downcast_ref().ok_or(Error::InvalidValue)?)
                }
                ActorCommand::Tell { target, body } => {
                    let actor = self.target(&target, Mask::TELL)?;
                    let msg = datum_to_envelope(DEFAULT_DATUM_TYPE_KEY, &body)?;
                    actor.deliver(Box::new(msg)).await.map_err(Error::Actor)?;
                    Ok(Datum::Boolean(true))
                }
                ActorCommand::Lookup { path } => {
                    let actor = self.target(&path, Mask::LOOKUP)?;
                    Ok(if actor.is_alive().await {
                        Datum::String(path)
                    } else {
                        Datum::Boolean(false)
                    })
                }
                ActorCommand::Stop { target } => {
                    self.target(&target, Mask::SPAWN_STOP)?
                        .stop()
                        .await
                        .map_err(Error::Actor)?;
                    Ok(Datum::Boolean(true))
                }
                ActorCommand::Watch { target } => {
                    let watcher = self.watcher.as_ref().ok_or(Error::Unsupported)?;
                    let actor = self.target(&target, Mask::WATCH)?;
                    if actor.mailbox_id() == watcher.mailbox_id() {
                        return Err(Error::Denied);
                    }
                    actor
                        .watch(watcher.clone_boxed())
                        .await
                        .map_err(Error::Actor)?;
                    Ok(Datum::Boolean(true))
                }
                ActorCommand::ScheduleOnce {
                    delay,
                    target,
                    body,
                } => self.schedule(&target, body, delay, None),
                ActorCommand::SchedulePeriodic {
                    initial_delay,
                    interval,
                    target,
                    body,
                } => self.schedule(&target, body, initial_delay, Some(interval)),
                ActorCommand::ScheduleCancel { timer_id } => {
                    let timer = self
                        .timers
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&timer_id)
                        .cloned();
                    let Some(timer) = timer else {
                        return Ok(Datum::Boolean(false));
                    };
                    timer.cancel.cancel();
                    timer.finished.cancelled().await;
                    Ok(Datum::Boolean(true))
                }
                _ => Err(Error::Unsupported),
            }
        })
    }
}
