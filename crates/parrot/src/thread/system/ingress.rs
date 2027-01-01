// SPDX-License-Identifier: AGPL-3.0-only
use super::{ActorRegistryEntry, ThreadActorSystem};
use crate::children::ChildLifetime;
use parrot_api::address::ActorRef;
use std::collections::HashMap;
use std::sync::{
    Arc, OnceLock, Weak,
    atomic::{AtomicBool, Ordering},
};

#[derive(Debug)]
pub(super) struct FactoryGate(Arc<AtomicBool>);

/// Exact root paths awaiting handoff from a host factory on this engine.
/// Dropping the reservation releases every unconfirmed publication. Confirmed
/// identities retain their application gate through retirement.
#[must_use]
pub struct InboundRoots {
    system: Arc<ThreadActorSystem>,
    paths: Vec<(String, Weak<FactoryGate>)>,
    startups: Vec<OnceLock<Option<Startup>>>,
}

struct Startup {
    id: uuid::Uuid,
    started: tokio::sync::watch::Receiver<bool>,
    retired: crate::children::RetirementReceipt,
}

fn take_reservation(
    roots: &mut HashMap<String, Arc<FactoryGate>>,
    path: &str,
    expected: &Weak<FactoryGate>,
) -> Option<Arc<FactoryGate>> {
    if roots
        .get(path)
        .is_some_and(|current| Arc::as_ptr(current) == expected.as_ptr())
    {
        roots.remove(path)
    } else {
        None
    }
}

impl Drop for InboundRoots {
    fn drop(&mut self) {
        let mut roots = self.system.factory_roots.lock().unwrap();
        for (path, token) in &self.paths {
            take_reservation(&mut roots, path, token);
        }
    }
}

#[derive(Debug, Default)]
struct Binding {
    pending: OnceLock<Weak<FactoryGate>>,
    owner: OnceLock<Arc<AtomicBool>>,
}

/// Inbound admission for a logical worker tree. Views acquired before the host
/// claims its root observe the same binding. Raw engine references remain usable
/// by lifecycle owners after public ingress closes.
#[derive(Clone, Debug, Default)]
pub struct IngressAdmission(Arc<Binding>);

impl IngressAdmission {
    pub fn is_open(&self) -> bool {
        // Consult the permanent binding last. Handoff may confirm the owner
        // and release the temporary reservation between these reads.
        self.0
            .pending
            .get()
            .and_then(Weak::upgrade)
            .is_none_or(|gate| gate.0.load(Ordering::Acquire))
            && self
                .0
                .owner
                .get()
                .is_none_or(|gate| gate.load(Ordering::Acquire))
    }
}

impl ThreadActorSystem {
    /// Reserve root publication across tasks before invoking the factory.
    /// Existing actors are only adopted if the factory returns their identity.
    pub fn reserve_inbound_roots(
        self: &Arc<Self>,
        paths: &[String],
        gate: Arc<AtomicBool>,
    ) -> Result<InboundRoots, &'static str> {
        let mut reservation = InboundRoots {
            system: self.clone(),
            paths: Vec::with_capacity(paths.len()),
            startups: (0..paths.len()).map(|_| OnceLock::new()).collect(),
        };
        let mut roots = self.factory_roots.lock().unwrap();
        for path in paths {
            if roots.contains_key(path) {
                return Err("an application factory is already creating this root");
            }
            let token = Arc::new(FactoryGate(gate.clone()));
            reservation
                .paths
                .push((path.clone(), Arc::downgrade(&token)));
            roots.insert(path.clone(), token);
        }
        Ok(reservation)
    }

    pub(in crate::thread) fn bind_publishing_root(&self, path: &str, lifetime: &ChildLifetime) {
        if lifetime.is_root()
            && let Some(gate) = self.factory_roots.lock().unwrap().get(path)
        {
            lifetime
                .host_startup
                .get_or_init(|| tokio::sync::watch::channel(false).0);
            lifetime
                .ingress
                .0
                .pending
                .get_or_init(|| Arc::downgrade(gate));
        }
    }
    /// Snapshot the exact registered reference and its tree's inbound gate
    /// together, including a reference obtained while initialization is pending.
    pub fn inbound_actor(&self, path: &str) -> Option<(Arc<dyn ActorRef>, IngressAdmission)> {
        let registry = self.registry.read().unwrap();
        let entry = registry.get(path)?;
        Some((entry.actor_ref(), entry.lifetime().ingress.clone()))
    }
}

impl ActorRegistryEntry {
    fn lifetime(&self) -> &ChildLifetime {
        match self {
            Self::Dynamic(actor) => &actor.lifetime,
            Self::Pending(actor) => &actor.lifetime,
            Self::Instance(actor) => &actor.lifetime,
            Self::Typed(actor) => actor.control.lifetime(),
        }
    }
}

impl InboundRoots {
    /// Wait after the entire pool has been created. Only newly bound Thread
    /// roots participate. Custom references own their own startup protocol.
    pub async fn wait_started(&self) -> Result<(), String> {
        self.wait_range(0..self.paths.len()).await
    }

    /// Wait for one confirmed guest to leave init before another member can
    /// trigger pool rollback. Does not require later slots to be confirmed.
    pub async fn wait_member_started(&self, index: usize) -> Result<(), String> {
        if index >= self.paths.len() {
            return Err("factory root index out of bounds".into());
        }
        self.wait_range(index..index + 1).await
    }

    async fn wait_range(&self, range: std::ops::Range<usize>) -> Result<(), String> {
        use futures::{StreamExt, stream::FuturesUnordered};

        let deadline = tokio::time::Instant::now() + self.system.creation_timeout();
        let mut activations = FuturesUnordered::new();
        let mut retirements = FuturesUnordered::new();
        let members = self.paths[range.clone()].iter().zip(&self.startups[range]);
        for ((path, _), slot) in members.clone() {
            let Some(startup) = slot
                .get()
                .ok_or_else(|| format!("actor {path} not confirmed"))?
            else {
                continue;
            };
            let mut started = startup.started.clone();
            let mut retired = startup.retired.clone();
            activations.push(async move {
                started
                    .wait_for(|value| *value)
                    .await
                    .map(|_| ())
                    .map_err(|_| format!("actor {path} lost its initialization owner"))
            });
            // Keep observing this member even after it has started. Another
            // initializer may need a resource that this member can no longer supply.
            retirements.push(async move {
                let _ = retired.wait_for(Option::is_some).await;
                path
            });
        }
        let timeout = tokio::time::sleep_until(deadline);
        tokio::pin!(timeout);
        while !activations.is_empty() {
            tokio::select! {
                biased;
                Some(path) = retirements.next() => return Err(format!("actor {path} retired during initialization")),
                Some(result) = activations.next() => result?,
                _ = &mut timeout => return Err(format!("initialization timed out with {} pending actors", activations.len())),
            }
        }
        // A previous member can stop while another is still initializing.
        let registry = self.system.registry.read().unwrap();
        for ((path, _), slot) in members {
            if let Some(Some(startup)) = slot.get()
                && !registry.get(path).is_some_and(|entry| {
                    let lifetime = entry.lifetime();
                    lifetime.id == startup.id && !lifetime.is_stopping()
                })
            {
                return Err(format!(
                    "actor {path} changed or stopped during initialization"
                ));
            }
        }
        Ok(())
    }

    /// Associate only a factory's actual registered worker with its host. A
    /// custom reference without a matching runtime identity has its own ingress.
    pub fn confirm(&self, index: usize, owner: &dyn ActorRef) -> Result<(), &'static str> {
        let startup = self.adopt(index, owner)?;
        self.startups[index]
            .set(startup)
            .map_err(|_| "factory root already confirmed")
    }

    fn adopt(&self, index: usize, owner: &dyn ActorRef) -> Result<Option<Startup>, &'static str> {
        let (path, token) = self.paths.get(index).ok_or("unknown factory root")?;
        // Release only this path. Its old publications keep observing the
        // provisional gate until the identity check and adoption are finished.
        let pending = take_reservation(&mut self.system.factory_roots.lock().unwrap(), path, token)
            .ok_or("factory root already handed off")?;
        let snapshot = {
            let registry = self.system.registry.read().unwrap();
            registry.get(path).map(|entry| {
                let lifetime = entry.lifetime();
                (
                    entry.actor_ref(),
                    lifetime.ingress.clone(),
                    lifetime.is_root(),
                    lifetime.host_startup.get().map(|started| Startup {
                        id: lifetime.id,
                        started: started.subscribe(),
                        retired: lifetime.retirement_receipt(),
                    }),
                )
            })
        };
        if matches!(
            owner.retirement_status(),
            parrot_api::address::RetirementStatus::Retired(_)
        ) {
            return Err("actor already retired during initialization");
        }
        let Some((registered, admission, root, startup)) = snapshot else {
            return Ok(None);
        };
        let Some(watch) = owner.death_watch() else {
            return Ok(None);
        };
        if !registered
            .death_watch()
            .is_some_and(|current| current.id() == watch.id())
        {
            return Ok(None);
        }
        let gate = &pending.0;
        if !root
            && !admission
                .0
                .owner
                .get()
                .is_some_and(|bound| Arc::ptr_eq(bound, gate))
        {
            return Err("a child cannot be adopted independently of its parent");
        }
        if Arc::ptr_eq(admission.0.owner.get_or_init(|| gate.clone()), gate) {
            Ok(startup)
        } else {
            Err("worker tree already belongs to another ingress owner")
        }
    }
}
