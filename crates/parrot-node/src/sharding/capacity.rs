// SPDX-License-Identifier: AGPL-3.0-only
//! Optional node-wide budgets for direct shard families.
use super::{call, error, ActorResult, Any, Arc, Duration, HashMap, ShardConfig, ShardHostPolicy};
use std::{sync::Mutex, time::Instant};
mod observed;

/// The host must account for owned data, metadata and peak serialization cost.
/// Return None for unknown message types. Runs outside admission locks.
pub type ShardMessageCost = fn(&str, &(dyn Any + Send)) -> Option<usize>;

/// Shared installation and live request limits. All fields are required.
/// Supply measured costs for the most expensive family that can run here.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShardNodePolicy {
    pub max_entities: usize,
    pub max_inflight: usize,
    pub max_supervisors: usize,
    pub max_inflight_bytes: usize,
    pub max_key_items: usize,
    pub max_key_bytes: usize,
    pub max_memory_bytes: usize,
    /// Runtime, streams, checkpoint scratch, control traffic and allocator margin.
    pub reserved_bytes: usize,
    /// Includes worker and supervisor overhead.
    pub resident_bytes: usize,
    /// Additional scratch per concurrent cold start.
    pub activation_bytes: usize,
}

/// Conservative installation totals. Retained families, including closed
/// families awaiting node cleanup, continue to count against the plan.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardCapacityPlan {
    pub entities: usize,
    pub inflight: usize,
    pub supervisors: usize,
    pub simultaneous_activations: usize,
    pub estimated_bytes: usize,
}

fn overflow() -> parrot_api::errors::ActorError {
    error("shard node capacity calculation overflow")
}

impl ShardNodePolicy {
    /// Decode JSON configuration and apply node budget admission checks.
    pub fn from_json(source: &str) -> ActorResult<Self> {
        let policy: Self = serde_json::from_str(source)
            .map_err(|e| error(format!("invalid shard node policy JSON: {e}")))?;
        policy.validate()?;
        Ok(policy)
    }

    /// Decode TOML configuration and apply node budget admission checks.
    pub fn from_toml(source: &str) -> ActorResult<Self> {
        let policy: Self = toml::from_str(source)
            .map_err(|e| error(format!("invalid shard node policy TOML: {e}")))?;
        policy.validate()?;
        Ok(policy)
    }

    /// Serialize a validated node budget as JSON.
    pub fn to_json(&self) -> ActorResult<String> {
        self.validate()?;
        serde_json::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard node policy JSON: {e}")))
    }

    /// Serialize a validated node budget as TOML.
    pub fn to_toml(&self) -> ActorResult<String> {
        self.validate()?;
        toml::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard node policy TOML: {e}")))
    }

    pub fn validate(&self) -> ActorResult<()> {
        if self.max_entities == 0
            || self.max_inflight == 0
            || self.max_supervisors == 0
            || self.resident_bytes == 0
            || self.activation_bytes == 0
            || !(1..=self.max_inflight).contains(&self.max_key_items)
            || !(1..=self.max_inflight_bytes).contains(&self.max_key_bytes)
            || self
                .reserved_bytes
                .checked_add(self.max_inflight_bytes)
                .is_none_or(|n| n > self.max_memory_bytes)
        {
            return Err(error("invalid shard node limits or memory reserve"));
        }
        Ok(())
    }

    /// Dry run without installing a host or reserving Directory resources.
    pub fn plan<'a>(
        &self,
        families: impl IntoIterator<Item = (&'a ShardConfig, ShardHostPolicy)>,
    ) -> ActorResult<ShardCapacityPlan> {
        let mut seen = std::collections::HashSet::new();
        let mut plan = ShardCapacityPlan::default();
        for (config, policy) in families {
            if !seen.insert(&config.name) {
                return Err(error("duplicate shard family in plan"));
            }
            plan.add(config, policy)?;
        }
        self.check(plan)
    }

    pub(crate) fn check(&self, mut plan: ShardCapacityPlan) -> ActorResult<ShardCapacityPlan> {
        self.validate()?;
        for (resource, used, limit) in [
            ("entities", plan.entities, self.max_entities),
            ("inflight", plan.inflight, self.max_inflight),
            ("supervisors", plan.supervisors, self.max_supervisors),
        ] {
            if used > limit {
                return Err(error(format!(
                    "shard node {resource} capacity exceeded: {used} > {limit}"
                )));
            }
        }
        plan.estimated_bytes = self
            .reserved_bytes
            .checked_add(self.max_inflight_bytes)
            .and_then(|v| v.checked_add(plan.entities.checked_mul(self.resident_bytes)?))
            .and_then(|v| {
                v.checked_add(
                    plan.simultaneous_activations
                        .checked_mul(self.activation_bytes)?,
                )
            })
            .ok_or_else(overflow)?;
        if plan.estimated_bytes > self.max_memory_bytes {
            return Err(error(format!(
                "shard node memory capacity exceeded: {} > {}",
                plan.estimated_bytes, self.max_memory_bytes
            )));
        }
        Ok(plan)
    }
}

#[cfg(feature = "scheme")]
impl ShardNodePolicy {
    /// Serialize a validated node budget as a portable Scheme alist.
    pub fn to_sexp(&self) -> ActorResult<String> {
        self.validate()?;
        Ok(format!(
            "((max-entities . {}) (max-inflight . {}) (max-supervisors . {}) (max-inflight-bytes . {}) (max-key-items . {}) (max-key-bytes . {}) (max-memory-bytes . {}) (reserved-bytes . {}) (resident-bytes . {}) (activation-bytes . {}))",
            self.max_entities,
            self.max_inflight,
            self.max_supervisors,
            self.max_inflight_bytes,
            self.max_key_items,
            self.max_key_bytes,
            self.max_memory_bytes,
            self.reserved_bytes,
            self.resident_bytes,
            self.activation_bytes
        ))
    }
}

impl ShardCapacityPlan {
    pub(crate) fn add(&mut self, config: &ShardConfig, policy: ShardHostPolicy) -> ActorResult<()> {
        policy.validate(config)?;
        self.add_limits(config.max_entities, config.max_inflight, policy)
    }
    pub(super) fn add_limits(
        &mut self,
        entities: usize,
        inflight: usize,
        policy: ShardHostPolicy,
    ) -> ActorResult<()> {
        self.entities = self.entities.checked_add(entities).ok_or_else(overflow)?;
        self.inflight = self.inflight.checked_add(inflight).ok_or_else(overflow)?;
        self.supervisors = self
            .supervisors
            .checked_add(entities.div_ceil(policy.workers_per_supervisor))
            .ok_or_else(overflow)?;
        self.simultaneous_activations = self
            .simultaneous_activations
            .checked_add(entities.min(inflight))
            .ok_or_else(overflow)?;
        Ok(())
    }
}

/// Request accounting includes remote exchanges. Queue counts are a subset
/// of outstanding work awaiting local execution or outgoing dispatch.
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct ShardLoad {
    pub activating: usize,
    pub active_entities: usize,
    pub draining: usize,
    /// Retained after an incomplete activation or a generation change.
    pub unresolved: usize,
    pub inflight: usize,
    pub inflight_bytes: usize,
    pub queue_items: usize,
    pub queue_bytes: usize,
    pub oldest_queued: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct ShardNodeCapacity {
    pub plan: ShardCapacityPlan,
    pub policy: ShardNodePolicy,
    pub total: ShardLoad,
    pub families: std::collections::BTreeMap<String, ShardLoad>,
}

struct Request {
    key: Arc<str>,
    family: Arc<str>,
    bytes: usize,
    queued: Option<Instant>,
}
impl ShardLoad {
    fn count(&mut self, request: &Request, now: Instant) {
        self.inflight += 1;
        self.inflight_bytes += request.bytes;
        if let Some(queued) = request.queued {
            self.queue_items += 1;
            self.queue_bytes += request.bytes;
            self.oldest_queued = self
                .oldest_queued
                .max(Some(now.saturating_duration_since(queued)));
        }
    }
}

#[derive(Default)]
struct Ledger {
    workers: HashMap<Arc<str>, [usize; 4]>,
    next: u64,
    bytes: usize,
    requests: HashMap<u64, Request>,
    keys: HashMap<(Arc<str>, Arc<str>), (usize, usize)>,
}

pub(crate) struct Installation {
    pub(crate) layout: super::PartitionLayout,
    pub(crate) lifecycle: super::ShardLifecyclePolicy,
    pub(crate) policy: ShardHostPolicy,
    pub(crate) budget: Option<Arc<Budget>>,
    pub(crate) authorities: Option<super::ShardAuthorityGroups>,
    pub(crate) snapshot_store: Option<Arc<dyn super::ShardMigrationSnapshotStore>>,
    pub(crate) input_store: Option<Arc<dyn super::ShardInputStore>>,
    pub(crate) input_store_factory: Option<super::ShardInputStoreFactory>,
}

pub(crate) struct Budget {
    pub(crate) policy: ShardNodePolicy,
    cost: ShardMessageCost,
    ledger: Mutex<Ledger>,
}

impl Budget {
    pub(crate) fn new(policy: ShardNodePolicy, cost: ShardMessageCost) -> Self {
        Self {
            policy,
            cost,
            ledger: Mutex::default(),
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.ledger.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn acquire(
        self: &Arc<Self>,
        family: &str,
        key: &str,
        input: &(dyn Any + Send),
    ) -> ActorResult<Charge> {
        let bytes = call(|| (self.cost)(family, input))?
            .filter(|n| *n > 0)
            .ok_or_else(|| error("unmetered shard message"))?;
        let family: Arc<str> = family.into();
        let key: Arc<str> = key.into();
        let mut ledger = self.lock();
        if ledger.requests.len() >= self.policy.max_inflight
            || bytes > self.policy.max_inflight_bytes - ledger.bytes
        {
            return Err(error("shard node request capacity exhausted"));
        }
        let id = ledger.next.checked_add(1).ok_or_else(overflow)?;
        if bytes > self.policy.max_key_bytes {
            return Err(error("shard message exceeds key byte limit"));
        }
        let (count, used) = ledger
            .keys
            .entry((family.clone(), key.clone()))
            .or_default();
        if *count >= self.policy.max_key_items || bytes > self.policy.max_key_bytes - *used {
            return Err(error("shard key capacity exhausted"));
        }
        *count += 1;
        *used += bytes;
        ledger.bytes += bytes;
        ledger.next = id;
        ledger.requests.insert(
            id,
            Request {
                key,
                family,
                bytes,
                queued: Some(Instant::now()),
            },
        );
        Ok(Charge {
            budget: self.clone(),
            id,
        })
    }

    pub(crate) fn snapshot<'a>(
        &self,
        plan: ShardCapacityPlan,
        names: impl Iterator<Item = &'a str>,
    ) -> ShardNodeCapacity {
        let mut families: std::collections::BTreeMap<_, _> = names
            .map(|n| (n.to_owned(), ShardLoad::default()))
            .collect();
        let mut total = ShardLoad::default();
        let ledger = self.lock();
        let now = Instant::now();
        for (name, &[activating, active, draining, unresolved]) in &ledger.workers {
            if let Some(family) = families.get_mut(name.as_ref()) {
                for load in [&mut total, family] {
                    load.activating += activating;
                    load.active_entities += active;
                    load.draining += draining;
                    load.unresolved += unresolved;
                }
            }
        }
        for request in ledger.requests.values() {
            total.count(request, now);
            if let Some(family) = families.get_mut(request.family.as_ref()) {
                family.count(request, now);
            }
        }
        ShardNodeCapacity {
            plan,
            policy: self.policy,
            total,
            families,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Activating,
    Active,
    Draining,
    Unresolved,
}

pub(super) struct Lifecycle {
    budget: Arc<Budget>,
    family: Arc<str>,
    phase: Mutex<Option<Phase>>,
}
impl Lifecycle {
    pub(super) fn new(budget: Arc<Budget>, family: Arc<str>) -> Self {
        Self {
            budget,
            family,
            phase: Mutex::new(None),
        }
    }
    pub(super) fn observe(self: &Arc<Self>, actor: super::RuntimeActor) -> super::RuntimeActor {
        Box::new(observed::Observed(actor, self.clone()))
    }
    pub(super) fn set(&self, next: Option<Phase>) {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if *phase == next || (matches!(phase.as_ref(), Some(Phase::Draining)) && next.is_some()) {
            return;
        }
        let mut ledger = self.budget.lock();
        let counts = ledger.workers.entry(self.family.clone()).or_default();
        if let Some(old) = *phase {
            counts[old as usize] -= 1;
        }
        if let Some(new) = next {
            counts[new as usize] += 1;
        }
        *phase = next;
    }
}
impl Drop for Lifecycle {
    fn drop(&mut self) {
        self.set(None);
    }
}

pub(super) struct Charge {
    budget: Arc<Budget>,
    id: u64,
}

impl Charge {
    pub(super) fn dispatch(&self) {
        if let Some(r) = self.budget.lock().requests.get_mut(&self.id) {
            r.queued = None;
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        let mut ledger = self.budget.lock();
        if let Some(r) = ledger.requests.remove(&self.id) {
            ledger.bytes -= r.bytes;
            let key = (r.family, r.key);
            if let Some((count, used)) = ledger.keys.get_mut(&key) {
                *count -= 1;
                *used -= r.bytes;
                if *count == 0 {
                    ledger.keys.remove(&key);
                }
            }
        }
    }
}
