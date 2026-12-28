//! Process-local weighted concurrency. A single lock grants all scopes together.
use super::*;
use parrot_orchestration_core::ResourceRequest;
use std::sync::Mutex as StateLock;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassPolicy {
    pub limit: u32,
    pub queue_capacity: usize,
    /// Maximum time until dispatch admission, including time writing the checkpoint.
    pub queue_timeout_ms: u64,
    /// Lower values are preferred. Requests at equal priority retain insertion order.
    pub priority: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConcurrencyPolicy {
    pub global_limit: u32,
    pub per_runtime_limit: u32,
    pub per_tenant_limit: u32,
    pub per_run_limit: u32,
    pub queue_capacity: usize,
    pub class_limits: BTreeMap<String, ClassPolicy>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConcurrencyUsage {
    pub active_units: u32,
    pub queued_nodes: usize,
    pub class_units: BTreeMap<String, u32>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Scope {
    Global,
    Runtime(String, String),
    Tenant(String),
    Run(String, String, String, String),
    Class(String),
}

struct Entry {
    scopes: [(Scope, u32); 5],
    request: ResourceRequest,
    ready: watch::Sender<bool>,
}

type Order = (u32, u64);
#[derive(Default)]
struct State {
    next: u64,
    usage: HashMap<Scope, u32>,
    waiting: BTreeMap<Order, Entry>,
    active: BTreeMap<Order, Entry>,
}

impl State {
    fn promote(&mut self) {
        let mut granted = Vec::new();
        for (&key, entry) in &self.waiting {
            let units = entry.request.units;
            if entry.scopes.iter().all(|(scope, limit)| {
                self.usage.get(scope).copied().unwrap_or_default() <= limit - units
            }) {
                for (scope, _) in &entry.scopes {
                    *self.usage.entry(scope.clone()).or_default() += units;
                }
                granted.push(key);
            }
        }
        for key in granted {
            if let Some(entry) = self.waiting.remove(&key) {
                entry.ready.send_replace(true);
                self.active.insert(key, entry);
            }
        }
    }

    fn remove(&mut self, key: Order) {
        if let Some(entry) = self.active.remove(&key) {
            for (scope, _) in entry.scopes {
                if let Some(count) = self.usage.get_mut(&scope) {
                    *count -= entry.request.units;
                    if *count == 0 {
                        self.usage.remove(&scope);
                    }
                }
            }
        } else {
            self.waiting.remove(&key);
        }
    }
}

/// Clone or share this controller across runtimes that draw from the same pool.
#[derive(Clone)]
pub struct ConcurrencyController {
    policy: Arc<ConcurrencyPolicy>,
    state: Arc<StateLock<State>>,
}

fn invalid(message: &str) -> RuntimeError {
    RuntimeError::InvalidInput(message.into())
}

impl ConcurrencyController {
    pub fn policy(&self) -> &ConcurrencyPolicy {
        &self.policy
    }

    pub fn new(policy: ConcurrencyPolicy) -> Result<Self, RuntimeError> {
        if [
            policy.global_limit,
            policy.per_runtime_limit,
            policy.per_tenant_limit,
            policy.per_run_limit,
        ]
        .contains(&0)
            || policy.class_limits.is_empty()
            || policy.class_limits.iter().any(|(class, p)| {
                !ResourceRequest::valid_class(class) || p.limit == 0 || p.queue_timeout_ms == 0
            })
        {
            return Err(invalid("invalid concurrency policy"));
        }
        Ok(Self {
            policy: Arc::new(policy),
            state: Arc::default(),
        })
    }

    pub fn usage(&self) -> ConcurrencyUsage {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        ConcurrencyUsage {
            queued_nodes: state.waiting.len(),
            active_units: state.usage.get(&Scope::Global).copied().unwrap_or_default(),
            class_units: state
                .usage
                .iter()
                .filter_map(|(scope, n)| match scope {
                    Scope::Class(key) => Some((key.clone(), *n)),
                    _ => None,
                })
                .collect(),
        }
    }

    pub(super) fn validate(&self, node: &NodeSpec) -> Result<ResourceRequest, RuntimeError> {
        let request = node
            .resource_request()?
            .ok_or_else(|| invalid("missing node resource request"))?;
        let p = &self.policy;
        let class = p
            .class_limits
            .get(&request.class)
            .ok_or_else(|| invalid("unconfigured resource class"))?;
        if [
            p.global_limit,
            p.per_runtime_limit,
            p.per_tenant_limit,
            p.per_run_limit,
            class.limit,
        ]
        .iter()
        .any(|limit| request.units > *limit)
        {
            return Err(invalid("resource request exceeds configured capacity"));
        }
        Ok(request)
    }

    pub(super) fn enqueue<'a>(
        &self,
        jobs: impl IntoIterator<Item = (&'a NodeSpec, &'a NodeContext)>,
        available: u32,
    ) -> Result<Vec<Ticket>, RuntimeError> {
        let p = &self.policy;
        let mut batch = Vec::new();
        for (node, ctx) in jobs {
            let req = self.validate(node)?;
            if req.units > available {
                return Err(RuntimeError::ResourceExhausted {
                    node: node.id.clone(),
                    resource: "concurrency",
                });
            }
            let class = &p.class_limits[&req.class];
            let (ready, rx) = watch::channel(false);
            let scopes = [
                (Scope::Global, p.global_limit),
                (
                    Scope::Runtime(ctx.application_id.clone(), ctx.runtime_id.clone()),
                    p.per_runtime_limit,
                ),
                (Scope::Tenant(ctx.tenant_id.clone()), p.per_tenant_limit),
                (
                    Scope::Run(
                        ctx.application_id.clone(),
                        ctx.runtime_id.clone(),
                        ctx.tenant_id.clone(),
                        ctx.run_id.clone(),
                    ),
                    p.per_run_limit.min(available),
                ),
                (Scope::Class(req.class.clone()), class.limit),
            ];
            let expires = Instant::now()
                .checked_add(Duration::from_millis(class.queue_timeout_ms))
                .ok_or_else(|| invalid("invalid queue timeout"))?;
            batch.push((
                node.id.clone(),
                class.priority,
                Entry {
                    scopes,
                    request: req,
                    ready,
                },
                rx,
                expires,
            ));
        }
        if batch.is_empty() {
            return Ok(vec![]);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("concurrency state poisoned"))?;
        let end = state
            .next
            .checked_add(batch.len() as u64)
            .ok_or_else(|| invalid("queue sequence exhausted"))?;
        let mut records = Vec::with_capacity(batch.len());
        for (offset, (id, priority, entry, rx, expires)) in batch.into_iter().enumerate() {
            let key = (priority, state.next + offset as u64);
            state.waiting.insert(key, entry);
            records.push((key, id, rx, expires));
        }
        state.next = end;
        state.promote();
        let mut counts = BTreeMap::new();
        for entry in state.waiting.values() {
            *counts.entry(&entry.request.class).or_insert(0usize) += 1;
        }
        let overflow = records.iter().find(|(key, _, _, _)| {
            state.waiting.get(key).is_some_and(|entry| {
                let name = &entry.request.class;
                state.waiting.len() > p.queue_capacity
                    || counts[name] > p.class_limits[name].queue_capacity
            })
        });
        if let Some((_, node, _, _)) = overflow {
            for (key, _, _, _) in &records {
                state.remove(*key);
            }
            state.promote();
            return Err(RuntimeError::Backpressure { node: node.clone() });
        }
        drop(state);
        Ok(records
            .into_iter()
            .map(|(key, node, rx, expires)| Ticket {
                state: self.state.clone(),
                key,
                node,
                rx,
                expires,
            })
            .collect())
    }
}

pub(super) struct Ticket {
    state: Arc<StateLock<State>>,
    key: Order,
    node: String,
    rx: watch::Receiver<bool>,
    expires: Instant,
}

impl Ticket {
    pub(super) fn expires_unix_ms(&self) -> u64 {
        now_unix_ms().saturating_add(
            self.expires
                .saturating_duration_since(Instant::now())
                .as_millis() as u64,
        )
    }

    pub(super) fn clamp_expiry(&mut self, end: u64) {
        let remaining = Duration::from_millis(end.saturating_sub(now_unix_ms()));
        if let Some(earlier) = Instant::now().checked_add(remaining) {
            self.expires = self.expires.min(earlier);
        }
    }

    pub async fn wait(
        &mut self,
        ctx: &NodeContext,
        cancel: &CancellationHandle,
        deadline: Instant,
    ) -> Result<(), RuntimeError> {
        loop {
            if cancel.is_cancelled() {
                return Err(RuntimeError::Cancelled(ctx.run_id.clone()));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(RuntimeError::WallTimeExceeded);
            }
            if now >= self.expires {
                return Err(RuntimeError::Backpressure {
                    node: self.node.clone(),
                });
            }
            if *self.rx.borrow_and_update() {
                return Ok(());
            }
            tokio_orchestration::select! {
                _=cancel.cancelled()=>{},
                _=tokio_orchestration::time::sleep(self.expires.min(deadline)-now)=>{},
                changed=self.rx.changed()=>{changed.map_err(|_|invalid("closed admission queue"))?;}
            }
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.remove(self.key);
        state.promote();
    }
}
