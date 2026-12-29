//! Safe, blocking facade used by the native C entry points.
//! Run on a foreign thread. The callback must return promptly.
use crate::{decode_portable_datum, wire};
use crate::{SchemeNode, SchemeProjection::PortableDatum};
use parrot_orchestration_core::{
    BudgetSnapshot, ExecutionPolicies, ExecutionProfile, FlowDefinition, NodeSpec,
    OrchestrationValue, SchemaDescriptor, SchemaKind, SchemaSource,
};
use parrot_orchestration_runtime::{
    CancellationHandle, CheckpointStore, InlineRuntime, MemoryCheckpointStore, NodeRegistry,
    RunContextOverrides, RuntimeError,
};
use parrot_scheme::{Datum, HostOptions, ProtocolProfile, Registry};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(i32)]
pub enum Error {
    Invalid = -1,
    Version = -2,
    Handle = -3,
    State = -4,
    Cancelled = -5,
    Deadline = -6,
    Unknown = -7,
    Failed = -8,
    Callback = -9,
    Limit = -10,
    Internal = -11,
}

fn next_id() -> Result<usize> {
    static ID: AtomicUsize = AtomicUsize::new(1);
    ID.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |x| x.checked_add(1))
        .map_err(|_| Error::Limit)
}

fn parse(bytes: Vec<u8>) -> Result<Datum> {
    decode_portable_datum(&OrchestrationValue::Bytes(bytes)).map_err(|_| Error::Invalid)
}
fn arguments(value: Datum) -> Result<Vec<Datum>> {
    let Datum::List(args, None) = value else {
        return Err(Error::Invalid);
    };
    if crate::control::natural(args.first().ok_or(Error::Invalid)?).map_err(|_| Error::Invalid)?
        != u64::from(wire::SCHEME_PROTOCOL_VERSION)
    {
        return Err(Error::Version);
    }
    Ok(args)
}

const LOOKUP: &str = "ffi.lookup/v1";
const CALL: i32 = 1;
const RESULT: i32 = 2;
const EVENT: i32 = 3;
type Reply = oneshot::Sender<Datum>;
type Delivery = (Datum, Reply);
static RUNTIME: LazyLock<std::io::Result<Runtime>> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(4 * 1024 * 1024)
        .enable_all()
        .build()
});

// The inline dispatcher polls the Scheme host inside this task. No C pointer
// crosses onto a worker. interop/scheme retains and resolves the VM PendingToken.
tokio::task_local! {
    static REQUESTS: mpsc::Sender<Delivery>;
}

pub struct Host {
    vm: parrot_scheme::Host,
    tenant: String,
    source: String,
    timeout: u64,
    keys: Vec<&'static str>,
}

impl Host {
    pub fn from_config(bytes: Vec<u8>) -> Result<Self> {
        // VM initialization can exceed the stack of a foreign caller. Only
        // owned bytes cross into the shared blocking pool.
        let rt = RUNTIME.as_ref().map_err(|_| Error::Internal)?;
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        rt.spawn_blocking(move || {
            let _ = send.send(Self::build(bytes));
        });
        receive.recv().map_err(|_| Error::Internal)?
    }

    fn build(bytes: Vec<u8>) -> Result<Self> {
        let args = arguments(parse(bytes)?)?;
        let [_, Datum::String(tenant), timeout, Datum::Boolean(lookup), Datum::String(source)] =
            args.as_slice()
        else {
            return Err(Error::Invalid);
        };
        let timeout = crate::control::natural(timeout).map_err(|_| Error::Invalid)?;
        if tenant.trim().is_empty()
            || source.trim().is_empty()
            || source.len() > 65536
            || !(1..=60_000).contains(&timeout)
        {
            return Err(Error::Invalid);
        }

        Self::new(tenant, source, timeout, *lookup)
    }
    pub fn close(&self) {
        self.vm.close();
    }

    fn new(tenant: &str, source: &str, timeout: u64, lookup: bool) -> Result<Self> {
        let mut registry = Registry::new();
        let mut keys = vec![];
        if lookup {
            keys.push(LOOKUP);
            registry
                .service(LOOKUP, |ctx, input| async move {
                    ctx.remaining()?;
                    let (reply, receive) = oneshot::channel();
                    REQUESTS
                        .try_with(|tx| tx.try_send((input, reply)))
                        .map_err(|_| parrot_scheme::Error::Denied)?
                        .map_err(|_| parrot_scheme::Error::Busy)?;
                    receive
                        .await
                        .map_err(|_| parrot_scheme::Error::OutcomeUnknown)
                })
                .map_err(|_| Error::Internal)?;
        }
        let options = HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1);
        let vm = registry
            .for_tenant_with_options(tenant, options)
            .map_err(|_| Error::Invalid)?;
        Ok(Self {
            vm,
            tenant: tenant.into(),
            source: source.into(),
            timeout,
            keys,
        })
    }

    fn flow(&self, deadline: Instant) -> Result<InlineRuntime> {
        let context = self
            .vm
            .scope(&self.keys, deadline)
            .and_then(|ctx| ctx.with_budget(65))
            .map_err(|_| Error::Deadline)?;
        let node = SchemeNode::new(context, "ffi.ss", &self.source)
            .with_projection(PortableDatum, PortableDatum);
        let schema = |id: &str, kind| SchemaDescriptor {
            id: id.into(),
            version: 1,
            source: SchemaSource::Native,
            kind,
        };
        let input = schema("input", SchemaKind::Bytes);
        let output = schema("output", SchemaKind::Bytes);
        let flow = FlowDefinition {
            id: "native-scheme".into(),
            version: 1,
            input_schema: input.clone(),
            output_schema: output.clone(),
            state_schema: schema("state", SchemaKind::Any),
            nodes: vec![NodeSpec {
                id: "main".into(),
                kind: "scheme.node".into(),
                version: "1".into(),
                input_schema: input,
                output_schema: output,
                config: OrchestrationValue::Null,
                execution: ExecutionProfile::Inline,
                timeout_ms: None,
                max_attempts: 1,
                required_capabilities: Default::default(),
                metadata: Default::default(),
            }],
            transitions: vec![],
            policies: ExecutionPolicies {
                max_steps: 1,
                max_wall_time_ms: self.timeout,
                allow_cycles: false,
            },
        };
        InlineRuntime::new(
            "ffi",
            "scheme",
            flow,
            NodeRegistry::default().with_executor("scheme.node", Arc::new(node)),
        )
        .map_err(|_| Error::Internal)
    }
}

struct Pending {
    token: u64,
    expires: Instant,
    reply: Reply,
}

#[derive(Default)]
struct State {
    started: bool,
    pending: Option<Pending>,
    history: Option<Arc<History>>,
}

#[derive(Default)]
struct History {
    events: Vec<String>,
    output: Option<Vec<u8>>,
}

pub struct Run {
    host: Arc<Host>,
    id: String,
    input: OrchestrationValue,
    cancel: CancellationHandle,
    state: Mutex<State>,
}

impl Run {
    pub fn belongs_to(&self, host: &Arc<Host>) -> bool {
        Arc::ptr_eq(&self.host, host)
    }
    pub fn new(id: usize, host: Arc<Host>, bytes: Vec<u8>) -> Result<Self> {
        let args = arguments(parse(bytes)?)?;
        let [_, value] = args.as_slice() else {
            return Err(Error::Invalid);
        };
        let input = crate::encode_portable_datum(value).map_err(|_| Error::Invalid)?;

        Ok(Self {
            host,
            input,
            id: format!("ffi-{id}"),
            cancel: CancellationHandle::new(),
            state: Mutex::default(),
        })
    }

    pub fn cancel(&self) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| Error::Internal)?;
        if state.history.is_some() {
            return Err(Error::State);
        }
        self.cancel.cancel();
        state.pending.take();
        Ok(())
    }

    pub fn complete(&self, token: u64, bytes: Vec<u8>) -> Result<()> {
        self.resolve(token, parse(bytes)?)
    }
    fn resolve(&self, token: u64, value: Datum) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| Error::Internal)?;
        let pending = state
            .pending
            .as_ref()
            .filter(|p| p.token == token)
            .ok_or(Error::State)?;
        if Instant::now() >= pending.expires {
            return Err(Error::Deadline);
        }
        state
            .pending
            .take()
            .ok_or(Error::State)?
            .reply
            .send(value)
            .map_err(|_| Error::State)
    }

    fn deliver(
        &self,
        (value, reply): Delivery,
        expires: Instant,
        cb: &impl Fn(i32, u64, &[u8]) -> i32,
    ) -> Result<()> {
        let bytes = parrot_scheme::render_portable_sexpr(&value).map_err(|_| Error::Invalid)?;
        let token = next_id()? as u64;
        {
            let mut state = self.state.lock().map_err(|_| Error::Internal)?;
            if self.cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if Instant::now() >= expires {
                return Err(Error::Deadline);
            }
            state.pending = Some(Pending {
                token,
                expires,
                reply,
            });
        }
        match cb(CALL, token, bytes.as_bytes()) {
            0 if self.cancel.is_cancelled() => Err(Error::Cancelled),
            0 => self.resolve(token, value),
            1 => Ok(()),
            _ => Err(Error::Callback),
        }
    }

    pub fn start(&self, cb: impl Fn(i32, u64, &[u8]) -> i32) -> Result<()> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(Error::State);
        }
        let rt = RUNTIME.as_ref().map_err(|_| Error::Internal)?;
        {
            let mut state = self.state.lock().map_err(|_| Error::Internal)?;
            if state.started {
                return Err(Error::State);
            }
            if self.cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            state.started = true;
        }
        let store = Arc::new(MemoryCheckpointStore::default());
        let mut history = History::default();
        let outcome = rt.block_on(async {
            let result = self.execute(store.clone(), &cb).await;
            if let Ok(Some(cp)) = store.load(&self.id).await {
                history.events = cp.events.iter().map(|e| format!("{:?}", e.kind)).collect();
            }
            result
        });
        let status = outcome.map(|bytes| history.output = Some(bytes));
        let history = Arc::new(history);
        {
            let mut state = self.state.lock().map_err(|_| Error::Internal)?;
            state.pending.take();
            state.history = Some(history.clone());
        }
        status?;
        if let Some(bytes) = &history.output {
            if cb(RESULT, history.events.len() as u64 + 1, bytes) != 0 {
                return Err(Error::Callback);
            }
        }
        Ok(())
    }

    async fn execute(
        &self,
        store: Arc<MemoryCheckpointStore>,
        cb: &impl Fn(i32, u64, &[u8]) -> i32,
    ) -> Result<Vec<u8>> {
        let ms = self.host.timeout;
        let deadline = Instant::now() + Duration::from_millis(ms);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Internal)?;
        let host = self.host.clone();
        let context = RunContextOverrides {
            tenant_id: self.host.tenant.clone(),
            deadline_unix_ms: Some(now.as_millis() as u64 + ms),
            capabilities: Some(Default::default()),
            ..Default::default()
        };
        let (tx, mut rx) = mpsc::channel(1);
        // A native caller may have a small stack. Construct and poll the graph
        // on the shared runtime, leaving callback delivery on the calling thread.
        let id = self.id.clone();
        let input = self.input.clone();
        let cancel = self.cancel.clone();
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(REQUESTS.scope(tx, async move {
            let flow = host.flow(deadline)?;
            let outcome = Box::pin(flow.run_with_cancel_and_budget_context_and_checkpoint(
                &id,
                input,
                &cancel,
                false,
                BudgetSnapshot::new(1, ms),
                context,
                store,
            ))
            .await;
            match outcome {
                Ok(result) => match result.output {
                    OrchestrationValue::Bytes(bytes) => Ok(bytes),
                    _ => Err(Error::Internal),
                },
                Err(RuntimeError::Cancelled(_)) => Err(Error::Cancelled),
                Err(RuntimeError::Unknown { .. }) => Err(Error::Unknown),
                Err(RuntimeError::WallTimeExceeded | RuntimeError::NodeTimeout { .. }) => {
                    Err(Error::Deadline)
                }
                Err(_) => Err(Error::Failed),
            }
        }));
        loop {
            tokio::select! {
                biased;
                result = tasks.join_next() => return result.ok_or(Error::Internal)?.map_err(|_| Error::Internal)?,
                Some(request) = rx.recv() => {
                    if let Err(error) = self.deliver(request, deadline, cb) {
                        self.cancel.cancel();
                        tasks.shutdown().await;
                        return Err(error);
                    }
                }
            }
        }
    }

    pub fn observe(&self, after: u64, cb: impl Fn(i32, u64, &[u8]) -> i32) -> Result<()> {
        let history = self
            .state
            .lock()
            .map_err(|_| Error::Internal)?
            .history
            .clone()
            .ok_or(Error::State)?;
        for (index, name) in history.events.iter().enumerate() {
            let seq = index as u64 + 1;
            if seq > after && cb(EVENT, seq, name.as_bytes()) != 0 {
                return Err(Error::Callback);
            }
        }
        if let Some(bytes) = &history.output {
            let seq = history.events.len() as u64 + 1;
            if seq > after && cb(RESULT, seq, bytes) != 0 {
                return Err(Error::Callback);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_calls_cannot_complete_another_runs_pending_read() {
        let config = br#"(2 "a" 5000 #t "(import (rnrs) (parrot actor) (parrot component)) (component-call \"ffi.lookup/v1\" (request))")"#;
        let host = Arc::new(Host::from_config(config.to_vec()).unwrap());
        let runs: Vec<_> = (1..=2)
            .map(|i| Run::new(i, host.clone(), format!("(2 {i})").into_bytes()).unwrap())
            .collect();
        let barrier = (Mutex::new(0), std::sync::Condvar::new());
        std::thread::scope(|scope| {
            for (i, run) in runs.iter().enumerate() {
                let other = &runs[1 - i];
                let barrier = &barrier;
                scope.spawn(move || {
                    let status = run.start(|kind, token, bytes| {
                        if kind == CALL {
                            let mut count = barrier.0.lock().unwrap();
                            *count += 1;
                            barrier.1.notify_all();
                            let (count, _) = barrier
                                .1
                                .wait_timeout_while(count, Duration::from_secs(3), |n| *n < 2)
                                .unwrap();
                            assert_eq!(*count, 2);
                            drop(count);
                            assert_eq!(other.complete(token, b"9".to_vec()), Err(Error::State));
                            run.complete(token, (i + 3).to_string().into_bytes())
                                .unwrap();
                            return 1;
                        }
                        assert_eq!(kind, RESULT);
                        assert_eq!(bytes, (i + 3).to_string().as_bytes());
                        -1
                    });
                    assert_eq!(status, Err(Error::Callback));
                    assert_eq!(run.start(|_, _, _| 0), Err(Error::State));
                    let seen = std::cell::Cell::new(0);
                    run.observe(0, |kind, _, bytes| {
                        assert_ne!(kind, CALL);
                        if kind == RESULT {
                            assert_eq!(bytes, (i + 3).to_string().as_bytes());
                            seen.set(seen.get() + 1);
                        }
                        0
                    })
                    .unwrap();
                    assert_eq!(seen.get(), 1);
                });
            }
        });
    }
}
