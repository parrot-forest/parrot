use crate::distribution::DistributionSpec;
use crate::error::FsmError;
use crate::rng::DecisionRecord;
use crate::snapshot::{FailurePhase, InstanceSnapshot, InstanceStatus, StepRecord};
use crate::types::{FsmContext, InputMap, RvValue, StateKey, VarId};
use parking_lot::{Mutex, RwLock};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Result returned by an `ActionHandler`.
#[derive(Debug, Clone, Default)]
pub struct ActionOutput {
    pub outputs: Vec<String>,
    pub context_delta: BTreeMap<String, Value>,
}

impl ActionOutput {
    pub fn ok() -> Self {
        Self::default()
    }

    pub fn with_output(mut self, out: impl Into<String>) -> Self {
        self.outputs.push(out.into());
        self
    }

    pub fn with_context(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.context_delta.insert(key.into(), value.into());
        self
    }
}

/// Execution context passed to `ActionHandler::execute`.
pub struct ActionContext<'a, C: FsmContext> {
    pub machine_id: &'a str,
    pub instance_id: &'a str,
    pub phase: &'a str,
    pub action_name: &'a str,
    pub event: Option<&'a str>,
    pub context: &'a mut C,
    pub input: &'a InputMap,
    pub realized_rvs: &'a BTreeMap<VarId, RvValue>,
    /// Optional W3C `traceparent` propagated from Wire 1.0 or caller context.
    pub trace_parent: Option<&'a str>,
}

/// Action execution SPI (entry / exit / during / transition actions).
pub trait ActionHandler<C: FsmContext>: Send + Sync {
    fn execute(&self, ctx: &mut ActionContext<'_, C>) -> Result<ActionOutput, String>;
}

impl<C, F> ActionHandler<C> for F
where
    C: FsmContext,
    F: Fn(&mut ActionContext<'_, C>) -> Result<ActionOutput, String> + Send + Sync,
{
    fn execute(&self, ctx: &mut ActionContext<'_, C>) -> Result<ActionOutput, String> {
        (self)(ctx)
    }
}

/// Read-only context passed to `ConditionEvaluator` and `DistributionEvaluator`.
pub struct EvalContext<'a, C: FsmContext> {
    pub machine_id: &'a str,
    pub instance_id: &'a str,
    pub event: Option<&'a str>,
    pub context: &'a C,
    pub input: &'a InputMap,
    pub params: &'a BTreeMap<String, Value>,
    pub realized_rvs: &'a BTreeMap<VarId, RvValue>,
}

/// Result of a custom `ConditionEvaluator`.
#[derive(Debug, Clone)]
pub struct ConditionOutcome {
    pub matched: bool,
    pub reason: Option<String>,
}

impl ConditionOutcome {
    pub fn matched(val: bool) -> Self {
        Self {
            matched: val,
            reason: None,
        }
    }

    pub fn with_reason(val: bool, reason: impl Into<String>) -> Self {
        Self {
            matched: val,
            reason: Some(reason.into()),
        }
    }
}

impl From<bool> for ConditionOutcome {
    fn from(matched: bool) -> Self {
        Self::matched(matched)
    }
}

/// Custom deterministic or hybrid condition evaluator SPI.
pub trait ConditionEvaluator<C: FsmContext>: Send + Sync {
    fn evaluate(&self, ctx: &EvalContext<'_, C>) -> Result<ConditionOutcome, String>;
}

impl<C, F> ConditionEvaluator<C> for F
where
    C: FsmContext,
    F: Fn(&EvalContext<'_, C>) -> Result<ConditionOutcome, String> + Send + Sync,
{
    fn evaluate(&self, ctx: &EvalContext<'_, C>) -> Result<ConditionOutcome, String> {
        (self)(ctx)
    }
}

/// Dynamic distribution / branch weight evaluator SPI.
pub trait DistributionEvaluator<C: FsmContext>: Send + Sync {
    /// Returns a concrete `DistributionSpec` given current context and upstream realized RVs.
    fn distribution(&self, ctx: &EvalContext<'_, C>) -> Result<DistributionSpec, String>;

    /// Optional scalar non-negative weight for `BranchWeight::Dynamic`.
    fn branch_weight(&self, ctx: &EvalContext<'_, C>) -> Result<f64, String> {
        match self.distribution(ctx)? {
            DistributionSpec::Bernoulli { p } => Ok(p.to_f64()),
            other => Err(format!(
                "evaluator returned {:?} instead of a scalar branch weight",
                other
            )),
        }
    }
}

/// Dynamic scalar branch-weight helper adapter.
pub struct FnBranchWeightEvaluator<F>(pub F);

impl<C, F> DistributionEvaluator<C> for FnBranchWeightEvaluator<F>
where
    C: FsmContext,
    F: Fn(&EvalContext<'_, C>) -> Result<f64, String> + Send + Sync,
{
    fn distribution(&self, ctx: &EvalContext<'_, C>) -> Result<DistributionSpec, String> {
        let w = (self.0)(ctx)?;
        if !w.is_finite() || w < 0.0 {
            return Err(format!(
                "dynamic branch weight must be finite >= 0, got {}",
                w
            ));
        }
        Ok(DistributionSpec::Uniform {
            min: 0.0,
            max: w.max(1e-9),
        })
    }

    fn branch_weight(&self, ctx: &EvalContext<'_, C>) -> Result<f64, String> {
        let w = (self.0)(ctx)?;
        if !w.is_finite() || w < 0.0 {
            return Err(format!(
                "dynamic branch weight must be finite >= 0, got {}",
                w
            ));
        }
        Ok(w)
    }
}

/// Dynamic distribution closure adapter.
pub struct FnDistributionEvaluator<F>(pub F);

impl<C, F> DistributionEvaluator<C> for FnDistributionEvaluator<F>
where
    C: FsmContext,
    F: Fn(&EvalContext<'_, C>) -> Result<DistributionSpec, String> + Send + Sync,
{
    fn distribution(&self, ctx: &EvalContext<'_, C>) -> Result<DistributionSpec, String> {
        (self.0)(ctx)
    }
}

/// Injectable clock SPI (no hidden background threads in core).
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Standard UTC system clock.
#[derive(Debug, Default, Clone)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Deterministic manual clock for timeout & deadline tests.
#[derive(Debug, Clone)]
pub struct ManualClock {
    now_ms: Arc<Mutex<u64>>,
}

impl ManualClock {
    pub fn new(initial_ms: u64) -> Self {
        Self {
            now_ms: Arc::new(Mutex::new(initial_ms)),
        }
    }

    pub fn advance(&self, delta: Duration) {
        let mut g = self.now_ms.lock();
        *g = g.saturating_add(delta.as_millis() as u64);
    }

    pub fn set_ms(&self, ms: u64) {
        *self.now_ms.lock() = ms;
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        *self.now_ms.lock()
    }
}

/// Read-only observability & audit hook (must not mutate the executing instance).
pub trait ExecutionListener<S: StateKey>: Send + Sync {
    fn on_transition(&self, _machine_id: &str, _instance_id: &str, _step: &StepRecord<S>) {}
    fn on_decision(&self, _machine_id: &str, _instance_id: &str, _decision: &DecisionRecord) {}
    fn on_action_failed(
        &self,
        _machine_id: &str,
        _instance_id: &str,
        _phase: FailurePhase,
        _action: &str,
        _reason: &str,
    ) {
    }
    fn on_timeout(&self, _machine_id: &str, _instance_id: &str, _state: &S) {}
    fn on_fire_complete(
        &self,
        _machine_id: &str,
        _instance_id: &str,
        _duration_us: u64,
        _stochastic: bool,
        _duplicate: bool,
        _transitioned: bool,
    ) {
    }
}

/// Default no-op execution listener.
#[derive(Debug, Default)]
pub struct NoopListener;

impl<S: StateKey> ExecutionListener<S> for NoopListener {}

/// Built-in observability & probability drift monitoring listener (TECH_DESIGN_11 §9.3).
///
/// Tracks transition counts (deterministic vs stochastic), duplicate hits, action failures,
/// timeouts, RV draw totals, empirical transition hit-rates (for drift detection), and bounded
/// fire-duration latency samples (`p50_us`, `p95_us`, `p99_us`).
#[derive(Debug, Default)]
pub struct MetricsExecutionListener {
    inner: Mutex<MetricsState>,
}

#[derive(Debug, Default, Clone)]
pub struct MetricsSnapshot {
    pub deterministic_transitions: u64,
    pub stochastic_transitions: u64,
    pub stay_count: u64,
    pub duplicate_count: u64,
    pub action_failures: u64,
    pub timeouts: u64,
    pub decisions_recorded: u64,
    pub rv_draws_total: u64,
    /// Empirical counts per `transition_id` for probability drift monitoring.
    pub transition_id_counts: BTreeMap<String, u64>,
    pub fire_p50_us: u64,
    pub fire_p95_us: u64,
    pub fire_p99_us: u64,
}

#[derive(Debug, Default)]
struct MetricsState {
    deterministic_transitions: u64,
    stochastic_transitions: u64,
    stay_count: u64,
    duplicate_count: u64,
    action_failures: u64,
    timeouts: u64,
    decisions_recorded: u64,
    rv_draws_total: u64,
    transition_id_counts: BTreeMap<String, u64>,
    latencies_us: std::collections::VecDeque<u64>,
}

impl MetricsExecutionListener {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let g = self.inner.lock();
        let mut sorted: Vec<u64> = g.latencies_us.iter().copied().collect();
        sorted.sort_unstable();
        let pct = |p: f64| -> u64 {
            if sorted.is_empty() {
                0
            } else {
                let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
                sorted[idx.min(sorted.len() - 1)]
            }
        };
        MetricsSnapshot {
            deterministic_transitions: g.deterministic_transitions,
            stochastic_transitions: g.stochastic_transitions,
            stay_count: g.stay_count,
            duplicate_count: g.duplicate_count,
            action_failures: g.action_failures,
            timeouts: g.timeouts,
            decisions_recorded: g.decisions_recorded,
            rv_draws_total: g.rv_draws_total,
            transition_id_counts: g.transition_id_counts.clone(),
            fire_p50_us: pct(0.50),
            fire_p95_us: pct(0.95),
            fire_p99_us: pct(0.99),
        }
    }

    /// Empirical probability of `transition_id` across all recorded transitions.
    pub fn empirical_rate(&self, transition_id: &str) -> f64 {
        let g = self.inner.lock();
        let total = g.deterministic_transitions + g.stochastic_transitions;
        if total == 0 {
            return 0.0;
        }
        let hits = g
            .transition_id_counts
            .get(transition_id)
            .copied()
            .unwrap_or(0);
        (hits as f64) / (total as f64)
    }
}

impl<S: StateKey> ExecutionListener<S> for MetricsExecutionListener {
    fn on_transition(&self, _machine_id: &str, _instance_id: &str, step: &StepRecord<S>) {
        let mut g = self.inner.lock();
        if step.decision.is_some() {
            g.stochastic_transitions += 1;
        } else {
            g.deterministic_transitions += 1;
        }
        if let Some(tid) = &step.transition_id {
            *g.transition_id_counts.entry(tid.clone()).or_insert(0) += 1;
        }
    }

    fn on_decision(&self, _machine_id: &str, _instance_id: &str, decision: &DecisionRecord) {
        let mut g = self.inner.lock();
        g.decisions_recorded += 1;
        g.rv_draws_total += decision.realizations.len() as u64;
    }

    fn on_action_failed(
        &self,
        _machine_id: &str,
        _instance_id: &str,
        _phase: FailurePhase,
        _action: &str,
        _reason: &str,
    ) {
        self.inner.lock().action_failures += 1;
    }

    fn on_timeout(&self, _machine_id: &str, _instance_id: &str, _state: &S) {
        self.inner.lock().timeouts += 1;
    }

    fn on_fire_complete(
        &self,
        _machine_id: &str,
        _instance_id: &str,
        duration_us: u64,
        _stochastic: bool,
        duplicate: bool,
        transitioned: bool,
    ) {
        let mut g = self.inner.lock();
        if duplicate {
            g.duplicate_count += 1;
        } else if !transitioned {
            g.stay_count += 1;
        }
        if g.latencies_us.len() >= 4096 {
            g.latencies_us.pop_front();
        }
        g.latencies_us.push_back(duration_us);
    }
}

/// Pluggable persistence SPI with per-instance serialization and optimistic CAS
/// (aligned with `merak-fsm/docs/PERSISTENCE.md`).
pub trait PersistenceProvider<S: StateKey, C: FsmContext>: Send + Sync {
    fn load(&self, instance_id: &str) -> Result<Option<InstanceSnapshot<S, C>>, FsmError>;

    /// Read outside the mutation lock. Providers which move snapshots out
    /// during updates must hide that temporary absence from readers.
    fn load_committed(
        &self,
        instance_id: &str,
    ) -> Result<Option<InstanceSnapshot<S, C>>, FsmError> {
        self.load(instance_id)
    }

    fn create_if_absent(&self, snapshot: InstanceSnapshot<S, C>) -> Result<bool, FsmError>;

    fn compare_and_set(
        &self,
        expected_version: u64,
        snapshot: InstanceSnapshot<S, C>,
    ) -> Result<bool, FsmError>;

    fn delete(&self, instance_id: &str) -> Result<bool, FsmError>;

    fn find_by_machine_and_status(
        &self,
        machine_id: &str,
        status: InstanceStatus,
    ) -> Result<Vec<InstanceSnapshot<S, C>>, FsmError>;

    /// Acquire exclusive per-instance lock for the duration of `f`.
    fn with_instance_lock(
        &self,
        instance_id: &str,
        f: &mut dyn FnMut() -> Result<(), FsmError>,
    ) -> Result<(), FsmError>;

    /// Fast-path atomic take-for-update (defaults to `load`).
    /// Providers that own snapshots in-process (like `InMemoryPersistence`) can temporarily move
    /// the snapshot out under `with_instance_lock` to avoid O(history) cloning on every `fire`,
    /// restoring on error or committing via `compare_and_set`.
    #[allow(clippy::type_complexity)]
    fn take_for_update(
        &self,
        instance_id: &str,
    ) -> Result<Option<(InstanceSnapshot<S, C>, bool)>, FsmError> {
        Ok(self.load(instance_id)?.map(|s| (s, false)))
    }

    /// Restore a snapshot previously moved via `take_for_update` when an operation does not commit.
    fn restore_untouched(&self, _snapshot: InstanceSnapshot<S, C>) -> Result<(), FsmError> {
        Ok(())
    }

    /// Commit a snapshot previously moved via `take_for_update` (checked against `expected_version`).
    fn commit_taken(
        &self,
        expected_version: u64,
        snapshot: InstanceSnapshot<S, C>,
    ) -> Result<bool, FsmError> {
        self.compare_and_set(expected_version, snapshot)
    }
}

/// Crash-safe, cross-process persistence provider for FSM instances.
///
/// Each instance is stored as a self-contained JSON snapshot. Mutations are
/// serialized by an operating-system file lock on Unix. The lock is released
/// by the kernel when a process exits, so a worker crash cannot strand a stale
/// claim. Snapshot writes use a temporary file, `fsync`, atomic rename and a
/// directory sync. The provider intentionally keeps the persistence SPI
/// synchronous because the FSM engine invokes callbacks while holding its
/// per-instance mutation boundary.
///
/// `with_instance_lock` is the mutation boundary. Callers that invoke
/// `create_if_absent`, `compare_and_set` or `delete` directly should use the
/// same boundary to avoid a read/modify/write race between processes.
pub struct FilePersistence<S: StateKey, C: FsmContext> {
    root: Arc<PathBuf>,
    process_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    marker: PhantomData<fn() -> (S, C)>,
}

impl<S: StateKey, C: FsmContext> Clone for FilePersistence<S, C> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            process_locks: self.process_locks.clone(),
            marker: PhantomData,
        }
    }
}

impl<S: StateKey, C: FsmContext> FilePersistence<S, C> {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Arc::new(root.into()),
            process_locks: Arc::new(Mutex::new(HashMap::new())),
            marker: PhantomData,
        }
    }

    pub fn root(&self) -> &Path {
        self.root.as_path()
    }

    fn instances_dir(&self) -> PathBuf {
        self.root.join("instances")
    }

    fn locks_dir(&self) -> PathBuf {
        self.root.join("locks")
    }

    fn key(instance_id: &str) -> String {
        let digest = Sha256::digest(instance_id.as_bytes());
        digest.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn snapshot_path(&self, instance_id: &str) -> PathBuf {
        self.instances_dir()
            .join(format!("{}.json", Self::key(instance_id)))
    }

    fn lock_path(&self, instance_id: &str) -> PathBuf {
        self.locks_dir()
            .join(format!("{}.lock", Self::key(instance_id)))
    }

    fn ensure_dirs(&self) -> Result<(), FsmError> {
        std::fs::create_dir_all(self.instances_dir())
            .and_then(|_| std::fs::create_dir_all(self.locks_dir()))
            .map_err(|error| FsmError::Persistence(error.to_string()))
    }

    fn read_snapshot(&self, instance_id: &str) -> Result<Option<InstanceSnapshot<S, C>>, FsmError> {
        let path = self.snapshot_path(instance_id);
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(FsmError::Persistence(error.to_string())),
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|error| FsmError::Persistence(error.to_string()))?;
        let snapshot = serde_json::from_slice(&bytes)
            .map_err(|error| FsmError::Persistence(format!("invalid FSM snapshot: {error}")))?;
        Ok(Some(snapshot))
    }

    fn write_snapshot(&self, snapshot: &InstanceSnapshot<S, C>) -> Result<(), FsmError> {
        self.ensure_dirs()?;
        let path = self.snapshot_path(&snapshot.instance_id);
        let nonce = format!("{}-{}", std::process::id(), unique_nonce());
        let temp = path.with_extension(format!("json.tmp-{nonce}"));
        let bytes = serde_json::to_vec(snapshot)
            .map_err(|error| FsmError::Persistence(error.to_string()))?;
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp)
                .map_err(|error| FsmError::Persistence(error.to_string()))?;
            file.write_all(&bytes)
                .and_then(|_| file.sync_all())
                .map_err(|error| FsmError::Persistence(error.to_string()))?;
            drop(file);
            std::fs::rename(&temp, &path)
                .map_err(|error| FsmError::Persistence(error.to_string()))?;
            sync_directory(path.parent())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        result
    }

    fn process_mutex(&self, instance_id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.process_locks.lock();
        locks
            .entry(Self::key(instance_id))
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

impl<S: StateKey, C: FsmContext> PersistenceProvider<S, C> for FilePersistence<S, C> {
    fn load(&self, instance_id: &str) -> Result<Option<InstanceSnapshot<S, C>>, FsmError> {
        self.read_snapshot(instance_id)
    }

    fn create_if_absent(&self, snapshot: InstanceSnapshot<S, C>) -> Result<bool, FsmError> {
        if self.read_snapshot(&snapshot.instance_id)?.is_some() {
            return Ok(false);
        }
        self.write_snapshot(&snapshot)?;
        Ok(true)
    }

    fn compare_and_set(
        &self,
        expected_version: u64,
        snapshot: InstanceSnapshot<S, C>,
    ) -> Result<bool, FsmError> {
        let Some(current) = self.read_snapshot(&snapshot.instance_id)? else {
            return Ok(false);
        };
        if current.version != expected_version || snapshot.version != expected_version + 1 {
            return Ok(false);
        }
        self.write_snapshot(&snapshot)?;
        Ok(true)
    }

    fn delete(&self, instance_id: &str) -> Result<bool, FsmError> {
        match std::fs::remove_file(self.snapshot_path(instance_id)) {
            Ok(()) => {
                sync_directory(Some(&self.instances_dir()))?;
                Ok(true)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(FsmError::Persistence(error.to_string())),
        }
    }

    fn find_by_machine_and_status(
        &self,
        machine_id: &str,
        status: InstanceStatus,
    ) -> Result<Vec<InstanceSnapshot<S, C>>, FsmError> {
        let dir = self.instances_dir();
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(FsmError::Persistence(error.to_string())),
        };
        let mut snapshots = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| FsmError::Persistence(error.to_string()))?;
            if !entry
                .file_type()
                .map_err(|error| FsmError::Persistence(error.to_string()))?
                .is_file()
            {
                continue;
            }
            let mut file = File::open(entry.path())
                .map_err(|error| FsmError::Persistence(error.to_string()))?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)
                .map_err(|error| FsmError::Persistence(error.to_string()))?;
            let snapshot: InstanceSnapshot<S, C> = serde_json::from_slice(&bytes)
                .map_err(|error| FsmError::Persistence(format!("invalid FSM snapshot: {error}")))?;
            if snapshot.machine_id == machine_id && snapshot.status == status {
                snapshots.push(snapshot);
            }
        }
        snapshots.sort_by(|left, right| left.instance_id.cmp(&right.instance_id));
        Ok(snapshots)
    }

    fn with_instance_lock(
        &self,
        instance_id: &str,
        f: &mut dyn FnMut() -> Result<(), FsmError>,
    ) -> Result<(), FsmError> {
        self.ensure_dirs()?;
        let process_lock = self.process_mutex(instance_id);
        let _process_guard = process_lock.lock();
        let lock_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.lock_path(instance_id))
            .map_err(|error| FsmError::Persistence(error.to_string()))?;
        acquire_os_lock(&lock_file)?;
        let result = f();
        release_os_lock(&lock_file);
        result
    }
}

fn unique_nonce() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

fn sync_directory(path: Option<&Path>) -> Result<(), FsmError> {
    let Some(path) = path else { return Ok(()) };
    #[cfg(unix)]
    {
        File::open(path)
            .and_then(|file| file.sync_all())
            .map_err(|error| FsmError::Persistence(error.to_string()))?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn acquire_os_lock(file: &File) -> Result<(), FsmError> {
    #[cfg(unix)]
    {
        let result = unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(file), libc::LOCK_EX) };
        if result != 0 {
            return Err(FsmError::Persistence(
                std::io::Error::last_os_error().to_string(),
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = file;
    Ok(())
}

fn release_os_lock(file: &File) {
    #[cfg(unix)]
    {
        let _ = unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(file), libc::LOCK_UN) };
    }
    #[cfg(not(unix))]
    let _ = file;
}

/// Built-in thread-safe in-memory persistence provider with per-instance mutexes and strict CAS.
pub struct InMemoryPersistence<S: StateKey, C: FsmContext> {
    store: RwLock<HashMap<String, InstanceSnapshot<S, C>>>,
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl<S: StateKey, C: FsmContext> Default for InMemoryPersistence<S, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: StateKey, C: FsmContext> InMemoryPersistence<S, C> {
    pub fn new() -> Self {
        Self {
            store: RwLock::new(HashMap::new()),
            locks: Mutex::new(HashMap::new()),
        }
    }

    fn instance_mutex(&self, instance_id: &str) -> Arc<Mutex<()>> {
        let mut guard = self.locks.lock();
        guard
            .entry(instance_id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

impl<S: StateKey, C: FsmContext> PersistenceProvider<S, C> for InMemoryPersistence<S, C> {
    fn load(&self, instance_id: &str) -> Result<Option<InstanceSnapshot<S, C>>, FsmError> {
        Ok(self.store.read().get(instance_id).cloned())
    }

    fn load_committed(
        &self,
        instance_id: &str,
    ) -> Result<Option<InstanceSnapshot<S, C>>, FsmError> {
        if let Some(snapshot) = self.load(instance_id)? {
            return Ok(Some(snapshot));
        }
        // Never allocate mutexes for probes of unknown IDs. Release the
        // lock-table guard before waiting for an in-flight take_for_update.
        let lock = self.locks.lock().get(instance_id).cloned();
        let Some(lock) = lock else { return Ok(None) };
        let _guard = if crate::engine::inside_instance_operation() {
            // An action may read its own or another busy instance. Waiting
            // from inside an action would allow cyclic lock dependencies.
            lock.try_lock()
                .ok_or_else(|| FsmError::Persistence("instance update in progress".into()))?
        } else {
            lock.lock()
        };
        self.load(instance_id)
    }

    fn create_if_absent(&self, snapshot: InstanceSnapshot<S, C>) -> Result<bool, FsmError> {
        let mut guard = self.store.write();
        if guard.contains_key(&snapshot.instance_id) {
            return Ok(false);
        }
        guard.insert(snapshot.instance_id.clone(), snapshot);
        Ok(true)
    }

    fn compare_and_set(
        &self,
        expected_version: u64,
        snapshot: InstanceSnapshot<S, C>,
    ) -> Result<bool, FsmError> {
        let mut guard = self.store.write();
        let Some(current) = guard.get(&snapshot.instance_id) else {
            return Ok(false);
        };
        if current.version != expected_version {
            return Ok(false);
        }
        guard.insert(snapshot.instance_id.clone(), snapshot);
        Ok(true)
    }

    fn delete(&self, instance_id: &str) -> Result<bool, FsmError> {
        let removed = self.store.write().remove(instance_id).is_some();
        Ok(removed)
    }

    fn find_by_machine_and_status(
        &self,
        machine_id: &str,
        status: InstanceStatus,
    ) -> Result<Vec<InstanceSnapshot<S, C>>, FsmError> {
        let guard = self.store.read();
        Ok(guard
            .values()
            .filter(|s| s.machine_id == machine_id && s.status == status)
            .cloned()
            .collect())
    }

    fn with_instance_lock(
        &self,
        instance_id: &str,
        f: &mut dyn FnMut() -> Result<(), FsmError>,
    ) -> Result<(), FsmError> {
        let lock = self.instance_mutex(instance_id);
        let _guard = lock.lock();
        f()
    }

    #[allow(clippy::type_complexity)]
    fn take_for_update(
        &self,
        instance_id: &str,
    ) -> Result<Option<(InstanceSnapshot<S, C>, bool)>, FsmError> {
        // Under per-instance lock, move snapshot out in O(1) — zero O(history) cloning!
        Ok(self.store.write().remove(instance_id).map(|s| (s, true)))
    }

    fn restore_untouched(&self, snapshot: InstanceSnapshot<S, C>) -> Result<(), FsmError> {
        self.store
            .write()
            .insert(snapshot.instance_id.clone(), snapshot);
        Ok(())
    }

    fn commit_taken(
        &self,
        expected_version: u64,
        snapshot: InstanceSnapshot<S, C>,
    ) -> Result<bool, FsmError> {
        if snapshot.version != expected_version + 1 {
            return Ok(false);
        }
        self.store
            .write()
            .insert(snapshot.instance_id.clone(), snapshot);
        Ok(true)
    }
}
