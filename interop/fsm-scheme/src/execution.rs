// SPDX-License-Identifier: AGPL-3.0-only
//! Only native callbacks invoked by a running VM need a clean worker thread.
use parrot_scheme::{ProgramCache, ProgramCacheUsage};
use parrot_scheme_rust::{Error, ErrorKind};
use std::{
    cell::Cell,
    sync::{Arc, Mutex, OnceLock, mpsc},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
pub struct SchemeExecutionPolicy {
    pub workers: usize,
    pub queue_capacity: usize,
    pub nested_timeout: Duration,
    pub cache_capacity: usize,
    pub cache_source_bytes: usize,
}

impl Default for SchemeExecutionPolicy {
    fn default() -> Self {
        Self {
            workers: 2,
            queue_capacity: 32,
            nested_timeout: Duration::from_secs(5),
            cache_capacity: 256,
            cache_source_bytes: 16 << 20,
        }
    }
}

static POLICY: OnceLock<SchemeExecutionPolicy> = OnceLock::new();
static POOL: OnceLock<Result<Pool, String>> = OnceLock::new();
static CACHE: OnceLock<ProgramCache> = OnceLock::new();

impl SchemeExecutionPolicy {
    /// Install once, before the first pure DSL or SPI evaluation in this process.
    pub fn install(self) -> Result<(), &'static str> {
        self.validate()?;
        POLICY
            .set(self)
            .map_err(|_| "FSM Scheme execution policy already initialized")
    }

    fn validate(&self) -> Result<(), &'static str> {
        if !(1..=64).contains(&self.workers)
            || !(1..=65536).contains(&self.queue_capacity)
            || self.nested_timeout.is_zero()
            || Instant::now().checked_add(self.nested_timeout).is_none()
        {
            return Err("invalid FSM Scheme worker limits");
        }
        Ok(())
    }

    pub fn current() -> Self {
        *POLICY.get_or_init(Self::default)
    }

    pub fn cache_usage() -> ProgramCacheUsage {
        cache().usage()
    }
}

// Only pure code without native bindings can enter this cache. Never cache VM
// instances, evaluated data, actor handles or host programs.
pub(super) fn cache() -> &'static ProgramCache {
    CACHE.get_or_init(|| {
        let policy = SchemeExecutionPolicy::current();
        ProgramCache::new(policy.cache_capacity, policy.cache_source_bytes)
    })
}

thread_local! {
    static IN_CALLBACK: Cell<bool> = const { Cell::new(false) };
    static WORKER: Cell<bool> = const { Cell::new(false) };
}

pub(super) fn callback<T>(work: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            IN_CALLBACK.set(self.0);
        }
    }
    let _restore = Restore(IN_CALLBACK.replace(true));
    work()
}

type Job = Box<dyn FnOnce() + Send>;

struct Pool {
    tx: mpsc::SyncSender<Job>,
}

impl Pool {
    fn start(policy: SchemeExecutionPolicy) -> Result<Self, String> {
        policy.validate()?;
        let (tx, rx) = mpsc::sync_channel::<Job>(policy.queue_capacity);
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..policy.workers {
            let rx = rx.clone();
            std::thread::Builder::new()
                .name(format!("parrot-fsm-scheme-{i}"))
                .spawn(move || {
                    WORKER.set(true);
                    loop {
                        let job = rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
                        let Ok(job) = job else { return };
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                    }
                })
                .map_err(|e| e.to_string())?;
        }
        Ok(Self { tx })
    }

    fn execute<T: Send + 'static>(
        &self,
        deadline: Instant,
        work: impl FnOnce() -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        if WORKER.get() {
            return Err(Error::new(
                ErrorKind::State,
                "FSM Scheme worker cannot wait for itself",
            ));
        }
        let expired = || Error::new(ErrorKind::HostTimeout, "nested Scheme deadline expired");
        let (reply, result) = mpsc::sync_channel(1);
        self.tx
            .try_send(Box::new(move || {
                if Instant::now() < deadline {
                    let _ = reply.send(work());
                }
            }))
            .map_err(|err| match err {
                mpsc::TrySendError::Full(_) => {
                    Error::new(ErrorKind::Resource, "FSM Scheme queue full")
                }
                mpsc::TrySendError::Disconnected(_) => {
                    Error::new(ErrorKind::Host, "FSM Scheme workers unavailable")
                }
            })?;
        let answer = result.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        if Instant::now() >= deadline {
            return Err(expired());
        }
        answer.map_err(|e| match e {
            mpsc::RecvTimeoutError::Timeout => expired(),
            mpsc::RecvTimeoutError::Disconnected => {
                Error::new(ErrorKind::Host, "FSM Scheme worker failed")
            }
        })?
    }
}

pub(super) fn in_callback() -> bool {
    IN_CALLBACK.get()
}

pub(super) fn nested<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    let policy = SchemeExecutionPolicy::current();
    let deadline = Instant::now()
        .checked_add(policy.nested_timeout)
        .ok_or_else(|| Error::new(ErrorKind::Range, "nested Scheme timeout overflow"))?;
    let pool = POOL
        .get_or_init(|| Pool::start(policy))
        .as_ref()
        .map_err(|e| Error::new(ErrorKind::Host, e.clone()))?;
    pool.execute(deadline, work)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn single() -> Pool {
        Pool::start(SchemeExecutionPolicy {
            workers: 1,
            queue_capacity: 1,
            ..Default::default()
        })
        .unwrap()
    }

    fn end() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    #[test]
    fn zero_workers_queue_or_timeout_are_invalid() {
        let policy = SchemeExecutionPolicy::default();
        for bad in [
            SchemeExecutionPolicy {
                workers: 0,
                ..policy
            },
            SchemeExecutionPolicy {
                queue_capacity: 0,
                ..policy
            },
            SchemeExecutionPolicy {
                nested_timeout: Duration::ZERO,
                ..policy
            },
        ] {
            assert!(bad.validate().is_err());
        }
    }

    #[test]
    fn saturated_queue_rejects_and_skips_expired_work() {
        let pool = single();
        let (ready, started) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        pool.tx
            .send(Box::new(move || {
                ready.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
            }))
            .unwrap();
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let expired = pool.execute(Instant::now() + Duration::from_millis(30), move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        assert_eq!(expired.unwrap_err().kind, ErrorKind::HostTimeout);
        assert_eq!(
            pool.execute(end(), || Ok(())).unwrap_err().kind,
            ErrorKind::Resource
        );
        release.send(()).unwrap();
        let (done, joined) = mpsc::channel();
        pool.tx
            .send(Box::new(move || done.send(()).unwrap()))
            .unwrap();
        joined.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn worker_survives_panic_and_rejects_recursive_wait() {
        let pool = Arc::new(single());
        let id = || {
            pool.execute(end(), || Ok(std::thread::current().id()))
                .unwrap()
        };
        let first = id();
        let nested_pool = pool.clone();
        let error = pool
            .execute(end(), move || nested_pool.execute(end(), || Ok(())))
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::State);
        let error = pool
            .execute::<()>(end(), || panic!("injected worker panic"))
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Host);
        assert_eq!(first, id());
    }

    #[test]
    fn state_error_runs_once_and_callback_scope_is_restored() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let error = callback(|| {
            assert!(in_callback());
            callback(|| assert!(in_callback()));
            assert!(in_callback());
            nested::<()>(move || {
                assert!(WORKER.get());
                assert!(!in_callback());
                counter.fetch_add(1, Ordering::SeqCst);
                Err(Error::new(ErrorKind::State, "ordinary state failure"))
            })
        })
        .unwrap_err();
        assert!(!in_callback());
        assert_eq!(error.kind, ErrorKind::State);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
