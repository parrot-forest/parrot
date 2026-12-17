use crate::{Error, Host, Result};
use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

/// One generation's counters. No source, tenant, request, or key labels.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Metrics {
    pub admitted: u64,
    pub rejected: u64,
    pub overloaded: u64,
    pub limited: u64,
    pub cycles: u64,
    pub pending: usize,
    pub queued: usize,
    pub started: u64,
    pub delivered: u64,
    pub abandoned: u64,
    pub late: u64,
    pub cleanup_failures: u64,
    pub queue_time: Duration,
    pub wait_time: Duration,
    pub evaluation_time: Duration,
    pub downstream_time: Duration,
}

#[derive(Default, Clone)]
pub(super) struct Counters(Arc<Mutex<Metrics>>);

impl Host {
    pub fn metrics(&self) -> Metrics {
        *self.generation.counters.lock()
    }
}

impl Counters {
    pub fn lock(&self) -> MutexGuard<'_, Metrics> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn begin(&self, evaluation: bool) -> Timer {
        Timer(self.clone(), Instant::now(), evaluation)
    }

    pub fn slot(&self) -> Slot {
        let mut m = self.lock();
        m.started += 1;
        m.pending += 1;
        m.queued += 1;
        Slot {
            metrics: self.clone(),
            start: Instant::now(),
            queued: true,
            delivered: false,
        }
    }

    pub fn rejected(&self, e: &Error) {
        let mut m = self.lock();
        m.rejected += 1;
        match e {
            Error::Busy => m.overloaded += 1,
            Error::Limit => m.limited += 1,
            Error::Cycle => m.cycles += 1,
            _ => {}
        }
    }
}

pub(super) struct Timer(Counters, Instant, bool);

impl Drop for Timer {
    fn drop(&mut self) {
        let mut m = self.0.lock();
        if self.2 {
            m.evaluation_time += self.1.elapsed();
        } else {
            m.downstream_time += self.1.elapsed();
        }
    }
}

pub(super) struct Slot {
    metrics: Counters,
    start: Instant,
    queued: bool,
    delivered: bool,
}

impl Slot {
    pub fn dequeue(&mut self) {
        if self.queued {
            let mut m = self.metrics.lock();
            m.queued -= 1;
            m.queue_time += self.start.elapsed();
            self.queued = false;
        }
    }

    pub fn deliver(mut self, accepted: bool) -> Result<()> {
        self.delivered = accepted;
        if accepted {
            Ok(())
        } else {
            self.metrics.lock().late += 1;
            Err(Error::OutcomeUnknown)
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.dequeue();
        let mut m = self.metrics.lock();
        m.pending -= 1;
        m.wait_time += self.start.elapsed();
        if self.delivered {
            m.delivered += 1;
        } else {
            m.abandoned += 1;
        }
    }
}
