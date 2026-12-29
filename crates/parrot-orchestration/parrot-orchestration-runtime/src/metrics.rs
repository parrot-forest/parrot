//! Bounded Prometheus metrics. One registry per monitored deployment.
//! Never attach tenant, request, model or payload data to these series.
use crate::observation::Outcome;
use std::{
    fmt::Write,
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

tokio_orchestration::task_local! { static CURRENT: Metrics; }

/// A clone refers to the same counters. Fresh registries share no process state.
#[derive(Clone, Default)]
pub struct Metrics(Arc<Registry>);

#[derive(Default)]
struct Registry {
    started: AtomicU64,
    completed: AtomicU64,
    failed: AtomicU64,
    unknown: AtomicU64,
    retries: AtomicU64,
    lease_lost: AtomicU64,
    conflicts: AtomicU64,
    tokens: Arc<AtomicU64>,
    mcp_unknown: AtomicU64,
    queue: Mutex<(u64, u64)>,
    runs: Histogram,
    nodes: Histogram,
    publish: Histogram,
    timers: Histogram,
}

const BOUNDS: [u64; 12] = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 30000, 60000];
#[derive(Default)]
struct Histogram(Mutex<Distribution>);
#[derive(Clone, Copy, Default)]
struct Distribution {
    bins: [u64; 13],
    sum_us: u128,
}

impl Histogram {
    fn record(&self, d: Duration) {
        let us = d.as_micros();
        let i = BOUNDS.partition_point(|b| u128::from(*b) * 1000 < us);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.bins[i] = state.bins[i].saturating_add(1);
        state.sum_us = state.sum_us.saturating_add(us);
    }

    fn render(&self, out: &mut String, name: &str) {
        let data = *self.0.lock().unwrap_or_else(|e| e.into_inner());
        let _ = writeln!(out, "# TYPE {name} histogram");
        let mut count = 0u64;
        for (i, n) in data.bins.iter().enumerate() {
            count = count.saturating_add(*n);
            let bound = BOUNDS
                .get(i)
                .map_or_else(|| "+Inf".to_owned(), u64::to_string);
            let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {count}");
        }
        let _ = writeln!(
            out,
            "{name}_count {count}\n{name}_sum {}.{:03}",
            data.sum_us / 1000,
            data.sum_us % 1000
        );
    }
}

fn add(counter: &AtomicU64, n: u64) {
    let _ = counter.fetch_update(Relaxed, Relaxed, |v| Some(v.saturating_add(n)));
}

impl Metrics {
    pub const CONTENT_TYPE: &'static str = "text/plain; version=0.0.4; charset=utf-8";

    /// Return (status, content type, body) for a host's monitoring GET routes.
    /// The host must derive `can_scrape` from its authenticated principal.
    /// Health probes expose only availability and never render the registry.
    pub fn response(
        &self,
        path: &str,
        health: crate::HealthStatus,
        can_scrape: bool,
    ) -> (u16, &'static str, String) {
        const TEXT: &str = "text/plain; charset=utf-8";
        match path {
            "/metrics" if can_scrape => (200, Self::CONTENT_TYPE, self.prometheus()),
            "/metrics" => (403, TEXT, "forbidden".into()),
            _ => {
                let (status, body) = health.response(path);
                (status, TEXT, body.into())
            }
        }
    }

    pub async fn scope<F: Future>(&self, work: F) -> F::Output {
        CURRENT.scope(self.clone(), work).await
    }

    pub fn current() -> Option<Self> {
        CURRENT.try_with(Clone::clone).ok()
    }

    /// Publish one consistent queue snapshot. Use one monitored queue per registry.
    pub fn set_queue(&self, depth: u64, active_workers: u64) {
        *self.0.queue.lock().unwrap_or_else(|e| e.into_inner()) = (depth, active_workers);
    }
    pub fn lease_lost(&self, n: u64) {
        add(&self.0.lease_lost, n)
    }
    pub fn checkpoint_conflict(&self) {
        add(&self.0.conflicts, 1)
    }
    pub fn event_published(&self, delay: Duration) {
        self.0.publish.record(delay)
    }
    pub fn timer_delivered(&self, delay: Duration) {
        self.0.timers.record(delay)
    }
    pub fn mcp_outcome_unknown(&self) {
        add(&self.0.mcp_unknown, 1)
    }
    /// Share this sink with the provider meter, which adds only fresh deltas.
    pub fn provider_token_counter(&self) -> Arc<AtomicU64> {
        self.0.tokens.clone()
    }

    /// Render the Prometheus 0.0.4 exposition body for an authenticated handler.
    pub fn prometheus(&self) -> String {
        let r = &self.0;
        let mut out = String::with_capacity(4096);
        for (name, counter) in [
            ("orchestration_runs_started_total", &r.started),
            ("orchestration_runs_completed_total", &r.completed),
            ("orchestration_runs_failed_total", &r.failed),
            ("orchestration_runs_unknown_total", &r.unknown),
            ("orchestration_node_retries_total", &r.retries),
            ("orchestration_lease_lost_total", &r.lease_lost),
            ("orchestration_checkpoint_conflict_total", &r.conflicts),
            (
                "orchestration_provider_usage_tokens_total",
                r.tokens.as_ref(),
            ),
            ("orchestration_mcp_outcome_unknown_total", &r.mcp_unknown),
        ] {
            let _ = writeln!(
                out,
                "# TYPE {name} counter\n{name} {}",
                counter.load(Relaxed)
            );
        }
        let (depth, workers) = *r.queue.lock().unwrap_or_else(|e| e.into_inner());
        for (name, n) in [
            ("orchestration_queue_depth", depth),
            ("orchestration_active_workers", workers),
        ] {
            let _ = writeln!(out, "# TYPE {name} gauge\n{name} {n}");
        }
        r.runs.render(&mut out, "orchestration_run_duration_ms");
        r.nodes.render(&mut out, "orchestration_node_duration_ms");
        r.publish
            .render(&mut out, "orchestration_event_publish_lag_ms");
        r.timers
            .render(&mut out, "orchestration_timer_delivery_lag_ms");
        out
    }
}

pub(crate) struct Timing {
    metrics: Metrics,
    start: Instant,
    run: bool,
}

impl Timing {
    pub(crate) fn start(name: &str) -> Option<Self> {
        let run = match name {
            "orchestration.run" => true,
            "orchestration.node" => false,
            _ => return None,
        };
        let metrics = Metrics::current()?;
        if run {
            add(&metrics.0.started, 1)
        }
        Some(Self {
            metrics,
            start: Instant::now(),
            run,
        })
    }
    pub(crate) fn finish(&self, result: Outcome) {
        let r = &self.metrics.0;
        match (self.run, result) {
            (true, Outcome::Completed) => add(&r.completed, 1),
            (true, Outcome::Unknown) => add(&r.unknown, 1),
            (true, Outcome::Failed) => add(&r.failed, 1),
            (false, Outcome::Retry) => add(&r.retries, 1),
            _ => {}
        }
    }
}

impl Drop for Timing {
    fn drop(&mut self) {
        let r = &self.metrics.0;
        let histogram = if self.run { &r.runs } else { &r.nodes };
        histogram.record(self.start.elapsed());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation::{capture, observe};
    use tokio_orchestration as tokio;
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metrics_isolate_spawns_and_drop_without_trace_exporter() {
        let a = Metrics::default();
        let b = Metrics::default();
        let mut tasks = Vec::new();
        for i in 0..63 {
            let m = if i % 3 == 0 { &a } else { &b };
            m.scope(async {
                tasks.push(tokio::spawn(capture(observe(
                    "orchestration.run",
                    tokio::task::yield_now(),
                    |_| Outcome::Completed,
                ))));
            })
            .await;
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert!(a
            .prometheus()
            .contains("orchestration_runs_completed_total 21\n"));
        assert!(b
            .prometheus()
            .contains("orchestration_runs_completed_total 42\n"));
        let pending = observe("orchestration.run", std::future::pending::<()>(), |_| {
            Outcome::Completed
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(5), a.scope(pending))
                .await
                .is_err()
        );
        let output = a.prometheus();
        assert!(output.contains("orchestration_runs_started_total 22\n"));
        assert!(output.contains("orchestration_run_duration_ms_count 22\n"));
        assert!(output.contains("orchestration_runs_completed_total 21\n"));
        assert!(!output.contains("orchestration_runs_failed_total 1\n"));
        assert!(Metrics::current().is_none());
    }
    #[test]
    fn metrics_fixed_series_and_cumulative_buckets() {
        let m = Metrics::default();
        for delay in [0, 1000, 1001, 60000001] {
            m.event_published(Duration::from_micros(delay))
        }
        let text = m.prometheus();
        assert_eq!(
            text.lines().filter(|l| l.starts_with("# TYPE ")).count(),
            15
        );
        assert!(text.contains("orchestration_event_publish_lag_ms_bucket{le=\"1\"} 2\n"));
        assert!(text.contains("orchestration_event_publish_lag_ms_bucket{le=\"60000\"} 3\n"));
        assert!(text.contains("orchestration_event_publish_lag_ms_bucket{le=\"+Inf\"} 4\n"));
        assert!(text.contains("orchestration_event_publish_lag_ms_sum 60002.002\n"));
        for line in text.lines().filter(|l| !l.starts_with('#')) {
            let (key, value) = line.split_once(' ').unwrap();
            assert!(!key.contains('{') || key.contains("_bucket{le=\""));
            assert!(value.parse::<f64>().unwrap().is_finite());
        }
    }
}
