// SPDX-License-Identifier: AGPL-3.0-only
//! Shared by both Parrot engines and the standalone native Actix baseline.
use super::BenchResult;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{collections::HashSet, sync::Arc};

/// Check after shutdown so a late duplicate cannot escape an earlier observation.
#[derive(Default)]
pub struct FinalCounts(Vec<(&'static str, Arc<AtomicU64>, u64)>);

impl FinalCounts {
    pub fn expect(&mut self, name: &'static str, count: &Arc<AtomicU64>, expected: u64) {
        self.0.push((name, count.clone(), expected));
    }

    pub fn verify(&self) -> Result<(), String> {
        for (name, count, expected) in &self.0 {
            let actual = count.load(Ordering::Acquire);
            if actual != *expected {
                return Err(format!(
                    "{name}: expected {expected} handler marks after shutdown, got {actual}"
                ));
            }
        }
        Ok(())
    }
}

pub fn verify_rows(rows: &[BenchResult]) -> Result<(), String> {
    let first = rows.first().ok_or("stress suite recorded no scenarios")?;
    let mut seen = HashSet::new();
    for r in rows {
        if r.engine != first.engine || !seen.insert(r.name.as_str()) {
            return Err(format!(
                "inconsistent engine or repeated scenario: {}",
                r.name
            ));
        }
        let s = &r.latencies;
        if !(s.p50_us <= s.p90_us
            && s.p90_us <= s.p99_us
            && s.p99_us <= s.max_us
            && s.mean_us.is_finite()
            && s.mean_us >= 0.0
            && s.mean_us <= s.max_us as f64
            && (s.count > 0 || s.max_us == 0))
        {
            return Err(format!("invalid latency statistics: {}", r.name));
        }
    }
    Ok(())
}

// Fixed reference work is independent of the numbers reported by each runner.
pub fn verify_workload(rows: &[BenchResult], engine: &str) -> Result<(), String> {
    verify_rows(rows)?;
    let raw = engine == "actix-raw";
    let required = if raw { 22 } else { 20 };
    if rows.len() != required {
        return Err(format!("expected {required} scenarios, got {}", rows.len()));
    }
    for r in rows {
        let samples = r.latencies.count;
        let expected = match r.name.as_str() {
            "seq-ask-echo-1k" => (1000, 1000),
            "conc-ask-echo-c8-m1000" => (8000, 8000),
            "conc-ask-echo-c64-m200" => (12800, 12800),
            "request-echo-100k" => (100000, 0),
            "tell-echo-100k-dosend" if raw => (100000, 0),
            "cpu-serial-200x200k" => (200, 200),
            "cpu-parallel-64actors-200k" => (1600, 1600),
            "flood-500k-requests" => (500000, 0),
            "flood-500k-dosend" if raw => (500000, 0),
            "ask-timeout-short" => (2, 0),
            "send-after-stop" => (1, 0),
            "herd-20000-actors" => (20000, 0),
            "longrun-2G-iters" => (1, 1),
            // Completions inside the interval and overlapping probes have
            // different boundaries. Zero completions is a legitimate result.
            "starve-echo-during-longrun" => (r.total_messages, samples),
            "io-async-64actors-10ms" => (1280, 0),
            "mixed-minute-cpu-plus-incoming" if samples > 0 => (
                48_u64.checked_add(samples).ok_or("probe count overflow")?,
                samples,
            ),
            "mixed-same-actor-backlog-probe" => (4008, 1),
            "chunked-vs-solid-longrun" => (4, 2),
            "pingpong-rtt-10k" if raw => (20000, 1000),
            "caller-two-actor-requests-10k" if !raw => (20000, 1000),
            "back-to-back-requests-20k" => (40000, 0),
            "slow-consumer-8prod-40k-requests" => (40000, 0),
            "spawn-stop-storm-5k" => (5050, 0),
            other => return Err(format!("unexpected or incomplete scenario: {other}")),
        };
        if r.engine != engine
            || (r.total_messages, samples) != expected
            || (r.name != "send-after-stop" && r.elapsed.is_zero())
        {
            return Err(format!(
                "invalid workload for {}: expected {engine} {expected:?}, got {} ({}, {samples}) in {:?}",
                r.name, r.engine, r.total_messages, r.elapsed
            ));
        }
    }
    Ok(())
}

pub fn request_id(producer: u64, per_producer: u64, index: u64) -> u64 {
    assert!(index < per_producer);
    producer
        .checked_mul(per_producer)
        .and_then(|v| v.checked_add(index))
        .expect("request id overflow")
}
