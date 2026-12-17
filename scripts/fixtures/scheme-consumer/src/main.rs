// SPDX-License-Identifier: AGPL-3.0-only
use parrot_scheme::{Binding, Context, Contract, Datum, Host, Registry, Result};
use scheme_user::{NESTED, REVIEW, SINGLE, SIZE, TEMP, baseline, extend, number};
use std::{
    io::Write,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Barrier, Notify};

const STALL: &str = "io.stall/v1";
const WAIT: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (component-call "io.stall/v1" (request))"#;

fn limit() -> Instant {
    Instant::now() + Duration::from_secs(18000)
}
fn check(host: &Host) {
    let m = host.metrics();
    assert_eq!(
        (m.pending, m.queued, host.usage().vms, host.usage().calls),
        (0, 0, 0, 0)
    );
    assert_eq!(m.delivered + m.abandoned, m.started);
    assert_eq!((m.cleanup_failures, m.rejected, m.late), (0, 0, 0));
}

async fn measure(ctx: &Context, nested: bool) -> Result<u64> {
    let start = Instant::now();
    let result = if nested {
        ctx.run("outer", NESTED, Datum::String("A中".into()))
            .await?
    } else {
        ctx.run("single", SINGLE, number(250)).await?
    };
    assert_eq!(result, number(if nested { 5 } else { 770 }));
    Ok(start.elapsed().as_nanos() as u64)
}

async fn batch(nested: bool, round: usize, each: usize) -> Result<(u64, f64)> {
    let mut registry = baseline()?;
    extend(&mut registry)?;
    let host = registry.build();
    let ctx = host.scope(&[TEMP, SIZE, REVIEW], limit())?;
    let cold = measure(&ctx, nested).await?;
    for _ in 0..32 {
        measure(&ctx, nested).await?;
    }
    let before = host.metrics();
    let barrier = Arc::new(Barrier::new(5));
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let c = ctx.clone();
        let b = barrier.clone();
        tasks.push(tokio::spawn(async move {
            let mut lane = Vec::with_capacity(each);
            b.wait().await;
            for _ in 0..each {
                lane.push(measure(&c, nested).await?);
                tokio::task::yield_now().await;
            }
            Ok::<_, parrot_scheme::Error>(lane)
        }));
    }
    let mut data = Vec::with_capacity(each * 4);
    let start = Instant::now();
    barrier.wait().await;
    for task in tasks {
        data.extend(task.await.unwrap()?);
    }
    let seconds = start.elapsed().as_secs_f64();
    host.drain(limit()).await?;
    check(&host);
    let after = host.metrics();
    let count = data.len();
    assert_eq!(count, each * 4);
    assert_eq!(
        after.delivered - before.delivered,
        count as u64 * if nested { 2 } else { 1 }
    );
    let name = if nested { "nested" } else { "single" };
    let mut file =
        std::io::BufWriter::new(std::fs::File::create_new(format!("{name}-{round}.ns")).unwrap());
    for ns in &data {
        writeln!(file, "{ns}").unwrap();
    }
    file.flush().unwrap();
    data.sort_unstable();
    let rss = std::fs::read_to_string("/proc/self/status").unwrap();
    let peak = rss
        .lines()
        .find(|s| s.starts_with("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    let p99 = data[(count * 99).div_ceil(100) - 1];
    let throughput = count as f64 / seconds;
    println!(
        "FLOW_BATCH name={name} round={round} n={count} cold_ns={cold} p50_ns={} p99_ns={p99} throughput={throughput:.4} peak_kib={peak} queue_ns={} wait_ns={} eval_ns={} downstream_ns={} errors=0 pending=0 calls=0 vms=0",
        data[count.div_ceil(2) - 1],
        (after.queue_time - before.queue_time).as_nanos(),
        (after.wait_time - before.wait_time).as_nanos(),
        (after.evaluation_time - before.evaluation_time).as_nanos(),
        (after.downstream_time - before.downstream_time).as_nanos()
    );
    Ok((p99, throughput))
}

async fn churn(each: usize) -> Result<()> {
    let signal = Arc::new(Notify::new());
    let entered = signal.clone();
    let mut registry = Registry::new();
    registry.service(
        Binding::new(
            STALL,
            Contract {
                max_concurrent: 1,
                ..Default::default()
            },
        ),
        move |_, _| {
            entered.notify_one();
            std::future::pending()
        },
    )?;
    let host = registry.build();
    let ctx = host.scope(&[STALL], limit())?;
    for _ in 0..each {
        let mut wait = Box::pin(ctx.run("cancel", WAIT, Datum::Boolean(true)));
        tokio::select! {
            _=signal.notified()=>{},
            result=&mut wait=>panic!("unexpected early terminal {result:?}")
        }
        assert_eq!(host.metrics().pending, 1);
        drop(wait);
        check(&host);
    }
    assert_eq!(host.metrics().abandoned, each as u64);
    host.drain(limit()).await?;
    for _ in 0..each / 10 {
        let host = baseline()?.build();
        measure(&host.scope(&[TEMP], limit())?, false).await?;
        host.drain(limit()).await?;
        check(&host);
    }
    println!(
        "FLOW_CHURN cancelled={each} cycles={} pending=0 calls=0 vms=0",
        each / 10
    );
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let mode = std::env::args().nth(1).unwrap();
    let smoke = mode == "smoke";
    if smoke || mode == "churn" {
        let mut handles = Vec::new();
        for _ in 0..4 {
            handles.push(tokio::spawn(churn(if smoke { 10 } else { 25000 })));
        }
        for handle in handles {
            handle.await.unwrap()?;
        }
    }
    if smoke || mode == "performance" {
        let mut passed = true;
        for nested in [false, true] {
            let mut p99 = Vec::new();
            let mut rates = Vec::new();
            for round in 0..if smoke { 1 } else { 5 } {
                let (ns, qps) = batch(nested, round, if smoke { 100 } else { 25000 }).await?;
                p99.push(ns);
                rates.push(qps);
            }
            p99.sort_unstable();
            rates.sort_by(f64::total_cmp);
            let mid = p99.len() / 2;
            let ok = if nested {
                p99[mid] <= 40_000_000 && rates[mid] >= 125.0
            } else {
                p99[mid] <= 20_000_000 && rates[mid] >= 250.0
            };
            println!(
                "FLOW_MEDIAN smoke={smoke} nested={nested} p99_ns={} throughput={} meets={ok}",
                p99[mid], rates[mid]
            );
            passed &= ok;
        }
        assert!(smoke || passed, "performance threshold missed");
    } else {
        assert_eq!(mode, "churn");
    }
    Ok(())
}
