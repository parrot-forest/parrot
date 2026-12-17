use parrot_api::trace::{SpanStatus, TraceContext, TraceRecorder};
use parrot_scheme::{Datum, Error, Number, Registry, Result};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const CORE: &str = "core.run/v1";
const STEP: &str = "step.run/v1";
const ROUTE: &str = "route.run/v1";
const SCRIPT: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (+ 2 (component-call "core.run/v1" (+ (request) 1)))"#;
const ROOT: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (+ 10 (component-call "route.run/v1" (request)))"#;

fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn n(x: i64) -> Datum {
    Datum::Number(Number::integer(x))
}

#[tokio::test]
async fn both_hosts_cross_three_boundaries_and_record_one_trace() -> Result<()> {
    let mut reg = Registry::new();
    reg.blocking_function(CORE, |v| {
        assert_eq!(v, n(4));
        assert!(TraceContext::current().is_some());
        Ok(n(8))
    })?;
    reg.scheme(STEP, &[CORE], SCRIPT)?;
    reg.service_with(ROUTE, &[CORE, STEP], |ctx, v| async move {
        assert!(matches!(ctx.with_budget(100), Err(Error::Limit)));
        let shorter = ctx.until(Instant::now() + Duration::from_secs(5))?;
        assert!(shorter.until(end())?.remaining()? <= Duration::from_secs(5));
        tokio::spawn(async move { shorter.invoke(STEP, v).await })
            .await
            .unwrap()
    })?;
    const ENTRY: &str = "entry.run/v1";
    reg.scheme(ENTRY, &[ROUTE, STEP, CORE], ROOT)?;
    let host = reg.build();
    let ctx = host.scope(&[ENTRY, CORE, STEP, ROUTE], end())?;
    for scheme in [false, true] {
        let recorder = TraceRecorder::new(16).unwrap();
        let parent = recorder.root();
        let calls = if scheme { 5 } else { 6 };
        let answer = parent
            .scope(async {
                let ctx = ctx.with_budget(calls)?;
                if scheme {
                    ctx.run("secret-user-source", ROOT, n(3)).await
                } else {
                    ctx.invoke(ENTRY, n(3)).await
                }
            })
            .await?;
        assert_eq!(answer, n(20));
        let mut records = recorder.drain().records;
        records.sort_by_key(|row| row.sequence);
        assert_eq!(records.len(), calls);
        let mut previous = parent.span_id();
        let stages = [
            "dispatch", "evaluate", "dispatch", "dispatch", "evaluate", "dispatch",
        ];
        for (record, stage) in records.into_iter().zip(&stages[6 - calls..]) {
            assert_eq!(record.trace_id, parent.trace_id());
            assert_eq!(record.parent_span_id, Some(previous));
            assert_eq!(record.status, SpanStatus::Ok);
            assert_eq!(record.target, format!("bridge.{stage}"));
            previous = record.span_id;
        }
        assert!(TraceContext::current().is_none());
    }
    assert!(matches!(
        ctx.with_budget(3)?.invoke(ROUTE, n(3)).await,
        Err(Error::Limit)
    ));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn siblings_compete_for_one_remaining_unit() -> Result<()> {
    let mut reg = Registry::new();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    reg.function(CORE, move |v| {
        observed.fetch_add(1, Ordering::SeqCst);
        Ok(v)
    })?;
    reg.service_with(ROUTE, &[CORE], |ctx, v| async move {
        let spawn =
            |c: parrot_scheme::Context| tokio::spawn(async move { c.invoke(CORE, n(3)).await });
        let (a, b) = tokio::join!(spawn(ctx.clone()), spawn(ctx));
        assert!(matches!(
            (a.unwrap(), b.unwrap()),
            (Ok(_), Err(Error::Limit)) | (Err(Error::Limit), Ok(_))
        ));
        Ok(v)
    })?;
    let host = reg.build();
    let root = host.scope(&[ROUTE, CORE], end())?;
    for _ in 0..64 {
        root.with_budget(2)?.invoke(ROUTE, n(0)).await?;
    }
    assert_eq!(count.load(Ordering::SeqCst), 64);
    Ok(())
}

#[tokio::test]
async fn direct_indirect_and_aliased_wait_cycles_are_refused_before_dispatch() -> Result<()> {
    let mut reg = Registry::new();
    reg.function(CORE, Ok)?;
    reg.scheme(STEP, &[CORE], SCRIPT)?;
    reg.service_with(ROUTE, &[STEP, CORE], |ctx, v| async move {
        assert!(matches!(
            ctx.invoke(ROUTE, v.clone()).await,
            Err(Error::Cycle)
        ));
        ctx.invoke(STEP, v).await
    })?;
    assert!(matches!(
        reg.same_instance(&[STEP, "missing"]),
        Err(Error::InvalidKey)
    ));
    reg.same_instance(&[ROUTE, CORE])?;
    let host = reg.build();
    let ctx = host.scope(&[CORE, STEP, ROUTE], end())?;
    assert!(matches!(ctx.invoke(ROUTE, n(1)).await, Err(Error::Cycle)));
    assert!(matches!(
        ctx.from_owner(ROUTE)?.invoke(CORE, n(1)).await,
        Err(Error::Cycle)
    ));
    assert_eq!(ctx.invoke(STEP, n(3)).await?, n(6));
    Ok(())
}

#[tokio::test]
async fn eight_frames_are_allowed_nine_are_refused() -> Result<()> {
    let mut reg = Registry::new();
    let names = (0..9)
        .map(|i| format!("nested.op{i}/v1"))
        .collect::<Vec<_>>();
    let keys = names.iter().map(String::as_str).collect::<Vec<_>>();
    reg.function(keys[0], Ok)?;
    for i in 1..keys.len() {
        let next = names[i - 1].clone();
        reg.service_with(keys[i], &keys[..i], move |ctx, v| {
            let name = next.clone();
            async move { ctx.invoke(&name, v).await }
        })?;
    }
    let host = reg.build();
    let ctx = host.scope(&keys, end())?;
    assert_eq!(ctx.invoke(keys[7], n(1)).await?, n(1));
    assert!(matches!(ctx.invoke(keys[8], n(1)).await, Err(Error::Limit)));
    Ok(())
}
