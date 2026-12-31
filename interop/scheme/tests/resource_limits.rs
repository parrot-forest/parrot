use parrot_scheme::{
    Datum, Error, EvalRequest, EvalServiceConfig, HostOptions, ParrotEvalService, ProgramCache,
    Registry, Result, default_shared_template,
};
use std::{
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;

const A: &str = "(import (rnrs)) #t";
const B: &str = "(import (rnrs)) #f";
const KEY: &str = "io.write/v1";
const SCRIPT: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (component-call "io.write/v1" (request))"#;
fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test]
async fn cache_limits_evict_lru_by_count_and_source_bytes() -> Result<()> {
    let size = A.len() + "é".len();
    for (entries, bytes) in [(2, 1024), (10, size * 2)] {
        let options = HostOptions {
            cache_capacity: entries,
            ..Default::default()
        };
        let host = Registry::new().for_tenant_with_cache_budget("a", options, bytes)?;
        let ctx = host.scope(&[], end())?;
        for source in [A, B, A, "(import (rnrs)) 42", A, B] {
            ctx.run("é", source, Datum::Boolean(true)).await?;
            assert!(host.compiled_cache_usage().source_bytes <= bytes);
        }
        let usage = host.compiled_cache_usage();
        assert_eq!(usage.source_bytes, size * 2);
        assert_eq!(
            (usage.stats.entries, usage.stats.hits, usage.stats.evictions),
            (2, 2, 2)
        );
        // A valid program too large to cache must leave hot entries intact.
        ctx.run(
            "wide",
            &format!("{A}{}", " ".repeat(1100)),
            Datum::Boolean(true),
        )
        .await?;
        assert_eq!(host.compiled_cache_usage().source_bytes, usage.source_bytes);
        assert_eq!(host.compiled_cache_stats().evictions, 2);
    }
    Ok(())
}

#[test]
fn zero_disables_retention_and_limits_are_checked_before_cache_hits() -> Result<()> {
    let tpl = default_shared_template()?;
    for (n, bytes) in [(0, 1024), (32, 0), (32, 1024)] {
        let cache = ProgramCache::new(n, bytes);
        cache.compile(&tpl, "x", A, &[], A.len())?;
        assert!(cache.compile(&tpl, "x", A, &[], A.len() - 1).is_err());
        assert!(
            cache
                .compile(&tpl, "x", A, &[("lib", "123")], A.len() + 5)
                .is_err()
        );
        let stats = cache.usage().stats;
        assert_eq!((stats.misses, stats.hits), (1, 0));
        assert_eq!(stats.entries, usize::from(n != 0 && bytes != 0));
    }
    Ok(())
}

#[test]
fn concurrent_cold_calls_share_one_compilation() -> Result<()> {
    let tpl = default_shared_template()?;
    let cache = ProgramCache::new(10, 4096);
    let barrier = Barrier::new(8);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                barrier.wait();
                cache.compile(&tpl, "x", A, &[], 4096).unwrap();
            });
        }
    });
    let stats = cache.usage().stats;
    assert_eq!((stats.entries, stats.misses, stats.hits), (1, 1, 7));
    Ok(())
}

#[tokio::test]
async fn eval_expired_before_compilation_and_zero_retention() -> Result<()> {
    let service = ParrotEvalService::with_cache_budget(EvalServiceConfig::default(), 0)?;
    let request = |timeout_ms| EvalRequest {
        program: "(import (rnrs base)) #t".into(),
        profile: None,
        args: vec![],
        timeout_ms,
        max_instructions: None,
    };
    assert_eq!(service.evaluate(request(Some(0))).await.status_code, 408);
    assert_eq!(service.compiled_cache_usage().stats.misses, 0);
    assert_eq!(service.evaluate(request(None)).await.status_code, 200);
    assert_eq!(service.compiled_cache_usage().stats.entries, 0);
    Ok(())
}

#[test]
fn queued_blocking_callback_never_runs_after_its_deadline() -> Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let writes = Arc::new(AtomicUsize::new(0));
        let counter = writes.clone();
        let mut registry = Registry::new();
        registry.blocking_function(KEY, move |body| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(body)
        })?;
        let host = registry.build();
        let (release, wait) = std::sync::mpsc::channel();
        let (ready, entered) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            ready.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        entered.await.unwrap();
        let ctx = host.scope(&[KEY], Instant::now() + Duration::from_millis(100))?;
        let result = ctx.invoke(KEY, Datum::Boolean(true)).await;
        assert!(matches!(result, Err(Error::OutcomeUnknown)));
        assert_eq!(host.metrics().admitted, 1);
        assert_eq!(host.usage().calls, 1);
        release.send(()).unwrap();
        worker.await.unwrap();
        host.drain(end()).await?;
        assert_eq!(host.usage().calls, 0);
        assert_eq!(writes.load(Ordering::SeqCst), 0);
        Ok(())
    })
}

#[tokio::test]
async fn revoking_one_tenant_reclaims_only_its_waiting_token() -> Result<()> {
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let mut reg = Registry::new();
    reg.service(KEY, move |_, _| {
        signal.notify_one();
        std::future::pending()
    })?;
    let a = reg.for_tenant("a")?;
    let old = a.issue("a", &[(KEY, KEY)], end())?;
    let pending = a.authorize(&old)?;
    let mut reg = Registry::new();
    reg.function(KEY, Ok)?;
    let b = reg.for_tenant("b")?;
    let active = b.scope(&[KEY], end())?;
    let (result, stopped) = tokio::join!(pending.run("a", SCRIPT, Datum::Boolean(true)), async {
        tokio::time::timeout_at(end().into(), entered.notified())
            .await
            .unwrap();
        assert_eq!(a.metrics().pending, 1);
        a.cancel_and_wait(end()).await
    });
    stopped?;
    assert!(matches!(result, Err(Error::OutcomeUnknown)));
    assert!(matches!(a.authorize(&old), Err(Error::Revoked)));
    assert!(matches!(b.authorize(&old), Err(Error::Denied)));
    let m = a.metrics();
    assert_eq!(
        (
            m.queued,
            m.pending,
            m.abandoned,
            m.delivered,
            m.cleanup_failures
        ),
        (0, 0, 1, 0, 0)
    );
    assert_eq!((a.usage().calls, a.usage().vms), (0, 0));
    assert_eq!(
        active.run("b", SCRIPT, Datum::Boolean(true)).await?,
        Datum::Boolean(true)
    );
    assert_eq!((b.metrics().pending, b.metrics().delivered), (0, 1));
    b.drain(end()).await
}
