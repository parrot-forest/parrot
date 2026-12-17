use parrot_scheme::{Datum, Error, Registry, Result};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const KEY: &str = "private.write/v1";
const SCRIPT: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (component-call "write" (request))"#;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_grants_and_injected_source_stay_local() -> Result<()> {
    let mut jobs = Vec::new();
    for t in 0..8 {
        let name = format!("secret-tenant-{t}");
        let v = Datum::String(format!("private-value-{t} (component-call \"write\" #t)"));
        let mut reg = Registry::new();
        let saved = Arc::new(Mutex::new(Vec::new()));
        let writes = saved.clone();
        reg.service(KEY, move |ctx, v| {
            writes.lock().unwrap().push((ctx.tenant().to_string(), v));
            std::future::ready(Ok(Datum::Boolean(true)))
        })?;
        let host = reg.for_tenant(&name)?;
        let grant = host.issue(&name, &[("write", KEY)], deadline())?;
        jobs.push(tokio::spawn(async move {
            let ctx = host.authorize(&grant)?;
            assert!(matches!(
                ctx.restrict(&[])?
                    .run("private-source", SCRIPT, v.clone())
                    .await,
                Err(Error::Denied)
            ));
            assert_eq!(
                ctx.run("private-source", SCRIPT, v.clone()).await?,
                Datum::Boolean(true)
            );
            assert_eq!(*saved.lock().unwrap(), vec![(name, v)]);
            let m = host.metrics();
            assert_eq!(
                (m.started, m.delivered, m.abandoned, m.rejected, m.pending),
                (2, 1, 1, 1, 0)
            );
            let display = format!("{m:?}");
            for secret in ["secret-tenant", "private-value", "private-source", KEY] {
                assert!(!display.contains(secret));
            }
            host.drain(deadline()).await
        }));
    }
    for job in jobs {
        job.await.unwrap()?;
    }
    Ok(())
}

#[tokio::test]
async fn runaway_and_exception_do_not_poison_later_vm() -> Result<()> {
    let host = Registry::new().build();
    let ctx = host.scope(&[], deadline())?;
    for expr in ["(let loop () (loop))", "(error 'oops \"test\")"] {
        let code = format!("(import (rnrs)) {expr}");
        let error = ctx.run("test", &code, Datum::Boolean(true)).await;
        assert!(matches!(error, Err(Error::Scheme(_))), "{error:?}");
        assert_eq!(host.usage().vms, 0);
        assert_eq!(host.metrics().pending, 0);
        assert_eq!(
            ctx.run("ok", "(import (rnrs)) #t", Datum::Boolean(false))
                .await?,
            Datum::Boolean(true)
        );
    }
    host.drain(deadline()).await
}
