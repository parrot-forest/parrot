use parrot_scheme::{Datum, Error, Registry, Result};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const A: &str = "api.run/v1";
const B: &str = "db.get/v1";
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test]
async fn grant_cannot_cross_tenant_generation_or_deadline() -> Result<()> {
    let tenant = |name| -> Result<_> {
        let mut registry = Registry::new();
        registry.service(
            B,
            |ctx, _| async move { Ok(Datum::String(ctx.tenant().into())) },
        )?;
        registry.for_tenant(name)
    };
    let old = tenant("a")?;
    let new = tenant("a")?;
    let other = tenant("b")?;
    let map = [("get", B)];
    let grant = old.issue("a", &map, deadline())?;
    assert!(matches!(
        old.issue("b", &map, deadline()),
        Err(Error::Denied)
    ));
    assert!(matches!(new.authorize(&grant), Err(Error::Denied)));
    assert!(matches!(other.authorize(&grant), Err(Error::Denied)));
    assert!(matches!(
        old.issue("a", &map, Instant::now()),
        Err(Error::Deadline)
    ));
    let scope = old.authorize(&grant)?;
    assert!(matches!(scope.until(Instant::now()), Err(Error::Deadline)));
    let b = other.authorize(&other.issue("b", &map, deadline())?)?;
    let (x, y) = tokio::join!(
        scope.invoke("get", Datum::Boolean(true)),
        b.invoke("get", Datum::Boolean(true))
    );
    assert_eq!(x?, Datum::String("a".into()));
    assert_eq!(y?, Datum::String("b".into()));
    old.close();
    assert!(matches!(old.authorize(&grant), Err(Error::Revoked)));
    assert!(matches!(
        scope.invoke("get", Datum::Boolean(true)).await,
        Err(Error::Revoked)
    ));
    assert!(matches!(new.authorize(&grant), Err(Error::Denied)));
    Ok(())
}

#[tokio::test]
async fn alias_does_not_expose_real_key_or_other_targets() -> Result<()> {
    let mut reg = Registry::new();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    reg.function(B, move |v| {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(v)
    })?;
    reg.scheme(
        A,
        &[B],
        r#"(import (rnrs) (parrot actor) (parrot component))
       (component-call "lookup" (request))"#,
    )?;
    let host = reg.for_tenant("a")?;
    assert!(matches!(
        host.issue("a", &[(A, B)], deadline()),
        Err(Error::InvalidKey)
    ));
    assert!(matches!(
        host.issue("a", &[("get", A), ("get", B)], deadline()),
        Err(Error::Duplicate)
    ));
    let grant = host.issue("a", &[("lookup", B), ("entry", A)], deadline())?;
    let scope = host.authorize(&grant)?;
    let restricted = scope.restrict(&["entry"])?;
    assert!(matches!(
        restricted.restrict(&["lookup"]),
        Err(Error::Denied)
    ));
    assert!(matches!(
        restricted.invoke("entry", Datum::Boolean(true)).await,
        Err(Error::Denied)
    ));
    for key in [A, B, "db.get/v2", "no-such-alias"] {
        assert!(matches!(
            scope.invoke(key, Datum::Boolean(true)).await,
            Err(Error::Denied)
        ));
    }
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(
        scope.invoke("entry", Datum::Boolean(true)).await?,
        Datum::Boolean(true)
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    Ok(())
}
