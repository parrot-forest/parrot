use parrot_scheme::{Datum, Error, Registry, Result};
use std::time::{Duration, Instant};

const SUB: &str = "data.get/v1";
const TOP: &str = "app.read/v1";
const ENTRY: &str = r#"(import (rnrs) (parrot actor) (parrot component))
   (component-call "data.get/v1" (request))"#;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test]
async fn neither_grant_alone_is_enough() -> Result<()> {
    for (caller, callee) in [(true, false), (false, true), (false, false)] {
        let mut registry = Registry::new();
        registry.function(SUB, |_| panic!("missing grant must prevent dispatch"))?;
        let grants = [SUB];
        registry.scheme(TOP, if callee { &grants } else { &[] }, ENTRY)?;
        let host = registry.build();
        let mut keys = vec![TOP];
        if caller {
            keys.push(SUB);
        }
        let ctx = host.scope(&keys, deadline())?;
        let result = ctx.invoke(TOP, Datum::Boolean(true)).await;
        assert!(matches!(result, Err(Error::Denied)));
    }
    Ok(())
}

#[tokio::test]
async fn registered_modules_are_scoped_to_one_host_generation() -> Result<()> {
    let tenant = |value| -> Result<_> {
        let mut registry = Registry::new();
        registry.function(SUB, move |_| Ok(Datum::Boolean(value)))?;
        registry.scheme(TOP, &[SUB], ENTRY)?;
        Ok(registry.build())
    };
    let old = tenant(false)?;
    let new = tenant(true)?;
    let a = old.scope(&[TOP, SUB], deadline())?;
    let b = new.scope(&[TOP, SUB], deadline())?;
    let (left, right) = tokio::join!(
        a.invoke(TOP, Datum::Boolean(true)),
        b.invoke(TOP, Datum::Boolean(false))
    );
    assert!(matches!(left?, Datum::Boolean(false)));
    assert!(matches!(right?, Datum::Boolean(true)));
    old.close();
    assert!(matches!(
        a.invoke(TOP, Datum::Boolean(true)).await,
        Err(Error::Revoked)
    ));
    assert!(matches!(
        b.invoke(TOP, Datum::Boolean(false)).await?,
        Datum::Boolean(true)
    ));
    Ok(())
}

#[tokio::test]
async fn registration_failure_cannot_replace_or_poison_a_binding() -> Result<()> {
    let mut registry = Registry::new();
    assert!(matches!(
        registry.scheme(TOP, &[SUB], ENTRY),
        Err(Error::Denied)
    ));
    registry.function(SUB, Ok)?;
    registry.scheme(TOP, &[SUB], ENTRY)?;
    assert!(matches!(
        registry.scheme(TOP, &[], "(import (rnrs)) #f"),
        Err(Error::Duplicate)
    ));
    let host = registry.build();
    let ctx = host.scope(&[TOP, SUB], deadline())?;
    assert!(matches!(
        ctx.invoke(TOP, Datum::Boolean(true)).await?,
        Datum::Boolean(true)
    ));
    Ok(())
}

#[tokio::test]
async fn leaf_service_has_no_ambient_grants() -> Result<()> {
    let mut registry = Registry::new();
    registry.function(SUB, |_| panic!("privilege escalation"))?;
    registry.service(
        TOP,
        |ctx, input| async move { ctx.invoke(SUB, input).await },
    )?;
    let host = registry.build();
    let ctx = host.scope(&[TOP, SUB], deadline())?;
    assert!(matches!(
        ctx.invoke(TOP, Datum::Boolean(true)).await,
        Err(Error::Denied)
    ));
    Ok(())
}
