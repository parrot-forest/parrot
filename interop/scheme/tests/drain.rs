use parrot_scheme::{Datum, Error, Registry, Result};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Notify;
const WAIT: &str = "io.wait/v1";
const TOP: &str = "app.run/v1";
const SCRIPT: &str =
    r#"(import (rnrs) (parrot actor) (parrot component)) (component-call "io.wait/v1" (request))"#;
fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[tokio::test]
async fn draining_or_cancelling_a_waiting_vm_retires_only_its_generation() -> Result<()> {
    for cancel in [true, false] {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut reg = Registry::new();
        let signal = entered.clone();
        let resume = release.clone();
        reg.service(WAIT, move |_, v| {
            let resume = resume.clone();
            signal.notify_one();
            async move {
                resume.notified().await;
                Ok(v)
            }
        })?;
        reg.scheme(TOP, &[WAIT], SCRIPT)?;
        let host = reg.for_tenant("a")?;
        let ctx = host.scope(&[TOP, WAIT], end())?;
        let root = ctx.invoke(TOP, Datum::Boolean(true));
        let (answer, joined) = tokio::join!(root, async {
            entered.notified().await;
            assert_eq!(host.usage().vms, 1);
            assert_eq!(host.usage().calls, 2);
            assert!(matches!(
                host.drain(Instant::now()).await,
                Err(Error::Deadline)
            ));
            assert!(matches!(host.scope(&[TOP], end()), Err(Error::Revoked)));
            assert!(matches!(
                ctx.invoke(TOP, Datum::Boolean(true)).await,
                Err(Error::Revoked)
            ));
            if cancel {
                host.cancel_and_wait(end()).await
            } else {
                release.notify_one();
                host.drain(end()).await
            }
        });
        joined?;
        if cancel {
            assert!(matches!(answer, Err(Error::OutcomeUnknown)));
        } else {
            assert_eq!(answer?, Datum::Boolean(true));
        }
        assert_eq!((host.usage().calls, host.usage().vms), (0, 0));
        let mut replacement = Registry::new();
        replacement.function(TOP, Ok)?;
        let new = replacement.for_tenant("a")?;
        assert!(matches!(
            ctx.invoke(TOP, Datum::Boolean(false)).await,
            Err(Error::Revoked)
        ));
        assert_eq!(
            new.scope(&[TOP], end())?
                .invoke(TOP, Datum::Boolean(false))
                .await?,
            Datum::Boolean(false)
        );
    }
    Ok(())
}

#[tokio::test]
async fn stale_child_context_has_no_authority_after_parent_returns() -> Result<()> {
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let mut reg = Registry::new();
    reg.function(WAIT, |_| panic!("stale grant reached service"))?;
    reg.service_with(TOP, &[WAIT], move |ctx, v| {
        tx.try_send(ctx).unwrap();
        std::future::ready(Ok(v))
    })?;
    let host = reg.build();
    let root = host.scope(&[TOP, WAIT], end())?;
    root.invoke(TOP, Datum::Boolean(true)).await?;
    let stale = rx.recv().await.unwrap();
    assert!(matches!(
        stale.invoke(WAIT, Datum::Boolean(true)).await,
        Err(Error::Revoked)
    ));
    host.drain(end()).await?;
    Ok(())
}
