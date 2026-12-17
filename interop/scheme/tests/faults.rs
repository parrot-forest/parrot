use parrot_scheme::{Datum, Error, Host, Registry, Result};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;

const STORE: &str = "store.commit/v1";
const READ: &str = "store.read/v1";
const SCRIPT: &str = r#"(import (rnrs) (parrot actor) (parrot component))
    (component-call "store.commit/v1" (request))"#;
fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn clean(host: &Host) {
    let m = host.metrics();
    assert_eq!(
        (host.usage().calls, host.usage().vms, m.pending, m.queued),
        (0, 0, 0, 0)
    );
    assert_eq!(m.started, m.delivered + m.abandoned);
    assert_eq!(m.cleanup_failures, 0);
}

#[tokio::test]
async fn committed_write_with_lost_reply_can_be_queried_without_replay() -> Result<()> {
    for action in ["reply", "cancel", "timeout", "revoke"] {
        let mut reg = Registry::new();
        let reached = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (signal, resume) = (reached.clone(), release.clone());
        let store = Arc::new(Mutex::new(Vec::new()));
        let writes = store.clone();
        reg.service(STORE, move |_, v| {
            let resume = resume.clone();
            writes.lock().unwrap().push(v.clone());
            signal.notify_one();
            async move {
                resume.notified().await;
                Ok(v)
            }
        })?;
        let reads = store.clone();
        reg.function(READ, move |v| {
            Ok(Datum::Boolean(reads.lock().unwrap().contains(&v)))
        })?;
        let host = reg.build();
        let root = host.scope(&[STORE, READ], end())?;
        let ctx = if action == "timeout" {
            root.until(Instant::now() + Duration::from_secs(1))?
        } else {
            root.clone()
        };
        let id = Datum::String("order-0042".into());
        let mut task = Box::pin(ctx.run("entry", SCRIPT, id.clone()));
        tokio::select! {
            _=reached.notified()=>{},
            other=&mut task=>panic!("completed early: {other:?}"),
        }
        assert_eq!(host.metrics().pending, 1);
        match action {
            "reply" => {
                release.notify_one();
                assert_eq!(task.await?, id);
            }
            "cancel" => drop(task),
            "timeout" => assert!(matches!(task.await, Err(Error::OutcomeUnknown))),
            _ => {
                host.close();
                release.notify_one();
                assert!(matches!(task.await, Err(Error::OutcomeUnknown)));
            }
        }
        clean(&host);
        release.notify_one();
        assert_eq!(host.metrics().delivered, u64::from(action == "reply"));
        assert_eq!(store.lock().unwrap().len(), 1);
        if action == "revoke" {
            assert!(matches!(
                root.invoke(READ, id.clone()).await,
                Err(Error::Revoked)
            ));
        } else {
            assert_eq!(root.invoke(READ, id.clone()).await?, Datum::Boolean(true));
        }
        host.drain(end()).await?;
        clean(&host);
    }
    Ok(())
}

#[tokio::test]
async fn detached_grandchild_is_woken_when_ancestor_returns() -> Result<()> {
    const MID: &str = "inner.run/v1";
    const TOP: &str = "outer.run/v1";
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let mut reg = Registry::new();
    reg.service(STORE, move |_, _| {
        signal.notify_one();
        std::future::pending()
    })?;
    reg.service_with(MID, &[STORE], |child, v| async move {
        child.run("intermediate", SCRIPT, v).await
    })?;
    reg.service_with(TOP, &[MID, STORE], move |child, v| {
        let entered = entered.clone();
        tx.try_send(tokio::spawn(async move { child.invoke(MID, v).await }))
            .unwrap();
        async move {
            entered.notified().await;
            Ok(Datum::Boolean(true))
        }
    })?;
    let host = reg.build();
    let ctx = host.scope(&[TOP, MID, STORE], end())?;
    ctx.invoke(TOP, Datum::Boolean(false)).await?;
    let answer = tokio::time::timeout(Duration::from_secs(1), rx.recv().await.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(answer, Err(Error::OutcomeUnknown)));
    assert_eq!(host.metrics().abandoned, 1);
    clean(&host);
    Ok(())
}
